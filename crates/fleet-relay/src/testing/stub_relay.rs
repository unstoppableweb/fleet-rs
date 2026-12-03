//! A loopback WebSocket relay implementing the Canopy v2 test subset.
//!
//! The subset follows Canopy's registration, replacement, and ready behavior
//! (`apps/device-relay/src/server.ts:554-598`), identity and control handling
//! (`apps/device-relay/src/server.ts:609-688`,
//! `apps/device-relay/src/server.ts:696-745`), 10-second hello
//! deadline (`apps/device-relay/src/server.ts:888-896`), and upgrade checks
//! (`apps/device-relay/src/server.ts:938-1009`).

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    future::Future,
    io,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::{SinkExt as _, StreamExt as _};
use serde_json::Value;
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep},
};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        handshake::server::{ErrorResponse, Request, Response},
        http::{
            StatusCode,
            header::{HeaderValue, SEC_WEBSOCKET_PROTOCOL},
        },
        protocol::{CloseFrame, Message, WebSocketConfig},
    },
};

use crate::{
    DeviceId, DeviceInfo, DeviceKind,
    relay::{
        CONNECT_PATH, FEATURE_DEVICE_KIND, MAX_FRAME_BYTES, RelayError, RelayToken, SUBPROTOCOL,
        TOKEN_SUBPROTOCOL_PREFIX, TokenSource,
        control::{ClientMessage, ErrorCode, ServerMessage},
        frames,
    },
};

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
// Frames queued to one connection before the stub drops it. Canopy's relay
// never drops a destination on a burst: past its high-water mark it pauses
// the sender instead (apps/device-relay/src/server.ts:344-352 at aa555b11).
// The stub reads and writes a connection in one loop, so it cannot pause a
// sender without a deadlock risk; it holds a deeper queue instead, so that a
// controller's burst (96 requests in the host's flood test) never drops the
// host. A faithful backpressure model is future work.
const OUTBOUND_CAPACITY: usize = 256;
const MAX_CONNECTIONS: usize = 64;
const MAX_REGISTERED_DEVICES: usize = 32;
const MAX_PENDING_TOKENS: usize = 1_024;
const CLOSE_WRITE_TIMEOUT: Duration = Duration::from_millis(250);

trait AsyncReadWrite: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

impl<T> AsyncReadWrite for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

type BoxedIo = Box<dyn AsyncReadWrite>;
type StubSocket = WebSocketStream<BoxedIo>;

/// A test relay bound to the IPv4 loopback interface.
///
/// Tokens are synthetic, retained in a bounded registry, and bound to one
/// device id and kind. All minted tokens belong to the same in-memory account.
pub struct StubRelay {
    url: String,
    core: Arc<RelayCore>,
    next_token: Arc<AtomicU64>,
    shutdown: watch::Sender<bool>,
    accept_task: Option<JoinHandle<()>>,
}

impl fmt::Debug for StubRelay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StubRelay")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl StubRelay {
    /// Starts a plain WebSocket relay on an ephemeral loopback port.
    pub async fn start() -> io::Result<Self> {
        Self::bind(None).await
    }

    /// Starts a TLS WebSocket relay on an ephemeral loopback port.
    pub async fn start_tls(acceptor: TlsAcceptor) -> io::Result<Self> {
        Self::bind(Some(acceptor)).await
    }

    async fn bind(tls: Option<TlsAcceptor>) -> io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let port = listener.local_addr()?.port();
        let secure = tls.is_some();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let core = Arc::new(RelayCore::default());
        let next_token = Arc::new(AtomicU64::new(1));
        let accept_task = tokio::spawn(accept_loop(listener, tls, Arc::clone(&core), shutdown_rx));
        let scheme = if secure { "wss" } else { "ws" };

        Ok(Self {
            url: format!("{scheme}://127.0.0.1:{port}"),
            core,
            next_token,
            shutdown,
            accept_task: Some(accept_task),
        })
    }

    /// The relay origin (`ws://127.0.0.1:port` or `wss://127.0.0.1:port`).
    pub fn url(&self) -> String {
        self.url.clone()
    }

    /// Mints a fresh token bound to `device_id` and the optional device kind.
    pub fn token(&self, device_id: &DeviceId, kind: Option<DeviceKind>) -> RelayToken {
        self.mint(device_id.clone(), kind)
    }

    /// Returns an owned token source that mints a fresh token for each attempt.
    pub fn token_source(
        &self,
        device_id: &DeviceId,
        kind: Option<DeviceKind>,
    ) -> impl TokenSource + use<> {
        StubTokenSource {
            url: self.url.clone(),
            tokens: Arc::clone(&self.core.tokens),
            next_token: Arc::clone(&self.next_token),
            device_id: device_id.clone(),
            kind,
        }
    }

    /// Abruptly drops the currently registered socket for `device_id`.
    pub fn drop_device(&self, device_id: &DeviceId) {
        self.core.drop_device(device_id);
    }

    /// Stops (or resumes) reading `device_id`'s socket, so its outbound
    /// traffic backs up as it would behind a slow relay.
    pub fn pause_reading(&self, device_id: &DeviceId, paused: bool) {
        {
            let mut set = self
                .core
                .paused
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if paused {
                set.insert(device_id.clone());
            } else {
                set.remove(device_id);
            }
        }
        self.core
            .pause_changes
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// Stops accepting connections, closes active sockets, and waits for tasks.
    pub async fn stop(mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.accept_task.take() {
            let _ = task.await;
        }
    }

    fn mint(&self, device_id: DeviceId, kind: Option<DeviceKind>) -> RelayToken {
        let token = self.core.tokens.mint(&self.next_token, device_id, kind);
        RelayToken {
            token: token.into(),
            relay_url: self.url.clone(),
        }
    }
}

impl Drop for StubRelay {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.accept_task.take() {
            task.abort();
        }
    }
}

struct StubTokenSource {
    url: String,
    tokens: Arc<TokenRegistry>,
    next_token: Arc<AtomicU64>,
    device_id: DeviceId,
    kind: Option<DeviceKind>,
}

impl TokenSource for StubTokenSource {
    fn mint(&self) -> impl Future<Output = Result<RelayToken, RelayError>> + Send {
        let url = self.url.clone();
        let tokens = Arc::clone(&self.tokens);
        let next_token = Arc::clone(&self.next_token);
        let device_id = self.device_id.clone();
        let kind = self.kind;
        async move {
            let token = tokens.mint(&next_token, device_id, kind);
            Ok(RelayToken {
                token: token.into(),
                relay_url: url,
            })
        }
    }
}

#[derive(Default)]
struct RelayCore {
    tokens: Arc<TokenRegistry>,
    registry: Mutex<Registry>,
    next_generation: AtomicU64,
    /// Devices whose sockets the stub does not read (a test knob for
    /// backpressure); bumping `pause_changes` wakes every connection.
    paused: Mutex<std::collections::HashSet<DeviceId>>,
    pause_changes: watch::Sender<u64>,
}

#[derive(Default)]
struct TokenRegistry {
    state: Mutex<TokenState>,
}

#[derive(Default)]
struct TokenState {
    claims: HashMap<String, TokenClaims>,
    insertion_order: VecDeque<String>,
}

#[derive(Clone)]
struct TokenClaims {
    device_id: DeviceId,
    kind: Option<DeviceKind>,
}

impl TokenRegistry {
    fn mint(
        &self,
        next_token: &AtomicU64,
        device_id: DeviceId,
        kind: Option<DeviceKind>,
    ) -> String {
        let number = next_token.fetch_add(1, Ordering::Relaxed);
        let token = format!("stub-relay-token-{number}");
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.claims.len() >= MAX_PENDING_TOKENS {
            let Some(expired) = state.insertion_order.pop_front() else {
                break;
            };
            state.claims.remove(&expired);
        }
        state.insertion_order.push_back(token.clone());
        state
            .claims
            .insert(token.clone(), TokenClaims { device_id, kind });
        token
    }

    fn get(&self, token: &str) -> Option<TokenClaims> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .claims
            .get(token)
            .cloned()
    }
}

#[derive(Default)]
struct Registry {
    devices: HashMap<DeviceId, ConnectionEntry>,
}

#[derive(Clone)]
struct ConnectionEntry {
    generation: u64,
    device: DeviceInfo,
    outbound: mpsc::Sender<Outbound>,
    close: watch::Sender<Option<CloseRequest>>,
}

#[derive(Clone)]
enum Outbound {
    Control(ServerMessage),
    Binary(Vec<u8>),
}

#[derive(Clone)]
enum CloseRequest {
    Abrupt,
    Replaced,
}

struct Registration {
    generation: u64,
    peers: Vec<Value>,
    recipients: Vec<ConnectionEntry>,
    replaced: Option<watch::Sender<Option<CloseRequest>>>,
}

enum RegisterError {
    TooManyDevices,
}

impl RelayCore {
    fn is_paused(&self, device: Option<&(DeviceId, u64)>) -> bool {
        device.is_some_and(|(device_id, _)| {
            self.paused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(device_id)
        })
    }

    fn drop_device(&self, device_id: &DeviceId) {
        let close = self
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .devices
            .get(device_id)
            .map(|entry| entry.close.clone());
        if let Some(close) = close {
            close.send_replace(Some(CloseRequest::Abrupt));
        }
    }

    fn register(
        &self,
        device: DeviceInfo,
        outbound: mpsc::Sender<Outbound>,
        close: watch::Sender<Option<CloseRequest>>,
    ) -> Result<Registration, RegisterError> {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        if !registry.devices.contains_key(&device.device_id)
            && registry.devices.len() >= MAX_REGISTERED_DEVICES
        {
            return Err(RegisterError::TooManyDevices);
        }

        let replaced = registry.devices.remove(&device.device_id);
        let peer_entries = registry.devices.values().collect::<Vec<_>>();
        let peers = peer_entries
            .iter()
            .filter_map(|entry| serde_json::to_value(&entry.device).ok())
            .collect();
        let recipients = peer_entries.iter().map(|entry| (*entry).clone()).collect();
        registry.devices.insert(
            device.device_id.clone(),
            ConnectionEntry {
                generation,
                device,
                outbound,
                close,
            },
        );

        Ok(Registration {
            generation,
            peers,
            recipients,
            replaced: replaced.map(|entry| entry.close),
        })
    }

    fn update(
        &self,
        device_id: &DeviceId,
        generation: u64,
        device: DeviceInfo,
    ) -> Vec<ConnectionEntry> {
        let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let Some(entry) = registry.devices.get_mut(device_id) else {
                return Vec::new();
            };
            if entry.generation != generation {
                return Vec::new();
            }
            entry.device = device;
        }
        registry
            .devices
            .iter()
            .filter(|(peer_id, _)| *peer_id != device_id)
            .map(|(_, peer)| peer.clone())
            .collect()
    }

    fn destination(&self, device_id: &DeviceId) -> Option<ConnectionEntry> {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .devices
            .get(device_id)
            .cloned()
    }

    fn unregister(&self, device_id: &DeviceId, generation: u64) -> Vec<ConnectionEntry> {
        let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        let is_current = registry
            .devices
            .get(device_id)
            .is_some_and(|entry| entry.generation == generation);
        if !is_current {
            return Vec::new();
        }
        registry.devices.remove(device_id);
        registry.devices.values().cloned().collect()
    }
}

async fn accept_loop(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    core: Arc<RelayCore>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    break;
                }
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((stream, _peer_address)) = accepted else {
                    break;
                };
                if connections.len() >= MAX_CONNECTIONS {
                    drop(stream);
                    continue;
                }
                connections.spawn(accept_connection(
                    stream,
                    tls.clone(),
                    Arc::clone(&core),
                    shutdown.clone(),
                ));
            }
        }
    }
    while connections.join_next().await.is_some() {}
}

async fn accept_connection(
    stream: tokio::net::TcpStream,
    tls: Option<TlsAcceptor>,
    core: Arc<RelayCore>,
    mut shutdown: watch::Receiver<bool>,
) {
    if *shutdown.borrow() {
        return;
    }
    let stream: BoxedIo = if let Some(acceptor) = tls {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            accepted = acceptor.accept(stream) => match accepted {
                Ok(stream) => Box::new(stream),
                Err(_) => return,
            }
        }
    } else {
        Box::new(stream)
    };

    let claims_slot = Arc::new(Mutex::new(None));
    let callback_claims = Arc::clone(&claims_slot);
    let callback_tokens = Arc::clone(&core.tokens);
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    let handshake = accept_hdr_async_with_config(
        stream,
        #[expect(
            clippy::result_large_err,
            reason = "tungstenite requires the full HTTP response as a handshake rejection"
        )]
        move |request: &Request, mut response: Response| {
            let claims = match authorize_upgrade(request, &callback_tokens) {
                Ok(claims) => claims,
                Err(status) => return Err(rejection(status)),
            };
            response.headers_mut().insert(
                SEC_WEBSOCKET_PROTOCOL,
                HeaderValue::from_static(SUBPROTOCOL),
            );
            *callback_claims
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(claims);
            Ok(response)
        },
        Some(config),
    );
    let socket = tokio::select! {
        biased;
        _ = shutdown.changed() => return,
        result = handshake => match result {
            Ok(socket) => socket,
            Err(_) => return,
        }
    };
    let claims = claims_slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    let Some(claims) = claims else {
        return;
    };
    serve_connection(socket, claims, core, shutdown).await;
}

fn authorize_upgrade(request: &Request, tokens: &TokenRegistry) -> Result<TokenClaims, StatusCode> {
    if request.uri().path() != CONNECT_PATH {
        return Err(StatusCode::NOT_FOUND);
    }
    let mut has_protocol_header = false;
    let mut protocols = Vec::new();
    let protocol_headers = request.headers().get_all(SEC_WEBSOCKET_PROTOCOL);
    for value in &protocol_headers {
        has_protocol_header = true;
        let Ok(offered) = value.to_str() else {
            return Err(StatusCode::BAD_REQUEST);
        };
        protocols.extend(offered.split(',').map(str::trim));
    }
    if !has_protocol_header {
        return Err(StatusCode::BAD_REQUEST);
    }
    let token_protocols = protocols
        .iter()
        .filter_map(|protocol| protocol.strip_prefix(TOKEN_SUBPROTOCOL_PREFIX))
        .collect::<Vec<_>>();
    if !protocols.contains(&SUBPROTOCOL)
        || token_protocols.len() != 1
        || token_protocols[0].is_empty()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    tokens
        .get(token_protocols[0])
        .ok_or(StatusCode::UNAUTHORIZED)
}

fn rejection(status: StatusCode) -> ErrorResponse {
    let mut response = ErrorResponse::new(None);
    *response.status_mut() = status;
    response
}

async fn serve_connection(
    socket: StubSocket,
    claims: TokenClaims,
    core: Arc<RelayCore>,
    mut shutdown: watch::Receiver<bool>,
) {
    let (mut sink, mut source) = socket.split();
    let (outbound, mut outbound_rx) = mpsc::channel(OUTBOUND_CAPACITY);
    let (close, mut close_rx) = watch::channel(None);
    let mut registered: Option<(DeviceId, u64)> = None;
    let mut device: Option<DeviceInfo> = None;
    let mut hello_deadline = Box::pin(sleep(HELLO_TIMEOUT));
    let mut pause_changes = core.pause_changes.subscribe();
    let mut update_tokens = 10.0_f64;
    let mut last_update_refill = Instant::now();

    'connection: loop {
        if *shutdown.borrow() {
            send_close(&mut sink, 1001, "shutting down", None).await;
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    send_close(&mut sink, 1001, "shutting down", None).await;
                    break 'connection;
                }
            }
            changed = close_rx.changed() => {
                if changed.is_err() {
                    break 'connection;
                }
                let request = close_rx.borrow_and_update().clone();
                match request {
                    Some(CloseRequest::Replaced) => {
                        send_close(
                            &mut sink,
                            4409,
                            "replaced",
                            Some((ErrorCode::Replaced, "Another connection for this device replaced this one.")),
                        ).await;
                    }
                    Some(CloseRequest::Abrupt) | None => {}
                }
                break 'connection;
            }
            () = &mut hello_deadline, if registered.is_none() => {
                send_close(
                    &mut sink,
                    4408,
                    "invalid_message",
                    Some((ErrorCode::InvalidMessage, "No hello in time.")),
                ).await;
                break 'connection;
            }
            changed = pause_changes.changed() => {
                if changed.is_err() {
                    break 'connection;
                }
            }
            incoming = source.next(), if !core.is_paused(registered.as_ref()) => {
                let Some(Ok(message)) = incoming else {
                    break 'connection;
                };
                match message {
                    Message::Text(text) => {
                        let parsed = serde_json::from_str::<ClientMessage>(text.as_ref());
                        if registered.is_none() {
                            let Ok(ClientMessage::Hello { device: hello }) = parsed else {
                                send_close(
                                    &mut sink,
                                    4400,
                                    "invalid_message",
                                    Some((ErrorCode::InvalidMessage, "The first message must be hello.")),
                                ).await;
                                break 'connection;
                            };
                            if !well_formed_device(&hello) {
                                send_close(
                                    &mut sink,
                                    4400,
                                    "invalid_message",
                                    Some((ErrorCode::InvalidMessage, "The first message must be hello.")),
                                ).await;
                                break 'connection;
                            }
                            if hello.device_id != claims.device_id
                                || hello.public_key.device_id() != hello.device_id
                            {
                                send_close(
                                    &mut sink,
                                    4401,
                                    "unauthorized",
                                    Some((ErrorCode::Unauthorized, "The relay token does not match this device.")),
                                ).await;
                                break 'connection;
                            }
                            if hello.kind() != claims.kind.unwrap_or_default() {
                                send_close(
                                    &mut sink,
                                    4401,
                                    "unauthorized",
                                    Some((ErrorCode::Unauthorized, "The relay token does not match this device kind.")),
                                ).await;
                                break 'connection;
                            }
                            let registration = match core.register(hello.clone(), outbound.clone(), close.clone()) {
                                Ok(registration) => registration,
                                Err(RegisterError::TooManyDevices) => {
                                    send_close(
                                        &mut sink,
                                        4429,
                                        "too_many_devices",
                                        Some((ErrorCode::TooManyDevices, "An account can connect at most 32 devices at once.")),
                                    ).await;
                                    break 'connection;
                                }
                            };
                            registered = Some((hello.device_id.clone(), registration.generation));
                            device = Some(hello.clone());
                            if let Some(replaced) = registration.replaced {
                                replaced.send_replace(Some(CloseRequest::Replaced));
                            }
                            let ready = ServerMessage::Ready {
                                device_id: hello.device_id.clone(),
                                features: vec![FEATURE_DEVICE_KIND.to_owned()],
                                peers: registration.peers,
                            };
                            let Ok(ready_text) = serde_json::to_string(&ready) else {
                                close.send_replace(Some(CloseRequest::Abrupt));
                                break 'connection;
                            };
                            if !matches!(
                                tokio::time::timeout(
                                    CLOSE_WRITE_TIMEOUT,
                                    sink.send(Message::Text(ready_text.into())),
                                )
                                .await,
                                Ok(Ok(()))
                            )
                            {
                                close.send_replace(Some(CloseRequest::Abrupt));
                                break 'connection;
                            }
                            if let Ok(peer) = serde_json::to_value(&hello) {
                                for recipient in registration.recipients {
                                    send_or_close(
                                        &recipient,
                                        Outbound::Control(ServerMessage::PeerOnline {
                                            peer: peer.clone(),
                                        }),
                                    );
                                }
                            }
                            continue;
                        }

                        let current_registration = registered.clone();
                        match parsed {
                            Ok(ClientMessage::Hello { .. }) => {
                                queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Already said hello.");
                            }
                            Ok(ClientMessage::Ping { sent_at }) => {
                                queue_control_or_close(
                                    &outbound,
                                    &close,
                                    ServerMessage::Pong { sent_at },
                                );
                            }
                            Ok(ClientMessage::DeviceUpdate { device: update }) => {
                                let elapsed = last_update_refill.elapsed().as_secs_f64();
                                update_tokens = (update_tokens + elapsed).min(10.0);
                                last_update_refill = Instant::now();
                                if update_tokens < 1.0 {
                                    queue_error(&outbound, &close, ErrorCode::RateLimited, "Too many device updates; this one was dropped.");
                                    continue;
                                }
                                update_tokens -= 1.0;
                                if !well_formed_device(&update) {
                                    queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Unrecognized message.");
                                    continue;
                                }
                                let Some(current) = device.as_ref() else {
                                    continue;
                                };
                                if update.device_id != current.device_id
                                    || update.public_key != current.public_key
                                    || update.public_key.device_id() != update.device_id
                                    || update.kind() != current.kind()
                                {
                                    queue_error(
                                        &outbound,
                                        &close,
                                        ErrorCode::InvalidMessage,
                                        "A device update cannot change the device identity.",
                                    );
                                    continue;
                                }
                                if let Some((device_id, generation)) = current_registration {
                                    let recipients = core.update(&device_id, generation, update.clone());
                                    device = Some(update.clone());
                                    if let Ok(peer) = serde_json::to_value(&update) {
                                        for recipient in recipients {
                                            send_or_close(
                                                &recipient,
                                                Outbound::Control(ServerMessage::PeerOnline {
                                                    peer: peer.clone(),
                                                }),
                                            );
                                        }
                                    }
                                }
                            }
                            Err(_) => {
                                queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Unrecognized message.");
                            }
                        }
                    }
                    Message::Binary(bytes) => {
                        let Some((source_id, _generation)) = registered.as_ref() else {
                            send_close(
                                &mut sink,
                                4400,
                                "invalid_message",
                                Some((ErrorCode::InvalidMessage, "The first message must be hello.")),
                            ).await;
                            break 'connection;
                        };
                        let Some((destination_id, payload)) = frames::decode(bytes.as_ref()) else {
                            queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Malformed data frame.");
                            continue;
                        };
                        if payload.len() < 16 {
                            queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Malformed data frame.");
                            continue;
                        }
                        let Ok(rewritten) = frames::encode(source_id, payload.to_vec()) else {
                            queue_error(&outbound, &close, ErrorCode::InvalidMessage, "Malformed data frame.");
                            continue;
                        };
                        let delivered = core.destination(&destination_id).is_some_and(|entry| {
                            try_send(&entry, Outbound::Binary(rewritten))
                        });
                        if !delivered {
                            queue_control_or_close(
                                &outbound,
                                &close,
                                ServerMessage::Undeliverable {
                                    device_id: destination_id,
                                },
                            );
                        }
                    }
                    Message::Ping(_) => {
                        if !matches!(
                            tokio::time::timeout(CLOSE_WRITE_TIMEOUT, sink.flush()).await,
                            Ok(Ok(()))
                        ) {
                            break 'connection;
                        }
                    }
                    Message::Close(_) => break 'connection,
                    Message::Pong(_) | Message::Frame(_) => {}
                }
            }
            outgoing = outbound_rx.recv() => {
                let Some(outgoing) = outgoing else {
                    break 'connection;
                };
                let message = match outgoing {
                    Outbound::Control(control) => serde_json::to_string(&control)
                        .map(|text| Message::Text(text.into()))
                        .ok(),
                    Outbound::Binary(bytes) => Some(Message::Binary(bytes.into())),
                };
                let Some(message) = message else {
                    break 'connection;
                };
                if !matches!(
                    tokio::time::timeout(CLOSE_WRITE_TIMEOUT, sink.send(message)).await,
                    Ok(Ok(()))
                ) {
                    break 'connection;
                }
            }
        }
    }

    if let Some((device_id, generation)) = registered {
        for recipient in core.unregister(&device_id, generation) {
            send_or_close(
                &recipient,
                Outbound::Control(ServerMessage::PeerOffline {
                    device_id: device_id.clone(),
                }),
            );
        }
    }
}

fn well_formed_device(device: &DeviceInfo) -> bool {
    let name_length = device.name.encode_utf16().count();
    let version_length = device.app_version.encode_utf16().count();
    (1..=120).contains(&name_length) && (1..=64).contains(&version_length)
}

fn try_send(recipient: &ConnectionEntry, message: Outbound) -> bool {
    if recipient.outbound.try_send(message).is_ok() {
        true
    } else {
        recipient.close.send_replace(Some(CloseRequest::Abrupt));
        false
    }
}

fn send_or_close(recipient: &ConnectionEntry, message: Outbound) {
    let _ = try_send(recipient, message);
}

fn queue_control(sender: &mpsc::Sender<Outbound>, message: ServerMessage) -> bool {
    sender.try_send(Outbound::Control(message)).is_ok()
}

fn queue_control_or_close(
    sender: &mpsc::Sender<Outbound>,
    close: &watch::Sender<Option<CloseRequest>>,
    message: ServerMessage,
) {
    if !queue_control(sender, message) {
        close.send_replace(Some(CloseRequest::Abrupt));
    }
}

fn queue_error(
    sender: &mpsc::Sender<Outbound>,
    close: &watch::Sender<Option<CloseRequest>>,
    code: ErrorCode,
    message: &str,
) {
    if !queue_control(
        sender,
        ServerMessage::Error {
            code,
            message: message.to_owned(),
        },
    ) {
        close.send_replace(Some(CloseRequest::Abrupt));
    }
}

async fn send_close(
    sink: &mut futures::stream::SplitSink<StubSocket, Message>,
    code: u16,
    reason: &str,
    error: Option<(ErrorCode, &str)>,
) {
    if let Some((error_code, message)) = error
        && let Ok(text) = serde_json::to_string(&ServerMessage::Error {
            code: error_code,
            message: message.to_owned(),
        })
    {
        let _ =
            tokio::time::timeout(CLOSE_WRITE_TIMEOUT, sink.send(Message::Text(text.into()))).await;
    }
    let frame = CloseFrame {
        code: code.into(),
        reason: reason.into(),
    };
    let _ = tokio::time::timeout(CLOSE_WRITE_TIMEOUT, sink.send(Message::Close(Some(frame)))).await;
}
