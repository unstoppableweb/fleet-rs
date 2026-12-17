//! Connection task for the device relay (wire spec §2).
//!
//! One event-channel slot is reserved per attempt for its terminal event;
//! regular event delivery can use the remaining bounded capacity.

use std::{
    collections::{HashMap, VecDeque},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::{SinkExt as _, StreamExt as _};
use rustls::pki_types::ServerName;
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    net::TcpStream,
    sync::{Notify, mpsc, watch},
    time::{Instant, MissedTickBehavior, Sleep, interval_at, sleep, sleep_until, timeout},
};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::{client::generate_key, derive_accept_key},
        http::{
            HeaderMap, HeaderName, HeaderValue, Uri,
            header::{
                CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_EXTENSIONS, SEC_WEBSOCKET_PROTOCOL,
                UPGRADE,
            },
        },
        protocol::{CloseFrame, Message, Role, WebSocketConfig},
    },
};

use super::{
    CONNECT_PATH, DisconnectReason, EVENT_CAPACITY, MAX_FRAME_BYTES, MAX_QUEUED_BYTES, RelayError,
    RelayEvent, RelayOptions, RelaySendError, RelayStatus, SUBPROTOCOL, TOKEN_SUBPROTOCOL_PREFIX,
    TokenSource, address, backoff, control, frames,
};
use crate::device::{DeviceId, DeviceInfo};

const READY_TIMEOUT: Duration = Duration::from_secs(15);
const SILENCE_TIMEOUT: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(10);
const UPDATE_INTERVAL: Duration = Duration::from_secs(1);
const CONTROL_QUEUE_CAPACITY: usize = 16;
const MAX_SUBPROTOCOL_HEADER_BYTES: usize = 8 * 1_024;
/// The relay's own HTTP header limit (wire spec §1.4).
const MAX_RESPONSE_HEAD_BYTES: usize = 8 * 1_024;

type BoxedIo = Box<dyn AsyncRelayIo>;
type RelaySocket = WebSocketStream<BoxedIo>;

trait AsyncRelayIo: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T> AsyncRelayIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

/// A cloneable control handle for one relay identity.
#[derive(Clone)]
pub struct RelayHandle {
    outbound: Arc<OutboundQueue>,
    updates: watch::Sender<Option<DeviceInfo>>,
    reconnect: watch::Sender<()>,
    shutdown: watch::Sender<bool>,
    status: watch::Receiver<RelayStatus>,
}

impl std::fmt::Debug for RelayHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RelayHandle")
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct OutboundQueue {
    state: Mutex<OutboundState>,
    notify: Notify,
}

#[derive(Default)]
struct OutboundState {
    frames: VecDeque<Vec<u8>>,
    queued_bytes: usize,
    connected: bool,
    generation: u64,
}

impl OutboundQueue {
    fn state(&self) -> MutexGuard<'_, OutboundState> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn generation(&self) -> Result<u64, RelaySendError> {
        let state = self.state();
        if state.connected {
            Ok(state.generation)
        } else {
            Err(RelaySendError::NotConnected)
        }
    }

    fn enqueue(&self, generation: u64, frame: Vec<u8>) -> Result<(), RelaySendError> {
        let mut state = self.state();
        if !state.connected || state.generation != generation {
            return Err(RelaySendError::NotConnected);
        }
        let Some(next_bytes) = state.queued_bytes.checked_add(frame.len()) else {
            return Err(RelaySendError::QueueFull);
        };
        if next_bytes > MAX_QUEUED_BYTES {
            return Err(RelaySendError::QueueFull);
        }
        state.queued_bytes = next_bytes;
        state.frames.push_back(frame);
        drop(state);
        self.notify.notify_one();
        Ok(())
    }

    /// Counts `bytes` as queued before their frames exist, or refuses them
    /// whole: the caller then enqueues frames against the reservation.
    fn reserve(&self, bytes: usize) -> Result<u64, RelaySendError> {
        let mut state = self.state();
        if !state.connected {
            return Err(RelaySendError::NotConnected);
        }
        match state.queued_bytes.checked_add(bytes) {
            Some(next) if next <= MAX_QUEUED_BYTES => {
                state.queued_bytes = next;
                Ok(state.generation)
            }
            _ => Err(RelaySendError::QueueFull),
        }
    }

    fn enqueue_reserved(&self, generation: u64, frame: Vec<u8>) -> Result<(), RelaySendError> {
        let mut state = self.state();
        if !state.connected || state.generation != generation {
            return Err(RelaySendError::NotConnected);
        }
        state.frames.push_back(frame);
        drop(state);
        self.notify.notify_one();
        Ok(())
    }

    /// Returns unused reserved bytes; a reconnect since has already reset them.
    fn release(&self, generation: u64, bytes: usize) {
        let mut state = self.state();
        if state.generation == generation {
            state.queued_bytes = state.queued_bytes.saturating_sub(bytes);
        }
    }

    fn mark_connected(&self) {
        let mut state = self.state();
        state.generation = state.generation.wrapping_add(1);
        state.connected = true;
    }

    fn mark_disconnected(&self) {
        let mut state = self.state();
        if state.connected {
            state.generation = state.generation.wrapping_add(1);
        }
        state.connected = false;
        state.frames.clear();
        state.queued_bytes = 0;
        drop(state);
        self.notify.notify_waiters();
    }

    fn pop(&self) -> Option<Vec<u8>> {
        self.state().frames.pop_front()
    }

    fn finish_frame(&self, bytes: usize) {
        let mut state = self.state();
        state.queued_bytes = state.queued_bytes.saturating_sub(bytes);
    }

    async fn next_frame(&self) -> Vec<u8> {
        loop {
            if let Some(frame) = self.pop() {
                return frame;
            }
            self.notify.notified().await;
        }
    }
}

/// Spawns the relay task and returns its handle and bounded event stream.
pub fn connect<T: TokenSource>(
    options: RelayOptions,
    token_source: T,
) -> (RelayHandle, mpsc::Receiver<RelayEvent>) {
    let outbound = Arc::new(OutboundQueue::default());
    let (updates, updates_rx) = watch::channel(None);
    let (reconnect, reconnect_rx) = watch::channel(());
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (status_tx, status) = watch::channel(RelayStatus::Connecting);
    let (events_tx, events_rx) = mpsc::channel(EVENT_CAPACITY);

    tokio::spawn(run(
        options,
        token_source,
        RunChannels {
            outbound: Arc::clone(&outbound),
            updates: updates_rx,
            reconnect: reconnect_rx,
            shutdown: shutdown_rx,
            status: status_tx,
            events: events_tx,
        },
    ));

    (
        RelayHandle {
            outbound,
            updates,
            reconnect,
            shutdown,
            status,
        },
        events_rx,
    )
}

impl RelayHandle {
    /// Queues a frame without waiting, preserving call order.
    pub fn send(&self, to: &DeviceId, payload: Vec<u8>) -> Result<(), RelaySendError> {
        let generation = self.outbound.generation()?;
        let frame = frames::encode(to, payload)?;
        self.outbound.enqueue(generation, frame)
    }

    /// Reserves `bytes` of queue room for frames to be sent with the
    /// returned [`Reservation`], or fails without queuing anything
    /// ([`RelaySendError::QueueFull`] when the queue has no room now). Each
    /// frame takes its payload plus [`super::FRAME_HEADER_BYTES`].
    pub fn reserve(&self, bytes: usize) -> Result<Reservation<'_>, RelaySendError> {
        let generation = self.outbound.reserve(bytes)?;
        Ok(Reservation {
            queue: &self.outbound,
            generation,
            remaining: bytes,
        })
    }

    /// Coalesces the next presence update.
    pub fn update_device(&self, device: DeviceInfo) {
        self.updates.send_replace(Some(device));
    }

    /// Requests a fresh connection attempt immediately.
    pub fn reconnect_now(&self) {
        self.reconnect.send_replace(());
    }

    /// Watches this identity's current connection status.
    pub fn status(&self) -> watch::Receiver<RelayStatus> {
        self.status.clone()
    }

    /// Stops the connection task.
    pub fn shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    /// Drains queued frames for at most two seconds, then closes the socket
    /// and waits for the relay task. Call after stopping session producers.
    pub async fn shutdown_gracefully(&self) {
        #[cfg(feature = "testing")]
        crate::testing::HOLD_UNTIL_DRAIN.with(|hold| hold.send_replace(false));
        let _ = timeout(Duration::from_secs(2), async {
            while self.outbound.state().queued_bytes != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        self.shutdown();
        let mut status = self.status();
        while *status.borrow_and_update() != RelayStatus::Stopped {
            if status.changed().await.is_err() {
                break;
            }
        }
    }
}

/// Queue room held for a known set of frames ([`RelayHandle::reserve`]);
/// dropping it returns what was not used.
pub struct Reservation<'a> {
    queue: &'a OutboundQueue,
    generation: u64,
    remaining: usize,
}

impl std::fmt::Debug for Reservation<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Reservation")
            .field("remaining", &self.remaining)
            .finish_non_exhaustive()
    }
}

impl Reservation<'_> {
    /// Queues one frame out of the reservation, preserving call order.
    pub fn send(&mut self, to: &DeviceId, payload: Vec<u8>) -> Result<(), RelaySendError> {
        let frame = frames::encode(to, payload)?;
        let Some(remaining) = self.remaining.checked_sub(frame.len()) else {
            return Err(RelaySendError::QueueFull);
        };
        self.queue.enqueue_reserved(self.generation, frame)?;
        self.remaining = remaining;
        Ok(())
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.queue.release(self.generation, self.remaining);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryMode {
    Retry,
    Contested,
    Stop,
    Immediate,
}

struct Failure {
    reason: DisconnectReason,
    retry: RetryMode,
}

struct ReadyConnection {
    socket: RelaySocket,
    device_id: DeviceId,
    features: Vec<String>,
    peers: Vec<DeviceInfo>,
}

struct RunChannels {
    outbound: Arc<OutboundQueue>,
    updates: watch::Receiver<Option<DeviceInfo>>,
    reconnect: watch::Receiver<()>,
    shutdown: watch::Receiver<bool>,
    status: watch::Sender<RelayStatus>,
    events: mpsc::Sender<RelayEvent>,
}

struct ConnectedContext<'a> {
    device_id: &'a DeviceId,
    device: &'a mut DeviceInfo,
    peers: Vec<DeviceInfo>,
    outbound: &'a OutboundQueue,
    updates: &'a mut watch::Receiver<Option<DeviceInfo>>,
    reconnect: &'a mut watch::Receiver<()>,
    shutdown: &'a mut watch::Receiver<bool>,
    events: &'a mpsc::Sender<RelayEvent>,
}

async fn run<T: TokenSource>(options: RelayOptions, token_source: T, channels: RunChannels) {
    let RunChannels {
        outbound,
        mut updates,
        mut reconnect,
        mut shutdown,
        status,
        events,
    } = channels;
    let mut device = options.device.clone();
    let mut attempt = 0_u32;
    let mut failures = 0_u32;
    let mut contested = false;

    loop {
        if is_shutdown(&shutdown) || events.is_closed() {
            break;
        }
        apply_latest_device(&mut device, &mut updates);
        status.send_replace(connection_status(failures, contested));

        // Holding one channel slot guarantees this attempt can always publish
        // its terminal Disconnected event, even when regular events back up.
        let permit = match reserve_event_slot(&events, &mut shutdown, &mut reconnect).await {
            ReserveOutcome::Permit(permit) => permit,
            ReserveOutcome::Reconnect => {
                attempt = 0;
                failures = 0;
                contested = false;
                status.send_replace(RelayStatus::Connecting);
                continue;
            }
            ReserveOutcome::Shutdown | ReserveOutcome::EventsClosed => break,
        };
        // And one for `Ready`, so no socket opens until its first event fits:
        // a socket waiting on a full channel would go unserviced.
        let ready_permit = match reserve_event_slot(&events, &mut shutdown, &mut reconnect).await {
            ReserveOutcome::Permit(ready_permit) => ready_permit,
            ReserveOutcome::Reconnect => {
                attempt = 0;
                failures = 0;
                contested = false;
                status.send_replace(RelayStatus::Connecting);
                continue;
            }
            ReserveOutcome::Shutdown | ReserveOutcome::EventsClosed => break,
        };

        let ready = timeout(
            READY_TIMEOUT,
            connect_and_wait_ready(&options, &token_source, &device),
        );
        let result = tokio::select! {
            biased;
            _ = shutdown.changed() => AttemptResult::Shutdown,
            () = events.closed() => AttemptResult::Shutdown,
            changed = reconnect.changed() => {
                if changed.is_ok() {
                    AttemptResult::Reconnect
                } else {
                    AttemptResult::Shutdown
                }
            },
            result = ready => match result {
                Ok(Ok(connection)) => AttemptResult::Connection(Box::new(connection)),
                Ok(Err(failure)) => AttemptResult::Failure(failure),
                Err(_) => AttemptResult::Failure(Failure {
                    reason: DisconnectReason::ReadyTimeout,
                    retry: RetryMode::Retry,
                }),
            },
        };

        match result {
            AttemptResult::Shutdown => {
                outbound.mark_disconnected();
                status.send_replace(RelayStatus::Stopped);
                let _ = permit.send(RelayEvent::Disconnected(DisconnectReason::Shutdown));
                break;
            }
            AttemptResult::Reconnect => {
                outbound.mark_disconnected();
                attempt = 0;
                failures = 0;
                contested = false;
                status.send_replace(RelayStatus::Connecting);
                let _ = permit.send(RelayEvent::Disconnected(DisconnectReason::Reconnect));
                continue;
            }
            AttemptResult::Failure(failure) => {
                let action = finish_failure(
                    failure,
                    permit,
                    &outbound,
                    &status,
                    &mut attempt,
                    &mut failures,
                    &mut contested,
                );
                match action {
                    FailureAction::Backoff => {}
                    FailureAction::Immediate => continue,
                    FailureAction::Stop => break,
                }
            }
            AttemptResult::Connection(connection) => {
                let ReadyConnection {
                    mut socket,
                    device_id,
                    features,
                    peers,
                } = *connection;
                attempt = 0;
                failures = 0;
                contested = false;
                outbound.mark_connected();
                status.send_replace(RelayStatus::Connected);
                ready_permit.send(RelayEvent::Ready {
                    device_id: device_id.clone(),
                    features,
                    peers: peers.clone(),
                });

                let failure = run_connected(
                    &mut socket,
                    ConnectedContext {
                        device_id: &device_id,
                        device: &mut device,
                        peers,
                        outbound: &outbound,
                        updates: &mut updates,
                        reconnect: &mut reconnect,
                        shutdown: &mut shutdown,
                        events: &events,
                    },
                )
                .await;
                // Close the send gate and discard queued frames before any await.
                outbound.mark_disconnected();
                drop(socket);
                let action = finish_failure(
                    failure,
                    permit,
                    &outbound,
                    &status,
                    &mut attempt,
                    &mut failures,
                    &mut contested,
                );
                match action {
                    FailureAction::Backoff => {}
                    FailureAction::Immediate => continue,
                    FailureAction::Stop => break,
                }
            }
        }

        apply_latest_device(&mut device, &mut updates);
        let delay = backoff::delay(attempt, contested);
        attempt = attempt.saturating_add(1);
        match wait_before_retry(delay, &events, &mut reconnect, &mut shutdown).await {
            WaitOutcome::Elapsed => {}
            WaitOutcome::Reconnect => {
                attempt = 0;
                failures = 0;
                contested = false;
            }
            WaitOutcome::Shutdown => break,
        }
    }

    outbound.mark_disconnected();
    status.send_replace(RelayStatus::Stopped);
}

async fn reserve_event_slot(
    events: &mpsc::Sender<RelayEvent>,
    shutdown: &mut watch::Receiver<bool>,
    reconnect: &mut watch::Receiver<()>,
) -> ReserveOutcome {
    let reservation = events.clone().reserve_owned();
    tokio::pin!(reservation);
    tokio::select! {
        biased;
        result = &mut reservation => match result {
            Ok(permit) => ReserveOutcome::Permit(permit),
            Err(_) => ReserveOutcome::EventsClosed,
        },
        () = events.closed() => ReserveOutcome::EventsClosed,
        changed = shutdown.changed() => {
            let _ = changed;
            ReserveOutcome::Shutdown
        }
        changed = reconnect.changed() => {
            if changed.is_ok() {
                ReserveOutcome::Reconnect
            } else {
                ReserveOutcome::Shutdown
            }
        }
    }
}

enum AttemptResult {
    Shutdown,
    Reconnect,
    Failure(Failure),
    Connection(Box<ReadyConnection>),
}

enum ReserveOutcome {
    Permit(mpsc::OwnedPermit<RelayEvent>),
    Reconnect,
    Shutdown,
    EventsClosed,
}

#[derive(Debug, Clone, Copy)]
enum FailureAction {
    Backoff,
    Immediate,
    Stop,
}

enum PublishOutcome {
    Sent,
    Reconnect,
    Shutdown,
    EventsClosed,
}

enum WaitOutcome {
    Elapsed,
    Reconnect,
    Shutdown,
}

fn connection_status(failures: u32, contested: bool) -> RelayStatus {
    if contested {
        RelayStatus::Contested
    } else if failures >= 5 {
        RelayStatus::Unavailable
    } else {
        RelayStatus::Connecting
    }
}

fn is_shutdown(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow()
}

fn apply_latest_device(device: &mut DeviceInfo, updates: &mut watch::Receiver<Option<DeviceInfo>>) {
    if let Some(update) = updates.borrow_and_update().clone()
        && valid_update(device, &update)
    {
        *device = update;
    }
}

fn valid_update(current: &DeviceInfo, update: &DeviceInfo) -> bool {
    update.is_valid()
        && update.device_id == current.device_id
        && update.public_key == current.public_key
        && update.kind() == current.kind()
}

async fn wait_before_retry(
    delay: Duration,
    events: &mpsc::Sender<RelayEvent>,
    reconnect: &mut watch::Receiver<()>,
    shutdown: &mut watch::Receiver<bool>,
) -> WaitOutcome {
    let sleep = sleep(delay);
    tokio::pin!(sleep);
    tokio::select! {
        biased;
        changed = shutdown.changed() => {
            let _ = changed;
            WaitOutcome::Shutdown
        }
        () = events.closed() => WaitOutcome::Shutdown,
        changed = reconnect.changed() => {
            if changed.is_ok() {
                WaitOutcome::Reconnect
            } else {
                WaitOutcome::Shutdown
            }
        }
        () = &mut sleep => WaitOutcome::Elapsed,
    }
}

async fn connect_and_wait_ready<T: TokenSource>(
    options: &RelayOptions,
    token_source: &T,
    device: &DeviceInfo,
) -> Result<ReadyConnection, Failure> {
    let token = token_source.mint().await.map_err(|_| Failure {
        reason: DisconnectReason::Token,
        retry: RetryMode::Retry,
    })?;
    let checked = address::resolve_and_check(&token.relay_url, options.allow_loopback)
        .await
        .map_err(|error| address_failure(&error))?;
    let key = generate_key();
    let request = upgrade_request(&checked.url, &token.token, &key)?;
    let tcp = TcpStream::connect(checked.addr)
        .await
        .map_err(|_| network_failure())?;
    tcp.set_nodelay(true).map_err(|_| network_failure())?;
    let stream: BoxedIo = if checked.tls {
        let server_name = ServerName::try_from(checked.host.clone()).map_err(|_| Failure {
            reason: DisconnectReason::AddressPolicy,
            retry: RetryMode::Retry,
        })?;
        // The upgrade is HTTP/1.1, so say so in ALPN whatever the caller's list.
        let mut tls = (*options.tls).clone();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let connector = TlsConnector::from(Arc::new(tls));
        Box::new(
            connector
                .connect(server_name, tcp)
                .await
                .map_err(|_| network_failure())?,
        )
    } else {
        Box::new(tcp)
    };
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    let mut socket = upgrade(stream, &request, &key, config).await?;
    drop(request);
    drop(token);

    let hello = serde_json::to_string(&control::ClientMessage::Hello {
        device: device.clone(),
    })
    .map_err(|_| Failure {
        reason: DisconnectReason::Protocol,
        retry: RetryMode::Retry,
    })?;
    timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(hello.into())),
    )
    .await
    .map_err(|_| network_failure())?
    .map_err(|_| network_failure())?;

    let (device_id, features, peers) = wait_for_ready(&mut socket, &device.device_id).await?;
    Ok(ReadyConnection {
        socket,
        device_id,
        features,
        peers,
    })
}

/// The upgrade request, written by hand: tungstenite's client handshake logs
/// the whole request at trace level, and this one carries the relay token.
fn upgrade_request(
    url: &str,
    token: &str,
    key: &str,
) -> Result<zeroize::Zeroizing<String>, Failure> {
    let token_valid = !token.is_empty()
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    let protocol_header_length =
        SUBPROTOCOL.len() + 2 + TOKEN_SUBPROTOCOL_PREFIX.len() + token.len();
    if !token_valid || protocol_header_length > MAX_SUBPROTOCOL_HEADER_BYTES {
        return Err(Failure {
            reason: DisconnectReason::Token,
            retry: RetryMode::Retry,
        });
    }
    let uri: Uri = url.parse().map_err(|_| protocol_failure())?;
    let authority = uri.authority().ok_or_else(protocol_failure)?;
    Ok(zeroize::Zeroizing::new(format!(
        "GET {CONNECT_PATH} HTTP/1.1\r\nHost: {authority}\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Protocol: {SUBPROTOCOL}, {TOKEN_SUBPROTOCOL_PREFIX}{token}\r\n\r\n"
    )))
}

/// Sends the upgrade request and checks the response head, then hands the
/// stream (and any bytes read past the head) to tungstenite.
async fn upgrade(
    mut stream: BoxedIo,
    request: &str,
    key: &str,
    config: WebSocketConfig,
) -> Result<RelaySocket, Failure> {
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|_| network_failure())?;
    stream.flush().await.map_err(|_| network_failure())?;
    let mut buffer = Vec::with_capacity(1_024);
    let mut chunk = [0; 1_024];
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        if buffer.len() > MAX_RESPONSE_HEAD_BYTES {
            return Err(protocol_failure());
        }
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|_| network_failure())?;
        if read == 0 {
            return Err(network_failure());
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    check_upgrade_response(&buffer[..head_end], key)?;
    let rest = buffer.split_off(head_end);
    Ok(WebSocketStream::from_partially_read(stream, rest, Role::Client, Some(config)).await)
}

/// Accepts only a `101` with the WebSocket upgrade headers, the matching
/// accept key, exactly the v2 subprotocol and no extension.
fn check_upgrade_response(head: &[u8], key: &str) -> Result<(), Failure> {
    let head = std::str::from_utf8(head).map_err(|_| protocol_failure())?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.strip_prefix("HTTP/1.1 "))
        .filter(|rest| rest.len() == 3 || rest.as_bytes().get(3) == Some(&b' '))
        .and_then(|rest| rest.get(..3))
        .filter(|code| code.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(protocol_failure)?;
    if status != 101 {
        return Err(upgrade_status_failure(status));
    }
    let mut headers = HeaderMap::new();
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':').ok_or_else(protocol_failure)?;
        let name =
            HeaderName::from_bytes(name.trim().as_bytes()).map_err(|_| protocol_failure())?;
        let value = HeaderValue::from_str(value.trim()).map_err(|_| protocol_failure())?;
        headers.append(name, value);
    }
    let text = |name| {
        headers
            .get(name)
            .and_then(|value: &HeaderValue| value.to_str().ok())
    };
    let upgraded = text(UPGRADE).is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        && text(CONNECTION).is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
        && text(SEC_WEBSOCKET_ACCEPT) == Some(derive_accept_key(key.as_bytes()).as_str());
    if upgraded && valid_upgrade_response(&headers) {
        Ok(())
    } else {
        Err(protocol_failure())
    }
}

fn protocol_failure() -> Failure {
    Failure {
        reason: DisconnectReason::Protocol,
        retry: RetryMode::Retry,
    }
}

fn address_failure(error: &RelayError) -> Failure {
    match error {
        RelayError::AddressPolicy => Failure {
            reason: DisconnectReason::AddressPolicy,
            retry: RetryMode::Retry,
        },
        RelayError::Token => Failure {
            reason: DisconnectReason::Token,
            retry: RetryMode::Retry,
        },
        RelayError::Network => network_failure(),
        RelayError::Protocol => Failure {
            reason: DisconnectReason::Protocol,
            retry: RetryMode::Retry,
        },
    }
}

fn upgrade_status_failure(status: u16) -> Failure {
    Failure {
        reason: DisconnectReason::UpgradeRefused(status),
        retry: RetryMode::Retry,
    }
}

fn selected_subprotocol(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(SEC_WEBSOCKET_PROTOCOL).iter();
    values.next().and_then(|value| value.to_str().ok()) == Some(SUBPROTOCOL)
        && values.next().is_none()
}

fn valid_upgrade_response(headers: &HeaderMap) -> bool {
    selected_subprotocol(headers)
        && headers
            .get_all(SEC_WEBSOCKET_EXTENSIONS)
            .iter()
            .next()
            .is_none()
}

fn network_failure() -> Failure {
    Failure {
        reason: DisconnectReason::Network,
        retry: RetryMode::Retry,
    }
}

async fn wait_for_ready(
    socket: &mut RelaySocket,
    expected_device_id: &DeviceId,
) -> Result<(DeviceId, Vec<String>, Vec<DeviceInfo>), Failure> {
    loop {
        let Some(Ok(message)) = socket.next().await else {
            return Err(network_failure());
        };
        match message {
            Message::Text(text) => {
                let message = serde_json::from_str::<control::ServerMessage>(text.as_ref())
                    .map_err(|_| Failure {
                        reason: DisconnectReason::Protocol,
                        retry: RetryMode::Retry,
                    })?;
                match message {
                    control::ServerMessage::Ready {
                        device_id,
                        features,
                        peers,
                    } => {
                        if &device_id != expected_device_id {
                            return Err(Failure {
                                reason: DisconnectReason::Protocol,
                                retry: RetryMode::Retry,
                            });
                        }
                        let peers = peers
                            .into_iter()
                            .filter_map(|value| valid_peer(value, "ready.peers"))
                            .filter(|peer| peer.device_id != device_id)
                            .collect();
                        return Ok((device_id, features, peers));
                    }
                    control::ServerMessage::Error { code, .. } => {
                        match code {
                            control::ErrorCode::InvalidMessage
                            | control::ErrorCode::RateLimited
                            | control::ErrorCode::Unknown => {
                                // These text errors are advisory; wait for ready or a close.
                            }
                            _ => return Err(error_failure(code)),
                        }
                    }
                    control::ServerMessage::Unknown => {
                        tracing::debug!(reason = "unknown relay message before ready");
                    }
                    _ => {
                        return Err(Failure {
                            reason: DisconnectReason::Protocol,
                            retry: RetryMode::Retry,
                        });
                    }
                }
            }
            Message::Ping(payload) => {
                socket
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|_| network_failure())?;
            }
            Message::Close(frame) => return Err(close_failure(frame.as_ref())),
            Message::Binary(_) => {
                tracing::debug!(reason = "unexpected binary before ready");
            }
            Message::Pong(_) | Message::Frame(_) => {}
        }
    }
}

fn valid_peer(value: Value, source: &'static str) -> Option<DeviceInfo> {
    let peer = serde_json::from_value::<DeviceInfo>(value)
        .ok()
        .filter(DeviceInfo::is_valid);
    if peer.is_none() {
        tracing::debug!(reason = "invalid peer device info", source);
    }
    peer
}

fn error_failure(code: control::ErrorCode) -> Failure {
    match code {
        control::ErrorCode::Unauthorized => Failure {
            reason: DisconnectReason::Unauthorized,
            retry: RetryMode::Retry,
        },
        control::ErrorCode::InvalidMessage
        | control::ErrorCode::RateLimited
        | control::ErrorCode::Unknown => Failure {
            reason: DisconnectReason::Protocol,
            retry: RetryMode::Retry,
        },
        control::ErrorCode::Replaced => Failure {
            reason: DisconnectReason::Replaced,
            retry: RetryMode::Contested,
        },
        control::ErrorCode::TooManyDevices => Failure {
            reason: DisconnectReason::TooManyDevices,
            retry: RetryMode::Contested,
        },
    }
}

fn close_failure(frame: Option<&CloseFrame>) -> Failure {
    let code = frame.map_or(0, |frame| u16::from(frame.code));
    match code {
        1001 => Failure {
            reason: DisconnectReason::RelayShuttingDown,
            retry: RetryMode::Retry,
        },
        4401 => Failure {
            reason: DisconnectReason::Unauthorized,
            retry: RetryMode::Retry,
        },
        4409 => Failure {
            reason: DisconnectReason::Replaced,
            retry: RetryMode::Contested,
        },
        4429 => Failure {
            reason: DisconnectReason::TooManyDevices,
            retry: RetryMode::Contested,
        },
        4400 => Failure {
            reason: DisconnectReason::Protocol,
            retry: RetryMode::Retry,
        },
        4408 => Failure {
            reason: DisconnectReason::ReadyTimeout,
            retry: RetryMode::Retry,
        },
        _ => network_failure(),
    }
}

fn shutdown_failure() -> Failure {
    Failure {
        reason: DisconnectReason::Shutdown,
        retry: RetryMode::Stop,
    }
}

fn reconnect_failure() -> Failure {
    Failure {
        reason: DisconnectReason::Reconnect,
        retry: RetryMode::Immediate,
    }
}

async fn run_connected(socket: &mut RelaySocket, context: ConnectedContext<'_>) -> Failure {
    let ConnectedContext {
        device_id,
        device,
        peers,
        outbound,
        updates,
        reconnect,
        shutdown,
        events,
    } = context;
    let mut peers: HashMap<DeviceId, DeviceInfo> = peers
        .into_iter()
        .map(|peer| (peer.device_id.clone(), peer))
        .collect();
    let (mut sink, mut stream) = socket.split();
    let (control_tx, control_rx) = mpsc::channel(CONTROL_QUEUE_CAPACITY);
    let writer = write_connected(&mut sink, device, outbound, updates, control_rx);
    tokio::pin!(writer);
    let mut silence = Box::pin(sleep(SILENCE_TIMEOUT));

    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                let _ = changed;
                return shutdown_failure();
            }
            () = events.closed() => return shutdown_failure(),
            changed = reconnect.changed() => {
                if changed.is_ok() {
                    return reconnect_failure();
                }
                return shutdown_failure();
            }
            () = &mut silence => return Failure {
                reason: DisconnectReason::Silence,
                retry: RetryMode::Retry,
            },
            result = &mut writer => return result,
            incoming = stream.next() => {
                let Some(Ok(message)) = incoming else {
                    return network_failure();
                };
                match message {
                    Message::Text(text) => {
                        silence.as_mut().reset(Instant::now() + SILENCE_TIMEOUT);
                        let Ok(message) = serde_json::from_str::<control::ServerMessage>(text.as_ref()) else {
                            return Failure {
                                reason: DisconnectReason::Protocol,
                                retry: RetryMode::Retry,
                            };
                        };
                        match message {
                            control::ServerMessage::PeerOnline { peer } => {
                                if let Some(peer) = valid_peer(peer, "peer.online")
                                    && peer.device_id != *device_id
                                {
                                    peers.insert(peer.device_id.clone(), peer.clone());
                                    if let Err(failure) = publish_event(
                                        events,
                                        RelayEvent::PeerOnline(peer),
                                        shutdown,
                                        reconnect,
                                        &mut writer,
                                        &mut silence,
                                    )
                                    .await
                                    {
                                        return failure;
                                    }
                                }
                            }
                            control::ServerMessage::PeerOffline { device_id: peer_id } => {
                                if peer_id != *device_id {
                                    let _ = peers.remove(&peer_id);
                                    if let Err(failure) = publish_event(
                                        events,
                                        RelayEvent::PeerOffline(peer_id),
                                        shutdown,
                                        reconnect,
                                        &mut writer,
                                        &mut silence,
                                    )
                                    .await
                                    {
                                        return failure;
                                    }
                                }
                            }
                            control::ServerMessage::Undeliverable { device_id: peer_id } => {
                                peers.remove(&peer_id);
                                if let Err(failure) = publish_event(
                                    events,
                                    RelayEvent::Undeliverable(peer_id),
                                    shutdown,
                                    reconnect,
                                    &mut writer,
                                    &mut silence,
                                )
                                .await
                                {
                                    return failure;
                                }
                            }
                            control::ServerMessage::Pong { .. } => {}
                            control::ServerMessage::Error { code, .. } => match code {
                                control::ErrorCode::Unauthorized
                                | control::ErrorCode::Replaced
                                | control::ErrorCode::TooManyDevices => return error_failure(code),
                                control::ErrorCode::InvalidMessage
                                | control::ErrorCode::RateLimited
                                | control::ErrorCode::Unknown => {}
                            },
                            control::ServerMessage::Unknown => {
                                tracing::debug!(reason = "unknown relay message");
                            }
                            control::ServerMessage::Ready { .. } => return Failure {
                                reason: DisconnectReason::Protocol,
                                retry: RetryMode::Retry,
                            },
                        }
                    }
                    Message::Binary(bytes) => {
                        silence.as_mut().reset(Instant::now() + SILENCE_TIMEOUT);
                        if let Some((from, payload)) = frames::decode(bytes.as_ref()) {
                            if let Err(failure) = publish_event(
                                events,
                                RelayEvent::Data {
                                    from,
                                    payload: payload.to_vec(),
                                },
                                shutdown,
                                reconnect,
                                &mut writer,
                                &mut silence,
                            )
                            .await
                            {
                                return failure;
                            }
                        } else {
                            tracing::debug!(reason = "invalid relay data frame");
                        }
                    }
                    Message::Ping(payload) => {
                        if control_tx.try_send(Message::Pong(payload)).is_err() {
                            return network_failure();
                        }
                    }
                    Message::Close(frame) => return close_failure(frame.as_ref()),
                    Message::Pong(_) | Message::Frame(_) => {}
                }
            }
        }
    }
}

async fn write_connected<S>(
    sink: &mut S,
    device: &mut DeviceInfo,
    outbound: &OutboundQueue,
    updates: &mut watch::Receiver<Option<DeviceInfo>>,
    mut control: mpsc::Receiver<Message>,
) -> Failure
where
    S: futures::Sink<Message> + Unpin,
{
    let mut pings = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
    pings.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut pending_update = latest_update(device, updates);
    let mut last_update_sent: Option<Instant> = None;

    loop {
        let update_deadline =
            last_update_sent.map_or_else(Instant::now, |sent| sent + UPDATE_INTERVAL);
        tokio::select! {
            biased;
            message = control.recv() => {
                let Some(message) = message else {
                    return shutdown_failure();
                };
                if !write_message(sink, message, Duration::from_secs(5)).await {
                    return network_failure();
                }
            }
            changed = updates.changed() => {
                if changed.is_err() {
                    return shutdown_failure();
                }
                pending_update = latest_update(device, updates);
            }
            () = sleep_until(update_deadline), if pending_update.is_some() => {
                // Re-read at the deadline so a simultaneous newer update wins.
                pending_update = latest_update(device, updates);
                if let Some(update) = pending_update.take() {
                    let Ok(text) = serde_json::to_string(&control::ClientMessage::DeviceUpdate {
                        device: update.clone(),
                    }) else {
                        return Failure {
                            reason: DisconnectReason::Protocol,
                            retry: RetryMode::Retry,
                        };
                    };
                    if !write_message(sink, Message::Text(text.into()), Duration::from_secs(5)).await {
                        return network_failure();
                    }
                    *device = update;
                    last_update_sent = Some(Instant::now());
                }
            }
            _ = pings.tick() => {
                let sent_at = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0.0, |duration| duration.as_secs_f64() * 1_000.0);
                let Ok(text) = serde_json::to_string(&control::ClientMessage::Ping { sent_at }) else {
                    return Failure {
                        reason: DisconnectReason::Protocol,
                        retry: RetryMode::Retry,
                    };
                };
                if !write_message(sink, Message::Text(text.into()), Duration::from_secs(5)).await {
                    return network_failure();
                }
            }
            frame = outbound.next_frame() => {
                #[cfg(feature = "testing")]
                if device.kind.is_none() {
                    let mut hold = crate::testing::HOLD_UNTIL_DRAIN.with(watch::Sender::subscribe);
                    let _ = hold.wait_for(|held| !*held).await;
                }
                let frame_bytes = frame.len();
                let sent = write_message(
                    sink,
                    Message::Binary(frame.into()),
                    Duration::from_secs(30),
                ).await;
                outbound.finish_frame(frame_bytes);
                if !sent {
                    return network_failure();
                }
            }
        }
    }
}

async fn write_message<S>(sink: &mut S, message: Message, limit: Duration) -> bool
where
    S: futures::Sink<Message> + Unpin,
{
    matches!(timeout(limit, sink.send(message)).await, Ok(Ok(())))
}

fn latest_update(
    current: &DeviceInfo,
    updates: &mut watch::Receiver<Option<DeviceInfo>>,
) -> Option<DeviceInfo> {
    updates
        .borrow_and_update()
        .clone()
        .filter(|update| valid_update(current, update) && update != current)
}

/// Delivers one event while connected. A full event channel pauses reading
/// only: the writer (pings, outbound frames) keeps running meanwhile, and the
/// silence clock restarts afterwards, since not reading was this side's choice.
async fn publish_event<W: Future<Output = Failure>>(
    events: &mpsc::Sender<RelayEvent>,
    event: RelayEvent,
    shutdown: &mut watch::Receiver<bool>,
    reconnect: &mut watch::Receiver<()>,
    writer: &mut Pin<&mut W>,
    silence: &mut Pin<Box<Sleep>>,
) -> Result<(), Failure> {
    let outcome = tokio::select! {
        biased;
        failure = writer.as_mut() => return Err(failure),
        outcome = publish(events, event, shutdown, reconnect) => outcome,
    };
    silence.as_mut().reset(Instant::now() + SILENCE_TIMEOUT);
    match outcome {
        PublishOutcome::Sent => Ok(()),
        PublishOutcome::Reconnect => Err(reconnect_failure()),
        PublishOutcome::Shutdown | PublishOutcome::EventsClosed => Err(shutdown_failure()),
    }
}

async fn publish(
    events: &mpsc::Sender<RelayEvent>,
    event: RelayEvent,
    shutdown: &mut watch::Receiver<bool>,
    reconnect: &mut watch::Receiver<()>,
) -> PublishOutcome {
    tokio::select! {
        biased;
        changed = shutdown.changed() => {
            let _ = changed;
            PublishOutcome::Shutdown
        }
        changed = reconnect.changed() => {
            if changed.is_ok() {
                PublishOutcome::Reconnect
            } else {
                PublishOutcome::Shutdown
            }
        }
        () = events.closed() => PublishOutcome::EventsClosed,
        result = events.send(event) => {
            if result.is_ok() {
                PublishOutcome::Sent
            } else {
                PublishOutcome::EventsClosed
            }
        }
    }
}

fn finish_failure(
    failure: Failure,
    permit: mpsc::OwnedPermit<RelayEvent>,
    outbound: &OutboundQueue,
    status: &watch::Sender<RelayStatus>,
    attempt: &mut u32,
    failures: &mut u32,
    contested: &mut bool,
) -> FailureAction {
    outbound.mark_disconnected();
    tracing::debug!(reason = %failure.reason, attempt, "relay connection attempt ended");
    let retry = failure.retry;
    match retry {
        RetryMode::Stop => {
            status.send_replace(RelayStatus::Stopped);
        }
        RetryMode::Immediate => {
            *attempt = 0;
            *failures = 0;
            *contested = false;
            status.send_replace(RelayStatus::Connecting);
        }
        RetryMode::Contested => {
            *contested = true;
            *failures = failures.saturating_add(1);
            status.send_replace(connection_status(*failures, *contested));
        }
        RetryMode::Retry => {
            *failures = failures.saturating_add(1);
            status.send_replace(connection_status(*failures, *contested));
        }
    }

    let _ = permit.send(RelayEvent::Disconnected(failure.reason));

    match retry {
        RetryMode::Stop => FailureAction::Stop,
        RetryMode::Immediate => FailureAction::Immediate,
        RetryMode::Retry | RetryMode::Contested => FailureAction::Backoff,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upgrade_request_offers_exact_protocol_and_token_values() {
        let request = upgrade_request("wss://relay.example/v2/connect", "opaque_token-1", "key")
            .unwrap_or_else(|_| panic!("valid test request was rejected"));
        assert!(request.starts_with("GET /v2/connect HTTP/1.1\r\nHost: relay.example\r\n"));
        assert!(request.contains(
            "\r\nSec-WebSocket-Protocol: canopy-device-relay.v2, canopy-relay-token.opaque_token-1\r\n"
        ));
        assert!(!request.contains("Sec-WebSocket-Extensions"));
        assert!(upgrade_request("wss://relay.example/v2/connect", "bad token", "key").is_err());
    }

    #[test]
    fn upgrade_response_needs_101_the_accept_key_and_the_v2_protocol() {
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let ok = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {}\r\nSec-WebSocket-Protocol: canopy-device-relay.v2\r\n\r\n",
            derive_accept_key(key.as_bytes())
        );
        assert!(check_upgrade_response(ok.as_bytes(), key).is_ok());
        assert!(check_upgrade_response(ok.as_bytes(), "other key").is_err());
        let no_protocol = ok.replace("Sec-WebSocket-Protocol: canopy-device-relay.v2\r\n", "");
        assert!(check_upgrade_response(no_protocol.as_bytes(), key).is_err());
        let bad_status = ok.replacen("HTTP/1.1 101 ", "HTTP/1.1 1010 ", 1);
        assert!(check_upgrade_response(bad_status.as_bytes(), key).is_err());
        let refused = check_upgrade_response(b"HTTP/1.1 401 Unauthorized\r\n\r\n", key);
        assert_eq!(
            refused.map_err(|failure| failure.reason),
            Err(DisconnectReason::UpgradeRefused(401))
        );
    }

    #[test]
    fn client_requires_the_exact_selected_subprotocol() {
        let mut headers = HeaderMap::new();
        headers.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("canopy-device-relay.v2"),
        );
        assert!(selected_subprotocol(&headers));
        assert!(valid_upgrade_response(&headers));

        headers.append(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("canopy-device-relay.v2"),
        );
        assert!(!selected_subprotocol(&headers));
        assert!(!valid_upgrade_response(&headers));

        headers.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("canopy-device-relay.v2, other"),
        );
        assert!(!selected_subprotocol(&headers));
        headers.insert(SEC_WEBSOCKET_PROTOCOL, HeaderValue::from_static("other"));
        assert!(!selected_subprotocol(&headers));

        headers.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("canopy-device-relay.v2"),
        );
        headers.insert(
            SEC_WEBSOCKET_EXTENSIONS,
            HeaderValue::from_static("permessage-deflate"),
        );
        assert!(!valid_upgrade_response(&headers));
    }

    #[test]
    fn close_codes_preserve_contested_replacement_and_reconnect_other_closes() {
        let replaced = CloseFrame {
            code: 4409_u16.into(),
            reason: "replaced".into(),
        };
        let failure = close_failure(Some(&replaced));
        assert_eq!(failure.reason, DisconnectReason::Replaced);
        assert_eq!(failure.retry, RetryMode::Contested);

        for (code, reason) in [
            (1001, DisconnectReason::RelayShuttingDown),
            (4401, DisconnectReason::Unauthorized),
            (4400, DisconnectReason::Protocol),
            (4408, DisconnectReason::ReadyTimeout),
            (1000, DisconnectReason::Network),
        ] {
            let close = CloseFrame {
                code: code.into(),
                reason: "test".into(),
            };
            let failure = close_failure(Some(&close));
            assert_eq!(failure.reason, reason, "close code {code}");
            assert_eq!(failure.retry, RetryMode::Retry, "close code {code}");
        }
    }

    #[test]
    fn queued_sends_cannot_cross_connection_generations() {
        let outbound = OutboundQueue::default();
        outbound.mark_connected();
        let Ok(old_generation) = outbound.generation() else {
            panic!("connected queue was rejected");
        };
        outbound.mark_disconnected();
        outbound.mark_connected();

        assert_eq!(
            outbound.enqueue(old_generation, vec![0; 24]),
            Err(RelaySendError::NotConnected)
        );
    }
}
