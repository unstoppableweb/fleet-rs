//! A relay host with daemon-owned pairing decisions and admission leases.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fleet_core::remote::{
    LeaseEnd, MessagingChannel, MintFailure, PairingOutcome, PairingRequest, RemoteErrorReason,
    RemoteKind, RemoteState, valid_slack_id,
};
use fleet_relay::{
    DeviceInfo, DeviceKind, Platform,
    codec::Value,
    delegation::{self, FirstPartyClient, HOSTED_DELEGATION_MAX_MS},
    handshake::{AuthRequest, Authorizer, DelegatedGrant, DelegationClaim, Grant, Purpose},
    manager::{self, IncomingSession, ManagerOptions},
    relay::{self, RelayError, RelayOptions, RelayStatus, RelayToken, TokenSource},
    rpc::{self, CloseReason, Handler, RemoteError, RpcOptions, Transport, codes},
    session::{self, Compatibility, EndReason, HostFeatures, HostInfo},
};
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};

use crate::{
    HostEnv, Lease,
    channels::{self, Reply},
    mirror::{Mirror, lock},
    outbound::{HostInput, Outbound, QueuedTransport},
};

/// Mobile waits for Phase 08; desktop is never served.
const SERVED_KINDS: &[RemoteKind] = &[RemoteKind::Browser, RemoteKind::Hosted];
/// Fleet serves UUID worktree identities; raise this number only when the matching feature is served.
pub const HOST_PROTOCOL_VERSION: u32 = 29;

/// Starts the Remote Control host while the daemon permits it to run.
#[derive(Debug)]
pub struct Host;

/// Owns one host run. Dropping it also requests shutdown.
#[derive(Debug)]
pub struct HostHandle {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Host {
    /// Connects with a fresh token per attempt; mirrors rows only for eligible controllers.
    pub fn start<E: HostEnv>(env: Arc<E>) -> HostHandle {
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run(env, stopped));
        HostHandle { stop, task }
    }
}

impl HostHandle {
    /// Ends live sessions before closing the relay, and waits for completion.
    pub async fn stop(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
    }
}

struct EnvTokens<E> {
    env: Arc<E>,
    token_problem: Arc<AtomicBool>,
}

impl<E: HostEnv> TokenSource for EnvTokens<E> {
    async fn mint(&self) -> Result<RelayToken, RelayError> {
        match self.env.mint_token().await {
            Ok(token) => {
                self.token_problem.store(false, Ordering::Relaxed);
                Ok(RelayToken {
                    token: token.token,
                    relay_url: token.relay_url,
                })
            }
            Err(failure) => {
                let state = match failure {
                    MintFailure::SignedOut => RemoteState::SignedOut,
                    MintFailure::Refused { code } => RemoteState::Error {
                        reason: RemoteErrorReason::RelayTokenRefused,
                        detail: code,
                    },
                    MintFailure::Unavailable => RemoteState::Error {
                        reason: RemoteErrorReason::RelayUnreachable,
                        detail: None,
                    },
                };
                self.token_problem.store(true, Ordering::Relaxed);
                self.env.report_state(state);
                Err(RelayError::Token)
            }
        }
    }
}

struct EnvAuthorizer<E>(Arc<E>);

impl<E: HostEnv> Authorizer for EnvAuthorizer<E> {
    fn authorize(&self, request: AuthRequest<'_>) -> impl Future<Output = Option<Grant>> + Send {
        std::future::ready(self.grant(request))
    }
}

impl<E: HostEnv> EnvAuthorizer<E> {
    fn grant(&self, request: AuthRequest<'_>) -> Option<Grant> {
        if !request.presence.relay_binds_kind {
            return None;
        }
        let kind = request.presence.device?.kind();
        let remote_kind = remote_kind(kind);
        if !SERVED_KINDS.contains(&remote_kind) {
            return None;
        }
        let delegated = match request.delegation {
            DelegationClaim::Invalid => return None,
            DelegationClaim::Valid(claim) => {
                if request.purpose != Purpose::Control
                    || kind != DeviceKind::Hosted
                    || claim.session_public_key != *request.initiator_key
                {
                    return None;
                }
                let now = now_ms();
                if claim.expires_at_ms <= now
                    || claim.expires_at_ms > now.saturating_add(HOSTED_DELEGATION_MAX_MS)
                    || !delegation::verify_signature(&claim)
                {
                    return None;
                }
                let root = self
                    .0
                    .pinned_by_key(&claim.root_public_key.to_base64url())?;
                if root.kind != RemoteKind::Hosted {
                    return None;
                }
                Some(DelegatedGrant {
                    root_device: fleet_relay::DeviceId::parse(&root.device_id).ok()?,
                    root_key: claim.root_public_key,
                    expires_at_ms: claim.expires_at_ms,
                    first_party_client: claim.first_party_client,
                })
            }
            DelegationClaim::Absent => {
                if request.purpose == Purpose::Control {
                    let pin = self.0.pinned(request.peer.as_str())?;
                    if pin.device_id != request.peer.as_str()
                        || pin.public_key != request.initiator_key.to_base64url()
                        || pin.kind != remote_kind
                    {
                        return None;
                    }
                }
                None
            }
        };
        Some(Grant {
            kind,
            kind_authenticated: true,
            delegated,
        })
    }
}

fn remote_kind(kind: DeviceKind) -> RemoteKind {
    match kind {
        DeviceKind::Browser => RemoteKind::Browser,
        DeviceKind::Hosted => RemoteKind::Hosted,
        DeviceKind::Mobile => RemoteKind::Mobile,
        DeviceKind::Desktop => RemoteKind::Desktop,
    }
}

async fn run<E: HostEnv>(env: Arc<E>, mut stopped: oneshot::Receiver<()>) {
    env.report_state(RemoteState::Connecting);
    let identity = env.identity();
    let mut names = env.name();
    let mut device = DeviceInfo {
        device_id: identity.device_id(),
        public_key: *identity.public_key(),
        name: names.borrow_and_update().clone(),
        platform: Platform::current(),
        app_version: app_version(),
        kind: None,
        accepts_remote_control: true,
    };
    let trust = env.relay_trust();
    let token_problem = Arc::new(AtomicBool::new(false));
    let (relay, events) = relay::connect(
        RelayOptions {
            tls: trust.tls,
            allow_loopback: trust.allow_loopback,
            device: device.clone(),
        },
        EnvTokens {
            env: Arc::clone(&env),
            token_problem: Arc::clone(&token_problem),
        },
    );
    let mut status = relay.status();
    let (manager, mut incoming) = manager::spawn(
        identity,
        relay.clone(),
        events,
        EnvAuthorizer(Arc::clone(&env)),
        ManagerOptions::default(),
    );
    let (shutdown, shutdown_rx) = watch::channel(false);
    // Futures are polled by the host: only RPC owns a task per live session.
    let mut sessions = FuturesUnordered::<BoxFuture<'static, ()>>::new();
    let (mirror, mirror_task) = Mirror::start(Arc::clone(&env));
    let (outbound, writer) = Outbound::start();
    let mut names_open = true;
    loop {
        tokio::select! {
            biased;
            _ = &mut stopped => break,
            changed = status.changed() => {
                if changed.is_err() { break; }
                let next = *status.borrow_and_update();
                let state = match next {
                    RelayStatus::Connected => Some(RemoteState::Online),
                    RelayStatus::Contested => Some(RemoteState::Error { reason: RemoteErrorReason::IdentityInUse, detail: None }),
                    RelayStatus::Unavailable if !token_problem.load(Ordering::Relaxed) => Some(RemoteState::Error { reason: RemoteErrorReason::RelayUnreachable, detail: None }),
                    RelayStatus::Connecting if !token_problem.load(Ordering::Relaxed) => Some(RemoteState::Connecting),
                    _ => None,
                };
                if let Some(state) = state { env.report_state(state); }
            }
            changed = names.changed(), if names_open => {
                names_open = changed.is_ok();
                if names_open {
                    device.name.clone_from(&names.borrow_and_update());
                    relay.update_device(device.clone());
                }
            }
            session = incoming.recv() => {
                let Some(session) = session else { break; };
                if let Some(future) = serve(Arc::clone(&env), session, shutdown_rx.clone(), mirror.clone(), outbound.clone()) {
                    sessions.push(future);
                }
            }
            Some(()) = sessions.next(), if !sessions.is_empty() => {}
        }
    }
    // Stop admitting before closing the established sessions.
    incoming.close();
    while let Ok(session) = incoming.try_recv() {
        if let Some(future) = serve(
            Arc::clone(&env),
            session,
            shutdown_rx.clone(),
            mirror.clone(),
            outbound.clone(),
        ) {
            sessions.push(future);
        }
    }
    shutdown.send_replace(true);
    while sessions.next().await.is_some() {}
    mirror_task.stop().await;
    writer.stop().await;
    relay.shutdown_gracefully().await;
    manager.shutdown_and_wait().await;
}

fn serve<E: HostEnv>(
    env: Arc<E>,
    incoming: IncomingSession,
    mut shutdown: watch::Receiver<bool>,
    mirror: Mirror,
    outbound: Outbound,
) -> Option<BoxFuture<'static, ()>> {
    let grant = incoming.grant.filter(|grant| {
        grant.kind_authenticated && SERVED_KINDS.contains(&remote_kind(grant.kind))
    });
    let Some(grant) = grant else {
        incoming.secure_session.close(CloseReason::Revoked);
        return None;
    };
    let (peer, public_key) = match &grant.delegated {
        Some(delegated) => (
            delegated.root_device.to_string(),
            delegated.root_key.to_base64url(),
        ),
        None => (incoming.peer.to_string(), incoming.peer_key.to_base64url()),
    };
    let expires_at_ms = grant
        .delegated
        .as_ref()
        .map(|delegated| delegated.expires_at_ms);
    let lease: Option<Arc<dyn Lease>> = if incoming.purpose == Purpose::Control {
        if let Ok(lease) = env.admit(&peer, &public_key, remote_kind(grant.kind)) {
            Some(Arc::from(lease))
        } else {
            incoming.secure_session.close(CloseReason::Revoked);
            return None;
        }
    } else {
        None
    };
    let handler = Arc::new(HostHandler {
        env,
        session: incoming.secure_session.clone(),
        purpose: incoming.purpose,
        kind: grant.kind,
        peer,
        expires_at_ms,
        first_party_client: grant.delegated.and_then(|grant| grant.first_party_client),
        transcript: incoming.transcript,
        public_key,
        sas: incoming.sas,
        lease: lease.clone(),
        asked: AtomicBool::new(false),
        compatible: AtomicU8::new(0),
        input: Arc::default(),
        revoking: AtomicBool::new(false),
        stopping: AtomicBool::new(false),
        eligibility_changes: watch::channel(()).0,
        mirror: mirror.clone(),
    });
    let access = Arc::clone(&handler);
    // Every successful reply of a control session (the install id, a hello
    // answer, a snapshot) passes the access check at relay admission; the
    // revoke reply is exempt (see `outbound`).
    let replies = Arc::clone(&handler);
    let transport = outbound.session_with_replies(
        incoming.secure_session,
        move || access.push_eligible(),
        move || replies.purpose != Purpose::Control || replies.authorized_for_write(),
        Arc::clone(&handler.input),
    );
    let mut eligibility_changes = handler.eligibility_changes.subscribe();
    let mut changes = mirror.changes();
    let rpc = rpc::spawn(
        transport.clone(),
        incoming.inbound,
        BudgetedHandler {
            handler: Arc::clone(&handler),
            transport: transport.clone(),
        },
        RpcOptions::default(),
    );
    Some(Box::pin(async move {
        let mut eligibility = Eligibility {
            mirror,
            active: false,
        };
        let mut dirty = false;
        let mut next_push = tokio::time::Instant::now() + Duration::from_millis(500);
        let mut stop_by: Option<tokio::time::Instant> = None;
        let reason = loop {
            let eligible = handler.push_eligible();
            if eligible != eligibility.active {
                eligibility.mirror.eligible(eligible);
                eligibility.active = eligible;
            }
            tokio::select! {
                biased;
                _ = rpc.closed() => break None,
                // The refusal is queued first, then session.ended, then the close.
                // The precondition is read when the select! starts, so a
                // branch armed before a revoke began can still fire: the body
                // reads `revoking` again and loops. On re-entry the
                // precondition is false, so there is no busy loop, and the
                // other branches (the RPC close after the revoke reply, the
                // next change) are still polled.
                () = transport.refused(), if !handler.revoking.load(Ordering::Relaxed) => {
                    if handler.revoking.load(Ordering::Relaxed) {
                        continue;
                    }
                    break Some(handler.lost());
                },
                () = async { if !*shutdown.borrow() { let _ = shutdown.changed().await; } }, if stop_by.is_none() => {
                    // A pairing session that asked to pair (its reply is in
                    // flight or just sent) waits for that reply, so the person
                    // and the browser see one outcome. The reply closes the
                    // RPC after it is sent (see `close_after_response`), and
                    // `rpc.closed()` ends the loop; at most PAIRING_REPLY_WAIT.
                    if handler.purpose == Purpose::Pair && handler.asked.load(Ordering::Relaxed) {
                        handler.stopping.store(true, Ordering::Release);
                        stop_by = Some(tokio::time::Instant::now() + PAIRING_REPLY_WAIT);
                        continue;
                    }
                    break Some(EndReason::Disconnected);
                },
                () = async { if let Some(by) = stop_by { tokio::time::sleep_until(by).await; } }, if stop_by.is_some() => break Some(EndReason::Disconnected),
                () = async {
                    match expires_at_ms {
                        Some(expiry) => tokio::time::sleep(Duration::from_millis(expiry.saturating_sub(now_ms()))).await,
                        None => std::future::pending().await,
                    }
                } => break Some(EndReason::Disconnected),
                ended = async { match &lease { Some(lease) => lease.ended().await, None => std::future::pending().await } } => break Some(match ended {
                    LeaseEnd::Revoked => EndReason::Revoked,
                    LeaseEnd::Disconnected | LeaseEnd::Disabled => EndReason::Disconnected,
                }),
                // Once due, a push must win over a continuously changing row stream.
                () = tokio::time::sleep_until(next_push), if dirty && eligibility.active => {
                    let push = Value::object([
                        ("kind", Value::from("event")), ("name", Value::from("ipc.push")),
                        ("payload", Value::object([("channel", Value::from(channels::STALE)), ("args", Value::Array(Vec::new()))])),
                    ]);
                    if handler.mirror.push_stale(handler.push_eligible(), |view| transport.send_stale(&push, view)) { dirty = false; }
                    next_push = tokio::time::Instant::now() + outbound.push_interval();
                },
                _ = eligibility_changes.changed() => {},
                _ = changes.changed(), if eligibility.active => { dirty = true; },
            }
        };
        *lock(&handler.input.closed) = true;
        drop(eligibility);
        if let Some(reason) = reason {
            let _ = rpc
                .close_after_event(session::ENDED_EVENT, session::ended(reason))
                .await;
        }
        transport.close(rpc.closed().await);
        transport.closed().await;
    }))
}

fn input_open(session: &manager::SecureSession, input: &HostInput) -> bool {
    !*lock(&input.closed) && !session.is_closing()
}

struct HostHandler<E> {
    env: Arc<E>,
    session: manager::SecureSession,
    purpose: Purpose,
    kind: DeviceKind,
    peer: String,
    public_key: String,
    expires_at_ms: Option<u64>,
    first_party_client: Option<FirstPartyClient>,
    transcript: [u8; 32],
    sas: String,
    lease: Option<Arc<dyn Lease>>,
    asked: AtomicBool,
    compatible: AtomicU8,
    input: Arc<HostInput>,
    // A `pair.revoke` waits for the daemon: its reply must go out before a
    // refusal of another request can close the session.
    revoking: AtomicBool,
    // The host is stopping: a pairing reply closes the session after it.
    stopping: AtomicBool,
    eligibility_changes: watch::Sender<()>,
    mirror: Mirror,
}

impl<E: HostEnv> HostHandler<E> {
    fn info(&self) -> HostInfo {
        HostInfo {
            name: self.env.name().borrow().clone(),
            platform: Platform::current(),
            app_version: app_version(),
            protocol_version: HOST_PROTOCOL_VERSION,
            features: HostFeatures {
                controller_profiles: true,
                pairing_proof: true,
                hosted_delegation: true,
                pair_revoke: true,
            },
        }
    }

    fn still_authorized(&self) -> bool {
        self.authorized_for_write() && input_open(&self.session, &self.input)
    }

    fn authorized_for_write(&self) -> bool {
        self.owner().is_some()
    }

    fn owner(&self) -> Option<&str> {
        if self.input.can_reply() {
            return self
                .lease
                .as_ref()
                .filter(|link| link.pin_current() && link.end().is_none())
                .filter(|_| self.expires_at_ms.is_none_or(|expiry| now_ms() < expiry))
                .map(|link| link.id());
        }
        None
    }

    // An ended lease gives its own reason; an expired delegation disconnects;
    // a removed pin revokes.
    fn lost(&self) -> EndReason {
        match self.lease.as_ref().and_then(|lease| lease.end()) {
            Some(LeaseEnd::Revoked) => return EndReason::Revoked,
            Some(LeaseEnd::Disconnected | LeaseEnd::Disabled) => return EndReason::Disconnected,
            None => {}
        }
        if self.expires_at_ms.is_some_and(|expiry| now_ms() >= expiry) {
            EndReason::Disconnected
        } else {
            EndReason::Revoked
        }
    }

    fn push_eligible(&self) -> bool {
        self.purpose == Purpose::Control
            && self.first_party_client.is_none()
            && self.compatible.load(Ordering::Relaxed) == 1
            && (self.kind == DeviceKind::Browser
                || (self.kind == DeviceKind::Hosted && self.expires_at_ms.is_some()))
            && self.authorized_for_write()
    }

    // The undelegated hosted root can read only its pairing identity. The
    // install id is a hosted channel only: Canopy's browser allowlist does not
    // list it (`HOSTED_CONTROLLER_CHANNELS` alone does), and every kind's
    // served set is a strict subset of its Canopy allowlist.
    async fn invoke(&self, params: &Value) -> Result<Reply, RemoteError> {
        match params.get("channel").and_then(Value::as_str) {
            Some("remote-control:install-id") if self.kind == DeviceKind::Hosted => {
                Ok(Reply::Value(Value::object([(
                    "installId",
                    Value::String(self.env.install_id()),
                )])))
            }
            _ if self.kind == DeviceKind::Hosted && self.expires_at_ms.is_none() => {
                Err(channel_unavailable())
            }
            _ => channels::invoke(self.kind, params, &self.mirror).await,
        }
    }

    async fn pair(&self, params: &Value) -> Result<Value, RemoteError> {
        if self.asked.swap(true, Ordering::Relaxed) {
            return Err(RemoteError {
                message: "This connection already asked to pair.".to_owned(),
                code: None,
            });
        }
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .filter(|value| (1..=120).contains(&value.encode_utf16().count()));
        let platform = params
            .get("platform")
            .and_then(Value::as_str)
            .filter(|value| matches!(*value, "darwin" | "win32" | "linux"));
        let approved = if let (Some(name), Some(platform)) = (name, platform) {
            let request = PairingRequest {
                device_id: self.peer.clone(),
                public_key: self.public_key.clone(),
                kind: remote_kind(self.kind),
                name: name.to_owned(),
                platform: platform.to_owned(),
                code: self.sas.clone(),
            };
            let outcome = match params.get("proof") {
                Some(Value::String(proof)) if self.kind == DeviceKind::Browser => {
                    self.env
                        .pair_by_proof(request, self.transcript, proof.clone())
                        .await
                }
                // Hosted controllers pair by code only: a proof is ignored
                // and the person is asked.
                _ if self.kind == DeviceKind::Hosted => self.env.request_pairing(request).await,
                Some(_) => PairingOutcome::Declined,
                None => self.env.request_pairing(request).await,
            };
            outcome == PairingOutcome::Approved
        } else {
            false
        };
        let host = self.info();
        Ok(Value::object([
            ("approved", Value::Bool(approved)),
            ("name", Value::String(host.name)),
            ("platform", Value::String(host.platform.as_str().to_owned())),
        ]))
    }

    async fn request(
        self: &Arc<Self>,
        method: String,
        params: Value,
    ) -> Result<Reply, RemoteError> {
        if self.purpose == Purpose::Control && !self.still_authorized() {
            return Err(refused());
        }
        if method == session::HELLO_METHOD {
            let host = self.info();
            return if self.purpose == Purpose::Pair {
                session::pairing_hello(&params, &host).map(Reply::Value)
            } else {
                self.compatible.store(2, Ordering::Relaxed);
                self.eligibility_changes.send_replace(());
                let (answer, compatibility) = session::negotiate(&params, self.kind, &host)?;
                self.compatible.store(
                    if compatibility == Compatibility::Compatible {
                        1
                    } else {
                        2
                    },
                    Ordering::Relaxed,
                );
                self.eligibility_changes.send_replace(());
                Ok(Reply::Value(answer))
            };
        }
        if self.purpose == Purpose::Pair {
            return if method == "pair.request" {
                self.pair(&params).await.map(Reply::Value)
            } else {
                Err(RemoteError::unknown_method(&method))
            };
        }
        if self.compatible.load(Ordering::Relaxed) != 1 {
            return Err(RemoteError::new(
                codes::PROTOCOL_MISMATCH,
                "The remote protocol versions do not match.",
            ));
        }
        if let Some(client) = self.first_party_client {
            return first_party_reply(self, client, &method, &params).await;
        }
        match method.as_str() {
            "ipc.invoke" => self.invoke(&params).await,
            "pair.revoke" if matches!(&params, Value::Object(entries) if entries.is_empty()) => {
                let Some(lease) = &self.lease else {
                    return Err(RemoteError::new(
                        codes::CONTROLLER_REFUSED,
                        "The controller is not admitted.",
                    ));
                };
                {
                    let _guard = lock(&self.input.closed);
                    self.revoking.store(true, Ordering::Relaxed);
                    self.input.revoked.store(true, Ordering::Release);
                }
                self.eligibility_changes.send_replace(());
                let revoked = self.env.revoke(lease.as_ref()).await;
                // On success the RPC closes the session after this reply. On
                // failure a refusal may close it again.
                if revoked.is_err() {
                    self.revoking.store(false, Ordering::Relaxed);
                    self.eligibility_changes.send_replace(());
                }
                revoked
                    .map_err(|error| RemoteError::new("remote_revoke_failed", error.to_string()))?;
                Ok(Reply::Value(Value::object([(
                    "revoked",
                    Value::Bool(true),
                )])))
            }
            _ if self.kind == DeviceKind::Hosted => Err(channel_unavailable()),
            _ => Err(RemoteError::unknown_method(&method)),
        }
    }
}

#[cfg(test)]
mod slack_reply_tests;

#[cfg(test)]
async fn test_session() -> (
    fleet_relay::testing::stub_relay::StubRelay,
    fleet_relay::testing::controller::Controller,
    fleet_relay::testing::controller::Controller,
    manager::SecureSession,
) {
    use fleet_relay::testing::{controller::Controller, stub_relay::StubRelay};
    struct Admit;
    impl Authorizer for Admit {
        fn authorize(&self, _: AuthRequest<'_>) -> impl Future<Output = Option<Grant>> {
            std::future::ready(Some(Grant {
                kind: DeviceKind::Browser,
                kind_authenticated: true,
                delegated: None,
            }))
        }
    }
    let stub = StubRelay::start().await.unwrap();
    let kind = DeviceKind::Browser;
    let accept = Controller::with_authorizer(&stub, kind, Admit);
    let host = accept.await.unwrap();
    let client = Controller::new(&stub, kind).await.unwrap();
    let open = client.connect_raw(host.device_id().clone(), Purpose::Control, None);
    let incoming = open.await.unwrap();
    (stub, host, client, incoming.secure_session)
}

#[tokio::test]
async fn input_ends_before_the_queue_closes() {
    let (_stub, _host, _client, session) = test_session().await;
    let closed = HostInput::default();
    assert!(input_open(&session, &closed));
    *lock(&closed.closed) = true;
    assert!(!input_open(&session, &closed));
    *lock(&closed.closed) = false;
    session.close(CloseReason::Closed);
    assert!(!input_open(&session, &closed), "Input on closed session");
}

// How long a stopping host waits for an in-flight pairing reply. It fits in
// fleetd's five-second pre-shutdown budget. A pairing whose final save takes
// longer can still end with the browser disconnected.
const PAIRING_REPLY_WAIT: Duration = Duration::from_secs(3);

// The serve loop ends a refused session with session.ended, after the answer.
fn refused() -> RemoteError {
    RemoteError::new(
        codes::CONTROLLER_REFUSED,
        "This computer has not allowed that device.",
    )
}

fn app_version() -> String {
    format!("fleet {}", env!("CARGO_PKG_VERSION"))
}

async fn first_party_reply(
    host: &Arc<HostHandler<impl HostEnv>>,
    client: FirstPartyClient,
    method: &str,
    params: &Value,
) -> Result<Reply, RemoteError> {
    if method != "ipc.invoke" {
        return Err(channel_unavailable());
    }
    let Some(Value::Array(args)) = params.get("args") else {
        return Err(channel_unavailable());
    };
    let [request] = args.as_slice() else {
        return Err(channel_unavailable());
    };
    let channel = params.get("channel").and_then(Value::as_str);
    if channel != Some("chat:command") {
        if client != FirstPartyClient::Slack
            || !matches!(
                channel,
                Some("app-advisor:slack-turn-status" | "app-advisor:messaging-turn-status")
            )
            || !matches!(request, Value::Object(fields) if fields.len() == 2)
        {
            return Err(channel_unavailable());
        }
        let id = |key| {
            request
                .get(key)
                .and_then(Value::as_str)
                .filter(|text| valid_slack_id(text))
                .ok_or_else(channel_unavailable)
        };
        let owner = host.owner().ok_or_else(channel_unavailable)?;
        let open = || host.still_authorized() && host.session.with_open_input(|| {});
        let read = host
            .env
            .read_slack(owner, id("chatId")?, id("userMessageId")?, open)
            .await
            .map_err(|reason| RemoteError::new(codes::CHANNEL_UNAVAILABLE, reason))?;
        return tokio::task::spawn_blocking(move || crate::outbound::Prepared::slack(read))
            .await
            .map(Reply::Prepared)
            .map_err(|_| channel_unavailable());
    }
    let Some(command_id @ Value::String(id)) = request.get("commandId") else {
        return Err(channel_unavailable());
    };
    if !(1..=256).contains(&id.encode_utf16().take(257).count()) {
        return Err(channel_unavailable());
    }
    let reason = match client {
        FirstPartyClient::Slack => "This computer isn't listening for Slack mentions yet.",
        FirstPartyClient::Telegram => "This computer isn't listening for Telegram messages yet.",
        FirstPartyClient::Discord => "This computer isn't listening for Discord messages yet.",
        FirstPartyClient::Webhook => "This computer isn't listening for webhook messages yet.",
        FirstPartyClient::WebhookWorkflow
        | FirstPartyClient::Linear
        | FirstPartyClient::BotTriggers => return Err(channel_unavailable()),
    };
    let target = request.get("worktreeId").and_then(Value::as_str);
    let kind = request.get("command").and_then(|body| body.get("type"));
    let valid = matches!(request, Value::Object(fields) if fields.len() == 5)
        && request.get("schemaVersion") == Some(&Value::Number(1.0))
        && request.get("projectId").and_then(Value::as_str) == Some("app-advisor")
        && kind.and_then(Value::as_str) == Some("chat.send_message")
        && matches!(
            (client, target),
            (FirstPartyClient::Slack, Some("slack-conversations"))
                | (FirstPartyClient::Telegram, Some("telegram-conversations"))
                | (FirstPartyClient::Discord, Some("discord-conversations"))
                | (FirstPartyClient::Webhook, Some("webhook-conversations"))
        );
    if !valid {
        return Err(channel_unavailable());
    }
    let env = &host.env;
    let enabled = match client {
        FirstPartyClient::Slack => env.messaging_active(MessagingChannel::Slack),
        FirstPartyClient::Telegram => env.messaging_active(MessagingChannel::Telegram),
        FirstPartyClient::Discord => env.messaging_active(MessagingChannel::Discord),
        _ => false,
    };
    let reason = if enabled && client == FirstPartyClient::Slack {
        let command = request.get("command").ok_or_else(channel_unavailable)?;
        let owner = host.owner().ok_or_else(channel_unavailable)?;
        let session = host.session.clone();
        let input = host.input.clone();
        let expiry = host.expires_at_ms;
        let active = move |action: &mut dyn FnMut()| {
            let closed = lock(&input.closed);
            let mut sent = false;
            if !*closed && input.can_reply() {
                session.with_open_input(|| {
                    if expiry.is_none_or(|at| now_ms() < at) {
                        action();
                        sent = true;
                    }
                });
            }
            sent
        };
        match host.env.deliver_slack(owner, id, command, active).await {
            Ok(value) => {
                return Ok(match value.get("outcome").and_then(Value::as_str) {
                    Some("applied" | "already_applied") => Reply::AcceptedSlack(value),
                    _ => Reply::Value(value),
                });
            }
            Err(reason) => reason,
        }
    } else {
        reason
    };
    Ok(Reply::Value(Value::object([
        ("commandId", command_id.clone()),
        ("revision", Value::Number(0.0)),
        ("outcome", Value::from("rejected")),
        ("reason", Value::from(reason)),
    ])))
}

fn channel_unavailable() -> RemoteError {
    RemoteError::new(
        codes::CHANNEL_UNAVAILABLE,
        "This remote channel is not available.",
    )
}

fn now_ms() -> u64 {
    #[cfg(test)]
    if let Ok(now) = slack_reply_tests::NOW.try_with(|now| *now) {
        return now;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

struct Eligibility {
    mirror: Mirror,
    active: bool,
}
impl Drop for Eligibility {
    fn drop(&mut self) {
        if self.active {
            self.mirror.eligible(false);
        }
    }
}

struct BudgetedHandler<E> {
    handler: Arc<HostHandler<E>>,
    transport: QueuedTransport,
}
impl<E: HostEnv> Handler for BudgetedHandler<E> {
    async fn request(&self, method: String, params: Value) -> Result<Value, RemoteError> {
        let ended = |_| RemoteError::new("remote_unavailable", "This connection has ended.");
        let late_slot = method == "pair.request" || self.handler.first_party_client.is_some();
        let early = if late_slot {
            None
        } else {
            Some(self.transport.answer().await.map_err(ended)?)
        };
        let revoke = method == "pair.revoke";
        let mut result = self.handler.request(method, params).await;
        let answer = match early {
            Some(answer) => answer,
            None => self.transport.answer().await.map_err(ended)?,
        };
        // Loading a snapshot and waiting for outbound space can cross a
        // removal or expiry. Re-check before handing data to the writer.
        if !revoke && self.handler.purpose == Purpose::Control {
            let allowed = match result {
                Ok(Reply::AcceptedSlack(_)) => self.handler.authorized_for_write(),
                _ => self.handler.still_authorized(),
            };
            if !allowed {
                result = Err(refused());
            }
        }
        let result = match result {
            Ok(Reply::Prepared(prepared)) => {
                return answer.ready_prepared(prepared).await.ok_or_else(|| {
                    RemoteError::new("remote_unavailable", "This connection has ended.")
                });
            }
            Ok(Reply::Value(value) | Reply::AcceptedSlack(value)) => Ok(value),
            Err(error) => Err(error),
        };
        answer.ready();
        result
    }
    // A refusal does not close here: the serve loop sends session.ended first.
    fn close_after_response(
        &self,
        method: &str,
        result: &Result<Value, RemoteError>,
    ) -> Option<CloseReason> {
        if method == "pair.revoke" && result.is_ok() {
            return Some(CloseReason::Revoked);
        }
        // The original pairing reply during a host stop goes out, then the
        // session ends. A duplicate request's refusal does not close it.
        (method == "pair.request"
            && result.is_ok()
            && self.handler.stopping.load(Ordering::Acquire))
        .then_some(CloseReason::Shutdown)
    }
    fn event(&self, _name: String, _payload: Value) {}
}
