//! Session routing over one relay connection, with per-peer admission and ordered encrypted
//! messages (wire spec §§4.3, 5.3, 5.4, 8.7).

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::pending,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep_until},
};

use crate::{
    budget::{Charge, MemoryBudget},
    channel::{self, ChannelError, Opener, Sealer},
    codec::Value,
    device::{DeviceId, DeviceInfo, PublicKey},
    envelope::{self, EnvelopeType, SessionId},
    handshake::{
        self, Authorizer, Established, Grant, HandshakeError, Initiator, InitiatorWaitingForHello2,
        InitiatorWaitingForHello4, Presence, Purpose, Responder,
    },
    message::{self, Assembler, Completed},
    relay::{self, FEATURE_DEVICE_KIND, RelayEvent, RelayHandle, RelaySendError},
    rpc::{self, CloseReason, Inbound, MessageShape, SendError},
    session::ENDED_EVENT,
};

const COMMAND_CAPACITY: usize = 256;
const MAX_PENDING_HANDSHAKES_PER_PEER: usize = 4;
const MAX_SESSIONS_PER_PEER: usize = 8;
const UNKNOWN_SESSION_ABORT_WINDOW: Duration = Duration::from_secs(5);
const MAX_TRACKED_UNKNOWN_SESSIONS: usize = 256;
const ADMISSION_REFUSAL: &str = "Too many connections with this device.";

/// The most `Activity` hints each session's inbound queue holds.
const ACTIVITY_SLOTS: usize = 32;
/// The most events each session's inbound queue holds, other than
/// keepalives and `session.ended`.
const EVENT_SLOTS: usize = 30;
const KEEPALIVE_SLOTS: usize = 1;
const SESSION_ENDED_SLOTS: usize = 1;
const RPC_CLOSE_SLOTS: usize = 1;
/// The slot of a message that the RPC peer rejects (it then closes the session).
const INVALID_SLOTS: usize = 1;
/// The slot kept for the terminal Closed event.
const CLOSED_SLOTS: usize = 1;

/// Slots in each session's inbound queue beyond the requests and the
/// replies ([`rpc::MAX_PENDING`] each): room for `Activity` hints, events,
/// keepalives, `session.ended`, the RPC close, one malformed message and the
/// terminal Closed event, each with its own limit.
pub const INBOUND_HEADROOM: usize = ACTIVITY_SLOTS
    + EVENT_SLOTS
    + KEEPALIVE_SLOTS
    + SESSION_ENDED_SLOTS
    + RPC_CLOSE_SLOTS
    + INVALID_SLOTS
    + CLOSED_SLOTS;

/// Capacity of each established session's inbound event queue.
///
/// Requests have [`rpc::MAX_PENDING`] slots: the RPC peer answers requests it
/// cannot serve with `QUEUE_FULL`, and a session whose consumer falls further
/// behind than that is closed at once. Replies have [`rpc::MAX_PENDING`]
/// slots: a request reserves one when the relay makes room for its frames.
/// A reply without a reservation is dropped. Each other kind of traffic has
/// its own limit in [`INBOUND_HEADROOM`]; a hint or
/// event that finds its limit full is dropped. `session.ended`, the RPC close
/// and the terminal Closed event always have a slot.
///
/// The count does not raise the memory a session can hold: every queued
/// message stays charged to the session budget
/// ([`ManagerOptions::session_memory`]), which closes a session that holds
/// more.
pub const INBOUND_CAPACITY: usize = 2 * rpc::MAX_PENDING + INBOUND_HEADROOM;

// The queue holds every kind of traffic at its limit, plus the terminal
// Closed event.
const _: () = assert!(
    INBOUND_CAPACITY
        == InboundClass::Request.limit()
            + InboundClass::Reply.limit()
            + InboundClass::Activity.limit()
            + InboundClass::Event.limit()
            + InboundClass::Keepalive.limit()
            + InboundClass::SessionEnded.limit()
            + InboundClass::RpcClose.limit()
            + InboundClass::Invalid.limit()
            + CLOSED_SLOTS
);

/// The largest message a session sends: half the relay socket's outbound
/// queue, which every session shares, so one message is refused whole
/// ([`rpc::SendError::Unencodable`]) instead of overflowing it part-way.
pub const MAX_SESSION_WRITE_BYTES: usize = relay::MAX_QUEUED_BYTES / 2;

/// Options for an identity's relay session manager.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManagerOptions {
    /// Maximum serialized message size accepted by outgoing sessions.
    ///
    /// Defaults to, and is never more than, [`MAX_SESSION_WRITE_BYTES`]. Set a
    /// smaller limit for a peer with a lower receive cap
    /// ([`message::MOBILE_MAX_WRITE_BYTES`]).
    pub write_cap: usize,
    /// How long a handshake may take, in either role (Canopy's
    /// [`handshake::TIMEOUT`], 15 s, by default).
    pub handshake_timeout: Duration,
    /// Decoded memory one control session's peer may hold here: its message
    /// being reassembled, messages waiting to be decoded or read, and
    /// requests whose handlers are running. A session that would go over is
    /// closed. Default [`SESSION_MEMORY_BYTES`].
    /// Only an increase that leaves at most 16 MiB can use the manager's reserve.
    pub session_memory: usize,
    /// The same for a pair session, which a device can open before anyone
    /// approves it. It cannot use the manager's reserve. Default [`PAIR_SESSION_MEMORY_BYTES`].
    pub pair_session_memory: usize,
    /// Decoded memory all of this manager's sessions may hold together.
    /// At 192 MiB or more, the final 48 MiB is reserved for control sessions
    /// whose total after an increase is at most 16 MiB.
    /// Default [`MANAGER_MEMORY_BYTES`].
    pub total_memory: usize,
}

/// Default per-session budget. Decoding briefly holds a message about three
/// times (its bytes, the parse and the value), so a largest message fits with
/// room to spare.
pub const SESSION_MEMORY_BYTES: usize = 4 * message::MAX_READ_BYTES;
/// Default pair-session budget (pairing messages are small).
pub const PAIR_SESSION_MEMORY_BYTES: usize = 1024 * 1024;
/// Default budget across one manager's sessions.
pub const MANAGER_MEMORY_BYTES: usize = 8 * message::MAX_READ_BYTES;

impl Default for ManagerOptions {
    fn default() -> Self {
        Self {
            write_cap: MAX_SESSION_WRITE_BYTES,
            handshake_timeout: handshake::TIMEOUT,
            session_memory: SESSION_MEMORY_BYTES,
            pair_session_memory: PAIR_SESSION_MEMORY_BYTES,
            total_memory: MANAGER_MEMORY_BYTES,
        }
    }
}

impl ManagerOptions {
    fn memory_budget(self, purpose: Option<Purpose>) -> Arc<MemoryBudget> {
        match purpose {
            None => MemoryBudget::guarded(self.total_memory),
            Some(Purpose::Pair) => MemoryBudget::new(self.pair_session_memory),
            Some(Purpose::Control) => MemoryBudget::with_floor(self.session_memory),
        }
    }
}

/// A snapshot of the relay's current peer presence and authenticated features.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PresenceSnapshot {
    /// Whether the relay currently has this identity connected and ready.
    pub ready: bool,
    /// Whether relay-authenticated peer presence includes the device kind.
    pub relay_binds_device_kind: bool,
    /// Peers announced in the initial ready event or later presence updates.
    pub peers: Vec<DeviceInfo>,
}

/// A completed incoming or outgoing secure session and its RPC event stream.
///
/// The handshake authenticates the metadata. Traffic keys stay inside the
/// secure session and are never exposed by this type.
pub struct IncomingSession {
    /// The peer named by the relay and authenticated by the handshake.
    pub peer: DeviceId,
    /// The fresh session identifier.
    pub session_id: SessionId,
    /// The purpose requested by the initiator.
    pub purpose: Purpose,
    /// The peer's authenticated long-term Ed25519 key.
    pub peer_key: PublicKey,
    /// The responder's accepted authorization grant; absent for initiators.
    pub grant: Option<Grant>,
    /// The six-digit short authentication string derived by the handshake.
    pub sas: String,
    /// The authenticated transcript digest.
    pub transcript: [u8; 32],
    /// The encrypted synchronous RPC transport.
    pub secure_session: SecureSession,
    /// Authenticated activity, complete messages, and the terminal close event.
    pub inbound: mpsc::Receiver<Inbound>,
}

impl std::fmt::Debug for IncomingSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IncomingSession")
            .field("peer", &self.peer)
            .field("session_id", &self.session_id)
            .field("purpose", &self.purpose)
            .field("grant", &self.grant)
            .field("sas", &"[redacted]")
            .finish_non_exhaustive()
    }
}

/// A failure to start or complete an outgoing session.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// The manager is shutting down or has stopped.
    #[error("session manager is shut down")]
    Shutdown,
    /// Per-peer pending or established session limits were reached.
    #[error("Too many connections with this device.")]
    AdmissionRefused,
    /// The peer went offline while the handshake was pending.
    #[error("the peer went offline")]
    PeerOffline,
    /// The peer did not complete the handshake within 15 seconds.
    #[error("the other computer did not answer the connection")]
    Timeout,
    /// The peer sent an abort; its text is retained here.
    #[error("the peer refused the connection: {0}")]
    PeerAborted(String),
    /// The handshake failed locally.
    #[error(transparent)]
    Handshake(#[from] HandshakeError),
    /// The relay could not queue a handshake frame.
    #[error(transparent)]
    Relay(#[from] RelaySendError),
    /// A secure session identifier could not be generated.
    #[error(transparent)]
    SessionId(#[from] envelope::SessionIdError),
    /// The completed handshake could not create a secure channel.
    #[error(transparent)]
    Channel(#[from] ChannelError),
    /// The random source repeated a session id already live for this peer.
    #[error("could not generate a unique session identifier")]
    IdentifierCollision,
}

impl ConnectError {
    /// Returns the handshake or peer-abort text suitable for displaying to a caller.
    pub fn abort_message(&self) -> Option<&str> {
        match self {
            Self::Handshake(error) => Some(error.abort_message()),
            Self::PeerAborted(message) => Some(message),
            Self::Shutdown
            | Self::AdmissionRefused
            | Self::PeerOffline
            | Self::Timeout
            | Self::Relay(_)
            | Self::SessionId(_)
            | Self::Channel(_)
            | Self::IdentifierCollision => None,
        }
    }
}

/// A cloneable handle for connecting sessions and reading relay presence.
#[derive(Clone)]
pub struct ManagerHandle {
    commands: mpsc::Sender<ManagerCommand>,
    shutdown: watch::Sender<bool>,
    router: Arc<Mutex<ManagerState>>,
}

impl std::fmt::Debug for ManagerHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManagerHandle")
            .finish_non_exhaustive()
    }
}

impl ManagerHandle {
    /// Starts a handshake with peer, returning its authenticated session.
    ///
    /// Both directions share the 4 pending / 8 total admission limits. The
    /// entire handshake, beginning before hello1 is sent, has a 15 second
    /// deadline.
    pub async fn connect(
        &self,
        peer: DeviceId,
        purpose: Purpose,
        pin: Option<PublicKey>,
    ) -> Result<IncomingSession, ConnectError> {
        self.connect_with_delegation(peer, purpose, pin, None).await
    }

    /// Starts a handshake with an explicit hello1 delegation claim.
    pub async fn connect_with_delegation(
        &self,
        peer: DeviceId,
        purpose: Purpose,
        pin: Option<PublicKey>,
        delegation: Option<serde_json::Value>,
    ) -> Result<IncomingSession, ConnectError> {
        if *self.shutdown.borrow() {
            return Err(ConnectError::Shutdown);
        }
        let (reply, response) = oneshot::channel();
        self.commands
            .send(ManagerCommand::Connect {
                peer,
                purpose,
                pin,
                delegation,
                reply,
            })
            .await
            .map_err(|_| ConnectError::Shutdown)?;
        response.await.unwrap_or(Err(ConnectError::Shutdown))
    }

    /// Returns an owned snapshot of currently announced peers.
    pub fn peers(&self) -> Vec<DeviceInfo> {
        let state = lock(&self.router);
        sorted_peers(&state.presence.peers)
    }

    /// Returns relay readiness, kind-binding support, and current peers.
    pub fn presence(&self) -> PresenceSnapshot {
        let state = lock(&self.router);
        PresenceSnapshot {
            ready: state.presence.ready,
            relay_binds_device_kind: state.presence.relay_binds_device_kind,
            peers: sorted_peers(&state.presence.peers),
        }
    }

    /// Requests orderly shutdown of this identity's session manager.
    ///
    /// Pending initiator connects receive Shutdown, responder authorization
    /// tasks are cancelled, and established sessions close with Shutdown.
    pub fn shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    /// Stops routing and waits until pending handshakes and sessions are closed.
    pub async fn shutdown_and_wait(&self) {
        self.shutdown();
        self.shutdown.closed().await;
    }
}

/// Starts one relay router for an identity.
///
/// The returned receiver carries responder-side sessions. Initiator sessions
/// are returned directly by the handle's connect method. Relay events and all
/// session handshakes are routed by one Tokio task for this identity.
pub fn spawn<A: Authorizer + 'static>(
    identity: Arc<crate::identity::Identity>,
    relay: RelayHandle,
    events: mpsc::Receiver<RelayEvent>,
    authorizer: A,
    options: ManagerOptions,
) -> (ManagerHandle, mpsc::Receiver<IncomingSession>) {
    let router = Arc::new(Mutex::new(ManagerState {
        memory: options.memory_budget(None),
        handshake_timeout: options.handshake_timeout,
        ..ManagerState::default()
    }));
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (incoming_tx, incoming_rx) = mpsc::channel(COMMAND_CAPACITY);
    let command_sender = commands.clone();

    tokio::spawn(run(RunContext {
        identity,
        relay,
        events,
        authorizer: Arc::new(authorizer),
        options,
        router: router.clone(),
        commands: command_rx,
        command_sender,
        shutdown: shutdown_rx,
        incoming: incoming_tx,
    }));

    (
        ManagerHandle {
            commands,
            shutdown,
            router,
        },
        incoming_rx,
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionKey {
    peer: DeviceId,
    session_id: SessionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum HandshakeDirection {
    Initiator,
    Responder,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeadlineKey {
    key: SessionKey,
    generation: u64,
    direction: HandshakeDirection,
}

#[derive(Default)]
struct ManagerState {
    memory: Arc<MemoryBudget>,
    peers: HashMap<DeviceId, PeerSessions>,
    presence: PresenceState,
    next_generation: u64,
    deadlines: BTreeMap<Instant, HashSet<DeadlineKey>>,
    unknown_abort_times: HashMap<SessionKey, Instant>,
    unknown_abort_order: VecDeque<(SessionKey, Instant)>,
    handshake_timeout: Duration,
}

#[derive(Default)]
struct PresenceState {
    ready: bool,
    relay_binds_device_kind: bool,
    peers: HashMap<DeviceId, DeviceInfo>,
}

#[derive(Default)]
struct PeerSessions {
    initiators: HashMap<SessionId, PendingInitiator>,
    responders: HashMap<SessionId, PendingResponder>,
    sessions: HashMap<SessionId, SessionEntry>,
}

impl PeerSessions {
    fn is_empty(&self) -> bool {
        self.initiators.is_empty() && self.responders.is_empty() && self.sessions.is_empty()
    }

    fn admission_refused(&self) -> bool {
        let pending = self.initiators.len() + self.responders.len();
        pending >= MAX_PENDING_HANDSHAKES_PER_PEER
            || pending + self.sessions.len() >= MAX_SESSIONS_PER_PEER
    }
}

struct SessionEntry {
    generation: u64,
    session: SecureSession,
}

struct PendingInitiator {
    generation: u64,
    deadline: Instant,
    stage: InitiatorStage,
    reply: oneshot::Sender<Result<IncomingSession, ConnectError>>,
}

enum InitiatorStage {
    WaitingForHello2(InitiatorWaitingForHello2),
    WaitingForHello4(InitiatorWaitingForHello4),
}

struct PendingResponder {
    generation: u64,
    deadline: Instant,
    stage: ResponderStage,
}

enum ResponderStage {
    AuthorizingHello1(Option<JoinHandle<()>>),
    Ready(Box<Responder>),
    FinishingHello3(Option<JoinHandle<()>>),
}

impl ResponderStage {
    fn abort_task(&mut self) {
        let task = match self {
            Self::AuthorizingHello1(task) | Self::FinishingHello3(task) => task.take(),
            Self::Ready(_) => None,
        };
        if let Some(task) = task {
            task.abort();
        }
    }
}

enum ManagerCommand {
    Connect {
        peer: DeviceId,
        purpose: Purpose,
        pin: Option<PublicKey>,
        delegation: Option<serde_json::Value>,
        reply: oneshot::Sender<Result<IncomingSession, ConnectError>>,
    },
    Hello1Done {
        key: SessionKey,
        generation: u64,
        result: Result<(Box<Responder>, Vec<u8>), HandshakeError>,
    },
    Hello3Done {
        key: SessionKey,
        generation: u64,
        result: Box<Result<(Established, Vec<u8>), HandshakeError>>,
    },
}

enum ExpiredHandshake {
    Initiator(oneshot::Sender<Result<IncomingSession, ConnectError>>),
    Responder,
}

impl ManagerState {
    fn allocate_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        self.next_generation
    }

    fn key_is_used(&self, key: &SessionKey) -> bool {
        self.peers.get(&key.peer).is_some_and(|peer| {
            peer.initiators.contains_key(&key.session_id)
                || peer.responders.contains_key(&key.session_id)
                || peer.sessions.contains_key(&key.session_id)
        })
    }

    fn add_deadline(&mut self, deadline: Instant, key: DeadlineKey) {
        self.deadlines.entry(deadline).or_default().insert(key);
    }

    fn remove_deadline(&mut self, deadline: Instant, key: &DeadlineKey) {
        let remove_bucket = self.deadlines.get_mut(&deadline).is_some_and(|bucket| {
            bucket.remove(key);
            bucket.is_empty()
        });
        if remove_bucket {
            self.deadlines.remove(&deadline);
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.deadlines
            .first_key_value()
            .map(|(deadline, _)| *deadline)
    }

    fn take_initiator(
        &mut self,
        key: &SessionKey,
        generation: Option<u64>,
    ) -> Option<PendingInitiator> {
        let pending = self
            .peers
            .get_mut(&key.peer)?
            .initiators
            .get(&key.session_id)?;
        if generation.is_some_and(|expected| pending.generation != expected) {
            return None;
        }
        let pending = self
            .peers
            .get_mut(&key.peer)?
            .initiators
            .remove(&key.session_id)?;
        self.remove_deadline(
            pending.deadline,
            &DeadlineKey {
                key: key.clone(),
                generation: pending.generation,
                direction: HandshakeDirection::Initiator,
            },
        );
        self.prune_peer(&key.peer);
        Some(pending)
    }

    fn take_responder(
        &mut self,
        key: &SessionKey,
        generation: Option<u64>,
    ) -> Option<PendingResponder> {
        let pending = self
            .peers
            .get_mut(&key.peer)?
            .responders
            .get(&key.session_id)?;
        if generation.is_some_and(|expected| pending.generation != expected) {
            return None;
        }
        let pending = self
            .peers
            .get_mut(&key.peer)?
            .responders
            .remove(&key.session_id)?;
        self.remove_deadline(
            pending.deadline,
            &DeadlineKey {
                key: key.clone(),
                generation: pending.generation,
                direction: HandshakeDirection::Responder,
            },
        );
        self.prune_peer(&key.peer);
        Some(pending)
    }

    fn prune_peer(&mut self, peer: &DeviceId) {
        if self.peers.get(peer).is_some_and(PeerSessions::is_empty) {
            self.peers.remove(peer);
        }
    }

    fn remove_session(&mut self, key: &SessionKey, generation: u64) {
        if let Some(peer) = self.peers.get_mut(&key.peer)
            && peer
                .sessions
                .get(&key.session_id)
                .is_some_and(|entry| entry.generation == generation)
        {
            peer.sessions.remove(&key.session_id);
        }
        self.prune_peer(&key.peer);
    }

    fn reserve_initiator(
        &mut self,
        key: &SessionKey,
        stage: InitiatorStage,
        reply: oneshot::Sender<Result<IncomingSession, ConnectError>>,
    ) -> u64 {
        let generation = self.allocate_generation();
        let deadline = Instant::now() + self.handshake_timeout;
        self.peers
            .entry(key.peer.clone())
            .or_default()
            .initiators
            .insert(
                key.session_id,
                PendingInitiator {
                    generation,
                    deadline,
                    stage,
                    reply,
                },
            );
        self.add_deadline(
            deadline,
            DeadlineKey {
                key: key.clone(),
                generation,
                direction: HandshakeDirection::Initiator,
            },
        );
        generation
    }

    fn reserve_responder(&mut self, key: &SessionKey) -> Result<u64, ConnectError> {
        if self.key_is_used(key) {
            return Err(ConnectError::AdmissionRefused);
        }
        if self
            .peers
            .get(&key.peer)
            .is_some_and(PeerSessions::admission_refused)
        {
            return Err(ConnectError::AdmissionRefused);
        }

        let generation = self.allocate_generation();
        let deadline = Instant::now() + self.handshake_timeout;
        self.peers
            .entry(key.peer.clone())
            .or_default()
            .responders
            .insert(
                key.session_id,
                PendingResponder {
                    generation,
                    deadline,
                    stage: ResponderStage::AuthorizingHello1(None),
                },
            );
        self.add_deadline(
            deadline,
            DeadlineKey {
                key: key.clone(),
                generation,
                direction: HandshakeDirection::Responder,
            },
        );
        Ok(generation)
    }

    fn register_session(&mut self, key: &SessionKey, generation: u64, session: SecureSession) {
        let peer = self.peers.entry(key.peer.clone()).or_default();
        peer.sessions.insert(
            key.session_id,
            SessionEntry {
                generation,
                session,
            },
        );
    }

    fn answer_unknown(&mut self, key: &SessionKey, now: Instant) -> bool {
        while let Some((_, expired_at)) = self.unknown_abort_order.front() {
            let expired = now
                .checked_duration_since(*expired_at)
                .is_some_and(|elapsed| elapsed >= UNKNOWN_SESSION_ABORT_WINDOW);
            if !expired {
                break;
            }
            let Some((expired_key, expired_at)) = self.unknown_abort_order.pop_front() else {
                break;
            };
            if self.unknown_abort_times.get(&expired_key) == Some(&expired_at) {
                self.unknown_abort_times.remove(&expired_key);
            }
        }

        if self
            .unknown_abort_times
            .get(key)
            .and_then(|last| now.checked_duration_since(*last))
            .is_some_and(|elapsed| elapsed < UNKNOWN_SESSION_ABORT_WINDOW)
        {
            return false;
        }
        if self.unknown_abort_times.len() >= MAX_TRACKED_UNKNOWN_SESSIONS {
            return false;
        }
        self.unknown_abort_times.insert(key.clone(), now);
        self.unknown_abort_order.push_back((key.clone(), now));
        true
    }

    fn expire_due(&mut self, now: Instant) -> Vec<ExpiredHandshake> {
        let mut expired = Vec::new();
        let mut touched_peers = HashSet::new();
        while self
            .deadlines
            .first_key_value()
            .is_some_and(|(deadline, _)| *deadline <= now)
        {
            let Some((deadline, keys)) = self.deadlines.pop_first() else {
                break;
            };
            for key in keys {
                touched_peers.insert(key.key.peer.clone());
                match key.direction {
                    HandshakeDirection::Initiator => {
                        let Some(pending) = self
                            .peers
                            .get_mut(&key.key.peer)
                            .and_then(|peer| peer.initiators.get(&key.key.session_id))
                        else {
                            continue;
                        };
                        if pending.generation != key.generation || pending.deadline != deadline {
                            continue;
                        }
                        if let Some(pending) = self
                            .peers
                            .get_mut(&key.key.peer)
                            .and_then(|peer| peer.initiators.remove(&key.key.session_id))
                        {
                            expired.push(ExpiredHandshake::Initiator(pending.reply));
                        }
                    }
                    HandshakeDirection::Responder => {
                        let Some(pending) = self
                            .peers
                            .get_mut(&key.key.peer)
                            .and_then(|peer| peer.responders.get(&key.key.session_id))
                        else {
                            continue;
                        };
                        if pending.generation != key.generation || pending.deadline != deadline {
                            continue;
                        }
                        if let Some(mut pending) = self
                            .peers
                            .get_mut(&key.key.peer)
                            .and_then(|peer| peer.responders.remove(&key.key.session_id))
                        {
                            pending.stage.abort_task();
                            expired.push(ExpiredHandshake::Responder);
                        }
                    }
                }
            }
        }
        for peer in touched_peers {
            self.prune_peer(&peer);
        }
        expired
    }

    fn take_all(&mut self) -> ShutdownWork {
        self.deadlines.clear();
        self.unknown_abort_times.clear();
        self.unknown_abort_order.clear();
        ShutdownWork {
            peers: std::mem::take(&mut self.peers),
        }
    }

    fn presence_for(&self, peer: &DeviceId) -> (Option<DeviceInfo>, bool) {
        (
            self.presence.peers.get(peer).cloned(),
            self.presence.relay_binds_device_kind,
        )
    }
}

struct ShutdownWork {
    peers: HashMap<DeviceId, PeerSessions>,
}

fn sorted_peers(peers: &HashMap<DeviceId, DeviceInfo>) -> Vec<DeviceInfo> {
    let mut peers: Vec<_> = peers.values().cloned().collect();
    peers.sort_unstable_by(|left, right| left.device_id.cmp(&right.device_id));
    peers
}

struct SecureSessionInner {
    key: SessionKey,
    generation: u64,
    relay: RelayHandle,
    router: Weak<Mutex<ManagerState>>,
    write_cap: usize,
    memory: Arc<MemoryBudget>,
    serial: Arc<Mutex<()>>,
    closing: Arc<AtomicBool>,
    state: Mutex<SecureSessionState>,
}

struct SecureSessionState {
    serial: Arc<Mutex<()>>,
    closing: Arc<AtomicBool>,
    sealer: Sealer,
    opener: Opener,
    assembler: Assembler,
    /// What the message being reassembled holds of the budgets.
    reassembly: Charge,
    /// Completed messages for the decode task, in order. Dropped to close:
    /// the task drains what it holds first when `close_after` is set.
    decoder: Option<mpsc::UnboundedSender<(Completed, Charge)>>,
    /// A graceful close waiting for the decode task to deliver what it holds.
    close_after: Option<CloseReason>,
    inbound: InboundQueue,
    terminal: Option<mpsc::OwnedPermit<Inbound>>,
    closed: Option<CloseReason>,
}

/// The kinds of inbound traffic, each with its own slot limit.
#[derive(Clone, Copy)]
enum InboundClass {
    Request,
    /// Replies to requests that this side sent.
    Reply,
    Activity,
    Event,
    Keepalive,
    SessionEnded,
    Invalid,
    RpcClose,
}

impl InboundClass {
    const COUNT: usize = Self::RpcClose as usize + 1;

    const fn limit(self) -> usize {
        match self {
            Self::Request | Self::Reply => rpc::MAX_PENDING,
            Self::Activity => ACTIVITY_SLOTS,
            Self::Event => EVENT_SLOTS,
            Self::Keepalive => KEEPALIVE_SLOTS,
            Self::SessionEnded => SESSION_ENDED_SLOTS,
            Self::RpcClose => RPC_CLOSE_SLOTS,
            Self::Invalid => INVALID_SLOTS,
        }
    }

    /// The class of a decoded message, read with the check of the RPC peer,
    /// and the request id of a reply.
    fn of(value: &Value) -> (Self, Option<u64>) {
        let class = match rpc::message_shape(value) {
            Some(MessageShape::Success(id) | MessageShape::Failure(id, ..)) => {
                return (Self::Reply, Some(id));
            }
            Some(MessageShape::Request(..)) => Self::Request,
            Some(MessageShape::Event(rpc::KEEPALIVE_EVENT)) => Self::Keepalive,
            Some(MessageShape::Event(ENDED_EVENT)) => Self::SessionEnded,
            Some(MessageShape::Event(_)) => Self::Event,
            Some(MessageShape::Close) => Self::RpcClose,
            None => Self::Invalid,
        };
        (class, None)
    }
}

/// A session's inbound queue, with a slot limit for each class.
///
/// Only this queue sends to the channel before the session closes, under the
/// session lock, and the receiver reads in send order. So the channel's free
/// capacity tells how many of the oldest sent items the receiver has read.
struct InboundQueue {
    sender: mpsc::Sender<Inbound>,
    sent: VecDeque<InboundClass>,
    queued: [usize; InboundClass::COUNT],
    /// The requests that this side sent and that wait for a reply.
    awaiting: HashMap<u64, u64>,
    next_owner: u64,
}

impl InboundQueue {
    fn new(sender: mpsc::Sender<Inbound>) -> Self {
        Self {
            sender,
            sent: VecDeque::new(),
            queued: [0; InboundClass::COUNT],
            awaiting: HashMap::new(),
            next_owner: 0,
        }
    }

    fn reap(&mut self) {
        // The slot of the terminal Closed event is not in use by sent items.
        let unread = (INBOUND_CAPACITY - CLOSED_SLOTS).saturating_sub(self.sender.capacity());
        while self.sent.len() > unread {
            if let Some(read) = self.sent.pop_front() {
                self.queued[read as usize] -= 1;
            }
        }
    }

    /// Reserves a reply slot for request `id`. The slots in use are one for
    /// each request that waits and one for each reply not yet read.
    fn reserve(&mut self, id: u64) -> Result<u64, SendError> {
        self.reap();
        let used = self.awaiting.len() + self.queued[InboundClass::Reply as usize];
        if used >= InboundClass::Reply.limit() || self.awaiting.contains_key(&id) {
            return Err(SendError::Busy);
        }
        self.next_owner = self.next_owner.wrapping_add(1);
        self.awaiting.insert(id, self.next_owner);
        Ok(self.next_owner)
    }

    fn release(&mut self, id: u64, owner: u64) {
        if self.awaiting.get(&id) == Some(&owner) {
            self.awaiting.remove(&id);
        }
    }

    /// Queues `inbound` in `class`. When the class is full, or the channel
    /// refuses it, returns it with the reason to close the session, if any:
    /// a full `Request` class closes the session, other full classes do not.
    fn send(
        &mut self,
        class: InboundClass,
        reply: Option<u64>,
        inbound: Inbound,
    ) -> Result<(), (Option<CloseReason>, Inbound)> {
        self.reap();
        // A closed receiver ends the session before the reply check.
        if self.sender.is_closed() {
            return Err((Some(CloseReason::TransportError), inbound));
        }
        if reply.is_some_and(|id| self.awaiting.remove(&id).is_none()) {
            return Err((None, inbound));
        }
        if self.queued[class as usize] >= class.limit() {
            let close =
                matches!(class, InboundClass::Request).then_some(CloseReason::TransportError);
            return Err((close, inbound));
        }
        self.sender
            .try_send(inbound)
            .map_err(|error| (Some(CloseReason::TransportError), error.into_inner()))?;
        self.queued[class as usize] += 1;
        self.sent.push_back(class);
        Ok(())
    }
}

/// What each message waiting for the decode task is charged beyond its
/// bytes: the queue is bounded by the memory budget, not by a count, so a
/// flood of tiny messages runs into the budget too.
const DECODE_ITEM_BYTES: usize = 128;

/// A cloneable encrypted RPC transport for one established session.
///
/// Sending is synchronous. One lock serializes each complete message's
/// fragments, and inbound processing uses the same lock to preserve close and
/// delivery order. The traffic keys remain in the channel sealer and opener.
#[derive(Clone)]
pub struct SecureSession {
    inner: Arc<SecureSessionInner>,
}

impl std::fmt::Debug for SecureSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SecureSession")
            .field("peer", &self.inner.key.peer)
            .field("session_id", &self.inner.key.session_id)
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl SecureSession {
    #[cfg(feature = "testing")]
    pub fn hold_drain_for_test(&self) -> Option<impl Send + use<>> {
        let decoder = lock(&self.inner.state).decoder.clone()?;
        self.close_after_received(CloseReason::PeerClosed);
        Some(decoder)
    }

    pub fn is_closing(&self) -> bool {
        self.inner.closing.load(Ordering::Acquire)
    }

    pub fn with_open_input(&self, action: impl FnOnce()) -> bool {
        let _guard = lock(&self.inner.serial);
        if self.is_closing() {
            return false;
        }
        action();
        true
    }

    /// Returns whether this session has already closed.
    pub fn is_closed(&self) -> bool {
        lock(&self.inner.state).closed.is_some()
    }

    /// Returns the bytes retained for an incomplete inbound message.
    ///
    /// The assembler is read under the same lock used for receiving fragments.
    /// This returns zero after the session closes.
    pub fn buffered_bytes(&self) -> usize {
        lock(&self.inner.state).assembler.buffered_bytes()
    }

    /// Bytes this session's peer holds of its memory budget: reassembly,
    /// messages not yet decoded or read, and requests still being handled.
    pub fn memory_bytes(&self) -> usize {
        self.inner.memory.used()
    }

    fn create(
        mut established: Established,
        role: handshake::Role,
        relay: RelayHandle,
        router: &Arc<Mutex<ManagerState>>,
        options: ManagerOptions,
        generation: u64,
    ) -> Result<(IncomingSession, Self), ChannelError> {
        let memory = options.memory_budget(Some(established.purpose));
        let manager_memory = Arc::clone(&lock(router).memory);
        // Unbounded in count: every queued message is charged to the budget.
        let (decoder, decode_rx) = mpsc::unbounded_channel();
        let (sealer, opener) = channel::pair(&established.keys, role, &established.session_id)?;
        let (inbound, receiver) = mpsc::channel(INBOUND_CAPACITY);
        let terminal = inbound
            .clone()
            .try_reserve_owned()
            .map_err(|_| ChannelError::Crypto)?;

        let key = SessionKey {
            peer: established.peer.clone(),
            session_id: established.session_id,
        };
        let serial = Arc::new(Mutex::new(()));
        let closing = Arc::new(AtomicBool::new(false));
        let secure_session = Self {
            inner: Arc::new(SecureSessionInner {
                key: key.clone(),
                generation,
                relay,
                router: Arc::downgrade(router),
                write_cap: options.write_cap.min(MAX_SESSION_WRITE_BYTES),
                serial: serial.clone(),
                closing: Arc::clone(&closing),
                state: Mutex::new(SecureSessionState {
                    serial,
                    closing,
                    sealer,
                    opener,
                    assembler: Assembler::new(message::MAX_READ_BYTES),
                    reassembly: Charge::new(&memory, &manager_memory),
                    decoder: Some(decoder),
                    close_after: None,
                    inbound: InboundQueue::new(inbound),
                    terminal: Some(terminal),
                    closed: None,
                }),
                memory,
            }),
        };
        tokio::spawn(decode_task(
            Arc::downgrade(&secure_session.inner),
            decode_rx,
        ));

        let incoming = IncomingSession {
            peer: established.peer,
            session_id: established.session_id,
            purpose: established.purpose,
            peer_key: established.peer_key,
            grant: established.grant,
            sas: std::mem::take(&mut established.keys.sas),
            transcript: established.transcript,
            secure_session: secure_session.clone(),
            inbound: receiver,
        };
        Ok((incoming, secure_session))
    }

    fn receive(&self, body: &[u8]) {
        let close_reason = {
            let mut state = lock(&self.inner.state);
            if state.closed.is_some() || state.close_after.is_some() {
                return;
            }
            if let Err(reason) = process_inbound_locked(&mut state, body, &self.inner.key) {
                mark_closed(&mut state, reason).map(|terminal| (reason, terminal))
            } else {
                None
            }
        };
        if let Some((reason, terminal)) = close_reason {
            self.inner.finish_close(reason, terminal);
        }
    }

    /// Closes after everything already received is delivered (a peer's abort,
    /// the peer going offline), like Canopy's `closeAfterReceived`: the
    /// decode task drains what it holds, then closes.
    fn close_after_received(&self, reason: CloseReason) {
        let mut state = lock(&self.inner.state);
        if state.closed.is_none() && state.close_after.is_none() {
            let serial = lock(&state.serial);
            state.closing.store(true, Ordering::Release);
            drop(serial);
            state.close_after = Some(reason);
            state.decoder = None;
        }
    }

    /// Queues a decoded message for the RPC peer, unless the session closed.
    /// The message is classified before the session lock is taken, and a
    /// message that the queue rejects is dropped after the lock is released.
    fn deliver(&self, value: Value, charge: Charge) {
        let (class, reply) = InboundClass::of(&value);
        let message = Inbound::Message(value, charge);
        let (rejected, close) = queue_message(&self.inner.state, class, reply, message);
        drop(rejected);
        if let Some((reason, terminal)) = close {
            self.inner.finish_close(reason, terminal);
        }
    }

    fn terminate(&self, reason: CloseReason) {
        let terminal = {
            let mut state = lock(&self.inner.state);
            if state.closed.is_some() {
                None
            } else {
                mark_closed(&mut state, reason)
            }
        };
        if let Some(terminal) = terminal {
            self.inner.finish_close(reason, terminal);
        }
    }
}

/// Queues `inbound` under the session lock. Returns the message that the
/// queue did not take (also when the session closed), and the close to finish
/// when a full queue closes the session. The caller drops the returned
/// message after the lock is released.
fn queue_message(
    state: &Mutex<SecureSessionState>,
    class: InboundClass,
    reply: Option<u64>,
    inbound: Inbound,
) -> (
    Option<Inbound>,
    Option<(CloseReason, mpsc::OwnedPermit<Inbound>)>,
) {
    let mut state = lock(state);
    if state.closed.is_some() {
        return (Some(inbound), None);
    }
    match state.inbound.send(class, reply, inbound) {
        Ok(()) => (None, None),
        Err((reason, rejected)) => (
            Some(rejected),
            reason.and_then(|reason| {
                mark_closed(&mut state, reason).map(|terminal| (reason, terminal))
            }),
        ),
    }
}

fn process_inbound_locked(
    state: &mut SecureSessionState,
    body: &[u8],
    key: &SessionKey,
) -> Result<(), CloseReason> {
    let fragment = state
        .opener
        .open(body)
        .map_err(|_| CloseReason::ProtocolError)?;
    // Reserve what buffering the fragment takes (the buffer's capacity)
    // before buffering it.
    if !state
        .reassembly
        .resize(state.assembler.capacity_for(&fragment))
    {
        return Err(CloseReason::ProtocolError);
    }
    let completed = state
        .assembler
        .push_raw(&fragment)
        .map_err(|_| CloseReason::ProtocolError)?;
    let held = completed
        .as_ref()
        .map_or_else(|| state.assembler.buffered_capacity(), Completed::capacity);
    // Follow the buffer's real capacity: more than predicted is charged, and
    // what a completed message gave back by shrinking is released.
    if !state.reassembly.resize(held) {
        return Err(CloseReason::ProtocolError);
    }
    tracing::trace!(
        peer = %key.peer,
        session_id = ?key.session_id,
        buffered_bytes = state.assembler.buffered_bytes(),
        "received remote session fragment"
    );
    let Some(completed) = completed else {
        // `Activity` only keeps the idle timer alive: a hint that finds its
        // class full is dropped.
        let _ = state
            .inbound
            .send(InboundClass::Activity, None, Inbound::Activity);
        return Ok(());
    };
    // The routing task only reassembles: the decode task inflates and decodes.
    if !state
        .reassembly
        .resize(completed.capacity().saturating_add(DECODE_ITEM_BYTES))
    {
        return Err(CloseReason::ProtocolError);
    }
    let charge = state.reassembly.split();
    state
        .decoder
        .as_ref()
        .ok_or(CloseReason::TransportError)?
        .send((completed, charge))
        .map_err(|_| CloseReason::TransportError)
}

/// One session's decoder: inflates and decodes each completed message on a
/// blocking thread, charging its memory as it expands
/// ([`message::decode`]), then delivers it. When the router drops its sender
/// for a graceful close, it closes once everything held is delivered.
async fn decode_task(
    session: Weak<SecureSessionInner>,
    mut work: mpsc::UnboundedReceiver<(Completed, Charge)>,
) {
    while let Some((completed, mut charge)) = work.recv().await {
        let Some(inner) = session.upgrade() else {
            return;
        };
        let session = SecureSession { inner };
        if session.is_closed() {
            continue;
        }
        let decoded = tokio::task::spawn_blocking(move || {
            let decoded = message::decode(completed, &mut charge);
            (decoded, charge)
        })
        .await;
        if let Ok((Ok(value), charge)) = decoded {
            session.deliver(value, charge);
        } else {
            session.terminate(CloseReason::ProtocolError);
            return;
        }
    }
    if let Some(inner) = session.upgrade() {
        let session = SecureSession { inner };
        let close_after = lock(&session.inner.state).close_after;
        if let Some(reason) = close_after {
            session.terminate(reason);
        }
    }
}

fn mark_closed(
    state: &mut SecureSessionState,
    reason: CloseReason,
) -> Option<mpsc::OwnedPermit<Inbound>> {
    if state.closed.is_some() {
        return None;
    }
    let _guard = lock(&state.serial);
    state.closing.store(true, Ordering::Release);
    state.closed = Some(reason);
    state.assembler = Assembler::new(message::MAX_READ_BYTES);
    state.reassembly.resize(0);
    state.decoder = None;
    state.inbound.awaiting.clear();
    state.terminal.take()
}

impl SecureSessionInner {
    fn finish_close(&self, reason: CloseReason, terminal: mpsc::OwnedPermit<Inbound>) {
        if reason.sends_abort() {
            let _ = self.relay.send(
                &self.key.peer,
                envelope::abort(&self.key.session_id, reason.as_str()),
            );
        }
        if let Some(router) = self.router.upgrade() {
            lock(&router).remove_session(&self.key, self.generation);
        }
        terminal.send(Inbound::Closed(reason));
    }
}

impl rpc::Transport for SecureSession {
    fn send(&self, value: &Value) -> Result<(), SendError> {
        self.send_admitted(value, None, None).map(|_| ())
    }

    fn start_request(&self, id: u64, value: Value) -> Result<rpc::Admission, SendError> {
        let (_, owner) = self.send_admitted(&value, None, Some(id))?;
        let owner = owner.ok_or(SendError::Closed)?;
        let inner = Arc::clone(&self.inner);
        Ok(rpc::Admission::Now(rpc::ReplyLease::new(move || {
            lock(&inner.state).inbound.release(id, owner);
        })))
    }

    // The check runs under the session lock, after the encode and before the
    // relay queue takes the frames.
    fn send_if(&self, value: &Value, admit: &dyn Fn() -> bool) -> Result<bool, SendError> {
        self.send_admitted(value, Some(admit), None)
            .map(|(sent, _)| sent)
    }

    fn close(&self, reason: CloseReason) {
        self.terminate(reason);
    }
}

impl SecureSession {
    fn send_admitted(
        &self,
        value: &Value,
        admit: Option<&dyn Fn() -> bool>,
        reply: Option<u64>,
    ) -> Result<(bool, Option<u64>), SendError> {
        if self.is_closed() {
            return Err(SendError::Closed);
        }
        let fragments =
            message::encode(value, self.inner.write_cap).map_err(|_| SendError::Unencodable)?;

        let mut state = lock(&self.inner.state);
        if state.closed.is_some() {
            return Err(SendError::Closed);
        }
        if reply.is_some()
            && let Some(reason) = state.close_after
        {
            return Err(SendError::Closing(reason));
        }
        if admit.is_some_and(|admit| !admit()) {
            return Ok((false, None));
        }
        // Reserve the whole message's frames before sealing anything, so a
        // full queue refuses it whole and the counters stay in step.
        let frame_bytes = fragments
            .iter()
            .map(|fragment| {
                fragment.len()
                    + envelope::HEADER_BYTES
                    + channel::OVERHEAD_BYTES
                    + relay::FRAME_HEADER_BYTES
            })
            .sum();
        let mut reservation = match self.inner.relay.reserve(frame_bytes) {
            Ok(reservation) => reservation,
            Err(RelaySendError::QueueFull) => return Err(SendError::Busy),
            Err(_) => {
                let terminal = mark_closed(&mut state, CloseReason::TransportError);
                drop(state);
                if let Some(terminal) = terminal {
                    self.inner
                        .finish_close(CloseReason::TransportError, terminal);
                }
                return Err(SendError::Closed);
            }
        };
        // The reply slot is reserved after the relay accepts the frame.
        let owner = reply.map(|id| state.inbound.reserve(id)).transpose()?;

        for fragment in fragments {
            let Ok(sealed) = state.sealer.seal(&fragment) else {
                let terminal = mark_closed(&mut state, CloseReason::TransportError);
                drop(state);
                if let Some(terminal) = terminal {
                    self.inner
                        .finish_close(CloseReason::TransportError, terminal);
                }
                return Err(SendError::Closed);
            };
            if reservation.send(&self.inner.key.peer, sealed).is_err() {
                drop(reservation);
                let terminal = mark_closed(&mut state, CloseReason::TransportError);
                drop(state);
                if let Some(terminal) = terminal {
                    self.inner
                        .finish_close(CloseReason::TransportError, terminal);
                }
                return Err(SendError::Closed);
            }
        }
        Ok((true, owner))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct RunContext<A> {
    identity: Arc<crate::identity::Identity>,
    relay: RelayHandle,
    events: mpsc::Receiver<RelayEvent>,
    authorizer: Arc<A>,
    options: ManagerOptions,
    router: Arc<Mutex<ManagerState>>,
    commands: mpsc::Receiver<ManagerCommand>,
    command_sender: mpsc::Sender<ManagerCommand>,
    shutdown: watch::Receiver<bool>,
    incoming: mpsc::Sender<IncomingSession>,
}

async fn run<A: Authorizer + 'static>(context: RunContext<A>) {
    let RunContext {
        identity,
        relay,
        mut events,
        authorizer,
        options,
        router,
        mut commands,
        command_sender,
        mut shutdown,
        incoming,
    } = context;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let deadline = lock(&router).next_deadline();
        tokio::select! {
            event = events.recv() => {
                let Some(event) = event else {
                    break;
                };
                handle_relay_event(
                    event,
                    &identity,
                    &relay,
                    &authorizer,
                    options,
                    &router,
                    &command_sender,
                );
            }
            command = commands.recv() => {
                let Some(command) = command else {
                    break;
                };
                handle_command(
                    command,
                    &identity,
                    &relay,
                    options,
                    &router,
                    &incoming,
                );
            }
            () = wait_for_deadline(deadline) => {
                expire_handshakes(&router);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    shutdown_all(&router, CloseReason::Shutdown);
}

async fn wait_for_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending::<()>().await,
    }
}

fn handle_command(
    command: ManagerCommand,
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    options: ManagerOptions,
    router: &Arc<Mutex<ManagerState>>,
    incoming: &mpsc::Sender<IncomingSession>,
) {
    match command {
        ManagerCommand::Connect {
            peer,
            purpose,
            pin,
            delegation,
            reply,
        } => start_connect(
            peer, purpose, pin, delegation, reply, identity, relay, router,
        ),
        ManagerCommand::Hello1Done {
            key,
            generation,
            result,
        } => finish_hello1(&key, generation, result, relay, router),
        ManagerCommand::Hello3Done {
            key,
            generation,
            result,
        } => finish_hello3(&key, generation, *result, relay, options, router, incoming),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "One bounded command starts a handshake with its optional delegation."
)]
fn start_connect(
    peer: DeviceId,
    purpose: Purpose,
    pin: Option<PublicKey>,
    delegation: Option<serde_json::Value>,
    reply: oneshot::Sender<Result<IncomingSession, ConnectError>>,
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    router: &Arc<Mutex<ManagerState>>,
) {
    if lock(router)
        .peers
        .get(&peer)
        .is_some_and(PeerSessions::admission_refused)
    {
        let _ = reply.send(Err(ConnectError::AdmissionRefused));
        return;
    }

    let mut session_id = None;
    for _ in 0..8 {
        let candidate = match SessionId::random() {
            Ok(id) => id,
            Err(error) => {
                let _ = reply.send(Err(error.into()));
                return;
            }
        };
        let key = SessionKey {
            peer: peer.clone(),
            session_id: candidate,
        };
        if !lock(router).key_is_used(&key) {
            session_id = Some(candidate);
            break;
        }
    }
    let Some(session_id) = session_id else {
        let _ = reply.send(Err(ConnectError::IdentifierCollision));
        return;
    };

    let (waiting, hello1) = match Initiator::start_with_delegation(
        identity, purpose, session_id, &peer, pin, delegation,
    ) {
        Ok(started) => started,
        Err(error) => {
            let _ = reply.send(Err(error.into()));
            return;
        }
    };

    let key = SessionKey { peer, session_id };
    let generation =
        lock(router).reserve_initiator(&key, InitiatorStage::WaitingForHello2(waiting), reply);

    if let Err(error) = send_envelope(relay, &key, EnvelopeType::Hello1, &hello1)
        && let Some(pending) = lock(router).take_initiator(&key, Some(generation))
    {
        let _ = pending.reply.send(Err(error.into()));
    }
}

fn handle_relay_event<A: Authorizer + 'static>(
    event: RelayEvent,
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    authorizer: &Arc<A>,
    options: ManagerOptions,
    router: &Arc<Mutex<ManagerState>>,
    command_sender: &mpsc::Sender<ManagerCommand>,
) {
    match event {
        RelayEvent::Ready {
            features, peers, ..
        } => {
            let mut state = lock(router);
            state.presence.ready = true;
            state.presence.relay_binds_device_kind = features
                .iter()
                .any(|feature| feature == FEATURE_DEVICE_KIND);
            state.presence.peers = peers
                .into_iter()
                .map(|peer| (peer.device_id.clone(), peer))
                .collect();
        }
        RelayEvent::PeerOnline(peer) => {
            let mut state = lock(router);
            state.presence.peers.insert(peer.device_id.clone(), peer);
        }
        RelayEvent::PeerOffline(peer) | RelayEvent::Undeliverable(peer) => {
            handle_peer_offline(&peer, router);
        }
        RelayEvent::Disconnected(_) => {
            {
                let mut state = lock(router);
                state.presence = PresenceState::default();
            }
            cancel_all_peers(
                router,
                CloseReason::PeerOffline,
                PendingFailure::PeerOffline,
            );
        }
        RelayEvent::Data { from, payload } => {
            if let Some(envelope) = envelope::decode(&payload) {
                let key = SessionKey {
                    peer: from,
                    session_id: envelope.session_id,
                };
                match envelope.kind {
                    EnvelopeType::Data => {
                        let session = lock(router)
                            .peers
                            .get(&key.peer)
                            .and_then(|peer| peer.sessions.get(&key.session_id))
                            .map(|entry| entry.session.clone());
                        if let Some(session) = session {
                            session.receive(envelope.body);
                        } else {
                            answer_unknown(&key, relay, router);
                        }
                    }
                    EnvelopeType::Hello1 => handle_hello1(
                        &key,
                        envelope.body,
                        identity,
                        relay,
                        authorizer,
                        router,
                        command_sender,
                    ),
                    EnvelopeType::Hello2 => {
                        handle_hello2(&key, envelope.body, identity, relay, router);
                    }
                    EnvelopeType::Hello3 => handle_hello3(
                        &key,
                        envelope.body,
                        identity,
                        relay,
                        authorizer,
                        router,
                        command_sender,
                    ),
                    EnvelopeType::Hello4 => {
                        handle_hello4(&key, envelope.body, relay, options, router);
                    }
                    EnvelopeType::Abort => handle_abort(&key, envelope.body, router),
                }
            }
        }
    }
}

fn send_envelope(
    relay: &RelayHandle,
    key: &SessionKey,
    kind: EnvelopeType,
    body: &[u8],
) -> Result<(), RelaySendError> {
    relay.send(&key.peer, envelope::encode(kind, &key.session_id, body))
}

fn send_abort(relay: &RelayHandle, key: &SessionKey, message: &str) {
    let _ = relay.send(&key.peer, envelope::abort(&key.session_id, message));
}

fn handle_hello1<A: Authorizer + 'static>(
    key: &SessionKey,
    body: &[u8],
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    authorizer: &Arc<A>,
    router: &Arc<Mutex<ManagerState>>,
    command_sender: &mpsc::Sender<ManagerCommand>,
) {
    let reservation = {
        let mut state = lock(router);
        if state.key_is_used(key) {
            return;
        }
        state.reserve_responder(key)
    };
    let Ok(generation) = reservation else {
        send_abort(relay, key, ADMISSION_REFUSAL);
        return;
    };

    let (presence_device, relay_binds_kind) = lock(router).presence_for(&key.peer);
    let body = body.to_vec();
    let task_key = (*key).clone();
    let task_identity = Arc::clone(identity);
    let task_authorizer = Arc::clone(authorizer);
    let task_sender = command_sender.clone();
    let task = tokio::spawn(async move {
        let result = Responder::on_hello1(
            &task_identity,
            &task_key.peer,
            task_key.session_id,
            &body,
            Presence {
                device: presence_device.as_ref(),
                relay_binds_kind,
            },
            task_authorizer.as_ref(),
        )
        .await
        .map(|(responder, hello2)| (Box::new(responder), hello2));
        let _ = task_sender
            .send(ManagerCommand::Hello1Done {
                key: task_key,
                generation,
                result,
            })
            .await;
    });

    let mut task = Some(task);
    {
        let mut state = lock(router);
        if let Some(pending) = state
            .peers
            .get_mut(&key.peer)
            .and_then(|peer| peer.responders.get_mut(&key.session_id))
            && pending.generation == generation
            && matches!(&pending.stage, ResponderStage::AuthorizingHello1(_))
        {
            pending.stage = ResponderStage::AuthorizingHello1(task.take());
        }
    }
    if let Some(task) = task {
        task.abort();
    }
}

fn finish_hello1(
    key: &SessionKey,
    generation: u64,
    result: Result<(Box<Responder>, Vec<u8>), HandshakeError>,
    relay: &RelayHandle,
    router: &Arc<Mutex<ManagerState>>,
) {
    if lock(router)
        .peers
        .get(&key.peer)
        .and_then(|peer| peer.responders.get(&key.session_id))
        .is_some_and(|pending| {
            pending.generation == generation && pending.deadline <= Instant::now()
        })
    {
        let _ = lock(router).take_responder(key, Some(generation));
        return;
    }
    match result {
        Err(error) => {
            if lock(router).take_responder(key, Some(generation)).is_some() {
                send_abort(relay, key, error.abort_message());
            }
        }
        Ok((responder, hello2)) => {
            {
                let mut state = lock(router);
                let Some(pending) = state
                    .peers
                    .get_mut(&key.peer)
                    .and_then(|peer| peer.responders.get_mut(&key.session_id))
                else {
                    return;
                };
                if pending.generation != generation
                    || !matches!(&pending.stage, ResponderStage::AuthorizingHello1(_))
                {
                    return;
                }
                pending.stage = ResponderStage::Ready(responder);
            };
            if send_envelope(relay, key, EnvelopeType::Hello2, &hello2).is_err()
                && lock(router).take_responder(key, Some(generation)).is_some()
            {
                send_abort(relay, key, CloseReason::TransportError.as_str());
            }
        }
    }
}

fn handle_hello2(
    key: &SessionKey,
    body: &[u8],
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    router: &Arc<Mutex<ManagerState>>,
) {
    let Some(pending) = lock(router).take_initiator(key, None) else {
        answer_unknown(key, relay, router);
        return;
    };

    let PendingInitiator {
        generation,
        deadline,
        stage,
        reply,
    } = pending;
    if deadline <= Instant::now() {
        let _ = reply.send(Err(ConnectError::Timeout));
        return;
    }
    let result = match stage {
        InitiatorStage::WaitingForHello2(waiting) => waiting.on_hello2(identity, body),
        InitiatorStage::WaitingForHello4(_) => Err(HandshakeError::UnexpectedMessage(
            "Unexpected hello2.".to_owned(),
        )),
    };
    let (waiting_for_hello4, hello3) = match result {
        Ok(result) => result,
        Err(error) => {
            let _ = reply.send(Err(error.into()));
            return;
        }
    };

    restore_initiator(
        router,
        key,
        PendingInitiator {
            generation,
            deadline,
            stage: InitiatorStage::WaitingForHello4(waiting_for_hello4),
            reply,
        },
    );
    if let Err(error) = send_envelope(relay, key, EnvelopeType::Hello3, &hello3)
        && let Some(pending) = lock(router).take_initiator(key, Some(generation))
    {
        let _ = pending.reply.send(Err(error.into()));
    }
}

fn handle_hello3<A: Authorizer + 'static>(
    key: &SessionKey,
    body: &[u8],
    identity: &Arc<crate::identity::Identity>,
    relay: &RelayHandle,
    authorizer: &Arc<A>,
    router: &Arc<Mutex<ManagerState>>,
    command_sender: &mpsc::Sender<ManagerCommand>,
) {
    let stage = lock(router)
        .peers
        .get(&key.peer)
        .and_then(|peer| peer.responders.get(&key.session_id))
        .map(|pending| match &pending.stage {
            ResponderStage::AuthorizingHello1(_) => 0,
            ResponderStage::Ready(_) => 1,
            ResponderStage::FinishingHello3(_) => 2,
        });
    let Some(stage) = stage else {
        answer_unknown(key, relay, router);
        return;
    };
    let expired = lock(router)
        .peers
        .get(&key.peer)
        .and_then(|peer| peer.responders.get(&key.session_id))
        .is_some_and(|pending| pending.deadline <= Instant::now());
    if expired {
        if let Some(mut pending) = lock(router).take_responder(key, None) {
            pending.stage.abort_task();
        }
        return;
    }
    if stage == 2 {
        return;
    }

    let Some(mut pending) = lock(router).take_responder(key, None) else {
        answer_unknown(key, relay, router);
        return;
    };
    let responder = match pending.stage {
        ResponderStage::AuthorizingHello1(mut task) => {
            if let Some(task) = task.take() {
                task.abort();
            }
            send_abort(
                relay,
                key,
                HandshakeError::UnexpectedMessage("Unexpected hello3.".to_owned()).abort_message(),
            );
            return;
        }
        ResponderStage::Ready(responder) => *responder,
        ResponderStage::FinishingHello3(task) => {
            pending.stage = ResponderStage::FinishingHello3(task);
            restore_responder(router, key, pending);
            return;
        }
    };

    let generation = pending.generation;
    pending.stage = ResponderStage::FinishingHello3(None);
    restore_responder(router, key, pending);

    let (presence_device, relay_binds_kind) = lock(router).presence_for(&key.peer);
    let body = body.to_vec();
    let task_key = key.clone();
    let task_identity = Arc::clone(identity);
    let task_authorizer = Arc::clone(authorizer);
    let task_sender = command_sender.clone();
    let task = tokio::spawn(async move {
        let result = responder
            .on_hello3(
                &task_identity,
                &body,
                Presence {
                    device: presence_device.as_ref(),
                    relay_binds_kind,
                },
                task_authorizer.as_ref(),
            )
            .await;
        let _ = task_sender
            .send(ManagerCommand::Hello3Done {
                key: task_key,
                generation,
                result: Box::new(result),
            })
            .await;
    });

    let mut task = Some(task);
    {
        let mut state = lock(router);
        if let Some(pending) = state
            .peers
            .get_mut(&key.peer)
            .and_then(|peer| peer.responders.get_mut(&key.session_id))
            && pending.generation == generation
            && matches!(&pending.stage, ResponderStage::FinishingHello3(_))
        {
            pending.stage = ResponderStage::FinishingHello3(task.take());
        }
    }
    if let Some(task) = task {
        task.abort();
    }
}

fn finish_hello3(
    key: &SessionKey,
    generation: u64,
    result: Result<(Established, Vec<u8>), HandshakeError>,
    relay: &RelayHandle,
    options: ManagerOptions,
    router: &Arc<Mutex<ManagerState>>,
    incoming: &mpsc::Sender<IncomingSession>,
) {
    if lock(router)
        .peers
        .get(&key.peer)
        .and_then(|peer| peer.responders.get(&key.session_id))
        .is_some_and(|pending| {
            pending.generation == generation && pending.deadline <= Instant::now()
        })
    {
        let _ = lock(router).take_responder(key, Some(generation));
        return;
    }
    match result {
        Err(error) => {
            if lock(router).take_responder(key, Some(generation)).is_some() {
                send_abort(relay, key, error.abort_message());
            }
        }
        Ok((established, hello4)) => {
            let Some(pending) = lock(router).take_responder(key, Some(generation)) else {
                return;
            };
            if !matches!(pending.stage, ResponderStage::FinishingHello3(_)) {
                return;
            }
            let Ok((session, secure)) = SecureSession::create(
                established,
                handshake::Role::Responder,
                relay.clone(),
                router,
                options,
                generation,
            ) else {
                send_abort(relay, key, CloseReason::TransportError.as_str());
                return;
            };
            lock(router).register_session(key, generation, secure.clone());
            if send_envelope(relay, key, EnvelopeType::Hello4, &hello4).is_err() {
                secure.terminate(CloseReason::TransportError);
                return;
            }
            if let Err(error) = incoming.try_send(session) {
                error
                    .into_inner()
                    .secure_session
                    .terminate(CloseReason::TransportError);
            }
        }
    }
}

fn handle_hello4(
    key: &SessionKey,
    body: &[u8],
    relay: &RelayHandle,
    options: ManagerOptions,
    router: &Arc<Mutex<ManagerState>>,
) {
    let Some(pending) = lock(router).take_initiator(key, None) else {
        answer_unknown(key, relay, router);
        return;
    };
    if pending.deadline <= Instant::now() {
        let _ = pending.reply.send(Err(ConnectError::Timeout));
        return;
    }
    let generation = pending.generation;
    let reply = pending.reply;
    let established = match pending.stage {
        InitiatorStage::WaitingForHello4(waiting) => waiting.on_hello4(body),
        InitiatorStage::WaitingForHello2(_) => Err(HandshakeError::UnexpectedMessage(
            "Unexpected hello4.".to_owned(),
        )),
    };
    let established = match established {
        Ok(established) => established,
        Err(error) => {
            let _ = reply.send(Err(error.into()));
            return;
        }
    };
    let (incoming, secure) = match SecureSession::create(
        established,
        handshake::Role::Initiator,
        relay.clone(),
        router,
        options,
        generation,
    ) {
        Ok(session) => session,
        Err(error) => {
            send_abort(relay, key, CloseReason::TransportError.as_str());
            let _ = reply.send(Err(error.into()));
            return;
        }
    };
    lock(router).register_session(key, generation, secure.clone());
    if let Err(Ok(incoming)) = reply.send(Ok(incoming)) {
        incoming.secure_session.terminate(CloseReason::Closed);
    }
}

/// A peer's abort text without control characters, at most 256 of them,
/// since callers show it.
fn printable(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).take(256).collect()
}

fn answer_unknown(key: &SessionKey, relay: &RelayHandle, router: &Arc<Mutex<ManagerState>>) {
    if lock(router).answer_unknown(key, Instant::now()) {
        send_abort(relay, key, envelope::UNKNOWN_SESSION);
    }
}

fn handle_abort(key: &SessionKey, body: &[u8], router: &Arc<Mutex<ManagerState>>) {
    let (session, responder, initiator) = {
        let mut state = lock(router);
        let session = state
            .peers
            .get(&key.peer)
            .and_then(|peer| peer.sessions.get(&key.session_id))
            .map(|entry| entry.session.clone());
        if session.is_some() {
            (session, None, None)
        } else if state
            .peers
            .get(&key.peer)
            .is_some_and(|peer| peer.responders.contains_key(&key.session_id))
        {
            let responder = state.take_responder(key, None);
            (None, responder, None)
        } else {
            let initiator = state.take_initiator(key, None);
            (None, None, initiator)
        }
    };

    if let Some(session) = session {
        session.close_after_received(CloseReason::PeerClosed);
    }
    if let Some(mut responder) = responder {
        responder.stage.abort_task();
    }
    if let Some(initiator) = initiator {
        let message = envelope::abort_message(body)
            .unwrap_or_else(|| "The other computer refused the connection.".to_owned());
        let _ = initiator
            .reply
            .send(Err(ConnectError::PeerAborted(printable(&message))));
    }
}

fn restore_initiator(
    router: &Arc<Mutex<ManagerState>>,
    key: &SessionKey,
    pending: PendingInitiator,
) {
    let generation = pending.generation;
    let deadline = pending.deadline;
    let mut state = lock(router);
    state
        .peers
        .entry(key.peer.clone())
        .or_default()
        .initiators
        .insert(key.session_id, pending);
    state.add_deadline(
        deadline,
        DeadlineKey {
            key: key.clone(),
            generation,
            direction: HandshakeDirection::Initiator,
        },
    );
}

fn restore_responder(
    router: &Arc<Mutex<ManagerState>>,
    key: &SessionKey,
    pending: PendingResponder,
) {
    let generation = pending.generation;
    let deadline = pending.deadline;
    let mut state = lock(router);
    state
        .peers
        .entry(key.peer.clone())
        .or_default()
        .responders
        .insert(key.session_id, pending);
    state.add_deadline(
        deadline,
        DeadlineKey {
            key: key.clone(),
            generation,
            direction: HandshakeDirection::Responder,
        },
    );
}

fn handle_peer_offline(peer: &DeviceId, router: &Arc<Mutex<ManagerState>>) {
    lock(router).presence.peers.remove(peer);
    if let Some(peer_sessions) = take_peer(router, peer) {
        dispose_peer(
            peer_sessions,
            CloseReason::PeerOffline,
            PendingFailure::PeerOffline,
        );
    }
}

fn take_peer(router: &Arc<Mutex<ManagerState>>, peer_id: &DeviceId) -> Option<PeerSessions> {
    let mut state = lock(router);
    let peer = state.peers.remove(peer_id)?;
    for (session_id, pending) in &peer.initiators {
        state.remove_deadline(
            pending.deadline,
            &DeadlineKey {
                key: SessionKey {
                    peer: peer_id.clone(),
                    session_id: *session_id,
                },
                generation: pending.generation,
                direction: HandshakeDirection::Initiator,
            },
        );
    }
    for (session_id, pending) in &peer.responders {
        state.remove_deadline(
            pending.deadline,
            &DeadlineKey {
                key: SessionKey {
                    peer: peer_id.clone(),
                    session_id: *session_id,
                },
                generation: pending.generation,
                direction: HandshakeDirection::Responder,
            },
        );
    }
    Some(peer)
}

#[derive(Clone, Copy)]
enum PendingFailure {
    PeerOffline,
    Shutdown,
}

impl PendingFailure {
    fn connect_error(self) -> ConnectError {
        match self {
            Self::PeerOffline => ConnectError::PeerOffline,
            Self::Shutdown => ConnectError::Shutdown,
        }
    }
}

fn dispose_peer(peer: PeerSessions, reason: CloseReason, failure: PendingFailure) {
    for pending in peer.initiators.into_values() {
        let _ = pending.reply.send(Err(failure.connect_error()));
    }
    for mut pending in peer.responders.into_values() {
        pending.stage.abort_task();
    }
    for entry in peer.sessions.into_values() {
        if reason == CloseReason::PeerOffline {
            entry.session.close_after_received(reason);
        } else {
            entry.session.terminate(reason);
        }
    }
}

fn cancel_all_peers(
    router: &Arc<Mutex<ManagerState>>,
    reason: CloseReason,
    failure: PendingFailure,
) {
    let peers = {
        let mut state = lock(router);
        let peers = std::mem::take(&mut state.peers);
        state.deadlines.clear();
        peers
    };
    for peer in peers.into_values() {
        dispose_peer(peer, reason, failure);
    }
}

fn shutdown_all(router: &Arc<Mutex<ManagerState>>, reason: CloseReason) {
    let work = {
        let mut state = lock(router);
        state.presence = PresenceState::default();
        state.take_all()
    };
    for peer in work.peers.into_values() {
        dispose_peer(peer, reason, PendingFailure::Shutdown);
    }
}

fn expire_handshakes(router: &Arc<Mutex<ManagerState>>) {
    let expired = lock(router).expire_due(Instant::now());
    for handshake in expired {
        if let ExpiredHandshake::Initiator(reply) = handshake {
            let _ = reply.send(Err(ConnectError::Timeout));
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::Receiver;

    use super::*;
    use crate::{
        DeviceKind,
        rpc::{RequestTimeout, RpcError, Transport},
        testing::{controller::Controller, stub_relay::StubRelay},
    };

    #[test]
    fn only_the_control_budget_uses_the_manager_reserve() {
        let options = ManagerOptions {
            total_memory: 192 << 20,
            ..ManagerOptions::default()
        };
        let manager = options.memory_budget(None);
        let mut background = Charge::new(&options.memory_budget(Some(Purpose::Control)), &manager);
        assert!(background.resize(144 << 20));
        assert!(!Charge::new(&options.memory_budget(Some(Purpose::Pair)), &manager).resize(1));
        assert!(Charge::new(&options.memory_budget(Some(Purpose::Control)), &manager).resize(1));
    }

    #[test]
    fn a_closed_receiver_ends_the_session_when_the_event_class_is_full() {
        let (sender, mut receiver) = mpsc::channel(INBOUND_CAPACITY);
        let _terminal = sender.clone().try_reserve_owned().unwrap();
        let mut queue = InboundQueue::new(sender);
        for _ in 0..EVENT_SLOTS {
            assert!(
                queue
                    .send(InboundClass::Event, None, Inbound::Activity)
                    .is_ok()
            );
        }
        receiver.close();
        let last = queue.send(InboundClass::Event, None, Inbound::Activity);
        assert!(matches!(last, Err((Some(CloseReason::TransportError), _))));
    }

    #[test]
    fn a_message_that_the_parser_refuses_uses_the_invalid_slot() {
        let event = Value::object([
            ("kind", Value::from("event")),
            ("name", Value::from("")),
            ("payload", Value::Null),
        ]);
        let (class, reply) = InboundClass::of(&event);
        assert!(matches!(class, InboundClass::Invalid) && reply.is_none());
    }

    fn state_on(sender: mpsc::Sender<Inbound>) -> Mutex<SecureSessionState> {
        let keys = handshake::SessionKeys {
            initiator_to_responder: [1; 32],
            responder_to_initiator: [2; 32],
            sas: String::new(),
        };
        let (sealer, opener) =
            channel::pair(&keys, handshake::Role::Responder, &SessionId([0; 16])).unwrap();
        Mutex::new(SecureSessionState {
            serial: Arc::default(),
            closing: Arc::default(),
            sealer,
            opener,
            assembler: Assembler::new(message::MAX_READ_BYTES),
            reassembly: Charge::none(),
            decoder: None,
            close_after: None,
            terminal: sender.clone().try_reserve_owned().ok(),
            inbound: InboundQueue::new(sender),
            closed: None,
        })
    }

    struct NoRequests;

    impl rpc::Handler for NoRequests {
        fn request(
            &self,
            method: String,
            _: Value,
        ) -> impl std::future::Future<Output = Result<Value, rpc::RemoteError>> + Send {
            std::future::ready(Err(rpc::RemoteError::unknown_method(&method)))
        }

        fn event(&self, _: String, _: Value) {}
    }

    async fn test_session() -> (StubRelay, Controller, SecureSession, Receiver<Inbound>) {
        let stub = StubRelay::start().await.unwrap();
        let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
        let (sender, receiver) = mpsc::channel(INBOUND_CAPACITY);
        let state = state_on(sender);
        let closing = lock(&state).closing.clone();
        let serial = lock(&state).serial.clone();
        let session = SecureSession {
            inner: Arc::new(SecureSessionInner {
                key: SessionKey {
                    peer: PublicKey::from_bytes([1; 32]).device_id(),
                    session_id: SessionId([0; 16]),
                },
                generation: 0,
                relay: controller.relay_handle(),
                router: Weak::new(),
                write_cap: MAX_SESSION_WRITE_BYTES,
                memory: MemoryBudget::new(64),
                serial,
                closing,
                state,
            }),
        };
        (stub, controller, session, receiver)
    }

    async fn test_rpc_session() -> (StubRelay, Controller, SecureSession, rpc::RpcHandle) {
        let (stub, controller, session, receiver) = test_session().await;
        let rpc = rpc::spawn(
            session.clone(),
            receiver,
            NoRequests,
            rpc::RpcOptions::default(),
        );
        (stub, controller, session, rpc)
    }

    fn test_reply() -> Value {
        Value::object([
            ("kind", Value::from("response")),
            ("id", Value::Number(1.0)),
            ("ok", Value::Bool(true)),
            ("value", Value::Null),
        ])
    }

    async fn wait_for_reservation(link: &SecureSession, id: u64) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !lock(&link.inner.state).inbound.awaiting.contains_key(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    fn test_request() -> Value {
        rpc::request_message(1, "ask", Value::Null)
    }

    #[tokio::test]
    async fn a_lease_releases_only_its_own_reservation() {
        let (_stub, _controller, session, _receiver) = test_session().await;
        let earlier = session.start_request(1, test_request()).unwrap();
        session.deliver(test_reply(), Charge::none());
        let later = session.start_request(1, test_request());
        assert!(later.is_ok(), "Admit the next request with the same ID.");
        drop(earlier);
        let held = lock(&session.inner.state).inbound.awaiting.contains_key(&1);
        session.deliver(test_reply(), Charge::none());
        let queued = lock(&session.inner.state).inbound.queued[InboundClass::Reply as usize] == 2;
        let message = "Keep the later reservation and queue its reply.";
        assert!(held && queued, "{message}");
    }

    #[tokio::test]
    async fn a_reply_slot_is_reusable_after_each_end() {
        let (_stub, _controller, session, mut receiver) = test_session().await;
        let start = || session.start_request(1, test_request());
        let reserve = |id| lock(&session.inner.state).inbound.reserve(id);
        for id in 2..=u64::try_from(rpc::MAX_PENDING).unwrap() {
            reserve(id).unwrap();
        }
        let earlier = start().unwrap();
        session.deliver(test_reply(), Charge::none());
        drop(earlier);
        let full = reserve(0) == Err(SendError::Busy);
        assert!(full, "Count an unread reply as a used slot.");
        let reply = Inbound::Message(test_reply(), Charge::none());
        assert_eq!(receiver.try_recv(), Ok(reply));
        drop(start().unwrap());
        session.deliver(test_reply(), Charge::none());
        assert_eq!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        let ending = start().unwrap();
        session.close(CloseReason::Closed);
        assert!(lock(&session.inner.state).inbound.awaiting.is_empty());
        drop(ending);
        assert!(lock(&session.inner.state).inbound.awaiting.is_empty());
        assert!(matches!(start(), Err(SendError::Closed)));
    }

    #[tokio::test]
    async fn a_refused_duplicate_keeps_the_original_reply_reservation() {
        let (_stub, _controller, session, rpc) = test_rpc_session().await;
        let _lease = session.start_request(1, test_request()).unwrap();
        let refused = rpc.request("ask", Value::Null, RequestTimeout::Never).await;
        assert!(
            matches!(refused, Err(RpcError::Remote(error)) if error.code.as_deref() == Some(rpc::codes::QUEUE_FULL))
        );
        let (rejected, close) = queue_message(
            &session.inner.state,
            InboundClass::Reply,
            Some(1),
            Inbound::Message(test_reply(), Charge::none()),
        );
        assert!(rejected.is_none() && close.is_none());
    }

    #[tokio::test]
    async fn a_closing_session_refuses_new_requests_and_delivers_what_it_received() {
        let (_stub, _controller, session, rpc) = test_rpc_session().await;
        let first_rpc = rpc.clone();
        let first = tokio::spawn(async move {
            first_rpc
                .request("ask", Value::Null, RequestTimeout::Never)
                .await
        });
        wait_for_reservation(&session, 1).await;
        assert!(session.with_open_input(|| {
            assert!(session.inner.serial.try_lock().is_err(), "Input scope");
        }));
        session.close_after_received(CloseReason::PeerClosed);
        assert!(session.is_closing(), "Input during drain");
        assert!(!session.with_open_input(|| unreachable!()));

        tokio::select! {
            refused = rpc.request("ask", Value::Null, RequestTimeout::Never) => {
                assert_eq!(refused, Err(RpcError::Closed(CloseReason::PeerClosed)));
            }
            () = wait_for_reservation(&session, 2) => panic!("a request was sent while the session was closing"),
        }
        assert!(!session.is_closed());
        session.deliver(test_reply(), Charge::none());
        session.terminate(CloseReason::PeerClosed);
        assert_eq!(first.await.unwrap(), Ok(Value::Null));
        assert_eq!(rpc.closed().await, CloseReason::PeerClosed);
    }

    #[test]
    fn a_rejected_message_is_dropped_after_the_lock_is_released() {
        let (sender, _receiver) = mpsc::channel(INBOUND_CAPACITY);
        let state = state_on(sender);
        let event = |held| Inbound::Message(Value::Undefined, held);
        for _ in 0..EVENT_SLOTS {
            let (rejected, _) =
                queue_message(&state, InboundClass::Event, None, event(Charge::none()));
            assert!(rejected.is_none());
        }
        let memory = MemoryBudget::new(64);
        let mut held = Charge::new(&memory, &MemoryBudget::new(64));
        assert!(held.resize(16));
        let (rejected, close) = queue_message(&state, InboundClass::Event, None, event(held));
        assert!(state.try_lock().is_ok());
        assert!(close.is_none());
        assert_eq!(memory.used(), 16);
        drop(rejected);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_reply_without_a_reservation_ends_the_session_when_the_receiver_is_closed() {
        let (sender, mut receiver) = mpsc::channel(INBOUND_CAPACITY);
        let state = state_on(sender);
        let reply = || {
            let value = Value::object([
                ("kind", Value::from("response")),
                ("id", Value::Number(7.0)),
                ("ok", Value::Bool(true)),
            ]);
            Inbound::Message(value, Charge::none())
        };
        let (rejected, close) = queue_message(&state, InboundClass::Reply, Some(7), reply());
        assert!(rejected.is_some() && close.is_none());
        receiver.close();
        let (_, close) = queue_message(&state, InboundClass::Reply, Some(7), reply());
        assert!(matches!(close, Some((CloseReason::TransportError, _))));
    }
}
