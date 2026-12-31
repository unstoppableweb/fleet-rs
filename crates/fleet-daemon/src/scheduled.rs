//! Scheduled sends: messages sent to a session at a due time, through the
//! same path as an immediate `send_turn`.
//!
//! The store holds every record; this service keeps the open ones (`pending`
//! and `sending`) in memory, ordered by due time, and one timer task fires
//! them. Every transition is written to the store first, then applied in
//! memory and announced (`scheduled_send_upserted`), all under one async
//! mutex: firing takes a record from `pending` to `sending` under it, and
//! cancel and update check `pending` under it, so whichever comes first wins
//! and the other gets `Conflict`.
//!
//! `sending` is written with the turn id before delivery. A daemon that stops
//! mid-send never sends twice: the next start checks the exact turn for evidence.

pub(crate) mod outcome;

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(feature = "test-support")]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::attachment::MAX_PER_MESSAGE;
use fleet_core::event::{Notice, Provenance, Severity, TurnInput};
use fleet_core::limits::MAX_PROMPT_BYTES;
use fleet_core::model::{InterruptionCause, UsageLimitKind};
use fleet_core::model::{SendOptions, SessionStateKind};
use fleet_core::scheduled::{
    CreatorProcess, MAX_AHEAD_MS, ScheduledBy, ScheduledClient, ScheduledCreator, ScheduledError,
    ScheduledOccurrence, ScheduledSend, ScheduledState,
};
use fleet_core::session_credential::clean_blocks;
use fleet_core::{EndpointId, ScheduledSendId, SessionId, Timestamp, TurnId};
use fleet_protocol::event::EventBody;
use fleet_protocol::{ErrorCode, Page, PageRequest};
use fleet_store::scheduled::{self, ScheduledFilter};
use fleet_store::{Store, StoreError, WriteCmd, sessions};
use futures::future::BoxFuture;
use outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};
#[cfg(feature = "test-support")]
use tokio::sync::oneshot;
use tokio::sync::{Mutex, Notify, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::bus::EventBus;
use crate::ctx::{Caller, ProcessIdentity, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::{Activity, SessionManager, UsageLimitHit};
use crate::worktrees::WorktreeService;

/// Most scheduled sends in flight at once, so a thousand due together (a
/// restart after downtime) do not flood admission with resumes. A send whose
/// session is resuming or running a turn waits in line without a slot
/// ([`Open::defer`]), so the slots go to sends that can be delivered.
const MAX_IN_FLIGHT: usize = 8;
/// Final records older than this are pruned at start.
const KEEP_FINAL: Duration = Duration::from_hours(30 * 24);
/// Most record JSON one `list_scheduled_sends` page carries: half the 8 MiB
/// frame, leaving room for the envelope and the codec's own expansion.
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 1024;
const OCCURRENCE_ERROR_RESERVE: usize = MAX_ERROR_BYTES + 32;
/// How long a due send waits, in line and without a delivery slot, for its
/// session to finish resuming or another send to it (then it fires anyway,
/// and a still-settling session refuses it `conflict`). A running turn holds
/// a send that does not steer until the turn ends, with no limit.
const DEFER_LIMIT_MS: i64 = 120_000;
/// How long shutdown waits for sends being delivered to record their outcome.
pub(crate) const DRAIN_WAIT: Duration = Duration::from_secs(10);
/// How often a waiting send looks at its session again.
const DEFER_STEP_MS: i64 = 1_000;
/// How often a send held by a running turn looks again: turns run for
/// minutes, and many sends can wait on them.
const DEFER_BUSY_STEP_MS: i64 = 5_000;
/// Most pending (or sending) scheduled sends one session may have.
const MAX_OPEN_PER_SESSION: usize = 100;
/// Most pending (or sending) scheduled sends in all.
const MAX_OPEN: usize = 10_000;
/// Most text, attachment paths and creator trees the pending scheduled sends
/// hold in all; they are kept in memory.
const MAX_OPEN_BYTES: usize = 64 * 1024 * 1024;
/// How often old final records are pruned while the daemon runs.
const PRUNE_EVERY: Duration = Duration::from_hours(24);
/// Longest the system clock sleeps before reading the wall clock again.
const MAX_SLEEP: Duration = Duration::from_secs(30);
/// How often the outcome of a fired send is written before it is given up
/// to the next start's recovery.
const FINISH_ATTEMPTS: u32 = 30;
const ACCEPTED_TURN_PENDING: &str = "accepted_turn_pending";
/// How long the timer waits before trying again after a store write failed.
const RETRY_AFTER_ERROR: Duration = Duration::from_secs(1);
/// What a usage-limit resume says.
pub const USAGE_RESUME_TEXT: &str = "Your usage limit has reset. Continue where you left off.";
/// How long after the harness's reset time a usage-limit resume is sent, and
/// the least it waits from now.
const USAGE_RESUME_MARGIN_MS: i64 = 60_000;
/// The first wait of a usage-limit resume when no reset time is known.
const USAGE_RESUME_BACKOFF_MS: i64 = 5 * 60_000;
/// The longest unknown-reset wait.
const USAGE_RESUME_MAX_BACKOFF_MS: i64 = 60 * 60_000;
pub(crate) const RETRY_TRIES: u32 = 5;
pub(crate) const RETRY_EXHAUSTED_CODE: &str = "retry_exhausted";
pub(crate) const RETRY_EXHAUSTED_TEXT: &str =
    "The provider kept refusing the turn; there are no more automatic tries.";
pub(crate) const CAPACITY_RETRY_CODE: &str = "capacity_retry";
pub(crate) const QUEUED_NOT_SENT: &str = "queued_send_not_sent";

/// What the sender of a lost message can do; the second when the agent may have it.
pub(crate) const NEXT_STEP: [&str; 2] = [
    "You can send it again.",
    "Look into its chat before you send it again.",
];
pub(crate) const SCHEDULED_NEXT_STEP: &str = "Look at the scheduled send before you send it again.";

pub(crate) fn retain_retry_notice(notice: &Notice) -> bool {
    matches!(
        notice.code.as_str(),
        RETRY_EXHAUSTED_CODE
            | CAPACITY_RETRY_CODE
            | "held_turn_not_sent"
            | "delivery_unknown"
            | "delegate_not_started"
            | "scheduled_send_failed"
            | "initial_prompt_failed"
            | QUEUED_NOT_SENT
    )
}

/// Probe turns that do not end within this window hand the endpoint to the
/// next held retry.
const USAGE_PROBE_TIMEOUT_MS: i64 = 30 * 60_000;
/// Spacing between held retries after an endpoint probe succeeds.
const USAGE_RELEASE_SPACING_MS: i64 = 15_000;

/// One-shot pause immediately before a scheduled send reaches session
/// admission. Available only to daemon integration tests.
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct DeliveryGate(parking_lot::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>);

#[cfg(feature = "test-support")]
impl DeliveryGate {
    /// Pauses the next delivery and returns its arrival and release handles.
    pub fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *self.0.lock() = Some((reached_tx, release_rx));
        (reached, release)
    }

    async fn pause(&self) {
        let armed = self.0.lock().take();
        if let Some((reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.await;
        }
    }
}

/// One-shot pause after a probe turn ends but before its outcome is resolved.
/// Available only to daemon integration tests.
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct UsageOutcomeGate(
    parking_lot::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
);

#[cfg(feature = "test-support")]
impl UsageOutcomeGate {
    /// Pauses the next outcome and returns its arrival and release handles.
    pub fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *self.0.lock() = Some((reached_tx, release_rx));
        (reached, release)
    }

    async fn pause(&self) {
        let armed = self.0.lock().take();
        if let Some((reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.await;
        }
    }
}

/// Wall-clock time for the scheduler: the system clock, or in tests one they
/// move by hand (`test_support::ManualClock`).
pub trait Clock: Send + Sync + fmt::Debug {
    /// Now.
    fn now(&self) -> Timestamp;
    /// Resolves at or after `at`; it may resolve early (the caller checks
    /// the time again).
    fn sleep_until(&self, at: Timestamp) -> BoxFuture<'_, ()>;
}

/// The system clock.
#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }

    fn sleep_until(&self, at: Timestamp) -> BoxFuture<'_, ()> {
        // Tokio sleeps on the monotonic clock, which stops while the machine
        // is suspended: wake at least every `MAX_SLEEP` to read the wall clock
        // again, so a send never fires late by the time a laptop was closed.
        let wait = at.since(Timestamp::now()).min(MAX_SLEEP);
        Box::pin(tokio::time::sleep(wait))
    }
}

/// The open records: every `pending` one in `due` order, and the `sending`
/// ones too in `by_id` (so cancel and update see them and refuse). They are
/// held whole, so their number and size are capped (`schedule` refuses
/// beyond [`MAX_OPEN_PER_SESSION`], [`MAX_OPEN`] and [`MAX_OPEN_BYTES`]).
#[derive(Debug, Default)]
struct Open {
    by_id: HashMap<ScheduledSendId, ScheduledSend>,
    due: BTreeSet<(Timestamp, ScheduledSendId)>,
    unavailable_usage_retries: HashSet<ScheduledSendId>,
    per_session: HashMap<SessionId, usize>,
    bytes: usize,
    /// Due records waiting for their session (resuming or running a turn)
    /// without a delivery slot: the time they wait under in `due` instead of
    /// their `due_at`, and when their wait started (a running turn starts it
    /// again at each look). In memory only.
    deferred: HashMap<ScheduledSendId, (Timestamp, Timestamp)>,
    /// Occurrences waiting for idle after steering was refused.
    wait_for_idle: HashSet<ScheduledSendId>,
    /// Sessions a send is being delivered to: at most one at a time each, so
    /// two sends due together go one after the other.
    sending: std::collections::HashSet<SessionId>,
    usage_turns: HashMap<SessionId, (TurnId, UsageCounts)>,
    pending_usage_counts: HashMap<ScheduledSendId, UsageCounts>,
    /// Durable usage-limit stops whose automatic retry could not fit yet.
    /// Each value is `(stop_at, retry_at)`; capacity release wakes it early.
    deferred_usage_resumes: HashMap<SessionId, (Timestamp, Timestamp)>,
    /// Endpoint identity captured on the usage-limit hit. None means the
    /// retry is ungrouped. The source is the session's effective endpoint,
    /// never the proxy's attribution header.
    usage_endpoints: HashMap<ScheduledSendId, EndpointId>,
    /// Active probe turns, indexed for exact outcome lookup.
    usage_probe_turns: HashMap<(SessionId, TurnId), EndpointId>,
    /// shortcut: Probe state exists only in memory. Restart rebuilds it from
    /// pending retries and their persisted usage-stop endpoint.
    usage_groups: HashMap<EndpointId, UsageProbeGroup>,
    /// Retries released by a successful probe. Their due dates are paced when
    /// the scheduler actually dispatches them, including after overdue wake.
    released_usage: HashSet<ScheduledSendId>,
    release_pending: HashMap<EndpointId, BTreeSet<ScheduledSendId>>,
    /// Stable pacing order for released retries; deferral may change `due_at`.
    release_order: HashMap<ScheduledSendId, Timestamp>,
    release_after: HashMap<EndpointId, Timestamp>,
}

type UsageCounts = [u32; 2];

#[derive(Debug, Default)]
struct UsageProbeGroup {
    state: UsageProbeState,
    candidate: Option<ScheduledSendId>,
    /// A retry with a known reset is not a group member, but its turn can
    /// resolve a group whose unknown probe hit the limit again.
    waiting_probe: Option<ScheduledSendId>,
    held: BTreeSet<ScheduledSendId>,
    next_cycle: BTreeSet<ScheduledSendId>,
}

#[derive(Debug, Default, Clone, Copy)]
enum UsageProbeState {
    #[default]
    Idle,
    Probing {
        schedule: ScheduledSendId,
        session: SessionId,
        turn: TurnId,
        since: Timestamp,
    },
    Waiting {
        until: Timestamp,
    },
    HandingOff {
        schedule: ScheduledSendId,
        retry_at: Timestamp,
    },
    Releasing {
        schedule: ScheduledSendId,
        session: SessionId,
        turn: TurnId,
        retry_at: Timestamp,
    },
}

impl Open {
    fn take_usage_turn(&mut self, session: SessionId, turn: TurnId) -> UsageCounts {
        match self.usage_turns.get(&session) {
            Some(&(active, counts)) if active == turn => {
                self.usage_turns.remove(&session);
                counts
            }
            _ => UsageCounts::default(),
        }
    }

    fn insert(&mut self, send: ScheduledSend) {
        if send.state == ScheduledState::Pending && self.usage_eligible(send.id) {
            self.due.insert((send.due_at, send.id));
        }
        *self.per_session.entry(send.session).or_default() += 1;
        self.bytes += weight(&send);
        if let Some(old) = self.by_id.insert(send.id, send) {
            self.forget(&old);
        }
    }

    fn remove(&mut self, id: ScheduledSendId) -> Option<ScheduledSend> {
        let send = self.by_id.remove(&id)?;
        self.wait_for_idle.remove(&id);
        let key = self.deferred.remove(&id).map_or(send.due_at, |(at, _)| at);
        self.due.remove(&(key, id));
        if send.state == ScheduledState::Sending {
            self.sending.remove(&send.session);
        }
        self.forget(&send);
        Some(send)
    }

    fn usage_eligible(&self, id: ScheduledSendId) -> bool {
        if self.unavailable_usage_retries.contains(&id) {
            return false;
        }
        if self.released_usage.contains(&id) {
            return true;
        }
        let Some(endpoint) = self.usage_endpoints.get(&id) else {
            return true;
        };
        let Some(group) = self.usage_groups.get(endpoint) else {
            return true;
        };
        match group.state {
            UsageProbeState::Idle | UsageProbeState::Waiting { .. } => group.candidate == Some(id),
            UsageProbeState::Probing { .. }
            | UsageProbeState::HandingOff { .. }
            | UsageProbeState::Releasing { .. } => false,
        }
    }

    fn forget_usage(&mut self, id: ScheduledSendId) {
        self.released_usage.remove(&id);
        self.release_order.remove(&id);
        let Some(endpoint) = self.usage_endpoints.remove(&id) else {
            return;
        };
        if let Some(group) = self.usage_groups.get_mut(&endpoint) {
            group.held.remove(&id);
            group.next_cycle.remove(&id);
            if group.waiting_probe == Some(id) {
                group.waiting_probe = None;
            }
            if group.candidate == Some(id) {
                group.candidate = None;
            }
        }
        let release_empty = if let Some(pending) = self.release_pending.get_mut(&endpoint) {
            pending.remove(&id);
            pending.is_empty()
        } else {
            false
        };
        if release_empty {
            self.release_pending.remove(&endpoint);
            self.release_after.remove(&endpoint);
        }
    }

    /// Puts the due record keyed `at` back in line until `until`, unless it
    /// has waited [`DEFER_LIMIT_MS`] already. Whether it was deferred. A
    /// `busy` wait (a running turn) has no limit and restarts the count.
    fn defer(&mut self, at: Timestamp, id: ScheduledSendId, now: Timestamp, busy: bool) -> bool {
        let since = match self.deferred.get(&id) {
            Some(&(_, since)) if !busy => since,
            _ => now,
        };
        if now.as_millis().saturating_sub(since.as_millis()) >= DEFER_LIMIT_MS {
            return false;
        }
        let step = if busy {
            DEFER_BUSY_STEP_MS
        } else {
            DEFER_STEP_MS
        };
        let until = Timestamp(now.as_millis().saturating_add(step));
        self.due.remove(&(at, id));
        self.due.insert((until, id));
        self.deferred.insert(id, (until, since));
        true
    }

    fn forget(&mut self, send: &ScheduledSend) {
        if let Some(n) = self.per_session.get_mut(&send.session) {
            *n -= 1;
            if *n == 0 {
                self.per_session.remove(&send.session);
            }
        }
        self.bytes -= weight(send);
    }

    /// The pending automatic usage-limit retry of `session`, if any.
    fn usage_resume(&self, session: SessionId) -> Option<&ScheduledSend> {
        self.by_id.values().find(|s| {
            s.session == session
                && s.state == ScheduledState::Pending
                && is_automatic_usage_retry(s)
        })
    }

    fn capacity_freed(&mut self, session: SessionId, now: Timestamp) {
        if let Some((_, retry_at)) = self.deferred_usage_resumes.get_mut(&session) {
            *retry_at = now;
        }
    }

    /// Refuses a new or grown record (`added` more bytes) past the caps.
    fn room_for(&self, session: SessionId, new: bool, added: usize) -> ServiceResult<()> {
        let full = |what: &str| {
            Err(ServiceError::exhausted(
                format!("{what}. Cancel a pending schedule or wait for a one-shot send to finish."),
                60_000,
            ))
        };
        if new && self.per_session.get(&session).copied().unwrap_or(0) >= MAX_OPEN_PER_SESSION {
            return full(&format!(
                "session {session} already has {MAX_OPEN_PER_SESSION} pending scheduled sends"
            ));
        }
        if new && self.by_id.len() >= MAX_OPEN {
            return full(&format!(
                "fleet already has {MAX_OPEN} pending scheduled sends"
            ));
        }
        if (new || added > 0) && self.bytes + added > MAX_OPEN_BYTES {
            return full("pending scheduled sends already use 64 MiB of memory");
        }
        Ok(())
    }
}

/// Approximate cost of text, paths, creator tree, and reserved error space.
fn weight(send: &ScheduledSend) -> usize {
    let text: usize = send
        .input
        .content
        .iter()
        .map(|b| match b {
            fleet_core::event::ContentBlock::Text { text } => text.len(),
            _ => 0,
        })
        .sum();
    let tree = match &send.creator {
        Some(ScheduledCreator::Session { tree, .. }) => tree
            .capacity()
            .saturating_mul(std::mem::size_of::<SessionId>()),
        Some(ScheduledCreator::Person | ScheduledCreator::Unknown) | None => 0,
    };
    text + send
        .input
        .attachments
        .iter()
        .map(|a| a.path.as_os_str().len())
        .sum::<usize>()
        + tree
        + if send.every_s.is_some() {
            OCCURRENCE_ERROR_RESERVE
        } else {
            0
        }
}

fn is_automatic_usage_retry(send: &ScheduledSend) -> bool {
    send.creator.is_none() && matches!(send.created_by, ScheduledBy::UsageLimit { .. })
}

/// Whether the verified person makes a scheduling request, and from which
/// interface: never the daemon itself (the same person-level authority), an
/// agent or an unverified caller, and never from the client's name.
fn person_of(ctx: &RequestCtx) -> (bool, Option<ScheduledClient>) {
    use fleet_protocol::handshake::ClientKind;
    if !matches!(ctx.caller, crate::ctx::Caller::Person) {
        return (false, None);
    }
    let client = match ctx.client.kind {
        ClientKind::Gui => ScheduledClient::Gui,
        ClientKind::Cli => ScheduledClient::Cli,
        ClientKind::McpStdio | ClientKind::McpHttp => ScheduledClient::Mcp,
        ClientKind::Remote | ClientKind::Other => ScheduledClient::Other,
    };
    (true, Some(client))
}

/// The creator a request's caller gets (the same as `schedule_send` builds
/// today). `notify` is the caller's attributed session.
pub(crate) fn creator_for(
    authority: &crate::reach::CallerAuthority,
    notify: Option<SessionId>,
) -> ScheduledCreator {
    match authority.floor {
        None => ScheduledCreator::Person,
        Some(floor) => ScheduledCreator::Session {
            tree: authority.tree.clone(),
            floor,
            process: authority.process.map(creator_process),
            notify,
        },
    }
}

/// A session's usage-limit mark at one moment (see
/// [`ScheduledSendService::usage_mark`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageMark(Option<Mark>);

/// Why a session may have a usage-limit resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// The hit of this turn made or moved it.
    Hit { turn: TurnId, stop_at: Timestamp },
    /// A loaded or explicitly queued retry, without the turn of its hit.
    Loaded(Option<Timestamp>),
    /// Exact stop identity for a retry deferred for capacity, including the
    /// pending record created when that capacity becomes available.
    Stop(Timestamp),
}

impl Mark {
    fn stop_at(self) -> Option<Timestamp> {
        match self {
            Self::Hit { stop_at, .. } | Self::Stop(stop_at) => Some(stop_at),
            Self::Loaded(stop_at) => stop_at,
        }
    }
}

/// A change [`ScheduledSendService::update`] makes.
#[derive(Debug, Default)]
pub struct ScheduledUpdate {
    /// The new due time.
    pub due_at: Option<Timestamp>,
    /// The new text.
    pub text: Option<String>,
    /// Refuse unless the record is at this revision.
    pub expected_revision: Option<u64>,
}

/// Stores, fires, lists, updates and cancels scheduled sends.
#[derive(Debug)]
pub struct ScheduledSendService {
    store: Store,
    bus: EventBus,
    clock: Arc<dyn Clock>,
    open: Mutex<Open>,
    wake: Notify,
    in_flight: Arc<Semaphore>,
    deliveries: TaskTracker,
    sessions: Arc<SessionManager>,
    /// The caller authority checks (session-credentials phase 04): who may
    /// schedule for, change and cancel a send, and the re-check at delivery.
    reach: Arc<crate::reach::Reach>,
    attachments: PathBuf,
    started: AtomicBool,
    shutdown: CancellationToken,
    /// Sessions that may have a usage-limit resume, and the turn whose hit
    /// made it (`None` for one loaded at start). Noted on the actor's task,
    /// so a person's send that follows the failed turn clears the hit even
    /// when it is handled before the record is written, and a send cancels
    /// only a resume older than itself (see [`UsageMark`]). A send to any
    /// other session skips the scheduler's lock.
    usage_marks: parking_lot::Mutex<HashMap<SessionId, Mark>>,
    /// Sending retries whose usage stop was superseded after dispatch began.
    /// Delivery checks this set immediately before the actor starts the turn.
    superseded_usage: parking_lot::Mutex<HashSet<ScheduledSendId>>,
    /// Synchronous fast path for filtering exact-turn hooks to active probes.
    probe_turns: parking_lot::RwLock<HashSet<(SessionId, TurnId)>>,
    /// One-shot delivery pause for race tests.
    #[cfg(feature = "test-support")]
    delivery_gate: DeliveryGate,
    /// One-shot pause after a send is claimed but before the session actor
    /// admits its turn.
    #[cfg(feature = "test-support")]
    endpoint_admission_gate: DeliveryGate,
    /// One-shot pause before probe outcome resolution.
    #[cfg(feature = "test-support")]
    usage_outcome_gate: UsageOutcomeGate,
    #[cfg(feature = "test-support")]
    expedite_persisted_gate: DeliveryGate,
    /// Number of send dispatch attempts, for timer regressions.
    #[cfg(feature = "test-support")]
    fire_attempts: AtomicUsize,
}

impl ScheduledSendService {
    /// Loads the open records, recovers interrupted sends without replaying
    /// them, and prunes old final records. Nothing fires until [`Self::start`].
    #[expect(
        clippy::too_many_arguments,
        reason = "the kernel supplies distinct scheduler dependencies and open-time policy"
    )]
    pub(crate) async fn open(
        store: Store,
        bus: EventBus,
        clock: Arc<dyn Clock>,
        sessions: Arc<SessionManager>,
        reach: Arc<crate::reach::Reach>,
        attachments: PathBuf,
        auto_resume_usage_limit: bool,
        shutdown: CancellationToken,
    ) -> ServiceResult<Arc<Self>> {
        let now = clock.now();
        let keep_ms = i64::try_from(KEEP_FINAL.as_millis()).unwrap_or(i64::MAX);
        if let Err(error) = store
            .write(WriteCmd::PruneScheduledSends {
                before: Timestamp(now.as_millis().saturating_sub(keep_ms)),
            })
            .await
        {
            tracing::warn!(%error, "could not prune old scheduled sends");
        }
        let (open, interrupted, maybe_sent) = store
            .read(|conn| {
                let mut open = Open::default();
                let mut interrupted = Vec::new();
                let (sends, maybe_sent) = scheduled::open(conn)?;
                for send in sends {
                    if send.state == ScheduledState::Sending {
                        let native_end = if send.every_s.is_some()
                            && send
                                .error
                                .as_ref()
                                .is_some_and(|error| error.code == ACCEPTED_TURN_PENDING)
                        {
                            true
                        } else if let Some(turn) = send.turn {
                            fleet_store::turns::get(conn, send.session, turn)?.is_some_and(|row| {
                                row.ended_at.is_some()
                                    && matches!(
                                        row.native_end,
                                        Some(fleet_store::NativeTurnEnd::Native { .. })
                                    )
                            })
                        } else {
                            false
                        };
                        interrupted.push((send, native_end));
                    } else {
                        open.insert(send);
                    }
                }
                Ok((open, interrupted, maybe_sent))
            })
            .await?;
        let service = Arc::new(Self {
            store,
            bus,
            clock,
            open: Mutex::new(open),
            wake: Notify::new(),
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            deliveries: TaskTracker::new(),
            sessions,
            reach,
            attachments,
            started: AtomicBool::new(false),
            shutdown,
            usage_marks: parking_lot::Mutex::default(),
            superseded_usage: parking_lot::Mutex::new(HashSet::new()),
            probe_turns: parking_lot::RwLock::new(HashSet::new()),
            #[cfg(feature = "test-support")]
            delivery_gate: DeliveryGate::default(),
            #[cfg(feature = "test-support")]
            endpoint_admission_gate: DeliveryGate::default(),
            #[cfg(feature = "test-support")]
            usage_outcome_gate: UsageOutcomeGate::default(),
            #[cfg(feature = "test-support")]
            expedite_persisted_gate: DeliveryGate::default(),
            #[cfg(feature = "test-support")]
            fire_attempts: AtomicUsize::new(0),
        });
        service
            .reconcile_usage_limits(auto_resume_usage_limit, &interrupted, maybe_sent)
            .await?;
        for (mut send, native_end) in interrupted {
            let outcome = classify_scheduled_send(DeliveryEvidence::Interrupted { native_end });
            let verdict = match (outcome, send.turn) {
                (DeliveryOutcome::Delivered, Some(turn)) => Ok(turn),
                _ => Err(ServiceError::unavailable(
                    "the daemon stopped while sending it; check the session before sending it again",
                )),
            };
            if send.every_s.is_some() {
                send.error = None;
            }
            Self::apply_delivery_outcome(&mut send, outcome, verdict);
            if let Some(error) = &mut send.error {
                error.code = "interrupted".into();
            }
            if let Some(next) = service
                .persist_occurrence(&send, service.clock.now())
                .await?
            {
                service.open.lock().await.insert(next.clone());
                service.announce(&next);
                continue;
            }
            match service.persist(&mut send, now).await {
                Ok(()) => {
                    tracing::warn!(id = %send.id, session = %send.session, "scheduled send interrupted mid-send");
                    service.announce(&send);
                }
                Err(error) => {
                    tracing::warn!(%error, id = %send.id, "could not record an interrupted scheduled send");
                }
            }
        }
        service.rebuild_usage_groups().await?;
        Ok(service)
    }

    /// Reconciles durable usage-limit stops before the scheduler's timer can
    /// fire. Cancel siblings before finalizing an ambiguous send, so another
    /// crash during recovery cannot erase the ambiguity before the siblings.
    async fn reconcile_usage_limits(
        &self,
        auto_resume: bool,
        interrupted: &[(ScheduledSend, bool)],
        mut ambiguous_legacy: HashMap<SessionId, Timestamp>,
    ) -> ServiceResult<()> {
        let mut ambiguous = HashSet::new();
        for (send, _) in interrupted {
            if let ScheduledBy::UsageLimit { stop_at, .. } = send.created_by {
                if stop_at.is_none() {
                    ambiguous_legacy
                        .entry(send.session)
                        .and_modify(|created_at| *created_at = (*created_at).max(send.created_at))
                        .or_insert(send.created_at);
                } else {
                    ambiguous.insert((send.session, stop_at));
                    ambiguous.insert((send.session, None));
                }
            }
        }
        let pending: Vec<_> = self
            .open
            .lock()
            .await
            .by_id
            .values()
            .filter(|send| {
                send.state == ScheduledState::Pending
                    && matches!(&send.created_by, ScheduledBy::UsageLimit { .. })
            })
            .cloned()
            .collect();

        for send in pending {
            let row = match self.sessions.get(send.session).await {
                Ok(row) => Some(row),
                Err(error) if error.code == ErrorCode::NotFound => None,
                Err(error) => return Err(error),
            };
            let mut unavailable = false;
            if is_automatic_usage_retry(&send)
                && let Some(row) = &row
                && let Err(error) = self.sessions.check_usage_retry(row, true).await
            {
                if error.code == ErrorCode::Unavailable {
                    unavailable = true;
                } else {
                    let mut open = self.open.lock().await;
                    self.cancel_usage_retry(&mut open, send, self.clock.now(), error)
                        .await?;
                    continue;
                }
            }
            let stop_at = match &send.created_by {
                ScheduledBy::UsageLimit { stop_at, .. } => *stop_at,
                ScheduledBy::Client { .. } | ScheduledBy::Unknown => None,
            };
            let valid = if ambiguous_legacy
                .get(&send.session)
                .is_some_and(|created_at| stop_at.is_none_or(|at| at <= *created_at))
                || ambiguous.contains(&(send.session, stop_at))
                || {
                    let session = send.session;
                    let made = is_automatic_usage_retry(&send).then_some(send.created_at.0);
                    self.store
                        .read(move |conn| {
                            scheduled::accepted_usage_sibling(conn, session, stop_at, made)
                        })
                        .await?
                } {
                false
            } else if let Some(stop_at) = stop_at {
                row.as_ref()
                    .and_then(|row| row.interrupted.as_ref())
                    .is_some_and(|stop| {
                        stop.cause == InterruptionCause::UsageLimit && stop.at == stop_at
                    })
            } else {
                true
            };
            if valid {
                let short = is_automatic_usage_retry(&send)
                    && row
                        .as_ref()
                        .and_then(|row| row.interrupted.as_deref())
                        .is_some_and(|stop| {
                            Some(stop.at) == stop_at
                                && stop.limit.as_ref().is_some_and(|limit| limit.short_retry)
                        });
                if short || unavailable {
                    let mut open = self.open.lock().await;
                    if short {
                        open.pending_usage_counts.insert(send.id, [0, 1]);
                    }
                    if unavailable {
                        open.due.remove(&(send.due_at, send.id));
                        open.unavailable_usage_retries.insert(send.id);
                    }
                }
                self.remember_usage_stop(send.session, stop_at);
            } else {
                let mut open = self.open.lock().await;
                self.cancel_superseded_usage(&mut open, send, self.clock.now())
                    .await?;
            }
        }

        if !auto_resume {
            return Ok(());
        }

        let filter = fleet_protocol::request::SessionFilter {
            interrupted: true,
            include_hidden: true,
            ..Default::default()
        };
        let mut after = None;
        loop {
            let page = self
                .sessions
                .list(filter.clone(), PageRequest { limit: 500, after })
                .await?;
            for row in page.items {
                let Some(interruption) = row.interrupted.as_deref() else {
                    continue;
                };
                if interruption.cause != InterruptionCause::UsageLimit
                    || self.sessions.check_usage_retry(&row, true).await.is_err()
                {
                    continue;
                }
                let has_pending = self.open.lock().await.by_id.values().any(|send| {
                    send.session == row.id
                        && send.state == ScheduledState::Pending
                        && is_automatic_usage_retry(send)
                        && matches!(
                            &send.created_by,
                            ScheduledBy::UsageLimit {
                                stop_at: Some(at),
                                ..
                            } if *at == interruption.at
                        )
                });
                let has_record = ambiguous_legacy
                    .get(&row.id)
                    .is_some_and(|created_at| interruption.at <= *created_at)
                    || has_pending
                    || self
                        .has_usage_retry_or_send_since_stop(row.id, interruption.at)
                        .await?;
                if has_record {
                    self.remember_usage_stop(row.id, Some(interruption.at));
                } else if !row.hidden {
                    match self
                        .schedule_usage_resume_for_stop(&row, interruption.at, None)
                        .await
                    {
                        Ok(()) => {}
                        Err(error) if error.code == ErrorCode::ResourceExhausted => {
                            tracing::warn!(
                                %error,
                                session = %row.id,
                                stop_at = ?interruption.at,
                                "usage-limit retry deferred until scheduled-send capacity opens"
                            );
                            self.defer_usage_resume(row.id, interruption.at).await;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        Ok(())
    }

    /// Whether a retained automatic retry already represents this exact
    /// usage-limit stop, regardless of the retry's delivery state.
    async fn has_usage_retry_for_stop(
        &self,
        session: SessionId,
        stop_at: Timestamp,
    ) -> ServiceResult<bool> {
        let filter = ScheduledFilter {
            session: Some(session),
            states: Vec::new(),
            stand_ins: false,
        };
        let mut page = fleet_store::Page::first(500);
        loop {
            let filter = filter.clone();
            let requested = page.clone();
            let listed = self
                .store
                .read(move |conn| scheduled::list(conn, &filter, &requested, MAX_PAGE_BYTES))
                .await?;
            if listed.rows.iter().any(|send| {
                is_automatic_usage_retry(send)
                    && matches!(
                        &send.created_by,
                        ScheduledBy::UsageLimit {
                            stop_at: Some(at),
                            ..
                        } if *at == stop_at
                    )
            }) {
                return Ok(true);
            }
            let Some(after) = listed.next else {
                return Ok(false);
            };
            page = fleet_store::Page::after(after, 500);
        }
    }

    /// Whether a retry already represents this stop or a send handled it.
    /// A caller-created usage send counts only if it reached or may have
    /// reached the harness.
    async fn has_usage_retry_or_send_since_stop(
        &self,
        session: SessionId,
        stop_at: Timestamp,
    ) -> ServiceResult<bool> {
        let filter = ScheduledFilter {
            session: Some(session),
            states: Vec::new(),
            stand_ins: false,
        };
        let mut page = fleet_store::Page::first(500);
        loop {
            let filter = filter.clone();
            let requested = page.clone();
            let listed = match self
                .store
                .read(move |conn| scheduled::list(conn, &filter, &requested, MAX_PAGE_BYTES))
                .await
            {
                // An unreadable record may be the one.
                Err(StoreError::Serde(_) | StoreError::Corrupt(_)) => return Ok(true),
                listed => listed?,
            };
            if listed.rows.iter().any(|send| match &send.created_by {
                ScheduledBy::UsageLimit {
                    stop_at: guarded, ..
                } => {
                    let interrupted = send.state == ScheduledState::OutcomeUnknown
                        || send.state == ScheduledState::Failed
                            && send
                                .error
                                .as_ref()
                                .is_some_and(|error| error.code == "interrupted");
                    if guarded.is_none() && interrupted {
                        send.created_at >= stop_at
                    } else if is_automatic_usage_retry(send) {
                        *guarded == Some(stop_at) || send.created_at >= stop_at
                    } else {
                        *guarded == Some(stop_at)
                            && (matches!(
                                send.state,
                                ScheduledState::Sending | ScheduledState::Sent
                            ) || interrupted)
                    }
                }
                _ => send.created_at >= stop_at,
            }) {
                return Ok(true);
            }
            let Some(after) = listed.next else {
                return Ok(false);
            };
            page = fleet_store::Page::after(after, 500);
        }
    }

    async fn defer_usage_resume(&self, session: SessionId, stop_at: Timestamp) {
        let now = self.clock.now();
        let retry_at = Timestamp(
            now.as_millis()
                .saturating_add(i64::try_from(MAX_SLEEP.as_millis()).unwrap_or(i64::MAX)),
        );
        let mut open = self.open.lock().await;
        open.deferred_usage_resumes
            .insert(session, (stop_at, retry_at));
        let mut marks = self.usage_marks.lock();
        if !matches!(marks.get(&session), Some(Mark::Hit { .. })) {
            marks.insert(session, Mark::Stop(stop_at));
        }
    }

    /// Retries capacity-deferred stops on timer ticks. A terminal scheduled
    /// send marks the same session due immediately; `MAX_SLEEP` is the fallback
    /// for capacity released outside this service.
    async fn retry_deferred_usage_resumes(&self) {
        let now = self.clock.now();
        let due: Vec<_> = self
            .open
            .lock()
            .await
            .deferred_usage_resumes
            .iter()
            .filter_map(|(session, (stop_at, retry_at))| {
                (*retry_at <= now).then_some((*session, *stop_at))
            })
            .collect();

        for (session, stop_at) in due {
            let row = match self.sessions.get(session).await {
                Ok(row) => row,
                Err(error) if error.code == ErrorCode::NotFound => {
                    self.remove_deferred_usage_resume(session, stop_at).await;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(%error, %session, "could not reload a deferred usage-limit stop");
                    self.reschedule_deferred_usage_resume(session, stop_at, now)
                        .await;
                    continue;
                }
            };
            let still_current = row.interrupted.as_deref().is_some_and(|stop| {
                stop.cause == InterruptionCause::UsageLimit && stop.at == stop_at
            });
            if !still_current
                || row.hidden
                || self.sessions.check_usage_retry(&row, true).await.is_err()
            {
                self.remove_deferred_usage_resume(session, stop_at).await;
                continue;
            }
            match self.has_usage_retry_for_stop(session, stop_at).await {
                Ok(true) => {
                    self.remove_deferred_usage_resume(session, stop_at).await;
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%error, %session, "could not check a deferred usage-limit retry");
                    self.reschedule_deferred_usage_resume(session, stop_at, now)
                        .await;
                    continue;
                }
            }
            match self
                .schedule_usage_resume_for_stop(&row, stop_at, Some(stop_at))
                .await
            {
                Ok(()) => self.remove_deferred_usage_resume(session, stop_at).await,
                Err(error) => {
                    tracing::warn!(%error, %session, "deferred usage-limit retry could not be scheduled");
                    self.reschedule_deferred_usage_resume(session, stop_at, now)
                        .await;
                }
            }
        }
    }

    async fn remove_deferred_usage_resume(&self, session: SessionId, stop_at: Timestamp) {
        let mut open = self.open.lock().await;
        if open
            .deferred_usage_resumes
            .get(&session)
            .is_some_and(|(current, _)| *current == stop_at)
        {
            open.deferred_usage_resumes.remove(&session);
            let mut marks = self.usage_marks.lock();
            let pending = open.usage_resume(session).is_some();
            if !pending && marks.get(&session) == Some(&Mark::Stop(stop_at)) {
                marks.remove(&session);
            }
        }
    }

    async fn reschedule_deferred_usage_resume(
        &self,
        session: SessionId,
        stop_at: Timestamp,
        now: Timestamp,
    ) {
        let retry_at = Timestamp(
            now.as_millis()
                .saturating_add(i64::try_from(MAX_SLEEP.as_millis()).unwrap_or(i64::MAX)),
        );
        let mut open = self.open.lock().await;
        if let Some((current_stop, current_retry)) = open.deferred_usage_resumes.get_mut(&session)
            && *current_stop == stop_at
        {
            *current_retry = retry_at;
        }
    }

    /// Rebuilds endpoint probe groups from pending retries and the endpoint
    /// persisted with their usage-limit stop. Group state is in memory only.
    async fn rebuild_usage_groups(&self) -> ServiceResult<()> {
        let pending: Vec<_> = {
            let mut open = self.open.lock().await;
            open.usage_endpoints.clear();
            open.usage_probe_turns.clear();
            open.usage_groups.clear();
            open.released_usage.clear();
            open.release_pending.clear();
            open.release_order.clear();
            open.release_after.clear();
            open.by_id
                .values()
                .filter(|send| {
                    send.state == ScheduledState::Pending
                        && !open.unavailable_usage_retries.contains(&send.id)
                        && send.creator.is_none()
                        && matches!(
                            &send.created_by,
                            ScheduledBy::UsageLimit {
                                resets_at: None,
                                ..
                            }
                        )
                })
                .cloned()
                .collect()
        };

        let mut by_endpoint: HashMap<EndpointId, Vec<ScheduledSend>> = HashMap::new();
        for send in pending {
            let ScheduledBy::UsageLimit { stop_at, .. } = &send.created_by else {
                continue;
            };
            let row = match self.sessions.get(send.session).await {
                Ok(row) => row,
                Err(error) if error.code == ErrorCode::NotFound => continue,
                Err(error) => return Err(error),
            };
            let endpoint = row
                .interrupted
                .as_deref()
                .filter(|stop| stop.cause == InterruptionCause::UsageLimit)
                .and_then(|stop| stop.limit.as_ref())
                .filter(|limit| !limit.short_retry || stop_at.is_none())
                .and_then(|limit| limit.endpoint);
            if let Some(endpoint) = endpoint {
                by_endpoint.entry(endpoint).or_default().push(send);
            }
        }

        for (endpoint, mut sends) in by_endpoint {
            sends.sort_by_key(|send| (send.due_at, send.id));
            let Some(candidate) = sends.first().map(|send| send.id) else {
                continue;
            };
            {
                let mut open = self.open.lock().await;
                {
                    let group = open.usage_groups.entry(endpoint).or_default();
                    group.candidate = Some(candidate);
                    for send in &sends {
                        if send.id != candidate {
                            group.held.insert(send.id);
                        }
                    }
                }
                for send in &sends {
                    open.usage_endpoints.insert(send.id, endpoint);
                }
                for send in &sends {
                    open.due.remove(&(send.due_at, send.id));
                    if send.id == candidate {
                        open.due.insert((send.due_at, send.id));
                    }
                }
            }
            let now = self.clock.now();
            let mut open = self.open.lock().await;
            self.reschedule_probe_holders(&mut open, endpoint, now)
                .await?;
        }
        Ok(())
    }

    async fn attach_usage_retry(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        id: ScheduledSendId,
        now: Timestamp,
        rehit: Option<(SessionId, TurnId)>,
    ) -> ServiceResult<()> {
        self.handoff_mismatched_probe(open, rehit, Some(endpoint), now)
            .await;
        if open.released_usage.contains(&id) {
            self.detach_usage_retry(open, id, now).await?;
        }
        open.usage_endpoints.insert(id, endpoint);
        let current_due = open.by_id.get(&id).map_or(now, |send| send.due_at);
        let active_rehit = rehit.and_then(|turn| {
            open.usage_probe_turns
                .get(&turn)
                .copied()
                .filter(|active_endpoint| *active_endpoint == endpoint)
                .map(|_| turn)
        });
        let group = open.usage_groups.entry(endpoint).or_default();
        let rehit_probe_schedule = match (active_rehit, group.state) {
            (
                Some((session, turn)),
                UsageProbeState::Probing {
                    schedule: probe_schedule,
                    session: probe_session,
                    turn: probe_turn,
                    ..
                },
            ) if session == probe_session && turn == probe_turn => {
                group.state = UsageProbeState::Waiting { until: current_due };
                group.candidate = Some(id);
                group.waiting_probe = None;
                group.held.append(&mut group.next_cycle);
                group.held.remove(&id);
                Some((session, turn, probe_schedule))
            }
            _ if group.candidate == Some(id) || group.held.contains(&id) => {
                // The same pending record was moved to a new reset time.
                None
            }
            (
                _,
                UsageProbeState::Probing { .. }
                | UsageProbeState::HandingOff { .. }
                | UsageProbeState::Releasing { .. },
            ) => {
                group.next_cycle.insert(id);
                open.due.remove(&(current_due, id));
                return Ok(());
            }
            _ if group.candidate.is_none() && group.waiting_probe.is_none() => {
                group.candidate = Some(id);
                None
            }
            _ if matches!(group.state, UsageProbeState::Idle)
                && let Some(candidate) = group.candidate
                && open
                    .by_id
                    .get(&candidate)
                    .is_some_and(|old| (current_due, id) < (old.due_at, candidate)) =>
            {
                group.held.insert(candidate);
                group.candidate = Some(id);
                None
            }
            _ => {
                group.held.insert(id);
                None
            }
        };
        if let Some((session, turn, schedule)) = rehit_probe_schedule {
            open.usage_probe_turns.remove(&(session, turn));
            self.probe_turns.write().remove(&(session, turn));
            open.forget_usage(schedule);
            self.set_usage_due(open, id, current_due, now).await?;
        }
        self.reschedule_probe_holders(open, endpoint, now).await
    }

    /// A probe outcome belongs to the endpoint used by its turn. If that
    /// endpoint differs from the group it was probing, hand the old group to
    /// its next retry instead of retiming the old group's members.
    async fn handoff_mismatched_probe(
        &self,
        open: &mut Open,
        source_turn: Option<(SessionId, TurnId)>,
        actual_endpoint: Option<EndpointId>,
        now: Timestamp,
    ) -> bool {
        let Some(source_turn) = source_turn else {
            return false;
        };
        let Some(group_endpoint) = open.usage_probe_turns.get(&source_turn).copied() else {
            return false;
        };
        if actual_endpoint == Some(group_endpoint) {
            return false;
        }
        let schedule = open
            .usage_groups
            .get(&group_endpoint)
            .and_then(|group| match group.state {
                UsageProbeState::Probing {
                    schedule,
                    session,
                    turn,
                    ..
                } if (session, turn) == source_turn => Some(schedule),
                UsageProbeState::Idle
                | UsageProbeState::Probing { .. }
                | UsageProbeState::HandingOff { .. }
                | UsageProbeState::Releasing { .. }
                | UsageProbeState::Waiting { .. } => None,
            });
        if let Some(schedule) = schedule {
            self.handoff_probe(open, group_endpoint, schedule, now)
                .await;
        } else {
            open.usage_probe_turns.remove(&source_turn);
            self.probe_turns.write().remove(&source_turn);
        }
        true
    }

    async fn wait_for_retry_after_rehit(
        &self,
        open: &mut Open,
        source_turn: Option<(SessionId, TurnId)>,
        id: ScheduledSendId,
        due_at: Timestamp,
        actual_endpoint: Option<EndpointId>,
        now: Timestamp,
    ) -> ServiceResult<()> {
        if self
            .handoff_mismatched_probe(open, source_turn, actual_endpoint, now)
            .await
        {
            return Ok(());
        }
        let Some(source_turn) = source_turn else {
            return Ok(());
        };
        let Some(endpoint) = open.usage_probe_turns.get(&source_turn).copied() else {
            return Ok(());
        };
        let probe_schedule = {
            let Some(group) = open.usage_groups.get_mut(&endpoint) else {
                return Ok(());
            };
            let UsageProbeState::Probing {
                session,
                turn,
                schedule,
                ..
            } = group.state
            else {
                return Ok(());
            };
            if (session, turn) != source_turn {
                return Ok(());
            }
            group.state = UsageProbeState::Waiting { until: due_at };
            group.candidate = None;
            group.waiting_probe = Some(id);
            group.held.append(&mut group.next_cycle);
            schedule
        };
        open.usage_probe_turns.remove(&source_turn);
        self.probe_turns.write().remove(&source_turn);
        open.forget_usage(probe_schedule);
        self.reschedule_probe_holders(open, endpoint, now).await
    }

    async fn detach_usage_retry(
        &self,
        open: &mut Open,
        id: ScheduledSendId,
        now: Timestamp,
    ) -> ServiceResult<()> {
        open.released_usage.remove(&id);
        let endpoint = open.usage_endpoints.remove(&id).or_else(|| {
            open.usage_groups.iter().find_map(|(endpoint, group)| {
                (group.waiting_probe == Some(id)).then_some(*endpoint)
            })
        });
        let Some(endpoint) = endpoint else {
            return Ok(());
        };
        let release_empty = if let Some(pending) = open.release_pending.get_mut(&endpoint) {
            pending.remove(&id);
            pending.is_empty()
        } else {
            false
        };
        open.release_order.remove(&id);
        if release_empty {
            open.release_pending.remove(&endpoint);
            open.release_after.remove(&endpoint);
        }
        let Some(group) = open.usage_groups.get_mut(&endpoint) else {
            return Ok(());
        };
        group.held.remove(&id);
        group.next_cycle.remove(&id);
        let waiting_probe = group.waiting_probe == Some(id);
        if waiting_probe {
            group.waiting_probe = None;
        }
        let promote = group.candidate == Some(id) || waiting_probe;
        if promote {
            group.candidate = None;
            if matches!(group.state, UsageProbeState::Waiting { .. }) {
                group.state = UsageProbeState::Idle;
            }
        }
        if promote {
            promote_probe_candidate(open, endpoint);
        }
        let empty = open.usage_groups.get(&endpoint).is_some_and(|group| {
            group.candidate.is_none()
                && group.waiting_probe.is_none()
                && group.held.is_empty()
                && group.next_cycle.is_empty()
                && !matches!(
                    group.state,
                    UsageProbeState::Probing { .. }
                        | UsageProbeState::HandingOff { .. }
                        | UsageProbeState::Releasing { .. }
                )
        });
        if empty {
            open.usage_groups.remove(&endpoint);
            return Ok(());
        }
        self.reschedule_probe_holders(open, endpoint, now).await
    }

    async fn rebalance_usage_retry(
        &self,
        open: &mut Open,
        id: ScheduledSendId,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let endpoint = open.usage_endpoints.get(&id).copied().or_else(|| {
            open.usage_groups.iter().find_map(|(endpoint, group)| {
                (group.waiting_probe == Some(id)).then_some(*endpoint)
            })
        });
        let Some(endpoint) = endpoint else {
            return Ok(());
        };
        if open.released_usage.contains(&id) {
            return Ok(());
        }
        let Some((state, candidate, waiting_probe)) = open
            .usage_groups
            .get(&endpoint)
            .map(|group| (group.state, group.candidate, group.waiting_probe))
        else {
            return Ok(());
        };
        if waiting_probe == Some(id)
            && let Some(send) = open.by_id.get(&id)
            && let Some(group) = open.usage_groups.get_mut(&endpoint)
        {
            group.state = UsageProbeState::Waiting { until: send.due_at };
            return self.reschedule_probe_holders(open, endpoint, now).await;
        }
        if matches!(state, UsageProbeState::Waiting { .. })
            && candidate == Some(id)
            && let Some(send) = open.by_id.get(&id)
            && let Some(group) = open.usage_groups.get_mut(&endpoint)
        {
            group.state = UsageProbeState::Waiting { until: send.due_at };
        }
        if !matches!(state, UsageProbeState::Idle) {
            return self.reschedule_probe_holders(open, endpoint, now).await;
        }
        let ids: Vec<_> = open
            .usage_groups
            .get(&endpoint)
            .into_iter()
            .flat_map(|group| {
                group
                    .candidate
                    .into_iter()
                    .chain(group.held.iter().copied())
            })
            .filter_map(|candidate| {
                open.by_id
                    .get(&candidate)
                    .filter(|send| send.state == ScheduledState::Pending)
                    .map(|send| (candidate, send.due_at))
            })
            .collect();
        let Some((candidate, _)) = ids.iter().copied().min_by_key(|(id, due)| (*due, *id)) else {
            return Ok(());
        };
        if let Some(group) = open.usage_groups.get_mut(&endpoint) {
            group.candidate = Some(candidate);
            group.held = ids
                .iter()
                .map(|(schedule, _)| *schedule)
                .filter(|schedule| *schedule != candidate)
                .collect();
        }
        for (schedule, _) in ids {
            if let Some(send) = open.by_id.get(&schedule).cloned() {
                open.remove(schedule);
                open.insert(send);
            }
        }
        self.reschedule_probe_holders(open, endpoint, now).await
    }

    async fn set_usage_due(
        &self,
        open: &mut Open,
        id: ScheduledSendId,
        due_at: Timestamp,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let Some(mut send) = open.by_id.get(&id).cloned() else {
            return Ok(());
        };
        if send.state != ScheduledState::Pending {
            return Ok(());
        }
        let changed = send.due_at != due_at;
        if changed {
            send.due_at = due_at;
            if let Err(error) = self.persist(&mut send, now).await {
                if !self.row_gone(send.session).await {
                    return Err(error);
                }
                // Boxed: ending it can move its group, which comes back here.
                Box::pin(self.end_gone(open, send, now)).await;
                return Ok(());
            }
        }
        open.remove(id);
        open.insert(send.clone());
        if changed {
            self.announce(&send);
        }
        Ok(())
    }

    async fn reschedule_probe_holders(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let Some(group) = open.usage_groups.get(&endpoint) else {
            return Ok(());
        };
        let held: Vec<_> = group.held.iter().copied().collect();
        let base = match group.state {
            UsageProbeState::Idle => group
                .candidate
                .and_then(|id| open.by_id.get(&id))
                .map_or(now, |send| send.due_at),
            UsageProbeState::Waiting { until } => until,
            UsageProbeState::Probing { since, .. } => {
                Timestamp(since.as_millis().saturating_add(USAGE_PROBE_TIMEOUT_MS))
            }
            UsageProbeState::HandingOff { .. } | UsageProbeState::Releasing { .. } => {
                return Ok(());
            }
        };
        let due_at: Vec<_> = held
            .into_iter()
            .filter_map(|id| {
                open.by_id.get(&id).map(|send| {
                    (
                        id,
                        Timestamp(
                            base.as_millis()
                                .saturating_add(usage_stagger_ms(send.session, 30_000)),
                        ),
                    )
                })
            })
            .collect();
        for (id, due) in due_at {
            self.set_usage_due(open, id, due, now).await?;
        }
        Ok(())
    }

    async fn handoff_probe(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        schedule: ScheduledSendId,
        now: Timestamp,
    ) {
        let Some(group) = open.usage_groups.get_mut(&endpoint) else {
            return;
        };
        let UsageProbeState::Probing {
            schedule: active,
            session,
            turn,
            ..
        } = group.state
        else {
            return;
        };
        if active != schedule {
            return;
        }
        let active_turn = (session, turn);
        open.usage_probe_turns.remove(&active_turn);
        self.probe_turns.write().remove(&active_turn);
        group.state = UsageProbeState::HandingOff {
            schedule,
            retry_at: now,
        };
        self.advance_probe_handoff(open, endpoint, schedule, now)
            .await;
    }

    async fn advance_probe_handoff(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        schedule: ScheduledSendId,
        now: Timestamp,
    ) {
        let Some(group) = open.usage_groups.get(&endpoint) else {
            return;
        };
        let waiting: Vec<_> = group
            .held
            .iter()
            .filter_map(|id| {
                open.by_id
                    .get(id)
                    .map(|send| (*id, usage_stagger_ms(send.session, 30_000)))
            })
            .collect();
        if let Some((candidate, first_stagger)) = waiting
            .iter()
            .copied()
            .min_by_key(|(id, stagger)| (*stagger, *id))
        {
            for (id, stagger) in waiting {
                let offset = if id == candidate {
                    first_stagger
                } else {
                    first_stagger + stagger
                };
                let due = Timestamp(now.as_millis().saturating_add(offset));
                if let Err(error) = self.set_usage_due(open, id, due, now).await {
                    if let Some(group) = open.usage_groups.get_mut(&endpoint) {
                        group.state = UsageProbeState::HandingOff {
                            schedule,
                            retry_at: probe_write_retry_at(now),
                        };
                    }
                    tracing::warn!(%error, %endpoint, %schedule, "could not persist usage probe handoff; retrying");
                    self.wake.notify_one();
                    return;
                }
            }
        }
        if let Some(group) = open.usage_groups.get_mut(&endpoint) {
            group.state = UsageProbeState::Idle;
            group.waiting_probe = None;
            group.held.append(&mut group.next_cycle);
        }
        let next = promote_probe_candidate(open, endpoint);
        if let Some(next) = next {
            let due = open.by_id.get(&next).map_or(now, |send| send.due_at);
            if let Some(group) = open.usage_groups.get_mut(&endpoint) {
                group.state = UsageProbeState::Waiting { until: due };
            }
        } else {
            open.usage_groups.remove(&endpoint);
        }
        open.forget_usage(schedule);
    }

    async fn release_probe(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        schedule: ScheduledSendId,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let Some(state) = open.usage_groups.get(&endpoint).map(|group| group.state) else {
            return Ok(());
        };
        let (session, turn) = match state {
            UsageProbeState::Probing {
                schedule: active,
                session,
                turn,
                ..
            } if active == schedule => (session, turn),
            UsageProbeState::Releasing {
                schedule: active, ..
            } if active == schedule => {
                return self
                    .advance_probe_release(open, endpoint, schedule, now)
                    .await;
            }
            UsageProbeState::Idle
            | UsageProbeState::Probing { .. }
            | UsageProbeState::HandingOff { .. }
            | UsageProbeState::Releasing { .. }
            | UsageProbeState::Waiting { .. } => return Ok(()),
        };
        open.usage_probe_turns.remove(&(session, turn));
        self.probe_turns.write().remove(&(session, turn));
        if let Some(group) = open.usage_groups.get_mut(&endpoint) {
            group.state = UsageProbeState::Releasing {
                schedule,
                session,
                turn,
                retry_at: now,
            };
        }
        self.advance_probe_release(open, endpoint, schedule, now)
            .await
    }

    async fn advance_probe_release(
        &self,
        open: &mut Open,
        endpoint: EndpointId,
        schedule: ScheduledSendId,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let Some(group) = open.usage_groups.get(&endpoint) else {
            return Ok(());
        };
        let (session, turn) = match group.state {
            UsageProbeState::Releasing {
                schedule: active,
                session,
                turn,
                ..
            } if active == schedule => (session, turn),
            UsageProbeState::Idle
            | UsageProbeState::Probing { .. }
            | UsageProbeState::HandingOff { .. }
            | UsageProbeState::Releasing { .. }
            | UsageProbeState::Waiting { .. } => return Ok(()),
        };
        let mut held: Vec<_> = group
            .held
            .iter()
            .filter_map(|id| open.by_id.get(id).map(|send| (*id, send.due_at)))
            .collect();
        held.sort_by_key(|(id, due)| (*due, *id));

        for (id, _) in held {
            let last_order = open
                .release_pending
                .get(&endpoint)
                .into_iter()
                .flat_map(|ids| ids.iter())
                .filter(|release_id| **release_id != id)
                .filter_map(|release_id| open.release_order.get(release_id).copied())
                .max()
                .unwrap_or(now);
            let due_at = Timestamp(
                last_order
                    .max(now)
                    .as_millis()
                    .saturating_add(USAGE_RELEASE_SPACING_MS),
            );
            open.released_usage.insert(id);
            open.release_pending.entry(endpoint).or_default().insert(id);
            open.release_order.insert(id, due_at);
            if let Err(error) = self.set_usage_due(open, id, due_at, now).await {
                open.released_usage.remove(&id);
                open.release_order.remove(&id);
                let empty = if let Some(pending) = open.release_pending.get_mut(&endpoint) {
                    pending.remove(&id);
                    pending.is_empty()
                } else {
                    false
                };
                if empty {
                    open.release_pending.remove(&endpoint);
                    open.release_after.remove(&endpoint);
                }
                if let Some(group) = open.usage_groups.get_mut(&endpoint) {
                    group.state = UsageProbeState::Releasing {
                        schedule,
                        session,
                        turn,
                        retry_at: probe_write_retry_at(now),
                    };
                }
                self.wake.notify_one();
                return Err(error);
            }
            if let Some(group) = open.usage_groups.get_mut(&endpoint) {
                group.held.remove(&id);
            }
        }

        let all_released = open
            .usage_groups
            .get(&endpoint)
            .is_some_and(|group| group.held.is_empty());
        if all_released {
            if let Some(group) = open.usage_groups.get_mut(&endpoint) {
                group.held.append(&mut group.next_cycle);
                group.state = UsageProbeState::Idle;
            }
            if promote_probe_candidate(open, endpoint).is_none() {
                open.usage_groups.remove(&endpoint);
            }
            open.forget_usage(schedule);
            open.take_usage_turn(session, turn);
        }
        Ok(())
    }

    async fn schedule_usage_resume_for_stop(
        &self,
        row: &fleet_core::model::Session,
        stop_at: Timestamp,
        deferred_stop: Option<Timestamp>,
    ) -> ServiceResult<()> {
        let Some(interruption) = row.interrupted.as_deref() else {
            return Ok(());
        };
        let limit = interruption.limit.as_ref();
        let short = limit.is_some_and(|limit| limit.short_retry);
        self.save_usage_resume(
            row.id,
            row.project_id,
            [u32::from(!short), u32::from(short)],
            limit.and_then(|limit| limit.resets_at),
            limit.map_or(UsageLimitKind::Unknown, |limit| limit.kind),
            Some(stop_at),
            limit.and_then(|limit| limit.endpoint),
            short,
            None,
            deferred_stop,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the durable usage stop and its scheduler evidence have separate fields"
    )]
    async fn save_usage_resume(
        &self,
        session: SessionId,
        project: Option<fleet_core::ProjectId>,
        counts: UsageCounts,
        resets_at: Option<i64>,
        limit_kind: UsageLimitKind,
        stop_at: Option<Timestamp>,
        endpoint: Option<EndpointId>,
        short_retry_after: bool,
        source_turn: Option<TurnId>,
        deferred_stop: Option<Timestamp>,
    ) -> ServiceResult<()> {
        let now = self.clock.now();
        let short = short_retry_after && resets_at.is_none();
        let attempt = counts[usize::from(short)];
        let created_by = ScheduledBy::UsageLimit {
            attempt,
            resets_at,
            limit_kind,
            stop_at,
        };
        let due_at = usage_resume_due(
            now,
            session,
            resets_at,
            limit_kind,
            attempt,
            short_retry_after,
        );
        let mut open = self.open.lock().await;
        if let Some(stop_at) = deferred_stop {
            let still_deferred = open
                .deferred_usage_resumes
                .get(&session)
                .is_some_and(|(current_stop, _)| *current_stop == stop_at)
                && self.usage_marks.lock().get(&session) == Some(&Mark::Stop(stop_at));
            if !still_deferred || open.usage_resume(session).is_some() {
                return Ok(());
            }
        }
        if source_turn.is_some_and(|turn| !self.is_current_usage_hit(session, turn)) {
            return Ok(());
        }
        let previous = open.usage_resume(session).cloned();
        let mut send = if let Some(mut send) = previous {
            send.due_at = due_at;
            send.created_by = created_by;
            send
        } else {
            let send = ScheduledSend {
                id: ScheduledSendId::new(),
                session,
                project,
                input: TurnInput::text(USAGE_RESUME_TEXT),
                options: SendOptions {
                    if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]),
                    steer: false,
                },
                due_at,
                every_s: None,
                last_occurrence: None,
                created_by,
                state: ScheduledState::Pending,
                turn: None,
                error: None,
                created_at: now,
                updated_at: now,
                revision: 0,
                by_person: false,
                client: None,
                creator: None,
            };
            open.room_for(session, true, weight(&send))?;
            send
        };
        self.persist(&mut send, now).await?;
        self.superseded_usage.lock().remove(&send.id);
        open.remove(send.id);
        let previous_endpoint = open.usage_endpoints.get(&send.id).copied();
        if previous_endpoint.is_some() && previous_endpoint != endpoint {
            self.detach_usage_retry(&mut open, send.id, now).await?;
        }
        open.insert(send.clone());
        open.pending_usage_counts.insert(send.id, counts);
        let groupable = resets_at.is_none() && !short;
        if groupable && let Some(endpoint) = endpoint {
            self.attach_usage_retry(
                &mut open,
                endpoint,
                send.id,
                now,
                source_turn.map(|turn| (session, turn)),
            )
            .await?;
        } else {
            if previous_endpoint.is_some() {
                self.detach_usage_retry(&mut open, send.id, now).await?;
                open.remove(send.id);
                open.insert(send.clone());
            }
            self.wait_for_retry_after_rehit(
                &mut open,
                source_turn.map(|turn| (session, turn)),
                send.id,
                due_at,
                endpoint.filter(|_| !short),
                now,
            )
            .await?;
        }
        self.remember_usage_stop(session, stop_at);
        self.announce(&send);
        drop(open);
        self.wake.notify_one();
        tracing::info!(id = %send.id, session = %session, attempt, "usage-limit resume scheduled");
        Ok(())
    }

    /// Starts the timer (later calls do nothing). The server calls it once it
    /// serves, after the session MCP listener exists, so a session an overdue
    /// send opens gets its fleet tools; the timer then also waits for the
    /// worktrees, so such a send does not fail on a worktree not restored yet.
    pub(crate) fn start(self: &Arc<Self>, worktrees: Arc<WorktreeService>) {
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(error) = worktrees.wait_ready().await {
                tracing::warn!(%error, "scheduled sends start without ready worktrees");
            }
            this.run().await;
        });
        let this = Arc::clone(self);
        tokio::spawn(async move {
            // The start prunes too; a daemon that stays up for weeks (a
            // pending send keeps it from exiting idle) prunes every day.
            loop {
                tokio::select! {
                    () = this.shutdown.cancelled() => return,
                    () = tokio::time::sleep(PRUNE_EVERY) => {}
                }
                let before = Timestamp(
                    this.clock
                        .now()
                        .as_millis()
                        .saturating_sub(i64::try_from(KEEP_FINAL.as_millis()).unwrap_or(i64::MAX)),
                );
                if let Err(error) = this
                    .store
                    .write(WriteCmd::PruneScheduledSends { before })
                    .await
                {
                    tracing::warn!(%error, "could not prune old scheduled sends");
                }
            }
        });
    }

    async fn run(self: Arc<Self>) {
        loop {
            let permit = tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return,
                permit = Arc::clone(&self.in_flight).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => return,
                },
            };
            match self.next_wake().await {
                Some(at) if at <= self.clock.now() => {
                    self.retry_deferred_usage_resumes().await;
                    self.advance_usage_probes().await;
                    if let Err(error) = self.fire_next(permit).await {
                        tracing::warn!(%error, "scheduled send could not start; retrying");
                        tokio::select! {
                            () = self.shutdown.cancelled() => return,
                            () = tokio::time::sleep(RETRY_AFTER_ERROR) => {}
                        }
                    }
                }
                next => {
                    drop(permit);
                    let sleep = async {
                        match next {
                            Some(at) => self.clock.sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::select! {
                        () = self.shutdown.cancelled() => return,
                        () = self.wake.notified() => {}
                        () = sleep => {}
                    }
                }
            }
        }
    }

    async fn next_wake(&self) -> Option<Timestamp> {
        let open = self.open.lock().await;
        let due = open.due.first().map(|(at, _)| *at);
        let timeout = open
            .usage_groups
            .values()
            .filter_map(|group| match group.state {
                UsageProbeState::Probing { since, .. } => Some(Timestamp(
                    since.as_millis().saturating_add(USAGE_PROBE_TIMEOUT_MS),
                )),
                UsageProbeState::HandingOff { retry_at, .. }
                | UsageProbeState::Releasing { retry_at, .. } => Some(retry_at),
                UsageProbeState::Idle | UsageProbeState::Waiting { .. } => None,
            })
            .min();
        let deferred = open
            .deferred_usage_resumes
            .values()
            .map(|(_, retry_at)| *retry_at)
            .min();
        due.into_iter().chain(timeout).chain(deferred).min()
    }

    async fn advance_usage_probes(&self) {
        let now = self.clock.now();
        let mut open = self.open.lock().await;
        let due: Vec<_> = open
            .usage_groups
            .iter()
            .filter_map(|(endpoint, group)| match group.state {
                UsageProbeState::Probing { since, .. }
                    if now.as_millis().saturating_sub(since.as_millis())
                        >= USAGE_PROBE_TIMEOUT_MS =>
                {
                    Some((*endpoint, group.state))
                }
                UsageProbeState::HandingOff { retry_at, .. }
                | UsageProbeState::Releasing { retry_at, .. }
                    if retry_at <= now =>
                {
                    Some((*endpoint, group.state))
                }
                _ => None,
            })
            .collect();
        for (endpoint, state) in due {
            match state {
                UsageProbeState::Probing { schedule, .. } => {
                    tracing::warn!(%endpoint, %schedule, "usage-limit probe timed out; handing off to the next retry");
                    self.handoff_probe(&mut open, endpoint, schedule, now).await;
                }
                UsageProbeState::HandingOff { schedule, .. } => {
                    self.advance_probe_handoff(&mut open, endpoint, schedule, now)
                        .await;
                }
                UsageProbeState::Releasing { schedule, .. } => {
                    if let Err(error) = self
                        .advance_probe_release(&mut open, endpoint, schedule, now)
                        .await
                    {
                        tracing::warn!(%error, %endpoint, %schedule, "could not persist released usage retries; retrying");
                    }
                }
                UsageProbeState::Idle | UsageProbeState::Waiting { .. } => {}
            }
        }
    }

    /// Takes the earliest due record to `sending` and sends it on a task of
    /// its own, which holds `permit` until the outcome is recorded.
    async fn fire_next(
        self: &Arc<Self>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> ServiceResult<()> {
        #[cfg(feature = "test-support")]
        self.fire_attempts.fetch_add(1, Ordering::Relaxed);
        let mut open = self.open.lock().await;
        let now = self.clock.now();
        let Some(&(at, id)) = open.due.first() else {
            return Ok(());
        };
        if at > now {
            return Ok(());
        }
        let Some(current) = open.by_id.get(&id) else {
            open.due.remove(&(at, id));
            return Ok(());
        };
        let (steer, session) = (current.options.steer, current.session);
        let wait_for_idle = open.wait_for_idle.contains(&id);
        // Its session is getting another send, resuming, or (unless this
        // steers) running a turn: wait here, in line, without a slot.
        let wait = if open.sending.contains(&session) {
            Some(false)
        } else if self.sessions.restart_refusal(session).is_some() {
            // Before the reservation, and without the limit of a settling session.
            Some(true)
        } else {
            match self.sessions.activity(session) {
                Activity::Settling => Some(false),
                Activity::Busy => (!steer || wait_for_idle).then_some(true),
                Activity::Free => None,
            }
        };
        if let Some(busy) = wait
            && open.defer(at, id, now, busy)
        {
            return Ok(());
        }
        let Some(mut send) = open.by_id.get(&id).cloned() else {
            return Ok(());
        };
        if let Some(endpoint) = open.usage_endpoints.get(&id).copied()
            && open.released_usage.contains(&id)
            && open.release_pending.contains_key(&endpoint)
        {
            let next_release = open
                .release_pending
                .get(&endpoint)
                .into_iter()
                .flat_map(|ids| ids.iter().copied())
                .filter_map(|release_id| {
                    open.by_id.get(&release_id).and_then(|send| {
                        (send.state == ScheduledState::Pending).then_some((
                            release_id,
                            open.release_order
                                .get(&release_id)
                                .copied()
                                .unwrap_or(send.due_at),
                            send.due_at,
                        ))
                    })
                })
                .min_by_key(|(release_id, order, _)| (*order, *release_id))
                .map(|(release_id, _, due)| (release_id, due));
            if let Some((next_id, next_due)) = next_release
                && next_id != id
            {
                let predecessor_wake = open
                    .deferred
                    .get(&next_id)
                    .map_or(next_due, |(until, _)| *until);
                let minimum_wake =
                    Timestamp(now.as_millis().saturating_add(USAGE_RELEASE_SPACING_MS));
                let blocked_until = open
                    .release_after
                    .get(&endpoint)
                    .copied()
                    .map_or(minimum_wake, |after| after.max(minimum_wake))
                    .max(predecessor_wake);
                self.set_usage_due(&mut open, id, blocked_until, now)
                    .await?;
                return Ok(());
            }
            let allowed_at = open.release_after.get(&endpoint).copied().unwrap_or(now);
            if now < allowed_at {
                self.set_usage_due(&mut open, id, allowed_at, now).await?;
                return Ok(());
            }
            open.release_after.insert(
                endpoint,
                Timestamp(now.as_millis().saturating_add(USAGE_RELEASE_SPACING_MS)),
            );
        }

        send.state = ScheduledState::Sending;
        let turn = TurnId::new();
        send.turn = Some(turn);
        let member_probe = open.usage_endpoints.get(&id).copied().filter(|endpoint| {
            !open.released_usage.contains(&id)
                && open.usage_groups.get(endpoint).is_some_and(|group| {
                    group.candidate == Some(id)
                        && match group.state {
                            UsageProbeState::Idle => true,
                            UsageProbeState::Waiting { until } => until <= now,
                            UsageProbeState::Probing { .. }
                            | UsageProbeState::HandingOff { .. }
                            | UsageProbeState::Releasing { .. } => false,
                        }
                })
        });
        let probe_endpoint = member_probe.or_else(|| {
            open.usage_groups.iter().find_map(|(endpoint, group)| {
                (group.waiting_probe == Some(id)
                    && matches!(group.state, UsageProbeState::Waiting { until } if until <= now))
                .then_some(*endpoint)
            })
        });
        let previous_probe_state = probe_endpoint.and_then(|endpoint| {
            open.usage_groups
                .get(&endpoint)
                .map(|group| (endpoint, group.state, group.candidate, group.waiting_probe))
        });
        if let Some(endpoint) = probe_endpoint
            && let Some(group) = open.usage_groups.get_mut(&endpoint)
        {
            group.state = UsageProbeState::Probing {
                schedule: id,
                session,
                turn,
                since: now,
            };
            group.candidate = None;
            group.waiting_probe = None;
            // A due record in `Waiting` becomes eligible at its stored time;
            // the transition to `Probing` reserves the endpoint before the
            // session actor receives the send.
        }
        if let Err(error) = self.persist(&mut send, now).await {
            let DeliveryOutcome::ReservationFailed =
                classify_scheduled_send(DeliveryEvidence::ReservationWriteFailed)
            else {
                unreachable!("an undurable reservation cannot dispatch")
            };
            if let Some((endpoint, state, candidate, waiting_probe)) = previous_probe_state
                && let Some(group) = open.usage_groups.get_mut(&endpoint)
            {
                group.state = state;
                group.candidate = candidate;
                group.waiting_probe = waiting_probe;
            }
            // A deleted session: end the record, or it stays first in line.
            if self.row_gone(session).await {
                self.end_gone(&mut open, send, now).await;
                return Ok(());
            }
            return Err(error);
        }
        if let Some(endpoint) = probe_endpoint {
            open.usage_probe_turns.insert((session, turn), endpoint);
            self.probe_turns.write().insert((session, turn));
        }
        open.due.remove(&(at, id));
        open.deferred.remove(&id);
        open.sending.insert(session);
        // Noted before delivery: the turn can fail on the limit again before
        // the outcome is recorded.
        if let ScheduledBy::UsageLimit { attempt, .. } = &send.created_by {
            let counts = open.pending_usage_counts.get(&id).copied();
            open.usage_turns
                .insert(session, (turn, counts.unwrap_or([*attempt, 0])));
        }
        // Replacing a deserialized record with this clone can shrink its
        // creator tree's capacity, so keep the open-record weight in sync.
        open.insert(send.clone());
        if let Some(endpoint) = probe_endpoint
            && let Err(error) = self
                .reschedule_probe_holders(&mut open, endpoint, now)
                .await
        {
            tracing::warn!(%error, %endpoint, "could not persist held usage retry times");
        }
        self.announce(&send);
        drop(open);
        let this = Arc::clone(self);
        self.deliveries.spawn(async move {
            #[cfg(feature = "test-support")]
            this.delivery_gate.pause().await;
            let outcome = this.deliver(&send, wait_for_idle).await;
            drop(permit);
            this.finish(send, outcome).await;
        });
        Ok(())
    }

    async fn deliver(self: &Arc<Self>, send: &ScheduledSend, idle: bool) -> ServiceResult<TurnId> {
        let turn = send
            .turn
            .ok_or_else(|| ServiceError::internal("a sending record has no turn").not_sent())?;
        // A client's send is its creator's: the person's is
        // `Human`; an agent's is not attributed to one session (its record
        // keeps its process tree), so it is the system's, which settles
        // nothing and wakes no stopped session.
        let provenance = match (&send.created_by, &send.creator) {
            (ScheduledBy::Client { .. }, Some(ScheduledCreator::Person) | None) => {
                Provenance::Human
            }
            (ScheduledBy::Client { .. }, Some(_))
            | (ScheduledBy::UsageLimit { .. } | ScheduledBy::Unknown, _) => Provenance::System,
        };
        let mut ctx = RequestCtx::internal();
        ctx.cancel = self.shutdown.child_token();
        let files = !send.input.attachments.is_empty();
        let unknown = files.then_some(ScheduledCreator::Unknown);
        let creator_guard = match send.creator.clone().or(unknown).as_ref() {
            Some(ScheduledCreator::Session {
                tree,
                floor,
                process,
                ..
            }) => {
                let tree: Arc<[SessionId]> = Arc::from(tree.as_slice());
                let floor = *floor;
                let process = (*process).map(process_identity);
                let target = send.session;
                let reach = Arc::clone(&self.reach);
                let guard: crate::reach::SendGuard = Arc::new(move || {
                    let tree = Arc::clone(&tree);
                    let reach = Arc::clone(&reach);
                    Box::pin(async move {
                        let floor = reach.creator_floor(&tree, floor, process).await;
                        // `check_reach` only reads the floor; retaining the tree in the
                        // closure avoids copying it for every retry.
                        let authority = crate::reach::CallerAuthority {
                            floor: Some(floor),
                            tree: if files { tree.to_vec() } else { Vec::new() },
                            process,
                            own: crate::reach::OwnSessions::default(),
                        };
                        reach.check_reach(&authority, target).await?;
                        reach.check_files(&authority, files).await
                    })
                });
                if files {
                    guard().await.map_err(ServiceError::not_sent)?;
                }
                Some(guard)
            }
            Some(ScheduledCreator::Unknown) => {
                return Err(ServiceError::new(
                    ErrorCode::Unauthorized,
                    format!(
                        "fleet cannot verify who scheduled send {} targeting session {}; ask the person to send it again",
                        send.id, send.session
                    ),
                ).not_sent());
            }
            Some(ScheduledCreator::Person) | None => None,
        };
        let usage_stop = match &send.created_by {
            ScheduledBy::UsageLimit {
                stop_at: Some(stop_at),
                ..
            } => Some(crate::sessions::UsageStopGuard {
                schedule: send.id,
                stop_at: *stop_at,
            }),
            ScheduledBy::Client { .. }
            | ScheduledBy::UsageLimit { stop_at: None, .. }
            | ScheduledBy::Unknown => None,
        };
        let is_usage_retry = matches!(send.created_by, ScheduledBy::UsageLimit { .. });
        let legacy_created_at = (is_usage_retry && usage_stop.is_none()).then_some(send.created_at);
        #[cfg(feature = "test-support")]
        self.endpoint_admission_gate.pause().await;
        if is_usage_retry {
            let row = self
                .sessions
                .get(send.session)
                .await
                .map_err(ServiceError::not_sent)?;
            self.sessions
                .check_usage_retry(&row, is_automatic_usage_retry(send))
                .await?;
        }
        let guard: Option<crate::reach::SendGuard> = if creator_guard.is_some() || is_usage_retry {
            let service = Arc::clone(self);
            let schedule = send.id;
            let session = send.session;
            Some(Arc::new(move || {
                let service = Arc::clone(&service);
                let creator_guard = creator_guard.clone();
                Box::pin(async move {
                    if let Some(guard) = creator_guard {
                        guard().await?;
                    }
                    let newer_stop = if let Some(created_at) = legacy_created_at {
                        service
                            .sessions
                            .get(session)
                            .await?
                            .interrupted
                            .is_some_and(|stop| {
                                stop.cause == InterruptionCause::UsageLimit && stop.at > created_at
                            })
                    } else {
                        false
                    };
                    if newer_stop || service.superseded_usage.lock().contains(&schedule) {
                        return Err(
                            ServiceError::conflict(crate::sessions::USAGE_STOP_SUPERSEDED)
                                .unsent(crate::error::UnsentCause::Superseded),
                        );
                    }
                    Ok(())
                })
            }))
        } else {
            None
        };
        let person_creator = matches!(send.creator, Some(ScheduledCreator::Person));
        let mut input = send.input.clone();
        if let Some(ScheduledCreator::Session { notify, .. }) = &send.creator {
            let what = format!("Scheduled message {} to {}", send.id, send.session);
            *input.meta.writer() = notify.map(|writer| (writer, what));
        }
        self.sessions
            .send_turn_scheduled_guarded(
                &ctx,
                send.session,
                // The person's words only when the person is the recorded
                // creator; an agent's, the system's or an unknown creator's
                // (a legacy record) are fleet's.
                input
                    .from_origin(if person_creator {
                        fleet_core::handoff::InputOrigin::Person
                    } else {
                        fleet_core::handoff::InputOrigin::Fleet
                    })
                    .with_source(fleet_core::source::SentSource::of(
                        // Only the facts recorded when it was scheduled.
                        fleet_core::source::MessageSource::Scheduled {
                            by_person: send.by_person,
                            client: send.client,
                        },
                    )),
                &send.options,
                provenance,
                turn,
                (guard, usage_stop),
                idle,
            )
            .await
    }

    fn apply_delivery_outcome(
        send: &mut ScheduledSend,
        row: DeliveryOutcome,
        result: ServiceResult<TurnId>,
    ) {
        match (row, result) {
            (DeliveryOutcome::Delivered, Ok(turn)) => {
                send.state = ScheduledState::Sent;
                // A steer reports the running turn it joined.
                send.turn = Some(turn);
            }
            (DeliveryOutcome::Superseded, Err(error)) => {
                send.state = ScheduledState::Cancelled;
                send.error = Some(ScheduledError {
                    code: "superseded".into(),
                    message: error.message,
                });
            }
            (DeliveryOutcome::AutomaticResumeDisabled, Err(error)) => {
                send.state = ScheduledState::Cancelled;
                send.error = Some(ScheduledError {
                    code: "automatic_resume_disabled".into(),
                    message: error.message,
                });
            }
            (DeliveryOutcome::Shutdown, Err(_)) => {
                send.state = ScheduledState::Pending;
                send.turn = None;
            }
            // A usage-limit retry keeps its probe state: it fails instead.
            (DeliveryOutcome::Busy, Err(_))
                if matches!(send.created_by, ScheduledBy::Client { .. }) =>
            {
                send.state = ScheduledState::Pending;
                send.turn = None;
            }
            (
                DeliveryOutcome::Rejected
                | DeliveryOutcome::Busy
                | DeliveryOutcome::ClosingMailbox
                | DeliveryOutcome::Removed,
                Err(error),
            ) => {
                send.state = ScheduledState::Failed;
                send.error = Some(ScheduledError {
                    code: code_name(error.code),
                    message: error.message,
                });
            }
            (DeliveryOutcome::Unknown, Err(error)) => {
                send.state = ScheduledState::OutcomeUnknown;
                send.error = Some(ScheduledError {
                    code: "outcome_unknown".into(),
                    message: error.message,
                });
            }
            _ => unreachable!("non-terminal scheduled delivery outcome: {row:?}"),
        }
        if let Some(error) = &mut send.error
            && error.message.len() > MAX_ERROR_BYTES
        {
            error.message =
                error.message[..error.message.floor_char_boundary(MAX_ERROR_BYTES)].to_owned();
        }
    }

    /// A stop of `session` ends the sends that were due before it and wait for
    /// the session: each fails, and a repeating one keeps its next date.
    pub(crate) fn refuse_waiting(self: &Arc<Self>, session: SessionId, error: ServiceError) {
        let this = Arc::clone(self);
        self.deliveries.spawn(async move {
            let mut waiting = Vec::new();
            {
                let mut open = this.open.lock().await;
                let ids: Vec<_> = open.deferred.iter().map(|(id, at)| (*id, at.0)).collect();
                for (id, until) in ids {
                    if let Some(send) = open.by_id.get_mut(&id)
                        && send.session == session
                        && matches!(send.created_by, ScheduledBy::Client { .. })
                    {
                        waiting.push(send.clone());
                        // A cancel or an edit is refused from here on.
                        send.state = ScheduledState::Failed;
                        open.deferred.remove(&id);
                        open.due.remove(&(until, id));
                    }
                }
            }
            #[cfg(feature = "test-support")]
            if !waiting.is_empty() {
                this.delivery_gate.pause().await;
            }
            for send in waiting {
                this.finish(send, Err(error.clone())).await;
            }
        });
    }

    /// Records the outcome, retrying only the write and not delivery.
    async fn finish(&self, mut send: ScheduledSend, outcome: ServiceResult<TurnId>) {
        let reserved_turn = send.turn;
        let row = classify_scheduled_send(match &outcome {
            Ok(_) => DeliveryEvidence::Accepted,
            Err(error) => DeliveryEvidence::Error(error),
        });
        Self::apply_delivery_outcome(&mut send, row, outcome);
        let mut attempt = 0_u32;
        let mut pending_receipt_saved = false;
        let completed_at = self.clock.now();
        loop {
            attempt = attempt.saturating_add(1);
            let mut open = self.open.lock().await;
            let now = self.clock.now();
            let siblings = if matches!(
                send.state,
                ScheduledState::Sent | ScheduledState::OutcomeUnknown
            ) && let ScheduledBy::UsageLimit { stop_at, .. } = send.created_by
            {
                self.supersede_usage_sends(&mut open, send.session, stop_at, Some(send.id), now)
                    .await
            } else {
                Ok(())
            };
            let mut next = None;
            let (saved, receipt_row) = if let Err(error) = siblings {
                let receipt = (send.state == ScheduledState::Sent)
                    .then(|| classify_scheduled_send(DeliveryEvidence::ReceiptPending));
                (Err(error), receipt)
            } else {
                let result = match self.persist_occurrence(&send, completed_at).await {
                    Ok(Some(pending)) => {
                        next = Some(pending);
                        Ok(())
                    }
                    Ok(None) => self.persist_write(&mut send, now).await,
                    Err(error) => Err(error),
                };
                let receipt = (send.state == ScheduledState::Sent && result.is_err()).then(|| {
                    classify_scheduled_send(
                        if matches!(result, Err(fleet_store::StoreError::GuardRefused)) {
                            DeliveryEvidence::ReceiptRetired
                        } else {
                            DeliveryEvidence::ReceiptPending
                        },
                    )
                });
                (result.map_err(ServiceError::from), receipt)
            };
            match saved {
                Ok(()) => {
                    open.remove(send.id);
                    if send.state != ScheduledState::Sent
                        && let Some(turn) = reserved_turn
                    {
                        open.take_usage_turn(send.session, turn);
                    }
                    if let Some(next) = &next {
                        open.insert(next.clone());
                    } else if send.state == ScheduledState::Pending {
                        tracing::info!(id = %send.id, session = %send.session, ?row, "scheduled send put back: the daemon is stopping or the session is busy");
                        open.insert(send.clone());
                        if row == DeliveryOutcome::Busy {
                            open.defer(send.due_at, send.id, now, true);
                            if send.options.steer {
                                open.wait_for_idle.insert(send.id);
                            }
                        }
                    } else {
                        open.pending_usage_counts.remove(&send.id);
                        open.capacity_freed(send.session, now);
                        if send.state == ScheduledState::Sent
                            && open.released_usage.contains(&send.id)
                        {
                            open.forget_usage(send.id);
                        }
                        if send.state != ScheduledState::Sent {
                            let endpoint = send.turn.and_then(|turn| {
                                open.usage_probe_turns.get(&(send.session, turn)).copied()
                            });
                            if let Some(endpoint) = endpoint {
                                self.handoff_probe(&mut open, endpoint, send.id, now).await;
                            } else {
                                open.forget_usage(send.id);
                            }
                        }
                        if send.state != ScheduledState::Pending {
                            self.superseded_usage.lock().remove(&send.id);
                        }
                        tracing::info!(id = %send.id, session = %send.session, state = send.state.as_str(), "scheduled send fired");
                    }
                    self.announce(next.as_ref().unwrap_or(&send));
                    drop(open);
                    self.wake.notify_one();
                    if send.state == ScheduledState::Failed
                        && send
                            .last_occurrence
                            .as_ref()
                            .is_none_or(|last| last.state != ScheduledState::Failed)
                    {
                        self.notify_creator(&send);
                    }
                    return;
                }
                Err(error) => {
                    if receipt_row.is_some() && !pending_receipt_saved {
                        let mut pending = send.clone();
                        pending.state = ScheduledState::Sending;
                        pending.error = Some(ScheduledError {
                            code: ACCEPTED_TURN_PENDING.into(),
                            message: "the harness accepted the send, but the turn receipt is not recorded; do not resend it".into(),
                        });
                        if self.persist(&mut pending, now).await.is_ok() {
                            send.revision = pending.revision;
                            self.announce(&pending);
                            pending_receipt_saved = true;
                        }
                    }
                    drop(open);
                    tracing::warn!(%error, id = %send.id, attempt, "could not record a scheduled send's outcome");
                }
            }
            // The session (and with it the record) may be deleted: then every
            // try fails the same way, so end the record with this outcome.
            if self.row_gone(send.session).await {
                let now = self.clock.now();
                return self.end_gone(&mut *self.open.lock().await, send, now).await;
            }
            if send.every_s.is_none()
                && (receipt_row == Some(DeliveryOutcome::ReceiptRetired)
                    || attempt >= FINISH_ATTEMPTS)
            {
                break;
            }
            tokio::select! {
                () = self.shutdown.cancelled() => return,
                () = tokio::time::sleep(RETRY_AFTER_ERROR) => {}
            }
        }
        let mut open = self.open.lock().await;
        open.remove(send.id);
        open.pending_usage_counts.remove(&send.id);
        self.superseded_usage.lock().remove(&send.id);
    }

    #[cfg(test)]
    pub(crate) async fn finish_test_delivery(&self, send: ScheduledSend, error: ServiceError) {
        self.finish(send, Err(error)).await;
    }

    /// Creates a pending record for `session` and supersedes the usage stop
    /// observed before waiting for the scheduler lock. The session row can
    /// identify the stop even before its first caller-owned retry is queued.
    pub async fn schedule(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
        input: TurnInput,
        options: SendOptions,
        due_at: Timestamp,
        every_s: Option<u64>,
    ) -> ServiceResult<ScheduledSend> {
        options.validate().map_err(ServiceError::invalid)?;
        let now = self.clock.now();
        check_due(due_at, now)?;
        if every_s
            .is_some_and(|seconds| !(60..=MAX_AHEAD_MS.unsigned_abs() / 1000).contains(&seconds))
        {
            return Err(ServiceError::invalid(
                "every_s must be from 60 seconds to 366 days",
            ));
        }
        check_input(&input)?;
        let authority = self.reach.authority(&ctx.caller).await;
        self.reach.check_reach(&authority, session).await?;
        let files = !input.attachments.is_empty();
        self.reach.check_files(&authority, files).await?;
        self.check_attachments(&input).await?;
        let row = self.sessions.get(session).await?;
        if row.hidden {
            return Err(ServiceError::conflict(format!(
                "session {session} is a closed tab; reopen it first"
            )));
        }
        let (by_person, client) = person_of(ctx);
        let mut send = ScheduledSend {
            id: ScheduledSendId::new(),
            session,
            project: row.project_id,
            input,
            options,
            due_at,
            every_s,
            last_occurrence: None,
            created_by: ScheduledBy::Client {
                client: client_name(&ctx.client.name),
            },
            state: ScheduledState::Pending,
            turn: None,
            error: None,
            created_at: now,
            updated_at: now,
            revision: 0,
            by_person,
            client,
            creator: Some(creator_for(&authority, ctx.caller.session().copied())),
        };
        let before = self.usage_mark(session);
        let mark_stop = before.0.and_then(Mark::stop_at);
        let row_stop = row
            .interrupted
            .as_ref()
            .filter(|stop| stop.cause == InterruptionCause::UsageLimit)
            .map(|stop| stop.at);
        let stop_at = mark_stop.max(row_stop);
        let mut open = self.open.lock().await;
        open.room_for(session, true, weight(&send))?;
        self.persist(&mut send, now).await?;
        open.insert(send.clone());
        self.announce(&send);
        self.supersede_usage_resume_locked(&mut open, session, before, stop_at)
            .await;
        drop(open);
        self.wake.notify_one();
        Ok(send)
    }

    /// Schedules a "continue" for a session whose turn failed on a usage
    /// limit: one per session (a pending one is moved to the new due time),
    /// sent `System` and only to an idle or parked session. Does not block
    /// (it is called on the session's actor); the record is written on a
    /// task of its own, and a failure is logged.
    pub fn mark_usage_limit(&self, hit: UsageLimitHit) -> UsageMark {
        let mark = Mark::Hit {
            turn: hit.turn,
            stop_at: hit.stop_at,
        };
        self.usage_marks.lock().insert(hit.session, mark);
        UsageMark(Some(mark))
    }

    fn is_current_usage_hit(&self, session: SessionId, turn: TurnId) -> bool {
        matches!(self.usage_mark(session).0, Some(Mark::Hit { turn: current, .. }) if current == turn)
    }

    fn remember_usage_stop(&self, session: SessionId, stop_at: Option<Timestamp>) {
        let mut marks = self.usage_marks.lock();
        let mark = marks.entry(session).or_insert(Mark::Loaded(stop_at));
        if mark.stop_at() < stop_at {
            *mark = Mark::Loaded(stop_at);
        }
    }

    /// Starts asynchronously saving a retry after its usage-limit stop is
    /// durable. The actor marks the hit synchronously before publishing Idle.
    pub fn usage_limited(self: &Arc<Self>, hit: UsageLimitHit) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(error) = this.schedule_usage_resume(hit).await {
                tracing::warn!(%error, session = %hit.session, "could not schedule a usage-limit resume");
            }
        });
    }

    /// Queues a caller-created send per usage-limit stop without changing
    /// the automatic retry. The item order paces new sends by ten seconds.
    pub async fn expedite_usage_resumes(
        &self,
        items: &[(SessionId, Timestamp)],
        creator: ScheduledCreator,
    ) -> Vec<ServiceResult<ScheduledSendId>> {
        let now = self.clock.now();
        let mut results = Vec::with_capacity(items.len());
        for (index, &(session, stop_at)) in items.iter().enumerate() {
            let offset = i64::try_from(index)
                .unwrap_or(i64::MAX)
                .saturating_mul(10_000);
            let due_at = Timestamp(now.as_millis().saturating_add(offset));
            results.push(
                self.expedite_usage_resume_for_stop(session, stop_at, due_at, now, creator.clone())
                    .await,
            );
        }
        results
    }

    async fn expedite_usage_resume_for_stop(
        &self,
        session: SessionId,
        stop_at: Timestamp,
        due_at: Timestamp,
        now: Timestamp,
        creator: ScheduledCreator,
    ) -> ServiceResult<ScheduledSendId> {
        let mut open = self.open.lock().await;
        let row = self.sessions.get(session).await?;
        if row.hidden {
            return Err(ServiceError::conflict(format!(
                "session {session} is a closed tab; reopen it first"
            )));
        }
        let interruption = row.interrupted.as_deref().ok_or_else(|| {
            ServiceError::conflict(format!(
                "session {session} no longer has usage-limit stop {stop_at:?}"
            ))
        })?;
        if interruption.at != stop_at {
            return Err(ServiceError::conflict(format!(
                "session {session} hit a newer limit"
            )));
        }
        if interruption.cause != InterruptionCause::UsageLimit {
            return Err(ServiceError::conflict(format!(
                "session {session} no longer has usage-limit stop {stop_at:?}"
            )));
        }
        let limit = interruption.limit.as_ref();
        let input = TurnInput::text(USAGE_RESUME_TEXT);
        if let Some(pending) = open.by_id.values().find(|send| {
            send.session == session
                && send.state == ScheduledState::Pending
                && send.creator.as_ref() == Some(&creator)
                && send.input == input
                && send.due_at <= due_at
                && matches!(
                    &send.created_by,
                    ScheduledBy::UsageLimit {
                        stop_at: Some(at),
                        ..
                    } if *at == stop_at
                )
        }) {
            return Ok(pending.id);
        }
        let mut send = ScheduledSend {
            id: ScheduledSendId::new(),
            session,
            project: row.project_id,
            input,
            options: SendOptions {
                if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]),
                steer: false,
            },
            due_at,
            every_s: None,
            last_occurrence: None,
            created_by: ScheduledBy::UsageLimit {
                attempt: 1,
                resets_at: limit.and_then(|limit| limit.resets_at),
                limit_kind: limit.map_or(UsageLimitKind::Unknown, |limit| limit.kind),
                stop_at: Some(stop_at),
            },
            state: ScheduledState::Pending,
            turn: None,
            error: None,
            created_at: now,
            updated_at: now,
            revision: 0,
            // Fleet's "continue", never the person's own words, whoever
            // pressed resume.
            by_person: false,
            client: None,
            creator: Some(creator),
        };
        open.room_for(session, true, weight(&send))?;
        self.persist(&mut send, now).await?;
        #[cfg(feature = "test-support")]
        self.expedite_persisted_gate.pause().await;
        open.insert(send.clone());
        self.remember_usage_stop(session, Some(stop_at));
        self.announce(&send);
        drop(open);
        self.wake.notify_one();
        Ok(send.id)
    }

    /// Resolves an endpoint probe from the exact turn outcome. Send acceptance
    /// only records `Sent`; it does not release the group's held retries.
    pub fn usage_turn_ended(
        self: &Arc<Self>,
        session: SessionId,
        turn: TurnId,
        completed: bool,
        actual_endpoint: Option<EndpointId>,
    ) {
        let probe = self.probe_turns.write().remove(&(session, turn));
        if !probe
            && self
                .open
                .try_lock()
                .is_ok_and(|open| open.usage_turns.get(&session).map(|entry| entry.0) != Some(turn))
        {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            #[cfg(feature = "test-support")]
            if probe {
                this.usage_outcome_gate.pause().await;
            }
            if let Err(error) = this
                .resolve_usage_turn(session, turn, completed, actual_endpoint)
                .await
            {
                tracing::warn!(%error, %session, %turn, "could not resolve usage-limit probe");
            }
        });
    }

    async fn resolve_usage_turn(
        &self,
        session: SessionId,
        turn: TurnId,
        completed: bool,
        actual_endpoint: Option<EndpointId>,
    ) -> ServiceResult<()> {
        if !completed && self.is_current_usage_hit(session, turn) {
            // `usage_limited` schedules this turn's next retry and moves the
            // group to Waiting. It may still be writing that record.
            return Ok(());
        }
        let now = self.clock.now();
        let mut open = self.open.lock().await;
        if !completed && self.is_current_usage_hit(session, turn) {
            return Ok(());
        }
        let probe = open
            .usage_probe_turns
            .get(&(session, turn))
            .copied()
            .and_then(|endpoint| {
                let group = open.usage_groups.get(&endpoint)?;
                match group.state {
                    UsageProbeState::Probing {
                        schedule,
                        session: active_session,
                        turn: active_turn,
                        ..
                    } if active_session == session && active_turn == turn => {
                        Some((endpoint, schedule))
                    }
                    UsageProbeState::Idle
                    | UsageProbeState::Probing { .. }
                    | UsageProbeState::HandingOff { .. }
                    | UsageProbeState::Releasing { .. }
                    | UsageProbeState::Waiting { .. } => None,
                }
            });
        if let Some((endpoint, schedule)) = probe {
            if completed && actual_endpoint == Some(endpoint) {
                self.release_probe(&mut open, endpoint, schedule, now)
                    .await?;
            } else {
                if completed {
                    tracing::debug!(
                        %session,
                        %endpoint,
                        ?actual_endpoint,
                        "usage-limit probe completed through a different endpoint; handing off"
                    );
                }
                self.handoff_probe(&mut open, endpoint, schedule, now).await;
            }
        }
        if completed || !self.is_current_usage_hit(session, turn) {
            open.take_usage_turn(session, turn);
        }
        drop(open);
        self.wake.notify_one();
        Ok(())
    }

    async fn schedule_usage_resume(&self, hit: UsageLimitHit) -> ServiceResult<()> {
        let row = self.sessions.get(hit.session).await?;
        let mut counts = {
            let mut open = self.open.lock().await;
            if !self.is_current_usage_hit(hit.session, hit.turn) {
                return Ok(());
            }
            open.take_usage_turn(hit.session, hit.turn)
        };
        let short = hit.short_retry_after && hit.resets_at.is_none();
        let attempt = &mut counts[usize::from(short)];
        *attempt = attempt.saturating_add(1);
        if row.hidden || (short && *attempt > RETRY_TRIES) {
            let cleared = {
                let mut marks = self.usage_marks.lock();
                matches!(marks.get(&hit.session), Some(Mark::Hit { turn, .. }) if *turn == hit.turn)
                    && marks.remove(&hit.session).is_some()
            };
            if row.hidden || !cleared {
                return Ok(());
            }
            self.resolve_usage_turn(hit.session, hit.turn, false, hit.endpoint)
                .await?;
            self.record_terminal_usage_resume(hit.session, hit.stop_at, true)
                .await?;
            let mut notice = Notice {
                severity: Severity::Warning,
                code: RETRY_EXHAUSTED_CODE.into(),
                message: RETRY_EXHAUSTED_TEXT.into(),
                limit: None,
                compaction: None,
            };
            let child = self.sessions.post_notice(hit.session, notice.clone()).await;
            if let Some(parent) = row.parent {
                notice.message = format!("Session {} has no more automatic tries.", hit.session);
                self.sessions.post_notice(parent, notice).await?;
            }
            return child;
        }
        self.save_usage_resume(
            hit.session,
            row.project_id,
            counts,
            hit.resets_at,
            hit.limit_kind,
            Some(hit.stop_at),
            hit.endpoint,
            hit.short_retry_after,
            Some(hit.turn),
            None,
        )
        .await
    }

    /// Snapshots `session`'s usage-limit mark so superseding the observed
    /// stop does not clear a newer hit.
    #[must_use]
    pub fn usage_mark(&self, session: SessionId) -> UsageMark {
        UsageMark(self.usage_marks.lock().get(&session).copied())
    }

    /// Test-only pause before the next scheduled delivery reaches session
    /// admission.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn delivery_gate(&self) -> &DeliveryGate {
        &self.delivery_gate
    }

    /// Test-only pause after a scheduled send is claimed and before its turn
    /// reaches session admission.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn endpoint_admission_gate(&self) -> &DeliveryGate {
        &self.endpoint_admission_gate
    }

    /// Whether an open usage retry belongs to an endpoint probe group.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub async fn is_usage_retry_grouped(&self, id: ScheduledSendId) -> bool {
        self.open.lock().await.usage_endpoints.contains_key(&id)
    }

    /// Whether the exact usage retry is deferred for scheduled-send capacity.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub async fn is_usage_resume_deferred(&self, session: SessionId, stop_at: Timestamp) -> bool {
        self.open
            .lock()
            .await
            .deferred_usage_resumes
            .get(&session)
            .is_some_and(|(current_stop, _)| *current_stop == stop_at)
    }

    /// Test-only pause after an expedited write and before it updates the
    /// in-memory usage mark.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn expedite_persisted_gate(&self) -> &DeliveryGate {
        &self.expedite_persisted_gate
    }

    /// Test-only pause before resolving the next usage probe outcome.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn usage_outcome_gate(&self) -> &UsageOutcomeGate {
        &self.usage_outcome_gate
    }

    /// Test-only count of calls that tried to dispatch a due record.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn timer_iterations(&self) -> usize {
        self.fire_attempts.load(Ordering::Relaxed)
    }

    /// Cancels sends for the observed usage stop under the scheduler lock.
    /// Clears the mark only if it still matches the caller's snapshot.
    pub async fn supersede_usage_resume(&self, session: SessionId, before: UsageMark) {
        if before.0.is_none() {
            return;
        }
        let mut open = self.open.lock().await;
        self.supersede_usage_resume_locked(
            &mut open,
            session,
            before,
            before.0.and_then(Mark::stop_at),
        )
        .await;
        drop(open);
        self.wake.notify_one();
    }

    async fn supersede_usage_resume_locked(
        &self,
        open: &mut Open,
        session: SessionId,
        before: UsageMark,
        stop_at: Option<Timestamp>,
    ) {
        if before.0.is_none() && stop_at.is_none() {
            return;
        }
        let deferred_stop = {
            let mut marks = self.usage_marks.lock();
            if before.0.is_some() && marks.get(&session).copied() == before.0 {
                marks.remove(&session);
                open.usage_turns.remove(&session);
            }
            stop_at.filter(|stop_at| {
                let matches = open
                    .deferred_usage_resumes
                    .get(&session)
                    .is_some_and(|(deferred, _)| deferred == stop_at);
                if matches {
                    open.deferred_usage_resumes.remove(&session);
                }
                matches
            })
        };
        let now = self.clock.now();
        if let Err(error) = self
            .supersede_usage_sends(open, session, stop_at, None, now)
            .await
        {
            tracing::warn!(%error, %session, ?stop_at, "could not cancel all superseded usage-limit resumes");
        }
        if let Some(stop_at) = deferred_stop
            && let Err(error) = self
                .record_terminal_usage_resume(session, stop_at, false)
                .await
        {
            tracing::warn!(%error, %session, ?stop_at, "could not record a superseded deferred usage retry");
        }
    }

    async fn supersede_usage_sends(
        &self,
        open: &mut Open,
        session: SessionId,
        stop_at: Option<Timestamp>,
        except: Option<ScheduledSendId>,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let ids: Vec<_> = open
            .by_id
            .values()
            .filter(|send| {
                send.session == session
                    && Some(send.id) != except
                    && matches!(send.created_by, ScheduledBy::UsageLimit { stop_at: at, .. }
                    if at.is_none() || at == stop_at)
            })
            .map(|send| send.id)
            .collect();
        let mut first_error = None;
        for id in ids {
            let Some(send) = open.by_id.get(&id) else {
                continue;
            };
            if send.state == ScheduledState::Sending {
                self.superseded_usage.lock().insert(id);
            } else if let Err(error) = self.cancel_superseded_usage(open, send.clone(), now).await {
                self.superseded_usage.lock().insert(id);
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn cancel_superseded_usage(
        &self,
        open: &mut Open,
        send: ScheduledSend,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let error = ServiceError::conflict(crate::sessions::USAGE_STOP_SUPERSEDED)
            .unsent(crate::error::UnsentCause::Superseded);
        self.cancel_usage_retry(open, send, now, error).await
    }

    async fn cancel_usage_retry(
        &self,
        open: &mut Open,
        mut send: ScheduledSend,
        now: Timestamp,
        error: ServiceError,
    ) -> ServiceResult<()> {
        let row = classify_scheduled_send(DeliveryEvidence::Error(&error));
        Self::apply_delivery_outcome(&mut send, row, Err(error));
        self.persist(&mut send, now).await?;
        open.remove(send.id);
        open.pending_usage_counts.remove(&send.id);
        open.capacity_freed(send.session, now);
        self.superseded_usage.lock().remove(&send.id);
        if let Err(error) = self.detach_usage_retry(open, send.id, now).await {
            tracing::warn!(%error, id = %send.id, "could not advance the usage probe after cancellation");
        }
        self.announce(&send);
        Ok(())
    }

    async fn record_terminal_usage_resume(
        &self,
        session: SessionId,
        stop_at: Timestamp,
        exhausted: bool,
    ) -> ServiceResult<()> {
        let (code, message) = if exhausted {
            (RETRY_EXHAUSTED_CODE, RETRY_EXHAUSTED_TEXT)
        } else {
            ("superseded", "a message was sent to the session first")
        };
        let now = self.clock.now();
        let mut send = ScheduledSend {
            id: ScheduledSendId::new(),
            session,
            project: None,
            input: TurnInput::text(USAGE_RESUME_TEXT),
            options: SendOptions {
                if_state: Some(vec![SessionStateKind::Idle, SessionStateKind::Parked]),
                steer: false,
            },
            due_at: now,
            every_s: None,
            last_occurrence: None,
            created_by: ScheduledBy::UsageLimit {
                attempt: 1,
                resets_at: None,
                limit_kind: UsageLimitKind::Unknown,
                stop_at: Some(stop_at),
            },
            state: ScheduledState::Cancelled,
            turn: None,
            error: Some(ScheduledError {
                code: code.into(),
                message: message.into(),
            }),
            created_at: now,
            updated_at: now,
            revision: 0,
            by_person: false,
            client: None,
            creator: None,
        };
        self.persist(&mut send, now).await?;
        self.announce(&send);
        Ok(())
    }

    /// Moves a pending record and/or replaces its text.
    pub async fn update(
        &self,
        id: ScheduledSendId,
        change: ScheduledUpdate,
    ) -> ServiceResult<ScheduledSend> {
        self.update_inner(id, change, &Caller::Internal).await
    }

    async fn update_inner(
        &self,
        id: ScheduledSendId,
        change: ScheduledUpdate,
        caller: &Caller,
    ) -> ServiceResult<ScheduledSend> {
        let authority = self.reach.authority(caller).await;
        let now = self.clock.now();
        if change.due_at.is_none() && change.text.is_none() {
            return Err(ServiceError::invalid("give a new due time or text"));
        }
        if let Some(due_at) = change.due_at {
            check_due(due_at, now)?;
        }
        let mut open = self.open.lock().await;
        let mut send = self.pending(&open, id).await?;
        if let Some(session) = caller.session() {
            self.rebind_resumed_creator(&mut send, *session, &authority);
        }
        authorize_creator(&authority, &send, "change")?;
        self.reach.check_reach(&authority, send.session).await?;
        if let Some(expected) = change.expected_revision
            && expected != send.revision
        {
            return Err(ServiceError::conflict(format!(
                "scheduled send {id} is at revision {}, not {expected}",
                send.revision
            )));
        }
        if let Some(due_at) = change.due_at {
            send.due_at = due_at;
        }
        if let Some(text) = change.text {
            // Readers get the mark in place of the value: it must not be sent.
            if text.contains("[redacted]")
                && matches!(clean_blocks(&send.input.content), Cow::Owned(_))
            {
                return Err(ServiceError::invalid(
                    "This message holds a hidden value. Replace [redacted] before you save it.",
                ));
            }
            let before = weight(&send);
            send.set_text(text);
            // The person took the send over, so its failure is no longer the agent's.
            if !matches!(caller, Caller::Session(_))
                && let Some(ScheduledCreator::Session { notify, .. }) = &mut send.creator
            {
                *notify = None;
            }
            check_input(&send.input)?;
            open.room_for(send.session, false, weight(&send).saturating_sub(before))?;
        }
        if let (Some(editor_floor), Some(ScheduledCreator::Session { floor, .. })) =
            (authority.floor, send.creator.as_mut())
            && editor_floor.within(*floor)
        {
            *floor = editor_floor;
        }
        self.persist(&mut send, now).await?;
        let wait_for_idle = open.wait_for_idle.contains(&id);
        open.remove(id);
        open.insert(send.clone());
        if wait_for_idle {
            open.wait_for_idle.insert(id);
        }
        self.announce(&send);
        if let Err(error) = self.rebalance_usage_retry(&mut open, id, now).await {
            tracing::warn!(%error, %id, "could not rebalance the usage probe after update");
        }
        let send = open.by_id.get(&id).cloned().unwrap_or(send);
        drop(open);
        self.wake.notify_one();
        Ok(send)
    }

    fn rebind_resumed_creator(
        &self,
        send: &mut ScheduledSend,
        session: SessionId,
        authority: &crate::reach::CallerAuthority,
    ) {
        let Some(ScheduledCreator::Session {
            tree,
            floor,
            process: Some(process),
            notify: Some(creator),
        }) = &mut send.creator
        else {
            return;
        };
        let previous = process_identity(*process);
        if let Some(current) = authority.process
            && current != previous
            && *creator == session
            && tree.contains(&session)
            && authority.tree.contains(&session)
            && let Some(retained) = self.reach.replacement_floor(session, previous, *floor)
        {
            *floor = retained;
            *process = creator_process(current);
        }
    }

    /// [`Self::update`] for a client request: a non-person caller may change
    /// only a send it created (session-credentials phase 04).
    pub async fn update_by(
        &self,
        ctx: &RequestCtx,
        id: ScheduledSendId,
        change: ScheduledUpdate,
    ) -> ServiceResult<ScheduledSend> {
        self.update_inner(id, change, &ctx.caller).await
    }

    /// [`Self::cancel`] for a client request: a non-person caller may cancel
    /// only a send it created (session-credentials phase 04).
    pub async fn cancel_by(
        &self,
        ctx: &RequestCtx,
        id: ScheduledSendId,
    ) -> ServiceResult<ScheduledSend> {
        let authority = self.reach.authority(&ctx.caller).await;
        self.cancel_inner(id, Some(authority)).await
    }

    /// Cancels a pending record.
    pub async fn cancel(&self, id: ScheduledSendId) -> ServiceResult<ScheduledSend> {
        self.cancel_inner(id, None).await
    }

    async fn cancel_inner(
        &self,
        id: ScheduledSendId,
        authority: Option<crate::reach::CallerAuthority>,
    ) -> ServiceResult<ScheduledSend> {
        let now = self.clock.now();
        let mut open = self.open.lock().await;
        let mut send = self.pending(&open, id).await?;
        if let Some(authority) = &authority {
            authorize_creator(authority, &send, "cancel")?;
        }
        send.state = ScheduledState::Cancelled;
        send.error = Some(ScheduledError {
            code: "cancelled".into(),
            message: "cancelled before it was sent".into(),
        });
        self.persist(&mut send, now).await?;
        open.remove(id);
        open.pending_usage_counts.remove(&id);
        open.capacity_freed(send.session, now);
        self.superseded_usage.lock().remove(&id);
        if let Err(error) = self.detach_usage_retry(&mut open, id, now).await {
            tracing::warn!(%error, id = %send.id, "could not advance the usage probe after cancellation");
        }
        self.announce(&send);
        drop(open);
        self.wake.notify_one();
        Ok(send)
    }

    /// Every attached file exists, and none is one of fleet's own uploads:
    /// those are swept after a day, so they
    /// cannot wait for a due time. Paths are compared resolved (`..`,
    /// symlinks), not as written.
    async fn check_attachments(&self, input: &TurnInput) -> ServiceResult<()> {
        #[cfg(not(unix))]
        check_scheduled_attachments_support(&input.attachments)?;
        if input.attachments.is_empty() {
            return Ok(());
        }
        let root = tokio::fs::canonicalize(&self.attachments)
            .await
            .unwrap_or_else(|_| self.attachments.clone());
        check_scheduled_attachments_with(&input.attachments, &root, |p| async move {
            tokio::fs::canonicalize(&p).await
        })
        .await
    }

    /// Waits (bounded) for deliveries and receipt writes to finish,
    /// so shutdown flushes the store after them: a send cut off before it
    /// reached its session is then `pending`, not left `sending` (which the
    /// next start could report `outcome_unknown`). Call after shutdown began.
    pub(crate) async fn drain(&self) {
        let all = u32::try_from(MAX_IN_FLIGHT).unwrap_or(u32::MAX);
        let drained = async {
            let _permits = self.in_flight.acquire_many(all).await;
            self.deliveries.close();
            self.deliveries.wait().await;
        };
        if tokio::time::timeout(DRAIN_WAIT, drained).await.is_err() {
            tracing::warn!(
                "scheduled sends were still being delivered or finalized when the daemon stopped"
            );
        }
    }

    /// Whether any send is pending or being sent (the daemon must not exit
    /// idle while one waits). A transition in progress counts as one.
    #[must_use]
    pub fn has_open(&self) -> bool {
        self.open
            .try_lock()
            .map_or(true, |open| !open.by_id.is_empty())
    }

    /// One record.
    pub async fn get(&self, id: ScheduledSendId) -> ServiceResult<ScheduledSend> {
        self.store
            .read(move |conn| scheduled::get(conn, id))
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("scheduled send {id}")))
    }

    /// The records matching the filter, soonest due first.
    pub async fn list(
        &self,
        session: Option<SessionId>,
        states: Vec<ScheduledState>,
        page: PageRequest,
    ) -> ServiceResult<Page<ScheduledSend>> {
        let filter = ScheduledFilter {
            session,
            states,
            stand_ins: true,
        };
        let page = crate::paging::to_store(&page);
        let paged = self
            .store
            .read(move |conn| scheduled::list(conn, &filter, &page, MAX_PAGE_BYTES))
            .await?;
        Ok(crate::paging::to_wire(paged, |send| send))
    }

    /// The pending record `id` (cloned), or why it cannot change.
    async fn pending(&self, open: &Open, id: ScheduledSendId) -> ServiceResult<ScheduledSend> {
        if let Some(send) = open.by_id.get(&id) {
            if send.state == ScheduledState::Pending {
                return Ok(send.clone());
            }
            return Err(not_pending(id, send.state));
        }
        let stored = self.get(id).await?;
        Err(not_pending(id, stored.state))
    }

    /// Writes `send` as its next revision.
    async fn persist(&self, send: &mut ScheduledSend, now: Timestamp) -> ServiceResult<()> {
        Ok(self.persist_write(send, now).await?)
    }

    async fn persist_write(
        &self,
        send: &mut ScheduledSend,
        now: Timestamp,
    ) -> fleet_store::Result<()> {
        let accepted = send.turn.filter(|_| send.state == ScheduledState::Sent);
        self.persist_with_receipt(send, now, accepted).await
    }

    async fn persist_occurrence(
        &self,
        send: &ScheduledSend,
        completed_at: Timestamp,
    ) -> fleet_store::Result<Option<ScheduledSend>> {
        let Some(seconds) = send
            .every_s
            .filter(|_| send.state != ScheduledState::Pending)
        else {
            return Ok(None);
        };
        let interval = (seconds * 1000).cast_signed();
        let due = send.due_at.as_millis();
        let elapsed = completed_at.as_millis().saturating_sub(due).max(0);
        let mut next = send.clone();
        next.due_at = Timestamp(
            due.saturating_add(elapsed - elapsed % interval)
                .saturating_add(interval),
        );
        next.state = ScheduledState::Pending;
        next.turn = None;
        next.error = None;
        let mut occurrence = Box::new(ScheduledOccurrence {
            due_at: send.due_at,
            state: send.state,
            turn: send.turn,
            error: send.error.clone(),
        });
        let accepted = send.turn.filter(|_| send.state == ScheduledState::Sent);
        next.last_occurrence = Some(occurrence.clone());
        let now = self.clock.now();
        if let Err(error) = self.persist_with_receipt(&mut next, now, accepted).await {
            if !matches!(error, fleet_store::StoreError::GuardRefused) || accepted.is_none() {
                return Err(error);
            }
            occurrence.error = Some(ScheduledError {
                code: "receipt_retired".into(),
                message: "the harness accepted the send, but the turn is no longer recorded".into(),
            });
            next.last_occurrence = Some(occurrence);
            self.persist_with_receipt(&mut next, now, None).await?;
        }
        Ok(Some(next))
    }

    async fn persist_with_receipt(
        &self,
        send: &mut ScheduledSend,
        now: Timestamp,
        accepted: Option<TurnId>,
    ) -> fleet_store::Result<()> {
        send.revision += 1;
        send.updated_at = now;
        let scheduled = WriteCmd::PutScheduledSend(Box::new(send.clone()));
        let command = if let Some(turn) = accepted {
            WriteCmd::Batch(vec![
                WriteCmd::RecordAcceptedTurn(send.session, turn),
                scheduled,
            ])
        } else {
            scheduled
        };
        if let Err(error) = self.store.write(command).await {
            send.revision -= 1;
            return Err(error);
        }
        Ok(())
    }

    fn announce(&self, send: &ScheduledSend) {
        self.bus
            .publish(EventBody::ScheduledSendUpserted(Box::new(send.clone())));
    }

    /// Whether the row of `session` is deleted (a read error is not a delete).
    async fn row_gone(&self, session: SessionId) -> bool {
        let row = self.store.read(move |conn| sessions::get(conn, session));
        matches!(row.await, Ok(None))
    }

    /// Ends, in memory only, a record whose session row (and so its stored
    /// record) is deleted. A record without an outcome fails `not_found`.
    async fn end_gone(&self, open: &mut Open, mut send: ScheduledSend, now: Timestamp) {
        if !send.state.is_terminal() {
            send.state = ScheduledState::Failed;
            send.turn = None;
            send.error = Some(ScheduledError {
                code: "not_found".into(),
                message: format!("session {} was deleted", send.session),
            });
        }
        open.remove(send.id);
        open.capacity_freed(send.session, now);
        let probe = send
            .turn
            .and_then(|turn| open.usage_probe_turns.get(&(send.session, turn)).copied());
        if let Some(endpoint) = probe {
            self.handoff_probe(open, endpoint, send.id, now).await;
        } else if let Err(error) = self.detach_usage_retry(open, send.id, now).await {
            tracing::warn!(%error, id = %send.id, "could not advance the usage probe after a deleted session");
        }
        self.superseded_usage.lock().remove(&send.id);
        self.announce(&send);
        if send.state == ScheduledState::Failed {
            self.notify_creator(&send);
        }
    }

    /// Tells the agent session that made a failed send why, once, as a
    /// notice. Best effort: an unknown or gone session gets nothing.
    fn notify_creator(&self, send: &ScheduledSend) {
        let Some(ScheduledCreator::Session {
            notify: Some(creator),
            ..
        }) = send.creator
        else {
            return;
        };
        let reason = send
            .error
            .as_ref()
            .map_or("the cause is unknown", |e| e.message.as_str());
        // Without words of the message: somebody else can have changed them.
        let what = format!("Scheduled message {} to {}", send.id, send.session);
        let notice = fleet_core::event::Notice {
            severity: fleet_core::event::Severity::Warning,
            code: "scheduled_send_failed".into(),
            message: format!("{what} was not sent: {reason}. {SCHEDULED_NEXT_STEP}"),
            limit: None,
            compaction: None,
        };
        let sessions = Arc::clone(&self.sessions);
        self.deliveries.spawn(async move {
            let _ = sessions.post_notice(creator, notice).await;
        });
    }
}

/// When a usage-limit retry is sent, with a stable session stagger.
fn usage_resume_due(
    now: Timestamp,
    session: SessionId,
    resets_at: Option<i64>,
    kind: UsageLimitKind,
    attempt: u32,
    short_retry_after: bool,
) -> Timestamp {
    let now_ms = now.as_millis();
    let floor = now_ms.saturating_add(USAGE_RESUME_MARGIN_MS);
    let staggered_at = match resets_at {
        Some(reset) if kind == UsageLimitKind::Rate && short_retry_after => reset
            .saturating_mul(1000)
            .saturating_add(usage_stagger_ms(session, 30_000)),
        Some(reset) => reset
            .saturating_mul(1000)
            .saturating_add(USAGE_RESUME_MARGIN_MS)
            .saturating_add(usage_stagger_ms(session, 120_000)),
        None if short_retry_after => now_ms.saturating_add(short_retry_delay(attempt, session)),
        None => {
            let doublings = attempt.saturating_sub(1).min(4);
            let wait = USAGE_RESUME_BACKOFF_MS
                .saturating_mul(1_i64 << doublings)
                .min(USAGE_RESUME_MAX_BACKOFF_MS);
            now_ms
                .saturating_add(wait)
                .saturating_add(usage_stagger_ms(session, 30_000))
        }
    };
    Timestamp(
        staggered_at
            .max(floor)
            .min(now_ms.saturating_add(MAX_AHEAD_MS)),
    )
}

/// Delay in milliseconds for a retryable provider failure.
pub fn short_retry_delay(attempt: u32, session: SessionId) -> i64 {
    [60_000, 120_000, 300_000, 600_000, 600_000][attempt.clamp(1, RETRY_TRIES) as usize - 1]
        + usage_stagger_ms(session, 30_000)
}

fn usage_stagger_ms(session: SessionId, span_ms: i64) -> i64 {
    let hash = session.as_bytes().iter().fold(0_u64, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(u64::from(*byte))
    });
    i64::try_from(hash % u64::try_from(span_ms).unwrap_or(1)).unwrap_or(0)
}

fn probe_write_retry_at(now: Timestamp) -> Timestamp {
    Timestamp(
        now.as_millis()
            .saturating_add(i64::try_from(RETRY_AFTER_ERROR.as_millis()).unwrap_or(i64::MAX)),
    )
}

fn promote_probe_candidate(open: &mut Open, endpoint: EndpointId) -> Option<ScheduledSendId> {
    let candidate = open
        .usage_groups
        .get(&endpoint)?
        .held
        .iter()
        .filter_map(|id| {
            open.by_id
                .get(id)
                .filter(|send| send.state == ScheduledState::Pending)
                .map(|send| (*id, send.due_at))
        })
        .min_by_key(|(id, due)| (*due, *id))
        .map(|(id, _)| id)?;
    if let Some(group) = open.usage_groups.get_mut(&endpoint) {
        group.held.remove(&candidate);
        group.candidate = Some(candidate);
    }
    let Some(send) = open.by_id.get(&candidate) else {
        return Some(candidate);
    };
    if send.state == ScheduledState::Pending
        && let Some(group) = open.usage_groups.get(&endpoint)
        && matches!(
            group.state,
            UsageProbeState::Idle | UsageProbeState::Waiting { .. }
        )
    {
        open.due.insert((send.due_at, candidate));
    }
    Some(candidate)
}

fn not_pending(id: ScheduledSendId, state: ScheduledState) -> ServiceError {
    ServiceError::conflict(format!(
        "scheduled send {id} is {}, not pending",
        state.as_str()
    ))
}

fn creator_process(identity: ProcessIdentity) -> CreatorProcess {
    CreatorProcess {
        pid: identity.pid,
        start_time: identity.start_time,
    }
}

fn process_identity(process: CreatorProcess) -> ProcessIdentity {
    ProcessIdentity {
        pid: process.pid,
        start_time: process.start_time,
    }
}

fn authorize_creator(
    authority: &crate::reach::CallerAuthority,
    send: &ScheduledSend,
    action: &str,
) -> ServiceResult<()> {
    if authority.floor.is_none() {
        return Ok(());
    }

    let owns = match send.creator.as_ref() {
        Some(ScheduledCreator::Session { tree, process, .. }) => {
            let shares_process = match (authority.process, *process) {
                (Some(caller), Some(creator)) => caller == process_identity(creator),
                _ => false,
            };
            if action == "cancel" {
                shares_process || tree.iter().any(|session| authority.tree.contains(session))
            } else {
                shares_process
            }
        }
        Some(ScheduledCreator::Person | ScheduledCreator::Unknown) | None => false,
    };
    if owns {
        Ok(())
    } else {
        Err(ServiceError::new(
            ErrorCode::Unauthorized,
            format!(
                "you may only {action} scheduled send {} targeting session {} from {}; ask the person to {action} it",
                send.id,
                send.session,
                if action == "cancel" {
                    "the agent process or session tree that created it"
                } else {
                    "the creator's harness process or its resumed session"
                }
            ),
        ))
    }
}

fn check_due(due_at: Timestamp, now: Timestamp) -> ServiceResult<()> {
    if due_at <= now {
        return Err(ServiceError::invalid("due_at must be in the future"));
    }
    if due_at.as_millis().saturating_sub(now.as_millis()) > MAX_AHEAD_MS {
        return Err(ServiceError::invalid(
            "due_at must be at most 366 days ahead",
        ));
    }
    Ok(())
}

/// Most content blocks a scheduled send keeps, so the record (and every
/// answer and event that carries it) stays within a frame.
const MAX_BLOCKS: usize = 64;

/// Longest attachment path a scheduled send keeps (longer than any path
/// macOS or Linux opens).
const MAX_PATH_BYTES: usize = 4096;

/// A scheduled send is text and attachment paths only: nothing else is kept
/// for days in the store and the event journal, and the bus counts exactly
/// these toward its byte bounds.
fn check_input(input: &TurnInput) -> ServiceResult<()> {
    if input.content.len() > MAX_BLOCKS {
        return Err(ServiceError::invalid(format!(
            "a scheduled send has at most {MAX_BLOCKS} text blocks"
        )));
    }
    let mut text = 0;
    for block in &input.content {
        match block {
            fleet_core::event::ContentBlock::Text { text: t } => text += t.len(),
            _ => {
                return Err(ServiceError::invalid(
                    "a scheduled send carries text and attachments only",
                ));
            }
        }
    }
    if let Some(a) = input.attachments.iter().find(|a| !a.path.is_absolute()) {
        return Err(ServiceError::invalid(format!(
            "attachment path {} is not absolute",
            a.path.display()
        )));
    }
    if input.attachments.iter().any(|a| {
        a.path.as_os_str().len() > MAX_PATH_BYTES
            || a.name
                .as_ref()
                .is_some_and(|n| n.len() > fleet_core::attachment::MAX_NAME_BYTES)
    }) {
        return Err(ServiceError::invalid(
            "an attachment path or name is too long",
        ));
    }
    if text == 0 && input.attachments.is_empty() {
        return Err(ServiceError::invalid(
            "a scheduled send needs text or an attachment",
        ));
    }
    if text > MAX_PROMPT_BYTES as usize {
        return Err(ServiceError::invalid(format!(
            "the text is longer than {MAX_PROMPT_BYTES} bytes"
        )));
    }
    if input.attachments.len() > MAX_PER_MESSAGE {
        return Err(ServiceError::invalid(format!(
            "at most {MAX_PER_MESSAGE} files can be attached to one message"
        )));
    }
    Ok(())
}

/// Most of a client's handshake name a record keeps.
const MAX_CLIENT_NAME: usize = 64;

/// The client's name, cut to [`MAX_CLIENT_NAME`] bytes at a char boundary
/// (it is kept in every record and event of the send).
fn client_name(name: &str) -> CompactString {
    let mut end = name.len().min(MAX_CLIENT_NAME);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    name[..end].into()
}

/// The wire name of an error code (`state_mismatch`).
fn code_name(code: ErrorCode) -> CompactString {
    serde_json::to_value(code)
        .ok()
        .and_then(|v| v.as_str().map(CompactString::from))
        .unwrap_or_else(|| "internal".into())
}

#[cfg(not(unix))]
fn check_scheduled_attachments_support(
    attachments: &[fleet_core::attachment::AttachmentRequest],
) -> ServiceResult<()> {
    if !attachments.is_empty() {
        return Err(ServiceError::unsupported(
            "attachment delivery is unavailable on this platform",
        ));
    }
    Ok(())
}

async fn check_scheduled_attachments_with<Fut>(
    attachments: &[fleet_core::attachment::AttachmentRequest],
    root: &std::path::Path,
    mut canon_fn: impl FnMut(std::path::PathBuf) -> Fut,
) -> ServiceResult<()>
where
    Fut: std::future::Future<Output = std::io::Result<std::path::PathBuf>>,
{
    for attachment in attachments {
        fleet_core::attachment::paths::reject_unc_or_device(&attachment.path).map_err(|e| {
            ServiceError::invalid(format!("cannot attach {}: {e}", attachment.path.display()))
        })?;
        let path = canon_fn(attachment.path.clone()).await.map_err(|e| {
            ServiceError::invalid(format!("cannot attach {}: {e}", attachment.path.display()))
        })?;
        if path.starts_with(root) {
            return Err(ServiceError::invalid(
                "a pasted or uploaded file cannot be scheduled (fleet removes uploads after \
                 a day); attach a file from disk instead",
            ));
        }
        if tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_dir()) {
            return Err(ServiceError::invalid(format!(
                "{} is a folder; attach files",
                attachment.path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn recurring_failure_keeps_its_admitted_weight() -> serde_json::Result<()> {
        use super::{
            MAX_ERROR_BYTES, MAX_OPEN_BYTES, Open, ScheduledError, ScheduledOccurrence,
            ScheduledSend, ScheduledSendId, ScheduledState, SessionId, TurnInput, weight,
        };

        let session = SessionId::new();
        let mut send: ScheduledSend = serde_json::from_value(serde_json::json!({
            "id": ScheduledSendId::new(), "session": session, "input": TurnInput::text("test"),
            "created_by": {"kind": "client", "client": "test"}, "state": "pending",
            "every_s": 60, "due_at": 1, "created_at": 0, "updated_at": 0, "revision": 1,
        }))?;
        let admitted = weight(&send);
        let mut open = Open {
            bytes: MAX_OPEN_BYTES - admitted,
            ..Open::default()
        };
        assert!(open.room_for(session, true, admitted).is_ok());
        open.insert(send.clone());
        send.last_occurrence = Some(Box::new(ScheduledOccurrence {
            due_at: send.due_at,
            state: ScheduledState::Failed,
            turn: None,
            error: Some(ScheduledError {
                code: "state_mismatch".into(),
                message: "x".repeat(MAX_ERROR_BYTES),
            }),
        }));
        open.insert(send);
        assert_eq!(open.bytes, MAX_OPEN_BYTES);
        open.bytes += 1;
        assert!(open.room_for(session, false, 0).is_ok());
        assert!(open.room_for(session, false, 1).is_err());
        Ok(())
    }

    #[test]
    fn short_retry_delay_caps_and_staggers() {
        let id = super::SessionId::from_uuid(uuid::Uuid::from_u128(1));
        let delays = [60_000, 120_000, 300_000, 600_000, 600_000, 600_000, 600_000];
        for (attempt, base) in [1, 2, 3, 4, 5, 6, u32::MAX].into_iter().zip(delays) {
            assert!((base..base + 30_000).contains(&super::short_retry_delay(attempt, id)));
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_scheduled_attachments_refuse_non_empty_and_unc_before_canon() {
        use super::{PageRequest, RequestCtx, Timestamp, TurnInput};
        use fleet_core::attachment::AttachmentRequest;
        use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode};
        use fleet_harness::fake::{FakeConfig, FakeDriver};
        use fleet_protocol::request::{CreateSession, SendOptions};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let home = crate::test_tempdir::tempdir().unwrap();
        let local_file = home.path().join("note.txt");
        std::fs::write(&local_file, b"ok").unwrap();
        let driver = Arc::new(FakeDriver::new(FakeConfig::default()));
        let kernel = crate::test_support::open(
            crate::Paths::new(home.path().join("fleet")),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(driver),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let session = kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    mcp_servers: None,
                    harness: HarnessRef::new(HarnessKind::Fake),
                    worktree: None,
                    cwd: Some(home.path().to_owned()),
                    model: None,
                    reasoning_effort: None,
                    speed: None,
                    permission_mode: Some(PermissionMode::Ask),
                    endpoint: None,
                    title: None,
                    no_endpoint: false,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    initial_prompt: None,
                },
            )
            .await
            .unwrap()
            .id;

        let err = kernel
            .scheduled
            .schedule(
                &RequestCtx::internal(),
                session,
                TurnInput::text("hi").with_attachments(vec![AttachmentRequest::new(&local_file)]),
                SendOptions::default(),
                Timestamp(Timestamp::now().0 + 60_000),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::Unsupported);
        let stored = kernel
            .scheduled
            .list(None, Vec::new(), PageRequest::default())
            .await
            .unwrap();
        assert!(
            stored.items.is_empty(),
            "refused scheduled send must not persist a record"
        );
        kernel.shutdown().await;

        let called = Arc::new(AtomicBool::new(false));
        let root = std::path::Path::new(r"C:\fleet\attachments");
        for bad in [
            r"\\192.0.2.1\share\file.txt",
            r"\\?\UNC\192.0.2.1\share\file.txt",
            r"\\.\pipe\x",
        ] {
            let hit = Arc::clone(&called);
            let req = [AttachmentRequest::new(bad)];
            let err = super::check_scheduled_attachments_with(&req, root, move |_| {
                let hit = Arc::clone(&hit);
                async move {
                    hit.store(true, Ordering::SeqCst);
                    Err(std::io::Error::other("unexpected"))
                }
            })
            .await
            .unwrap_err();
            assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
            assert!(!called.load(Ordering::SeqCst), "{bad}");
        }
    }
}
