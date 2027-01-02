//! The per-session actor: the only task that touches a live session.
//!
//! One actor owns one [`HarnessSession`] (through [`Live`]) and its
//! [`EventStream`], and runs a `select!` over a bounded command channel and
//! the harness event stream. Everything per-event happens here with no shared
//! lock: assign `seq`, stamp the time, persist, publish, and drive the
//! session state machine.
//!
//! # State machine
//!
//! ```text
//! Starting ─open─▶ Idle ─TurnStarted─▶ Running{t} ⇄ AwaitingApproval{t}
//!                   ▲                       │ TurnEnded
//!                   └───────────────────────┘
//! Idle/Running/… ─Exited/close─▶ Parked | Stopped | Failed{reason}
//! ```
//!
//! The daemon owns the state: it changes only on harness events
//! (`TurnStarted`, `TurnEnded`, `ApprovalRequested`/`Resolved`, `Exited`), on
//! open, and on close. A turn the harness has accepted but not yet announced
//! is tracked as `pending_turn`, so a second `send_turn` is refused with
//! `Conflict` immediately.
//!
//! # Persistence ordering
//!
//! All writes of a session go through the store's single FIFO queue, so they
//! commit in the order the actor issued them. Every state transition awaits its
//! commit before publishing lifecycle history and the state. This also covers
//! earlier queued writes. If persistence fails, the actor keeps its actual
//! in-memory phase and reports the causal harness event (so turn waiters can
//! finish), but withholds the uncommitted lifecycle events and row upsert.
//!
//! # Coalesced item writes
//!
//! `ItemUpserted` events are published to the bus immediately, but the store
//! write is held back in a [`PendingItems`] buffer (latest version per item
//! wins) and flushed on a timer (`Limits::item_flush_interval`, 250 ms by
//! default), when a message of the user comes, when a tool call reaches a
//! final status, when the buffer reaches its count or byte bound (see `pending`), and — always before the durable write that announces it — at
//! turn end, on exit and on every durable transition. A [`Command::Flush`]
//! (used by `open_session`) writes everything pending and waits for the
//! commit, so a reader that asks is never behind the event stream. Every
//! item flush waits for the write result so failed writes can be retried.
//!
//! # Calling the harness
//!
//! Harness calls (`start_turn`, `close`, …) are driven by [`Actor::drive`],
//! which keeps draining harness events while the call is pending. An adapter
//! whose command path is blocked behind its own full event queue therefore
//! cannot deadlock against this actor.
//!
//! The SPI requires every handle method to return within
//! [`HANDLE_CALL_BUDGET`]; the actor drops a call after that plus a margin
//! ([`CALL_TIMEOUT`]) and reports `Timeout`. A dropped call cannot wedge the
//! actor: the actor's own bookkeeping (`pending_turn`, the pending approval)
//! is only changed by what the harness *reports*, so a command the adapter
//! did accept after all simply shows up as events, and one it never accepted
//! can be retried. `close` is allowed longer ([`CLOSE_TIMEOUT`]) because it
//! waits for the process to go. An adapter can enforce its own approval
//! deadline so its caller can wait for the outcome of a claimed answer.
//!
//! # Approvals and permission modes
//!
//! The actor keeps the options of every pending `ApprovalRequest`. A client's
//! decision must name one of them (`InvalidRequest` otherwise) and the
//! forwarded decision carries the *offered* option's effect, never the
//! client's. A `PermissionMode` event from the harness is persisted and
//! published; a session that was not opened in `FullAccess` must never become
//! `FullAccess` — if the harness reports it, the session is stopped and marked
//! `Failed`. `BackgroundWork{tasks}` keeps the live set on the session row
//! (`Session::background`, volatile, never stored) and pins the session while
//! it is not empty: not evictable, not idle-parkable. A delegate's completed
//! background turn keeps that guard through task clear until its follow-up
//! starts; the broker's timeout bounds a missing follow-up. When the agent ends with
//! tasks still listed the set is cleared before the terminal state is
//! published, with a `background_work_ended` notice.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::background::{self, BackgroundTask};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, Decision, DecisionEffect,
    EventKind, Item, ItemBody, LimitNotice, MAX_OUTCOME_CHARS, NATIVE_WAIT_TOOL, Notice,
    Provenance, Role, Severity, ToolStatus, TurnInput, TurnOutcome, Usage, clip_chars,
};
use fleet_core::model::{
    HarnessKind, Interruption, InterruptionCause, LastTurn, ModelChoiceAttempt,
    ModelChoiceCandidate, ModelChoicePhase, ModelHold, NativeRef, PermissionMode, Session,
    SessionState, UsageLimitKind, UsageLimitStop,
};
use fleet_core::plan::{self, PendingPlan, PlanAnswer, PlanImplement};

use super::env::AttemptOutcome;
use fleet_core::handoff::InputOrigin;
use fleet_core::question::{self, Question, QuestionDelivery, Unanswered};
use fleet_core::session_credential as scrub;
use fleet_core::source::{MessageSource, SentSource};
use fleet_core::{
    Capabilities, Change, ItemId, OperationId, ProjectId, RequestId, SessionEvent, SessionId,
    Timestamp, TurnId,
};
use fleet_harness::sink::{ApprovalDisplayUpdate, ApprovalItemOrder};
use fleet_harness::spi::StartVerdict;
use fleet_harness::{
    AuthorityEpoch, CloseMode, EventStream, HANDLE_CALL_BUDGET, HarnessError, HarnessEvent,
    LaunchCancellation, ModelReportOrigin, TurnModelEvent,
};
use fleet_protocol::event::EventBody;
use fleet_store::broker_delivery::{self, Acceptance, GenerationId, InputTarget, steer};
use fleet_store::{HistoryMarkerOwner, HistoryWriteFailure, TurnRecord, WriteCmd};
use futures::FutureExt as _;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

mod held_input;
mod owned_dispatch;
use owned_dispatch::OwnedTurn;

use super::env::{Admitted, Env, managed_stdio_exit_error};
use super::hooks::{OwnedEnd, SessionEnd, TurnEnd, TurnEndSource};
use super::index::{Live, MailboxClose, Phase};
use super::pending::{PendingItems, stretched};
use super::tabs::RowPatch;
use super::usage::UsageWatch;

const DELIVERY_UNKNOWN: &str =
    "The previous turn's delivery is unknown. It will not be sent again automatically.";
const HELD_UNKNOWN: &str = "This message may have arrived. Fleet does not send it again.";
const INSTALL_STALE: &str = "This session still uses the previous Codex install. Park the session, then send a message or resume it to use the current install.";
pub(super) const MODEL_CHOICE_REQUIRED: &str =
    "Choose a model or reasoning effort again before sending a prompt.";
use super::{EndedTurn, IngestProvider, IngestStatus, TurnSignalTap, clip_model};
use crate::broker::{MailEvidence, MailVerdict};
use crate::bus::EventBus;
use crate::ctx::{HoldPolicy, OpenOrigin};
use crate::endpoints::RouteEvent;
use crate::endpoints::quota::{QuotaAccount, QuotaNotices};
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::scheduled::UsageMark;

/// Capacity of an actor's command channel.
pub(super) const COMMAND_CAPACITY: usize = 16;
/// Harness events handled per wake-up before commands get another look.
const EVENT_BATCH: usize = 256;

/// The answer to a delegate's `ExitPlanMode`, which no person would see.
const PLAN_EXIT_DENIED: &str = "You are a delegate running in plan mode, and no person is \
watching this session to approve leaving it. Do not call ExitPlanMode again and do not leave \
plan mode. Finish your step now: end your turn with your final answer (include your plan in it, \
if you wrote one), as your instructions ask.";
/// How often the harness's own output during a turn may move the row's
/// `last_active_at`: a long command streams for hours inside one turn, with
/// no state change to stamp it. In memory only (the turn's end persists it).
const ACTIVITY_STAMP_MS: i64 = 1_000;
/// Slack on top of the SPI's [`HANDLE_CALL_BUDGET`] before a call is dropped.
const CALL_MARGIN: Duration = Duration::from_secs(3);
/// Default limit before a `start_turn`/`steer`/`interrupt`/`respond` call is
/// dropped and reported as a timeout.
const CALL_TIMEOUT: Duration = HANDLE_CALL_BUDGET.saturating_add(CALL_MARGIN);
const STEER_WRITE_BUDGET: Duration = Duration::from_secs(5);
pub(crate) const REPORT_STEER_BUDGET: Duration = Duration::from_secs(45);
const MODEL_CHECK_UNRECORDED: &str =
    "the last model check has no recorded outcome: choose a model or effort";
/// Longest `close` may take (it waits for the process to go).
const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);
const _: () = assert!(
    CALL_TIMEOUT.as_millis() > HANDLE_CALL_BUDGET.as_millis()
        && CLOSE_TIMEOUT.as_millis() >= CALL_TIMEOUT.as_millis()
);
/// How long after `close` returned the adapter may take to report `Exited`.
const EXIT_GRACE: Duration = Duration::from_secs(10);
/// Codex can spend 30 s awaiting shared teardown, then 9 s stopping a retired
/// app-server. Its sessions must not fail while awaiting that stop barrier.
const CODEX_EXIT_GRACE: Duration = Duration::from_secs(40);
/// How long a session whose turn is running gets, at daemon shutdown, to end
/// that turn cleanly after the interrupt (both the call and the wait for the
/// harness to report the end), before the process is closed regardless.
const SHUTDOWN_INTERRUPT_GRACE: Duration = Duration::from_secs(3);
/// Free slots the store's write queue must have for a timed item flush to go
/// ahead (a quarter of its default capacity); below it the flush is deferred.
const STORE_HEADROOM: usize = 1024;
/// Longest a streaming item's write may be put off in a row; after this the
/// flush waits for the store like any other, so a writer that stays behind
/// cannot leave a transcript unwritten indefinitely. A deferral looks at the
/// store again after the configured flush interval (not the stretched one: a
/// busy writer is what the stretch is for, and the question now is only
/// whether the queue has room again), so the last one starts before this limit
/// and the write comes at most about one interval after it.
const MAX_DEFERRED: Duration = Duration::from_secs(5);
/// Shortest wait before a deferred flush looks at the store again.
const MIN_DEFER: Duration = Duration::from_millis(50);
/// Approvals tracked per session; beyond this the adapter is misbehaving.
const MAX_PENDING_APPROVALS: usize = 256;

/// Why a call to an actor failed.
#[derive(Debug)]
pub(super) enum CallError {
    /// The actor ended (or is ending) before it could answer: re-resolve the
    /// session and retry.
    Gone,
    /// The actor refused or the harness failed.
    Rejected(ServiceError),
    /// A turn was definitely refused because the actor or native harness is busy.
    Busy(ServiceError),
    /// The harness cannot switch plugins in place: park the session and
    /// resume it (the resume opens the harness with the new plugin set).
    /// Only answered to `StartTurn`, and only for an idle, parkable,
    /// resumable session.
    Reopen,
}

impl From<ServiceError> for CallError {
    fn from(e: ServiceError) -> Self {
        Self::Rejected(e)
    }
}

impl From<HarnessError> for CallError {
    fn from(error: HarnessError) -> Self {
        Self::from_harness(error, false)
    }
}

impl CallError {
    fn from_harness(error: HarnessError, worker_mail: bool) -> Self {
        match error {
            HarnessError::Closed => Self::Gone,
            HarnessError::Busy => Self::Busy(error.into()),
            HarnessError::NotDispatched(ref cause) => match **cause {
                HarnessError::Closed if !worker_mail => Self::Gone,
                HarnessError::Busy => Self::Busy(error.into()),
                _ => Self::Rejected(error.into()),
            },
            _ => Self::Rejected(error.into()),
        }
    }

    /// The error to surface to a client when retrying is not possible.
    pub(super) fn into_service(self, session: SessionId) -> ServiceError {
        match self {
            Self::Gone => ServiceError::conflict(format!("session {session} is closing")),
            Self::Rejected(e) | Self::Busy(e) => e,
            Self::Reopen => ServiceError::conflict(format!(
                "session {session} must restart to apply a pending plugin, model or effort change; retry"
            )),
        }
    }
}

pub(super) type Reply<T> = oneshot::Sender<Result<T, CallError>>;

/// A permission mode as the user sees it named.
const fn mode_name(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Ask => "ask",
        PermissionMode::AcceptEdits => "accept edits",
        PermissionMode::Plan => "plan",
        PermissionMode::FullAccess => "full access",
    }
}

/// How strictly a close is validated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClosePolicy {
    /// Only an idle, parkable, resumable session may be parked (eviction,
    /// idle parking, `park`).
    IdleOnly,
    Unused,
    RequestPark(OpenOrigin),
    Restart(OpenOrigin),
    KeepJobs,
    /// Idle timeout: the same validation, counted before Parked is announced.
    IdleTimeout,
    /// Park the old harness of a harness handoff: an idle session only, but
    /// also one with background work (a forced handoff stops it), one that
    /// cannot be resumed (the handoff leaves it) or one that cannot be parked
    /// in place. The existing close path; nothing new signals a process.
    Handoff,
    /// Person or caller request to stop the session.
    Stop,
    /// Close whatever the state (`stop`): a running turn is ended as
    /// `Interrupted`.
    Force,
    ReportDelivery,
    /// Daemon shutdown. Carries whether the actor was busy when shutdown
    /// began, before lifecycle commands could reach it. Like `Force`, a
    /// running turn is interrupted first (bounded by
    /// `SHUTDOWN_INTERRUPT_GRACE`) so the harness can leave its conversation
    /// in a resumable state.
    Shutdown {
        mid_turn: bool,
    },
}

/// Start a turn.
pub(super) struct StartTurnCmd {
    pub(super) send: Option<super::Waits>,
    pub(super) turn: TurnId,
    pub(super) input: TurnInput,
    pub(super) hold_policy: HoldPolicy,
    pub(super) provenance: Provenance,
    pub(super) origin: OpenOrigin,
    pub(super) options: Option<fleet_protocol::request::SendOptions>,
    /// The interruption generation this command is continuing. `Some(at)`
    /// is accepted only while that exact record is still on the live row.
    pub(super) restart_continuation: Option<Timestamp>,
    pub(super) usage_stop: Option<super::UsageStopGuard>,
    /// Held delegate reports lead the turn whatever its provenance.
    pub(super) held_first: bool,
    /// A scheduled send: a person's, but not their live reply.
    pub(super) scheduled: bool,
    pub(super) dequeued: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(super) interactive_person: bool,
    pub(super) handoff_deferred: bool,
    /// Checked again here, right before the turn starts: a command can wait
    /// in the queue behind others, and its creator may be narrowed meanwhile.
    pub(super) guard: Option<crate::reach::SendGuard>,
    pub(super) commit_check: Option<crate::reach::CommitCheck>,
    pub(super) dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    pub(super) riders: Vec<super::TurnRider>,
    pub(super) delivery: Option<super::hooks::PendingTurnClaim>,
    pub(super) mail: Option<crate::broker::MailClaimHandle>,
    pub(super) cancel: tokio_util::sync::CancellationToken,
    pub(super) reply: Reply<StartTurnOutcome>,
}

pub(super) enum StartTurnOutcome {
    Started(TurnId),
    Held(TurnId),
    Handoff(ItemId),
    RetryAfterUnsentEnd(ServiceError),
}

/// Adds a later interruption observation without losing the first time the
/// session was cut off or the fact that an earlier interruption was mid-turn.
pub(super) fn merge_interruption(
    existing: Option<Box<Interruption>>,
    mut incoming: Interruption,
) -> Interruption {
    if let Some(mut previous) = existing {
        if previous.cause == InterruptionCause::UsageLimit
            && matches!(
                incoming.cause,
                InterruptionCause::Shutdown | InterruptionCause::Crash
            )
        {
            previous.mid_turn |= incoming.mid_turn;
            previous.cancelled_approvals = previous
                .cancelled_approvals
                .max(incoming.cancelled_approvals);
            return *previous;
        }
        incoming.at = previous.at;
        incoming.mid_turn |= previous.mid_turn;
        incoming.continued |= previous.continued;
        if incoming.resume_error.is_none() {
            incoming.resume_error = previous.resume_error.take();
        }
    }
    incoming
}

/// Compact the conversation (`compact_session`): now when the session is
/// idle, else queued for the end of the running turn. Answers whether it was
/// queued.
pub(super) struct CompactCmd {
    pub(super) turn: TurnId,
    pub(super) instructions: Option<String>,
    pub(super) provenance: Provenance,
    pub(super) origin: OpenOrigin,
    /// Compact even with a pending approval, question or proposed plan.
    pub(super) confirm: bool,
    /// Checked again right before the compaction starts, as a send's is.
    pub(super) guard: Option<crate::reach::SendGuard>,
    pub(super) reply: Reply<bool>,
}

/// A compaction waiting for the running turn to end (see [`CompactCmd`]).
struct QueuedCompact {
    turn: TurnId,
    instructions: Option<String>,
    provenance: Provenance,
    origin: OpenOrigin,
    confirm: bool,
    guard: Option<crate::reach::SendGuard>,
}

/// What a turn start asks the harness for.
#[derive(Clone)]
enum Dispatch {
    /// A turn with the given input (`HarnessSession::start_turn`).
    Turn {
        interactive_person: bool,
        scheduled: bool,
        cancel: Option<LaunchCancellation>,
    },
    /// A compaction (`HarnessSession::compact`) with these instructions.
    Compact {
        instructions: Option<String>,
        checked_files: bool,
    },
}

/// Inject input into the running turn.
pub(super) struct SteerCmd {
    pub(super) input: TurnInput,
    /// A direct protocol request, not an internal or scheduled steer.
    pub(super) explicit: bool,
    /// Who writes it: only a person's steer answers their open questions.
    pub(super) provenance: Provenance,
    /// Only into this turn, when given.
    pub(super) turn: Option<TurnId>,
    /// Checked in the actor, after any queued or awaited preparation and
    /// immediately before the harness receives the steer.
    pub(super) guard: Option<crate::reach::SendGuard>,
    pub(super) reply: Reply<()>,
}

pub(crate) struct ReportSteer {
    pub(crate) turn: TurnId,
    pub(crate) input: TurnInput,
    pub(crate) reports: Vec<GenerationId>,
    pub(crate) method: steer::Method,
    pub(crate) claim: Arc<dyn Fn() -> bool + Send + Sync>,
    pub(crate) started: Arc<std::sync::atomic::AtomicBool>,
}

pub(super) struct ReportSteerCmd {
    pub(super) request: ReportSteer,
    pub(super) reply: Reply<ReportSteerOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportSteerOutcome {
    HeldForProviderEnd,
    /// The store did not reserve the steer.
    Refused,
    ReleasedWithoutEcho,
    Resolved(steer::Resolution),
}

struct PendingReportSteer {
    identity: steer::Identity,
    acceptance: Acceptance,
    reply: Reply<ReportSteerOutcome>,
}

/// Change the session row (rename, tab order, hidden).
pub(super) struct EditCmd {
    pub(super) patch: RowPatch,
    /// Checked by the actor right before it applies the patch (see
    /// `Env::edit_row_guarded`).
    pub(super) guard: Option<crate::reach::SendGuard>,
    /// Held while a permission mode edit waits to be applied (see
    /// `Live::mode_edit_pending`).
    pub(super) mode_edit: Option<super::index::ModeEditPending>,
    pub(super) reply: Reply<Session>,
}

/// Changes authentication after the live harness has been parked.
pub(super) struct EndpointCmd {
    pub(super) endpoint: Option<fleet_core::EndpointId>,
    pub(super) origin: OpenOrigin,
    pub(super) reply: Reply<Session>,
    pub(super) failure: Option<String>,
}

/// Answer an approval.
pub(super) struct RespondCmd {
    pub(super) request: RequestId,
    pub(super) decision: Decision,
    /// Who answered, for a text that goes to the chat.
    pub(super) source: Option<SentSource>,
    pub(super) origin: OpenOrigin,
    pub(super) guard: Option<crate::reach::SendGuard>,
    /// The attempt the answer recorded for the next open to implement
    /// (`PlanImplement::attempt`), if it recorded one.
    pub(super) reply: Reply<Option<u64>>,
}

/// What an explicit read must make durable.
#[derive(Debug, Clone, Copy)]
pub(super) enum FlushScope {
    /// A session-open snapshot needs all held-back items and its sequence floor.
    All,
    /// Transcript reads update account summaries without defeating tool timers.
    Accounts,
}

pub(super) struct ExpireWait {
    pub(super) proof: Option<OwnedEnd>,
    pub(super) operation: uuid::Uuid,
    pub(super) confirming: bool,
    pub(super) committed: Box<dyn FnOnce() + Send>,
    pub(super) reply: Reply<()>,
}

/// A request to an actor. The bulky payloads are boxed: every live session
/// pays for a command channel block of `size_of::<Command>() * 32`, so the
/// enum is kept to a couple of words.
pub(super) enum Command {
    #[cfg(test)]
    ReadActiveTurn(oneshot::Sender<Option<TurnId>>),
    StartTurn(Box<StartTurnCmd>),
    Compact(Box<CompactCmd>),
    Steer(Box<SteerCmd>),
    ReportSteer(Box<ReportSteerCmd>),
    #[cfg(test)]
    EndReportWait(Box<EndReportWaitCmd>),
    ReleaseWaitInstall(Reply<()>),
    ExpireWait(Box<ExpireWait>),
    Interrupt {
        reply: Reply<()>,
        /// Interrupted because an ancestor was (a tree interrupt): say so.
        ancestor: bool,
    },
    Respond(Box<RespondCmd>),
    /// Applies a patch to the row, persists it durably, publishes the
    /// upsert, and answers with the new row.
    Edit(Box<EditCmd>),
    Endpoint(Box<EndpointCmd>),
    /// Writes every held-back item and waits for the commit; answers with
    /// the session event `seq` the store is now complete up to.
    Flush {
        reply: Reply<u64>,
        scope: FlushScope,
    },
    /// Announces a delegate the broker created for this session
    /// (`ChildLinked`), in the session's own event order.
    LinkChild {
        child: SessionId,
    },
    /// Counts a broker-accepted delegation in its originating turn.
    NoteDelegation {
        turn: Option<TurnId>,
    },
    /// The agent's focused response (`fleet_send_focused_response`): one
    /// `FocusedResponse` item in the current turn; answers with its id.
    FocusedResponse {
        text: Box<str>,
        reply: Reply<ItemId>,
    },
    /// A health notice raised outside the harness, emitted in session order.
    Notice {
        notice: Box<Notice>,
        /// Recovery waits for publication so a closing actor cannot lose it.
        reply: Option<Reply<()>>,
    },
    /// Parks this harness for the pending handoff `pending`, with the
    /// send's checks made again in actor order at the park: the sender's
    /// reach, the same pending record, its target's attachment support and
    /// background coverage. Answers once the actor has ended, as `Close`.
    HandoffPark(Box<HandoffParkCmd>),
    /// Answers once the actor has fully ended (state persisted, index entry
    /// removed, permits released).
    Close(Box<CloseCmd>),
}

// A larger command makes the channel block of every live session larger.
const _: () = assert!(std::mem::size_of::<Command>() <= 32);

/// [`Command::EndReportWait`].
#[cfg(test)]
pub(super) struct EndReportWaitCmd {
    pub(super) turn: TurnId,
    pub(super) claim: Arc<dyn Fn() -> bool + Send + Sync>,
    pub(super) reply: Reply<()>,
}

/// [`Command::Close`].
pub(super) struct CloseCmd {
    pub(super) mode: CloseMode,
    pub(super) policy: ClosePolicy,
    pub(super) reply: Reply<()>,
    pub(super) tree_stop: Option<Arc<super::tree::TreeStop>>,
    pub(super) accepted: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(super) guard: Option<ParkGuard>,
    /// Closed because an ancestor was stopped (a tree stop): say so.
    pub(super) ancestor: bool,
}

#[derive(Clone)]
pub(super) struct ParkGuard {
    pub(super) reach: Option<crate::reach::SendGuard>,
    pub(super) dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    /// The activity that the scan saw when Fleet itself chose the session.
    pub(super) chosen: Option<i64>,
}

/// [`Command::HandoffPark`].
pub(super) struct HandoffParkCmd {
    /// The pending record the send approved; another one refuses (retry).
    pub(super) pending: ItemId,
    /// The turn carries attached files.
    pub(super) attachments: bool,
    pub(super) guard: ParkGuard,
    pub(super) reply: Reply<()>,
}

/// Numbers and publishes one session's events.
///
/// `seq` is per-session monotonic. A new emitter starts at
/// `max(wall-clock microseconds, floor)`, where `floor` is the highest number
/// an earlier actor of the same session published (recorded on the session row
/// by [`WriteCmd::SetSessionEventSeq`], and implied by the highest stored
/// transcript position). The wall clock alone is not enough: a clock that
/// stepped back between a park and the resume would number new events below
/// what clients already hold, and they would drop them as "already in the
/// snapshot". Without a recorded floor (a session that never had an actor) the
/// wall clock is as good as any start.
#[derive(Debug)]
pub(super) struct Emitter {
    bus: EventBus,
    session: SessionId,
    project: Option<ProjectId>,
    seq: u64,
}

impl Emitter {
    /// An emitter whose first event is numbered above `floor` and above the
    /// microsecond count of `now`.
    pub(super) fn seeded(
        bus: EventBus,
        session: SessionId,
        project: Option<ProjectId>,
        floor: u64,
        now: Timestamp,
    ) -> Self {
        let micros = u64::try_from(now.as_millis())
            .unwrap_or(0)
            .saturating_mul(1_000);
        Self {
            bus,
            session,
            project,
            seq: micros.max(floor),
        }
    }

    /// Restore sequence numbering for a state path without a live actor.
    pub(super) async fn restored(
        store: &fleet_store::Store,
        bus: EventBus,
        session: &Session,
    ) -> fleet_store::Result<Self> {
        let id = session.id;
        let floor = store
            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
            .await?;
        Ok(Self::seeded(
            bus,
            id,
            session.project_id,
            floor,
            Timestamp::now(),
        ))
    }

    /// Persist the row and timestamped history atomically, then publish both.
    /// Every state path (including cold stop and crash recovery) uses this.
    /// Every new end here calls `close_mail`; see `each_end_of_a_session_tells_who_wrote_to_it`.
    pub(super) async fn state(
        &mut self,
        store: &fleet_store::Store,
        row: WriteCmd,
        previous: Option<SessionState>,
        session: &Session,
        lead: Option<EventKind>,
        turn_signal_tap: &TurnSignalTap,
    ) -> fleet_store::Result<()> {
        self.state_committed(
            store,
            row,
            previous,
            session,
            lead,
            turn_signal_tap,
            (None, || {}),
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "publish the committed state and release its holds together"
    )]
    async fn state_committed(
        &mut self,
        store: &fleet_store::Store,
        row: WriteCmd,
        previous: Option<SessionState>,
        session: &Session,
        lead: Option<EventKind>,
        turn_signal_tap: &TurnSignalTap,
        (settlement, committed): (Option<(&Env, TurnId)>, impl FnOnce()),
    ) -> fleet_store::Result<()> {
        let lead_count = u64::from(lead.is_some());
        let mut item = self.state_item(previous, session);
        item.order = Some(self.seq + lead_count + 1);
        let command = WriteCmd::Batch(vec![
            row,
            WriteCmd::UpsertItem {
                session: self.session,
                item: item.clone(),
            },
            WriteCmd::SetSessionEventSeq {
                session: self.session,
                seq: self.seq + lead_count + 2,
            },
        ]);
        if let Some((env, turn)) = settlement {
            super::checkpoint::write_settlement(env, self.session, turn, true, command).await?;
        } else {
            store.write(command).await?;
        }
        committed();
        if let Some(kind) = lead {
            self.emit_with_turn_signal(kind, turn_signal_tap);
        }
        self.publish_state(item, session);
        Ok(())
    }

    /// Reserve one transcript position for a recovery item written without an event.
    pub(super) fn reserve_item(&mut self) {
        self.seq += 1;
    }

    pub(super) fn state_item(&self, previous: Option<SessionState>, session: &Session) -> Item {
        Item {
            id: ItemId::new(),
            turn: None,
            parent: None,
            native_id: None,
            order: Some(self.seq + 1),
            body: ItemBody::SessionState {
                at: session.last_active_at,
                previous,
                state: session.state.clone(),
            },
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    pub(super) fn publish_state(&mut self, item: Item, session: &Session) {
        self.emit_at(EventKind::ItemUpserted { item }, session.last_active_at);
        self.emit_at(
            EventKind::State {
                state: session.state.clone(),
            },
            session.last_active_at,
        );
    }

    /// Sequence number of the last event emitted.
    pub(super) const fn seq(&self) -> u64 {
        self.seq
    }

    pub(super) fn emit(&mut self, kind: EventKind) {
        self.emit_at(kind, Timestamp::now());
    }

    pub(super) async fn retain_notice(
        &mut self,
        store: &fleet_store::Store,
        mut notice: Notice,
    ) -> ServiceResult<()> {
        scrub::notice(&mut notice);
        let item = Item {
            id: ItemId::new(),
            turn: None,
            body: ItemBody::Notice(notice.clone()),
            native_id: None,
            parent: None,
            order: Some(self.seq + 2),
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        store
            .write(WriteCmd::UpsertItem {
                session: self.session,
                item: item.clone(),
            })
            .await?;
        self.emit(EventKind::Notice { notice });
        self.emit(EventKind::ItemUpserted { item });
        Ok(())
    }

    pub(super) fn model_choice_required(&mut self) {
        self.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "model_choice_required".into(),
                message: MODEL_CHOICE_REQUIRED.into(),
                limit: None,
                compaction: None,
            },
        });
    }

    /// Publishes a transition lead, recording human turn starts immediately
    /// before their event reaches the bus.
    pub(super) fn emit_with_turn_signal(
        &mut self,
        kind: EventKind,
        turn_signal_tap: &TurnSignalTap,
    ) {
        if let EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        } = &kind
        {
            turn_signal_tap.record(*turn);
        }
        self.emit(kind);
    }

    fn emit_at(&mut self, mut kind: EventKind, at: Timestamp) {
        match &mut kind {
            EventKind::Notice { notice } => scrub::notice(notice),
            EventKind::ApprovalResolved { decision, .. } => scrub::decision(decision),
            _ => {}
        }
        self.seq += 1;
        self.bus.publish(EventBody::Session {
            project: self.project,
            event: SessionEvent {
                session: self.session,
                seq: self.seq,
                at,
                kind,
            },
        });
    }
}

/// A banner the account quota raised (no harness notice since): whose
/// account, the reading's `as_of` that set it, and when its window resets.
struct QuotaBanner {
    account: QuotaAccount,
    as_of: std::time::Instant,
    resets_at: Option<i64>,
}

/// The notice that takes down `window`'s banner (a quota window below the
/// thresholds).
fn clear_notice(window: CompactString) -> Notice {
    Notice {
        severity: Severity::Debug,
        code: "rate_limited".into(),
        message: String::new(),
        limit: Some(LimitNotice {
            window,
            percent: Some(0),
            resets_at: None,
            change: None,
            kind: None,
        }),
        compaction: None,
    }
}

/// An error notice that became a transcript item (`Actor::last_error`).
#[derive(Debug)]
struct KeptError {
    item: ItemId,
    code: CompactString,
    /// Clipped to [`MAX_OUTCOME_CHARS`], as the item holds it.
    message: String,
}

/// A turn to start as the actor's first act (so nobody can evict the session
/// between it becoming idle and its first turn starting).
#[derive(Clone)]
pub(super) struct FirstTurn {
    pub(super) send: Option<super::Waits>,
    pub(super) initial_copies: Option<Arc<crate::attachments::InitialCopies>>,
    pub(super) turn: TurnId,
    pub(super) input: TurnInput,
    /// The caller's resolved input before broker notices or mail were added.
    pub(super) preflight_input: Box<TurnInput>,
    pub(super) provenance: Provenance,
    /// Re-evaluated before a cold-resume send starts its first turn.
    pub(super) guard: Option<crate::reach::SendGuard>,
    pub(super) commit_check: Option<crate::reach::CommitCheck>,
    pub(super) dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    pub(super) followups: Arc<[uuid::Uuid]>,
    pub(super) launch_cancel: Option<LaunchCancellation>,
    pub(super) choice_authority: Option<AuthorityEpoch>,
    pub(super) usage_stop: Option<super::UsageStopGuard>,
    pub(super) riders: Vec<super::TurnRider>,
    pub(super) delivery: Option<super::hooks::PendingTurnClaim>,
    pub(super) mail: Option<crate::broker::MailClaimHandle>,
    /// Publish a warning notice if the harness refuses the initial prompt.
    pub(super) announce_failure: bool,
    /// This turn carries the standalone create's explicit effort check.
    pub(super) confirm_startup_effort: bool,
    /// A scheduled send: a person's, but not their live reply.
    pub(super) scheduled: bool,
    pub(super) retry_busy: bool,
    pub(super) interactive_person: bool,
}

/// Hand-off from the opener to the new actor.
pub(super) struct Startup {
    pub(super) creation: Option<Creation>,
    /// Notices to emit before anything else.
    pub(super) notices: Vec<Notice>,
    pub(super) first_turn: Option<FirstTurn>,
    /// Receives the result of starting `first_turn` (`Ok` if there is none).
    pub(super) ready: oneshot::Sender<Result<(), FirstTurnFailed>>,
    pub(super) history_checkpoint: bool,
    pub(super) opening_marker: Option<OperationId>,
    pub(super) turnless_history_failed: bool,
    /// This open applied a harness handoff: its transition item is written
    /// right after the committed row, before `first_turn`.
    pub(super) handoff: Option<Box<super::handoff::HandoffOpen>>,
    pub(super) existing_acp: Option<Arc<super::acp::ExistingOpen>>,
}

/// What the sender of a create's initial prompt reads: a certain refusal, or an unknown result.
pub(super) fn initial_prompt_error(error: &ServiceError) -> String {
    let why = &error.message;
    if error.not_sent {
        return format!("the initial prompt was not started: {why}");
    }
    // An idle chat can still get a late entry. A parked one cannot: its agent has ended.
    let next = "If it is not there, or only in a notice, park the session and look again: send it again only if the chat shows neither the message itself nor any work of the agent. If Fleet refuses the park, read why.";
    format!("{} {next} Reason: {why}", crate::broker::UNCONFIRMED)
}

/// What a new session decides while it is `Starting`: its actor reads no command, so input waits.
#[derive(Clone, Copy)]
pub(super) struct Creation {
    /// The source of a fork that a person asked for.
    pub(super) source: Option<SessionId>,
    /// A fork with the history follows its source. One without it is refused.
    pub(super) history: bool,
    /// The strictest mode that the agent offers: for a fork that has not decided its mode.
    pub(super) strictest: PermissionMode,
    /// No first turn comes, so no end of a turn asks the queue.
    pub(super) wake: bool,
}

/// The notice of a create's initial prompt that did not start.
pub(super) fn initial_prompt_failed(error: &ServiceError, prompt: &TurnInput) -> Notice {
    use crate::broker::{lost_text, whole_text};
    let blocks = prompt.content.iter();
    let files = blocks.filter_map(ContentBlock::as_attachment).count();
    let said = fleet_core::private_paths::hide(&initial_prompt_error(error));
    Notice {
        severity: Severity::Warning,
        code: "initial_prompt_failed".into(),
        message: format!("{said}\n{}", lost_text(&whole_text(prompt), files)),
        limit: None,
        compaction: None,
    }
}

#[derive(Default)]
struct TurnAdditions {
    send: Option<super::Waits>,
    commit_check: Option<crate::reach::CommitCheck>,
    riders: Vec<super::TurnRider>,
    delivery: Option<super::hooks::PendingTurnClaim>,
    mail: Option<crate::broker::MailClaimHandle>,
    dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    followups: Arc<[uuid::Uuid]>,
}

struct RestartDispatch {
    at: Option<Timestamp>,
    claimed: bool,
    checkpoint: bool,
}

/// Why the first turn of an open did not start.
pub(super) enum FirstTurnFailed {
    /// The harness must restart before it can take the turn
    /// ([`CallError::Reopen`]: a process held below the session's floor, or
    /// a setting it cannot take in place). Nothing was sent, and nothing was
    /// announced: the turn comes back, so that the opener parks the session
    /// and opens it again with this turn, once.
    Reopen(Box<FirstTurn>),
    /// Any other failure.
    Error(ServiceError),
}

/// An approval the harness asked and nobody answered yet.
#[derive(Debug)]
struct PendingApproval {
    id: RequestId,
    /// Accepted by the handle; keep it visible until `ApprovalResolved`, but
    /// never send the adapter a second response.
    responding: bool,
    /// Who gave the answer that is on its way, if the person gave it in the app.
    answered_by: Option<SentSource>,
    /// What the harness offered; a decision must pick one of these.
    options: Vec<ApprovalOption>,
    /// A free-form question (accepts `Decision::Answered`).
    question: bool,
    /// Structured questions (`ApprovalSubject::Questions`): what answers are
    /// checked against, and how an async one is delivered.
    asked: Option<Asked>,
    /// A proposed plan (`ApprovalSubject::Plan`): the daemon answers it.
    plan: bool,
    /// What the row keeps of a proposed plan on a transcript item, so it can
    /// be offered again after a park or a restart.
    remembered: Option<PendingPlan>,
    /// This pending approval already contributed to the shutdown count.
    counted_on_shutdown: bool,
}

/// The questions of a pending [`ApprovalSubject::Questions`].
#[derive(Debug)]
struct Asked {
    delivery: QuestionDelivery,
    questions: Arc<[Question]>,
}

impl PendingApproval {
    fn of(request: &ApprovalRequest) -> Self {
        Self {
            id: request.id,
            responding: false,
            answered_by: None,
            counted_on_shutdown: false,
            options: request.options.clone(),
            question: matches!(request.subject, ApprovalSubject::Question { .. }),
            asked: request
                .subject
                .questions()
                .map(|(delivery, questions)| Asked {
                    delivery,
                    questions: questions.into(),
                }),
            plan: request.subject.plan().is_some(),
            remembered: request
                .subject
                .plan()
                .and(request.item)
                .map(|item| PendingPlan {
                    request: request.id,
                    turn: request.turn,
                    item,
                    implementing: None,
                    claim: None,
                }),
        }
    }

    /// Whether the turn waits on it (every approval but an async question
    /// and a proposed plan).
    fn blocks(&self) -> bool {
        !self.plan
            && self
                .asked
                .as_ref()
                .is_none_or(|asked| asked.delivery.is_blocking())
    }

    /// The decision that keeps planning without a message (the person wrote
    /// to the session instead): the plan's first denying option.
    fn keep_planning(&self) -> Decision {
        keep_planning_of(&self.options)
    }

    /// Checks `decision` against the offered options and returns the decision
    /// to forward: a selection carries the *offered* option's effect, whatever
    /// the client claimed (the effect on the wire is advisory and untrusted).
    /// Answers to structured questions are checked against them, and a
    /// client without structured questions (a pick of a `choice:N` option,
    /// free text) has its answer turned into `Answers`, so a harness only
    /// ever sees `Answers` or `Cancelled` for them.
    fn vet(&self, decision: Decision) -> Result<Decision, ServiceError> {
        if let Some(asked) = &self.asked {
            let invalid = |e: question::AnswerError| ServiceError::invalid(e.to_string());
            return match decision {
                Decision::Cancelled => Ok(Decision::Cancelled),
                Decision::Answers { answers } => Ok(Decision::Answers {
                    answers: question::vet(&asked.questions, answers).map_err(invalid)?,
                }),
                legacy => {
                    let answers = question::answers_from_legacy(&asked.questions, &legacy)
                        .map_err(invalid)?
                        .unwrap_or_default();
                    Ok(Decision::Answers { answers })
                }
            };
        }
        // Free text on a proposed plan (a client that shows it as a
        // question) is feedback: keep planning, with the text.
        let decision = match decision {
            Decision::Answered { text } if self.plan => match self.keep_planning() {
                Decision::Selected { option, effect, .. } => Decision::Selected {
                    option,
                    effect,
                    message: Some(text),
                },
                other => other,
            },
            other => other,
        };
        match decision {
            Decision::Selected {
                option, message, ..
            } => {
                let offered = self
                    .options
                    .iter()
                    .find(|o| o.id == option)
                    .ok_or_else(|| {
                        ServiceError::invalid(format!(
                            "option `{option}` was not offered for this approval"
                        ))
                    })?;
                Ok(Decision::Selected {
                    option,
                    effect: offered.effect,
                    message,
                })
            }
            Decision::Answered { .. } if !self.question => Err(ServiceError::invalid(
                "this approval takes one of its offered options, not a free-form answer",
            )),
            other @ (Decision::Answered { .. } | Decision::Cancelled) => Ok(other),
            Decision::Answers { .. } if self.plan => Err(ServiceError::invalid(
                "this approval is a proposed plan; implement it or keep planning with one of its options",
            )),
            Decision::Answers { .. } => Err(ServiceError::invalid(
                "this approval is not a set of questions; answer it with one of its options",
            )),
        }
    }

    /// `decision` as events and transcripts may carry it: secret answers
    /// replaced (`question::redact`).
    fn redacted(&self, mut decision: Decision) -> Decision {
        if let (Some(asked), Decision::Answers { answers }) = (&self.asked, &mut decision) {
            question::redact(&asked.questions, answers);
        }
        decision
    }

    /// The message an async question's answer sends to the agent, or `None`
    /// when nothing was answered (skipped, dismissed: nothing is sent).
    fn async_message(&self, decision: &Decision) -> Option<String> {
        let asked = self.asked.as_ref()?;
        let Decision::Answers { answers } = decision else {
            return None;
        };
        // The answer is an ordinary message, kept in the transcript; only
        // Codex asks async questions, never secret ones (`async_questions`
        // in its mapping).
        debug_assert!(
            !asked.questions.iter().any(|q| q.secret),
            "an async question is never secret"
        );
        answers
            .iter()
            .any(|a| matches!(a.reply, question::Reply::Given { .. }))
            .then(|| question::render_answers(&asked.questions, answers, true))
    }
}

/// A start that failed, with whether it may have reached the harness: the
/// caller decides from this what a failure means, never from
/// actor state a later start could change.
#[derive(Debug)]
struct StartFailed {
    error: CallError,
    outcome: StartOutcome,
}

/// Everything that fails before the harness is asked sent nothing.
impl From<CallError> for StartFailed {
    fn from(error: CallError) -> Self {
        Self {
            error,
            outcome: StartOutcome::NotSent,
        }
    }
}

impl From<ServiceError> for StartFailed {
    fn from(error: ServiceError) -> Self {
        CallError::Rejected(error).into()
    }
}

/// A caller that does not need the class keeps the error.
impl From<StartFailed> for CallError {
    fn from(failed: StartFailed) -> Self {
        failed.error
    }
}

impl StartFailed {
    fn delivery_error(self, session: SessionId) -> ServiceError {
        let mut error = self.error.into_service(session);
        error.not_sent |= self.outcome != StartOutcome::Ambiguous;
        error
    }
}

/// Whether a failed start may have reached the harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartOutcome {
    /// Nothing went to the harness (refused before it: busy, a settle step,
    /// a guard), or the turn started.
    NotSent,
    /// The harness refused the turn definitely (`Busy`, `Unsupported`,
    /// `Auth`, `Unavailable`): it did not start.
    Refused,
    /// The writer committed the exact definitely-unsent End.
    EndedUnsent,
    /// The harness may have taken the turn (a timeout, a closed connection,
    /// an I/O or protocol error).
    Ambiguous,
}

/// The refusal of a compaction or a fork on a process that may still emit
/// output for a turn its adapter ended itself
/// (`HarnessSession::needs_fresh_process`).
pub(super) fn needs_restart(id: SessionId, what: &str) -> ServiceError {
    ServiceError::conflict(format!(
        "session {id} needs a restart: fleet ended one of its turns itself, and its process may still write output for it; stop and resume it (`fleet session stop {id}`, then `fleet session resume {id}`), then {what}"
    ))
}

/// The answer an implementation started for resolves its plan with.
fn implement_decision() -> Decision {
    Decision::Selected {
        option: plan::IMPLEMENT.into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    }
}

/// The record of an approved plan that `row` keeps, if any, with how its
/// attempt ends when the record is dropped before an open ends it: an
/// in-place claim (`PendingPlan::claim`) may have started; an
/// ordinary record (`PendingPlan::implementing`) never did.
pub(super) fn kept_record(row: &Session) -> Option<(PlanImplement, AttemptOutcome)> {
    let pending = row.pending_plan?;
    pending
        .implementing
        .map(|i| (i, AttemptOutcome::OfferedAgain))
        .or_else(|| pending.claim.map(|c| (c, AttemptOutcome::StartUnknown)))
}

use crate::credentials::{AUTHORITY_RECHECKS, authority_unsettled};

/// The attempt of the approved plan `row` keeps a record of, if any.
pub(super) fn recorded_attempt(row: &Session) -> Option<u64> {
    row.pending_plan
        .and_then(|p| p.implementing)
        .map(|i| i.attempt)
}

/// A fresh `PlanImplement::attempt`: unique within this daemon, and unlikely
/// to repeat one a record from an earlier daemon carries.
fn next_attempt() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    seed.wrapping_add(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
        .max(1)
}

/// How an Implement answer went (see `Actor::implement_plan`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Implemented {
    /// The implementation started.
    Now,
    /// Recorded for the next open, which implements it: the attempt.
    OnNextOpen(u64),
}

/// A plan being implemented (see `Actor::implementing`).
#[derive(Debug)]
struct Implementing {
    /// The implementation turn.
    turn: TurnId,
    /// The plan's request, to offer again.
    request: ApprovalRequest,
    /// The mode implementing switched to, when it left plan mode: put back
    /// only while the session is still in it (the person may have chosen
    /// another meanwhile).
    switched_to: Option<PermissionMode>,
    /// The mode before plan mode, remembered again when it is put back.
    mode_before: Option<PermissionMode>,
    /// The agent produced something in the turn: it ran.
    progressed: bool,
}

#[derive(Debug)]
struct ActiveTurn {
    id: TurnId,
    started_at: Timestamp,
    provenance: Provenance,
    delegations: u32,
    ingest_captured: bool,
    /// The model the harness ran when the turn started (a mid-turn change
    /// applies to a later turn).
    model: Option<CompactString>,
    effort: Option<CompactString>,
    speed: fleet_core::SessionSpeed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IngestCapture {
    started_at: Timestamp,
    delegations: u32,
    model: Option<CompactString>,
}

impl ActiveTurn {
    /// A delegation whose tool call carried no turn (the per-session HTTP
    /// route) belongs to the running turn: tools are only called inside one.
    fn note_delegation(&mut self, turn: Option<TurnId>) {
        if turn.is_none_or(|turn| turn == self.id) {
            self.delegations = self.delegations.saturating_add(1);
        }
    }

    fn begin_ingest_capture(&mut self, turn: TurnId) -> Option<IngestCapture> {
        if self.id != turn || self.provenance != Provenance::Human || self.ingest_captured {
            return None;
        }
        self.ingest_captured = true;
        Some(IngestCapture {
            started_at: self.started_at,
            delegations: self.delegations,
            model: self.model.take().as_deref().map(clip_model),
        })
    }
}

/// The running turn hit a usage or rate limit.
#[derive(Debug, Clone, Copy)]
struct LimitHit {
    /// When it resets (Unix seconds), if the harness said.
    resets_at: Option<i64>,
    kind: Option<UsageLimitKind>,
}

#[derive(Debug)]
struct Closing {
    mode: CloseMode,
    policy: ClosePolicy,
    reclaimed: Option<Box<crate::reach::Grant>>,
    /// Set once `close` returned: when to stop waiting for `Exited`.
    deadline: Option<Instant>,
    _history: super::source_use::SourceHold,
}

struct ShutdownInterruption {
    record: Interruption,
    turn: Option<TurnId>,
}

/// Removes the actor from the index and fixes the running counter however the
/// actor ends (including a panic).
struct Registration {
    env: Arc<Env>,
    live: Arc<Live>,
    counted_running: bool,
}

impl Registration {
    #[cfg_attr(
        not(feature = "test-support"),
        expect(
            clippy::unused_async,
            reason = "awaits the test-support slot pause hook when feature test-support is enabled"
        )
    )]
    async fn release(&mut self) {
        self.unregister();
        #[cfg(feature = "test-support")]
        self.env.slot_released_pause.pause(self.live.id).await;
    }

    fn unregister(&mut self) {
        self.live.set_phase(Phase::Closing);
        let close = self.live.acp_close.lock();
        self.env.index.remove_live(&self.live);
        drop(close);
        if let Some((hooks, life)) = self.env.hooks().zip(self.live.writer_life) {
            hooks.actor_unregistered(self.live.id, life);
        }
        if std::mem::take(&mut self.counted_running) {
            self.env.counters.running.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// Everything a new actor starts from.
pub(super) struct ActorParts {
    pub(super) env: Arc<Env>,
    pub(super) live: Arc<Live>,
    pub(super) rx: mpsc::Receiver<Command>,
    pub(super) stream: EventStream,
    pub(super) route_notices: Option<mpsc::Receiver<RouteEvent>>,
    pub(super) gemini_route_generation: Option<u64>,
    pub(super) emitter: Emitter,
    pub(super) caps: Capabilities,
    pub(super) admitted: Admitted,
    pub(super) actor_owner: Option<broker_delivery::InputOwner>,
    pub(super) startup: Startup,
}

/// Most item positions an actor remembers; past it the table is dropped and
/// unknown items are looked up in the store instead (always correct, slower).
const MAX_KNOWN_ORDERS: usize = 2048;

/// Positions of the items this actor has numbered or looked up.
#[derive(Debug, Default)]
struct ItemOrders {
    known: std::collections::HashMap<ItemId, u64>,
    /// Whether the store may hold items this actor does not know: `None`
    /// until first asked.
    stored: Option<bool>,
}

impl ItemOrders {
    fn remember(&mut self, id: ItemId, order: u64) {
        if self.known.len() >= MAX_KNOWN_ORDERS {
            self.known.clear();
            self.stored = Some(true);
        }
        self.known.insert(id, order);
    }
}

/// At most one account summary for the active turn. First appearance commits
/// immediately; further moves commit together at turn end or an explicit read.
struct AccountRun {
    item: Item,
    dirty: bool,
}

/// What an actor's open keeps for a harness handoff (see
/// `Actor::handoff_run`).
#[derive(Default)]
struct HandoffRun {
    /// The turn whose input carries the handoff context, and its own blocks:
    /// the transcript shows those for the turn's user item.
    display: Option<(TurnId, Vec<ContentBlock>)>,
    /// The applied transition item of a handoff open: the first row write
    /// (the commit) carries it in the same transaction, so the store never
    /// has the target row without it.
    commit_item: Option<Item>,
    /// The turn that owes the handoff context (`Session.handoff.due`): its
    /// dispatch writes `due_sent`, and the harness's proof clears the record.
    due_turn: Option<TurnId>,
    /// The work a handoff stopped, for the header of its first context send
    /// (this actor's open only; the transcript keeps the list).
    impacted: Vec<fleet_core::handoff::StoppedTask>,
    /// The echo id of the input that carries the handoff context: only the
    /// user item with that id shows the turn's own blocks.
    echo: Option<ItemId>,
    /// The refused send marker (`due_sent`) this turn's owed context relied
    /// on (see `Env::refused_handoff_sends`): spent once a new marker is
    /// stored over it.
    refused_marker: Option<ItemId>,
}

pub(super) struct Actor {
    // Field order matters: `reg` drops (index removal) before `admitted`
    // (permit release).
    reg: Registration,
    admitted: Option<Admitted>,
    env: Arc<Env>,
    live: Arc<Live>,
    id: SessionId,
    rx: mpsc::Receiver<Command>,
    stream: EventStream,
    /// Owned here so observations accepted during a harness call can be
    /// committed before Exited finishes the actor, without a forwarding race.
    route_notices: Option<mpsc::Receiver<RouteEvent>>,
    gemini_route_generation: Option<u64>,
    account_run: Option<Box<AccountRun>>,
    emitter: Emitter,
    caps: Capabilities,
    state: SessionState,
    pub(super) pending_copies: bool,
    turn: Option<ActiveTurn>,
    pending_turn: Option<(TurnId, Provenance)>,
    held_input: Option<Box<held_input::Queue>>,
    held_start: Option<(held_input::Charge, super::settings::Applied)>,
    held_text: std::collections::HashMap<TurnId, held_input::HeldText>,
    open_steers: Vec<held_input::OpenSteer>,
    accepted_start: Option<(TurnId, bool)>,
    /// For the present start: what the broker has to do if the agent did not take it.
    unheard: Option<Box<dyn FnOnce(bool) -> bool + Send + Sync>>,
    /// Who wrote the scheduled message in the present start, and the name of that message.
    writer: Option<(SessionId, String)>,
    /// Set together with `accepted_start`: tells who has mail in front of that start.
    riders: Option<Box<dyn FnOnce(bool) + Send + Sync>>,
    /// Why the agent never got the saved input of the present start.
    refused_input: Option<ServiceError>,
    /// The agent surely never got the last input. It was of a run, so its report tells the parent.
    unsent: bool,
    prior_last_turn: Option<LastTurn>,
    dispatch_hold: Option<(TurnId, super::source_use::SourceHold)>,
    history_checkpoint: Option<TurnId>,
    history_quiet: Option<TurnId>,
    history_ends: HashMap<TurnId, TurnRecord>,
    owned_history: HashSet<TurnId>,
    opening_marker: Option<OperationId>,
    turnless_history_failed: bool,
    history_settlement_failed: bool,
    history_exit_proof_failed: bool,
    requires_history_checkpoint: bool,
    /// When the close in progress began: the exit proof budget starts here.
    close_started: Option<Instant>,
    history_failed: bool,
    compaction_exit_received: bool,
    history_items_lost: bool,
    native_write_inflight: bool,
    buffered_history: Option<super::source_use::SourceHold>,
    buffered_history_checkpoint: bool,
    installed_reservation: Option<Box<broker_delivery::InputOwner>>,
    owned_turn: Option<Box<OwnedTurn>>,
    provider_turn: Option<TurnId>,
    provider_unfenced: bool,
    closed_uncharged: Option<TurnId>,
    closing_owned_end: Option<Box<OwnedEnd>>,
    report_steer: Option<Box<PendingReportSteer>>,
    unresolved_report_turn: Option<TurnId>,
    acp_mail_receipt: Option<Box<AcpMailReceipt>>,
    /// Fleet's records of inputs sent and not yet proven taken (tentative),
    /// with when each was sent and the event seq then: one is stored when
    /// the harness proves it took the input (naming its user item for it),
    /// and dropped when it says it did not, on a refusal, or once
    /// [`ECHO_PROOF_DEADLINE`] passes with no proof. A proof may come after
    /// the input's turn ended (a queued steer the agent takes next turn).
    echoes_owed: Vec<Owed>,
    /// The sources of the newest inputs, by echo and by the user item that a
    /// proof names (at most [`MAX_RECENT_SOURCES`]): a harness can upsert its
    /// user item again after the record is stored or dropped, and the item
    /// keeps its "Sent from" source, live and stored.
    recent_sources: std::collections::VecDeque<(ItemId, SentSource)>,
    /// The ids of the newest user items sent live with no source (at most
    /// [`MAX_UNSOURCED`]): a harness may emit its user item before the proof
    /// that names it, so the proof sends the stored item again, now with its
    /// source.
    unsourced: std::collections::VecDeque<ItemId>,
    /// The `n` of the newest record sent (its order among records at one
    /// event seq).
    last_input_n: u64,
    /// A compaction asked for while a turn ran: it starts as soon as the
    /// session is idle again, before the next command is taken.
    queued_compact: Option<QueuedCompact>,
    /// The running (or starting) compaction's turn and its hold on this
    /// session, so no fork copies it meanwhile (see `source_use`). Released
    /// when that turn ends, its start fails, or the actor goes.
    compact_hold: Option<(TurnId, Arc<super::source_use::SourceHold>)>,
    /// This open's handoff state; `None` until a handoff needs it. Boxed:
    /// most sessions never hand off, and the actor is one heap allocation
    /// per session (`tests/memory.rs` holds that budget).
    handoff_run: Option<Box<HandoffRun>>,
    /// Keep the delegate live across task clear, before its native follow-up starts.
    background_followup: bool,
    background_grace: Option<Box<BackgroundGrace>>,
    reclaiming: bool,
    /// Restart timestamp carried by a start that has not announced its turn.
    pending_restart_continuation: Option<(TurnId, Timestamp)>,
    /// Accepted restart continuation still in flight, used by shutdown capture.
    restart_turn: Option<TurnId>,
    /// Marker changes commit in the same transaction as the row change.
    restart_marker: Change<TurnId>,
    /// First snapshot taken before shutdown drains turn and approval events,
    /// including a shared-process exit before this actor's close is scheduled.
    shutdown_interruption: Option<Box<ShutdownInterruption>>,
    /// The receipt of the Stop that `close` runs for, until the harness has it.
    stop_accepted: Option<Arc<std::sync::atomic::AtomicBool>>,
    interruption_binding: Change<TurnId>,
    /// The wanted settings a "waits for a restart" notice was already
    /// published for, so a change that cannot be applied is said once, not
    /// before every turn (see `settings_restart`).
    settings_deferred: Option<super::settings::Applied>,
    model_check_pending: bool,
    open_model_reconciled: bool,
    model_choice_retry: Option<Box<ModelChoiceRetry>>,
    model_report_retry: Option<Box<ModelReportRetry>>,
    model_timeout_poll: Option<Instant>,
    approvals: Vec<PendingApproval>,
    /// The ids of the open questions the row's count last published, sorted
    /// (see `sync_open_questions`): one answered and another asked between
    /// two recounts changes the set but not the count, and still publishes.
    open_questions: Vec<RequestId>,
    /// Which unwritten user items are their turns' prompts (see
    /// `prompt_marks`): their writes also name their turns in the store.
    prompt_marks: super::prompt_marks::PromptMarks,
    /// Naming-only writes (`WriteCmd::NameTurn`) not tried yet: they wait
    /// only for the naming write in flight, never for a retry timer.
    new_names: Vec<(TurnId, ItemId)>,
    /// Naming-only writes that failed: they wait for the timer
    /// (`name_retry`), and are retried until they land or the actor ends.
    failed_names: Vec<(TurnId, ItemId)>,
    /// When to retry `failed_names`, and the wait that set it.
    name_retry: Option<(Instant, Duration)>,
    /// The retry timer fired while a naming write was in flight: the failed
    /// names go with the next write, after this wait.
    name_retry_due: Option<Duration>,
    /// Naming writes in flight: a task writes the names off the actor loop
    /// and sends back the ones that failed, with the wait before a retry.
    names_in_flight: Option<oneshot::Receiver<NamesRetried>>,
    /// Client's mode while `edit` drives a switch and drains harness events.
    approval_mode: Option<PermissionMode>,
    /// An interrupt remains authoritative until this turn actually ends.
    interrupted_turn: Option<TurnId>,
    accepted_interrupt: Option<TurnId>,
    interrupt_retry: Option<crate::scheduled::UsageMark>,
    /// Wall-clock millis `last_active_at` was last stamped from harness
    /// output (see [`ACTIVITY_STAMP_MS`]).
    activity_stamped: i64,
    /// Whether the session may be in `FullAccess`: its row said so when this
    /// actor opened it. Only a client request writes `FullAccess` to a row
    /// (`update_session_settings`, which restarts a session that was not
    /// opened in it); a harness that switches itself there otherwise is
    /// stopped (see `on_permission_mode`).
    full_access_allowed: bool,
    /// `PermissionMode` reports handled so far. The harness side counts the
    /// reports it hands to the event stream (`EventStream::mode_reports`);
    /// an automatic allow is committed only while the two are equal.
    mode_reports_handled: u64,
    /// A permission mode edit the harness did not confirm (its switch
    /// failed, e.g. timed out): it may still take effect, so automatic allows
    /// stay blocked until the harness reports the mode it asked for or an
    /// edit applies.
    held_mode_edit: Option<super::index::ModeEditPending>,
    /// Automatic authority is withdrawn for this connection (this actor's
    /// open). It is granted once, at open or reopen, from the row's mode,
    /// which only fleet raises; any downgrade, report below full access, or
    /// failed, unsupported or deferred switch withdraws it, and only the
    /// next restart or reopen grants it again.
    automatic_withdrawn: bool,
    /// Full access is wanted but this connection has no automatic authority
    /// (fleet set it again, or the harness withdrew it mid-connection): the
    /// agent is restarted before its next turn when nothing blocks that.
    full_access_restart: bool,
    plugins_indeterminate: bool,
    /// The harness install changed under this process; said once.
    install_warned: bool,
    /// The turn being started is a person's plain send: check the install.
    install_check: bool,
    /// The last turn with the lines about lost jobs, the lines, and the writes that mark them.
    lost_jobs: Option<(TurnId, String, Vec<WriteCmd>)>,
    /// The harness's own withdrawal (`HarnessEvent::AutomaticWithdrawn`, or
    /// `automatic_withdrawal`) was handled; it is handled once.
    harness_withdrawal_seen: bool,
    /// A fault found while handling events (e.g. a permission escalation):
    /// the session is stopped as soon as the current step returns.
    fault: Option<String>,
    /// Why the session ends `Failed`, once the fault is being acted on.
    failed: Option<String>,
    closing: Option<Closing>,
    /// The close in progress is a tree stop reaching this descendant.
    closing_ancestor: bool,
    /// A turn ended while the close was in progress.
    cut_turn: bool,
    /// The end of a turn that the agent started itself, until the hooks know it.
    own_end: Option<super::hooks::Answer>,
    /// The answer of the running turn, handed to the hooks when it ends:
    /// the plan it proposed, else its last non-empty assistant message.
    final_message: Option<ItemId>,
    /// The running turn hit a usage or rate limit (a `rate_limited` error
    /// notice): when it resets (Unix seconds), if the harness said.
    limit_hit: Option<LimitHit>,
    retry_hint: Option<u16>,
    capacity_hint: Option<TurnId>,
    last_usage_stop_at: Option<Timestamp>,
    usage_turn_started: Option<(TurnId, std::time::Instant)>,
    /// `final_message` is a proposed plan: a later message does not replace
    /// it (a delegate in plan mode reports the plan).
    final_is_plan: bool,
    /// Plans the running turn proposed: known (pending, on the row) at once,
    /// published right after the turn's end, so an older client that drops
    /// what a turn waited on when it ends keeps them.
    deferred_offers: Vec<ApprovalRequest>,
    /// The turn implementing a plan, until it shows progress or ends: one
    /// the harness refuses after accepting it into its queue (Codex answers
    /// `turn/start` later) puts plan mode back and offers the plan again.
    implementing: Option<Box<Implementing>>,
    /// The tool call of the running turn's native wait, while it runs (see
    /// [`Live::native_wait`]).
    native_wait: Option<ItemId>,
    /// The user messages the running turn's harness echoed so far (each is
    /// told to the hooks once).
    echoed: Vec<ItemId>,
    /// Plans an ending session keeps (see `on_exited`): they stay in the live
    /// list until the actor is gone, whatever else is settled meanwhile.
    kept_on_exit: Vec<RequestId>,
    /// The latest error notice kept as a transcript item, while nothing has
    /// followed it: a turn that then fails with the same words takes the item
    /// over (see [`Self::record_turn_end`]) instead of adding a second row
    /// saying the same thing, and a repeat of it is not kept again.
    last_error: Option<KeptError>,
    /// Which usage window is at which threshold, for the banners' marks.
    usage: UsageWatch,
    /// The banners the account quota raised (no harness notice since), with
    /// the `as_of` of the reading that set each: cleared when the session's
    /// quota no longer speaks for its window.
    quota_banners: HashMap<CompactString, QuotaBanner>,
    /// The last known account of the session's quota, kept apart from its
    /// readings: a known switch clears the old account's banners even before
    /// the new one is read (see [`Actor::follow_quota_account`]).
    quota_account: Option<QuotaAccount>,
    close_reply: Option<(Reply<()>, Option<UsageMark>)>,
    endpoint_change: Option<Box<EndpointCmd>>,
    startup: Option<Box<Startup>>,
    finished: bool,
    /// Item versions not yet written to the store.
    pending: PendingItems,
    /// First-appearance positions of the items seen so far.
    orders: ItemOrders,
    /// Highest event `seq` recorded on the session row.
    persisted_seq: u64,
    /// How long a pending item may wait (zero = write through).
    flush_interval: Duration,
}

struct BackgroundGrace {
    at: Instant,
    tokens: Vec<Option<ItemId>>,
    notified: bool,
}

impl BackgroundGrace {
    fn matches(&self, tasks: &[BackgroundTask]) -> bool {
        let tasks: Vec<_> = tasks.iter().map(|task| task.token).collect();
        tasks.len() == self.tokens.len()
            && self.tokens.iter().all(|token| {
                self.tokens.iter().filter(|other| *other == token).count()
                    == tasks.iter().filter(|other| *other == token).count()
            })
    }
}

struct ModelChoiceRetry {
    at: Instant,
    update: ChoiceUpdate,
}

enum ChoiceUpdate {
    Confirm {
        intent: ModelChoiceCandidate,
        running: ModelHold,
        at_open: bool,
    },
    Settle {
        attempt: Option<ModelChoiceAttempt>,
        hold: ModelHold,
    },
}

struct ModelReportRetry {
    at: Instant,
    revision: u64,
    standing: bool,
    running: Option<CompactString>,
    running_effort: Option<CompactString>,
    reason: Option<String>,
}

impl Actor {
    pub(super) fn new(parts: ActorParts) -> Self {
        let ActorParts {
            env,
            live,
            rx,
            stream,
            route_notices,
            gemini_route_generation,
            emitter,
            caps,
            admitted,
            actor_owner,
            startup,
        } = parts;
        *live.caps.lock() = Some(caps.clone());
        let requires_history_checkpoint =
            super::fork::requires_checkpoint(live.row.lock().harness.kind, &caps);
        let full_access_allowed = live.row.lock().permission_mode == PermissionMode::FullAccess;
        let last_usage_stop_at = live
            .row
            .lock()
            .interrupted
            .as_ref()
            .filter(|record| record.cause == InterruptionCause::UsageLimit)
            .map(|record| record.at);
        let flush_interval = env.deps.config.limits.tuning().item_flush_interval;
        Self {
            reg: Registration {
                env: Arc::clone(&env),
                live: Arc::clone(&live),
                counted_running: false,
            },
            admitted: Some(admitted),
            id: live.id,
            env,
            live,
            rx,
            stream,
            route_notices,
            gemini_route_generation,
            account_run: None,
            emitter,
            caps,
            state: SessionState::Starting,
            pending_copies: false,
            turn: None,
            pending_turn: None,
            held_input: None,
            held_start: None,
            held_text: std::collections::HashMap::new(),
            open_steers: Vec::new(),
            accepted_start: None,
            unheard: None,
            writer: None,
            riders: None,
            refused_input: None,
            unsent: false,
            prior_last_turn: None,
            installed_reservation: actor_owner
                .filter(|owner| owner.reservation.is_some())
                .map(Box::new),
            owned_turn: None,
            provider_turn: None,
            provider_unfenced: false,
            closed_uncharged: None,
            closing_owned_end: None,
            report_steer: None,
            unresolved_report_turn: None,
            acp_mail_receipt: None,
            echoes_owed: Vec::new(),
            recent_sources: std::collections::VecDeque::new(),
            unsourced: std::collections::VecDeque::new(),
            last_input_n: 0,
            queued_compact: None,
            compact_hold: None,
            dispatch_hold: None,
            history_checkpoint: None,
            history_quiet: None,
            history_ends: HashMap::new(),
            owned_history: HashSet::new(),
            opening_marker: startup.opening_marker,
            turnless_history_failed: startup.turnless_history_failed,
            history_settlement_failed: false,
            history_exit_proof_failed: false,
            requires_history_checkpoint,
            close_started: None,
            history_failed: false,
            compaction_exit_received: false,
            history_items_lost: false,
            native_write_inflight: false,
            buffered_history: None,
            buffered_history_checkpoint: false,
            handoff_run: None,
            background_followup: false,
            background_grace: None,
            reclaiming: false,
            pending_restart_continuation: None,
            restart_turn: None,
            restart_marker: Change::Keep,
            shutdown_interruption: None,
            stop_accepted: None,
            interruption_binding: Change::Keep,
            settings_deferred: None,
            model_check_pending: false,
            open_model_reconciled: false,
            model_choice_retry: None,
            model_report_retry: None,
            model_timeout_poll: None,
            approvals: Vec::new(),
            open_questions: Vec::new(),
            prompt_marks: super::prompt_marks::PromptMarks::default(),
            new_names: Vec::new(),
            failed_names: Vec::new(),
            name_retry: None,
            name_retry_due: None,
            names_in_flight: None,
            full_access_allowed,
            mode_reports_handled: 0,
            held_mode_edit: None,
            // Granted only to a session opened in full access.
            automatic_withdrawn: !full_access_allowed,
            full_access_restart: false,
            plugins_indeterminate: false,
            install_warned: false,
            install_check: false,
            lost_jobs: None,
            harness_withdrawal_seen: false,
            approval_mode: None,
            interrupted_turn: None,
            accepted_interrupt: None,
            interrupt_retry: None,
            activity_stamped: 0,
            fault: None,
            failed: None,
            closing: None,
            closing_ancestor: false,
            cut_turn: false,
            own_end: None,
            final_message: None,
            limit_hit: None,
            retry_hint: None,
            capacity_hint: None,
            last_usage_stop_at,
            usage_turn_started: None,
            final_is_plan: false,
            deferred_offers: Vec::new(),
            implementing: None,
            native_wait: None,
            echoed: Vec::new(),
            kept_on_exit: Vec::new(),
            last_error: None,
            usage: UsageWatch::default(),
            quota_banners: HashMap::new(),
            quota_account: None,
            close_reply: None,
            endpoint_change: None,
            startup: Some(Box::new(startup)),
            finished: false,
            pending: PendingItems::default(),
            orders: ItemOrders::default(),
            persisted_seq: 0,
            flush_interval,
        }
    }

    /// Runs the actor to completion.
    ///
    /// **Why `Box<Self>` and the `Box::pin`s below.** This future is a task of
    /// its own for every live session, so its size is a per-session cost: an
    /// `async fn` is as big as the largest set of locals alive across any one
    /// of its awaits, nested futures included. Held by value the actor (880
    /// bytes) was in that set twice and the cold paths (`begin`, a command,
    /// the exit, a fault) were inlined at 2-4.7 KiB each, so the task cell was
    /// 6.6 KiB for a session that was idle. The rare paths are boxed, so
    /// each costs one allocation per use and only while it runs, and the
    /// event path stays inline (no allocation per event).
    pub(super) async fn run(mut self: Box<Self>) {
        Box::pin(self.begin()).await;
        while !self.finished {
            // Also after a refused close.
            self.tell_own_end(self.closing.is_none());
            // Questions are asked and settled on many paths; recount before
            // each message (so also after `begin`, a fault stop and a queued
            // compaction), and publish the row only when the set moved. The
            // exit zeroes the count itself: no recount runs after it.
            self.sync_open_questions().await;
            if let Some(reason) = self.fault.take() {
                Box::pin(self.stop_faulted(reason)).await;
                continue;
            }
            if self.closing.is_none()
                && let Some(completed) = self.held_input_end()
                && (!completed || !self.env.is_closing() && !self.compact_due())
            {
                Box::pin(self.start_held_input(completed)).await;
                continue;
            }
            if self.compact_due() {
                Box::pin(self.start_queued_compact()).await;
                continue;
            }
            let exit_deadline = self.closing.as_ref().and_then(|c| c.deadline);
            let flush_deadline = self.pending.deadline();
            let name_retry = self.name_retry.map(|(at, _)| at);
            let grace_at = self.background_grace.as_ref().map(|grace| grace.at);
            tokio::select! {
                biased;
                () = sleep_until_opt(grace_at), if self.live.phase() == Phase::Idle => {
                    self.reclaiming = true;
                    let (reply, _unused) = oneshot::channel();
                    let stop = self.close(CloseMode::Stop, ClosePolicy::Force, reply, None, None);
                    Box::pin(stop).await;
                    self.reclaiming = false;
                    if let Some(grace) = &mut self.background_grace {
                        grace.at = Instant::now() + Duration::from_secs(1);
                    }
                }
                () = sleep_until_opt(self.model_report_retry.as_ref().map(|retry| retry.at)) => {
                    if let Some(retry) = self.model_report_retry.take()
                        && self.stream.current_model_revision(retry.revision)
                    {
                        Box::pin(self.on_model_fault(*retry)).await;
                    }
                }
                cmd = self.rx.recv() => match cmd {
                    Some(cmd) => Box::pin(self.on_command(cmd)).await,
                    None => Box::pin(self.on_exited(Some("command channel closed".into()), false)).await,
                },
                notice = next_route_notice(&mut self.route_notices) => match notice {
                    Some(RouteEvent::Transition(change)) => Box::pin(self.account_transition(change)).await,
                    Some(RouteEvent::Notice(notice)) => Box::pin(self.on_notice(notice)).await,
                    None => self.route_notices = None,
                },
                event = self.stream.recv() => match event {
                    Some(event) => self.on_events(event, &mut None).await,
                    None => Box::pin(self.on_exited(Some("event stream closed".into()), false)).await,
                },
                () = sleep_until_opt(self.model_choice_retry.as_ref().map(|retry| retry.at)) => {
                    if let Some(retry) = self.model_choice_retry.take() {
                        let _ = Box::pin(self.save_choice_update(retry.update)).await;
                    }
                }
                () = sleep_until_opt(self.model_timeout_poll) => Box::pin(self.poll_model_timeout()).await,
                () = sleep_until_opt(flush_deadline) => self.flush_items_timed().await,
                () = sleep_until_opt(name_retry) => self.retry_names(),
                failed = names_done(&mut self.names_in_flight) => self.on_names_written(failed),
                () = sleep_until_opt(exit_deadline) => {
                    tracing::warn!(session = %self.id, "harness did not report exit after close");
                    let gone = Box::pin(self.program_is_gone()).await;
                    let error = (!gone).then(|| "harness did not confirm exit after close".into());
                    Box::pin(self.finish_exit(error, gone, !gone)).await;
                }
            }
        }
        #[cfg(test)]
        self.env.before_actor_mailbox_close.pause(self.id).await;
        self.rx.close();
        #[cfg(test)]
        self.env.after_actor_mailbox_close.pause(self.id).await;
        Box::pin(self.finish_teardown()).await;
    }

    /// The report of an end can be lost. The end of the program is proof too.
    async fn program_is_gone(&self) -> bool {
        let pid = self.live.handle.os_pid();
        let Some(program) = pid.and_then(|pid| self.live.bound_harness_process(pid)) else {
            return false;
        };
        crate::broker::look_at_process(program.pid, program.start_time).await
            == fleet_proc::ProcessLook::Gone
    }

    async fn finish_teardown(&mut self) {
        self.finish_acp_mail(true);
        Box::pin(self.finish_held_input(false, None)).await;
        // Dropping the receiver stops the naming task before its next write
        // (a write it already started may still commit).
        let names_in_flight = self.names_in_flight.take().is_some();
        let unwritten = self.new_names.len() + self.failed_names.len();
        if unwritten != 0 || names_in_flight {
            tracing::warn!(
                session = %self.id,
                turns = unwritten,
                retry_in_flight = names_in_flight,
                "turn names were not written before the session ended"
            );
        }
        if self.endpoint_change.is_some()
            && let Some(admitted) = self.admitted.as_mut()
        {
            admitted.release_routes();
        }
        let managed_reaped = self.reap_managed_stdio().await;
        if !managed_reaped {
            self.env.unconfirmed_managed_stdio.lock().insert(self.id);
        }
        let endpoint_result = if let Some(command) = self.endpoint_change.take() {
            Some(Box::pin(self.finish_endpoint_change(*command, managed_reaped)).await)
        } else {
            None
        };
        let mut teardown = Some(self.env.source_uses.invalidate(self.id).await);
        self.end(&mut teardown, managed_reaped).await;
        if let Some((reply, result)) = endpoint_result {
            let _ = reply.send(result);
        }
    }

    /// `Starting` → `Idle`, then the first turn if there is one.
    async fn begin(&mut self) {
        let Some(startup) = self.startup.take() else {
            return;
        };
        let startup = *startup;
        // Rule B of the apply table: a handoff open commits first, the
        // target row with its transition in one batch, before anything else
        // (the open-model report too) writes. If it is not stored, every
        // later row write carries the item, the report waits, and nothing
        // is dispatched.
        #[cfg(feature = "test-support")]
        if startup.handoff.is_some() || startup.existing_acp.is_some() {
            self.env.handoff_commit_pause.pause(self.id).await;
        }
        // An apply commits only with the turn that applied it (a turn a
        // worktree removal cancelled takes its commit with it), and only
        // while that turn's sender keeps reach, checked again before each
        // attempt: a refusal commits nothing (the handoff stays queued).
        let applies = startup.handoff.as_ref().is_some_and(|h| !h.way_back);
        let mut refusal = (applies && startup.first_turn.is_none()).then(|| {
            ServiceError::unavailable(
                "the turn that applied the harness handoff was cancelled; nothing was sent",
            )
        });
        // The initiating request's guard, for an apply and for a way back
        // that a request started (a recovery open without a turn has none).
        let guard = startup
            .first_turn
            .as_ref()
            .and_then(|f| f.guard.clone())
            .filter(|_| startup.handoff.is_some());
        let id = self.id;
        let open_refusal = |error: ServiceError| {
            if let Some(handoff) = &startup.handoff {
                let code = super::handoff::failure_code(&error, handoff.resumed);
                super::ops::preflight_handoff_refusal(id, &error, code)
            } else {
                error.not_sent()
            }
        };
        let mut committed = startup.handoff.is_none() && startup.existing_acp.is_none();
        if refusal.is_none() && !committed {
            for _ in 0..2 {
                // A forced worktree removal asked this session to go away:
                // the apply commits nothing.
                if self.removal_requested() {
                    refusal = Some(super::open::worktree_removed_during_open());
                    break;
                }
                if let Some(guard) = &guard
                    && let Err(e) = self.env.deps.credentials.settled_check(|| guard()).await
                {
                    refusal = Some(e);
                    break;
                }
                // Checked again after the reach check's wait.
                if self.removal_requested() {
                    refusal = Some(super::open::worktree_removed_during_open());
                    break;
                }
                let item = startup
                    .handoff
                    .as_ref()
                    .and_then(|handoff| handoff.item.clone());
                if self
                    .commit_open(
                        item,
                        startup.handoff.as_deref(),
                        startup.existing_acp.as_deref(),
                    )
                    .await
                {
                    committed = true;
                    break;
                }
            }
        }
        if let Some(e) = refusal {
            self.revoke_open_grants();
            let durable = startup
                .handoff
                .as_ref()
                .filter(|_| startup.existing_acp.is_none())
                .map(|h| h.durable.clone());
            let _ = startup
                .ready
                .send(Err(FirstTurnFailed::Error(open_refusal(e))));
            Box::pin(self.fail_closed(durable)).await;
            return;
        }
        if !committed {
            // Fail closed: the batch and its retry failed. No report, no
            // Idle or settings write, nothing dispatched; the actor exits and
            // the stored row stays the old one (parked, `applying`), which
            // recovery handles. The target's tools go before the reply.
            self.revoke_open_grants();
            let durable = startup
                .handoff
                .as_ref()
                .filter(|_| startup.existing_acp.is_none())
                .map(|h| h.durable.clone());
            let message = if startup.handoff.is_some() {
                "committing the harness handoff failed; nothing was sent"
            } else {
                "committing the ACP reopen failed; nothing was sent"
            };
            let _ = startup.ready.send(Err(FirstTurnFailed::Error(open_refusal(
                ServiceError::unavailable(message),
            ))));
            Box::pin(self.fail_closed(durable)).await;
            return;
        }
        if let Some(existing) = &startup.existing_acp {
            existing.committed();
        }
        // Committed: reads show the live (target) row from now on.
        *self.live.provisional.lock() = None;
        if committed
            && !self.open_model_reconciled
            && let Some(report) = self.live.handle.take_open_model_report()
        {
            self.on_event(report).await;
            self.open_model_reconciled = true;
        }
        let needs_model_choice = {
            let row = self.live.row.lock();
            row.model_choice_attempt().is_none() && row.model_hold.is_some()
        };
        if needs_model_choice {
            self.emitter.model_choice_required();
        }
        for notice in startup.notices {
            self.emitter.emit(EventKind::Notice { notice });
        }
        {
            let rolled_back = startup.handoff.is_none();
            let mut row = self.live.row.lock();
            if let Some(state) = row.handoff.as_mut() {
                if rolled_back {
                    state.applying = None;
                }
                if state.applying.is_none() {
                    state.stopped.clear();
                }
            }
            if fleet_core::handoff::is_absent(&row.handoff) {
                row.handoff = None;
            }
        }
        if startup.history_checkpoint {
            let mut events = Vec::new();
            self.stream
                .drain_into(&mut events, super::open::OPENING_EVENT_LIMIT);
            for event in events {
                self.on_event(event).await;
                if self.finished {
                    let error =
                        ServiceError::unavailable("the harness exited during open").not_sent();
                    // The answer goes when this step ends. If the store hangs, the sender reads it
                    // first. The actor stays until the write ends, so a stop of Fleet waits for it.
                    let (_written, wait) = oneshot::channel::<()>();
                    let (ready, answer) = (startup.ready, error.clone());
                    tokio::spawn(async move {
                        let _ = tokio::time::timeout(Duration::from_secs(5), wait).await;
                        let _ = ready.send(Err(FirstTurnFailed::Error(answer)));
                    });
                    // A create restarted its agent. No later step tells its prompt.
                    if let Some(turn) = startup.first_turn.filter(|turn| turn.announce_failure) {
                        let notice = initial_prompt_failed(&error, &turn.preflight_input);
                        let stored = self.emitter.retain_notice(self.env.store(), notice);
                        if let Err(error) = stored.await {
                            tracing::warn!(session = %self.id, %error, "a lost first prompt is not in the chat");
                        }
                    }
                    return;
                }
            }
        }
        if let Some(creation) = startup.creation {
            let (env, id) = (Arc::clone(&self.env), self.id);
            let stopped = ServiceError::conflict("the fork was stopped while it started");
            let refused = tokio::select! {
                biased;
                refused = Box::pin(self.follow_source(creation)) => refused,
                () = env.stop_waits(id) => Some((stopped.clone(), creation.strictest)),
            };
            // Also a stop that came after the last look.
            let stop = env.stop_waits(id).now_or_never().and(creation.source);
            let refused = stop.map(|_| (stopped, creation.strictest)).or(refused);
            if let Some((error, mode)) = refused {
                return Box::pin(self.refuse_fork(error, mode, startup.ready)).await;
            }
            if self.finished {
                return;
            }
        }
        self.transition(SessionState::Idle, None, true).await;
        if startup.history_checkpoint
            && !self.history_failed
            && let Err(error) = self
                .env
                .store()
                .write(WriteCmd::SettleHistory(self.id))
                .await
        {
            self.fail_history_write().await;
            tracing::warn!(session = %self.id, %error, "could not settle opening history");
        }
        // A plan the person had not answered when the session was parked,
        // stopped or the daemon restarted is offered again, as it was;
        // unless the person reopens it with a message, which keeps planning:
        // then the plan is settled once that turn has started, never offered
        // ahead of it (a client following the person's turn sees that turn).
        let person_first = startup
            .first_turn
            .as_ref()
            .is_some_and(|f| matches!(f.provenance, Provenance::Human) && !f.scheduled);
        if !person_first {
            self.reoffer_plan().await;
        }
        // An approved plan an earlier answer recorded is implemented now, by
        // this open; not by the open of a harness handoff,
        // whose first turn is the turn that applied it.
        if startup.handoff.is_none() {
            self.finish_implement().await;
        }
        let first_turn = startup.first_turn;
        if let Some(h) = startup.handoff {
            // The commit (`Idle` above) is written; the transition goes in
            // before the turn's own items.
            let mut h = *h;
            if !committed {
                drop(h.hold.take());
                let _ = startup.ready.send(Err(FirstTurnFailed::Error(
                    ServiceError::unavailable(
                        "committing the harness handoff failed; nothing was sent",
                    )
                    .not_sent(),
                )));
                return;
            }
            if let Some(item) = h.item.take() {
                self.emitter.emit(EventKind::ItemUpserted { item });
            }
            // Committed: a fork now copies the new harness. Free the slot
            // before the first turn, whose guarded model check needs it.
            drop(h.hold.take());
            // Replaces any earlier list, as an empty one too.
            if !h.impacted.is_empty() {
                self.handoff_run().impacted = std::mem::take(&mut h.impacted);
            } else if let Some(run) = self.handoff_run.as_mut() {
                run.impacted.clear();
            }
        }
        // A worktree removal that won after the commit: the first turn is
        // not dispatched; the owed context stays for the next open.
        #[cfg(test)]
        if first_turn.is_some() {
            self.env.before_first_turn_dispatch.pause(self.id).await;
        }
        if first_turn.is_some() && self.removal_requested() {
            let _ = startup.ready.send(Err(FirstTurnFailed::Error(
                super::open::worktree_removed_during_open(),
            )));
            return;
        }
        let first = match first_turn {
            Some(f) => {
                let announce = f.announce_failure;
                let retry = f.clone();
                if let Some(copies) = &retry.initial_copies {
                    copies.dispatched(true);
                }
                let started = self.start_first_turn(f).await;
                if let Some(copies) = &retry.initial_copies
                    && let Err(failed) = &started
                {
                    copies.dispatched(failed.outcome == StartOutcome::Ambiguous);
                }
                let reopen = matches!(
                    &started,
                    Err(StartFailed {
                        error: CallError::Reopen,
                        ..
                    })
                );
                let unsent =
                    matches!(&started, Err(failed) if failed.outcome != StartOutcome::Ambiguous);
                let result = started.map_err(|error| {
                    if retry.retry_busy
                        && error.outcome != StartOutcome::Ambiguous
                        && let CallError::Busy(error) = error.error
                    {
                        return error.unsent(UnsentCause::Busy);
                    }
                    if retry.scheduled
                        || retry.dispatch_fence.is_some()
                        || (announce && self.live.row.lock().parent.is_none())
                    {
                        error.delivery_error(self.id)
                    } else {
                        CallError::from(error).into_service(self.id)
                    }
                });
                if person_first && result.is_ok() {
                    // The person wrote instead of answering: keep planning.
                    self.settle_kept_plan_by_message();
                    self.settle_async_questions(Unanswered::RepliedInChat, None);
                    self.sync_pending_plan().await;
                } else if person_first {
                    // The message did not start: the plan still waits.
                    self.reoffer_plan().await;
                }
                if announce
                    && !reopen
                    && let Err(mut e) = result.clone()
                {
                    // `into_service` above drops the class for a delegate.
                    e.not_sent |= unsent;
                    let notice = initial_prompt_failed(&e, &retry.preflight_input);
                    self.flush_items().await;
                    let stored = self.emitter.retain_notice(self.env.store(), notice.clone());
                    if let Err(error) = stored.await {
                        tracing::warn!(session = %self.id, %error, "a lost first prompt is not in the chat");
                        self.emitter.emit(EventKind::Notice { notice });
                    }
                }
                if reopen {
                    Err(FirstTurnFailed::Reopen(Box::new(retry)))
                } else {
                    result.map_err(FirstTurnFailed::Error)
                }
            }
            None => Ok(()),
        };
        let _ = startup.ready.send(first);
        if startup.creation.is_some_and(|creation| creation.wake)
            && !self.removal_requested()
            && let Some(hooks) = self.env.hooks()
        {
            hooks.may_start_again(self.id);
        }
    }

    /// Lowers a fork whose source is lower now. `Some` = the fork is refused, and its mode.
    async fn follow_source(&mut self, new: Creation) -> Option<(ServiceError, PermissionMode)> {
        let source = new.source?;
        let own = self.live.row.lock().permission_mode;
        let error = self.env.check_fork_mode(source, own).await.err()?;
        let read = self.env.source_mode(source).await;
        let mode = *read.as_ref().unwrap_or(&new.strictest);
        let mode = std::cmp::min_by_key(mode, own, |mode| mode.rank());
        let patch = RowPatch {
            permission_mode: Some(mode),
            ..RowPatch::default()
        };
        let follows = self.edit(&patch, None, None).await.is_ok() && new.history && read.is_ok();
        (!follows).then_some((error, mode))
    }

    /// Ends the agent, also when the caller went away. The row gets `mode`, and none to go back to.
    async fn refuse_fork(
        &mut self,
        mut error: ServiceError,
        mode: PermissionMode,
        ready: oneshot::Sender<Result<(), FirstTurnFailed>>,
    ) {
        self.live.row.lock().set_permission_mode(mode);
        self.live.row.lock().mode_before_plan = None;
        let (id, (reply, ended)) = (self.id, oneshot::channel());
        self.close(CloseMode::Stop, ClosePolicy::Stop, reply, None, None)
            .await;
        if self.closing.is_none() && !self.finished {
            self.failed = Some("the agent could not be stopped".into());
            self.on_exited(None, false).await;
        }
        // The answer to the close comes after this actor ended.
        tokio::spawn(async move {
            if let Ok(Err(why)) = ended.await {
                let why = why.into_service(id).message;
                error.message = format!("{}; session {id} did not stop: {why}", error.message);
            }
            let _ = ready.send(Err(FirstTurnFailed::Error(error)));
        });
    }

    /// Final bookkeeping. Order matters: leave the index, then give the permit
    /// back, then answer whoever waits for the close.
    async fn end(
        &mut self,
        teardown: &mut Option<super::source_use::SourceHold>,
        managed_reaped: bool,
    ) {
        self.reg.release().await;
        drop(self.admitted.take());
        if let Some((reply, usage)) = self.close_reply.take() {
            let handoff_park = self
                .closing
                .as_ref()
                .is_some_and(|c| c.policy == ClosePolicy::Handoff);
            let result = if !managed_reaped {
                Err(managed_stdio_exit_error())
            } else if self.failed.is_some() && handoff_park {
                // Fixed words for a handoff park; the reason goes to the log.
                Err(ServiceError::unavailable(
                    "the old harness did not park for the harness handoff",
                ))
            } else if let Some(reason) = &self.failed {
                Err(ServiceError::unavailable(format!(
                    "session close failed: {reason}"
                )))
            } else if self.history_exit_proof_failed {
                Err(ServiceError::unavailable(
                    "session close: checkpoint exit proof was not saved",
                ))
            } else {
                self.env.supersede_usage_resume(self.id, usage).await;
                Ok(())
            };
            if result.is_ok() {
                drop(self.closing.take());
                drop(teardown.take());
            }
            self.publish_acp_close(result.clone());
            let _ = reply.send(result.map_err(CallError::from));
        }
    }

    async fn reap_managed_stdio(&mut self) -> bool {
        match self
            .admitted
            .as_mut()
            .and_then(|admitted| admitted.managed_stdio.as_mut())
        {
            Some(stdio) => stdio.reap().await,
            None => true,
        }
    }

    fn publish_acp_close(&self, result: ServiceResult<()>) {
        if let Some(close) = self.live.acp_close.lock().as_ref() {
            close.result.send_replace(Some(result));
        }
    }

    fn is_busy(&self) -> bool {
        self.turn.is_some() || self.pending_turn.is_some() || self.state.is_busy()
    }

    fn implicit_hold_receiver(&self, row: &Session) -> bool {
        !self.caps.steer_mid_turn
            && crate::endpoints::is_antigravity(&row.harness)
            && self.env.driver_for(row.harness.kind).is_ok_and(|driver| {
                driver.agents().iter().any(|agent| {
                    agent.antigravity_preset.is_some()
                        && row.harness.agent.as_deref() == Some(agent.id.as_str())
                })
            })
    }

    fn can_receive_held_input(&self, checkpoint: bool) -> bool {
        let plugins = &self.live.plugins;
        if self.finished
            || self.closing.is_some()
            || self.compact_hold.is_some()
            || self.queued_compact.is_some()
            || self.handoff_run.is_some()
            || self.live.mode_edits_pending()
            || self.live.process_held_below_floor()
            || self.full_access_restart
            || self.model_check_pending && !checkpoint
            || self.harness_withdrawal_seen
            || self.live.handle.automatic_withdrawal().is_some()
            || self.live.handle.needs_fresh_process()
            || plugins.is_pending(plugins.desired.load(Ordering::Acquire))
        {
            return false;
        }
        let row = self.live.row.lock();
        !row.hidden
            && row.model_hold.as_ref().is_none_or(|hold| {
                checkpoint && self.model_check_pending && hold.reason == MODEL_CHECK_UNRECORDED
            })
            && row.model_choice_attempt().is_none()
            && row.parent.is_none()
            && row
                .handoff
                .as_ref()
                .is_none_or(|handoff| handoff.pending.is_none() && handoff.applying.is_none())
            && super::settings::Applied::wanted(&row) == *self.live.settings.lock()
    }

    fn started_turn_for_hold(&self) -> Option<TurnId> {
        self.turn.as_ref().map(|turn| turn.id).or_else(|| {
            self.accepted_start
                .map(|(turn, _)| turn)
                .filter(|turn| self.has_turn(*turn))
        })
    }

    fn hold_predecessor(&self, input: &TurnInput) -> Option<TurnId> {
        let turn = self.started_turn_for_hold()?;
        (self.provider_turn.is_none_or(|provider| provider == turn)
            && !self.env.is_closing()
            && self.can_receive_held_input(false)
            && self.live.handle.preflight_turn(input).is_ok())
        .then_some(turn)
    }

    // ---- commands ----------------------------------------------------------

    async fn on_command(&mut self, cmd: Command) {
        if self.closing.is_some() {
            // Closing: nothing but a retry-after-resolve makes sense. (A
            // flush is always fine: it only writes what is already decided.)
            match cmd {
                #[cfg(test)]
                Command::ReadActiveTurn(reply) => {
                    let _ = reply.send(self.turn.as_ref().map(|turn| turn.id));
                }
                Command::Flush { reply, scope } => self.flush_command(reply, scope).await,
                // Nobody reads a link announced while the session is ending.
                Command::LinkChild { .. } | Command::NoteDelegation { .. } => {}
                Command::Notice { reply, .. } => {
                    if let Some(reply) = reply {
                        let _ = reply.send(Err(CallError::Gone));
                    }
                }
                Command::FocusedResponse { reply, .. } => {
                    let _ = reply.send(Err(CallError::Gone));
                }
                Command::StartTurn(c) => {
                    let error = if c.dequeued.is_some() {
                        self.live.undispatched_start_error(true).into()
                    } else {
                        CallError::Gone
                    };
                    let _ = c.reply.send(Err(error));
                }
                Command::Compact(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                Command::Steer(c) => {
                    drop(c.input);
                    let error = CallError::Gone.into_service(self.id).not_sent();
                    let _ = c.reply.send(Err(error.into()));
                }
                Command::ReportSteer(c) => {
                    let _ = c.reply.send(Ok(ReportSteerOutcome::Resolved(
                        steer::Resolution::Released,
                    )));
                }
                Command::Respond(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                Command::Edit(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                Command::Endpoint(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                Command::Interrupt { reply, .. } | Command::ReleaseWaitInstall(reply) => {
                    let _ = reply.send(Err(CallError::Gone));
                }
                Command::Close(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                #[cfg(test)]
                Command::EndReportWait(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
                Command::ExpireWait(command) => {
                    let _ = command.reply.send(Err(CallError::Gone));
                }
                Command::HandoffPark(c) => {
                    let _ = c.reply.send(Err(CallError::Gone));
                }
            }
            return;
        }
        match cmd {
            #[cfg(test)]
            Command::ReadActiveTurn(reply) => {
                let _ = reply.send(self.turn.as_ref().map(|turn| turn.id));
            }
            Command::StartTurn(c) => {
                let StartTurnCmd {
                    send,
                    turn,
                    input,
                    hold_policy,
                    provenance,
                    origin,
                    options,
                    restart_continuation,
                    usage_stop,
                    held_first,
                    scheduled,
                    dequeued,
                    interactive_person,
                    handoff_deferred,
                    guard,
                    commit_check,
                    dispatch_fence,
                    riders,
                    delivery,
                    mail,
                    cancel,
                    reply,
                } = *c;
                if let Some(dequeued) = dequeued {
                    dequeued.store(true, std::sync::atomic::Ordering::Release);
                }
                let result = self
                    .send_turn(
                        turn,
                        input,
                        provenance,
                        options.as_ref(),
                        (
                            restart_continuation,
                            usage_stop,
                            held_first,
                            scheduled,
                            interactive_person,
                            handoff_deferred,
                            origin,
                        ),
                        (
                            guard,
                            TurnAdditions {
                                send,
                                commit_check,
                                riders,
                                delivery,
                                mail,
                                dispatch_fence,
                                followups: Arc::default(),
                            },
                            cancel,
                            hold_policy,
                        ),
                    )
                    .await;
                let _ = reply.send(result);
            }
            Command::Compact(c) => {
                let CompactCmd {
                    turn,
                    instructions,
                    provenance,
                    origin,
                    confirm,
                    guard,
                    reply,
                } = *c;
                let result = self
                    .compact_command(QueuedCompact {
                        turn,
                        instructions,
                        provenance,
                        origin,
                        confirm,
                        guard,
                    })
                    .await;
                let _ = reply.send(result);
            }
            Command::Steer(c) => {
                let refuse = |input, error| {
                    drop(input);
                    Err(error)
                };
                let result = match c.turn {
                    Some(want) if !self.has_turn(want) => {
                        drop(c.input);
                        Err(ServiceError::conflict("that turn is not running").into())
                    }
                    _ if c.explicit => match self.check_steer_available() {
                        Ok(()) => match self.preflight_explicit_steer(&c.input) {
                            Ok(()) => self.steer(c.input, &c.provenance, c.guard).await,
                            Err(error) => refuse(c.input, error),
                        },
                        Err(error) => refuse(c.input, error),
                    },
                    _ => self.steer(c.input, &c.provenance, c.guard).await,
                };
                // A person's steer is them writing into the running turn.
                if result.is_ok() && c.provenance == Provenance::Human {
                    self.settle_async_questions(Unanswered::RepliedInChat, None);
                    self.sync_pending_plan().await;
                }
                let _ = c.reply.send(result);
            }
            Command::ReportSteer(c) => Box::pin(self.submit_report_steer(*c)).await,
            #[cfg(test)]
            Command::EndReportWait(c) => {
                let EndReportWaitCmd { turn, claim, reply } = *c;
                if self.has_turn(turn) && claim() {
                    Box::pin(self.close(
                        CloseMode::Stop,
                        ClosePolicy::ReportDelivery,
                        reply,
                        None,
                        None,
                    ))
                    .await;
                } else {
                    let _ = reply.send(Ok(()));
                }
            }
            Command::Interrupt { reply, ancestor } => {
                let result = self.interrupt(ancestor).await;
                let _ = reply.send(result);
            }
            Command::Edit(c) => {
                let EditCmd {
                    patch,
                    guard,
                    mode_edit,
                    reply,
                } = *c;
                let result = match patch.refuse_at_shutdown(self.env.is_closing()) {
                    Ok(()) => match guard {
                        // The edit waited in the actor's queue: checked now,
                        // until no floor was lowered while the check ran,
                        // right before the patch is applied.
                        Some(guard) => {
                            match self.env.deps.credentials.settled_check(|| guard()).await {
                                Ok(_) => self.edit(&patch, mode_edit, Some(guard)).await,
                                Err(e) => Err(CallError::Rejected(e)),
                            }
                        }
                        None => self.edit(&patch, mode_edit, None).await,
                    },
                    Err(e) => Err(CallError::Rejected(e)),
                };
                #[cfg(test)]
                super::BEFORE_EDIT_REPLY.pause(self.id).await;
                let _ = reply.send(result);
            }
            Command::Endpoint(c) => self.change_endpoint(c).await,
            Command::Flush { reply, scope } => self.flush_command(reply, scope).await,
            Command::LinkChild { child } => self.emitter.emit(EventKind::ChildLinked { child }),
            Command::NoteDelegation { turn } => {
                if let Some(active) = self.turn.as_mut() {
                    active.note_delegation(turn);
                }
            }
            Command::FocusedResponse { text, reply } => {
                // After what the harness already sent (its turn start, the
                // user item): the response belongs in that turn, in order.
                let _ = Box::pin(self.apply_queued_events()).await;
                if let Err(error) = Box::pin(self.flush_items_checked()).await {
                    let _ = reply.send(Err(ServiceError::unavailable(format!(
                        "the daemon could not store the preceding transcript items: {error}. Retry."
                    ))
                    .into()));
                    return;
                }
                if self.history_items_lost {
                    let _ = reply.send(Err(ServiceError::unavailable(
                        "the daemon could not retain the preceding transcript items",
                    )
                    .into()));
                    return;
                }
                let mut item = Item {
                    id: ItemId::new(),
                    turn: self.turn.as_ref().map(|turn| turn.id),
                    native_id: None,
                    parent: None,
                    body: ItemBody::FocusedResponse { text: text.into() },
                    order: None,
                    created_at: None,
                    source: None,
                    hosted_message_id: None,
                };
                scrub::item(&mut item);
                let id = item.id;
                // Stored first, after the items before it; only a stored
                // response is published or answers the turn, so a refused
                // write leaves nothing a retry could duplicate.
                item.order = Some(self.order_of(id).await);
                let written = self
                    .env
                    .store()
                    .write(WriteCmd::UpsertItem {
                        session: self.id,
                        item: item.clone(),
                    })
                    .await;
                let stored = match written {
                    Ok(_) => {
                        if !self.final_is_plan && self.final_message.is_none() {
                            self.final_message = Some(id);
                        }
                        self.emitter.emit(EventKind::ItemUpserted { item });
                        Ok(id)
                    }
                    Err(error) => Err(CallError::Rejected(ServiceError::unavailable(format!(
                        "the focused response could not be stored: {error}; retry"
                    )))),
                };
                let _ = reply.send(stored);
            }
            Command::Notice { notice, reply } => {
                let result = if crate::scheduled::retain_retry_notice(&notice) {
                    self.flush_items().await;
                    self.emitter.retain_notice(self.env.store(), *notice).await
                } else {
                    self.on_notice(*notice).await;
                    Ok(())
                };
                if let Some(reply) = reply {
                    let _ = reply.send(result.map_err(CallError::from));
                }
            }
            Command::Respond(c) => {
                let from = (c.origin, c.source);
                let result = self.respond(c.request, c.decision, from, c.guard).await;
                let _ = c.reply.send(result);
            }
            Command::Close(c) => {
                let CloseCmd {
                    mode,
                    policy,
                    reply,
                    ancestor,
                    tree_stop,
                    accepted,
                    guard,
                } = *c;
                if policy == ClosePolicy::Unused
                    && (self.state != SessionState::Idle
                        || !self.live.idle_without_input()
                        || self.is_busy()
                        || self.held_input.is_some()
                        || self.held_start.is_some()
                        || self.queued_compact.is_some()
                        || self.live.row.lock().last_turn.is_some())
                {
                    let _ = reply.send(Ok(()));
                    return;
                }
                let policy = if let ClosePolicy::RequestPark(origin)
                | ClosePolicy::Restart(origin) = policy
                {
                    if let Err(error) = self
                        .env
                        .check_harness_launch(&self.live.row.lock().harness, origin)
                    {
                        let _ = reply.send(Err(error.into()));
                        return;
                    }
                    if origin == OpenOrigin::Person || matches!(policy, ClosePolicy::Restart(_)) {
                        ClosePolicy::KeepJobs
                    } else {
                        ClosePolicy::IdleOnly
                    }
                } else {
                    policy
                };
                if ancestor {
                    self.closing_ancestor = true;
                    self.emit_ancestor_notice(
                        "ancestor_stopped",
                        "a stop of an ancestor session was requested",
                    );
                }
                self.stop_accepted = accepted;
                self.close(mode, policy, reply, tree_stop.as_deref(), guard.as_ref())
                    .await;
                self.stop_accepted = None;
                if ancestor && !self.finished && self.closing.is_none() {
                    self.closing_ancestor = false;
                }
            }
            Command::ReleaseWaitInstall(reply) => {
                // An open wait holds the session for a newer turn: this release is late.
                let life = self.live.writer_life;
                if self.turn.is_none()
                    && !(self.env.hooks()).is_some_and(|hook| hook.holds_followup(self.id, life))
                    && std::mem::take(&mut self.background_followup)
                    && self.background_grace.is_none()
                {
                    let has_tasks = !self.live.row.lock().background.is_empty();
                    self.live.background.store(has_tasks, Ordering::Release);
                    if !has_tasks {
                        self.env.admission.maybe_victim();
                    }
                }
                let _ = reply.send(Ok(()));
            }
            Command::ExpireWait(command) => {
                Box::pin(self.expire_wait(*command)).await;
            }
            Command::HandoffPark(c) => {
                let HandoffParkCmd {
                    pending,
                    attachments,
                    guard,
                    reply,
                } = *c;
                #[cfg(feature = "test-support")]
                self.env.handoff_park_decide_pause.pause(self.id).await;
                // The decision sees every report the harness already sent
                // (a truncated background report refuses a force). First,
                // so the sender's reach is checked after anything the drain
                // applied; a report that comes in during that check is
                // seen by the close, which drains again before it decides.
                if let Err(refusal) = self.apply_queued_events().await {
                    let _ = reply.send(Err(CallError::Rejected(refusal.not_sent())));
                    return;
                }
                if let Some(reach) = &guard.reach
                    && let Err(e) = self.env.deps.credentials.settled_check(|| reach()).await
                {
                    let _ = reply.send(Err(CallError::Rejected(e.not_sent())));
                    return;
                }
                let current = self
                    .live
                    .row
                    .lock()
                    .handoff
                    .as_ref()
                    .and_then(|h| h.pending.as_ref())
                    .map(|p| p.id);
                if current != Some(pending) {
                    let _ = reply.send(Err(CallError::Busy(
                        ServiceError::conflict("the pending handoff changed").not_sent(),
                    )));
                    return;
                }
                if self.env.handoff_checkpoint_pending(self.id).await {
                    let _ = reply.send(Err(CallError::Reopen));
                    return;
                }
                match self.handoff_reopen(attachments, None) {
                    Ok(Some(_)) => {
                        // Invariant 4: the mark and the stopped list are
                        // stored before the old harness is closed; a failed
                        // write parks nothing.
                        if let Err(refusal) = self.begin_handoff_park() {
                            let _ = reply.send(Err(refusal.into()));
                            return;
                        }
                        let snapshot = self.live.row.lock().clone();
                        let cmd = self.row_write(snapshot);
                        if let Err(e) = self.env.store().write(cmd).await {
                            tracing::warn!(session = %self.id, error = %e, "storing the handoff park mark failed");
                            if let Some(state) = self.live.row.lock().handoff.as_mut() {
                                state.applying = None;
                                state.stopped.clear();
                            }
                            let _ = reply.send(Err(CallError::Rejected(
                                ServiceError::unavailable(
                                    "the harness handoff could not be recorded; nothing was parked",
                                )
                                .not_sent(),
                            )));
                            return;
                        }
                        self.close(
                            CloseMode::Park,
                            ClosePolicy::Handoff,
                            reply,
                            None,
                            Some(&guard),
                        )
                        .await;
                    }
                    Err(refusal) => {
                        let _ = reply.send(Err(refusal));
                    }
                    Ok(None) => {
                        let _ = reply.send(Err(CallError::Rejected(
                            ServiceError::conflict("the pending handoff was cancelled").not_sent(),
                        )));
                    }
                }
            }
        }
    }

    /// Decide and start the park in the actor's command order. The endpoint
    /// label stays unchanged until the harness is gone; sends and other
    /// edits now see Closing and must resolve the final row again.
    async fn change_endpoint(&mut self, command: Box<EndpointCmd>) {
        let mut row = self.live.row.lock().clone();
        if let Err(error) = self.env.check_harness_launch(&row.harness, command.origin) {
            let _ = command.reply.send(Err(error.into()));
            return;
        }
        if let Err(error) = super::endpoint::authorize_endpoint_change(
            &self.env,
            &row,
            command.endpoint,
            command.origin == OpenOrigin::Person,
        ) {
            let _ = command.reply.send(Err(CallError::Rejected(error)));
            return;
        }
        if row.endpoint == command.endpoint {
            // The same route: only the choice may be new (an explicit native
            // one, or a profile picked again on a row from before the
            // field), and it changes nothing the harness runs.
            let choice = Some(command.endpoint.is_none());
            if row.native_sign_in != choice {
                row.native_sign_in = choice;
                if let Err(error) = self
                    .env
                    .commit_endpoint_choice(
                        &row,
                        Some(&self.live),
                        WriteCmd::UpsertSession(row.clone()),
                    )
                    .await
                {
                    let _ = command.reply.send(Err(CallError::Rejected(error)));
                    return;
                }
                self.env
                    .bus()
                    .publish(EventBody::SessionUpserted(row.clone()));
            }
            let _ = command.reply.send(Ok(row));
            return;
        }
        let refusal = if self.state != SessionState::Idle || self.is_busy() {
            Some(ServiceError::conflict(
                "session has a turn in flight; wait until it is idle",
            ))
        } else if !self.approvals.is_empty() || row.pending_plan.is_some() {
            Some(ServiceError::conflict(
                "session has pending approvals; resolve them first",
            ))
        } else if !self.live.resumable.load(Ordering::Relaxed) {
            Some(ServiceError::unsupported(
                "session cannot resume its conversation after changing authentication",
            ))
        } else if self.live.background.load(Ordering::Relaxed) || !self.live.handle.parkable() {
            Some(ServiceError::conflict(
                "session has background work or cannot be parked right now",
            ))
        } else {
            None
        };
        if let Some(e) = refusal {
            let _ = command.reply.send(Err(e.into()));
            return;
        }
        if let Err(e) = self.env.validate_endpoint(&row, command.endpoint).await {
            let _ = command.reply.send(Err(e.into()));
            return;
        }
        self.endpoint_change = Some(command);
        let (reply, mut result) = oneshot::channel();
        self.close(CloseMode::Park, ClosePolicy::KeepJobs, reply, None, None)
            .await;
        if self.closing.is_none() && !self.finished {
            // A close failure leaves the old live process and row intact.
            if let Some(command) = self.endpoint_change.take() {
                let error = match result.try_recv() {
                    Ok(Err(error)) => error,
                    _ => ServiceError::conflict(
                        "session could not be parked; authentication is unchanged",
                    )
                    .into(),
                };
                let _ = command.reply.send(Err(error));
            }
        }
    }

    /// Still owns the live index slot, so no resume/cold edit can race the
    /// durable write. A failed write keeps the old endpoint on the row.
    /// Reserve the reset sequences with the new endpoint before publishing.
    async fn finish_endpoint_change(
        &mut self,
        command: EndpointCmd,
        managed_reaped: bool,
    ) -> (Reply<Session>, Result<Session, CallError>) {
        if !managed_reaped {
            return (command.reply, Err(managed_stdio_exit_error().into()));
        }
        let mut row = self.live.row.lock().clone();
        let result = if let Some(error) = command.failure {
            Err(ServiceError::unavailable(format!(
                "session could not close for authentication switch: {error}; authentication is unchanged"
            )).into())
        } else if row.state != SessionState::Parked {
            Err(
                ServiceError::conflict("session failed while parking; authentication is unchanged")
                    .into(),
            )
        } else {
            row.endpoint = command.endpoint;
            row.native_sign_in = Some(command.endpoint.is_none());
            let windows = self.usage.raised_windows();
            let upsert = WriteCmd::UpsertSession(row.clone());
            let write = if windows.is_empty() {
                upsert
            } else {
                WriteCmd::Batch(vec![
                    upsert,
                    WriteCmd::SetSessionEventSeq {
                        session: self.id,
                        seq: self.emitter.seq() + windows.len() as u64,
                    },
                ])
            };
            match self
                .env
                .commit_endpoint_choice(&row, Some(&self.live), write)
                .await
            {
                Ok(()) => {
                    self.emit_usage_resets(windows);
                    self.env
                        .bus()
                        .publish(EventBody::SessionUpserted(row.clone()));
                    Ok(row)
                }
                Err(e) => Err(CallError::Rejected(e)),
            }
        };
        (command.reply, result)
    }

    /// Tells the subscribers why this (descendant) session is being ended.
    fn emit_ancestor_notice(&mut self, code: &str, message: &str) {
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Info,
                code: code.into(),
                message: message.into(),
                limit: None,
                compaction: None,
            },
        });
    }

    /// `Command::Flush`: write what is pending, wait for the commit.
    async fn flush_command(&mut self, reply: Reply<u64>, scope: FlushScope) {
        self.drain_route_notices(false).await;
        if !self.flush_account_transition().await {
            let _ = reply.send(Err(
                ServiceError::internal("account history commit failed").into()
            ));
            return;
        }
        if matches!(scope, FlushScope::Accounts) {
            // Not a full snapshot floor; the transcript caller discards it.
            let _ = reply.send(Ok(0));
            return;
        }
        let items = self.pending.take();
        let result = self.write_history_items(items).await;
        let _ = reply.send(match result {
            Ok(()) => Ok(self.emitter.seq()),
            Err(e) => Err(CallError::Rejected(e.into())),
        });
    }

    /// `Command::Edit`: the actor is the only writer of the live row.
    ///
    /// A new permission mode reaches the live harness at once, even while a
    /// turn runs (see `sessions::settings`), and before anything is written:
    /// a switch that fails is answered as an error with nothing stored, so
    /// the row never claims a mode the harness does not enforce. One the
    /// harness cannot take in place (`Unsupported`, e.g. full access on a
    /// session not launched in it) is stored and waits for the restart
    /// `settle_settings` asks for before the next turn.
    async fn edit(
        &mut self,
        patch: &RowPatch,
        mode_edit: Option<super::index::ModeEditPending>,
        guard: Option<crate::reach::SendGuard>,
    ) -> Result<Session, CallError> {
        {
            let row = self.live.row.lock();
            patch.check_settings(&row, self.live.background_truncated.load(Ordering::Acquire))?;
        }
        let model_edit = !(patch.model.is_keep() && patch.reasoning_effort.is_keep());
        let mut adjusted: Option<RowPatch> = None;
        // Daemon change for the model guard (PR #173): during a model fault,
        // the person's effort and model choice go to the harness now, in one
        // call, even when they equal the row, as only the person's choice
        // ends the fault; an agent's edit of them is refused then. The fault
        // is asked of the harness, not read from an event that may not have
        // arrived yet.
        if model_edit {
            let held = self.model_check_pending || self.live.row.lock().model_hold.is_some();
            let handle = Arc::clone(&self.live.handle);
            let fault = held
                || self
                    .drive(async move { handle.model_fault().await }, CALL_TIMEOUT)
                    .await
                    .map_err(CallError::from)?;
            if fault {
                let (effort, model) = super::settings::fault_edit(
                    patch.by_person,
                    &patch.model,
                    &patch.reasoning_effort,
                )
                .map_err(|e| CallError::Rejected(ServiceError::conflict(e)))?;
                if model.is_some() || effort.is_some() {
                    adjusted = Some(Box::pin(self.choose_model(patch)).await?);
                }
            }
            // This step can wait. Compared again before the edit has any effect.
            if let Some(guard) = guard {
                self.env.deps.credentials.settled_check(|| guard()).await?;
            }
        }
        let unadjusted = adjusted.is_none();
        let patch = adjusted.as_ref().unwrap_or(patch);
        let recorded = recorded_attempt(&self.live.row.lock());
        self.approval_mode = patch.permission_mode;
        if patch
            .permission_mode
            .is_some_and(|mode| mode != PermissionMode::FullAccess)
        {
            // A downgrade withdraws automatic authority before anything else.
            self.automatic_withdrawn = true;
            self.live.jobs_revoked.store(true, Ordering::Release);
            self.env.jobs.revoke(self.id);
            self.env.jobs.stop(self.id).await;
        }
        let deferred_mode = match patch.permission_mode {
            Some(mode) if mode != self.live.settings.lock().mode => {
                let edit = mode_edit.as_ref().and_then(|pending| pending.edit);
                match self.switch_mode_for(mode, edit).await {
                    Ok(()) => None,
                    Err(HarnessError::Unsupported(_)) => {
                        self.automatic_withdrawn = true;
                        Some(mode)
                    }
                    Err(e) => {
                        self.automatic_withdrawn = true;
                        self.approval_mode = None;
                        // The downgrade was rejected: the row keeps full
                        // access, but this connection's automatic authority
                        // is gone. Say so, and restart before the next turn.
                        if self.live.row.lock().permission_mode == PermissionMode::FullAccess {
                            self.full_access_withdrawn_mid_connection();
                        }
                        // Not confirmed, but it may still take effect: no
                        // automatic allow until the harness reports a mode.
                        if mode_edit.is_some() {
                            self.held_mode_edit = mode_edit;
                        }
                        return Err(e.into());
                    }
                }
            }
            _ => None,
        };
        // Full access set while automatic authority is withdrawn (by fleet
        // or by the harness): the agent may run it now, but automatic allows
        // come back only from the restart before the next turn
        // (`settle_mode`); the person is told.
        let automatic_waits =
            patch.permission_mode == Some(PermissionMode::FullAccess) && self.automatic_withdrawn;
        if automatic_waits {
            self.full_access_restart = true;
        }
        #[cfg(test)]
        super::BEFORE_RESTORE_APPLY.pause(self.id).await;
        let (snapshot, changes_model_settings, previous_handoff) = {
            let mut guard = self.live.row.lock();
            let truncated = self.live.background_truncated.load(Ordering::Acquire);
            patch.check_settings(&guard, truncated)?;
            patch.check_live_focus(
                &guard,
                self.env.deps.config.delegation,
                self.live.fleet_tools,
            )?;
            let before = guard.permission_mode;
            let previous_handoff = guard.handoff.clone();
            let previous_pinned = guard.pinned;
            let changes_model_settings = unadjusted
                && ((!patch.model.is_keep() && patch.model.value() != guard.model.as_ref())
                    || (!patch.reasoning_effort.is_keep()
                        && patch.reasoning_effort.value() != guard.reasoning_effort.as_ref()));
            let previous_pair = changes_model_settings
                .then(|| (guard.model.clone(), guard.reasoning_effort.clone()));
            patch.begin_restore()?;
            if !patch.apply(&mut guard) {
                self.approval_mode = None;
                let row = guard.clone();
                drop(guard);
                // The row did not change, but a mode that waits for a
                // restart is still said, as on the path below.
                if let Some(mode) =
                    deferred_mode.or(automatic_waits.then_some(PermissionMode::FullAccess))
                {
                    self.mode_deferred(mode);
                }
                return Ok(row);
            }
            let snapshot = guard.clone();
            if let Some(previous_pair) = previous_pair {
                (guard.model, guard.reasoning_effort) = previous_pair;
            }
            // Like the model settings, a pin reaches the shared live row only
            // once it is stored: a listing never shows a pin the store has
            // not kept, and a refused write leaves nothing to undo.
            guard.pinned = previous_pinned;
            self.env.mode_changed(&self.live, before, &guard);
            (snapshot, changes_model_settings, previous_handoff)
        };
        // This is the requested row mode, including a mode that only takes
        // effect after a restart. Lower the process floor before persisting it.
        self.live.sync_process_floor();
        // Applied: automatic allows may be proposed again (below too).
        drop(mode_edit);
        self.held_mode_edit = None;
        // The person's mode change drops an approved plan's record (see
        // `RowPatch::apply`): that attempt ends without an implementation.
        if let Some(attempt) = recorded
            && recorded_attempt(&self.live.row.lock()).is_none()
        {
            self.end_attempt(attempt, AttemptOutcome::OfferedAgain);
        }
        // Durable: a listing right after the reply must see the change.
        let stored: crate::ServiceResult<()> = self
            .env
            .store()
            .write(WriteCmd::UpsertSession(snapshot.clone()))
            .await
            .map(|_| ())
            .map_err(Into::into);
        #[cfg(feature = "test-support")]
        let stored = if patch.handoff.is_some()
            && self
                .env
                .fail_handoff_edit
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            Err(ServiceError::unavailable(
                "injected handoff edit write failure",
            ))
        } else {
            stored
        };
        self.approval_mode = None;
        if let Err(e) = stored {
            // A handoff edit the store refused never stays live: a later
            // send must not apply a handoff the caller was told failed.
            if patch.handoff.is_some() {
                self.live.row.lock().handoff = previous_handoff;
            }
            return Err(CallError::Rejected(e));
        }
        self.live.row.lock().pinned = snapshot.pinned;
        if changes_model_settings {
            let mut row = self.live.row.lock();
            row.model.clone_from(&snapshot.model);
            row.reasoning_effort.clone_from(&snapshot.reasoning_effort);
            self.stream.advance_model_revision();
        }
        self.env
            .bus()
            .publish(EventBody::SessionUpserted(snapshot.clone()));
        // No sweep of open requests: a row that changes to full access has
        // its automatic authority withdrawn for this connection.
        if let Some(mode) = deferred_mode.or(automatic_waits.then_some(PermissionMode::FullAccess))
        {
            self.mode_deferred(mode);
        }
        Ok(snapshot)
    }

    /// Says that `mode` waits for a restart of the agent, and whether one
    /// can happen.
    fn mode_deferred(&mut self, mode: PermissionMode) {
        let message = match self.restart_blocker() {
            None => format!(
                "switching to {} restarts the agent before its next turn",
                mode_name(mode)
            ),
            Some(blocker) => format!(
                "switching to {} needs a restart of the agent, which {blocker}; it applies when the session next restarts",
                mode_name(mode)
            ),
        };
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Info,
                code: "permission_mode_deferred".into(),
                message,
                limit: None,
                compaction: None,
            },
        });
    }

    /// Tells the harness to use `mode` and records it as what runs. A
    /// harness that later finds it could not (Claude refusing the control
    /// request) reports the mode it is really in (`on_permission_mode`).
    async fn switch_mode(&mut self, mode: PermissionMode) -> Result<(), HarnessError> {
        self.switch_mode_for(mode, None).await
    }

    /// [`Self::switch_mode`] for the mode edit `edit` registered with the
    /// harness (see `Live::mode_edit_pending`).
    async fn switch_mode_for(
        &mut self,
        mode: PermissionMode,
        edit: Option<fleet_harness::ModeEditId>,
    ) -> Result<(), HarnessError> {
        let handle = Arc::clone(&self.live.handle);
        self.drive(
            async move { handle.set_permission_mode_for(mode, edit).await },
            CALL_TIMEOUT,
        )
        .await?;
        self.live.set_applied_mode(mode);
        Ok(())
    }

    fn scheduled_close_before_dispatch(&self) -> CallError {
        if self.env.is_closing() {
            return ServiceError::shutting_down().into();
        }
        let error = ServiceError::from(HarnessError::Closed).not_sent();
        let row = self.live.row.lock();
        if row.harness.kind == HarnessKind::Acp && self.caps.resume && row.native.id.is_some() {
            error.unsent(UnsentCause::ParkBeforeDispatch).into()
        } else {
            error.into()
        }
    }

    /// Select delivery and check its predicate while no other command can run.
    async fn send_turn(
        &mut self,
        turn: TurnId,
        input: TurnInput,
        provenance: Provenance,
        options: Option<&fleet_protocol::request::SendOptions>,
        (
            restart_continuation,
            usage_stop,
            held_first,
            scheduled,
            interactive_person,
            handoff_deferred,
            origin,
        ): (
            Option<Timestamp>,
            Option<super::UsageStopGuard>,
            bool,
            bool,
            bool,
            bool,
            OpenOrigin,
        ),
        (guard, mut additions, cancel, hold_policy): (
            Option<crate::reach::SendGuard>,
            TurnAdditions,
            tokio_util::sync::CancellationToken,
            HoldPolicy,
        ),
    ) -> Result<StartTurnOutcome, CallError> {
        let hands_off = super::handoff::may_hand_off(
            &provenance,
            options.is_some_and(|o| o.if_state.is_some()),
            restart_continuation.is_some() || usage_stop.is_some() || held_first,
            scheduled,
        );
        let (hidden, top_level, mut actual, may_hold) = {
            let row = self.live.row.lock();
            if let Some(guard) = usage_stop {
                guard.check(&row)?;
            }
            (
                row.hidden,
                row.parent.is_none(),
                fleet_protocol::SessionStateKind::from(&row.state),
                match hold_policy {
                    HoldPolicy::Never => false,
                    _ if !self.is_busy() || row.parent.is_some() => false,
                    HoldPolicy::ImplicitAntigravity => self.implicit_hold_receiver(&row),
                    HoldPolicy::NextTurn => true,
                },
            )
        };
        // Accepted by the harness, but TurnStarted has not arrived yet.
        if actual == fleet_protocol::SessionStateKind::Idle && self.is_busy() {
            actual = fleet_protocol::SessionStateKind::Running;
        }
        // A scheduled send that does not steer waits out a running turn (the
        // caller retries `Busy`), then checks its predicate against the state
        // it is delivered in.
        if scheduled && self.is_busy() && !options.is_some_and(|o| o.steer) {
            return Err(CallError::Busy(self.busy_send()));
        }
        if may_hold
            && let Some(options) = options
            && options.if_state.as_ref().is_none_or(|states| {
                states.contains(&fleet_protocol::SessionStateKind::Idle)
                    && (hold_policy == HoldPolicy::NextTurn
                        || actual == fleet_protocol::SessionStateKind::Running)
            })
            && !hidden
            && !self.charged_input_unknown()
            && !cancel.is_cancelled()
        {
            let sender = held_input::Sender {
                provenance,
                guard,
                interactive_person,
                origin,
            };
            if self.hold_input(turn, input, options, sender) {
                return Ok(StartTurnOutcome::Held(turn));
            }
            super::ops::check_state(self.id, actual, Some(options))
                .map_err(ServiceError::not_sent)?;
            return Err(CallError::Busy(self.busy_send()));
        }
        let continuation = options.is_some() && additions.dispatch_fence.is_some();
        let steering = !continuation && self.is_busy() && options.is_some_and(|o| o.steer);
        // A scheduled steer that cannot run waits before checking its predicate.
        if scheduled && steering && !self.caps.steer_mid_turn {
            return Err(self.busy_send().unsent(UnsentCause::Busy).into());
        }
        super::ops::check_state(self.id, actual, options).map_err(ServiceError::not_sent)?;
        if hidden {
            return Err(super::tabs::hidden_conflict(self.id).not_sent().into());
        }
        if self.charged_input_unknown() {
            return Err(CallError::Busy(self.busy_send()));
        }
        if self.is_busy() && !steering {
            return Err(CallError::Busy(self.busy_send()));
        }
        // Only the raw compact-command refusal precedes steering capability.
        // Keep the result pending so attachment and compaction errors retain
        // their existing precedence.
        let compact_preflight = if steering && !scheduled {
            self.live
                .handle
                .preflight_compact_command(&input)
                .map_err(CallError::from)
        } else {
            Ok(())
        };
        if compact_preflight.is_ok() && steering && !self.caps.steer_mid_turn {
            return Err(
                ServiceError::unsupported("harness cannot steer a running turn")
                    .with_unsupported_feature("steer_mid_turn")
                    .not_sent()
                    .into(),
            );
        }
        // A pending harness handoff: the caller parks this harness and the
        // open that follows applies it (nothing is sent here).
        let capacity_retry =
            matches!(&additions.dispatch_fence, Some(fence) if fence.capacity.is_some());
        let handoff_pending = hands_off
            && !capacity_retry
            && !steering
            && self
                .live
                .row
                .lock()
                .handoff
                .as_ref()
                .is_some_and(|state| state.pending.is_some());
        let handoff_deferred = handoff_pending
            && (handoff_deferred || self.env.handoff_checkpoint_pending(self.id).await);
        if handoff_pending
            && !handoff_deferred
            && let Some(pending) =
                self.handoff_reopen(!input.attachments.is_empty(), Some(origin))?
        {
            return Ok(StartTurnOutcome::Handoff(pending));
        }
        if !steering && !self.is_busy() {
            let row = self.live.row.lock();
            if let Err(error) = self.env.check_harness_launch(&row.harness, origin)
                && (super::settings::Applied::wanted(&row) != *self.live.settings.lock()
                    || self.live.plugins.desired.load(Ordering::Acquire)
                        != self.live.plugins.evaluated.load(Ordering::Acquire)
                    || self.live.process_held_below_floor())
            {
                return Err(error.into());
            }
        }
        // The old harness is live, so this is no interrupted apply: a park
        // that failed after marking `applying` leaves no mark behind.
        let marked = {
            let mut row = self.live.row.lock();
            row.handoff.as_mut().is_some_and(|state| {
                state.stopped.clear();
                state.applying.take().is_some()
            })
        };
        if marked {
            self.publish_row().await;
        }
        let (input, undo) = if options.is_some() {
            let receiver = {
                let row = self.live.row.lock();
                crate::attachments::ReferenceScope::new(&row, row.harness.kind)
            };
            let (input, undo) = self
                .env
                .resolve_send(self.id, input, &self.caps, false, receiver)
                .await
                .map_err(ServiceError::not_sent)?
                .into_parts();
            (input, Some(undo))
        } else {
            (input, None)
        };
        let explicit_steer_preflight = if steering && !scheduled {
            self.check_steer_available()
                .and(compact_preflight)
                .and_then(|()| self.preflight_explicit_steer(&input))
        } else {
            Ok(())
        };
        let mut ended_unsent = false;
        let mut known_unsent = true;
        let result = if let Err(error) = explicit_steer_preflight {
            drop(input);
            Err(error)
        } else if steering {
            if let Some(active) = self
                .turn
                .as_ref()
                .map(|t| t.id)
                .or_else(|| self.pending_turn.as_ref().map(|(id, _)| *id))
            {
                self.steer(input, &provenance, guard)
                    .await
                    .inspect_err(|error| {
                        known_unsent = matches!(error, CallError::Rejected(e) if e.not_sent)
                            || matches!(error, CallError::Busy(_));
                    })
                    .map(|()| active)
            } else {
                drop(input);
                Err(ServiceError::conflict("no turn is running to steer")
                    .not_sent()
                    .into())
            }
        } else if let Err(error) = self.live.handle.preflight_turn(&input) {
            drop(input);
            let closed = matches!(&error, HarnessError::NotDispatched(cause) if matches!(**cause, HarnessError::Closed));
            Err(if scheduled && closed {
                self.scheduled_close_before_dispatch()
            } else if continuation || scheduled {
                ServiceError::from(error).not_sent().into()
            } else {
                match CallError::from_harness(error, additions.mail.is_some()) {
                    CallError::Rejected(error) if additions.dispatch_fence.is_some() => {
                        error.not_sent().into()
                    }
                    other => other,
                }
            })
        } else {
            // Check the resolved caller input before broker notices and mail
            // can obscure a local refusal or cause a deferred restart.
            let prepared = if capacity_retry {
                super::PreparedTurn::unchanged(input)
            } else if held_first {
                self.env
                    .prepare_restart_turn(self.id, input, self.live.autonomy().ceiling)
            } else {
                self.env.prepare_turn(
                    self.id,
                    input,
                    &provenance,
                    (top_level, self.held_start.is_some()),
                    self.live.autonomy().ceiling,
                )
            };
            if prepared.refused_for_reports {
                return Err(CallError::Busy(self.busy_send()));
            }
            additions.riders.extend(prepared.riders);
            if let Some(claim) = prepared.claim {
                debug_assert!(additions.delivery.is_none());
                additions.delivery = Some(super::hooks::PendingTurnClaim::new(claim, cancel));
            }
            self.install_check = hands_off
                && !handoff_pending
                && !continuation
                && matches!(provenance, Provenance::Human);
            let started = self
                .start_turn(
                    turn,
                    prepared.input,
                    provenance.clone(),
                    (restart_continuation, interactive_person, scheduled),
                    guard,
                    additions,
                )
                .await
                .map_err(|failed| {
                    ended_unsent = failed.outcome == StartOutcome::EndedUnsent;
                    known_unsent = failed.outcome != StartOutcome::Ambiguous;
                    if scheduled
                        && (ended_unsent || failed.outcome == StartOutcome::Refused)
                        && matches!(failed.error, CallError::Gone)
                    {
                        self.scheduled_close_before_dispatch()
                    } else if scheduled
                        && !matches!(failed.error, CallError::Busy(_) | CallError::Reopen)
                    {
                        failed.delivery_error(self.id).into()
                    } else if continuation
                        && failed.outcome != StartOutcome::Ambiguous
                        && !matches!(failed.error, CallError::Reopen)
                    {
                        failed.error.into_service(self.id).not_sent().into()
                    } else {
                        CallError::from(failed)
                    }
                });
            self.install_check = false;
            started.map(|()| turn)
        };
        if result.is_err()
            && known_unsent
            && let Some(undo) = undo
        {
            self.env.attachments.undo(undo).await?;
        }
        let person_started = result.is_ok() && provenance == Provenance::Human && !scheduled;
        if person_started {
            self.live.seen_by_person();
        }
        if result.is_ok() && handoff_deferred {
            self.on_notice(super::handoff::checkpoint_pending_notice())
                .await;
        }
        if person_started {
            self.settle_async_questions(Unanswered::RepliedInChat, None);
            self.sync_pending_plan().await;
        }
        match result {
            Err(CallError::Rejected(error))
                if scheduled
                    && steering
                    && error.not_sent
                    && error.code == fleet_protocol::ErrorCode::Unsupported =>
            {
                Err(error.unsent(UnsentCause::Busy).into())
            }
            Err(CallError::Busy(error)) if ended_unsent => {
                Ok(StartTurnOutcome::RetryAfterUnsentEnd(error))
            }
            result => result.map(StartTurnOutcome::Started),
        }
    }

    /// `compact_session` (see [`CompactCmd`]): one compaction at a time,
    /// never for a closed tab; queued while a turn runs, else started now.
    async fn compact_command(&mut self, compact: QueuedCompact) -> Result<bool, CallError> {
        if self.queued_compact.is_some() {
            return Err(ServiceError::conflict(format!(
                "a compaction of session {} is already queued; it starts when the running turn ends",
                self.id
            ))
            .into());
        }
        if self.live.row.lock().hidden {
            return Err(super::tabs::hidden_conflict(self.id).into());
        }
        // Checked before it is queued too, so a caller learns now, not from a
        // skipped compaction later; checked again when it starts.
        self.check_compact_pending(compact.confirm)?;
        if self.is_busy() || self.native_write_inflight {
            self.compact_instructions(compact.instructions.clone())
                .await?;
            self.queued_compact = Some(compact);
            return Ok(true);
        }
        self.run_compact(compact).await.map(|()| false)
    }

    /// A compaction leaves a pending approval, question or proposed plan
    /// pending: it needs `confirm` to go ahead with one.
    fn check_compact_pending(&self, confirm: bool) -> Result<(), CallError> {
        let pending = !self.approvals.is_empty() || self.live.row.lock().pending_plan.is_some();
        if pending && !confirm {
            return Err(ServiceError::conflict(format!(
                "session {} has a pending approval, question or proposed plan; compact with confirm (`--confirm`) to compact anyway (it stays pending)",
                self.id
            ))
            .into());
        }
        Ok(())
    }

    async fn compact_instructions(
        &self,
        mut instructions: Option<String>,
    ) -> Result<(Option<String>, bool), CallError> {
        let mut checked_files = false;
        if let Some(text) = instructions.as_deref() {
            let scope = {
                let row = self.live.row.lock();
                (row.harness.kind == HarnessKind::Claude)
                    .then(|| crate::attachments::ReferenceScope::new(&row, HarnessKind::Claude))
            };
            if let Some(scope) = scope {
                let command = fleet_harness::compaction::claude_command(Some(text));
                let blocks = self
                    .env
                    .attachments
                    .reference_blocks(
                        &TurnInput::text(&command),
                        Some((Arc::clone(&self.env.worktrees), scope)),
                        true,
                    )
                    .await?;
                let command = match blocks.first() {
                    Some((_, ContentBlock::Text { text })) => {
                        checked_files = true;
                        text.as_str()
                    }
                    _ => &command,
                };
                instructions = command.strip_prefix("/compact ").map(str::to_owned);
                if instructions
                    .as_deref()
                    .is_some_and(fleet_core::attachment::paths::requires_composed_text)
                {
                    return Err(ServiceError::invalid("compaction instructions cannot contain @ mentions; remove the @ or rephrase").into());
                }
                if checked_files {
                    self.live.handle.confirm_file_mention_support().await?;
                }
            }
        }
        Ok((instructions, checked_files))
    }

    /// Starts a compaction turn: no held delegate reports or riders lead it,
    /// and no open question or plan is settled by it (they stay pending,
    /// which is why one needs `confirm`).
    async fn run_compact(&mut self, compact: QueuedCompact) -> Result<(), CallError> {
        self.check_compact_pending(compact.confirm)?;
        if self.live.handle.confirms_settings() {
            let row = self.live.row.lock();
            if let Err(error) = self.env.check_harness_launch(&row.harness, compact.origin)
                && !matches!(
                    super::settings::plan(
                        &super::settings::Applied::wanted(&row),
                        &self.live.settings.lock()
                    ),
                    super::settings::Plan::Nothing
                )
            {
                return Err(error.into());
            }
        }
        // The process may still emit output for a turn its adapter ended
        // itself, and nothing says which turn a later frame belongs to: no
        // compaction on it.
        if self.live.handle.needs_fresh_process() {
            return Err(needs_restart(self.id, "compact").into());
        }
        let (instructions, checked_files) = self.compact_instructions(compact.instructions).await?;
        // Held before the dispatch, so the turn's end (which may come while
        // the start is driven) finds it and releases it.
        let compact_hold = Arc::new(self.env.source_uses.compact(self.id)?);
        let _model_check_hold = self
            .live
            .handle
            .confirms_settings()
            .then(|| Arc::clone(&compact_hold));
        self.compact_hold = Some((compact.turn, compact_hold));
        let started = self
            .start_turn_as(
                compact.turn,
                TurnInput::default(),
                compact.provenance,
                (None, compact.guard),
                TurnAdditions::default(),
                Dispatch::Compact {
                    instructions,
                    checked_files,
                },
            )
            .await
            .map_err(CallError::from);
        if started.is_err() {
            self.release_compact_hold(compact.turn);
        }
        started
    }

    /// Releases the compaction's hold on this session once `turn`, its
    /// turn, ended or did not start.
    fn release_compact_hold(&mut self, turn: TurnId) {
        if self.compact_hold.as_ref().is_some_and(|(t, _)| *t == turn) {
            self.compact_hold = None;
        }
    }

    /// A queued compaction may start: the session is idle and not closing.
    fn compact_due(&self) -> bool {
        self.queued_compact.is_some()
            && !self.native_write_inflight
            && self.closing.is_none()
            && !self.is_busy()
            && self.state == SessionState::Idle
    }

    /// Starts the queued compaction; one that cannot start is dropped (see
    /// [`Actor::drop_queued_compact`]).
    async fn start_queued_compact(&mut self) {
        let Some(compact) = self.queued_compact.take() else {
            return;
        };
        let turn = compact.turn;
        if let Err(error) = self.run_compact(compact).await {
            let error = error.into_service(self.id);
            self.skip_compact(turn, &error.message);
        }
    }

    /// Drops the queued compaction, if any, because `why`.
    fn drop_queued_compact(&mut self, why: &str) {
        if let Some(compact) = self.queued_compact.take() {
            self.skip_compact(compact.turn, why);
        }
    }

    /// Ends a queued compaction that will never start: a `compact_skipped`
    /// notice that says why, then a `Failed` end for its turn id, so every
    /// accepted compaction turn ends exactly once and whoever follows it
    /// (`fleet session compact --wait`, `fleet_session_wait`) is released.
    /// The turn never started, so there is no turn record to close.
    fn skip_compact(&mut self, turn: TurnId, why: &str) {
        let why = scrub::display_text(why);
        let message = format!("the queued compaction (turn {turn}) did not start: {why}");
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "compact_skipped".into(),
                message: message.clone(),
                limit: None,
                compaction: None,
            },
        });
        self.emitter.emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Failed {
                message,
                retryable: false,
            },
            usage: None,
        });
    }

    fn charged_input_unknown(&self) -> bool {
        self.owned_turn
            .as_deref()
            .is_some_and(|owner| owner.key.reservation.is_some() && owner.submission_unknown)
    }

    fn busy_send(&self) -> ServiceError {
        let id = self.id;
        if self.charged_input_unknown() {
            return ServiceError::conflict(format!(
                "receiver_busy: the previous turn's delivery is unknown; stop session {id} or wait for its confirmed end"
            ));
        }
        let hint = if self.caps.steer_mid_turn {
            format!(
                "to add this message to the running turn, use `fleet session steer {id} -` or `fleet session send {id} - --steer` (MCP: `fleet_session_steer` or `fleet_session_send` with steer=true)"
            )
        } else {
            format!(
                "this harness cannot steer; use `fleet session interrupt {id}` (MCP: `fleet_session_interrupt`) or wait"
            )
        };
        ServiceError::conflict(format!(
            "session {id} is already running a turn; {hint}; to wait until the session parks or stops, use `fleet session attach {id} --until-settled`; to wait for the turn over MCP, use `fleet_session_wait`; `send --wait` follows a newly accepted message"
        ))
    }

    async fn start_first_turn(&mut self, first: FirstTurn) -> Result<(), StartFailed> {
        if first.scheduled && self.env.is_closing() {
            return Err(ServiceError::shutting_down().into());
        }
        // A cold send's mail may already be prepared. Check the saved caller
        // input here, before deferred settings can reopen the session.
        self.live
            .handle
            .preflight_turn(&first.preflight_input)
            .map_err(
                |error| match CallError::from_harness(error, first.mail.is_some()) {
                    CallError::Rejected(error) if first.dispatch_fence.is_some() => {
                        CallError::Rejected(error.not_sent())
                    }
                    other => other,
                },
            )?;
        #[cfg(feature = "test-support")]
        if self.env.force_reopen.swap(false, Ordering::SeqCst) {
            return Err(CallError::Reopen.into());
        }
        #[cfg(test)]
        if self.env.reopen_first_turn.take(self.id) {
            return Err(StartFailed {
                error: CallError::Reopen,
                outcome: StartOutcome::NotSent,
            });
        }
        if let Some(guard) = first.usage_stop {
            guard.check(&self.live.row.lock())?;
        }
        let guard = if let Some(epoch) = first.choice_authority {
            let original = first.guard;
            let guard: crate::reach::SendGuard = Arc::new(move || {
                let epoch = epoch.clone();
                let original = original.clone();
                Box::pin(async move {
                    if let Some(original) = original {
                        original().await?;
                    }
                    if !epoch.is_current() {
                        return Err(authority_unsettled().not_sent());
                    }
                    Ok(())
                })
            });
            Some(guard)
        } else {
            first.guard
        };
        self.start_turn_as(
            first.turn,
            first.input,
            first.provenance,
            (None, guard),
            TurnAdditions {
                send: first.send,
                commit_check: first.commit_check,
                riders: first.riders,
                delivery: first.delivery,
                mail: first.mail,
                dispatch_fence: first.dispatch_fence,
                followups: first.followups,
            },
            Dispatch::Turn {
                interactive_person: first.interactive_person,
                scheduled: first.scheduled,
                cancel: first.launch_cancel,
            },
        )
        .await
    }

    async fn start_turn(
        &mut self,
        turn: TurnId,
        input: TurnInput,
        provenance: Provenance,
        (restart_continuation, interactive_person, scheduled): (Option<Timestamp>, bool, bool),
        guard: Option<crate::reach::SendGuard>,
        additions: TurnAdditions,
    ) -> Result<(), StartFailed> {
        self.start_turn_as(
            turn,
            input,
            provenance,
            (restart_continuation, guard),
            additions,
            Dispatch::Turn {
                interactive_person,
                scheduled,
                cancel: None,
            },
        )
        .await
    }

    /// [`Actor::start_turn`], asking the harness for `dispatch`: a turn with
    /// `input`, or a compaction (which takes no input). Both are checked the
    /// same way, and the adapter checks the authority epoch again where it
    /// commits either.
    async fn start_turn_as(
        &mut self,
        turn: TurnId,
        mut input: TurnInput,
        provenance: Provenance,
        gates: (Option<Timestamp>, Option<crate::reach::SendGuard>),
        additions: TurnAdditions,
        dispatch: Dispatch,
    ) -> Result<(), StartFailed> {
        let waits = additions.send.is_some();
        let acp = self.live.row.lock().harness.kind == HarnessKind::Acp;
        // The others read the end of their turn. A held one is kept already. ACP mail has a receipt.
        let kept = waits || (additions.mail.is_some() && !acp);
        self.unheard = None;
        self.writer = input.meta.writer().take();
        if kept {
            self.keep_start(turn, &provenance, &input);
        }
        let mut result = self
            .start_turn_decision(turn, input, provenance, gates, additions, dispatch)
            .await;
        if let Some(error) = self.refused_input.take().filter(|_| waits) {
            // The sender can use its key again.
            let free = WriteCmd::RefusePersonStart(self.id, turn);
            let _ = self.env.store().write(free).await;
            if let Some(hooks) = self.env.hooks() {
                hooks.start_refused(turn);
            }
            result = Err(error.not_sent().into());
        }
        let accepted = self.accepted_start.is_some_and(|(id, _)| id == turn);
        if kept && (result.is_err() || !accepted) {
            // Its sender reads the answer, so no notice comes later.
            self.held_text.remove(&turn);
        }
        // The start failed after the store took its input, and the agent did not show the turn.
        if self.started_turn_for_hold() != Some(turn) {
            Box::pin(self.tell_unheard(turn, false)).await;
        }
        if self.held_start.is_none()
            && self
                .held_input
                .as_ref()
                .is_some_and(|queue| queue.waits_for(turn))
            && self.started_turn_for_hold() != Some(turn)
        {
            Box::pin(self.finish_held_input(false, None)).await;
        }
        result
    }

    /// Puts the lines about lost jobs in front of each turn until one of them completes.
    async fn put_lost_jobs(
        &mut self,
        turn: TurnId,
        input: &mut TurnInput,
        riders: &mut [super::TurnRider],
    ) {
        if self.lost_jobs.is_none() {
            let (id, run) = (self.id, self.env.jobs.run);
            let read = move |conn: &_| fleet_store::kv::lost_jobs(conn, id, run);
            match self.env.store().read(read).await {
                Ok((lines, marks)) => self.lost_jobs = Some((turn, lines, marks)),
                Err(error) => tracing::warn!(session = %id, %error, "could not read lost jobs"),
            }
        }
        if let Some((told, lines, _)) = &mut self.lost_jobs
            && !lines.is_empty()
        {
            *told = turn;
            // A retried input has them already.
            let text = lines.clone();
            if !input.content.contains(&ContentBlock::Text { text }) {
                super::handoff::put_context(input, riders, lines.clone());
            }
        }
    }

    async fn start_turn_decision(
        &mut self,
        turn: TurnId,
        mut input: TurnInput,
        provenance: Provenance,
        (restart_continuation, guard): (Option<Timestamp>, Option<crate::reach::SendGuard>),
        mut additions: TurnAdditions,
        dispatch: Dispatch,
    ) -> Result<(), StartFailed> {
        if let Some(at) = restart_continuation
            && self
                .live
                .row
                .lock()
                .interrupted
                .as_ref()
                .is_none_or(|record| record.at != at || !record.mid_turn)
        {
            return Err(ServiceError::conflict(
                "the interruption changed or was dismissed before continuation",
            )
            .into());
        }
        if self.is_busy() {
            return Err(CallError::Busy(self.busy_send()).into());
        }
        let row = self.live.row.lock().clone();
        let blocked = super::choice::blocked(&self.env, &row, true);
        if let Some(blocked) = blocked {
            return Err(blocked.into());
        }
        // A plugin selection changed since the harness last loaded one: it is
        // applied here, between turns, never while one runs. So is a new
        // model or reasoning effort. Compaction is not a turn from the person
        // or an agent. Do not apply changes before a compaction: a change
        // stays pending for the next real turn, and a change that
        // needs a restart (`CallError::Reopen`) cannot refuse it.
        let dispatch_hold = if let Dispatch::Turn {
            interactive_person, ..
        } = dispatch
        {
            let hold = self.env.source_uses.dispatch(
                self.id,
                self.live.handle.confirms_settings(),
                interactive_person,
            )?;
            self.settle_plugins(restart_continuation.is_some()).await?;
            self.settle_settings().await?;
            // After the reopen decisions: a reopen starts the current install.
            // A lookup that does not answer in time gives no warning on this send.
            let handle = Arc::clone(&self.live.handle);
            let lookup = async move { Ok(handle.install_changed().await) };
            if std::mem::take(&mut self.install_check)
                && !self.install_warned
                && matches!(self.drive(lookup, CALL_TIMEOUT).await, Ok(true))
            {
                let notice = Notice {
                    severity: Severity::Warning,
                    code: "harness_install_stale".into(),
                    message: INSTALL_STALE.into(),
                    limit: None,
                    compaction: None,
                };
                match self.emitter.retain_notice(self.env.store(), notice).await {
                    Ok(()) => self.install_warned = true,
                    Err(error) => {
                        tracing::warn!(session = %self.id, %error, "install warning not kept");
                    }
                }
            }
            // The harness ended during the lookup. Nothing is stored yet: the send reopens it.
            if self.finished {
                return Err(CallError::Gone.into());
            }
            Some(hold)
        } else {
            // A compaction applies the current model and effort or is refused.
            self.settle_switch_for_compaction().await?;
            None
        };
        if !self.native_write_inflight
            && let Some(ended) = self.history_checkpoint
            && let Some(end) = self.history_ends.get(&ended)
            && self.env.history_end_committed(end.clone()).await
        {
            self.history_ends.remove(&ended);
            self.settle_history(ended).await;
        }
        if self.requires_history_checkpoint {
            let _ =
                tokio::time::timeout(Duration::from_secs(5), self.reconcile_prior_history()).await;
        }
        let checkpoint = self
            .begin_model_check()
            .await
            .map_err(|error| match error {
                CallError::Rejected(error) => CallError::Rejected(error.not_sent()),
                other => other,
            })?;
        let model_check_hold = dispatch_hold
            .as_ref()
            .map(super::source_use::SourceHold::retain);
        if let Some(hold) = dispatch_hold {
            self.dispatch_hold = Some((turn, hold));
        }
        if self.buffered_history.is_some() {
            self.flush_items().await;
        }
        let owed = if matches!(dispatch, Dispatch::Turn { .. }) {
            self.put_lost_jobs(turn, &mut input, &mut additions.riders)
                .await;
            self.apply_owed_context(turn, &mut input, &mut additions.riders)
                .await
        } else {
            Ok(())
        };
        self.native_write_inflight = true;
        let mut restart = RestartDispatch {
            at: restart_continuation,
            claimed: false,
            checkpoint,
        };
        let result = match owed {
            Ok(()) => {
                self.dispatch_turn(
                    turn,
                    input,
                    provenance,
                    (&mut restart, guard),
                    additions,
                    dispatch,
                )
                .await
            }
            Err(error) => Err(error.into()),
        };
        self.native_write_inflight = false;
        let outcome = result.as_ref().err().map(|failed| failed.outcome);
        if restart.claimed && outcome.is_some_and(|outcome| outcome != StartOutcome::Ambiguous) {
            self.release_restart_claim(turn).await;
        }
        if checkpoint && self.model_check_pending {
            self.finish_model_check(outcome).await;
        }
        // A definite refusal keeps the debt owed (`due_sent` cleared), on
        // every turn path.
        self.settle_handoff_due(turn, outcome).await;
        if let Err(failed) = &result
            && matches!(failed.outcome, StartOutcome::Ambiguous)
        {
            self.fail_history();
            if self.history_checkpoint == Some(turn) && self.history_quiet != Some(turn) {
                self.env.source_uses.set_dispatch_block(
                    self.id,
                    turn,
                    "native turn closure not confirmed",
                );
            }
        }
        let refused_before_start = result
            .as_ref()
            .is_err_and(|failed| failed.outcome != StartOutcome::Ambiguous)
            && !self.has_turn(turn)
            && self
                .live
                .row
                .lock()
                .last_turn
                .as_ref()
                .is_none_or(|last| last.turn != turn);
        if self.history_checkpoint == Some(turn) && !self.finished && refused_before_start {
            self.restore_history(turn).await;
        }
        if !self.has_turn(turn) {
            self.settle_history(turn).await;
        }
        drop(model_check_hold);
        result
    }

    async fn reconcile_prior_history(&mut self) {
        for restore in self.env.source_uses.dispatch_restores(self.id) {
            if self
                .env
                .reconcile_dispatch_restore(self.id, restore)
                .await
                .is_ok()
            {
                self.owned_history.remove(&restore.turn);
            }
        }
        self.reconcile_history_settlement().await;
        for (failed, write) in self.env.source_uses.unresolved_writes(self.id) {
            self.env
                .mark_history_write_failed_with_owner(self.id, failed, write.failure, write.owner)
                .await;
        }
    }

    async fn promote_history(
        &mut self,
        turn: TurnId,
        promotion: RequestId,
        admitted: &Arc<()>,
    ) -> Result<(), ServiceError> {
        if !self.requires_history_checkpoint {
            return Ok(());
        }
        self.history_failed = false;
        self.history_checkpoint = Some(turn);
        self.owned_history.insert(turn);
        self.history_quiet = None;
        self.history_settlement_failed = false;
        self.env
            .write_promotion(self.id, turn, promotion, Arc::downgrade(admitted), false)
            .await?;
        Ok(())
    }

    async fn restore_history(&mut self, turn: TurnId) {
        let restore = super::checkpoint::Restore { turn };
        self.env.source_uses.set_dispatch_restore(self.id, restore);
        if self
            .env
            .reconcile_dispatch_restore(self.id, restore)
            .await
            .is_ok()
        {
            self.history_checkpoint = None;
            self.owned_history.remove(&turn);
        }
    }

    fn fail_history(&mut self) {
        if self.requires_history_checkpoint {
            self.history_failed = true;
            if self.history_checkpoint.is_none() {
                self.turnless_history_failed = true;
                self.env.source_uses.unresolved(
                    self.id,
                    None,
                    HistoryWriteFailure::Transcript,
                    self.marker_owner(),
                );
            }
        }
    }

    async fn fail_history_write(&mut self) {
        let turn = self
            .turn
            .as_ref()
            .map(|active| active.id)
            .or_else(|| self.pending_turn.as_ref().map(|(turn, _)| *turn));
        self.fail_history_write_for(turn).await;
    }

    async fn fail_history_write_for(&mut self, turn: Option<TurnId>) {
        if self.requires_history_checkpoint {
            if turn.is_none() || turn == self.history_checkpoint {
                self.history_failed = true;
            }
            if let Some(turn) = turn {
                self.owned_history.insert(turn);
            } else {
                self.turnless_history_failed = true;
            }
            Box::pin(self.env.mark_history_write_failed_with_owner(
                self.id,
                turn,
                HistoryWriteFailure::Transcript,
                if turn.is_none() {
                    self.marker_owner()
                } else {
                    None
                },
            ))
            .await;
        }
    }

    async fn reconcile_history_settlement(&mut self) {
        if self.history_settlement_failed
            && let Some(turn) = self.history_checkpoint
            && self.env.settlement_committed(self.id, turn).await
        {
            self.history_checkpoint = None;
            self.history_settlement_failed = false;
            self.owned_history.remove(&turn);
            self.env.source_uses.clear_dispatch_block(self.id, turn);
            self.env.source_uses.clear_unresolved(
                self.id,
                Some(turn),
                HistoryWriteFailure::Checkpoint,
            );
        }
    }

    async fn write_history_end(&mut self, turn: TurnId, retry: bool) -> fleet_store::Result<()> {
        if let Some(record) = self.history_ends.get(&turn) {
            let end = WriteCmd::UpsertTurn(record.clone());
            let cmd = if retry {
                WriteCmd::Batch(vec![end, WriteCmd::ConfirmHistoryTranscript(self.id, turn)])
            } else {
                end
            };
            super::checkpoint::write_settlement(&self.env, self.id, turn, false, cmd).await?;
            self.history_ends.remove(&turn);
        }
        Ok(())
    }

    async fn settle_history(&mut self, turn: TurnId) {
        if self.native_write_inflight {
            return;
        }
        if self.history_quiet == Some(turn)
            && !self.history_ends.contains_key(&turn)
            && !self.history_settlement_failed
        {
            let id = self.id;
            let store = self.env.store();
            let ended = tokio::time::timeout(
                Duration::from_secs(5),
                store.read(move |conn| {
                    Ok(fleet_store::turns::get(conn, id, turn)?
                        .filter(|record| record.ended_at.is_some()))
                }),
            )
            .await;
            let native = matches!(&ended, Ok(Ok(Some(record))) if matches!(record.native_end, Some(fleet_store::NativeTurnEnd::Native { .. })));
            let clean = native && !self.history_failed;
            let settle = if clean {
                Some(WriteCmd::SettleCleanHistory(id, turn))
            } else if matches!(ended, Ok(Ok(Some(_))))
                && self.history_checkpoint == Some(turn)
                && !self.history_failed
                && !self.env.source_uses.has_dispatch_restore(id, turn)
            {
                Some(WriteCmd::EndHistoryTurn(id, turn))
            } else {
                None
            };
            if let Some(settle) = settle {
                let snapshot = self.live.row.lock().clone();
                let row = self.row_write(snapshot);
                if super::checkpoint::write_settlement(
                    &self.env,
                    id,
                    turn,
                    clean,
                    WriteCmd::Batch(vec![row, settle]),
                )
                .await
                .is_ok()
                {
                    if self.history_checkpoint == Some(turn) {
                        self.history_checkpoint = None;
                    }
                    self.owned_history.remove(&turn);
                    self.history_quiet = None;
                    self.env.source_uses.clear_dispatch_block(id, turn);
                    if clean {
                        self.env.source_uses.clear_unresolved(
                            id,
                            Some(turn),
                            HistoryWriteFailure::Checkpoint,
                        );
                    }
                } else {
                    self.history_settlement_failed = true;
                }
            }
        }
        self.reconcile_history_settlement().await;
        if self.history_checkpoint == Some(turn)
            && !self.env.source_uses.has_dispatch_restore(self.id, turn)
            && !self.has_turn(turn)
        {
            let reason = if self.history_quiet == Some(turn) {
                "checkpoint settlement not confirmed"
            } else {
                "native turn closure not confirmed"
            };
            self.env
                .source_uses
                .set_dispatch_block(self.id, turn, reason);
        }
        self.release_dispatch_hold(turn);
        self.release_compact_hold(turn);
    }

    fn release_dispatch_hold(&mut self, turn: TurnId) {
        if self
            .dispatch_hold
            .as_ref()
            .is_some_and(|(active, _)| *active == turn)
        {
            self.dispatch_hold = None;
        }
    }

    async fn dispatch_turn(
        &mut self,
        turn: TurnId,
        input: TurnInput,
        provenance: Provenance,
        (restart, guard): (&mut RestartDispatch, Option<crate::reach::SendGuard>),
        TurnAdditions {
            send,
            commit_check,
            riders,
            mut delivery,
            mail,
            dispatch_fence,
            followups,
        }: TurnAdditions,
        dispatch: Dispatch,
    ) -> Result<(), StartFailed> {
        let restart_continuation = restart.at;
        let key = send.as_ref().and_then(|sender| sender.0.as_ref());
        let scheduled = matches!(
            dispatch,
            Dispatch::Turn {
                scheduled: true,
                ..
            }
        );
        let reservation = dispatch_fence
            .as_ref()
            .map(|fence| fence.attempt)
            .or_else(|| {
                delivery
                    .as_ref()
                    .and_then(super::hooks::PendingTurnClaim::reservation)
            });
        let delegated = self.live.row.lock().parent.is_some();
        let superseding = if delegated && reservation.is_none() && provenance == Provenance::Human {
            self.superseded_uncharged_turn()
        } else {
            None
        };
        let input_owner = self.input_owner(turn, reservation, superseding).await?;
        let (owner, waiting) =
            input_owner.map_or((None, None), |(owner, waiting)| (Some(owner), waiting));
        if restart_continuation.is_some() {
            // At most once: the claim is durable before the harness can accept
            // the turn, so a crash from here on is recovered as `continued`
            // and never sent a second continuation automatically.
            let claimed = self
                .env
                .store()
                .write(WriteCmd::ClaimRestartTurn(self.id, turn))
                .await;
            match claimed {
                Ok(ack) if ack.rows == 1 => restart.claimed = true,
                Ok(_) => {
                    return Err(ServiceError::conflict(
                        "the previous restart continuation may have been sent; it will not be sent again",
                    )
                    .into());
                }
                Err(error) => return Err(CallError::Rejected(error.into()).into()),
            }
        }
        if self.requires_history_checkpoint {
            let promotion = RequestId::new();
            let admitted = Arc::new(());
            if let failed @ (Ok(Err(_)) | Err(_)) = tokio::time::timeout(
                Duration::from_secs(5),
                self.promote_history(turn, promotion, &admitted),
            )
            .await
            {
                let unresolved = self.env.source_uses.unresolved(
                    self.id,
                    Some(turn),
                    HistoryWriteFailure::Checkpoint,
                    None,
                );
                if matches!(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        self.env.write_promotion(
                            self.id,
                            turn,
                            promotion,
                            Arc::downgrade(&admitted),
                            true
                        )
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    self.env
                        .source_uses
                        .clear_unresolved_write(self.id, Some(turn), unresolved);
                }
                tracing::warn!(session = %self.id, error = ?failed, "recording the fork checkpoint failed");
            }
        }
        // The last checks, after every wait above (attachments copied,
        // settings settled, the restart claim stored) and right before the
        // harness is asked: the turn's own guard (a send an agent made or
        // scheduled) and its riders' guards, run together. A verdict reached
        // early can age while another check still awaits, so the authority
        // generation is read before them and compared after: a floor lowered
        // meanwhile runs them all again (`AUTHORITY_RECHECKS` times at most,
        // then the turn is refused). A refused turn guard refuses the turn; a
        // refused rider only drops its block. The adapter checks the epoch
        // again at dispatch, including after a durable
        // report claim commits the filtered input.
        #[cfg(feature = "test-support")]
        self.env.turn_checks_pause.pause(self.id).await;
        // The input as it was before any refused rider was taken out: each
        // pass below starts from it.
        let given = input;
        let acp = self.live.row.lock().harness.kind == HarnessKind::Acp;
        let worker_mail = mail.is_some();
        let mail = mail
            .or_else(|| {
                delivery
                    .as_ref()
                    .and_then(super::hooks::PendingTurnClaim::mail_claim)
            })
            .map(|claim| claim.bind(self.live.generation.clone()));
        if let (Some(claim), Some(mail)) = (&delivery, &mail) {
            claim.set_mail_attempt(mail.clone());
        }
        let mut legacy_claim = None;
        let mut committed_input: Option<TurnInput> = None;
        let mut reports_committed = false;
        let mut dispatch_claim = None;
        let deadline = dispatch_fence.as_ref().and_then(|fence| fence.deadline);
        let mut retried_refusal = false;
        // One budget for every rerun: a floor lowered while the checks ran,
        // or after them, before the adapter committed the turn.
        let mut rechecks = 0;
        loop {
            let mut input = given.clone();
            let mut epoch = None;
            if guard.is_some() || commit_check.is_some() || !riders.is_empty() {
                let (own, verdicts) = loop {
                    let generation = self.env.deps.credentials.authority_generation();
                    let verdicts =
                        futures::future::join_all(riders.iter().map(|rider| (rider.guard)())).await;
                    let mut own = match &guard {
                        Some(guard) => guard().await,
                        None => Ok(()),
                    };
                    if own.is_ok()
                        && let Some(expected) = dispatch_fence
                            .as_ref()
                            .and_then(|fence| fence.capacity.as_ref())
                    {
                        let requested = self.live.row.lock().permission_mode;
                        let applied = self.live.settings.lock();
                        if !expected.matches_mode(requested, applied.mode)
                            || applied.model != expected.model
                            || self.live.route_digest != expected.route_digest
                            || applied.model.as_ref().map(|name| self.model_sent(name))
                                != expected.resolved
                        {
                            own = Err(ServiceError::conflict("capacity retry settings changed"));
                        }
                    }
                    let checked = (own, verdicts);
                    #[cfg(feature = "test-support")]
                    self.env.verdicts_pause.pause(self.id).await;
                    if self.env.deps.credentials.authority_settled(generation) {
                        // The adapter checks it again where it commits the turn.
                        let mut current = self.env.deps.credentials.authority_epoch(generation);
                        if let Some(check) = &commit_check {
                            current = current.with_check(check.clone());
                        }
                        epoch = Some(current);
                        break checked;
                    }
                    if rechecks == AUTHORITY_RECHECKS {
                        if committed_input.is_some() {
                            self.end_refused_input(turn, authority_unsettled()).await;
                            return Ok(());
                        }
                        return Err(CallError::Rejected(authority_unsettled()).into());
                    }
                    rechecks += 1;
                };
                if let Err(mut refused) = own {
                    if self.held_start.is_some() {
                        refused = refused.unsent(UnsentCause::HeldSenderRefused);
                    }
                    if committed_input.is_some() {
                        let settle_uncharged = !reports_committed
                            && owner.is_some_and(|owner| owner.key.reservation.is_none());
                        return self
                            .refuse_committed_turn(turn, refused, settle_uncharged, delegated)
                            .await;
                    }
                    return Err(CallError::Rejected(refused).into());
                }
                // By block index, highest first so the others stay put.
                let mut refused: Vec<usize> = riders
                    .iter()
                    .zip(verdicts)
                    .filter(|(_, verdict)| verdict.is_err())
                    .map(|(rider, _)| rider.block)
                    .filter(|&block| block < input.content.len())
                    .collect();
                refused.sort_unstable();
                for &block in refused.iter().rev() {
                    input.content.remove(block);
                    input.meta.remove_origin(block);
                }
            }
            if let Err(refused) = self.check_input_references(&mut input).await {
                if committed_input.is_some() {
                    self.end_refused_input(turn, refused).await;
                    return Ok(());
                }
                return Err(refused.not_sent().into());
            }
            if committed_input
                .as_ref()
                .is_some_and(|accepted| *accepted != input)
            {
                self.end_refused_input(
                    turn,
                    ServiceError::conflict("cannot change a committed turn input"),
                )
                .await;
                return Ok(());
            }
            // The id the harness's user item for this input takes (its echo).
            let echo = matches!(dispatch, Dispatch::Turn { .. }).then(|| {
                committed_input
                    .as_ref()
                    .and_then(|accepted| accepted.meta.echo())
                    .unwrap_or_default()
            });
            if let Some(echo) = echo {
                input.meta.set_echo(echo);
                // The turn's own input: the user item it becomes is the
                // turn's prompt, which names the turn in the store.
                self.prompt_marks.mark(turn, echo);
            }
            let mut handoff = None;
            if let Some(echo) = echo
                && committed_input.is_none()
                && let Some(run) = self.handoff_run.as_mut()
                && run.due_turn == Some(turn)
            {
                // The turn's own blocks as sent, after the rider checks (a
                // refused rider is gone): the transcript shows only these.
                let own = input.content.get(1..).unwrap_or_default().to_vec();
                run.display = Some((turn, own));
                run.echo = Some(echo);
                #[cfg(feature = "test-support")]
                if self
                    .env
                    .fail_handoff_writes
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    self.forget_handoff_sent();
                    return Err(ServiceError::unavailable(
                        "recording the handoff context send failed; nothing was sent",
                    )
                    .not_sent()
                    .into());
                }
                // Step 7 of the apply table: no dispatch unless stored.
                if owner.is_some() {
                    handoff = Some(broker_delivery::HandoffInput {
                        due: self
                            .live
                            .row
                            .lock()
                            .handoff
                            .as_ref()
                            .and_then(|state| state.due)
                            .ok_or_else(|| {
                                ServiceError::conflict("handoff_debt_changed").not_sent()
                            })?,
                        echo,
                    });
                    #[cfg(test)]
                    self.env.handoff_echo_write.pause(self.id).await;
                } else if !self.mark_handoff_sent(echo).await {
                    return Err(CallError::Rejected(
                        ServiceError::unavailable(
                            "recording the handoff context send failed; nothing was sent",
                        )
                        .not_sent(),
                    )
                    .into());
                }
            }
            let conditions = broker_delivery::InputConditions {
                send: key.map(|owned| owned.0.clone()),
                compaction: matches!(dispatch, Dispatch::Compact { .. }),
                deadline: deadline.map(Instant::into_std),
                handoff,
                waiting,
                superseding,
                followups: if followups.is_empty() {
                    dispatch_fence
                        .as_ref()
                        .map_or_else(Arc::default, |fence| Arc::clone(&fence.followups))
                } else {
                    Arc::clone(&followups)
                },
            };
            let mut origin_lock = None;
            if conditions
                .send
                .as_ref()
                .is_some_and(|binding| binding.hosted)
            {
                let remote = self.env.deps.canopy.remote_control();
                origin_lock = Some(remote.root_lock(self.id).await);
                let current = commit_check.as_ref().is_some_and(|check| check(&mut || {}));
                if owner.is_none() || delegated || !current {
                    drop(origin_lock);
                    let refused = ServiceError::not_found("chat").not_sent();
                    if committed_input.is_some() {
                        let settle_uncharged = !reports_committed
                            && owner.is_some_and(|owner| owner.key.reservation.is_none());
                        return self
                            .refuse_committed_turn(turn, refused, settle_uncharged, delegated)
                            .await;
                    }
                    return Err(refused.into());
                }
            }
            if let Some(claim) = delivery.take() {
                let unheard = claim.unheard();
                let accepted = match (&dispatch_fence, owner) {
                    (Some(fence), None) => fence.check(),
                    _ => Ok(()),
                };
                let accepted = match accepted {
                    Ok(()) => {
                        claim
                            .accept(
                                turn,
                                &input,
                                reservation,
                                deadline,
                                owner.map(|owner| (owner.key, conditions.clone())),
                            )
                            .await
                    }
                    Err(error) => Err(error.not_sent()),
                };
                match accepted {
                    Ok((pending, committed)) => {
                        legacy_claim = pending;
                        // Not before: a claim that was not accepted gives all back itself.
                        self.unheard = unheard;
                        if committed {
                            committed_input = Some(input.clone());
                            reports_committed = true;
                            claim.set_may_run(true);
                        }
                    }
                    Err(error) => {
                        if error.not_sent && handoff.is_some() {
                            self.forget_handoff_sent();
                        }
                        let error = if error.not_sent && owner.is_none() {
                            dispatch_fence
                                .as_ref()
                                .and_then(|fence| fence.check().err())
                                .map_or(error, ServiceError::not_sent)
                        } else {
                            error
                        };
                        if owner.is_some() && !error.not_sent {
                            return Err(StartFailed {
                                error: CallError::Rejected(error),
                                outcome: StartOutcome::Ambiguous,
                            });
                        }
                        return Err(error.into());
                    }
                }
                dispatch_claim = Some(claim);
            }
            if let Some(mut owner) = owner.filter(|_| !self.owns_committed_turn(turn)) {
                if committed_input.is_none() {
                    if let Err(failed) = self
                        .commit_owned_turn(
                            owner,
                            &input,
                            conditions,
                            &dispatch,
                            (
                                dispatch_fence
                                    .as_ref()
                                    .and_then(|fence| fence.retry_cancel.clone()),
                                mail.as_ref(),
                            ),
                        )
                        .await
                    {
                        if failed.outcome == StartOutcome::NotSent && handoff.is_some() {
                            self.forget_handoff_sent();
                        }
                        return Err(failed);
                    }
                    committed_input = Some(input.clone());
                }
                owner.confirm_start |= key.is_some();
                self.owned_turn = Some(Box::new(owner));
                self.background_grace = None;
                if delegated
                    && owner.key.reservation.is_none()
                    && let Some(hooks) = self.env.hooks()
                {
                    hooks.uncharged_turn_committed(self.id, turn);
                }
                if let Some(handoff) = handoff
                    && let Some(state) = self.live.row.lock().handoff.as_mut()
                {
                    state.due_sent = Some(handoff.echo);
                }
            }
            drop(origin_lock);
            // What the turn starts in bounds the session's autonomy until it
            // ends, whatever a switch says meanwhile (`Live::autonomy`).
            let mode = self.live.settings.lock().mode;
            *self.live.turn_mode.lock() = Some(mode);
            self.live.sync_process_floor();
            self.pending_restart_continuation = restart_continuation.map(|at| (turn, at));
            // Not an eviction candidate from here on, though no event has said so.
            self.live.set_phase(Phase::Busy);
            // The row stays `Idle` until the harness announces the turn, and its
            // last turn is the previous one's: a reader who just sent this turn
            // would take that old outcome for the new turn's. A turn in flight has
            // no last turn; `TurnStarted`'s state change (which follows within
            // moments, and is what persists and publishes the row) carries the
            // change. Put back if the harness refuses the turn.
            if self.pending_turn.is_none() {
                self.prior_last_turn = self.live.row.lock().last_turn.take();
            }
            self.pending_turn = Some((turn, provenance.clone()));
            self.unsent = false;
            *self.live.replay_turn.lock() = Some(turn);
            self.accepted_start = None;
            #[cfg(feature = "test-support")]
            self.env.dispatch_pause.pause(self.id).await;
            // Fleet's own record of this input, under the id the harness's
            // user item for it takes: stored when that item appears (the
            // harness took the input), dropped on a refusal.
            if echo.is_some() {
                self.expect_echo(turn, &mut input, &provenance, EchoKind::Start);
            }
            let handle = Arc::clone(&self.live.handle);
            let mut can_dispatch = Ok(());
            if committed_input.is_none()
                && let Some(fence) = &dispatch_fence
            {
                can_dispatch = fence.check();
            }
            if can_dispatch.is_ok()
                && delegated
                && owner.is_none()
                && let Some(hooks) = self.env.hooks()
                && !hooks.turn_submitting(self.id, turn, reservation)
            {
                can_dispatch = Err(ServiceError::conflict(
                    "the delegation no longer owns this turn",
                ));
            }
            if let Err(error) = can_dispatch {
                if let Some(echo) = echo {
                    self.forget_echo(echo);
                }
                if committed_input.is_some() {
                    self.end_refused_input(turn, error).await;
                    return Ok(());
                }
                self.restore_failed_start();
                if delegated && let Some(hooks) = self.env.hooks() {
                    hooks.turn_refused(self.id, turn);
                }
                return Err(error.not_sent().into());
            }
            if let Some(owner) = owner.filter(|owner| owner.key.reservation.is_some())
                && let Some(hooks) = self.env.hooks()
            {
                hooks.owned_turn_submitting(
                    self.id,
                    turn,
                    owner.key,
                    provenance == Provenance::Human,
                );
            }
            match self.claim_owned_submission(turn).await {
                Ok(()) => {}
                Err(StartFailed {
                    error: CallError::Rejected(error),
                    outcome: StartOutcome::NotSent,
                }) => {
                    if let Some(echo) = echo {
                        self.forget_echo(echo);
                    }
                    if scheduled {
                        self.end_refused_input(turn, error.clone()).await;
                        return Err(error.into());
                    }
                    self.end_refused_input(turn, error).await;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
            self.mark_usage_turn_started(turn);
            if let Some(claim) = &dispatch_claim {
                claim.set_may_run(true);
            }
            let mut mail_submission = None;
            let receiver_changed = |actor: &Self| {
                actor.held_start.as_ref().is_some_and(|(_, applied)| {
                    !actor.can_receive_held_input(restart.checkpoint)
                        || *applied != *actor.live.settings.lock()
                })
            };
            let result = match dispatch.clone() {
                _ if receiver_changed(self) => Err(HarnessError::AuthorityChanged),
                Dispatch::Turn { cancel, .. } => {
                    if let (Some(echo), Some(mail)) = (echo, &mail)
                        && input.meta.origins().contains(&InputOrigin::Mail)
                    {
                        let submission = uuid::Uuid::now_v7();
                        mail.observe(crate::broker::MailEvidence::Submit(submission));
                        if acp {
                            self.acp_mail_receipt = Some(Box::new(AcpMailReceipt {
                                echo,
                                mail: mail.clone(),
                                submission,
                                verdict: None,
                                claim: parking_lot::Mutex::new(None),
                            }));
                        } else if let Some(owed) = self.echoes_owed.last_mut()
                            && owed.record.echo == echo
                        {
                            owed.mail = Some((mail.clone(), submission));
                        }
                        mail_submission = Some((mail, submission));
                    }
                    let routed = self.routed_antigravity_generation().map(|generation| {
                        (Arc::clone(&self.env.deps.endpoints), self.id, generation)
                    });
                    self.drive(
                        async move {
                            if let Some((endpoints, session, generation)) = routed {
                                let hook = |event: TurnModelEvent<'_>| match event {
                                    TurnModelEvent::Confirmed(selector) => endpoints
                                        .register_routed_gemini_turn(
                                            session, generation, turn, selector,
                                        ),
                                    TurnModelEvent::DispatchFailed => {
                                        endpoints
                                            .clear_routed_gemini_turn(session, generation, turn);
                                        None
                                    }
                                };
                                if let Some(cancel) = &cancel {
                                    handle
                                        .start_launch_turn(turn, input, epoch, Some(&hook), cancel)
                                        .await
                                } else {
                                    handle
                                        .start_turn_with_model(turn, input, epoch, Some(&hook))
                                        .await
                                }
                            } else if let Some(cancel) = &cancel {
                                handle
                                    .start_launch_turn(turn, input, epoch, None, cancel)
                                    .await
                            } else {
                                handle.start_turn_checked(turn, input, epoch).await
                            }
                        },
                        CALL_TIMEOUT,
                    )
                    .await
                }
                Dispatch::Compact {
                    instructions,
                    checked_files,
                } => {
                    self.drive(
                        async move {
                            if checked_files {
                                handle.confirm_file_mention_support().await?;
                            }
                            handle.compact_checked(turn, instructions, epoch).await
                        },
                        CALL_TIMEOUT,
                    )
                    .await
                }
            };
            let error = match result {
                Ok(()) => {
                    self.own_acp_mail(echo, worker_mail, &mut legacy_claim, self.finished);
                    if !acp && let Some((mail, submission)) = mail_submission {
                        mail.observe(crate::broker::MailEvidence::Adapter(
                            submission,
                            crate::broker::MailVerdict::Sent,
                        ));
                    }
                    self.riders = legacy_claim.as_ref().and_then(|claim| claim.riders());
                    if let Some(claim) = legacy_claim {
                        claim.commit();
                    }
                    let held = self.held_start.take();
                    self.accepted_start = Some((turn, held.is_some()));
                    self.keep_charge(turn, held.map(|(charge, _)| charge));
                    if self.finished || !self.has_turn(turn) {
                        self.settle_start(turn).await;
                        self.flush_items().await;
                    }
                    if matches!(dispatch, Dispatch::Compact { .. }) && self.held_input.is_some() {
                        Box::pin(self.finish_held_input(false, None)).await;
                    }
                    if let Err(error) = self
                        .record_owned_dispatch(turn, broker_delivery::DispatchVerdict::Sent)
                        .await
                    {
                        if !scheduled {
                            return Err(error);
                        }
                        tracing::warn!(session = %self.id, %turn, ?error, "could not record ownership verdict for an accepted scheduled turn");
                    }
                    if self.has_turn(turn) {
                        let cleared = self.accept_turn(turn, restart_continuation);
                        if cleared {
                            self.publish_row().await;
                        }
                    }
                    self.touch();
                    return Ok(());
                }
                Err(error) => {
                    if let Some(echo) = echo {
                        self.forget_echo(echo);
                    }
                    if let Some(generation) = self.gemini_route_generation {
                        self.env
                            .deps
                            .endpoints
                            .clear_routed_gemini_turn(self.id, generation, turn);
                    }
                    error
                }
            };
            let pending = matches!(&self.pending_turn, Some((t, _)) if *t == turn);
            let held = self.held_start.is_some();
            let outcome = match error {
                HarnessError::Busy
                | HarnessError::Unsupported(_)
                | HarnessError::NotDispatched(_)
                | HarnessError::StartupEffortRefused(_)
                | HarnessError::Auth(_)
                | HarnessError::Unavailable(_)
                | HarnessError::LaunchCancelled
                | HarnessError::AuthorityChanged => StartOutcome::Refused,
                _ => StartOutcome::Ambiguous,
            };
            let mail_unknown = if outcome == StartOutcome::Ambiguous {
                self.own_acp_mail(echo, worker_mail, &mut legacy_claim, true)
            } else {
                self.acp_mail_receipt.take_if(|r| Some(r.echo) == echo);
                false
            };
            if let Some((mail, submission)) = mail_submission {
                let verdict = if outcome == StartOutcome::Refused {
                    crate::broker::MailVerdict::Refused
                } else {
                    crate::broker::MailVerdict::Unknown
                };
                mail.observe(crate::broker::MailEvidence::Adapter(submission, verdict));
            }
            // A turn that started before the refusal can have its mail too.
            let started = reports_committed && !pending;
            if (outcome == StartOutcome::Ambiguous || started)
                && let Some(claim) = legacy_claim.take()
            {
                claim.retire_unknown_mail(true);
            }
            let held_unknown = held && outcome == StartOutcome::Ambiguous;
            let uncharged_unknown = (!held || held_unknown)
                && pending
                && owner.map_or(!delegated, |owner| owner.key.reservation.is_none())
                && matches!(dispatch, Dispatch::Turn { .. })
                && (matches!(error, HarnessError::Timeout(_))
                    || (!delegated && outcome == StartOutcome::Ambiguous));
            let verdict = if uncharged_unknown && !delegated {
                broker_delivery::DispatchVerdict::RetireUnchargedUnknown
            } else if outcome == StartOutcome::Refused {
                broker_delivery::DispatchVerdict::DefinitelyRefused
            } else {
                broker_delivery::DispatchVerdict::Unknown
            };
            if held_unknown {
                self.held_input_notice(turn, "delivery_unknown", HELD_UNKNOWN)
                    .await;
                self.flush_items().await;
                self.held_start.take();
            }
            self.record_owned_dispatch(turn, verdict).await?;
            if uncharged_unknown || held_unknown {
                if !mail_unknown && !held_unknown {
                    self.emitter.emit(EventKind::Notice {
                        notice: Notice {
                            severity: Severity::Warning,
                            code: "delivery_unknown".into(),
                            message: DELIVERY_UNKNOWN.into(),
                            limit: None,
                            compaction: None,
                        },
                    });
                }
                if uncharged_unknown {
                    self.restore_failed_start();
                }
                return Err(StartFailed {
                    error: error.into(),
                    outcome,
                });
            }
            let recheck = matches!(error, HarnessError::AuthorityChanged)
                && rechecks < AUTHORITY_RECHECKS
                && !receiver_changed(self);
            if committed_input.is_some() {
                // The harness ended before a start was seen, and the exit wrote no turn end
                // that the sender could see. A charged turn is settled by its exit.
                if self.finished
                    && pending
                    && !held
                    && outcome == StartOutcome::Refused
                    && owner.is_none_or(|owner| owner.key.reservation.is_none())
                {
                    // An unconfirmed exit left the owner of this input open.
                    if self
                        .finish_owned_turn(turn, TurnEndSource::DefinitelyUnsent)
                        .await
                        && delegated
                        && let Some(hooks) = self.env.hooks()
                    {
                        hooks.uncharged_turn_released(self.id, turn, true);
                    }
                    // Not `Gone`: the store has this turn, so nothing may send it again.
                    // `NotSent` clears the model check. `Refused` asks the harness first.
                    return Err(StartFailed {
                        error: CallError::Rejected(ServiceError::from(error).not_sent()),
                        outcome: StartOutcome::NotSent,
                    });
                }
                if !pending || self.finished {
                    // The exit settles a charged turn. Its sender still reads that nothing went.
                    // An exit ends a start that the agent never showed, too.
                    let seen = !pending && self.live.handle.history_turn_started(turn);
                    let unsent = !seen && outcome == StartOutcome::Refused;
                    self.refused_input = unsent.then(|| error.into());
                    return Ok(());
                }
                if held && recheck && !retried_refusal {
                    retried_refusal = true;
                    rechecks += 1;
                    continue;
                }
                if outcome == StartOutcome::Ambiguous {
                    if matches!(error, HarnessError::Timeout(_))
                        && matches!(
                            dispatch,
                            Dispatch::Turn {
                                cancel: Some(_),
                                ..
                            }
                        )
                        && self.charged_input_unknown()
                    {
                        if !mail_unknown {
                            let message = self.busy_send().message;
                            self.emitter.emit(EventKind::Notice {
                                notice: Notice {
                                    severity: Severity::Warning,
                                    code: "delivery_unknown".into(),
                                    message,
                                    limit: None,
                                    compaction: None,
                                },
                            });
                        }
                        return Ok(());
                    }
                    return Err(StartFailed {
                        error: CallError::Rejected(error.into()),
                        outcome,
                    });
                }
                if !reports_committed
                    && owner.is_some_and(|owner| owner.key.reservation.is_none())
                    && (held || retried_refusal || !matches!(error, HarnessError::AuthorityChanged))
                {
                    if !self
                        .finish_owned_turn(turn, TurnEndSource::DefinitelyUnsent)
                        .await
                    {
                        if let Some(run) = self
                            .handoff_run
                            .as_mut()
                            .filter(|run| run.due_turn == Some(turn) && run.echo.is_some())
                        {
                            run.due_turn = None;
                            self.restore_failed_start();
                            Box::pin(self.fail_closed(None)).await;
                            return Err(StartFailed {
                                error: error.into(),
                                outcome,
                            });
                        }
                        return Err(StartFailed {
                            error: CallError::Rejected(ServiceError::unavailable(
                                "the exact refusal could not be settled",
                            )),
                            outcome: StartOutcome::Ambiguous,
                        });
                    }
                    self.restore_failed_start();
                    if delegated && let Some(hooks) = self.env.hooks() {
                        hooks.uncharged_turn_released(self.id, turn, true);
                    }
                    return Err(StartFailed {
                        error: CallError::from_harness(error, worker_mail),
                        outcome: StartOutcome::EndedUnsent,
                    });
                }
                if !held && !retried_refusal {
                    retried_refusal = true;
                    continue;
                }
                let error = ServiceError::from(error).not_sent();
                if scheduled {
                    self.end_refused_input(turn, error.clone()).await;
                    return Err(error.into());
                }
                self.end_refused_input(turn, error).await;
                return Ok(());
            }
            if pending {
                self.restore_failed_start();
            }
            // A floor was lowered after the checks, before the adapter
            // committed the turn: nothing was sent, so the checks run again
            //, and the restart claim stays.
            if outcome == StartOutcome::Refused
                && let Some(claim) = &dispatch_claim
            {
                claim.set_may_run(false);
            }
            if recheck {
                rechecks += 1;
                continue;
            }
            if outcome == StartOutcome::Refused
                && delegated
                && let Some(hooks) = self.env.hooks()
            {
                hooks.turn_refused(self.id, turn);
            }
            return Err(StartFailed {
                error: if matches!(error, HarnessError::AuthorityChanged) {
                    CallError::Rejected(authority_unsettled().not_sent())
                } else {
                    CallError::from_harness(error, worker_mail)
                },
                outcome,
            });
        }
    }

    async fn refuse_committed_turn(
        &mut self,
        turn: TurnId,
        refused: ServiceError,
        settle_uncharged: bool,
        delegated: bool,
    ) -> Result<(), StartFailed> {
        if settle_uncharged {
            if !self
                .finish_owned_turn(turn, TurnEndSource::DefinitelyUnsent)
                .await
            {
                return Err(StartFailed {
                    error: CallError::Rejected(ServiceError::unavailable(
                        "the exact refusal could not be settled",
                    )),
                    outcome: StartOutcome::Ambiguous,
                });
            }
            self.restore_failed_start();
            if delegated && let Some(hooks) = self.env.hooks() {
                hooks.uncharged_turn_released(self.id, turn, true);
            }
            return Err(StartFailed {
                error: CallError::Rejected(refused.not_sent()),
                outcome: StartOutcome::Refused,
            });
        }
        self.end_refused_input(turn, refused).await;
        Ok(())
    }

    fn restore_failed_start(&mut self) {
        self.pending_turn = None;
        *self.live.replay_turn.lock() = None;
        self.pending_restart_continuation = None;
        self.usage_turn_started = None;
        self.limit_hit = None;
        self.retry_hint = None;
        *self.live.turn_mode.lock() = None;
        self.sync_phase();
        self.live.row.lock().last_turn = self.prior_last_turn.take();
    }

    async fn end_refused_input(&mut self, turn: TurnId, error: ServiceError) {
        let writer_owned = self.owns_committed_turn(turn);
        self.refused_input = Some(error.clone());
        self.unsent = self.provider_turn.is_none() && self.charged_turn().is_some();
        // A stop lets no later input of a run in, so its early mark is of this one.
        if let Some(stop) = self.shutdown_interruption.as_deref_mut() {
            stop.record.mid_turn &= !self.unsent;
        }
        let outcome = TurnOutcome::Failed {
            message: error.message,
            retryable: false,
        };
        Box::pin(self.on_turn_ended(turn, outcome, None, TurnEndSource::DefinitelyUnsent)).await;
        if self.history_checkpoint == Some(turn) && !self.owns_committed_turn(turn) {
            self.restore_history(turn).await;
        }
        self.sync_phase();
        self.publish_row().await;
        if !writer_owned {
            self.settle_handoff_due(turn, Some(StartOutcome::Refused))
                .await;
        }
    }

    /// A restart continuation that was refused before the harness took it:
    /// the claim goes, so the person (or the next start) may still continue
    /// the session.
    async fn release_restart_claim(&self, turn: TurnId) {
        let released = self
            .env
            .store()
            .write(WriteCmd::ReleaseRestartTurn(self.id, turn))
            .await;
        if let Err(error) = released {
            tracing::warn!(session = %self.id, %error, "releasing a refused continuation claim failed");
        }
    }

    /// Brings the harness up to date with the stored plugin selection, right
    /// before a turn starts (see `sessions::plugins`). `Err(Reopen)` asks the
    /// caller to park and resume the session before dispatch.
    async fn settle_plugins(&mut self, recovering: bool) -> Result<(), CallError> {
        const MANAGED_RESTART: &str =
            "Restart the Claude session to apply this managed MCP selection.";
        if self.plugins_indeterminate {
            return Err(self.plugin_restart_required());
        }
        let desired = self.live.plugins.desired.load(Ordering::Acquire);
        if desired == self.live.plugins.evaluated.load(Ordering::Acquire) {
            return Ok(());
        }
        let admitted = self.admitted.as_ref();
        let prepared =
            super::plugins::prepare(&self.env, &self.live, &self.caps, admitted, recovering).await;
        let (generation, change, set, notices, route_guards, restart) = match prepared {
            super::plugins::Prepared::Current { generation } => {
                let fingerprint = self.live.plugins.fingerprint.lock().clone();
                super::plugins::mark_applied(&self.live, generation, fingerprint);
                self.announce_plugins();
                return Ok(());
            }
            super::plugins::Prepared::Skip {
                generation,
                mark_applied,
                notices,
            } => {
                for notice in notices {
                    if notice.code == "plugins_deferred" {
                        let stored = self.emitter.retain_notice(self.env.store(), notice.clone());
                        match stored.await {
                            Ok(()) => continue,
                            Err(error) => tracing::warn!(%error, "tool list warning not kept"),
                        }
                    }
                    self.emitter.emit(EventKind::Notice { notice });
                }
                if mark_applied {
                    let fingerprint = self.live.plugins.fingerprint.lock().clone();
                    super::plugins::mark_applied(&self.live, generation, fingerprint);
                    self.announce_plugins();
                }
                return Ok(());
            }
            super::plugins::Prepared::ManagedRestart { known, notices } => {
                let reaped = self.reap_managed_stdio().await;
                for notice in notices {
                    self.emitter.emit(EventKind::Notice { notice });
                }
                return if known && reaped && self.can_restart_for_plugins() {
                    Err(CallError::Reopen)
                } else {
                    Err(resolve_restart_required(false, MANAGED_RESTART))
                };
            }
            super::plugins::Prepared::RestartRequired { notices, reason } => {
                for notice in notices {
                    self.emitter.emit(EventKind::Notice { notice });
                }
                return Err(resolve_restart_required(
                    self.can_restart_for_plugins(),
                    reason,
                ));
            }
            super::plugins::Prepared::Switch {
                generation,
                change,
                set,
                notices,
                route_guards,
                restart,
            } => (generation, change, set, notices, route_guards, restart),
        };
        for notice in notices {
            self.emitter.emit(EventKind::Notice { notice });
        }
        let fingerprint = set.fingerprint.clone();
        let roots = set.roots.len();
        let handle = Arc::clone(&self.live.handle);
        let applied = if let Some(reason) = restart {
            Err(HarnessError::Unsupported(reason))
        } else {
            self.drive(async move { handle.apply_plugins(set).await }, CALL_TIMEOUT)
                .await
        };
        match (&applied, change) {
            (Ok(()), Some(change)) => {
                if let Err(error) = change.commit().await {
                    return Err(self.indeterminate_plugins(&error.message));
                }
            }
            (Err(error @ HarnessError::Timeout(_)), change) => {
                if let Some(change) = change {
                    change.retain_both_pins();
                }
                return Err(self.indeterminate_plugins(&error.to_string()));
            }
            (_, change) => super::plugins::discard_change(change).await,
        }
        match applied {
            Ok(()) => {
                if let Some(admitted) = &mut self.admitted {
                    admitted.replace_mcp_routes(route_guards);
                }
                super::plugins::mark_applied(&self.live, generation, Some(fingerprint));
                self.live
                    .plugins
                    .loads_plugins
                    .store(roots > 0, Ordering::Release);
                self.emitter.emit(EventKind::Notice {
                    notice: super::plugins::applied_notice(roots),
                });
                self.announce_plugins();
                Ok(())
            }
            Err(HarnessError::Closed) => Err(CallError::Gone),
            Err(HarnessError::Unsupported(_)) => {
                // Restart + resume with the new set, if that loses nothing.
                if self.can_restart_for_plugins() {
                    Err(CallError::Reopen)
                } else {
                    self.emitter.emit(EventKind::Notice {
                        notice: Notice {
                            severity: Severity::Warning,
                            code: "plugins_deferred".into(),
                            message: "the plugin selection needs a restart of the agent, which is busy with background work; it applies when the session next restarts".into(),
                            limit: None,
                            compaction: None,
                        },
                    });
                    Ok(())
                }
            }
            Err(error) => {
                self.plugin_failure_notice(&error.to_string());
                Ok(())
            }
        }
    }

    fn plugin_failure_notice(&mut self, reason: &str) {
        tracing::warn!(session = %self.id, error = %reason, "switching plugins failed");
        self.emitter.emit(EventKind::Notice {
            notice: super::plugins::notice(
                Severity::Warning,
                "plugins_failed",
                format!("the plugin selection could not be applied: {reason}"),
            ),
        });
    }

    fn indeterminate_plugins(&mut self, reason: &str) -> CallError {
        self.plugins_indeterminate = true;
        self.plugin_failure_notice(reason);
        self.plugin_restart_required()
    }

    fn plugin_restart_required(&self) -> CallError {
        if self.can_restart_for_plugins() {
            return CallError::Reopen;
        }
        let action = if self.live.resumable.load(Ordering::Relaxed) {
            "Wait for background work and delegates to finish and retry, or stop and resume the session."
        } else {
            "This session cannot resume. Stop it and start a new session."
        };
        resolve_restart_required(false, format!("The loaded plugin set is unknown. {action}"))
    }

    fn can_restart_for_plugins(&self) -> bool {
        self.live.resumable.load(Ordering::Relaxed)
            && !self.live.background.load(Ordering::Relaxed)
            && self.live.delegates.load(Ordering::Relaxed) == 0
            && self.live.handle.parkable()
    }
}

fn resolve_restart_required(can_restart: bool, reason: impl Into<String>) -> CallError {
    if can_restart {
        CallError::Reopen
    } else {
        let refused = ServiceError::conflict(reason);
        refused.unsent(UnsentCause::SettingsRefused).into()
    }
}

impl Actor {
    /// Brings the harness up to date with the row's permission mode, model
    /// and reasoning effort, right before a turn starts (see
    /// `sessions::settings`). `Err(Reopen)` asks the caller to park and resume
    /// the session; any other problem is reported as a notice and the turn
    /// goes ahead — except that a turn never runs with more autonomy than
    /// the row says.
    async fn settle_settings(&mut self) -> Result<(), CallError> {
        use super::settings::{Applied, Plan, plan};
        let wanted = Applied::wanted(&self.live.row.lock());
        // The mode first, whatever the model and effort need: every path
        // below (a restart included) must pass its "never looser" check.
        let mode_waits = self.settle_mode(&wanted).await?;
        let applied = self.live.settings.lock().clone();
        if wanted.speed == fleet_core::SessionSpeed::Ultrafast {
            let row = self.live.row.lock().clone();
            let driver = self.env.driver_for(row.harness.kind)?;
            super::settings::check_speed(
                &*driver,
                &self.env.deps.config.agent_build,
                &row.harness,
                row.model.as_deref(),
                row.endpoint.is_some(),
                wanted.speed,
            )
            .await?;
        }
        let mut now = applied;
        // Normal and Fast do not depend on model admission. Apply them even
        // if a model reset must wait for a restart. Ultrafast waits until the
        // validated model is the one the live harness actually runs.
        if wanted.speed != fleet_core::SessionSpeed::Ultrafast || wanted.model == now.model {
            self.switch_speed(wanted.speed, &mut now).await?;
        }
        let (model, effort) = match plan(&wanted, &now) {
            Plan::Nothing => (None, fleet_core::Change::Keep),
            Plan::Restart => return self.settings_restart(&wanted, &now),
            Plan::Switch { model, effort } => (model, effort),
        };
        if let Some(model) = model {
            // The endpoint profile renames models for the upstream; a switch
            // is renamed like the model the session opened with
            // (`model_override`), or the next turn would ask for an id the
            // account behind the endpoint does not serve.
            let sent = self
                .live
                .endpoint_models
                .as_ref()
                .and_then(|map| map.get(&model))
                .cloned()
                .unwrap_or_else(|| model.clone());
            let handle = Arc::clone(&self.live.handle);
            let result = self
                .drive(async move { handle.set_model(sent).await }, CALL_TIMEOUT)
                .await;
            match result {
                Ok(()) => now.model = Some(model),
                Err(HarnessError::Closed) => return Err(CallError::Gone),
                Err(HarnessError::Unsupported(_)) => {
                    return self.settings_restart(&wanted, &now);
                }
                Err(e) => {
                    if wanted.speed == fleet_core::SessionSpeed::Ultrafast {
                        return Err(e.into());
                    }
                    self.settings_failed("model", &e);
                    now.model = wanted.model.clone();
                }
            }
        }
        self.switch_speed(wanted.speed, &mut now).await?;
        if !effort.is_keep() {
            let effort = effort.value().cloned();
            let handle = Arc::clone(&self.live.handle);
            let result = self
                .drive(
                    {
                        let effort = effort.clone();
                        async move { handle.set_reasoning_effort(effort).await }
                    },
                    CALL_TIMEOUT,
                )
                .await;
            match result {
                Ok(()) => now.effort = effort,
                Err(HarnessError::Closed) => return Err(CallError::Gone),
                Err(HarnessError::Unsupported(_)) => {
                    // What was switched so far stays switched.
                    self.live.set_applied_settings(now.clone());
                    return self.settings_restart(&wanted, &now);
                }
                Err(e) => {
                    self.settings_failed("reasoning effort", &e);
                    now.effort = wanted.effort.clone();
                }
            }
        }
        self.live.set_applied_settings(now.clone());
        if mode_waits {
            // A looser mode still waits for a restart: say so (once).
            return self.settings_restart(&wanted, &now);
        }
        self.settings_deferred = None;
        Ok(())
    }

    /// Apply and remember speed before another setting can defer a restart.
    async fn switch_speed(
        &mut self,
        speed: fleet_core::SessionSpeed,
        now: &mut super::settings::Applied,
    ) -> Result<(), CallError> {
        // Also retain a successful model switch if setting speed fails.
        self.live.set_applied_settings(now.clone());
        if speed != now.speed {
            let handle = Arc::clone(&self.live.handle);
            self.drive(async move { handle.set_speed(speed).await }, CALL_TIMEOUT)
                .await?;
            now.speed = speed;
            self.live.set_applied_settings(now.clone());
        }
        Ok(())
    }

    /// Brings the harness to the row's permission mode before a turn.
    /// Normally that happened when it was asked for (`edit`); here when it
    /// could not happen in place, or the harness took it back.
    ///
    /// `Err(Reopen)` when a restart can apply it; `Err` (conflict) when the
    /// harness runs a looser mode than the row and cannot restart, since a
    /// turn never runs with more autonomy than the session is set to;
    /// `Ok(true)` when a looser mode must wait for the next restart (the turn
    /// runs stricter than asked, which is safe); `Ok(false)` when the mode is
    /// applied.
    async fn settle_mode(&mut self, wanted: &super::settings::Applied) -> Result<bool, CallError> {
        // A process of this open is held below the session's floor: a pooled
        // neighbour was lowered on it, or, on a pooled
        // harness, this session was lowered and raised again (an agent that
        // refused a switch to plan, or raised itself). Restart
        // it onto a fresh process for its own mode when that loses nothing.
        // The reopen binds new processes, so this happens once. A session
        // that cannot restart, or is mid-turn, keeps the lower floor until
        // it can.
        let applied = self.live.settings.lock().clone();
        if self.live.process_held_below_floor() && self.restart_blocker().is_none() {
            self.note_resets(wanted, &applied);
            return Err(CallError::Reopen);
        }
        // A withdrawal the harness made may still be queued as an event:
        // read it now, before the restart check (events wait behind
        // commands).
        if let Some(at_open) = self.live.handle.automatic_withdrawal() {
            self.on_automatic_withdrawn(at_open);
        }
        if wanted.mode == PermissionMode::FullAccess
            && self.full_access_restart
            && self.restart_blocker().is_none()
        {
            // Automatic authority comes back only from a restart or reopen.
            self.note_resets(wanted, &applied);
            return Err(CallError::Reopen);
        }
        if applied.mode == wanted.mode {
            return Ok(false);
        }
        let error = match self.switch_mode(wanted.mode).await {
            Ok(()) => return Ok(false),
            Err(HarnessError::Closed) => return Err(CallError::Gone),
            Err(e) => e,
        };
        self.automatic_withdrawn = true;
        if !matches!(error, HarnessError::Unsupported(_)) {
            self.settings_failed("permission mode", &error);
        }
        // A restart opens the harness in the row's mode.
        if self.restart_blocker().is_none() {
            self.note_resets(wanted, &applied);
            return Err(CallError::Reopen);
        }
        if !applied.mode.within(wanted.mode) {
            return Err(ServiceError::conflict(format!(
                "the agent still runs in {} and could not be switched to {} or restarted; stop and resume the session",
                mode_name(applied.mode),
                mode_name(wanted.mode)
            ))
            .unsent(UnsentCause::SettingsRefused)
            .into());
        }
        Ok(true)
    }

    /// The harness cannot take the new model or effort in place: restart it
    /// from the row when that loses nothing, else say why it waits.
    ///
    /// A change that waits is **not** recorded as applied: the next turn asks
    /// again (the session may have become parkable), and a restart reads the
    /// row anyway. The notice is published once per wanted value.
    fn settings_restart(
        &mut self,
        wanted: &super::settings::Applied,
        applied: &super::settings::Applied,
    ) -> Result<(), CallError> {
        let Some(blocker) = self.restart_blocker() else {
            self.note_resets(wanted, applied);
            return Err(CallError::Reopen);
        };
        if wanted.speed != applied.speed {
            return Err(ServiceError::conflict(format!(
                "the speed needs the selected model, which cannot be applied because the agent {blocker}; stop and resume the session"
            )).unsent(UnsentCause::SettingsRefused).into());
        }
        // A harness that confirms its model must not run a prompt on a model
        // the row no longer names: the send is refused, with the reason.
        if self.live.handle.confirms_settings() {
            return Err(ServiceError::conflict(format!(
                "the new model or reasoning effort needs a restart of the agent, which {blocker}; \
                 nothing was sent: choose a model, or stop and resume the session"
            ))
            .unsent(UnsentCause::SettingsRefused)
            .into());
        }
        if self.settings_deferred.as_ref() != Some(wanted) {
            self.settings_deferred = Some(wanted.clone());
            self.emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "settings_deferred".into(),
                    message: format!(
                        "the new model, reasoning effort or permission mode needs a restart of the agent, which {blocker}; it applies when the session next restarts"
                    ),
                    limit: None,
                    compaction: None,
                },
            });
        }
        Ok(())
    }

    /// Why a restart of the harness would lose something or fail, worded to
    /// finish "...needs a restart of the agent, which ...": `None` when it is
    /// safe to park and resume.
    fn restart_blocker(&self) -> Option<&'static str> {
        if !self.live.resumable.load(Ordering::Relaxed) {
            Some("cannot be resumed once it is stopped")
        } else if self.live.background.load(Ordering::Relaxed)
            || self.live.delegates.load(Ordering::Relaxed) > 0
        {
            Some("is busy with background work")
        } else if !self.live.handle.parkable() {
            Some("cannot be parked right now")
        } else {
            None
        }
    }

    /// A restart that resets a setting must not leave it to the harness:
    /// where resuming may bring back the old value, the next open selects the
    /// catalog default itself (see `HarnessDriver::resume_keeps_settings`).
    fn note_resets(&self, wanted: &super::settings::Applied, applied: &super::settings::Applied) {
        let resets = super::settings::Resets::between(wanted, applied);
        if resets.is_empty() {
            return;
        }
        let row = self.live.row.lock();
        let keeps = self
            .env
            .drivers
            .get(row.harness.kind)
            .is_some_and(|d| d.resume_keeps_settings(row.harness.agent.as_deref()));
        if keeps {
            self.env.resets.note(self.id, resets);
        }
    }

    fn settings_failed(&mut self, what: &str, error: &HarnessError) {
        tracing::warn!(session = %self.id, %error, "switching the {what} failed");
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "settings_failed".into(),
                message: format!("the {what} could not be changed: {error}"),
                limit: None,
                compaction: None,
            },
        });
    }

    /// Holds fleet's record of `input` (sent for `turn`) until the harness's
    /// user item for it appears. Built before the dispatch, with no await.
    /// In Focus Mode, then adds the note at the end of `input`: after the
    /// record, so no record, handoff or replay ever holds it. `joined` puts
    /// it at the end of the last text block instead of a block of its own
    /// (a steered report must stay one text block for Codex).
    fn expect_echo(
        &mut self,
        turn: TurnId,
        input: &mut TurnInput,
        provenance: &Provenance,
        kind: EchoKind,
    ) {
        // No mail or report in front, and not the note below.
        let text = crate::broker::whole_text(input);
        input.meta.set_quote(&text[..scrub::cut_end(&text, 80)]);
        let Some(record) = sent_record(turn, input, provenance) else {
            return;
        };
        self.prune_echoes_owed();
        // An empty input gets none: a note that is alone stays in the transcript.
        if self.focus_note_on() && !input.content.is_empty() {
            let last = input
                .content
                .iter_mut()
                .rev()
                .find_map(|block| match block {
                    ContentBlock::Text { text } if kind == EchoKind::JoinedReport => Some(text),
                    _ => None,
                });
            match last {
                Some(text) => {
                    text.push_str("\n\n");
                    text.push_str(super::focus::NOTE);
                }
                None => input.content.push(ContentBlock::Text {
                    text: super::focus::NOTE.to_owned(),
                }),
            }
        }
        // Send order, fixed now: proofs can arrive in another order. Clock
        // based, so it stays above the `n` of records stored before a restart.
        let now = u64::try_from(Timestamp::now().as_millis()).unwrap_or(0);
        self.last_input_n = now.max(self.last_input_n + 1);
        // Kept from here, not from the proof: an item can come again when its record is gone.
        // Also under the id that the notice of a lost start has (`held_input_notice`).
        let start = (kind == EchoKind::Start).then(|| ItemId::from_uuid(turn.as_uuid()));
        let ids = [Some(record.echo), start].into_iter().flatten();
        let sources = ids.filter_map(|id| Some((id, record.source.clone()?)));
        self.recent_sources.extend(sources);
        let over = self.recent_sources.len().saturating_sub(MAX_RECENT_SOURCES);
        self.recent_sources.drain(..over);
        self.echoes_owed.push(Owed {
            sent: Instant::now(),
            after_seq: self.emitter.seq(),
            n: self.last_input_n,
            record,
            mail: None,
        });
        // A missing record is safe; the oldest goes first past either cap.
        while self.echoes_owed.len() > MAX_ECHOES_OWED
            || self.echoes_owed.iter().map(Owed::bytes).sum::<usize>() > MAX_ECHOES_OWED_BYTES
        {
            self.echoes_owed.remove(0);
        }
    }

    /// Whether this session's inputs carry the Focus Mode note: Focus Mode is
    /// on and its harness has the focused-response tool.
    fn focus_note_on(&self) -> bool {
        self.live.fleet_tools && {
            let row = self.live.row.lock();
            row.focus && !super::focus::old_codex_thread(&row)
        }
    }

    /// Who sent the input whose user item is `item`, while fleet still holds
    /// its record (owed, or among the newest stored). O(64) at most.
    fn source_of_echo(&self, item: ItemId) -> Option<SentSource> {
        self.echoes_owed
            .iter()
            .find(|o| o.record.echo == item)
            .and_then(|o| o.record.source.clone())
            .or_else(|| {
                self.recent_sources
                    .iter()
                    .rev()
                    .find(|(id, _)| *id == item)
                    .map(|(_, source)| source.clone())
            })
    }

    /// Publishes the stored item again, now with the source of its proved send
    /// record.
    async fn correct_item(&mut self, id: ItemId) {
        if self.pending.get(id).is_some() {
            self.flush_items().await;
        }
        let session = self.id;
        let store = self.env.store();
        let read = async {
            // Everything queued before, the send record included, commits.
            store.flush().await?;
            store
                .read(move |conn| fleet_store::items::get(conn, session, id))
                .await
        };
        match read.await {
            Ok(Some(row)) if row.item.source.is_some() => {
                self.emitter
                    .emit(EventKind::ItemUpserted { item: row.item });
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(session = %self.id, %error, "reading a user item for its source failed");
            }
        }
    }

    /// The harness refused the input whose echo is `echo`: never recorded.
    fn forget_echo(&mut self, echo: ItemId) {
        self.echoes_owed.retain(|o| o.record.echo != echo);
    }

    /// Drops tentative records whose proof never came in time: a missing
    /// record is safe (the next harness gets less), a guessed one is not.
    fn prune_echoes_owed(&mut self) {
        self.echoes_owed
            .retain(|owed| owed.sent.elapsed() < ECHO_PROOF_DEADLINE);
    }

    fn own_acp_mail(
        &mut self,
        echo: Option<ItemId>,
        worker: bool,
        carrier: &mut Option<Box<dyn super::hooks::TurnClaim>>,
        ending: bool,
    ) -> bool {
        let Some(receipt) = self
            .acp_mail_receipt
            .as_mut()
            .filter(|r| Some(r.echo) == echo)
        else {
            return false;
        };
        *receipt.claim.get_mut() = if worker {
            receipt.mail.transfer_worker()
        } else {
            carrier.take()
        };
        self.finish_acp_mail(ending)
    }

    fn on_acp_mail_receipt(&mut self, echo: ItemId, verdict: MailVerdict) {
        if let Some(receipt) = self.acp_mail_receipt.as_mut()
            && receipt.echo == echo
            && receipt.verdict.is_none()
        {
            receipt.verdict = Some(verdict);
            receipt
                .mail
                .observe(MailEvidence::Receipt(receipt.submission, verdict));
            self.finish_acp_mail(false);
        }
    }

    fn finish_acp_mail(&mut self, ending: bool) -> bool {
        let Some(mut receipt) = self.acp_mail_receipt.take_if(|receipt| {
            (ending || receipt.verdict.is_some()) && receipt.claim.get_mut().is_some()
        }) else {
            return false;
        };
        let Some(claim) = receipt.claim.get_mut().take() else {
            return false;
        };
        let verdict = receipt.verdict.unwrap_or(MailVerdict::Unknown);
        match verdict {
            MailVerdict::Sent => claim.commit(),
            MailVerdict::Refused => claim.provider_refused(),
            MailVerdict::Cancelled | MailVerdict::Unknown => {
                let wake_tail = verdict == MailVerdict::Cancelled
                    && !ending
                    && !self.finished
                    && self.closing.is_none()
                    && !self.env.is_closing();
                claim.retire_unknown_mail(wake_tail);
                self.emitter.emit(EventKind::Notice {
                    notice: Notice {
                        severity: Severity::Warning,
                        code: "delivery_unknown".into(),
                        message:
                            "Queued mail delivery is unknown. The mail will not be sent again."
                                .into(),
                        limit: None,
                        compaction: None,
                    },
                });
                return true;
            }
        }
        false
    }

    /// The harness settled the input sent with `echo`: with `item` (its own
    /// user item for it) it took it, and fleet's record is stored, naming
    /// that item; without, it did not, and nothing is recorded.
    async fn on_input_settled(&mut self, echo: ItemId, item: Option<ItemId>) {
        self.prune_echoes_owed();
        // The proof of which item is the prompt: the mark moves to the item
        // the harness reported. When that is not the echo, a naming-only write
        // names the turn if the item is already stored (its write may have
        // come first); otherwise the item's own write names it.
        if let Some(item) = item
            && let Some(turn) = self.prompt_marks.settled(echo, item)
            // The echo itself was marked at dispatch, before any item: its own
            // write names the turn, so only another item needs this write.
            && item != echo
        {
            self.name_turn(turn, item);
        }
        let mut cmds = Vec::new();
        let mut recorded_turn = None;
        if let Some(at) = self.echoes_owed.iter().position(|o| o.record.echo == echo) {
            let Owed {
                after_seq,
                n,
                record: mut input,
                mail,
                ..
            } = self.echoes_owed.remove(at);
            if let Some((mail, submission)) = mail {
                let verdict = if item.is_some() {
                    MailVerdict::Sent
                } else {
                    MailVerdict::Refused
                };
                mail.observe(MailEvidence::Receipt(submission, verdict));
            }
            if let Some(item) = item {
                input.echo = item;
                recorded_turn = Some(input.turn);
                if let Some(source) = &input.source {
                    if self.recent_sources.len() >= MAX_RECENT_SOURCES {
                        self.recent_sources.pop_front();
                    }
                    self.recent_sources.push_back((item, source.clone()));
                }
                cmds.push(WriteCmd::RecordInput {
                    session: self.id,
                    after_seq,
                    n,
                    input,
                });
            }
        }
        // The input that carried a handoff's context: its proof clears `due`
        // in the same transaction as its send record (step 8); a "not taken"
        // keeps `due` owed (7′). The live row changes only once the batch is
        // stored (retried once; else the actor exits fail-closed).
        let settled = {
            let row = self.live.row.lock();
            let hit = row
                .handoff
                .as_ref()
                .is_some_and(|state| state.due_sent == Some(echo));
            hit.then(|| {
                let mut next = row.clone();
                let harness = next.harness.clone();
                let native = next.native.id.clone();
                let endpoint = next.endpoint;
                if let Some(state) = next.handoff.as_mut() {
                    state.due_sent = None;
                    if item.is_some() {
                        state.due = None;
                        // Only the conversation this open resumed is spent:
                        // one it opened fresh beside (another endpoint) stays.
                        state.earlier.retain(|e| {
                            !(e.harness == harness
                                && native.is_some()
                                && e.native.id == native
                                && e.endpoint == endpoint)
                        });
                    }
                }
                if fleet_core::handoff::is_absent(&next.handoff) {
                    next.handoff = None;
                }
                next
            })
        };
        if self.requires_history_checkpoint
            && let Some(turn) = recorded_turn
        {
            self.checkpoint_buffered_history(Some(turn)).await;
        }
        let Some(next) = settled else {
            let cmd = match cmds.len() {
                0 => return,
                1 => cmds.swap_remove(0),
                _ => WriteCmd::Batch(cmds),
            };
            let written = if self.requires_history_checkpoint {
                self.env.store().write(cmd).await.map(|_| ())
            } else {
                self.env.store().write_nowait(cmd).await
            };
            if let Err(error) = written {
                self.fail_history_write_for(recorded_turn).await;
                tracing::warn!(session = %self.id, %error, "recording a sent input failed");
            }
            if self.buffered_history.is_some()
                && recorded_turn.is_some_and(|turn| !self.has_turn(turn))
            {
                self.flush_items().await;
            }
            return;
        };
        cmds.push(WriteCmd::UpsertSession(next.clone()));
        let mut stored = false;
        for _ in 0..2 {
            if !self.settle_fault()
                && self
                    .env
                    .store()
                    .write(WriteCmd::Batch(cmds.clone()))
                    .await
                    .is_ok()
            {
                stored = true;
                break;
            }
        }
        if !stored {
            self.fail_history_write_for(recorded_turn).await;
            tracing::error!(session = %self.id, "settling a handoff context send failed");
            Box::pin(self.fail_closed(None)).await;
            return;
        }
        if item.is_some()
            && let Some(run) = self.handoff_run.as_mut()
        {
            run.impacted.clear();
        }
        *self.live.row.lock() = next.clone();
        self.env.bus().publish(EventBody::SessionUpserted(next));
        if self.buffered_history.is_some() && recorded_turn.is_some_and(|turn| !self.has_turn(turn))
        {
            self.flush_items().await;
        }
    }

    /// Publishes the session's plugin state after the harness caught up.
    fn announce_plugins(&self) {
        let session = self.live.row.lock().clone();
        let env = Arc::clone(&self.env);
        tokio::spawn(async move {
            if let Ok(Some(record)) = env.deps.plugins.session_selection(session.id).await {
                env.bus().publish(EventBody::SessionPlugins(
                    env.plugins_info_of(&session, record),
                ));
            }
        });
    }

    async fn submit_report_steer(&mut self, command: ReportSteerCmd) {
        let ReportSteerCmd { mut request, reply } = command;
        if self.provider_turn.is_some() {
            let _ = reply.send(Ok(ReportSteerOutcome::HeldForProviderEnd));
            return;
        }
        let Some(owner) = self
            .owned_turn
            .as_deref()
            .filter(|owner| owner.stamp.turn == request.turn)
        else {
            let _ = reply.send(Ok(ReportSteerOutcome::Resolved(
                steer::Resolution::Released,
            )));
            return;
        };
        if reply.is_closed()
            || self.report_steer.is_some()
            || !self.has_turn(request.turn)
            || self.closing.is_some()
            || self.compact_hold.is_some()
            || (request.method == steer::Method::NativeWait && self.native_wait.is_none())
            || !(request.claim)()
            || request.started.swap(true, Ordering::AcqRel)
        {
            let _ = reply.send(Ok(ReportSteerOutcome::Resolved(
                steer::Resolution::Released,
            )));
            return;
        }
        let steer = RequestId::new();
        let identity = steer::Identity {
            parent: self.id,
            owner: owner.key,
            stamp: owner.stamp,
            steer: steer.as_uuid(),
            method: request.method,
            operation: uuid::Uuid::now_v7(),
        };
        let store = &self.env.deps.store;
        let deadline = std::time::Instant::now() + STEER_WRITE_BUDGET;
        let actor_claim = Arc::clone(&request.claim);
        let grant = store.write_if(
            WriteCmd::Batch(vec![
                steer_write(steer::Write::Reserve {
                    identity,
                    reports: request.reports.clone(),
                }),
                steer_write(steer::Write::Submit(identity)),
            ]),
            move || std::time::Instant::now() < deadline && actor_claim(),
        );
        let committed = tokio::time::timeout(STEER_WRITE_BUDGET, grant).await;
        let not_submitted = match request.method {
            steer::Method::NativeWait => steer::Verdict::NativeWaitNotSubmitted,
            steer::Method::CodexTransport => steer::Verdict::CodexTransportNotReached,
        };
        let verdict = match committed {
            Ok(Ok(_)) if !reply.is_closed() && (request.claim)() => {
                let echo = ItemId::new();
                request.input.meta.set_echo(echo);
                // The harness's copy carries the note; the input the delivery
                // record keeps does not.
                let mut sent = request.input.clone();
                self.expect_echo(
                    request.turn,
                    &mut sent,
                    &Provenance::System,
                    EchoKind::JoinedReport,
                );
                let result = tokio::time::timeout(
                    CALL_TIMEOUT,
                    self.live.handle.steer_report(request.turn, steer, sent),
                )
                .await;
                if !matches!(result, Ok(Err(_))) {
                    self.report_steer = Some(Box::new(PendingReportSteer {
                        identity,
                        acceptance: Acceptance {
                            parent: self.id,
                            target: InputTarget {
                                turn: request.turn,
                                steer: Some(identity.steer),
                            },
                            input: request.input,
                            reports: request.reports,
                        },
                        reply,
                    }));
                    return;
                }
                self.forget_echo(echo);
                not_submitted
            }
            Ok(Err(error)) if !matches!(error, fleet_store::StoreError::Closed) => {
                let _ = reply.send(Ok(ReportSteerOutcome::Refused));
                return;
            }
            _ => not_submitted,
        };
        let result = self.resolve_report_steer(identity, verdict).await;
        self.note_report_steer_result(identity, &request.reports, result);
        let _ = reply.send(Ok(ReportSteerOutcome::Resolved(result)));
    }

    async fn commit_report_echo(&mut self, turn: TurnId, steer: RequestId) {
        let Some(pending) = self.report_steer.as_ref() else {
            return;
        };
        if !self.has_turn(turn)
            || pending.identity.turn() != turn
            || pending.identity.steer != steer.as_uuid()
        {
            return;
        }
        let Some(pending) = self.report_steer.take() else {
            return;
        };
        let PendingReportSteer {
            identity,
            acceptance,
            reply,
        } = *pending;
        let reports = acceptance.reports.clone();
        let write = self.env.deps.store.write(steer_write(steer::Write::Echo {
            identity,
            acceptance,
        }));
        let result = if matches!(
            tokio::time::timeout(STEER_WRITE_BUDGET, write).await,
            Ok(Ok(_))
        ) {
            steer::Resolution::Accepted
        } else {
            self.resolve_report_steer(identity, steer::Verdict::Unresolved)
                .await
        };
        self.note_report_steer_result(identity, &reports, result);
        let _ = reply.send(Ok(ReportSteerOutcome::Resolved(result)));
    }

    /// `ended`: the provider ended the turn, well or not. Its reports can go one more time then.
    /// Else the session closes, or the turn can still run: they stay unresolved.
    async fn finish_report_steer(&mut self, ended: bool) {
        if let Some(pending) = self.report_steer.take() {
            let verdict = if ended {
                steer::Verdict::CodexEndedWithoutEcho
            } else {
                steer::Verdict::Unresolved
            };
            if ended {
                let store = self.env.deps.store.clone();
                let shutdown = self.env.deps.shutdown.clone();
                let identity = pending.identity;
                tokio::spawn(async move {
                    let command = steer_write(steer::Write::Resolve { identity, verdict });
                    let mut write = std::pin::pin!(store.write(command));
                    let release = async {
                        let result = tokio::select! {
                            result = &mut write => result,
                            () = tokio::time::sleep(STEER_WRITE_BUDGET) => {
                                tracing::warn!(parent = %identity.parent, "Codex report release still pending");
                                write.await
                            }
                        };
                        if result.is_err() {
                            let read = store.read(move |conn| steer::resolution(conn, identity));
                            let resolution = read.await.ok().flatten();
                            return resolution.unwrap_or(steer::Resolution::Unresolved);
                        }
                        steer::Resolution::Released
                    };
                    if let Some(result) = shutdown.run_until_cancelled(release).await {
                        let outcome = match result {
                            steer::Resolution::Released => ReportSteerOutcome::ReleasedWithoutEcho,
                            other => ReportSteerOutcome::Resolved(other),
                        };
                        let _ = pending.reply.send(Ok(outcome));
                    }
                });
                return;
            }
            let result = self.resolve_report_steer(pending.identity, verdict).await;
            self.note_report_steer_result(pending.identity, &pending.acceptance.reports, result);
            let _ = pending.reply.send(Ok(ReportSteerOutcome::Resolved(result)));
        }
    }

    fn note_report_steer_result(
        &mut self,
        identity: steer::Identity,
        reports: &[GenerationId],
        result: steer::Resolution,
    ) {
        let turn = identity.turn();
        if result == steer::Resolution::Unresolved && self.has_turn(turn) {
            self.unresolved_report_turn = Some(turn);
            if identity.method == steer::Method::NativeWait
                && let Some(hooks) = self.env.hooks()
            {
                hooks.report_steer_unresolved(self.id, turn, reports);
            }
        }
    }

    async fn resolve_report_steer(
        &self,
        identity: steer::Identity,
        verdict: steer::Verdict,
    ) -> steer::Resolution {
        let store = &self.env.deps.store;
        let write = store.write(steer_write(steer::Write::Resolve { identity, verdict }));
        if matches!(
            tokio::time::timeout(STEER_WRITE_BUDGET, write).await,
            Ok(Ok(_))
        ) {
            return match verdict {
                steer::Verdict::Unresolved => steer::Resolution::Unresolved,
                _ => steer::Resolution::Released,
            };
        }
        let read = store.read(move |conn| steer::resolution(conn, identity));
        tokio::time::timeout(STEER_WRITE_BUDGET, read)
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
            .unwrap_or(steer::Resolution::Unresolved)
    }

    fn check_steer_available(&self) -> Result<(), CallError> {
        if !self.is_busy() {
            return Err(ServiceError::conflict("no turn is running to steer")
                .not_sent()
                .into());
        }
        // A compaction takes no message: an explicit steer would start a new
        // turn after the summary, or be lost. Internal and scheduled steers
        // keep their established delivery paths.
        if self.compact_hold.is_some() {
            return Err(ServiceError::conflict(format!(
                "session {} is compacting; nothing was sent: send the message (or the answer) when the compaction ends",
                self.id
            ))
            .not_sent()
            .into());
        }
        Ok(())
    }

    /// Checks a direct caller's text after the route's earlier errors.
    fn preflight_explicit_steer(&self, input: &TurnInput) -> Result<(), CallError> {
        self.live
            .handle
            .preflight_compact_command(input)
            .map_err(|error| ServiceError::from(error).not_sent())?;
        if !self.caps.steer_mid_turn {
            return Err(
                ServiceError::unsupported("harness cannot steer a running turn")
                    .with_unsupported_feature("steer_mid_turn")
                    .not_sent()
                    .into(),
            );
        }
        self.live
            .handle
            .preflight_turn(input)
            .map_err(|error| ServiceError::from(error).not_sent().into())
    }

    async fn steer(
        &mut self,
        mut input: TurnInput,
        provenance: &Provenance,
        guard: Option<crate::reach::SendGuard>,
    ) -> Result<(), CallError> {
        self.check_steer_available()?;
        self.check_input_references(&mut input)
            .await
            .map_err(ServiceError::not_sent)?;
        if !self.caps.steer_mid_turn {
            return Err(
                ServiceError::unsupported("harness cannot steer a running turn")
                    .with_unsupported_feature("steer_mid_turn")
                    .not_sent()
                    .into(),
            );
        }
        let turn = self
            .turn
            .as_ref()
            .map(|active| active.id)
            .or_else(|| self.pending_turn.as_ref().map(|(turn, _)| *turn));
        let acp = self.live.row.lock().harness.kind == HarnessKind::Acp;
        let usage_stop = self
            .live
            .row
            .lock()
            .interrupted
            .as_ref()
            .filter(|record| record.cause == InterruptionCause::UsageLimit)
            .map(|record| record.at);
        // As for a turn's last checks: a floor lowered while the guard ran
        // runs it again, and the compare is the last step before `drive`
        // polls the steer.
        // A floor lowered after the guard settled, before the adapter sent
        // the steer, sent nothing: the guard runs again.
        let mut rechecks = 0;
        loop {
            let mut epoch = None;
            if let Some(guard) = &guard {
                // One budget for the guard's reruns and the dispatch's.
                let generation = self
                    .env
                    .deps
                    .credentials
                    .settled_check_within(|| guard(), &mut rechecks)
                    .await
                    .map_err(ServiceError::not_sent)?;
                epoch = Some(self.env.deps.credentials.authority_epoch(generation));
            }
            let handle = Arc::clone(&self.live.handle);
            // As for a turn: recorded when the harness's user item for this
            // steer appears (Codex echoes only a steer it took), dropped on
            // a refusal or when the turn ends.
            let mut input = input.clone();
            let echo = ItemId::new();
            input.meta.set_echo(echo);
            let into = self
                .turn
                .as_ref()
                .map(|t| t.id)
                .or_else(|| self.pending_turn.as_ref().map(|(id, _)| *id));
            self.open_steer((echo, into), provenance, &input).await;
            if let Some(turn) = into {
                self.expect_echo(turn, &mut input, provenance, EchoKind::Steer);
            }
            let was_inflight = std::mem::replace(&mut self.native_write_inflight, true);
            let now = Instant::now();
            let mut proof = acp.then_some(echo);
            let call = async move { handle.steer_checked(input, epoch).await };
            let steered = self
                .drive_until(call, Some(now + CALL_TIMEOUT), &mut proof)
                .await;
            if acp && steered.is_ok() {
                let deadline = now + HANDLE_CALL_BUDGET;
                while proof.is_some() && !self.finished && Instant::now() < deadline {
                    let Ok(Some(event)) =
                        tokio::time::timeout_at(deadline, self.stream.recv()).await
                    else {
                        break;
                    };
                    self.on_events(event, &mut proof).await;
                }
                if proof.is_some() {
                    self.fail_history_write_for(turn).await;
                } else if !self.finished {
                    self.flush_items().await;
                }
            }
            self.native_write_inflight = was_inflight;
            let refused = matches!(
                steered,
                Err(HarnessError::Busy
                    | HarnessError::Unsupported(_)
                    | HarnessError::NotDispatched(_)
                    | HarnessError::Auth(_)
                    | HarnessError::Unavailable(_)
                    | HarnessError::LaunchCancelled)
            );
            let unknown = acp
                && matches!(
                    steered,
                    Err(HarnessError::Timeout(_) | HarnessError::Protocol(_))
                );
            if steered.is_err() && !unknown {
                self.forget_echo(echo);
            }
            self.answer_steer(echo, steered.is_ok()).await;
            let ended = turn.filter(|turn| !self.has_turn(*turn));
            // Nothing went out, so the history of the turn stays complete.
            let unsent = acp && refused || matches!(steered, Err(HarnessError::NotDispatched(_)));
            if !matches!(steered, Err(HarnessError::AuthorityChanged))
                && (steered.is_err() && !unsent || !acp && ended.is_some())
            {
                if ended.is_some() {
                    self.history_quiet = None;
                }
                self.fail_history();
            }
            if let Some(turn) = ended {
                self.settle_history(turn).await;
            }
            match steered {
                Ok(()) => break,
                Err(HarnessError::AuthorityChanged) if rechecks < AUTHORITY_RECHECKS => {
                    rechecks += 1;
                }
                Err(HarnessError::AuthorityChanged) => {
                    return Err(authority_unsettled().not_sent().into());
                }
                Err(error) if refused => return Err(ServiceError::from(error).not_sent().into()),
                Err(error) => return Err(error.into()),
            }
        }
        let cleared = {
            let mut row = self.live.row.lock();
            usage_stop.is_some_and(|at| {
                row.interrupted.as_ref().is_some_and(|record| {
                    record.cause == InterruptionCause::UsageLimit && record.at == at
                }) && row.interrupted.take().is_some()
            })
        };
        if cleared {
            self.publish_row().await;
        }
        self.touch();
        Ok(())
    }

    async fn interrupt(&mut self, ancestor: bool) -> Result<(), CallError> {
        if !self.is_busy() {
            return Err(ServiceError::conflict("no turn is running").into());
        }
        if ancestor {
            self.emit_ancestor_notice(
                "ancestor_interrupted",
                "an ancestor session was interrupted",
            );
        }
        let previous = self.interrupted_turn;
        let turn = self
            .turn
            .as_ref()
            .map(|t| t.id)
            .or_else(|| self.pending_turn.as_ref().map(|(id, _)| *id));
        self.interrupted_turn = turn;
        let handle = Arc::clone(&self.live.handle);
        let result = self
            .drive_history(
                async move { handle.interrupt().await },
                Some(Instant::now() + CALL_TIMEOUT),
            )
            .await;
        if result.is_err() && self.interrupted_turn == turn {
            self.interrupted_turn = previous.filter(|id| self.has_turn(*id));
        }
        let retry = self.interrupt_retry.take();
        result?;
        self.accepted_interrupt = turn.filter(|turn| self.has_turn(*turn));
        if let Some(turn) = turn.filter(|turn| self.accepted_interrupt != Some(*turn))
            && let Some(hooks) = self.env.hooks()
        {
            hooks.cancel_delegate_retry(self.id, turn);
        }
        if let (Some(mark), Some(scheduled)) = (retry, self.env.scheduled()) {
            scheduled.supersede_usage_resume(self.id, mark).await;
            self.live.row.lock().interrupted = None;
            self.interruption_binding = Change::Reset;
            self.publish_row().await;
        }
        Box::pin(self.finish_held_input(true, None)).await;
        self.touch();
        Ok(())
    }

    async fn respond(
        &mut self,
        request: RequestId,
        decision: Decision,
        (origin, source): (OpenOrigin, Option<SentSource>),
        guard: Option<crate::reach::SendGuard>,
    ) -> Result<Option<u64>, CallError> {
        let Some(pending) = self.approvals.iter().find(|p| p.id == request) else {
            return Err(ServiceError::not_found(format!("approval request {request}")).into());
        };
        if pending.responding {
            return Err(ServiceError::conflict("approval response is already in flight").into());
        }
        let decision = pending.vet(decision)?;
        // The offered effect counts, not the claimed one. A no without text and a
        // cancel only take away, so they need no comparison.
        let plain_no = plan::read(&decision) == PlanAnswer::KeepPlanning { feedback: None };
        let guard = guard.filter(|_| !plain_no && decision != Decision::Cancelled);
        #[cfg(test)]
        super::BEFORE_ANSWER_CHECK.pause(self.id).await;
        self.env.check_reopen_guard(guard.as_ref()).await?;
        if pending.plan {
            return self.answer_plan(request, decision, (origin, source)).await;
        }
        if !pending.blocks() {
            // An async question gates nothing in the harness: its answer is
            // an ordinary message from the person.
            if let Some(text) = pending.async_message(&decision) {
                let input = super::ops::answer_input(text, origin, source);
                self.deliver_answer(input.from_origin(InputOrigin::Answer))
                    .await?;
            }
            self.on_approval_resolved(request, decision).await;
            self.touch();
            return Ok(None);
        }
        if let Some(pending) = self.approvals.iter_mut().find(|p| p.id == request) {
            pending.responding = true;
            pending.answered_by = source.filter(|by| by.source == MessageSource::Gui);
        }
        let handle = Arc::clone(&self.live.handle);
        // Keep the request visible until ApprovalResolved, with its response
        // in flight so a mode sweep cannot answer it again.
        let result = self
            .drive_approval(async move { handle.respond(request, decision).await })
            .await;
        if result.is_err()
            && let Some(pending) = self.approvals.iter_mut().find(|p| p.id == request)
        {
            pending.responding = false;
            pending.answered_by = None;
        }
        result?;
        self.touch();
        Ok(None)
    }

    /// Answers a proposed plan (it gates nothing in the harness): implementing
    /// sends [`plan::IMPLEMENT_PROMPT`] as the person's message (the service
    /// has already left plan mode, see `Env::respond`), keeping planning sends
    /// the feedback if there is any, and the request is resolved either way.
    async fn answer_plan(
        &mut self,
        request: RequestId,
        decision: Decision,
        (origin, source): (OpenOrigin, Option<SentSource>),
    ) -> Result<Option<u64>, CallError> {
        // An approved plan waits for the next open to implement it: one
        // answer owns it.
        if self
            .live
            .row
            .lock()
            .pending_plan
            .is_some_and(|p| p.request == request && p.implementing.is_some())
        {
            return Err(ServiceError::conflict(
                "already implementing: the plan was approved, and the agent restarts to implement it",
            )
            .into());
        }
        let answer = plan::read(&decision);
        if matches!(
            &answer,
            PlanAnswer::Implement | PlanAnswer::KeepPlanning { feedback: Some(_) }
        ) {
            self.env
                .check_harness_launch(&self.live.row.lock().harness, origin)?;
        }
        match answer {
            PlanAnswer::Implement => {
                if let Implemented::OnNextOpen(attempt) = self.implement_plan(request).await? {
                    // Resolved by the open that implements it.
                    self.touch();
                    return Ok(Some(attempt));
                }
            }
            PlanAnswer::KeepPlanning {
                feedback: Some(text),
            } => {
                self.deliver_answer(super::ops::answer_input(text, origin, source))
                    .await?;
            }
            PlanAnswer::KeepPlanning { feedback: None } | PlanAnswer::Withdrawn => {}
        }
        self.on_approval_resolved(request, decision).await;
        self.touch();
        Ok(None)
    }

    /// Implements the proposed plan: out of plan mode (back to the mode the
    /// session had before it, capped by a delegating parent's), then
    /// [`plan::IMPLEMENT_PROMPT`] as the person's message. All of it runs in
    /// the actor, so a mode change the person makes meanwhile is ordered
    /// before or after it, never between; and nothing changes when the
    /// session is busy or the parent's mode refuses it. On a harness with one
    /// process per session, a mode that needs the agent restarted (full
    /// access on a process not started in it) is not restored: the session
    /// drops to `Ask` instead, so the implementation starts now. One store
    /// write claims the plan before the turn goes (`PendingPlan::claim`),
    /// and each outcome settles it with another. A turn that did not reach
    /// the harness, or that the harness refused definitely, puts the mode
    /// back and offers the plan again, on the row too. After an ambiguous
    /// start (a timeout, a closed connection) the plan stays answered, with
    /// a `plan_start_unknown` notice, and the answer reports `pending`.
    ///
    /// When the agent must restart first (a pooled agent cannot leave plan
    /// mode in place, or its turn needs a restart for its settings), the
    /// implementation is recorded on the row and done by the next open
    /// ([`Implemented::OnNextOpen`], see `record_implement`).
    async fn implement_plan(&mut self, request: RequestId) -> Result<Implemented, CallError> {
        if self.is_busy() {
            return Err(implement_while_busy().into());
        }
        let (current, before) = {
            let row = self.live.row.lock();
            // Delegates are never offered a plan (they report it).
            debug_assert!(row.parent.is_none(), "a delegate holds no plan");
            (row.permission_mode, row.mode_before_plan)
        };
        let mut switched = None;
        if current == PermissionMode::Plan {
            let target = plan::implement_mode(before, None).map_err(ServiceError::invalid)?;
            let in_place = match self.switch_mode(target).await {
                Ok(()) => Some(target),
                Err(HarnessError::Unsupported(_)) if target != PermissionMode::Ask => {
                    match self.switch_mode(PermissionMode::Ask).await {
                        Ok(()) => Some(PermissionMode::Ask),
                        Err(HarnessError::Unsupported(_)) => None,
                        Err(e) => return Err(e.into()),
                    }
                }
                Err(HarnessError::Unsupported(_)) => None,
                Err(e) => return Err(e.into()),
            };
            // A pooled agent cannot leave plan mode in place: its process has
            // served plan.
            let Some(applied) = in_place else {
                return self
                    .record_implement(
                        request,
                        PlanImplement {
                            target,
                            before,
                            from_plan: true,
                            attempt: 0,
                        },
                    )
                    .await;
            };
            self.persist_mode(applied).await?;
            switched = Some(applied);
        }
        let offered = self
            .live
            .approvals
            .lock()
            .iter()
            .find(|r| r.id == request)
            .cloned();
        // The claim: this attempt's durable implement record,
        // kept with the plan, in one awaited write before the harness can
        // take the turn. A crash from there on leaves the plan uncertain
        // (`PendingPlan::claim`, with `implementing` unset, so an older
        // daemon sees no record to implement): never implemented by an open,
        // and never offered as if nothing had happened. Each outcome below settles the
        // claim with an awaited write; if that write fails, the claim stays.
        let claim = {
            let mut row = self.live.row.lock();
            let target = row.permission_mode;
            row.pending_plan
                .filter(|p| p.request == request)
                .map(|kept| {
                    // The plan as offered: an older claim that a failed clear
                    // left (see `finish_implement`) is replaced.
                    let kept = PendingPlan {
                        implementing: None,
                        claim: None,
                        ..kept
                    };
                    let attempt = next_attempt();
                    row.pending_plan = Some(PendingPlan {
                        claim: Some(PlanImplement {
                            target,
                            before,
                            from_plan: switched.is_some(),
                            attempt,
                        }),
                        ..kept
                    });
                    (kept, attempt, row.clone())
                })
        };
        let (kept, attempt) = match claim {
            Some((kept, attempt, snapshot)) => {
                #[cfg(test)]
                let failing = self.env.fail_claim.take(self.id);
                #[cfg(not(test))]
                let failing = false;
                let claimed = if failing {
                    Err(fleet_store::StoreError::Closed)
                } else {
                    self.env
                        .store()
                        .write(WriteCmd::UpsertSession(snapshot.clone()))
                        .await
                        .map(|_| ())
                };
                if let Err(error) = claimed {
                    // Nothing went to the harness: the plan stays offered (in
                    // plan mode, if the answer had left it).
                    self.live.row.lock().pending_plan = Some(kept);
                    if switched.is_some() {
                        self.restore_plan_mode(before).await;
                    }
                    return Err(CallError::Rejected(error.into()));
                }
                self.env.bus().publish(EventBody::SessionUpserted(snapshot));
                (Some(kept), attempt)
            }
            None => (None, next_attempt()),
        };
        #[cfg(test)]
        self.env.in_place_claim_gate.pause(self.id).await;
        let turn = TurnId::new();
        match self.start_person_turn(turn, implement_prompt()).await {
            // Handed over: the plan is answered.
            Ok(()) => self.settle_claim(None).await,
            // The turn needs a restart of the agent first (its settings, or
            // a pooled process a neighbour drained): the next open
            // implements it, in the mode the row has now. Nothing went to
            // the harness: an ordinary record takes the claim's place, in
            // one write.
            Err(StartFailed {
                error: CallError::Reopen,
                ..
            }) => {
                self.live.row.lock().pending_plan = kept;
                let target = self.live.row.lock().permission_mode;
                let recorded = self
                    .record_implement(
                        request,
                        PlanImplement {
                            target,
                            before,
                            from_plan: switched.is_some(),
                            attempt: 0,
                        },
                    )
                    .await;
                if recorded.is_err() {
                    // The plan stays offered: the row keeps it again.
                    let offered = self.live.row.lock().pending_plan.map(|p| PendingPlan {
                        implementing: None,
                        claim: None,
                        ..p
                    });
                    self.settle_claim(offered.or(kept)).await;
                }
                return recorded;
            }
            // The harness may have taken it: offering the plan again could
            // implement it twice. It stays answered, in the mode
            // it left plan mode for, as `finish_implement` does.
            Err(StartFailed {
                error,
                outcome: StartOutcome::Ambiguous,
            }) => {
                tracing::warn!(session = %self.id, error = %error.into_service(self.id), "an approved plan may not have started");
                self.settle_claim(None).await;
                self.on_approval_resolved(request, implement_decision())
                    .await;
                self.end_attempt(attempt, AttemptOutcome::StartUnknown);
                return Err(super::ops::attempt_pending(attempt, None).into());
            }
            // Nothing reached the harness, or it refused the turn: plan mode
            // back, and the plan waits for an answer again, on the row too.
            Err(StartFailed { error, .. }) => {
                if switched.is_some() {
                    self.restore_plan_mode(before).await;
                }
                self.settle_claim(kept).await;
                return Err(error);
            }
        }
        self.implementing = offered.map(|request| {
            Box::new(Implementing {
                turn,
                request,
                switched_to: switched,
                mode_before: before,
                progressed: false,
            })
        });
        Ok(Implemented::Now)
    }

    /// Records an approved plan for the next open to implement, and parks the
    /// session. One store write holds the new mode and the
    /// record (`PendingPlan::implementing`), so a crash before the next open
    /// keeps both, and that open implements the plan once. A mode change by
    /// the person before it clears the record. While it waits, another answer
    /// to the plan is refused.
    async fn record_implement(
        &mut self,
        request: RequestId,
        implement: PlanImplement,
    ) -> Result<Implemented, CallError> {
        if let Some(blocker) = self.restart_blocker() {
            return Err(ServiceError::conflict(format!(
                "implementing the plan needs a restart of the agent in {}, which {blocker}. The plan stays offered: answer it again when the agent can restart",
                mode_name(implement.target)
            ))
            .into());
        }
        // The restart reopens from the row: keep a pending reset.
        let wanted = super::settings::Applied::wanted(&self.live.row.lock());
        let applied_now = self.live.settings.lock().clone();
        self.note_resets(&wanted, &applied_now);
        let (previous, snapshot) = {
            let mut row = self.live.row.lock();
            let Some(pending) = row.pending_plan.filter(|p| p.request == request) else {
                return Err(ServiceError::not_found(format!("plan request {request}")).into());
            };
            let previous = row.clone();
            if row.permission_mode != implement.target {
                row.set_permission_mode(implement.target);
                self.env
                    .mode_changed(&self.live, previous.permission_mode, &row);
            }
            row.pending_plan = Some(PendingPlan {
                implementing: Some(PlanImplement {
                    attempt: next_attempt(),
                    ..implement
                }),
                ..pending
            });
            (previous, row.clone())
        };
        let attempt = snapshot
            .pending_plan
            .and_then(|p| p.implementing)
            .map_or(0, |i| i.attempt);
        self.live.sync_process_floor();
        if let Err(error) = self
            .env
            .store()
            .write(WriteCmd::UpsertSession(snapshot.clone()))
            .await
        {
            *self.live.row.lock() = previous;
            self.live.sync_process_floor();
            return Err(CallError::Rejected(error.into()));
        }
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        #[cfg(test)]
        self.env.record_gate.pause(self.id).await;
        // The actor exits here; the next open implements the plan.
        let (reply, mut refused) = oneshot::channel();
        #[cfg(test)]
        let failing = self.env.fail_park.take(self.id);
        #[cfg(not(test))]
        let failing = false;
        if failing {
            let _ = reply.send(Err(ServiceError::conflict("test: the park fails").into()));
        } else {
            self.close(CloseMode::Park, ClosePolicy::KeepJobs, reply, None, None)
                .await;
        }
        if let Ok(Err(error)) = refused.try_recv() {
            // No open follows a park that did not happen: the plan waits for
            // an answer again, in the mode the person had.
            self.clear_implement_record().await;
            if implement.from_plan {
                self.restore_plan_mode(implement.before).await;
            }
            return Err(error);
        }
        Ok(Implemented::OnNextOpen(attempt))
    }

    /// Implements the plan an earlier answer recorded (see
    /// `record_implement`), when the session opens. The record goes, and the
    /// plan is answered, in one store write before the harness can take the
    /// turn: a crash from there on never implements it a second time. A turn
    /// the harness definitely refuses offers the plan again (in plan mode,
    /// if the answer had left it).
    async fn finish_implement(&mut self) {
        let Some(pending) = self.live.row.lock().pending_plan else {
            return;
        };
        if let Some(claim) = pending.claim {
            // An in-place claim that a crash left: whether its
            // turn started is not known. No open implements it: the plan is
            // offered again (`reoffer_plan`, above) with a notice that says
            // so, and the person retries on purpose. The claim goes in an
            // awaited write; if that write fails, it stays, and the next
            // open does the same.
            let snapshot = {
                let mut row = self.live.row.lock();
                row.pending_plan = Some(PendingPlan {
                    claim: None,
                    ..pending
                });
                row.clone()
            };
            #[cfg(test)]
            let failing = self.env.fail_settle_claim.take(self.id);
            #[cfg(not(test))]
            let failing = false;
            let cleared = if failing {
                Err(fleet_store::StoreError::Closed)
            } else {
                self.env
                    .store()
                    .write(WriteCmd::UpsertSession(snapshot.clone()))
                    .await
                    .map(|_| ())
            };
            match cleared {
                Ok(()) => self.env.bus().publish(EventBody::SessionUpserted(snapshot)),
                Err(error) => {
                    tracing::warn!(session = %self.id, %error, "clearing an in-place implement claim failed; it stays");
                    self.live.row.lock().pending_plan = Some(pending);
                }
            }
            self.end_attempt(claim.attempt, AttemptOutcome::StartUnknown);
            return;
        }
        let Some(implement) = pending.implementing else {
            return;
        };
        let current = self.live.row.lock().permission_mode;
        if current != implement.target {
            // A mode change clears the record with it; this one is stale.
            self.clear_implement_record().await;
            return;
        }
        // Offered again under the same id, so it resolves like any answer.
        self.reoffer_plan().await;
        let offered = self
            .live
            .approvals
            .lock()
            .iter()
            .find(|r| r.id == pending.request)
            .cloned();
        let Some(offered) = offered else {
            // Its transcript item is gone: `reoffer_plan` said so.
            self.clear_implement_record().await;
            return;
        };
        // The claim: the record goes and the plan is answered, durably, before
        // the harness can take the turn.
        let snapshot = {
            let mut row = self.live.row.lock();
            row.pending_plan = None;
            row.clone()
        };
        #[cfg(test)]
        let failing = self.env.fail_claim.take(self.id);
        #[cfg(not(test))]
        let failing = false;
        let claimed = if failing {
            Err(fleet_store::StoreError::Closed)
        } else {
            self.env
                .store()
                .write(WriteCmd::UpsertSession(snapshot.clone()))
                .await
                .map(|_| ())
        };
        if let Err(error) = claimed {
            // No open follows while this actor is live: drop the record, so
            // the plan waits for an answer again (in plan mode, if the answer
            // had left it), and nothing refuses that answer.
            tracing::warn!(session = %self.id, %error, "claiming an approved plan failed");
            self.live.row.lock().pending_plan = Some(PendingPlan {
                implementing: None,
                ..pending
            });
            if implement.from_plan {
                self.restore_plan_mode(implement.before).await;
            }
            self.sync_pending_plan().await;
            let snapshot = self.live.row.lock().clone();
            self.persist_nowait(WriteCmd::UpsertSession(snapshot)).await;
            self.end_attempt(implement.attempt, AttemptOutcome::OfferedAgain);
            return;
        }
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        #[cfg(test)]
        self.env.implement_claim_gate.pause(self.id).await;
        let turn = TurnId::new();
        let started = self.start_person_turn(turn, implement_prompt()).await;
        let decision = implement_decision();
        if let Err(StartFailed { error, outcome }) = started {
            tracing::warn!(session = %self.id, error = %error.into_service(self.id), "an approved plan did not start");
            if outcome == StartOutcome::Ambiguous {
                // The harness may have taken it: offering the plan again could
                // implement it twice. It stays answered.
                self.on_approval_resolved(pending.request, decision).await;
                self.end_attempt(implement.attempt, AttemptOutcome::StartUnknown);
                return;
            }
            if implement.from_plan {
                self.restore_plan_mode(implement.before).await;
            }
            // Still offered: the row keeps it again.
            self.sync_pending_plan().await;
            self.end_attempt(implement.attempt, AttemptOutcome::OfferedAgain);
            return;
        }
        self.end_attempt(implement.attempt, AttemptOutcome::Implemented);
        self.on_approval_resolved(pending.request, decision).await;
        self.implementing = Some(Box::new(Implementing {
            turn,
            request: offered,
            switched_to: implement.from_plan.then_some(implement.target),
            mode_before: implement.before,
            progressed: false,
        }));
    }

    /// Ends recorded attempt `attempt`: notes the outcome for the answers
    /// that wait for it, and emits the notice that names it.
    fn end_attempt(&mut self, attempt: u64, outcome: AttemptOutcome) {
        self.env.note_attempt(self.id, attempt, outcome);
        self.emitter.emit(EventKind::Notice {
            notice: super::env::attempt_notice(outcome, attempt),
        });
    }

    /// Drops a stale or unusable implement record; the plan, if still
    /// offered, waits for an answer again.
    async fn clear_implement_record(&mut self) {
        let (snapshot, dropped) = {
            let mut row = self.live.row.lock();
            let Some(pending) = row.pending_plan.as_mut() else {
                return;
            };
            let Some(dropped) = pending.implementing.take() else {
                return;
            };
            (row.clone(), dropped.attempt)
        };
        self.persist_nowait(WriteCmd::UpsertSession(snapshot.clone()))
            .await;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        self.end_attempt(dropped, AttemptOutcome::OfferedAgain);
    }

    /// Puts plan mode back after an implementation that did not start,
    /// remembering `before` again as the mode to leave it for.
    async fn restore_plan_mode(&mut self, before: Option<PermissionMode>) {
        if self.switch_mode(PermissionMode::Plan).await.is_err() {
            return;
        }
        let _ = self.persist_mode(PermissionMode::Plan).await;
        // Leaving plan mode forgot it; the plan still waits.
        let snapshot = {
            let mut row = self.live.row.lock();
            row.mode_before_plan = before;
            row.clone()
        };
        self.persist_nowait(WriteCmd::UpsertSession(snapshot.clone()))
            .await;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    /// The implementation turn ended: one that failed before the agent did
    /// anything (the harness refused it) puts plan mode back and offers the
    /// plan again, with a notice.
    async fn implementation_ended(&mut self, turn: TurnId, outcome: &TurnOutcome) {
        let Some(implementing) = self.implementing.take_if(|i| i.turn == turn) else {
            return;
        };
        // Only a definite refusal: a failure that may be retried (a
        // `turn/start` that timed out, a lost connection) may have started the
        // implementation after all, and offering the plan again could have it
        // implemented twice.
        let refused = matches!(
            outcome,
            TurnOutcome::Failed {
                retryable: false,
                ..
            }
        );
        if implementing.progressed || !refused {
            return;
        }
        let current = self.live.row.lock().permission_mode;
        if implementing.switched_to == Some(current) {
            self.restore_plan_mode(implementing.mode_before).await;
        }
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "plan_not_started".into(),
                message: "The implementation did not start; the plan is offered again".into(),
                limit: None,
                compaction: None,
            },
        });
        self.on_approval_requested(implementing.request).await;
    }

    /// Records `mode` (already told to the harness) on the row: stored and
    /// announced.
    /// Settles an in-place claim: the row keeps `plan` (the
    /// plan offered again, without a record) or none (answered), in an
    /// awaited write. If that write fails, the stored claim stays, so the
    /// plan shows as uncertain after a restart.
    async fn settle_claim(&mut self, plan: Option<PendingPlan>) {
        let snapshot = {
            let mut row = self.live.row.lock();
            row.pending_plan = plan;
            row.clone()
        };
        #[cfg(test)]
        let failing = self.env.fail_settle_claim.take(self.id);
        #[cfg(not(test))]
        let failing = false;
        let settled = if failing {
            Err(fleet_store::StoreError::Closed)
        } else {
            self.env
                .store()
                .write(WriteCmd::UpsertSession(snapshot.clone()))
                .await
                .map(|_| ())
        };
        match settled {
            Ok(()) => self.env.bus().publish(EventBody::SessionUpserted(snapshot)),
            Err(error) => {
                tracing::warn!(session = %self.id, %error, "settling an in-place implement claim failed; the plan shows as uncertain after a restart");
            }
        }
    }

    async fn persist_mode(&mut self, mode: PermissionMode) -> Result<(), CallError> {
        let snapshot = {
            let mut row = self.live.row.lock();
            let before = row.permission_mode;
            row.set_permission_mode(mode);
            self.env.mode_changed(&self.live, before, &row);
            row.clone()
        };
        self.live.sync_process_floor();
        self.env
            .store()
            .write(WriteCmd::UpsertSession(snapshot.clone()))
            .await
            .map_err(|e| CallError::Rejected(e.into()))?;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        Ok(())
    }

    /// Offers again the plan the row says is waiting (a session resumed
    /// after a park, a stop or a daemon restart), read from its transcript
    /// item; forgets it when the item is gone.
    async fn reoffer_plan(&mut self) {
        let Some(pending) = self.live.row.lock().pending_plan else {
            return;
        };
        if self.approvals.iter().any(|p| p.id == pending.request) {
            return;
        }
        if let Some(request) = self.env.plan_request(self.id, pending).await {
            self.on_approval_requested(request).await;
        } else {
            // Its transcript item is gone or holds no plan any more:
            // withdrawn, and said so, not dropped silently.
            self.emitter.emit(EventKind::ApprovalResolved {
                request: pending.request,
                decision: Decision::Cancelled,
            });
            self.emitter.emit(EventKind::Notice {
                notice: plan_withdrawn_notice("as it could not be read back"),
            });
            self.sync_pending_plan().await;
            // An approved plan's record goes with it: that attempt ends
            // without an implementation (an in-place claim's, with its start
            // unknown).
            if let Some(implement) = pending.implementing {
                self.end_attempt(implement.attempt, AttemptOutcome::OfferedAgain);
            }
            if let Some(claim) = pending.claim {
                self.end_attempt(claim.attempt, AttemptOutcome::StartUnknown);
            }
        }
    }

    /// The row's kept plan, not offered again because the person's message
    /// reopened the session: resolved as kept planning (the message is the
    /// feedback). `sync_pending_plan` then clears the row.
    fn settle_kept_plan_by_message(&mut self) {
        let Some(pending) = self.live.row.lock().pending_plan else {
            return;
        };
        if self.approvals.iter().any(|p| p.id == pending.request) {
            return;
        }
        self.emitter.emit(EventKind::ApprovalResolved {
            request: pending.request,
            decision: keep_planning_of(&plan::options()),
        });
    }

    /// Publishes the plans the turn that just ended proposed.
    fn publish_deferred_offers(&mut self) {
        for request in std::mem::take(&mut self.deferred_offers) {
            // One resolved meanwhile (answered, replaced, settled by a
            // message) is not offered after all.
            if self.approvals.iter().any(|p| p.id == request.id) {
                self.emitter.emit(EventKind::ApprovalRequested { request });
            }
        }
    }

    /// Keeps the row's count of open questions (async and blocking) in step
    /// with the pending approvals, so a reader of session rows (Remote
    /// Control's mirror) knows when to read them again. Publishes on any
    /// change of the set of open question ids, not only of its size, and when
    /// the row's count is stale (one left over from before a restart). The
    /// unchanged case allocates nothing.
    async fn sync_open_questions(&mut self) {
        let open = || {
            self.approvals
                .iter()
                .filter(|p| p.question || p.asked.is_some())
                .map(|p| p.id)
        };
        // Approval ids are unique, so the same size and every id known means
        // the same set.
        let same_set = open().count() == self.open_questions.len()
            && open().all(|id| self.open_questions.binary_search(&id).is_ok());
        let count = u32::try_from(open().count()).unwrap_or(u32::MAX);
        let snapshot = {
            let mut row = self.live.row.lock();
            if same_set && row.open_questions == count {
                return;
            }
            row.open_questions = count;
            row.clone()
        };
        let mut ids: Vec<RequestId> = open().collect();
        ids.sort_unstable();
        self.open_questions = ids;
        self.persist_nowait(WriteCmd::UpsertSession(snapshot.clone()))
            .await;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    /// Keeps the row's `pending_plan` in step with the proposed plan this
    /// actor offers: set while one waits, cleared once none does. Stored and
    /// announced only when it changes (the sidebar, listings and a later
    /// re-offer read it).
    async fn sync_pending_plan(&mut self) {
        let snapshot = {
            let mut row = self.live.row.lock();
            // An approved plan waiting for the next open keeps its record.
            let wanted = self.approvals.iter().find_map(|p| p.remembered).map(|p| {
                let kept = row.pending_plan.filter(|kept| kept.request == p.request);
                PendingPlan {
                    implementing: kept.and_then(|kept| kept.implementing),
                    claim: kept.and_then(|kept| kept.claim),
                    ..p
                }
            });
            if row.pending_plan == wanted {
                return;
            }
            row.pending_plan = wanted;
            row.clone()
        };
        self.persist_nowait(WriteCmd::UpsertSession(snapshot.clone()))
            .await;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    async fn check_input_references(&self, input: &mut TurnInput) -> ServiceResult<()> {
        if !input
            .content
            .iter()
            .any(crate::attachments::is_local_reference)
        {
            return Ok(());
        }
        let scope = {
            let row = self.live.row.lock();
            crate::attachments::ReferenceScope::new(&row, row.harness.kind)
        };
        for (index, block) in self
            .env
            .attachments
            .reference_blocks(input, Some((Arc::clone(&self.env.worktrees), scope)), false)
            .await?
        {
            input.content[index] = block;
        }
        Ok(())
    }

    /// Sends the answer to an async question as the person's message:
    /// steered into the running turn, else starting one (with whatever the
    /// broker holds for the person, like any message of theirs).
    async fn deliver_answer(&mut self, input: TurnInput) -> Result<(), CallError> {
        if self.is_busy() {
            if !self.caps.steer_mid_turn {
                return Err(ServiceError::conflict(
                    "the agent is working and cannot take a message mid-turn; answer when the turn ends",
                )
                .into());
            }
            return self.steer(input, &Provenance::Human, None).await;
        }
        self.start_person_turn(TurnId::new(), input)
            .await
            .map_err(CallError::from)
    }

    /// Starts `turn` with `input` as the person's message (with whatever the
    /// broker holds for the person, like any message of theirs).
    async fn start_person_turn(
        &mut self,
        turn: TurnId,
        input: TurnInput,
    ) -> Result<(), StartFailed> {
        let top_level = self.live.row.lock().parent.is_none();
        let prepared = self.env.prepare_turn(
            self.id,
            input,
            &Provenance::Human,
            (top_level, false),
            self.live.autonomy().ceiling,
        );
        self.start_turn(
            turn,
            prepared.input,
            Provenance::Human,
            (None, false, false),
            None,
            TurnAdditions {
                send: Some(super::Waits(None)),
                commit_check: None,
                riders: prepared.riders,
                mail: None,
                delivery: prepared.claim.map(|claim| {
                    super::hooks::PendingTurnClaim::new(
                        claim,
                        tokio_util::sync::CancellationToken::new(),
                    )
                }),
                dispatch_fence: None,
                followups: Arc::default(),
            },
        )
        .await?;
        Ok(())
    }

    /// Check sender reach and restart ownership before committing to park.
    async fn close(
        &mut self,
        mode: CloseMode,
        policy: ClosePolicy,
        mut reply: Reply<()>,
        tree_stop: Option<&super::tree::TreeStop>,
        park_guard: Option<&ParkGuard>,
    ) {
        let guard = park_guard.and_then(|park| park.reach.as_ref());
        let acp = self.live.row.lock().harness.kind == fleet_core::model::HarnessKind::Acp;
        if acp && reply.is_closed() {
            return;
        }
        // The exit proof budget starts here; only a close that goes on keeps it.
        let started = Instant::now();
        let cutoff = if matches!(policy, ClosePolicy::Shutdown { .. }) {
            self.env.shutdown_cutoff.get().copied()
        } else {
            None
        };
        if cutoff.is_some_and(|deadline| Instant::now() >= deadline) {
            let _ = reply.send(Err(HarnessError::Timeout("shutdown close").into()));
            return;
        }
        if matches!(policy, ClosePolicy::Handoff) {
            self.close_started = Some(started);
            // As at the turn's park: every report already sent counts, and
            // the sender's reach is checked again after what the drain
            // applied (the mark's write waited since the turn's check).
            // The reach check waits too, so the queue is read once more;
            // from that last read to `handle.close` nothing awaits.
            let mut checked = self.apply_queued_events().await;
            // The reach verdict's authority snapshot.
            let mut seen = None;
            if checked.is_ok()
                && let Some(guard) = guard
            {
                checked = match self.env.deps.credentials.settled_check(|| guard()).await {
                    Ok(at) => {
                        seen = Some(at);
                        Ok(())
                    }
                    Err(error) => Err(error.not_sent()),
                };
            }
            if checked.is_ok() {
                #[cfg(feature = "test-support")]
                self.env.handoff_final_drain_pause.pause(self.id).await;
                // The reach verdict holds only for the inputs it read: if
                // this last drain changed the session's autonomy (a mode
                // report) or any authority floor was lowered since the
                // verdict (a sender's sticky floor, liveness, binding), the
                // park is refused, to be tried again. Both checks are
                // synchronous after the drain.
                let read = self.live.autonomy();
                checked = self.apply_queued_events().await;
                let moved = self.live.autonomy() != read
                    || seen.is_some_and(|at| !self.env.deps.credentials.authority_settled(at));
                if checked.is_ok() && moved {
                    checked = Err(ServiceError::unavailable(
                        "the agent's autonomy or the sender's reach changed while the handoff parked it; nothing was sent, try again",
                    )
                    .not_sent());
                }
            }
            let checked = checked.and_then(|()| self.begin_handoff_park());
            if let Err(refusal) = checked {
                // A report that came in after the turn's park decision (while
                // its mark was written): nothing parks, so the mark of an
                // attempt that stopped nothing goes too.
                self.clear_park_mark().await;
                self.close_started = None;
                let _ = reply.send(Err(refusal.into()));
                return;
            }
        }
        let check_jobs = mode == CloseMode::Park
            && matches!(policy, ClosePolicy::IdleOnly | ClosePolicy::IdleTimeout);
        let policy = match policy {
            ClosePolicy::KeepJobs => ClosePolicy::IdleOnly,
            other => other,
        };
        if matches!(
            policy,
            ClosePolicy::Stop | ClosePolicy::IdleOnly | ClosePolicy::IdleTimeout
        ) {
            let blocked = {
                let guard = self.live.row.lock();
                #[cfg(feature = "test-support")]
                super::index::Index::check_close_choice(&self.env, &guard);
                // The check takes the index lock: never hold the row across it.
                let row = guard.clone();
                drop(guard);
                if self.env.model_choice_phase(&row, true) == Some(ModelChoicePhase::Orphaned) {
                    None
                } else {
                    super::choice::blocked(&self.env, &row, true)
                }
            };
            if let Some(blocked) = blocked {
                let _ = reply.send(Err(blocked.into()));
                return;
            }
        }
        if matches!(policy, ClosePolicy::IdleOnly | ClosePolicy::IdleTimeout) {
            let refusal = if self.is_busy() {
                Some(ServiceError::conflict(
                    "session has a turn in flight; interrupt it first",
                ))
            } else if mode == CloseMode::Park && !self.live.resumable.load(Ordering::Relaxed) {
                Some(ServiceError::unsupported(
                    "session cannot be resumed after parking; stop it instead",
                ))
            } else if mode == CloseMode::Park
                && (self.live.background.load(Ordering::Relaxed) || !self.live.handle.parkable())
            {
                Some(ServiceError::conflict(
                    "session has background work and cannot be parked right now",
                ))
            } else {
                None
            };
            if let Some(e) = refusal {
                let _ = reply.send(Err(e.into()));
                return;
            }
        }
        if mode == CloseMode::Park && policy == ClosePolicy::IdleTimeout {
            let protection = self
                .live
                .writer_life
                .and_then(|life| self.env.hooks()?.protect_idle_wait(self.id, life));
            if protection == Some(false) {
                tracing::info!(session = %self.id, ?policy, timed_wait = true, protected = false, "The timed-wait limit of eight is full. The idle scan can park this session.");
            } else {
                tracing::debug!(session = %self.id, ?policy, timed_wait = protection.is_some(), protected = protection == Some(true), "periodic Park decision");
            }
            if protection == Some(true) {
                let _ = reply.send(Err(
                    ServiceError::conflict("delegate has a timed wait").into()
                ));
                return;
            }
        }
        if let Some(stopping) = tree_stop {
            stopping.announce(&self.env);
            self.live.handle.begin_tree_stop(stopping.started);
        }
        let usage = if mode == CloseMode::Stop
            && matches!(policy, ClosePolicy::Stop | ClosePolicy::Force)
        {
            self.env.usage_mark(self.id)
        } else {
            None
        };
        let reach = if let Some(guard) = guard.filter(|_| policy != ClosePolicy::Handoff) {
            match self.env.deps.credentials.settled_check(|| guard()).await {
                Ok(reach) => Some(reach),
                Err(error) => {
                    let _ = reply.send(Err(error.into()));
                    return;
                }
            }
        } else {
            None
        };
        let history = self
            .env
            .source_uses
            .reserve_close(self.id, check_jobs)
            .await;
        let mut reclaimed = None;
        if self.reclaiming {
            let env = Arc::clone(&self.env);
            let sessions = super::SessionManager { env };
            let reach = super::Reach::new(Arc::clone(&self.env.deps.credentials), sessions.into());
            let roots = self.live.harness_identities();
            let auth = Box::pin(reach.session_authority_from(self.id, &roots)).await;
            let ok = !roots.unresolved && (roots.identities.is_empty() || auth.process.is_some());
            reclaimed = auth.floor.zip(ok.then_some(roots)).map(Box::new);
            if self.apply_queued_events().await.is_err()
                || !self.live.idle_without_input()
                || self.provider_turn.is_some()
            {
                return;
            }
            let Some(grace) = &mut self.background_grace else {
                return;
            };
            let live = self.env.index.live(self.id);
            if live.is_none_or(|live| !Arc::ptr_eq(&live, &self.live))
                || !grace.matches(&self.live.row.lock().background)
            {
                self.background_grace = None;
                return;
            }
            if !std::mem::replace(&mut grace.notified, true) {
                self.emit_ancestor_notice(
                    "background_wait_timeout",
                    "Background tasks remained five minutes after wait expiry.",
                );
            }
        }
        let fence = park_guard.and_then(|park| park.dispatch_fence.as_ref());
        let superseded = |error: ServiceError| error.unsent(UnsentCause::Superseded);
        let owned = fence.map_or(Ok(()), |fence| fence.check().map_err(superseded));
        let stale = || reach.is_some_and(|at| !self.env.deps.credentials.authority_settled(at));
        let closing = owned.and_then(|()| {
            self.live.with_shown_row(|_| {
                if stale() {
                    return Err(crate::credentials::authority_unsettled());
                }
                // A cancellation before this point stops the park. A later one does not.
                if let Some(fence) = fence {
                    fence.check_current().map_err(superseded)?;
                }
                let chosen = park_guard.and_then(|park| park.chosen);
                self.env.index.begin_close(&self.live, check_jobs, chosen)
            })
        });
        if let Err(error) = closing {
            if policy == ClosePolicy::Handoff {
                self.clear_park_mark().await;
                self.close_started = None;
            }
            let _ = reply.send(Err(error.into()));
            return;
        }
        if check_jobs {
            history.abort_forks();
        }
        self.close_started = Some(started);
        self.closing = Some(Closing {
            mode,
            policy,
            reclaimed,
            deadline: None,
            _history: history,
        });
        self.live.set_mailbox_close(match (mode, policy) {
            (_, ClosePolicy::Shutdown { .. }) => MailboxClose::Shutdown,
            (
                CloseMode::Park,
                ClosePolicy::IdleOnly | ClosePolicy::IdleTimeout | ClosePolicy::Handoff,
            ) => MailboxClose::ParkBeforeDispatch,
            _ => MailboxClose::Other,
        });
        if acp || policy == ClosePolicy::Stop {
            *self.live.acp_close.lock() = Some(super::index::AcpClose {
                mode,
                tree_stop_admitted: policy == ClosePolicy::Stop,
                joined: Some(Vec::new()),
                result: tokio::sync::watch::Sender::new(None),
            });
        }
        if let Some(stopping) = tree_stop {
            stopping.accepted.cancel();
        }
        #[cfg(test)]
        self.env.close_started_gate.pause(self.id).await;
        #[cfg(feature = "test-support")]
        self.env.close_pauses.job_closing.pause(self.id).await;
        if mode == CloseMode::Stop || policy == ClosePolicy::Handoff {
            self.env.jobs.stop(self.id).await;
        }
        if let ClosePolicy::Shutdown { mid_turn } = policy {
            self.refresh_shutdown_interruption(mode, mid_turn);
            Box::pin(self.prepare_shutdown(mode, cutoff)).await;
            if self.finished {
                // The harness ended on its own meanwhile; `run` answers.
                self.close_reply = Some((reply, usage));
                return;
            }
        }
        let handle = Arc::clone(&self.live.handle);
        let close_budget = remaining_close_budget(CLOSE_TIMEOUT, cutoff);
        let result = if close_budget.is_zero() {
            Err(HarnessError::Timeout("shutdown close"))
        } else {
            self.drive(async {
                if acp {
                    tokio::select! {
                        biased;
                        () = reply.closed() => Err(HarnessError::Unavailable("ACP close requester left before acceptance".into())),
                        result = handle.close(mode) => result,
                    }
                } else {
                    handle.close(mode).await
                }
            }, close_budget)
                .await
        };
        if matches!(result, Ok(_) | Err(HarnessError::Closed)) {
            // Before the store writes below: a caller's deadline can end in them.
            let joined = self
                .live
                .acp_close
                .lock()
                .as_mut()
                .and_then(|close| close.joined.take());
            for flag in joined
                .into_iter()
                .flatten()
                .chain(self.stop_accepted.take())
            {
                flag.store(true, Ordering::Release);
            }
            #[cfg(feature = "test-support")]
            self.env.close_pauses.close_accepted.pause(self.id).await;
        }
        match result {
            Ok(native) => {
                Box::pin(self.finish_held_input(true, None)).await;
                self.merge_native(native);
            }
            // Already gone: the `Exited` event is on its way.
            Err(HarnessError::Closed) => {}
            Err(e) => {
                self.fail_history();
                tracing::warn!(session = %self.id, error = %e, "harness close failed");
                if policy == ClosePolicy::ReportDelivery {
                    Box::pin(self.on_exited(Some(e.to_string()), false)).await;
                    let _ = reply.send(Err(e.into()));
                    return;
                }
                self.closing = None;
                self.close_started = None;
                if !self.finished {
                    self.live.set_mailbox_close(MailboxClose::Other);
                }
                // Kept: the daemon still ends this session (the drivers shut
                // down next), and `transition` records it when it parks or stops.
                self.sync_phase();
                if let Some(hooks) = self.env.hooks() {
                    hooks.may_start_again(self.id);
                }
                let error = ServiceError::from(e);
                if let Some(close) = self.live.acp_close.lock().take() {
                    close.result.send_replace(Some(Err(error.clone())));
                }
                let _ = reply.send(Err(error.into()));
                return;
            }
        }
        // Answered by `end()`, once the session is fully gone: the index
        // entry removed and the permit released.
        self.close_reply = Some((reply, usage));
        if !self.finished
            && let Some(closing) = &mut self.closing
        {
            let grace = match self.live.row.lock().harness.kind {
                fleet_core::model::HarnessKind::Codex => CODEX_EXIT_GRACE,
                fleet_core::model::HarnessKind::Acp => Duration::from_secs(30) + EXIT_GRACE,
                _ => EXIT_GRACE,
            };
            closing.deadline = Some(Instant::now() + remaining_close_budget(grace, cutoff));
        }
    }

    /// Captures shutdown facts before `prepare_shutdown` drains harness events.
    fn shutdown_interruption(&self, shutdown_mid_turn: bool) -> ShutdownInterruption {
        let active_turn = self
            .turn
            .as_ref()
            .map(|turn| turn.id)
            .or_else(|| self.pending_turn.as_ref().map(|(turn, _)| *turn));
        let last_turn = self
            .live
            .row
            .lock()
            .last_turn
            .as_ref()
            .map(|turn| turn.turn);
        let record = Interruption {
            at: Timestamp::now(),
            cause: InterruptionCause::Shutdown,
            // An input that the agent never got is no cut turn. A turn that runs now is one.
            mid_turn: self.turn.is_some() || !self.unsent && (shutdown_mid_turn || self.is_busy()),
            cancelled_approvals: 0,
            // The last-turn fallback covers a continuation that ended in the
            // race with shutdown; a turn the harness started on its own after
            // it is a different turn and is continued again.
            continued: self.restart_turn.is_some_and(|turn| {
                active_turn == Some(turn)
                    || (active_turn.is_none() && shutdown_mid_turn && last_turn == Some(turn))
            }),
            resume_error: None,
            limit: None,
        };
        ShutdownInterruption {
            turn: active_turn.filter(|_| record.mid_turn),
            record,
        }
    }

    /// Retains facts from a cut turn and checks the current turn again.
    fn refresh_shutdown_interruption(&mut self, mode: CloseMode, mid_turn: bool) {
        let mut current = self.shutdown_interruption(mid_turn);
        let can_keep_plans = mode == CloseMode::Park
            && self.failed.is_none()
            && self.live.resumable.load(Ordering::Relaxed);
        let mut newly_counted = 0u32;
        for approval in &mut self.approvals {
            if !(approval.counted_on_shutdown
                || can_keep_plans && approval.plan && approval.remembered.is_some())
            {
                approval.counted_on_shutdown = true;
                newly_counted = newly_counted.saturating_add(1);
            }
        }
        current.record.cancelled_approvals = newly_counted;
        if let Some(previous) = self.shutdown_interruption.as_deref_mut() {
            if previous.record.mid_turn {
                if !current.record.mid_turn {
                    current.turn = previous.turn;
                } else if current.turn != previous.turn {
                    current.turn = None;
                }
            }
            current.record.at = previous.record.at;
            current.record.mid_turn |= previous.record.mid_turn;
            current.record.cancelled_approvals = previous
                .record
                .cancelled_approvals
                .saturating_add(newly_counted);
            // With no active turn, retain the last cut turn's continuation flag.
            // A different active turn uses the newly computed flag.
            if self.turn.is_none() && self.pending_turn.is_none() {
                current.record.continued = previous.record.continued;
            }
            *previous = current;
        } else {
            self.shutdown_interruption = Some(Box::new(current));
        }
    }

    /// Captures shutdown facts before approvals or turn data are removed.
    fn refresh_shutdown_before_drain(&mut self) {
        if !self.env.is_closing() {
            return;
        }
        let mode = if let Some(close) = &self.closing {
            close.mode
        } else if self.live.resumable.load(Ordering::Relaxed) {
            CloseMode::Park
        } else {
            CloseMode::Stop
        };
        self.refresh_shutdown_interruption(mode, false);
    }

    /// The part of a shutdown close that precedes the harness close: tell the
    /// session why it is being cut off, and give a running turn a bounded
    /// chance to end cleanly (the harness reports `TurnEnded{Interrupted}` and
    /// withdraws its approvals) so that what the conversation holds on disk is
    /// consistent for the resume. Whatever is still open after the grace is
    /// ended by the close itself (`on_exited`).
    async fn prepare_shutdown(&mut self, mode: CloseMode, cutoff: Option<Instant>) {
        if mode == CloseMode::Stop {
            let why = if self.caps.resume {
                "it has no conversation id to resume from"
            } else {
                "its harness cannot resume a session"
            };
            tracing::info!(session = %self.id, reason = why, "session cannot be resumed; stopping it at shutdown");
            self.emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "stopped_at_shutdown".into(),
                    message: format!(
                        "Stopped: the daemon shut down and this session cannot be resumed ({why})"
                    ),
                    limit: None,
                    compaction: None,
                },
            });
        }
        if !self.is_busy() {
            return;
        }
        let approvals = self.approvals.iter().filter(|p| !p.plan).count();
        let message = match approvals {
            0 => "Interrupted: the daemon restarted. Send a message to continue this session."
                .to_owned(),
            n => format!(
                "Interrupted: the daemon restarted; {n} pending approval{} cancelled. Send a message to continue this session.",
                if n == 1 { " was" } else { "s were" }
            ),
        };
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "daemon_restarted".into(),
                message,
                limit: None,
                compaction: None,
            },
        });
        if !self.caps.interrupt {
            return;
        }
        let interrupt_budget = remaining_close_budget(SHUTDOWN_INTERRUPT_GRACE, cutoff);
        if interrupt_budget.is_zero() {
            return;
        }
        let handle = Arc::clone(&self.live.handle);
        if let Err(e) = self
            .drive(async move { handle.interrupt().await }, interrupt_budget)
            .await
        {
            tracing::debug!(session = %self.id, error = %e, "interrupt at shutdown failed");
            return;
        }
        Box::pin(self.finish_held_input(true, None)).await;
        let give_up = Instant::now() + remaining_close_budget(SHUTDOWN_INTERRUPT_GRACE, cutoff);
        while self.is_busy() && !self.finished {
            tokio::select! {
                event = self.stream.recv() => match event {
                    Some(event) => self.on_events(event, &mut None).await,
                    None => break,
                },
                () = tokio::time::sleep_until(give_up) => {
                    tracing::warn!(session = %self.id, "turn did not end after the shutdown interrupt; closing anyway");
                    break;
                }
                () = sleep_until_opt(self.pending.deadline()) => self.flush_items_timed().await,
            }
        }
    }

    // ---- harness calls -----------------------------------------------------

    /// Awaits a harness call while keeping the event stream drained.
    async fn drive<T>(
        &mut self,
        fut: impl Future<Output = Result<T, HarnessError>>,
        limit: Duration,
    ) -> Result<T, HarnessError> {
        self.drive_until(fut, Some(Instant::now() + limit), &mut None)
            .await
    }

    async fn drive_approval<T>(
        &mut self,
        fut: impl Future<Output = Result<T, HarnessError>>,
    ) -> Result<T, HarnessError> {
        let deadline =
            (!self.live.handle.approval_has_own_deadline()).then(|| Instant::now() + CALL_TIMEOUT);
        Box::pin(self.drive_history(fut, deadline)).await
    }

    async fn drive_history<T>(
        &mut self,
        fut: impl Future<Output = Result<T, HarnessError>>,
        deadline: Option<Instant>,
    ) -> Result<T, HarnessError> {
        let turn = self
            .turn
            .as_ref()
            .map(|active| active.id)
            .or_else(|| self.pending_turn.as_ref().map(|(turn, _)| *turn));
        let _history = self.env.source_uses.invalidate(self.id).await;
        let was_inflight = std::mem::replace(&mut self.native_write_inflight, true);
        let result = self.drive_until(fut, deadline, &mut None).await;
        self.native_write_inflight = was_inflight;
        if matches!(
            &result,
            Err(HarnessError::Timeout(_) | HarnessError::Closed)
        ) {
            self.history_quiet = None;
            self.fail_history();
        }
        if let Some(turn) = turn
            && !self.has_turn(turn)
        {
            self.settle_history(turn).await;
        }
        result
    }

    async fn drive_until<T>(
        &mut self,
        fut: impl Future<Output = Result<T, HarnessError>>,
        deadline: Option<Instant>,
        proof: &mut Option<ItemId>,
    ) -> Result<T, HarnessError> {
        let mut fut = std::pin::pin!(fut);
        let mut timeout = std::pin::pin!(sleep_until_opt(deadline));
        loop {
            // The harness call first: a send or steer is dispatched before
            // any event or flush can await, so nothing runs between its last
            // authority check and its dispatch.
            tokio::select! {
                biased;
                result = &mut fut => return result,
                () = &mut timeout => {
                    return Err(HarnessError::Timeout("harness did not answer in time"));
                }
                Some(event) = self.stream.recv(), if !self.finished => {
                    self.on_events(event, proof).await;
                }
                () = sleep_until_opt(self.pending.deadline()) => self.flush_items_timed().await,
            }
        }
    }

    // ---- events ------------------------------------------------------------

    /// Drops a stored park mark (`applying` and the stopped list) whose park
    /// was refused before the close: nothing stopped. Best effort: a failed
    /// write leaves the stored mark, which the next open rolls back.
    async fn clear_park_mark(&mut self) {
        let snapshot = {
            let mut row = self.live.row.lock();
            let Some(state) = row.handoff.as_mut().filter(|h| h.applying.is_some()) else {
                return;
            };
            state.applying = None;
            state.stopped.clear();
            row.clone()
        };
        let cmd = self.row_write(snapshot.clone());
        if let Err(error) = self.env.store().write(cmd).await {
            tracing::warn!(session = %self.id, %error, "clearing a refused handoff park mark failed");
        } else {
            self.clear_commit_item();
            self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        }
    }

    /// Applies every harness event already queued, through the normal
    /// handler, before a handoff park decides: a background report the
    /// harness has sent (a truncated one refuses a force) is never left
    /// behind the close. Fails closed when the harness keeps the queue
    /// full, or the agent ended meanwhile. A report the harness has not
    /// sent yet cannot count.
    async fn apply_queued_events(&mut self) -> Result<(), ServiceError> {
        for _ in 0..EVENT_BATCH * 4 {
            if self.finished {
                return Err(ServiceError::conflict(
                    "the agent stopped before the handoff could park it",
                ));
            }
            let Some(event) = self.stream.try_recv() else {
                return Ok(());
            };
            if let HarnessEvent::ToolApprovalDisplay(item) = event {
                self.on_tool_approval_display(item);
            } else {
                Box::pin(self.on_event(event)).await;
            }
        }
        Err(ServiceError::conflict(
            "the agent is still reporting; try the handoff again",
        ))
    }

    /// Handles one event while a steer waits for proof, otherwise a batch.
    async fn on_events(&mut self, first: HarnessEvent, proof: &mut Option<ItemId>) {
        let waiting_for_proof = proof.is_some();
        if matches!(&first, HarnessEvent::InputSettled { echo, item: Some(_) } if *proof == Some(*echo))
        {
            *proof = None;
        }
        if let HarnessEvent::ToolApprovalDisplay(item) = first {
            self.on_tool_approval_display(item);
            return;
        }
        #[cfg(test)]
        self.env.local_end_batch_gate.pause(self.id).await;
        self.on_event(first).await;
        if self.finished {
            return;
        }
        self.stamp_activity();
        if waiting_for_proof {
            return;
        }
        let mut more = Vec::new();
        if self.stream.drain_into(&mut more, EVENT_BATCH - 1) == 0 {
            return;
        }
        for event in more {
            if self.finished {
                break;
            }
            self.on_event(event).await;
        }
    }

    async fn on_event(&mut self, event: HarnessEvent) {
        // A shared Codex process can retire before this actor enters the
        // bounded shutdown close batch. Capture before TurnEnded/Exited can
        // drain its turn and approvals; the terminal row persists the record.
        if !matches!(event, HarnessEvent::ToolApprovalDisplay(_))
            && self.shutdown_interruption.is_none()
            && self.closing.is_none()
            && self.env.is_closing()
        {
            let mode = if self.live.resumable.load(Ordering::Relaxed) {
                CloseMode::Park
            } else {
                CloseMode::Stop
            };
            self.refresh_shutdown_interruption(mode, false);
        }
        match event {
            HarnessEvent::SteerEcho { turn, steer } => {
                Box::pin(self.commit_report_echo(turn, steer)).await;
            }
            HarnessEvent::HistoryTurnClosed(turn) => {
                if self.has_turn(turn)
                    || self.owns_committed_turn(turn)
                    || self.history_checkpoint == Some(turn)
                    || self.owned_history.contains(&turn)
                {
                    Box::pin(self.on_turn_ended_with_history_proof(
                        turn,
                        TurnOutcome::Interrupted,
                        None,
                        TurnEndSource::Provider,
                        true,
                    ))
                    .await;
                }
            }
            HarnessEvent::Event(EventKind::ItemUpserted { mut item }) => {
                // Only Fleet says who sent it. The notice of a lost start has the ID of its turn.
                let notice = matches!(item.body, ItemBody::Notice(_));
                item.source = notice.then(|| self.source_of_echo(item.id)).flatten();
                self.on_item_with_display(item, None, None).await;
            }
            HarnessEvent::Event(EventKind::TurnStarted { turn, .. }) => {
                Box::pin(self.on_turn_started(turn)).await;
                // The start of a turn clears the notices in the app.
                let text = self.live.plugins.lease.unreadable.lock().join("; ");
                if !text.is_empty() {
                    let notice = super::plugins::notice(Severity::Warning, "plugin_warning", text);
                    self.emitter.emit(EventKind::Notice { notice });
                }
            }
            HarnessEvent::Event(EventKind::TurnEnded {
                turn,
                outcome,
                usage,
            }) => Box::pin(self.on_turn_ended(turn, outcome, usage, TurnEndSource::Provider)).await,
            HarnessEvent::Event(EventKind::ApprovalRequested { request }) => {
                Box::pin(self.on_approval_requested(request)).await;
            }
            HarnessEvent::Event(EventKind::ApprovalResolved { request, decision }) => {
                Box::pin(self.on_approval_resolved(request, decision)).await;
            }
            HarnessEvent::Event(EventKind::State { .. }) => {
                // The daemon owns the state machine; adapters do not get a say.
                tracing::debug!(session = %self.id, "ignoring adapter-reported state");
            }
            HarnessEvent::Event(EventKind::Notice { notice }) => self.on_notice(notice).await,
            HarnessEvent::Event(
                kind @ (EventKind::ItemDelta { .. }
                | EventKind::Usage { .. }
                | EventKind::ChildLinked { .. }),
            ) => self.emitter.emit(kind),
            HarnessEvent::ToolWithApprovalDisplay {
                item,
                display,
                order,
            } => {
                self.on_item_with_display(item, Some(display), order).await;
            }
            HarnessEvent::ToolApprovalDisplay(item) => {
                self.on_tool_approval_display(item);
            }
            HarnessEvent::NativeRef(native) => Box::pin(self.on_native(native)).await,
            HarnessEvent::Capabilities(caps) => {
                *self.live.caps.lock() = Some(caps.clone());
                self.caps = caps;
                let resumable = self.caps.resume && self.live.row.lock().native.id.is_some();
                self.live.resumable.store(resumable, Ordering::Relaxed);
            }
            HarnessEvent::PermissionMode(mode) => {
                self.mode_reports_handled += 1;
                Box::pin(self.on_permission_mode(mode)).await;
                // Only a report of the mode an unconfirmed edit asked for
                // settles it; an unrelated report does not.
                if self
                    .held_mode_edit
                    .as_ref()
                    .is_some_and(|held| held.mode == mode)
                {
                    self.held_mode_edit = None;
                }
            }
            HarnessEvent::Commands(report) => {
                self.env.record_commands(&self.live, report);
            }
            HarnessEvent::BackgroundWork { tasks, truncated } => {
                self.on_background(tasks, truncated);
            }
            HarnessEvent::RetryHint { status } => self.retry_hint = Some(status),
            HarnessEvent::CapacityHint { turn } => self.capacity_hint = Some(turn),
            HarnessEvent::AutomaticWithdrawn { at_open } => self.on_automatic_withdrawn(at_open),
            HarnessEvent::ModelFault {
                origin,
                revision,
                standing,
                running,
                running_effort,
                reason,
            } => {
                if origin != ModelReportOrigin::Choice
                    && !(origin == ModelReportOrigin::Open && self.open_model_reconciled)
                    && self.stream.current_model_revision(revision)
                {
                    Box::pin(self.on_model_fault(ModelReportRetry {
                        at: Instant::now(),
                        revision,
                        standing,
                        running,
                        running_effort,
                        reason,
                    }))
                    .await;
                }
            }
            HarnessEvent::InputSettled { echo, item } => {
                let verdict = if item.is_some() {
                    MailVerdict::Sent
                } else {
                    MailVerdict::Refused
                };
                self.on_acp_mail_receipt(echo, verdict);
                if item.is_none() {
                    self.lose_steers(false, Some(echo)).await;
                }
                self.open_steers
                    .retain(|s| item.is_none() || s.echo != echo);
                Box::pin(self.on_input_settled(echo, item)).await;
                if let Some(id) = item
                    && let Some(at) = self.unsourced.iter().position(|i| *i == id)
                {
                    self.unsourced.remove(at);
                    Box::pin(self.correct_item(id)).await;
                }
            }
            HarnessEvent::InputDeliveryUnknown { echo, cancelled } => {
                self.lose_steers(true, Some(echo)).await;
                if cancelled {
                    self.on_acp_mail_receipt(echo, MailVerdict::Cancelled);
                    Box::pin(self.on_input_settled(echo, None)).await;
                } else {
                    self.on_acp_mail_receipt(echo, MailVerdict::Unknown);
                }
            }
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            } => {
                if !self.closing_report_wait()
                    && self.unresolved_report_turn != Some(turn)
                    && self.report_steer.as_ref().is_none_or(|pending| {
                        pending.identity.turn() != turn
                            || pending.identity.method == steer::Method::CodexTransport
                    })
                {
                    Box::pin(self.on_turn_ended(turn, outcome, usage, TurnEndSource::AdapterLocal))
                        .await;
                }
            }
            HarnessEvent::Exited { error } => {
                self.compaction_exit_received = true;
                Box::pin(self.on_exited(error, true)).await;
            }
            HarnessEvent::UnconfirmedExit { error } => {
                self.compaction_exit_received = true;
                Box::pin(self.finish_exit(error, false, true)).await;
            }
        }
    }

    /// The harness withdrew its own automatic authority: full access is
    /// deferred to a restart, and the person is told. One withdrawn while
    /// the session opened is not restarted for by itself (a restart would
    /// meet the same cause); setting full access again restarts it.
    fn on_automatic_withdrawn(&mut self, at_open: bool) {
        // Handled once, whatever the daemon withdrew already: a downgrade
        // the harness rejected leaves the row in full access, and then the
        // notice and the restart still follow.
        if std::mem::replace(&mut self.harness_withdrawal_seen, true) {
            return;
        }
        self.live.jobs_revoked.store(true, Ordering::Release);
        self.env.jobs.revoke(self.id);
        self.automatic_withdrawn = true;
        if self.live.row.lock().permission_mode != PermissionMode::FullAccess {
            return;
        }
        if at_open {
            self.emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "permission_mode_deferred".into(),
                    message: "the agent could not be put in full access when it opened, so its \
                              permission requests go to a person; set full access again to \
                              restart it"
                        .into(),
                    limit: None,
                    compaction: None,
                },
            });
        } else {
            self.full_access_withdrawn_mid_connection();
        }
    }

    /// Automatic authority went away mid-connection while the row still
    /// says full access: the person is told, and the agent restarts before
    /// its next turn (once).
    fn full_access_withdrawn_mid_connection(&mut self) {
        if !std::mem::replace(&mut self.full_access_restart, true) {
            self.mode_deferred(PermissionMode::FullAccess);
        }
    }

    fn mark_usage_turn_started(&mut self, turn: TurnId) {
        let started_at =
            self.gemini_route_generation
                .map_or_else(std::time::Instant::now, |generation| {
                    self.env
                        .deps
                        .endpoints
                        .begin_gemini_cache_window(self.id, generation)
                });
        self.usage_turn_started = Some((turn, started_at));
        self.limit_hit = None;
        self.retry_hint = None;
        self.capacity_hint = None;
    }

    /// The session's harness for its quota: a session that named no agent
    /// runs the family's default (`[acp] default_agent`).
    fn quota_harness(&self) -> fleet_core::model::HarnessRef {
        let mut harness = self.live.row.lock().harness.clone();
        if harness.agent.is_none() {
            harness.agent = self
                .env
                .driver_for(harness.kind)
                .ok()
                .and_then(|driver| driver.default_agent())
                .map(Into::into);
        }
        harness
    }

    fn routed_antigravity_generation(&self) -> Option<u64> {
        self.gemini_route_generation
            .filter(|_| crate::endpoints::is_antigravity(&self.quota_harness()))
    }

    /// The account quota's windows as usage notices: the banner shows them
    /// like the harness's own, and only a change is forwarded
    /// ([`UsageWatch::mark`]). A cached read that never waits; a stale cache
    /// starts a refresh for the next call.
    ///
    /// A banner the quota raised (it owns the window until a harness notice
    /// for it) takes a notice only from a newer reading than the one that
    /// raised it: a switch's reading replaces the old account's banner, and
    /// one reading is applied once. For a window it does not own, a notice
    /// is dropped when the window had news after the quota's `as_of` (the
    /// reading, or the account switch if later): a cached warning never
    /// overrides a newer limit. One that can only lower a banner goes only
    /// where one is up. A banner the quota raised whose window the current
    /// quota does not speak for (it expired, a newer reading left it out,
    /// the account changed) is cleared; while the account is unknown it is
    /// left as it is.
    fn quota_notices(&mut self) {
        let harness = self.quota_harness();
        let endpoints = Arc::clone(&self.env.deps.endpoints);
        let batch = endpoints.quota_notices(self.id, &harness);
        let now = self.env.deps.clock.now().as_millis().div_euclid(1000);
        endpoints.with_quota_binding(self.id, &harness, |binding| {
            self.follow_quota_account(binding.map(|value| value.account), now);
            let batch = batch.filter(|batch| Some(batch.binding) == binding);
            self.publish_quota_notices(batch, now);
        });
    }

    fn publish_quota_notices(&mut self, batch: Option<QuotaNotices>, now: i64) {
        // No known account or reading: the quota's banners stay as they are,
        // owned, so a person's dismissal is not lost to a brief unknown (a
        // `Reset` would forget it); the next known reading takes over. A
        // window past its reset is over whatever the account: it goes.
        let Some(batch) = batch else {
            let expired: Vec<CompactString> = self
                .quota_banners
                .iter()
                .filter(|(_, b)| b.resets_at.is_some_and(|at| at <= now))
                .map(|(window, _)| window.clone())
                .collect();
            for window in expired {
                self.quota_banners.remove(&window);
                self.emit_quota_notice(clear_notice(window), now);
            }
            return;
        };
        let spoken: HashSet<&str> = batch
            .notices
            .iter()
            .filter_map(|n| n.limit.as_ref().map(|l| l.window.as_str()))
            .collect();
        let gone: Vec<CompactString> = self
            .quota_banners
            .keys()
            .filter(|w| !spoken.contains(w.as_str()))
            .cloned()
            .collect();
        for window in gone {
            self.quota_banners.remove(&window);
            self.emit_quota_notice(clear_notice(window), now);
        }
        let account = batch.binding.account;
        for notice in batch.notices {
            let Some((window, resets_at)) = notice
                .limit
                .as_ref()
                .map(|l| (l.window.clone(), l.resets_at))
            else {
                continue;
            };
            let lowers = notice.severity == Severity::Debug;
            match self.quota_banners.get(&window) {
                // Another account's banner: it goes, and this account's
                // notice starts afresh (it crosses), so a dismissal of the
                // old account's banner never hides it.
                Some(banner) if banner.account != account => {
                    self.quota_banners.remove(&window);
                    if lowers {
                        self.emit_quota_notice(clear_notice(window), now);
                        continue;
                    }
                    self.usage.forget(&window);
                }
                Some(banner) if batch.as_of <= banner.as_of => continue,
                None if self.usage.newer_than(&window, batch.as_of) => continue,
                Some(_) | None => {}
            }
            if lowers && !self.usage.raised(&window) {
                continue;
            }
            self.emit_quota_notice(notice, now);
            if lowers {
                self.quota_banners.remove(&window);
            } else {
                self.quota_banners.insert(
                    window,
                    QuotaBanner {
                        account,
                        as_of: batch.as_of,
                        resets_at,
                    },
                );
            }
        }
    }

    fn emit_quota_notice(&mut self, mut notice: Notice, now: i64) {
        if self.usage.mark(&mut notice, now) {
            self.emitter.emit(EventKind::Notice { notice });
        }
    }

    /// Notes a known switch of the session's quota account, before any
    /// usage notice is classified: every banner is then about the old
    /// account, so each one goes (a `Reset`, which also drops a person's
    /// dismissal of it) and every window starts over, so the new account's
    /// first notice crosses. Also when the new account has no reading yet.
    /// An unknown account changes nothing (a brief unknown must not lose a
    /// dismissal). Never reads or waits.
    fn follow_quota_account(&mut self, account: Option<QuotaAccount>, now: i64) {
        let Some(account) = account else {
            return;
        };
        if self
            .quota_account
            .replace(account)
            .is_none_or(|before| before == account)
        {
            return;
        }
        self.quota_banners.clear();
        for window in self.usage.raised_windows() {
            self.emit_quota_notice(clear_notice(window), now);
        }
        self.usage = UsageWatch::default();
    }

    fn emit_usage_resets(&mut self, windows: Vec<CompactString>) {
        let now = self.env.deps.clock.now().as_millis().div_euclid(1000);
        for window in windows {
            let mut notice = clear_notice(window);
            if self.usage.mark(&mut notice, now) {
                self.emitter.emit(EventKind::Notice { notice });
            }
        }
    }

    async fn on_turn_started(&mut self, turn: TurnId) {
        self.quota_notices();
        let provider_start = self.live.writer_life.is_some()
            && !self.has_turn(turn)
            && !self.owns_committed_turn(turn);
        if provider_start {
            if self.provider_turn.is_some() {
                return;
            }
            self.provider_turn = Some(turn);
            self.background_grace = None;
            Box::pin(self.write_provider_fence(turn, false)).await;
            if self.turn.is_some() || self.pending_turn.is_some() || self.owned_turn.is_some() {
                self.emitter.emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::System,
                });
                return;
            }
        } else {
            self.background_grace = None;
            self.stream.resolve_observed_start(turn);
        }
        let delegated = self.live.row.lock().parent.is_some();
        if delegated
            && !provider_start
            && (!self.owns_committed_turn(turn) || self.charged_turn().is_some())
            && let Some(hooks) = self.env.hooks()
        {
            let submitted = self.has_turn(turn);
            hooks.turn_started(self.id, turn, submitted);
        }
        // Adapters always say `Human`; the daemon knows who asked.
        let (provenance, accepted) = match self.pending_turn.take() {
            Some((t, p)) if t == turn => (p, true),
            other => {
                self.pending_turn = other;
                (Provenance::System, false)
            }
        };
        let continuation = accepted
            .then_some(self.pending_restart_continuation)
            .flatten()
            .filter(|(id, _)| *id == turn)
            .map(|(_, at)| at);
        if !accepted && self.pending_turn.is_none() && self.turn.is_none() {
            self.prior_last_turn = self.live.row.lock().last_turn.take();
        }
        let now = Timestamp::now();
        self.final_message = None;
        self.final_is_plan = false;
        if self.usage_turn_started.is_none_or(|(id, _)| id != turn) {
            self.mark_usage_turn_started(turn);
        }
        self.last_error = None;
        let (model, effort, speed) = {
            let applied = self.live.settings.lock();
            (applied.model.clone(), applied.effort.clone(), applied.speed)
        };
        *self.live.replay_turn.lock() = Some(turn);
        self.turn = Some(ActiveTurn {
            id: turn,
            started_at: now,
            provenance: provenance.clone(),
            delegations: 0,
            ingest_captured: false,
            // The model the live harness runs: a change that waits for a
            // restart is in the row but not applied yet.
            model,
            effort,
            speed,
        });
        if accepted {
            self.accept_turn(turn, continuation);
        }
        if self.shutdown_interruption.is_some() && self.env.is_closing() {
            let mode = if let Some(close) = &self.closing {
                close.mode
            } else if self.live.resumable.load(Ordering::Relaxed) {
                CloseMode::Park
            } else {
                CloseMode::Stop
            };
            self.refresh_shutdown_interruption(mode, false);
        }
        let record = WriteCmd::UpsertTurn(TurnRecord {
            native_end: None,
            token_usage: None,
            session: self.id,
            turn,
            started_at: now,
            ended_at: None,
            outcome: None,
        });
        let confirm_person_turn = self
            .owned_turn
            .as_ref()
            .filter(|owner| owner.confirm_start)
            .map(|owner| owner.stamp.turn);
        let record =
            if confirm_person_turn == Some(turn) && self.live.handle.history_turn_started(turn) {
                WriteCmd::Batch(vec![record, WriteCmd::ConfirmPersonStart(self.id, turn)])
            } else {
                record
            };
        if self.history_checkpoint == Some(turn) && self.live.handle.history_turn_started(turn) {
            let start = WriteCmd::Batch(vec![record, WriteCmd::ConfirmHistoryStart(self.id, turn)]);
            if let Ok(start) =
                Box::pin(self.env.guard_dispatch_write(self.id, turn, false, start)).await
            {
                self.persist_nowait(start).await;
            } else {
                self.fail_history_write_for(Some(turn)).await;
            }
        } else {
            self.persist_nowait(record).await;
        }
        self.transition(
            SessionState::Running { turn },
            Some(EventKind::TurnStarted { turn, provenance }),
            continuation.is_some(),
        )
        .await;
        if self.background_followup {
            self.background_followup = false;
            // Busy now: releasing the idle hold cannot expose a parking gap.
            let has_tasks = !self.live.row.lock().background.is_empty();
            self.live.background.store(has_tasks, Ordering::Release);
        }
    }

    /// One summary per turn; repeated model calls do not create history rows
    /// or wait for a store commit. Explicit history reads may flush early.
    async fn account_transition(&mut self, change: fleet_core::event::AccountTransition) {
        let turn = self
            .turn
            .as_ref()
            .map(|t| t.id)
            .or_else(|| self.pending_turn.as_ref().map(|(id, _)| *id));
        if let Some(run) = &mut self.account_run
            && turn.is_some()
            && run.item.turn == turn
            && let ItemBody::AccountTransition(summary) = &mut run.item.body
            && summary.connection == change.connection
        {
            summary.first_at.get_or_insert(summary.at);
            summary.at = change.at;
            summary.to = change.to;
            summary.count = summary.count.saturating_add(change.count);
            run.dirty = true;
            return;
        }
        self.flush_account_transition().await;
        self.account_run = None;
        let item = Item {
            id: ItemId::new(),
            turn,
            parent: None,
            native_id: None,
            order: Some(self.emitter.seq() + 1),
            body: ItemBody::AccountTransition(change),
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        let committed = self.commit_account_item(item.clone()).await;
        if turn.is_some() {
            self.account_run = Some(Box::new(AccountRun {
                item,
                dirty: !committed,
            }));
        }
    }

    async fn flush_account_transition(&mut self) -> bool {
        let Some(mut run) = self.account_run.take() else {
            return true;
        };
        let committed = !run.dirty || self.commit_account_item(run.item.clone()).await;
        run.dirty = !committed;
        self.account_run = Some(run);
        committed
    }

    /// Commit the item, last-account index and event floor atomically. No
    /// labels enter the store or the shared journal.
    async fn commit_account_item(&mut self, item: Item) -> bool {
        self.flush_items().await;
        let ItemBody::AccountTransition(change) = &item.body else {
            return false;
        };
        let at = change.at;
        let Ok(value) = serde_json::to_vec(&Some((&change.connection, &change.to))) else {
            tracing::error!("could not encode account history index");
            return false;
        };
        let result = self
            .env
            .store()
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertItem {
                    session: self.id,
                    item: item.clone(),
                },
                WriteCmd::PutKv {
                    key: fleet_store::items::account_state_key(self.id),
                    value,
                },
                WriteCmd::SetSessionEventSeq {
                    session: self.id,
                    seq: self.emitter.seq() + 1,
                },
            ]))
            .await;
        match result {
            Ok(_) => {
                self.emitter.emit_at(EventKind::ItemUpserted { item }, at);
                true
            }
            Err(error) => {
                tracing::error!(%error, "could not persist account transition");
                false
            }
        }
    }

    /// Drain the bounded observations already accepted at a turn boundary.
    /// At exit, close admission first and drain outstanding sender permits too.
    async fn drain_route_notices(&mut self, close: bool) {
        let Some(mut notices) = self.route_notices.take() else {
            return;
        };
        if close {
            notices.close();
            while let Some(notice) = notices.recv().await {
                if let RouteEvent::Transition(change) = notice {
                    self.account_transition(change).await;
                }
            }
        } else {
            for _ in 0..notices.len() {
                match notices.try_recv() {
                    Ok(RouteEvent::Transition(change)) => self.account_transition(change).await,
                    Ok(RouteEvent::Notice(notice)) => self.on_notice(notice).await,
                    Err(_) => break,
                }
            }
            self.route_notices = Some(notices);
        }
    }

    /// Publishes a notice and, for an error, keeps it in the transcript where
    /// it happened, so it can be read after the fact (it is otherwise only an
    /// event). A repeat of the notice just kept is not kept again.
    async fn on_notice(&mut self, mut notice: Notice) {
        if notice.severity == Severity::Info && notice.code == "permission_auto_approved" {
            return;
        }
        if notice.code == fleet_harness::compaction::CODEX_TRANSCRIPT_GAP
            && self.live.row.lock().harness.kind == fleet_core::model::HarnessKind::Codex
        {
            let project = self.live.row.lock().project_id;
            Box::pin(self.env.record_transcript_gap(self.id, project)).await;
        }
        // The service clock: the one the quota's resets are measured by.
        let now = self.env.deps.clock.now().as_millis().div_euclid(1000);
        if notice.limit.is_some() {
            let account = self
                .env
                .deps
                .endpoints
                .quota_account(self.id, &self.quota_harness());
            self.follow_quota_account(account, now);
        }
        // Noted before `mark`, which drops a repeat that moves no banner.
        if notice.severity == Severity::Error
            && notice.code == "rate_limited"
            && let Some(limit) = notice.limit.as_ref().filter(|l| l.percent == Some(100))
        {
            self.limit_hit = Some(LimitHit {
                resets_at: limit.resets_at,
                kind: limit.kind,
            });
        }
        // A usage notice that moves no banner is not news for any client.
        if !self.usage.mark(&mut notice, now) {
            return;
        }
        // A notice that moves a banner, from anyone else than the quota,
        // takes its window over; one with no news (an `allowed` event) does
        // not.
        if let Some(limit) = &notice.limit {
            self.quota_banners.remove(&limit.window);
        }
        if notice.severity == Severity::Error {
            scrub::notice(&mut notice);
        }
        let kept = (notice.severity == Severity::Error).then(|| KeptError {
            item: ItemId::new(),
            code: notice.code.clone(),
            message: clip_chars(&notice.message, MAX_OUTCOME_CHARS),
        });
        let repeat = kept.as_ref().is_some_and(|k| {
            self.last_error
                .as_ref()
                .is_some_and(|last| last.code == k.code && last.message == k.message)
        });
        let body = kept.as_ref().map(|k| {
            ItemBody::Notice(Notice {
                severity: notice.severity,
                code: k.code.clone(),
                message: k.message.clone(),
                limit: None,
                compaction: None,
            })
        });
        self.emitter.emit(EventKind::Notice { notice });
        if let (Some(kept), Some(body), false) = (kept, body, repeat) {
            let turn = self.turn.as_ref().map(|t| t.id);
            Box::pin(self.on_item(Item {
                id: kept.item,
                turn,
                body,
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            }))
            .await;
            // After `on_item`, which forgets the last error for any item.
            self.last_error = Some(kept);
        }
    }

    /// Writes the turn-end row of a turn that did not complete (a completed
    /// turn leaves none), so a reader who was not watching sees how it ended.
    /// A failure that says what the error notice just before it said takes
    /// that notice's item over (one row, not two).
    async fn record_turn_end(&mut self, turn: TurnId, outcome: &TurnOutcome) {
        if self.flush_account_transition().await {
            self.account_run = None;
        }
        if !outcome.is_abnormal() {
            return;
        }
        let outcome = outcome.clipped();
        let id = match (&outcome, self.last_error.take()) {
            (TurnOutcome::Failed { message, .. }, Some(error)) if error.message == *message => {
                error.item
            }
            _ => ItemId::new(),
        };
        self.on_item(Item {
            id,
            turn: Some(turn),
            body: ItemBody::TurnEnd(outcome),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        })
        .await;
    }

    fn has_turn(&self, turn: TurnId) -> bool {
        self.turn.as_ref().is_some_and(|t| t.id == turn)
            || matches!(self.pending_turn, Some((id, _)) if id == turn)
    }

    /// Applies the row changes of an accepted message. The next turn/state
    /// transition persists them; when an adapter accepted without announcing
    /// a start yet, the caller publishes the row directly.
    fn accept_turn(&mut self, turn: TurnId, continuation: Option<Timestamp>) -> bool {
        self.restart_turn = continuation.map(|_| turn);
        if continuation.is_some() {
            self.restart_marker = Change::Set(turn);
        }
        let mut row = self.live.row.lock();
        if self
            .compact_hold
            .as_ref()
            .is_some_and(|(id, _)| *id == turn)
            && row
                .interrupted
                .as_ref()
                .is_some_and(|record| record.cause == InterruptionCause::UsageLimit)
        {
            return false;
        }
        row.interrupted.take().is_some()
    }

    fn row_write(&mut self, snapshot: Session) -> WriteCmd {
        let mut cmds = vec![WriteCmd::UpsertSession(snapshot)];
        let binding = std::mem::take(&mut self.interruption_binding);
        if !binding.is_keep() {
            cmds.push(WriteCmd::BindDispatchInterruption(
                self.id,
                binding.value().copied(),
            ));
        }
        // Every row write carries the commit item until one is stored, so
        // the target row is never stored without it.
        if let Some(item) = self
            .handoff_run
            .as_ref()
            .and_then(|r| r.commit_item.clone())
        {
            cmds.push(WriteCmd::UpsertItem {
                session: self.id,
                item,
            });
        }
        match std::mem::replace(&mut self.restart_marker, Change::Keep) {
            Change::Keep => {}
            Change::Set(turn) => cmds.push(WriteCmd::SetRestartTurn {
                session: self.id,
                turn: Some(turn),
            }),
            Change::Reset => cmds.push(WriteCmd::SetRestartTurn {
                session: self.id,
                turn: None,
            }),
        }
        if cmds.len() == 1 {
            cmds.swap_remove(0)
        } else {
            WriteCmd::Batch(cmds)
        }
    }

    /// Returns the pending harness handoff ID when the row has one that this
    /// turn applies (the send path parks the harness, the open applies it);
    /// the refusal of Q8 B when the live harness has background work and the
    /// handoff was queued without force (checked again at the park).
    /// At the park, the pending ID must match the one the send already checked.
    fn handoff_reopen(
        &self,
        attachments: bool,
        origin: Option<OpenOrigin>,
    ) -> Result<Option<ItemId>, CallError> {
        let row = self.live.row.lock();
        let Some(pending) = row
            .handoff
            .as_ref()
            .and_then(|state| state.pending.as_ref())
        else {
            return Ok(None);
        };
        if let Some(origin) = origin {
            self.env.check_harness_launch(&row.harness, origin)?;
            self.env.check_harness_launch(&pending.harness, origin)?;
        }
        // Checked before the park: a turn the target cannot take never
        // parks this harness or stops its work.
        if attachments
            && self
                .env
                .driver_for(pending.harness.kind)
                .is_ok_and(|d| !d.capabilities(pending.harness.agent.as_deref()).attachments)
        {
            return Err(CallError::Rejected(
                ServiceError::unsupported("the new harness cannot take attached files").not_sent(),
            ));
        }
        if pending.force && self.live.background_truncated.load(Ordering::Acquire) {
            return Err(CallError::Rejected(
                super::handoff::truncated_conflict().not_sent(),
            ));
        }
        let uncovered: Vec<_> = row
            .background
            .iter()
            .filter(|t| !pending.covers_task(t))
            .cloned()
            .collect();
        if !uncovered.is_empty() {
            return Err(CallError::Rejected(
                super::handoff::background_conflict(&uncovered, &row.background, pending.force)
                    .not_sent(),
            ));
        }
        Ok(Some(pending.id))
    }

    /// The checks of a handoff's park, made at the park itself: idle, the
    /// handoff still pending, and background work only with `force` (the
    /// only consent; work that started after the turn's check counts). The
    /// work it stops is kept for the open, which lists it; the row is marked
    /// `applying`, so its next write (the park) records the attempt.
    fn begin_handoff_park(&mut self) -> Result<(), ServiceError> {
        if self.is_busy() {
            return Err(ServiceError::conflict(
                "session has a turn in flight; interrupt it first",
            ));
        }
        let mut row = self.live.row.lock();
        let background = row.background.clone();
        let state = row
            .handoff
            .as_mut()
            .filter(|h| h.pending.is_some())
            .ok_or_else(|| ServiceError::conflict("the pending handoff was cancelled"))?;
        let Some(pending) = state.pending.as_ref() else {
            return Err(ServiceError::conflict("the pending handoff was cancelled"));
        };
        // More work runs than the report lists: a park would stop it.
        if pending.force && self.live.background_truncated.load(Ordering::Acquire) {
            return Err(super::handoff::truncated_conflict().not_sent());
        }
        // The person's force covers exactly the tasks they were shown when
        // they accepted (`covers`); any other task refuses the park.
        let uncovered: Vec<_> = background
            .iter()
            .filter(|t| !pending.covers_task(t))
            .cloned()
            .collect();
        if !uncovered.is_empty() {
            return Err(super::handoff::background_conflict(
                &uncovered,
                &background,
                pending.force,
            )
            .not_sent());
        }
        state.applying = Some(pending.id);
        // Stored with the park (its row write), so a retry, a failure and a
        // restart still name the work it stopped.
        state.stopped = background
            .iter()
            .map(fleet_core::handoff::StoppedTask::of)
            .collect();
        Ok(())
    }

    /// A turn on a harness whose first turn after a handoff did not take the
    /// context (it refused the turn, or the daemon stopped first) carries it
    /// again, rebuilt from the store (`Session.handoff.due`). Once a send of
    /// it went out (`due_sent`) it is never sent again: a send record for it
    /// means delivered, none means unknown (at most once per conversation).
    async fn apply_owed_context(
        &mut self,
        turn: TurnId,
        input: &mut TurnInput,
        riders: &mut [super::TurnRider],
    ) -> crate::ServiceResult<()> {
        // Never a block saved earlier: only the debt as it is now counts.
        super::handoff::apply_context(input, riders, None);
        if let Some(run) = self.handoff_run.as_mut() {
            run.due_turn = None;
        }
        let (due_sent, from, to, since, due) = {
            let row = self.live.row.lock();
            // A queued handoff does not suppress the debt: a turn that stays
            // on this harness still carries it.
            let Some(state) = row.handoff.as_ref() else {
                return Ok(());
            };
            let Some(due) = state.due else {
                return Ok(());
            };
            // The harness left at this transition; none (a way back): itself.
            let from = state
                .earlier
                .iter()
                .find(|e| e.left_at == due)
                .map_or_else(|| row.harness.clone(), |e| e.harness.clone());
            // The open's rule: a return only to the same endpoint's
            // conversation with a native id; otherwise it opened fresh, so
            // the full history.
            let resumes = self.caps.resume;
            let since = state
                .earlier_for(&row.harness)
                .filter(|e| resumes && e.native.id.is_some() && e.endpoint == row.endpoint)
                .map(|e| e.left_at);
            (state.due_sent, from, row.harness.clone(), since, due)
        };
        let id = self.id;
        // A send the harness definitely refused, whose cleared marker the
        // store would not take: the context is still owed. The evidence and
        // the readable marker stay until a row write replaces the marker.
        let refused = due_sent
            .is_some_and(|sent| self.env.refused_handoff_sends.lock().contains(&(id, sent)));
        // A `None` marker never creates the state (this path can return
        // below without using it).
        match due_sent.filter(|_| refused) {
            Some(marker) => self.handoff_run().refused_marker = Some(marker),
            None => {
                if let Some(run) = self.handoff_run.as_mut() {
                    run.refused_marker = None;
                }
            }
        }
        let due_sent = due_sent.filter(|_| !refused);
        if let Some(sent) = due_sent {
            // A read error proves nothing: the turn is refused and the debt
            // stays, never dropped as "not delivered".
            let delivered = if self.handoff_read_fault() {
                Err(fleet_store::StoreError::Corrupt(
                    "injected handoff read failure".into(),
                ))
            } else {
                self.env
                    .store()
                    .read(move |c| fleet_store::items::input_recorded(c, id, sent))
                    .await
            };
            let delivered = match delivered {
                Ok(delivered) => delivered,
                Err(error) => {
                    tracing::warn!(session = %id, %error, "reading an owed handoff's delivery proof failed");
                    return Err(handoff_unreadable());
                }
            };
            self.drop_owed_handoff().await;
            if !delivered {
                self.handoff_unconfirmed();
            }
            return Ok(());
        }
        // After a restart the open's list is gone: the stored transition
        // (`due`) has the work the handoff stopped.
        if self
            .handoff_run
            .as_deref()
            .is_none_or(|r| r.impacted.is_empty())
        {
            // A read error refuses the turn: the context never goes out
            // without the work its handoff stopped. A missing item is a
            // definite answer (nothing to list).
            let stored = if self.handoff_read_fault() {
                Err(fleet_store::StoreError::Corrupt(
                    "injected handoff read failure".into(),
                ))
            } else {
                self.env
                    .store()
                    .read(move |c| fleet_store::items::get(c, id, due))
                    .await
            };
            match stored {
                Ok(Some(stored)) => {
                    if let fleet_core::event::ItemBody::HarnessTransition(t) = stored.item.body {
                        self.handoff_run().impacted = t.impacted;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(session = %id, %error, "reading a handoff's stopped work failed");
                    return Err(handoff_unreadable());
                }
            }
        }
        // Transition facts come from the row; only `seq`s are read, inside
        // the walk's limits (the work a handoff stopped was listed once).
        let context = self
            .env
            .handoff_context(&super::handoff::ContextFor {
                session: id,
                from: &from,
                to: &to,
                since,
                impacted: self.handoff_run.as_deref().map_or(&[], |r| &r.impacted),
            })
            .await;
        match context {
            Ok(context) => {
                // Kept until the proof (a refused send carries it again).
                super::handoff::apply_context(input, riders, Some(context.text));
                self.handoff_run().due_turn = Some(turn);
            }
            // A return whose cutoff is gone fails closed: never the full
            // history to a conversation that has most of it, and never a
            // turn without it. The debt stays; the turn is refused.
            Err(error) if error.code == fleet_protocol::error::ErrorCode::Conflict => {
                tracing::warn!(session = %id, code = ?error.code, "an owed handoff context has no return point");
                return Err(ServiceError::conflict(
                    "the history this conversation still owes cannot be placed (its return point is gone); nothing was sent. Stop this session and start a new one to continue",
                )
                .not_sent());
            }
            // Any other failure (a store read) keeps the debt and refuses
            // the turn: it never goes out without the history it owes.
            Err(error) => {
                tracing::warn!(session = %id, code = ?error.code, "building an owed handoff context failed");
                return Err(ServiceError::unavailable(
                    "the handoff history could not be read; nothing was sent, try again",
                )
                .not_sent());
            }
        }
        Ok(())
    }

    /// A test-injected failure of an owed handoff's store read.
    #[cfg_attr(
        not(feature = "test-support"),
        expect(
            clippy::unused_self,
            reason = "reads the test-support fault flag when feature test-support is enabled"
        )
    )]
    fn handoff_read_fault(&self) -> bool {
        #[cfg(feature = "test-support")]
        return self
            .env
            .fail_handoff_reads
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        #[cfg(not(feature = "test-support"))]
        false
    }

    /// Step 7 of the apply table: before the input that carries the context
    /// is dispatched, the row records its echo (awaited, so a crash after the
    /// dispatch never sends it again).
    async fn mark_handoff_sent(&mut self, echo: ItemId) -> bool {
        // Staged: the live row (readable) changes only once this is stored.
        let snapshot = {
            let mut row = self.live.row.lock().clone();
            let Some(state) = row.handoff.as_mut() else {
                return true;
            };
            state.due_sent = Some(echo);
            row
        };
        let cmd = self.row_write(snapshot);
        #[cfg(test)]
        self.env.handoff_echo_write.pause(self.id).await;
        let written = self.env.store().write(cmd).await;
        match written {
            Ok(_) => {
                self.clear_commit_item();
                if let Some(state) = self.live.row.lock().handoff.as_mut() {
                    state.due_sent = Some(echo);
                }
                // The new marker replaced the refused one on disk: that
                // refusal's evidence is spent.
                if let Some(old) = self
                    .handoff_run
                    .as_mut()
                    .and_then(|r| r.refused_marker.take())
                {
                    self.env
                        .refused_handoff_sends
                        .lock()
                        .remove(&(self.id, old));
                }
                true
            }
            Err(error) => {
                tracing::warn!(session = %self.id, %error, "recording a handoff context send failed");
                self.forget_handoff_sent();
                false
            }
        }
    }

    /// The send of the owed context did not go out: it stays owed. The live
    /// row was never changed (the marker is staged until it is stored).
    fn forget_handoff_sent(&mut self) {
        if let Some(run) = self.handoff_run.as_mut() {
            run.refused_marker = None;
            run.due_turn = None;
            run.display = None;
            run.echo = None;
        }
    }

    /// This open's handoff state, created on first use.
    fn handoff_run(&mut self) -> &mut HandoffRun {
        self.handoff_run.get_or_insert_default()
    }

    /// A row write stored the commit item (or the handoff stopped).
    fn clear_commit_item(&mut self) {
        if let Some(run) = self.handoff_run.as_mut() {
            run.commit_item = None;
        }
    }

    /// Step 6 of the apply table: the target row and its transition item in
    /// one batch. `false` when it was not stored (the item then rides on
    /// every later row write until one is).
    async fn commit_open(
        &mut self,
        item: Option<Item>,
        handoff: Option<&super::handoff::HandoffOpen>,
        existing: Option<&super::acp::ExistingOpen>,
    ) -> bool {
        let snapshot = self.live.row.lock().clone();
        let upsert = if let Some(existing) = existing {
            match existing.commit(snapshot) {
                Ok(command) => command,
                Err(error) => {
                    tracing::warn!(session = %self.id, %error, "staging the ACP actor's first write failed");
                    return false;
                }
            }
        } else {
            WriteCmd::UpsertSession(snapshot)
        };
        let mut cmds = Vec::new();
        if let Some(open) =
            handoff.filter(|open| !open.way_back && open.durable.harness.kind == HarnessKind::Acp)
        {
            cmds.push(WriteCmd::ArchiveAcpBinding(self.id, open.pending.id));
        }
        cmds.push(upsert);
        if handoff.is_some_and(|open| !open.way_back) {
            cmds.push(WriteCmd::PruneAcpArchives(self.id));
        }
        if let Some(item) = &item {
            cmds.push(WriteCmd::UpsertItem {
                session: self.id,
                item: item.clone(),
            });
        }
        #[cfg(feature = "test-support")]
        let injected = self
            .env
            .fail_handoff_commit
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok();
        #[cfg(not(feature = "test-support"))]
        let injected = false;
        let written = if injected {
            Err(fleet_store::StoreError::Corrupt(
                "injected handoff commit failure".into(),
            ))
        } else {
            self.env
                .store()
                .write(WriteCmd::Batch(cmds))
                .await
                .map(|_| ())
        };
        match written {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(session = %self.id, %error, "committing a harness handoff failed");
                // Replaces any earlier item, as `None` too.
                if item.is_some() {
                    self.handoff_run().commit_item = item;
                } else {
                    self.clear_commit_item();
                }
                false
            }
        }
    }

    /// Stops a handoff fail-closed: the harness closes and the actor ends
    /// with no write but the old row (`durable`, parked, `applying` kept),
    /// best effort; recovery handles what the store holds.
    async fn fail_closed(&mut self, durable: Option<Session>) {
        tracing::error!(session = %self.id, "harness handoff stopped fail-closed");
        // No `session_ended` follows this exit: what the open granted stops
        // working at once, before the close (which can take up to its
        // timeout).
        self.revoke_open_grants();
        let handle = Arc::clone(&self.live.handle);
        let _ =
            tokio::time::timeout(CLOSE_TIMEOUT, handle.close(fleet_harness::CloseMode::Park)).await;
        // No question stays open past the stop (as at an exit): nothing here
        // answers it any more, and no recount runs after this.
        self.open_questions.clear();
        self.live.row.lock().open_questions = 0;
        let parked = match durable {
            Some(mut row) => {
                row.state = SessionState::Parked;
                row.open_questions = 0;
                let stored = self
                    .env
                    .store()
                    .write(WriteCmd::UpsertSession(row.clone()))
                    .await
                    .is_ok();
                if stored {
                    self.env.bus().publish(EventBody::SessionUpserted(row));
                }
                stored
            }
            None => false,
        };
        if !parked {
            // The stored row may still count questions even when the live one
            // does not (an earlier zero write may have been lost): clear the
            // count alone, since a row write is what just failed or was not
            // made.
            self.clear_stored_open_questions().await;
        }
        self.clear_commit_item();
        self.finished = true;
    }

    /// Queues a naming-only `NameTurn` and starts its write at once, off the
    /// actor loop, unless a naming write is in flight (it then goes when that
    /// one ends). A failed name's retry timer never holds a new name. A write
    /// that finds the item not stored yet is no failure: that item's own
    /// write carries its prompt mark.
    fn name_turn(&mut self, turn: TurnId, item: ItemId) {
        let name = (turn, item);
        if !self.new_names.contains(&name) && !self.failed_names.contains(&name) {
            self.new_names.push(name);
        }
        self.write_names();
    }

    /// The retry timer fired: the failed names go with the next write.
    fn retry_names(&mut self) {
        if let Some((_, waited)) = self.name_retry.take() {
            self.name_retry_due = Some(waited);
        }
        self.write_names();
    }

    /// Starts a naming write, off the actor loop, when none is in flight:
    /// every new name, and the failed names once their retry is due. A slow
    /// store never holds the loop; `on_names_written` takes the result. The
    /// task starts no write once the actor dropped the receiver (teardown).
    fn write_names(&mut self) {
        if self.names_in_flight.is_some() {
            return;
        }
        let retried = self.name_retry_due.take();
        let mut names = std::mem::take(&mut self.new_names);
        if retried.is_some() {
            names.append(&mut self.failed_names);
        }
        if names.is_empty() {
            return;
        }
        let (store, session) = (self.env.store().clone(), self.id);
        let (done, rx) = oneshot::channel();
        self.names_in_flight = Some(rx);
        tokio::spawn(async move {
            let mut failed = Vec::new();
            for (turn, item) in names {
                if done.is_closed() {
                    return;
                }
                let cmd = WriteCmd::NameTurn {
                    session,
                    turn,
                    item,
                };
                if let Err(error) = store.write(cmd).await {
                    tracing::warn!(%session, %error, "naming a turn failed; retrying");
                    failed.push((turn, item));
                }
            }
            let next = retried.map_or(NAME_RETRY_FIRST, |waited| (waited * 2).min(NAME_RETRY_MAX));
            let _ = done.send((failed, next));
        });
    }

    /// A naming write ended: what failed waits for the retry timer (1 s after
    /// a first attempt, else twice the last wait, at most `NAME_RETRY_MAX`;
    /// a timer already set stays), and names queued meanwhile go at once.
    fn on_names_written(&mut self, result: Option<NamesRetried>) {
        self.names_in_flight = None;
        let (failed, next) = result.unwrap_or_default();
        let again = u64::try_from(failed.len()).unwrap_or(u64::MAX);
        self.env
            .counters
            .turn_name_failures
            .fetch_add(again, Ordering::Relaxed);
        for name in failed {
            if !self.failed_names.contains(&name) {
                self.failed_names.push(name);
            }
        }
        if !self.failed_names.is_empty()
            && self.name_retry.is_none()
            && self.name_retry_due.is_none()
        {
            self.name_retry = Some((Instant::now() + next, next));
        }
        self.write_names();
    }

    /// Removes the stored row's open-question count (only that field), then
    /// announces the stored row. Best effort: a failure is logged.
    async fn clear_stored_open_questions(&self) {
        let store = self.env.store();
        if let Err(error) = store.write(WriteCmd::ClearOpenQuestions(self.id)).await {
            tracing::warn!(session = %self.id, %error, "could not clear the stored question count");
            return;
        }
        let id = self.id;
        if let Ok(Some(row)) = store
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
        {
            self.env.bus().publish(EventBody::SessionUpserted(row));
        }
    }

    /// A forced worktree removal asked this session to go away.
    fn removal_requested(&self) -> bool {
        self.admitted
            .as_ref()
            .is_some_and(|a| a.removal_token().is_cancelled())
    }

    /// Revokes everything the open granted the harness (the fleet tools and
    /// route token, the gateway route, the session credential and process
    /// bindings) while the actor keeps its admission until teardown ends.
    fn revoke_open_grants(&mut self) {
        if let Some(hooks) = self.env.hooks() {
            hooks.open_failed(self.id);
        }
        if let Some(admitted) = self.admitted.as_mut() {
            admitted.release_routes();
        }
    }

    /// A test-injected failure of a handoff settle write (the proof batch
    /// or a refused send's cleared `due_sent`).
    #[cfg_attr(
        not(feature = "test-support"),
        expect(
            clippy::unused_self,
            reason = "reads the test-support fault counter when feature test-support is enabled"
        )
    )]
    fn settle_fault(&self) -> bool {
        #[cfg(feature = "test-support")]
        return self
            .env
            .fail_handoff_settle
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok();
        #[cfg(not(feature = "test-support"))]
        false
    }

    /// Stores `next`, retried once; only once it is stored does it become
    /// the live row (and get published). `false` when both writes failed:
    /// the live row is then unchanged.
    async fn store_row_durably(&mut self, next: Session) -> bool {
        for _ in 0..2 {
            let cmd = self.row_write(next.clone());
            let written = if self.settle_fault() {
                false
            } else {
                self.env.store().write(cmd).await.is_ok()
            };
            if written {
                self.clear_commit_item();
                *self.live.row.lock() = next.clone();
                self.env.bus().publish(EventBody::SessionUpserted(next));
                return true;
            }
        }
        false
    }

    /// Drops the owed context (`due`, `due_sent` and a return's earlier
    /// entry) and publishes the row.
    async fn drop_owed_handoff(&mut self) {
        {
            let mut row = self.live.row.lock();
            let harness = row.harness.clone();
            let native = row.native.id.clone();
            let endpoint = row.endpoint;
            let Some(state) = row.handoff.as_mut() else {
                return;
            };
            state.due = None;
            state.due_sent = None;
            // Only the conversation this open resumed.
            state.earlier.retain(|e| {
                !(e.harness == harness
                    && native.is_some()
                    && e.native.id == native
                    && e.endpoint == endpoint)
            });
            if fleet_core::handoff::is_absent(&row.handoff) {
                row.handoff = None;
            }
        }
        self.publish_row().await;
    }

    fn handoff_unconfirmed(&mut self) {
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "handoff_context_unconfirmed".into(),
                message:
                    "the handoff context may not have reached this harness; it is not sent again"
                        .into(),
                limit: None,
                compaction: None,
            },
        });
    }

    /// The start of the turn that carried the handoff context: a definite
    /// refusal (or nothing sent) keeps `due` for the next turn and drops
    /// `due_sent` (7′ of the apply table); otherwise the harness's proof
    /// settles it (`on_input_settled`).
    async fn settle_handoff_due(&mut self, turn: TurnId, outcome: Option<StartOutcome>) {
        let Some(run) = self
            .handoff_run
            .as_mut()
            .filter(|r| r.due_turn == Some(turn))
        else {
            return;
        };
        run.due_turn = None;
        if !matches!(
            outcome,
            Some(StartOutcome::Refused | StartOutcome::EndedUnsent | StartOutcome::NotSent)
        ) {
            return;
        }
        run.display = None;
        run.echo = None;
        // The live row changes only once the store holds the change: never
        // a readable row the store does not have.
        let (next, sent) = {
            let mut next = self.live.row.lock().clone();
            let sent = next
                .handoff
                .as_mut()
                .and_then(|state| state.due_sent.take());
            (next, sent)
        };
        let Some(sent) = sent else {
            return;
        };
        if !self.store_row_durably(next).await {
            tracing::error!(session = %self.id, "saving a refused handoff send failed");
            // The refusal was definite: the next open still owes the context.
            self.env
                .refused_handoff_sends
                .lock()
                .insert((self.id, sent));
            Box::pin(self.fail_closed(None)).await;
        }
    }

    async fn publish_row(&mut self) {
        let snapshot = self.live.row.lock().clone();
        let cmd = self.row_write(snapshot.clone());
        if let Err(error) = self.env.store().write(cmd).await {
            self.fail_history_write().await;
            tracing::warn!(session = %self.id, error = %error, "persisting accepted turn row failed");
        } else {
            self.clear_commit_item();
        }
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    /// Cancel abandoned blocking requests, deny a delegate's request to
    /// leave plan mode, otherwise allow full-access tools using only offered
    /// options. Live questions always reach the person.
    async fn auto_respond(&mut self, request: &ApprovalRequest) -> bool {
        let cancelled = self.interrupted_turn == Some(request.turn)
            || !self.has_turn(request.turn)
            || self.closing.is_some();
        let (mode, delegate) = {
            let row = self.live.row.lock();
            (
                self.approval_mode.unwrap_or(row.permission_mode),
                row.parent.is_some(),
            )
        };
        // Claude's `ExitPlanMode` in a delegate: no person watches it, and a
        // delegate's plan is its answer to the delegating agent.
        let plan_exit = !cancelled
            && delegate
            && matches!(&request.subject, ApprovalSubject::Tool { name, .. } if name == "ExitPlanMode");
        let eligible = if cancelled {
            request.subject.blocks_turn()
        } else {
            plan_exit
                || mode == PermissionMode::FullAccess
                    && !self.automatic_withdrawn
                    && matches!(&request.subject, ApprovalSubject::Tool { name, .. } if name != "AskUserQuestion")
        };
        if !eligible {
            return false;
        }
        let option = if cancelled {
            None
        } else if plan_exit {
            request
                .options
                .iter()
                .find(|o| o.effect == DecisionEffect::DenyOnce)
                .or_else(|| {
                    request
                        .options
                        .iter()
                        .find(|o| o.effect == DecisionEffect::DenyAlways)
                })
        } else {
            // The harness answers automatically by itself (from the mode the
            // daemon set): a request it shows is for the person.
            if self.live.handle.answers_automatically() {
                return false;
            }
            let once = request
                .options
                .iter()
                .find(|o| o.effect == DecisionEffect::AllowOnce);
            // Never a persistent grant: it could outlive full access inside
            // the harness (after a lowering). A person decides instead.
            if once.is_none() && request.options.iter().any(|o| o.effect.allows()) {
                return false;
            }
            if once.is_some() && self.live.mode_edits_pending() {
                // A mode edit is received but not applied yet: the mode this
                // allow would rest on may be gone. A person decides.
                self.needs_person("a permission mode change for this session is not applied yet")
                    .await;
                return false;
            }
            once
        };
        if let Some(pending) = self.approvals.iter_mut().find(|p| p.id == request.id) {
            if pending.responding {
                return true;
            }
            pending.responding = true;
        }
        // An allow is checked again where the adapter commits it: a mode
        // change the harness reports while the answer waits refuses it.
        let epoch = option
            .is_some_and(|o| o.effect.allows())
            .then(|| AuthorityEpoch::at(self.stream.mode_reports(), self.mode_reports_handled));
        let decision = option.map_or(Decision::Cancelled, |o| Decision::Selected {
            option: o.id.clone(),
            effect: o.effect,
            message: plan_exit.then(|| PLAN_EXIT_DENIED.to_owned()),
        });
        let handle = Arc::clone(&self.live.handle);
        let id = request.id;
        match self
            .drive_approval(async move { handle.respond_with_outcome(id, decision, epoch).await })
            .await
        {
            Ok(sent) => {
                let (severity, code, message) = match sent {
                    Decision::Selected { effect, .. } if effect.allows() => (
                        Severity::Info,
                        "permission_auto_approved",
                        "Tool permission auto-approved in full access",
                    ),
                    Decision::Selected { .. } if plan_exit => (
                        Severity::Info,
                        "plan_exit_denied",
                        "Leaving plan mode denied: a delegate finishes its step with its answer",
                    ),
                    Decision::Selected { .. } => (
                        Severity::Info,
                        "permission_auto_denied",
                        "Tool permission denied",
                    ),
                    _ if cancelled => (
                        Severity::Info,
                        "permission_auto_cancelled",
                        "Approval cancelled because its turn stopped or is no longer active",
                    ),
                    _ if option.is_none() && !plan_exit => (
                        Severity::Warning,
                        "permission_auto_cancelled",
                        "Full-access tool permission cancelled: the harness offered no allow option",
                    ),
                    _ => (
                        Severity::Info,
                        "permission_auto_cancelled",
                        "Tool permission cancelled by the harness",
                    ),
                };
                tracing::info!(session = %self.id, request = %id, item = ?request.item, code, "automatic approval decision");
                self.on_notice(Notice {
                    severity,
                    code: code.into(),
                    message: message.into(),
                    limit: None,
                    compaction: None,
                })
                .await;
                true
            }
            // A response can race the adapter's own cancellation/resolution.
            Err(HarnessError::UnknownRequest(_)) => true,
            // The harness refused the allow at its commit point and sent
            // nothing (the ACP actor also cancelled the request itself).
            // Cancel it; it is never shown again, unless the cancel fails:
            // then a person sees it, told why.
            Err(HarnessError::AuthorityChanged) => {
                tracing::info!(session = %self.id, request = %id, "automatic allow withdrawn before it was sent");
                let handle = Arc::clone(&self.live.handle);
                match self
                    .drive_approval(async move { handle.respond(id, Decision::Cancelled).await })
                    .await
                {
                    // `UnknownRequest`: the harness holds no such open request
                    // (it withdrew it, or the turn's end did). Nobody can
                    // answer it there, so it is never shown again.
                    Ok(()) => {
                        self.on_notice(Notice {
                            severity: Severity::Info,
                            code: "permission_auto_withdrawn".into(),
                            message: "Automatic approval withdrawn: the session's mode or turn changed before it was sent; the request was cancelled".into(),
                            limit: None,
                            compaction: None,
                        })
                        .await;
                        true
                    }
                    Err(HarnessError::UnknownRequest(_)) => true,
                    Err(error) => {
                        tracing::warn!(session = %self.id, request = %id, %error, "withdrawn automatic allow could not be cancelled");
                        if let Some(pending) = self.approvals.iter_mut().find(|p| p.id == id) {
                            pending.responding = false;
                        }
                        self.on_notice(Notice {
                            severity: Severity::Warning,
                            code: "permission_cancel_failed".into(),
                            message: format!("Automatic approval withdrawn, but the request could not be cancelled ({error}); it waits for you"),
                            limit: None,
                            compaction: None,
                        })
                        .await;
                        !self.has_turn(request.turn)
                    }
                }
            }
            // The harness will not take an automatic answer for this request
            // (or has no queue room for one now): a person decides, told why
            // (unless the turn's end withdrew it).
            Err(HarnessError::NeedsPerson(why)) => {
                if let Some(pending) = self.approvals.iter_mut().find(|p| p.id == id) {
                    pending.responding = false;
                }
                self.needs_person(why).await;
                !self.has_turn(request.turn)
            }
            Err(HarnessError::Unavailable(why)) => {
                if let Some(pending) = self.approvals.iter_mut().find(|p| p.id == id) {
                    pending.responding = false;
                }
                self.needs_person(&why).await;
                !self.has_turn(request.turn)
            }
            Err(HarnessError::Closed) if cancelled => true,
            Err(error) => {
                // `drive` may have drained the turn's end before a cancelled
                // adapter request answered: do not resurrect that approval.
                let active = self.has_turn(request.turn);
                if active {
                    tracing::error!(session = %self.id, request = %id, %error, "full-access permission response failed");
                    self.fault = Some("could not answer a full-access tool permission".to_owned());
                    self.on_notice(Notice {
                        severity: Severity::Error,
                        code: "permission_auto_approve_failed".into(),
                        message: "Could not answer a full-access tool permission; the session was stopped instead of waiting for approval".into(),
                        limit: None,
                        compaction: None,
                    }).await;
                }
                true
            }
        }
    }

    /// Says why a request goes to a person instead of an automatic answer.
    async fn needs_person(&mut self, why: &str) {
        self.on_notice(Notice {
            severity: Severity::Info,
            code: "permission_needs_person".into(),
            message: format!("Not approved automatically: {why}"),
            limit: None,
            compaction: None,
        })
        .await;
    }

    async fn on_approval_requested(&mut self, mut request: ApprovalRequest) {
        if self.auto_respond(&request).await {
            return;
        }
        let turn = request.turn;
        let pending = PendingApproval::of(&request);
        if !scrub::displayable_approval(&mut request) {
            let notice = Notice {
                severity: Severity::Warning,
                code: "approval_not_displayable".into(),
                message: "Fleet could not show a request in full, so it was cancelled".into(),
                limit: None,
                compaction: None,
            };
            self.flush_items().await;
            let store = self.env.store();
            if let Err(error) = self.emitter.retain_notice(store, notice.clone()).await {
                tracing::warn!(session = %self.id, %error, "approval warning not kept");
                self.on_notice(notice).await;
            }
            let id = request.id;
            let handle = Arc::clone(&self.live.handle);
            if pending.blocks()
                && let Err(error) = self
                    .drive_approval(async move { handle.respond(id, Decision::Cancelled).await })
                    .await
                && !matches!(error, HarnessError::UnknownRequest(_))
            {
                self.fault = Some("could not cancel an approval with a private reply key".into());
            }
            return;
        }
        if pending.plan && self.live.row.lock().parent.is_some() {
            // A delegate: its plan already went to the delegating session as
            // the turn's answer (the plan item is the report), and nobody
            // here waits to answer it. The parent decides what follows.
            self.emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Info,
                    code: "plan_reported".into(),
                    message:
                        "Proposed plan reported to the delegating session as this turn's answer"
                            .into(),
                    limit: None,
                    compaction: None,
                },
            });
            return;
        }
        if pending.plan {
            // A new proposal replaces the one still waiting.
            self.withdraw_plans();
        }
        let plan = pending.plan;
        let blocks = pending.blocks();
        if self.approvals.len() < MAX_PENDING_APPROVALS {
            self.live.approvals.lock().push(request.clone());
            self.approvals.push(pending);
        } else if !blocks {
            // An async question nobody could answer is not shown: the
            // agent's message still holds it as text, and the turn goes on.
            tracing::warn!(session = %self.id, "too many pending approvals; async question not shown");
            return;
        } else {
            // Never show a blocking request whose id clients cannot retrieve.
            let handle = Arc::clone(&self.live.handle);
            let id = request.id;
            if let Err(error) = self
                .drive_approval(async move { handle.respond(id, Decision::Cancelled).await })
                .await
                && !matches!(error, HarnessError::UnknownRequest(_))
            {
                tracing::warn!(session = %self.id, request = %id, %error, "cannot cancel approval beyond the limit");
                self.fault = Some(
                    "too many pending approvals; could not cancel the excess request".to_owned(),
                );
            }
            self.on_notice(Notice {
                severity: Severity::Warning,
                code: "approval_limit".into(),
                message: "Too many pending approvals; excess request cancelled".into(),
                limit: None,
                compaction: None,
            })
            .await;
            return;
        }
        if !blocks {
            // An async question or a proposed plan: the turn goes on (or is
            // over), the session state stays. A plan of the running turn is
            // published once the turn has ended.
            let during_turn = self.turn.as_ref().is_some_and(|t| t.id == turn)
                || matches!(&self.pending_turn, Some((t, _)) if *t == turn);
            if plan && during_turn {
                self.deferred_offers.push(request);
            } else {
                self.emitter.emit(EventKind::ApprovalRequested { request });
            }
            if plan {
                self.sync_pending_plan().await;
            }
            return;
        }
        self.transition(
            SessionState::AwaitingApproval { turn },
            Some(EventKind::ApprovalRequested { request }),
            false,
        )
        .await;
    }

    async fn on_approval_resolved(&mut self, request: RequestId, decision: Decision) {
        self.refresh_shutdown_before_drain();
        let pending = self.approvals.iter_mut().find(|p| p.id == request);
        let by = pending.and_then(|p| p.answered_by.take());
        let decision = match self.approvals.iter().position(|p| p.id == request) {
            Some(at) => self.approvals.remove(at).redacted(decision),
            // Not tracked (over the cap): which answers were secret is not
            // known here, so none of the typed text goes out.
            None => redact_all(decision),
        };
        // The decision that was taken, with its secrets hidden: a stop can have made it a cancel.
        let answered = by.and_then(|by| {
            let offered = self.live.approvals.lock();
            let asked = offered.iter().find(|r| r.id == request)?;
            Some((by, fleet_core::approval::answer_text(asked, &decision)?))
        });
        self.live.approvals.lock().retain(|r| r.id != request);
        let lead = EventKind::ApprovalResolved { request, decision };
        match self.state {
            SessionState::AwaitingApproval { turn }
                if !self.approvals.iter().any(PendingApproval::blocks) =>
            {
                self.transition(SessionState::Running { turn }, Some(lead), false)
                    .await;
            }
            _ => self.emitter.emit(lead),
        }
        // The answer went into the tool call: Focus Mode shows this item in its place.
        if let Some((by, message)) = answered {
            Box::pin(self.on_item(Item {
                id: ItemId::new(),
                turn: self.turn.as_ref().map(|t| t.id),
                body: ItemBody::Notice(Notice {
                    severity: Severity::Info,
                    code: fleet_core::approval::PERSON_ANSWER.into(),
                    message,
                    limit: None,
                    compaction: None,
                }),
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: Some(by),
                hosted_message_id: None,
            }))
            .await;
            // As for a typed message: a crash must not take the words out of the chat.
            Box::pin(self.flush_items()).await;
        }
        self.sync_pending_plan().await;
    }

    /// Tracks the running turn's native wait: `waiting` for call `id`, or
    /// not (any more). Tells the hooks when one begins.
    fn note_native_wait(&mut self, id: ItemId, waiting: bool) {
        let was = self.native_wait.is_some();
        if waiting {
            self.native_wait = Some(id);
        } else if self.native_wait == Some(id) {
            self.native_wait = None;
        }
        let now = self.native_wait.is_some();
        self.live.native_wait.store(now, Ordering::Relaxed);
        if now
            && !was
            && let Some(hooks) = self.env.hooks()
        {
            hooks.native_wait_started(self.id);
        }
    }

    async fn settle_held_start(&mut self, turn: TurnId) {
        match self.live.handle.start_verdict(turn) {
            StartVerdict::Taken => {
                self.held_text.remove(&turn);
            }
            StartVerdict::Refused => self.finish_held_input(false, Some(turn)).await,
            StartVerdict::Unknown => {
                self.held_input_notice(turn, "delivery_unknown", HELD_UNKNOWN)
                    .await;
                self.finish_held_input(false, None).await;
            }
        }
    }

    async fn on_turn_ended(
        &mut self,
        turn: TurnId,
        outcome: TurnOutcome,
        usage: Option<Usage>,
        source: TurnEndSource,
    ) {
        Box::pin(self.on_turn_ended_with_history_proof(turn, outcome, usage, source, false)).await;
    }

    async fn on_turn_ended_with_history_proof(
        &mut self,
        turn: TurnId,
        mut outcome: TurnOutcome,
        mut usage: Option<Usage>,
        source: TurnEndSource,
        history_proven: bool,
    ) {
        scrub::outcome(&mut outcome);
        #[cfg(test)]
        self.env.turn_settlement_gate.pause(self.id).await;
        let provider_end = self.provider_turn == Some(turn);
        if provider_end {
            if source != TurnEndSource::Provider
                || !Box::pin(self.write_provider_fence(turn, true)).await
            {
                return;
            }
            self.provider_turn = None;
            self.provider_unfenced = false;
            self.stream.resolve_observed_start(turn);
            if !self.has_turn(turn) {
                self.emitter.emit(EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage,
                });
                self.own_end = Some(None);
                self.tell_own_end(self.closing.is_none());
                return;
            }
        } else if self.provider_turn.is_some()
            && !self.has_turn(turn)
            && !self.owns_committed_turn(turn)
        {
            self.emitter.emit(EventKind::TurnEnded {
                turn,
                outcome,
                usage,
            });
            return;
        }
        if self.owned_turn.is_some() && !self.owns_committed_turn(turn)
            || (self.held_input.is_some()
                || self.held_start.is_some()
                || self.accepted_start.is_some_and(|(_, held)| held))
                && self.is_busy()
                && !self.has_turn(turn)
                && self.history_checkpoint != Some(turn)
                && !self.owned_history.contains(&turn)
        {
            self.emitter.emit(EventKind::TurnEnded {
                turn,
                outcome,
                usage,
            });
            return;
        }
        // A local end is no proof: the proof of the real end, or the exit, comes later.
        if source != TurnEndSource::AdapterLocal
            && self
                .report_steer
                .as_ref()
                .is_some_and(|pending| pending.identity.turn() == turn)
        {
            let ended = source == TurnEndSource::Provider && self.closing.is_none();
            Box::pin(self.finish_report_steer(ended)).await;
        }
        // The model the stopped turn ran on, before the turn closes (the
        // row's model may have changed since the turn started).
        let turn_model = self
            .turn
            .as_ref()
            .filter(|t| t.id == turn)
            .and_then(|t| t.model.clone());
        if let Some(tokens) = usage.as_mut().and_then(|u| u.tokens.as_mut())
            && let Some(active) = self.turn.as_ref().filter(|t| t.id == turn)
        {
            // A missing native model can mean several pipeline models. Keep
            // that ambiguity instead of relabeling consumption as one model.
            // A helper, a fallback or a refused change ran another model: no effort.
            // An endpoint can rename the selected model: the name that was sent counts.
            let sent = active.model.as_ref().map(|name| self.model_sent(name));
            let set = self.live.handle.resolved_model(sent.as_deref());
            if tokens.effort.is_none() && tokens.model.is_some() && tokens.model == set {
                tokens.effort.clone_from(&active.effort);
            }
        }
        let (background, delegate, endpoint, native_sign_in, can_park) = {
            let row = self.live.row.lock();
            let resumable = self.caps.resume && row.native.id.is_some();
            (
                !row.background.is_empty(),
                row.parent.is_some(),
                row.endpoint,
                row.native_sign_in,
                resumable
                    && row.harness.kind == HarnessKind::Codex
                    && self.failed.is_none()
                    && self.fault.is_none(),
            )
        };
        let pending = matches!(&self.pending_turn, Some((t, _)) if *t == turn);
        let known = matches!(&self.turn, Some(t) if t.id == turn) || pending;
        let native_end = source == TurnEndSource::Provider
            && !self.live.handle.start_was_refused(turn)
            && (history_proven || self.live.handle.history_turn_closed(turn));
        // The proof of a turn that already ended here, while the session closes.
        let drained = self.turn.is_none() && self.pending_turn.is_none();
        let tail = history_proven && self.closing.is_some() && drained;
        if !known && (self.history_checkpoint == Some(turn) || self.owned_history.contains(&turn)) {
            if self.history_checkpoint == Some(turn) && native_end && (tail || !self.is_busy()) {
                self.history_quiet = Some(turn);
                Box::pin(self.env.note_history_closure(self.id, turn)).await;
                self.flush_items().await;
                let _ = self.write_history_end(turn, true).await;
                self.settle_history(turn).await;
                #[cfg(feature = "test-support")]
                self.env.turn_idle_pause.pause(self.id).await;
            }
            if source == TurnEndSource::Provider
                && self.charged_turn().is_none()
                && self.finish_owned_turn(turn, source).await
                && delegate
            {
                if self.closing.is_some() {
                    self.closed_uncharged = Some(turn);
                } else if let Some(hooks) = self.env.hooks() {
                    hooks.uncharged_turn_released(self.id, turn, true);
                }
            }
            return;
        }
        if let Some(id) = self.native_wait {
            self.note_native_wait(id, false);
        }
        self.echoed.clear();
        let mut owned = self.take_charged_end(turn, source);
        let defer_owned_end =
            owned.is_some() && self.closing.is_some() && (!self.closing_report_wait() || can_park);
        if defer_owned_end {
            self.closing_owned_end = owned.take().map(Box::new);
        }
        let mut uncharged_released = false;
        if owned.is_none() && self.charged_turn().is_none() {
            uncharged_released = self.finish_owned_turn(turn, source).await && delegate;
            if uncharged_released && self.closing.is_some() {
                self.closed_uncharged = Some(turn);
                uncharged_released = false;
            }
        }
        if self.requires_history_checkpoint && native_end && known {
            self.history_quiet = Some(turn);
        }
        let system_turn =
            self.turn
                .as_ref()
                .is_some_and(|active| active.id == turn && active.provenance == Provenance::System)
                || self.pending_turn.as_ref().is_some_and(|(id, provenance)| {
                    *id == turn && *provenance == Provenance::System
                });
        let usage_turn_started = self
            .usage_turn_started
            .filter(|(id, _)| *id == turn)
            .map(|(_, at)| at);
        if usage_turn_started.is_some() {
            self.usage_turn_started = None;
        }
        let compacting = self
            .compact_hold
            .as_ref()
            .is_some_and(|(id, _)| *id == turn);
        let routed_generation = self.routed_antigravity_generation();
        let routed_limit = routed_generation
            .and_then(|generation| {
                self.env
                    .deps
                    .endpoints
                    .take_routed_gemini_usage_limit(self.id, generation, turn)
            })
            .filter(|_| {
                known
                    && endpoint.is_some()
                    && self.closing.is_none()
                    && self.interrupted_turn != Some(turn)
                    && !compacting
                    && matches!(outcome, TurnOutcome::Completed | TurnOutcome::Failed { .. })
            });
        if !known && (tail || !self.state.is_busy()) {
            // A stray end for a turn we never saw: report it, change nothing.
            tracing::debug!(session = %self.id, %turn, "TurnEnded for unknown turn");
            self.emitter.emit(EventKind::TurnEnded {
                turn,
                outcome: outcome.clone(),
                usage,
            });
            if let Some(owned) = owned
                && let Some(hooks) = self.env.hooks()
            {
                let parent = self.live.row.lock().parent;
                hooks.turn_ended(TurnEnd {
                    session: self.id,
                    endpoint,
                    parent,
                    turn,
                    outcome,
                    retry: false,
                    source,
                    owned: Some(owned),
                    final_message: None,
                    closing: self.closing.is_some(),
                    report_wait_close: self.closing_report_wait(),
                    background,
                });
            }
            if uncharged_released && let Some(hooks) = self.env.hooks() {
                hooks.uncharged_turn_released(self.id, turn, true);
            }
            return;
        }
        // Set before publishing Idle or awaiting anything: the task set may
        // clear before the broker consumes this turn's completion hook.
        let hooks = self.env.hooks();
        self.background_followup = delegate
            && background
            && matches!(outcome, TurnOutcome::Completed)
            && (owned.is_some() && source == TurnEndSource::Provider
                || hooks.is_some_and(|hook| hook.holds_followup(self.id, self.live.writer_life)));
        self.live
            .background
            .store(background || self.background_followup, Ordering::Release);
        if pending {
            let continuation = self
                .pending_restart_continuation
                .filter(|(id, _)| *id == turn)
                .map(|(_, at)| at);
            self.accept_turn(turn, continuation);
        }
        self.refresh_shutdown_before_drain();
        self.drain_route_notices(false).await;
        self.quota_notices();
        #[cfg(feature = "test-support")]
        self.env.turn_end_pause.pause(self.id).await;
        let harness_limit = if known { self.limit_hit.take() } else { None };
        if let TurnOutcome::Failed { message, .. } = &mut outcome
            && message == TurnOutcome::ASSISTANT_TEXT_LIMIT
            && let Some(reset) = harness_limit.and_then(|limit| limit.resets_at)
            && let Ok(time) = jiff::Timestamp::from_second(reset)
        {
            *message = format!("{message}; provider reset at {time}");
        }
        let retryable = matches!(outcome, TurnOutcome::Failed { retryable, .. } if retryable);
        let bare_429 = self.retry_hint == Some(429);
        let retry_hinted = known && self.retry_hint.take().is_some() && retryable;
        let stop_evidence = if known
            && !compacting
            && (routed_limit.is_some()
                || (routed_generation.is_none()
                    && (retry_hinted
                        || harness_limit.is_some() && matches!(outcome, TurnOutcome::Failed { .. }))))
            // Asked before `turn_ended` settles the run, while it is active.
            && !(delegate && self.env.hooks().is_some_and(|h| h.in_delegation_run(self.id)))
            && !self.closing.as_ref().is_some_and(|closing| {
                closing.mode == CloseMode::Stop
                    && !matches!(closing.policy, ClosePolicy::Shutdown { .. })
            }) {
            let applied_model = self.live.handle.applied_turn_model(turn);
            let (mut resets_at, mut limit_kind, mut short_retry_after) = routed_limit
                .unwrap_or_else(|| {
                    let (resets_at, kind) =
                        harness_limit.map_or((None, None), |hit| (hit.resets_at, hit.kind));
                    let bare_hint = retry_hinted && resets_at.is_none() && kind.is_none();
                    let merged = self.env.deps.endpoints.usage_limit_evidence(
                        self.id,
                        usage_turn_started,
                        resets_at,
                        kind,
                        applied_model.as_deref(),
                    );
                    if bare_hint && merged.0.is_none() && merged.1 != UsageLimitKind::Account {
                        return (None, UsageLimitKind::Rate, true);
                    }
                    merged
                });
            // No source named a reset: the account's own quota may (a cached
            // read, so the actor never waits on the network).
            // The turn start warmed the cache (`quota_notices`).
            if resets_at.is_none() && routed_limit.is_none() && (!short_retry_after || bare_429) {
                // The model and the account the stopped turn ran on (an
                // unknown model: only whole-account windows count).
                let harness = self.quota_harness();
                if let Some(at) = self.env.deps.endpoints.quota_reset(
                    self.id,
                    &harness,
                    applied_model.as_deref().or(turn_model.as_deref()),
                    usage_turn_started,
                ) {
                    resets_at = Some(at);
                    limit_kind = UsageLimitKind::Account;
                    short_retry_after = false;
                }
            }
            Some((resets_at, limit_kind, short_retry_after))
        } else {
            None
        };
        let interrupted = known && self.accepted_interrupt.take() == Some(turn);
        let capacity_hint = self.capacity_hint.take() == Some(turn);
        let capacity = self
            .turn
            .as_ref()
            .filter(|active| {
                capacity_hint
                    && active.id == turn
                    && delegate
                    && !interrupted
                    && source == TurnEndSource::Provider
                    && matches!(outcome, TurnOutcome::Failed { .. })
                    && self.live.row.lock().harness.kind == HarnessKind::Codex
            })
            .and_then(|active| {
                let mode = (*self.live.turn_mode.lock())?;
                let model = &active.model;
                let resolved = model.as_ref().map(|name| self.model_sent(name));
                let mut names = model.iter().chain(&resolved);
                if names.any(|name| name.trim().is_empty()) {
                    return None;
                }
                let models = (model.clone(), resolved);
                Some((models, active.effort.clone(), (mode, active.speed)))
            });
        let (shutting_down, hit) = if let Some((resets_at, limit_kind, short_retry_after)) =
            stop_evidence.filter(|(reset, _, short)| !(interrupted && reset.is_none() && *short))
        {
            let now = self.env.deps.clock.now();
            let at = self.last_usage_stop_at.map_or(now, |previous| {
                now.max(Timestamp(previous.as_millis().saturating_add(1)))
            });
            let mut row = self.live.row.lock();
            let shutting_down = self.env.is_closing();
            let hit = (!shutting_down || routed_limit.is_none()).then(|| {
                let endpoint = row.endpoint;
                row.interrupted = Some(Box::new(Interruption {
                    at,
                    cause: InterruptionCause::UsageLimit,
                    mid_turn: true,
                    cancelled_approvals: 0,
                    continued: false,
                    resume_error: None,
                    limit: Some(UsageLimitStop {
                        resets_at,
                        kind: limit_kind,
                        endpoint,
                        short_retry: short_retry_after && resets_at.is_none(),
                    }),
                }));
                super::UsageLimitHit {
                    session: self.id,
                    turn,
                    resets_at,
                    limit_kind,
                    endpoint,
                    stop_at: at,
                    short_retry_after,
                }
            });
            (shutting_down, hit)
        } else {
            (self.env.is_closing(), None)
        };
        let outcome = if !shutting_down
            && routed_limit.is_some()
            && matches!(outcome, TurnOutcome::Completed)
        {
            self.background_followup = false;
            self.live.background.store(background, Ordering::Release);
            TurnOutcome::Failed {
                message: "The gateway received an upstream usage or rate limit (429)".into(),
                retryable: false,
            }
        } else {
            outcome
        };
        if source == TurnEndSource::Provider
            && outcome == TurnOutcome::Completed
            && let Some((_, lines, marks)) = self.lost_jobs.as_mut().filter(|told| told.0 == turn)
        {
            lines.clear();
            let marks = WriteCmd::Batch(std::mem::take(marks));
            if let Err(error) = self.env.store().try_write_nowait(marks) {
                tracing::warn!(%error, "could not mark lost jobs as told");
            }
        }
        let limited = harness_limit.is_some() || routed_limit.is_some() || bare_429;
        let limited = delegate && limited && matches!(outcome, TurnOutcome::Failed { .. });
        self.live.limited.store(limited, Ordering::Release);
        if known && !compacting {
            self.settle_start(turn).await;
            self.note_held_input_end(
                turn,
                native_end && matches!(outcome, TurnOutcome::Completed),
            );
        }
        if let Some(hit) = hit {
            self.last_usage_stop_at = Some(hit.stop_at);
            self.interruption_binding = Change::Set(hit.turn);
        }
        // Before the session reads `Idle`: a person's send that follows it
        // must find this hit's mark, so the send cancels this resume.
        let retry = if !shutting_down
            && self.env.deps.usage_resume.enabled()
            && let (Some(hit), Some(scheduled)) = (hit, self.env.scheduled())
        {
            let mark = scheduled.mark_usage_limit(hit);
            if self.interrupted_turn == Some(turn)
                && hit.short_retry_after
                && hit.resets_at.is_none()
            {
                self.interrupt_retry = Some(mark);
            }
            Some((scheduled, hit))
        } else {
            None
        };
        self.record_turn_end(turn, &outcome).await;
        self.flush_items().await;
        // An approval still open when the turn ends was withdrawn with it
        // (an interrupt, a shutdown): say so before the turn ends, so no
        // client keeps offering to answer it.
        self.cancel_pending_approvals(false);
        let ended_at = Timestamp::now();
        self.capture_ingest_turn(turn, &outcome, usage.as_ref(), ended_at);
        self.close_turn(
            turn,
            &outcome,
            ended_at,
            usage.as_ref().and_then(|u| u.tokens.clone()),
            native_end,
        )
        .await;
        let event = EventKind::TurnEnded {
            turn,
            outcome: outcome.clone(),
            usage,
        };
        if self.state == SessionState::Idle {
            self.publish_row().await;
        }
        if self.closing.is_some()
            && source == TurnEndSource::AdapterLocal
            && self.live.row.lock().harness.kind == HarnessKind::Codex
        {
            self.emitter.emit(event);
        } else {
            self.transition(SessionState::Idle, Some(event), true).await;
        }
        self.settle_history(turn).await;
        if let Some((scheduled, hit)) = retry {
            scheduled.usage_limited(hit);
        } else if system_turn
            && !self.env.is_closing()
            && let Some(scheduled) = self.env.scheduled()
        {
            scheduled.usage_turn_ended(
                self.id,
                turn,
                matches!(outcome, TurnOutcome::Completed),
                endpoint,
            );
        }
        // The session reads idle here; a compaction's hold is already gone
        // (`SessionManager::turn_idle_pause`).
        #[cfg(feature = "test-support")]
        self.env.turn_idle_pause.pause(self.id).await;
        self.publish_deferred_offers();
        self.implementation_ended(turn, &outcome).await;
        self.env
            .counters
            .turns_ended
            .fetch_add(1, Ordering::Relaxed);
        let final_message = self.final_message.take();
        if provider_end {
            let completed = matches!(outcome, TurnOutcome::Completed);
            let answer = final_message.filter(|_| completed);
            self.own_end = Some(answer);
            self.tell_own_end(self.closing.is_none());
        }
        if !provider_end
            && !defer_owned_end
            && let Some(hooks) = self.env.hooks()
        {
            let parent = self.live.row.lock().parent;
            let closing = self.closing.is_some();
            self.cut_turn |= closing;
            let event = TurnEnd {
                session: self.id,
                endpoint,
                parent,
                turn,
                outcome,
                retry: (capacity.is_some() || retry_hinted && !capacity_hint) && !interrupted,
                source,
                owned,
                final_message,
                closing,
                report_wait_close: self.closing_report_wait(),
                background,
            };
            if let Some((models, effort, settings)) = capacity {
                let harness = self.live.row.lock().harness.clone();
                let route = (native_sign_in, self.live.route_digest);
                hooks.capacity_turn_ended(event, harness, models, effort, settings, route);
            } else {
                hooks.turn_ended(event);
            }
            if uncharged_released {
                hooks.uncharged_turn_released(self.id, turn, true);
            }
        }
    }

    /// Resolves every pending async question as unanswered for `reason`, and
    /// every proposed plan (the person wrote to the session instead: keep
    /// planning; the session is ending: withdrawn), with a notice saying why
    /// when `notice` is given.
    fn settle_async_questions(&mut self, reason: Unanswered, notice: Option<&str>) {
        self.refresh_shutdown_before_drain();
        let (asked, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.approvals)
            .into_iter()
            .partition(|p| !p.blocks());
        self.approvals = kept;
        if asked.is_empty() {
            return;
        }
        self.live.approvals.lock().retain(|r| {
            self.approvals.iter().any(|p| p.id == r.id) || self.kept_on_exit.contains(&r.id)
        });
        let plans = asked.iter().filter(|p| p.plan).count();
        let questions = asked.len() - plans;
        for pending in asked {
            let decision = if pending.plan {
                if reason == Unanswered::RepliedInChat {
                    pending.keep_planning()
                } else {
                    Decision::Cancelled
                }
            } else {
                Decision::Answers {
                    answers: pending
                        .asked
                        .as_ref()
                        .map(|a| question::unanswered(&a.questions, reason))
                        .unwrap_or_default(),
                }
            };
            self.emitter.emit(EventKind::ApprovalResolved {
                request: pending.id,
                decision,
            });
        }
        let Some(why) = notice else {
            return;
        };
        if questions > 0 {
            let what = if questions == 1 {
                "Question".to_owned()
            } else {
                format!("{questions} questions")
            };
            self.emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Info,
                    code: "question_withdrawn".into(),
                    message: format!("{what} withdrawn when the session {why}"),
                    limit: None,
                    compaction: None,
                },
            });
        }
        if plans > 0 {
            self.emitter.emit(EventKind::Notice {
                notice: plan_withdrawn_notice(&format!("when the session {why}")),
            });
        }
    }

    /// Resolves every proposed plan still waiting as withdrawn (a new one
    /// replaced it).
    fn withdraw_plans(&mut self) {
        self.refresh_shutdown_before_drain();
        let (plans, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.approvals)
            .into_iter()
            .partition(|p| p.plan);
        self.approvals = kept;
        if plans.is_empty() {
            return;
        }
        self.live.approvals.lock().retain(|r| {
            self.approvals.iter().any(|p| p.id == r.id) || self.kept_on_exit.contains(&r.id)
        });
        for pending in plans {
            // Resolved even when nobody has seen it yet (a plan of this turn
            // replaced by a later one): an unknown id is a no-op for every
            // client, and the publish filter never offers it.
            self.deferred_offers.retain(|r| r.id != pending.id);
            self.emitter.emit(EventKind::ApprovalResolved {
                request: pending.id,
                decision: Decision::Cancelled,
            });
        }
    }

    /// Resolves every approval still pending as `Cancelled`: the ones that
    /// block the turn, and with `all` the async questions too (which outlive
    /// a turn, not the session).
    fn cancel_pending_approvals(&mut self, all: bool) {
        self.refresh_shutdown_before_drain();
        let (pending, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.approvals)
            .into_iter()
            .partition(|p| all || p.blocks());
        self.approvals = kept;
        self.live.approvals.lock().retain(|r| {
            self.approvals.iter().any(|p| p.id == r.id) || self.kept_on_exit.contains(&r.id)
        });
        for PendingApproval { id: request, .. } in pending {
            self.emitter.emit(EventKind::ApprovalResolved {
                request,
                decision: Decision::Cancelled,
            });
        }
    }

    fn capture_ingest_turn(
        &mut self,
        turn: TurnId,
        outcome: &TurnOutcome,
        usage: Option<&Usage>,
        ended_at: Timestamp,
    ) {
        let Some(capture) = self
            .turn
            .as_mut()
            .and_then(|active| active.begin_ingest_capture(turn))
        else {
            return;
        };
        let status = IngestStatus::from(outcome);
        let tap = &self.env.ingest_tap;
        let live = &self.live;
        tap.record_with(|| {
            let row = live.row.lock();
            EndedTurn {
                turn,
                project: row.project_id,
                worktree: row.worktree_id,
                provider: IngestProvider::for_harness(&row.harness),
                model: capture.model,
                started_at: capture.started_at,
                ended_at,
                status,
                usage: usage.cloned(),
                delegations: capture.delegations,
            }
        });
    }

    /// Persists the end of `turn` and clears per-turn bookkeeping.
    async fn close_turn(
        &mut self,
        turn: TurnId,
        outcome: &TurnOutcome,
        ended_at: Timestamp,
        token_usage: Option<Box<fleet_core::usage::TokenUsage>>,
        native_end: bool,
    ) {
        self.refresh_shutdown_before_drain();
        let started_at = match &self.turn {
            Some(t) if t.id == turn => t.started_at,
            _ => ended_at,
        };
        self.turn = None;
        if self.restart_turn == Some(turn) {
            self.restart_marker = Change::Reset;
        }
        if matches!(self.pending_restart_continuation, Some((id, _)) if id == turn) {
            self.pending_restart_continuation = None;
        }
        if self.interrupted_turn == Some(turn) {
            self.interrupted_turn = None;
        }
        *self.live.turn_mode.lock() = None;
        // The row says how the turn ended; the state change that follows
        // persists and publishes it.
        self.prior_last_turn = None;
        self.live.row.lock().last_turn = Some(LastTurn::new(turn, ended_at, outcome));
        if matches!(&self.pending_turn, Some((t, _)) if *t == turn) {
            self.pending_turn = None;
        }
        // Async questions outlive the turn (they are answered with a later
        // message); everything else ends with it.
        self.approvals.retain(|p| !p.blocks());
        self.live.approvals.lock().retain(|r| {
            self.approvals.iter().any(|p| p.id == r.id) || self.kept_on_exit.contains(&r.id)
        });
        let evidence = if native_end {
            let fork_point = self.live.handle.history_fork_point(turn);
            let conversation = fork_point.as_ref().and_then(|_| {
                let row = self.live.row.lock();
                row.native
                    .id
                    .clone()
                    .map(|id| fleet_store::NativeConversation {
                        harness: row.harness.clone(),
                        id,
                    })
            });
            fleet_store::NativeTurnEnd::Native {
                fork_point,
                conversation,
            }
        } else {
            fleet_store::NativeTurnEnd::Local
        };
        let record = TurnRecord {
            native_end: Some(evidence),
            token_usage,
            session: self.id,
            turn,
            started_at,
            ended_at: Some(ended_at),
            outcome: Some(outcome.clone()),
        };
        if self.live.handle.start_was_refused(turn) {
            let cmd = WriteCmd::Batch(vec![
                WriteCmd::UpsertTurn(record),
                WriteCmd::RefusePersonStart(self.id, turn),
            ]);
            match self.env.store().write(cmd).await {
                Ok(_) => {
                    if let Some(hooks) = self.env.hooks() {
                        hooks.start_refused(turn);
                    }
                }
                Err(error) => tracing::warn!(%turn, %error, "could not store start refusal"),
            }
        } else if self.requires_history_checkpoint {
            self.history_ends.insert(turn, record);
            let written = self.write_history_end(turn, false).await;
            if let Err(
                fleet_store::StoreError::Sqlite(_)
                | fleet_store::StoreError::Constraint(_)
                | fleet_store::StoreError::DiskFull(_)
                | fleet_store::StoreError::CommitFailed(_),
            ) = written
            {
                let failure = if self.history_failed {
                    HistoryWriteFailure::Transcript
                } else {
                    HistoryWriteFailure::EndRecord
                };
                self.history_failed = true;
                self.owned_history.insert(turn);
                self.env
                    .mark_history_write_failed(self.id, Some(turn), failure)
                    .await;
            }
            if written.is_err() && native_end {
                Box::pin(self.env.note_history_closure(self.id, turn)).await;
            }
        } else {
            self.persist_nowait(WriteCmd::UpsertTurn(record)).await;
        }
        self.live
            .replay_turn
            .lock()
            .take_if(|active| *active == turn);
        if let Some(worktree) = self.live.worktree {
            self.env.worktrees.touched(worktree);
        }
    }

    async fn on_native(&mut self, native: NativeRef) {
        if self.live.row.lock().native == native {
            return;
        }
        let history = self.env.source_uses.invalidate(self.id).await;
        let checkpoint = if self.requires_history_checkpoint && !self.history_failed {
            match self.env.store().write(self.begin_turnless_history()).await {
                Ok(result) => result.rows == 1,
                Err(error) => {
                    self.fail_history_write().await;
                    tracing::warn!(session = %self.id, %error, "could not checkpoint native history");
                    false
                }
            }
        } else {
            false
        };
        let snapshot = {
            let mut row = self.live.row.lock();
            row.native = native;
            self.live.resumable.store(
                self.caps.resume && row.native.id.is_some(),
                Ordering::Relaxed,
            );
            row.clone()
        };
        let mut command = WriteCmd::UpsertSession(snapshot.clone());
        if checkpoint {
            command = WriteCmd::Batch(vec![command, WriteCmd::SettleHistory(self.id)]);
        }
        self.persist_nowait(command).await;
        drop(history);
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    async fn begin_model_check(&mut self) -> Result<bool, CallError> {
        if !self.live.handle.confirms_settings() {
            return Ok(false);
        }
        if self.model_check_pending {
            return Err(HarnessError::Unavailable(MODEL_CHECK_UNRECORDED.into()).into());
        }
        let (model, effort) = {
            let row = self.live.row.lock();
            (
                row.model.as_ref().map(|model| self.model_sent(model)),
                row.reasoning_effort.clone(),
            )
        };
        let handle = Arc::clone(&self.live.handle);
        self.drive(
            async move { handle.stage_guarded_settings(model, effort).await },
            CALL_TIMEOUT,
        )
        .await?;
        let mut snapshot = self.live.row.lock().clone();
        if snapshot.model_hold.is_some() {
            return Ok(false);
        }
        snapshot.model_hold = Some(Box::new(fleet_core::model::ModelHold::new(
            MODEL_CHECK_UNRECORDED,
            None,
            None,
        )));
        self.env
            .store()
            .write(WriteCmd::UpsertSession(snapshot.clone()))
            .await
            .map_err(|error| CallError::Rejected(error.into()))?;
        self.live.row.lock().model_hold = snapshot.model_hold;
        self.model_check_pending = true;
        Ok(true)
    }

    async fn finish_model_check(&mut self, failure: Option<StartOutcome>) {
        let no_fault = match failure {
            None | Some(StartOutcome::NotSent) => true,
            Some(StartOutcome::Refused | StartOutcome::EndedUnsent) if !self.finished => {
                let handle = Arc::clone(&self.live.handle);
                matches!(
                    self.drive(async move { handle.model_fault().await }, CALL_TIMEOUT)
                        .await,
                    Ok(false)
                )
            }
            _ => false,
        };
        if !no_fault || !self.model_check_pending {
            return;
        }
        let mut snapshot = self.live.row.lock().clone();
        snapshot.model_hold = None;
        if let Err(error) = self
            .env
            .store()
            .write(WriteCmd::UpsertSession(snapshot.clone()))
            .await
        {
            tracing::warn!(session = %self.id, %error, "could not clear the model check checkpoint");
            return;
        }
        self.live.row.lock().model_hold = None;
        self.model_check_pending = false;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    async fn on_model_fault(&mut self, mut report: ModelReportRetry) {
        let mut snapshot = self.live.row.lock().clone();
        if let Some(attempt) = snapshot.model_choice_attempt() {
            if attempt.phase == ModelChoicePhase::PendingConfirmation
                && report.running.is_some()
                && snapshot.model_hold.as_ref().is_some_and(|hold| {
                    hold.running_model != report.running
                        || hold.running_effort != report.running_effort
                })
            {
                let hold = ModelHold::new(
                    report
                        .reason
                        .as_deref()
                        .unwrap_or("the running model choice changed"),
                    report.running,
                    report.running_effort,
                );
                let _ = self
                    .save_choice_update(ChoiceUpdate::Settle {
                        attempt: None,
                        hold,
                    })
                    .await;
            }
            return;
        }
        self.model_report_retry = None;
        if report.standing {
            self.model_check_pending = false;
            let reason = report
                .reason
                .as_deref()
                .unwrap_or("the agent does not run the wanted model");
            snapshot.model_hold = Some(Box::new(ModelHold::new(
                reason,
                report.running.clone(),
                report.running_effort.clone(),
            )));
        } else {
            let Some(mut running) = report.running.clone() else {
                return;
            };
            if let Some(wanted) = &snapshot.model
                && self.model_sent(wanted) == running
            {
                running.clone_from(wanted);
            }
            if !self.model_check_pending {
                snapshot.model_hold = None;
            }
            snapshot.model = Some(running);
            snapshot.reasoning_effort.clone_from(&report.running_effort);
        }
        let changed = {
            let row = self.live.row.lock();
            row.model_hold != snapshot.model_hold
                || row.model != snapshot.model
                || row.reasoning_effort != snapshot.reasoning_effort
        };
        if changed
            && let Err(error) = self
                .env
                .store()
                .write(WriteCmd::UpsertSession(snapshot.clone()))
                .await
        {
            tracing::warn!(session = %self.id, %error, "could not persist the model report");
            report.at = Instant::now() + Duration::from_secs(1);
            self.model_report_retry = Some(Box::new(report));
            return;
        }
        self.publish_choice(snapshot, !report.standing);
    }

    pub(super) async fn settle_open_model_choice(&mut self) {
        // A handoff open writes nothing before its commit (Rule B): the
        // report waits for `begin`, after the batch is stored.
        if self.startup.as_ref().is_some_and(|s| s.handoff.is_some()) {
            return;
        }
        let report = self.live.handle.take_open_model_report();
        self.open_model_reconciled = true;
        let row = self.live.row.lock().clone();
        let Some(mut attempt) = row.model_choice_attempt().cloned() else {
            return;
        };
        let hold = row
            .model_hold
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ModelHold::new("the model choice has not settled", None, None));
        let update = match report {
            Some(HarnessEvent::ModelFault {
                revision,
                standing: false,
                running: Some(running),
                running_effort,
                ..
            }) if self.stream.current_model_revision(revision) => {
                if attempt
                    .intent
                    .model
                    .as_ref()
                    .is_none_or(|wanted| self.model_sent(wanted) != running)
                {
                    attempt.intent.model = Some(running.clone());
                }
                attempt.intent.reasoning_effort.clone_from(&running_effort);
                ChoiceUpdate::Confirm {
                    intent: attempt.intent,
                    running: ModelHold::new(
                        "the confirmed model and effort are not saved",
                        Some(running),
                        running_effort,
                    ),
                    at_open: true,
                }
            }
            Some(HarnessEvent::ModelFault {
                standing: true,
                running,
                running_effort,
                reason,
                ..
            }) => {
                let hold = ModelHold::new(
                    reason.as_deref().unwrap_or(&hold.reason),
                    running,
                    running_effort,
                );
                let attempt = if self.live.handle.open_model_choice_timed_out() {
                    attempt.phase = ModelChoicePhase::TimedOut;
                    Some(attempt)
                } else if self.live.handle.open_model_choice_unknown() {
                    attempt.phase = ModelChoicePhase::Orphaned;
                    Some(attempt)
                } else {
                    None
                };
                ChoiceUpdate::Settle { attempt, hold }
            }
            _ => {
                attempt.phase = ModelChoicePhase::Orphaned;
                ChoiceUpdate::Settle {
                    attempt: Some(attempt),
                    hold,
                }
            }
        };
        let _ = self.save_choice_update(update).await;
    }

    async fn save_choice_update(&mut self, update: ChoiceUpdate) -> Result<(), CallError> {
        self.model_choice_retry = None;
        let result = self.commit_choice_update(&update).await;
        if let Err(error) = result {
            tracing::warn!(session = %self.id, %error, "could not persist the model choice transition");
            self.model_choice_retry = Some(Box::new(ModelChoiceRetry {
                at: Instant::now() + Duration::from_secs(1),
                update,
            }));
            return Err(error.into());
        }
        Ok(())
    }

    async fn commit_choice_update(&mut self, update: &ChoiceUpdate) -> Result<(), ServiceError> {
        let mut snapshot = self.live.row.lock().clone();
        match update {
            ChoiceUpdate::Confirm {
                intent,
                running,
                at_open,
            } => {
                let pending = ModelChoiceAttempt {
                    phase: ModelChoicePhase::PendingConfirmation,
                    owner: self.env.bus().epoch().0,
                    intent: intent.clone(),
                    prior_confirmation: None,
                };
                if snapshot.model_choice_attempt() != Some(&pending)
                    || snapshot.model_hold.as_deref() != Some(running)
                {
                    snapshot.model_hold = Some(Box::new(running.clone()));
                    self.env
                        .store_model_choice(&mut snapshot, Some(pending))
                        .await?;
                    self.publish_choice(snapshot.clone(), false);
                }
                snapshot.model.clone_from(&intent.model);
                snapshot
                    .reasoning_effort
                    .clone_from(&intent.reasoning_effort);
                snapshot.model_hold = None;
                self.env.store_model_choice(&mut snapshot, None).await?;
                self.publish_choice(snapshot, true);
                self.model_check_pending = false;
                if *at_open {
                    self.live.handle.acknowledge_open_model_choice();
                } else {
                    self.live.handle.acknowledge_live_model_choice();
                }
            }
            ChoiceUpdate::Settle { attempt, hold } => {
                snapshot.model_hold = Some(Box::new(hold.clone()));
                self.env
                    .store_model_choice(&mut snapshot, attempt.clone())
                    .await?;
                self.publish_choice(snapshot, false);
                self.model_check_pending = false;
                if attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.phase == ModelChoicePhase::TimedOut)
                {
                    self.model_timeout_poll = Some(Instant::now() + Duration::from_secs(1));
                }
            }
        }
        Ok(())
    }

    fn publish_choice(&self, snapshot: Session, apply: bool) {
        if apply {
            let mut applied = self.live.settings.lock();
            applied.model.clone_from(&snapshot.model);
            applied.effort.clone_from(&snapshot.reasoning_effort);
        }
        {
            let mut row = self.live.row.lock();
            row.model.clone_from(&snapshot.model);
            row.reasoning_effort.clone_from(&snapshot.reasoning_effort);
            row.model_hold.clone_from(&snapshot.model_hold);
            row.model_choice.clone_from(&snapshot.model_choice);
        }
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    async fn poll_model_timeout(&mut self) {
        self.model_timeout_poll = None;
        if self.live.handle.model_choice_unsettled() {
            self.model_timeout_poll = Some(Instant::now() + Duration::from_secs(1));
            return;
        }
        let row = self.live.row.lock().clone();
        let Some(mut attempt) = row.model_choice_attempt().cloned() else {
            return;
        };
        if attempt.phase == ModelChoicePhase::TimedOut
            && let Some(hold) = row.model_hold
        {
            attempt.phase = ModelChoicePhase::Orphaned;
            let _ = self
                .save_choice_update(ChoiceUpdate::Settle {
                    attempt: Some(attempt),
                    hold: *hold,
                })
                .await;
        }
    }

    /// The name the harness gets for `model`: the endpoint profile's name
    /// for it, when the session runs through one.
    fn model_sent(&self, model: &CompactString) -> CompactString {
        self.live
            .endpoint_models
            .as_ref()
            .and_then(|map| map.get(model))
            .cloned()
            .unwrap_or_else(|| model.clone())
    }

    async fn choose_model(&mut self, patch: &RowPatch) -> Result<RowPatch, CallError> {
        use fleet_harness::SettingNow;
        let _model_check = self.env.source_uses.check_model(self.id)?;
        let mut row = self.live.row.lock().clone();
        let prior = row
            .model_choice_attempt()
            .map(|attempt| (&attempt.phase, &attempt.intent));
        if prior.is_some_and(|(phase, _)| *phase != ModelChoicePhase::PendingConfirmation)
            || self.live.handle.model_choice_unsettled()
        {
            return Err(ServiceError::conflict("the previous model choice has not settled").into());
        }
        let prior_confirmation = prior.map(|(_, intent)| intent.clone());
        let previous_hold = row
            .model_hold
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ModelHold::new("the model choice has not settled", None, None));
        let mut intent = super::choice::candidate(&row);
        if let Some(prior) = &prior_confirmation {
            intent.model.clone_from(&prior.model);
            intent.reasoning_effort.clone_from(&prior.reasoning_effort);
        }
        patch.model.apply_to(&mut intent.model);
        patch
            .reasoning_effort
            .apply_to(&mut intent.reasoning_effort);
        let mut attempt = ModelChoiceAttempt {
            phase: ModelChoicePhase::Consuming,
            owner: self.env.bus().epoch().0,
            intent: intent.clone(),
            prior_confirmation,
        };
        row.model_hold = Some(Box::new(previous_hold.clone()));
        self.env
            .store_model_choice(&mut row, Some(attempt.clone()))
            .await?;
        self.publish_choice(row, false);
        let sent = intent.model.as_ref().map(|model| self.model_sent(model));
        let handle = Arc::clone(&self.live.handle);
        handle.defer_model_choice_release();
        let asked_effort = intent.reasoning_effort.clone();
        let chosen = self
            .drive(
                async move { handle.choose_settings(sent, asked_effort).await },
                CALL_TIMEOUT,
            )
            .await;
        let chosen = match chosen {
            Ok(chosen) => chosen,
            Err(error) => {
                let hold = self
                    .live
                    .handle
                    .model_choice_fault()
                    .unwrap_or(previous_hold.clone());
                let update = if matches!(error, HarnessError::Timeout(_)) {
                    attempt.phase = ModelChoicePhase::TimedOut;
                    ChoiceUpdate::Settle {
                        attempt: Some(attempt),
                        hold,
                    }
                } else if self.live.handle.model_choice_unsettled()
                    || !matches!(
                        error,
                        HarnessError::Protocol(_)
                            | HarnessError::Unsupported(_)
                            | HarnessError::Busy
                    )
                {
                    attempt.phase = ModelChoicePhase::Orphaned;
                    ChoiceUpdate::Settle {
                        attempt: Some(attempt),
                        hold,
                    }
                } else if hold.running_model == previous_hold.running_model
                    && hold.running_effort == previous_hold.running_effort
                    && let Some(retry) = self.model_choice_retry.take()
                    && matches!(&retry.update, ChoiceUpdate::Confirm { .. })
                {
                    retry.update
                } else {
                    ChoiceUpdate::Settle {
                        attempt: None,
                        hold,
                    }
                };
                let _ = self.save_choice_update(update).await;
                return Err(error.into());
            }
        };
        self.stream.advance_model_revision();
        let running_model = match &chosen.model {
            SettingNow::Set(running) => Some(running.clone()),
            SettingNow::NotApplicable => None,
            SettingNow::Unchanged => previous_hold.running_model,
        };
        let running_effort = match &chosen.effort {
            SettingNow::Set(running) => Some(running.clone()),
            SettingNow::NotApplicable => None,
            SettingNow::Unchanged => previous_hold.running_effort,
        };
        match &chosen.model {
            SettingNow::NotApplicable => intent.model = None,
            SettingNow::Set(now) if intent.model.is_none() => intent.model = Some(now.clone()),
            _ => {}
        }
        if chosen.effort == SettingNow::NotApplicable {
            intent.reasoning_effort = None;
        }
        let mut shown = patch.clone();
        shown.model = intent.model.clone().map_or(Change::Reset, Change::Set);
        shown.reasoning_effort = intent
            .reasoning_effort
            .clone()
            .map_or(Change::Reset, Change::Set);
        self.save_choice_update(ChoiceUpdate::Confirm {
            intent,
            running: ModelHold::new(
                "the confirmed model and effort are not saved",
                running_model,
                running_effort,
            ),
            at_open: false,
        })
        .await?;
        // `save_choice_update` saved the confirmed model and effort to the live row.
        // `edit` uses `check_settings` for the handoff edit.
        shown.validated_settings = None;
        Ok(shown)
    }

    /// Before a compaction (a prompt the model answers) of a session whose
    /// harness confirms its model and effort before every prompt: the row's
    /// current choice is applied in place, so the compaction confirms it. A
    /// choice that needs a restart, or an effort reset the harness cannot
    /// make in place, refuses the compaction. Other harnesses keep phase 04's
    /// rule (a pending change waits for the next real turn).
    async fn settle_switch_for_compaction(&mut self) -> Result<(), CallError> {
        use super::settings::{Applied, Plan, plan};
        if !self.live.handle.confirms_settings() {
            return Ok(());
        }
        let refused = || {
            CallError::Rejected(ServiceError::conflict(
                "the session's model or effort change needs a restart, which a compaction does \
                 not make: send a message first, then compact",
            ))
        };
        let wanted = Applied::wanted(&self.live.row.lock());
        let mut now = self.live.settings.lock().clone();
        let (model, effort) = match plan(&wanted, &now) {
            Plan::Nothing => return Ok(()),
            Plan::Restart => return Err(refused()),
            Plan::Switch { model, effort } => (model, effort),
        };
        if let Some(model) = model {
            let handle = Arc::clone(&self.live.handle);
            let sent = self.model_sent(&model);
            match self
                .drive(async move { handle.set_model(sent).await }, CALL_TIMEOUT)
                .await
            {
                Ok(()) => now.model = Some(model),
                Err(HarnessError::Unsupported(_)) => return Err(refused()),
                Err(e) => return Err(e.into()),
            }
        }
        if !effort.is_keep() {
            let effort = effort.value().cloned();
            let handle = Arc::clone(&self.live.handle);
            let sent = effort.clone();
            match self
                .drive(
                    async move { handle.set_reasoning_effort(sent).await },
                    CALL_TIMEOUT,
                )
                .await
            {
                Ok(()) => now.effort = effort,
                Err(HarnessError::Unsupported(_)) => return Err(refused()),
                Err(e) => return Err(e.into()),
            }
        }
        self.live.set_applied_settings(now);
        Ok(())
    }

    /// The harness changed its own permission mode: persist and publish it —
    /// unless that is an escalation to `FullAccess`, which only a session
    /// opened in `FullAccess` may be in.
    async fn on_permission_mode(&mut self, mode: PermissionMode) {
        let escalated = mode == PermissionMode::FullAccess && !self.full_access_allowed;
        if !escalated {
            // What the harness says it runs is what it runs, whoever asked
            // for it (the CLI's `ExitPlanMode`, a switch fleet sent, or a
            // refused switch being taken back).
            self.live.set_applied_mode(mode);
            // But only fleet grants automatic authority: a report below full
            // access withdraws it for this connection.
            if mode != PermissionMode::FullAccess {
                self.automatic_withdrawn = true;
            }
        }
        let mut raised_above = None;
        let snapshot = {
            let mut row = self.live.row.lock();
            if escalated {
                None
            } else if row.permission_mode == mode {
                return;
            } else {
                // The row shows what the agent runs, whatever the report
                // (a switch the harness took back included). The mode fleet
                // authorized, which a reopen uses, only ever goes down with
                // a report: a report never raises it.
                let authorized = row.reopen_mode();
                let before = row.permission_mode;
                row.set_permission_mode(mode);
                if !mode.within(authorized) {
                    row.authorized_mode = Some(authorized);
                    raised_above = Some(authorized);
                }
                self.env.mode_changed(&self.live, before, &row);
                Some(row.clone())
            }
        };
        let Some(snapshot) = snapshot else {
            tracing::error!(session = %self.id, "harness escalated to full access; stopping the session");
            self.on_notice(Notice {
                severity: Severity::Error,
                code: "permission_escalation".into(),
                message: "the harness switched to full-access mode, which this session was not opened with; the session was stopped".into(),
                limit: None,
                compaction: None,
            })
            .await;
            self.fault
                .get_or_insert_with(|| "harness escalated to full-access permissions".to_owned());
            return;
        };
        self.live.sync_process_floor();
        self.persist_nowait(WriteCmd::UpsertSession(snapshot.clone()))
            .await;
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        if let Some(authorized) = raised_above {
            // No restart and no automatic approval rest on this report.
            self.on_notice(Notice {
                severity: Severity::Warning,
                code: "permission_mode_not_taken".into(),
                message: format!(
                    "the agent reports {} mode, above the {} mode fleet set; automatic approval stays off, and the session reopens in {} mode",
                    mode_name(mode),
                    mode_name(authorized),
                    mode_name(authorized)
                ),
                limit: None,
                compaction: None,
            })
            .await;
        }
    }

    fn arm_background_grace(&mut self) {
        let row = self.live.row.lock();
        self.background_grace = (!row.background.is_empty()).then(|| {
            Box::new(BackgroundGrace {
                at: Instant::now() + Duration::from_mins(5),
                tokens: row.background.iter().map(|task| task.token).collect(),
                notified: false,
            })
        });
    }

    /// The harness replaced its set of background tasks: keep it on the row
    /// and tell clients, unless it did not change. The set is the live
    /// agent's and is not persisted (the store strips it). Parking is blocked
    /// while it is not empty or a delegate's native follow-up is pending.
    ///
    /// Published as a journaled `SessionUpserted` like any row change, so a
    /// client resuming from a cursor replays the current set. That is cheap:
    /// a session's set changes when a task starts or ends, a few times an
    /// hour, never per token or per turn.
    fn on_background(&mut self, tasks: Vec<BackgroundTask>, truncated: bool) {
        let (mut tasks, dropped) = background::bound(tasks);
        self.live
            .background_truncated
            .store(truncated || dropped, Ordering::Release);
        let snapshot = {
            let mut row = self.live.row.lock();
            background::carry_started(&mut tasks, &row.background);
            // A task fleet has not seen running gets its own token, never
            // reused: a harness that reuses an id after its set cleared
            // reports new work, which no earlier consent covers.
            for task in &mut tasks {
                if task.token.is_none() {
                    task.token = Some(fleet_core::ItemId::new());
                }
            }
            if row.background == tasks {
                return;
            }
            row.background = tasks;
            row.clone()
        };
        let held = !snapshot.background.is_empty() || self.background_followup;
        if let Some(grace) = &self.background_grace
            && !grace.matches(&snapshot.background)
        {
            self.background_grace = None;
        }
        let was = self.live.background.swap(held, Ordering::AcqRel);
        if was && !held {
            // Possibly an eviction victim again.
            self.env.admission.maybe_victim();
        }
        self.env.bus().publish(EventBody::SessionUpserted(snapshot));
    }

    /// The agent is gone: forget the background work it reported, and say so
    /// when there was some, so nobody keeps waiting on tasks that cannot
    /// finish. Called before the terminal state is published, so that row
    /// carries none.
    fn drop_background(&mut self) {
        let gone = std::mem::take(&mut self.live.row.lock().background);
        self.live
            .background_truncated
            .store(false, Ordering::Release);
        self.background_followup = false;
        self.live.background.store(false, Ordering::Release);
        if gone.is_empty() {
            return;
        }
        // A handoff park names stopped work as its transition does (kind,
        // short id, start time), never its description.
        let handoff = self
            .closing
            .as_ref()
            .is_some_and(|c| c.policy == ClosePolicy::Handoff);
        let list = gone
            .iter()
            .take(3)
            .map(|t| {
                if handoff {
                    fleet_core::handoff::StoppedTask::of(t).label()
                } else {
                    t.description.clone()
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        let more = gone.len().saturating_sub(3);
        let message = format!(
            "The agent ended while {} background task{} {} still listed ({list}{}); fleet no longer tracks {}.",
            gone.len(),
            if gone.len() == 1 { "" } else { "s" },
            if gone.len() == 1 { "was" } else { "were" },
            if more > 0 {
                format!("; and {more} more")
            } else {
                String::new()
            },
            if gone.len() == 1 { "it" } else { "them" },
        );
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Warning,
                code: "background_work_ended".into(),
                message,
                limit: None,
                compaction: None,
            },
        });
    }

    /// Acts on a fault: stop the harness and end the session `Failed`.
    async fn stop_faulted(&mut self, reason: String) {
        if self.failed.is_some() {
            return;
        }
        self.failed = Some(reason.clone());
        if self.closing.is_none() {
            let (reply, _unused) = oneshot::channel();
            self.close(CloseMode::Stop, ClosePolicy::Force, reply, None, None)
                .await;
        }
        if self.closing.is_none() && !self.finished {
            // The harness refused to close; end the session regardless.
            self.on_exited(Some(reason), false).await;
        }
    }

    /// Adopts the harness' resume handle (without persisting; the terminal
    /// transition that follows does).
    fn merge_native(&mut self, native: NativeRef) {
        if native.id.is_none() {
            return;
        }
        let mut row = self.live.row.lock();
        row.native = native;
        self.live
            .resumable
            .store(self.caps.resume, Ordering::Relaxed);
    }

    /// The harness process/connection ended.
    async fn on_exited(&mut self, error: Option<String>, confirmed: bool) {
        self.finish_exit(error, confirmed, false).await;
    }

    async fn finish_exit(
        &mut self,
        mut error: Option<String>,
        confirmed: bool,
        teardown_unconfirmed: bool,
    ) {
        if self.finished {
            return;
        }
        error.iter_mut().for_each(scrub::redact);
        self.finish_acp_mail(true);
        if confirmed && let Some(turn) = self.provider_turn {
            Box::pin(self.write_provider_fence(turn, true)).await;
        }
        if self.report_steer.is_some() {
            let ended = confirmed && self.closing.is_none();
            Box::pin(self.finish_report_steer(ended)).await;
        }
        let _history = self.env.source_uses.invalidate(self.id).await;
        for item in self.stream.take_tool_approval_displays() {
            self.on_tool_approval_display(item);
        }
        if self.live.row.lock().model_choice_attempt().is_some()
            && self.live.handle.model_choice_unsettled()
        {
            self.env.keep_model_choice_fence(self.id, &self.live.handle);
        }
        self.refresh_shutdown_before_drain();
        // Stop accepting observations, then commit every accepted move before
        // the terminal state or close reply. drive() can receive Exited while
        // close is pending and deliberately does not drain actor commands.
        self.drain_route_notices(true).await;
        self.flush_account_transition().await;
        let parking = self.closing.as_ref().is_some_and(|closing| {
            closing.mode == CloseMode::Park && closing.policy != ClosePolicy::Handoff
        });
        let teardown_only = teardown_unconfirmed && self.failed.is_none() && parking;
        // Codex's shared process can retain a thread after an adapter error;
        // neither that nor a failed close is safe for a cold endpoint edit.
        // An archive failure with a retired process is a clean adapter exit:
        // keep the native id and park/stop resumably through the normal path.
        let kind = self.live.row.lock().harness.kind;
        let codex = kind == HarnessKind::Codex;
        // A park asks an ACP agent for no close, so an error that the adapter reports
        // with the end is about the agent or the store: the park did not fail. An
        // unconfirmed native close still fails; its words send the person to Stop.
        let parked = parking
            && kind == HarnessKind::Acp
            && self.compaction_exit_received
            && !error.as_ref().is_some_and(|e| e.contains("; retry Stop"));
        if parked && let Some(error) = &error {
            tracing::warn!(session = %self.id, %error, "the agent ended with an error during a park");
        } else if (self.closing.is_some() || codex)
            && let Some(error) = &error
        {
            // A handoff park stores and publishes fixed words; the adapter's
            // text can carry provider diagnostics and stays out of the row.
            let handoff_park = self
                .closing
                .as_ref()
                .is_some_and(|c| c.policy == ClosePolicy::Handoff);
            self.failed = Some(if handoff_park {
                tracing::warn!(session = %self.id, "the old harness did not park cleanly for a handoff");
                "the old harness did not park for the harness handoff".to_owned()
            } else {
                error.clone()
            });
        }
        if let Some(change) = self.endpoint_change.as_mut() {
            change.failure.clone_from(&error);
        }
        let requested = self.closing.as_ref().map(|c| c.mode);
        self.merge_native(self.live.handle.native_ref());
        if let Some((turn, _)) = self.accepted_start {
            self.settle_start(turn).await;
        }
        // No word on them can come any more.
        self.lose_steers(true, None).await;
        // Whatever the harness said last must reach the store before the
        // session leaves the live set.
        self.flush_items().await;

        // A turn cut short: say so, once, before the state changes.
        if self
            .history_checkpoint
            .is_some_and(|turn| !self.live.handle.history_turn_started(turn))
        {
            self.shutdown_interruption = None;
        }
        let open_turn = self
            .turn
            .as_ref()
            .map(|t| t.id)
            .filter(|turn| {
                self.history_checkpoint != Some(*turn)
                    || self.live.handle.history_turn_started(*turn)
            })
            .or_else(|| {
                self.pending_turn
                    .as_ref()
                    .map(|(t, _)| *t)
                    .filter(|turn| self.history_checkpoint != Some(*turn))
            });
        if let Some((generation, turn)) = self.gemini_route_generation.zip(open_turn) {
            self.env
                .deps
                .endpoints
                .clear_routed_gemini_turn(self.id, generation, turn);
        }
        // The session is ending: nothing it asked can be answered any more.
        // Async questions are withdrawn with a notice, so a park (an
        // eviction, a stop) does not lose them silently.
        let why = match requested {
            Some(CloseMode::Park) => "was parked",
            Some(CloseMode::Stop) => "was stopped",
            _ => "ended",
        };
        // A compaction queued behind the running turn will not run now, and
        // a running one ends with the session: a fork of the closed session
        // is not refused as "compacting".
        self.drop_queued_compact(&format!("the session {why} before it could start"));
        self.compact_hold = None;
        self.publish_deferred_offers();
        // One rule for a proposed plan: kept whenever the session can come
        // back (parked or stopped, crashed or not, as long as its harness can
        // resume it and fleet did not fail it): the row remembers it and the
        // next resume offers it again; until then the request stays listed.
        // Otherwise, and for a plan with no transcript item to read it back
        // from, it is withdrawn with the notice.
        let keeps_plans = self.failed.is_none() && self.live.resumable.load(Ordering::Relaxed);
        // Kept plans stay listed by the live entry until it is gone (`end`),
        // so a read between the state change and then still finds them,
        // also while a cut turn is being closed.
        if keeps_plans {
            self.kept_on_exit = self
                .approvals
                .iter()
                .filter(|p| p.remembered.is_some())
                .map(|p| p.id)
                .collect();
            self.approvals.retain(|p| p.remembered.is_none());
        }
        self.implementing = None;
        self.settle_async_questions(Unanswered::Dismissed, Some(why));
        self.cancel_pending_approvals(true);
        // No question stays open past the exit. The run loop does not recount
        // after it, so zero the count here: the terminal row below carries it.
        self.open_questions.clear();
        self.live.row.lock().open_questions = 0;
        if !keeps_plans {
            self.sync_pending_plan().await;
        }
        if let Some(turn) = open_turn {
            let outcome = if requested.is_some() {
                TurnOutcome::Interrupted
            } else {
                TurnOutcome::Failed {
                    message: error
                        .clone()
                        .unwrap_or_else(|| "harness exited during the turn".to_owned()),
                    retryable: true,
                }
            };
            self.record_turn_end(turn, &outcome).await;
            let ended_at = Timestamp::now();
            self.capture_ingest_turn(turn, &outcome, None, ended_at);
            self.close_turn(turn, &outcome, ended_at, None, false).await;
            self.live.row.lock().last_turn = Some(LastTurn::new(turn, ended_at, &outcome));
            self.emitter.emit(EventKind::TurnEnded {
                turn,
                outcome,
                usage: None,
            });
            self.env
                .counters
                .turns_ended
                .fetch_add(1, Ordering::Relaxed);
        } else if let Some(prior) = self.prior_last_turn.take() {
            self.live.row.lock().last_turn = Some(prior);
        }

        let released_uncharged = if confirmed {
            Box::pin(self.finish_uncharged_exit()).await
        } else {
            None
        }
        .or(self.closed_uncharged.take());
        let resumable = self.caps.resume && self.live.row.lock().native.id.is_some();
        let report_wait = self.closing_report_wait()
            || (!confirmed && open_turn.is_some() && open_turn == self.unresolved_report_turn);
        let report_wait =
            report_wait && (!codex || requested.is_none() || self.closing_report_wait());
        if codex && report_wait && self.failed.is_none() {
            self.failed = self.fault.take();
        }
        let report_wait = report_wait && (!codex || self.failed.is_none() && error.is_none());
        let park = codex && report_wait && resumable;
        self.failed.iter_mut().for_each(scrub::redact);
        let terminal = match requested {
            _ if park => SessionState::Parked,
            _ if report_wait => SessionState::Failed {
                reason: "resume_failed".into(),
            },
            _ if self.failed.is_some() => SessionState::Failed {
                reason: self.failed.clone().unwrap_or_default(),
            },
            Some(CloseMode::Park) => SessionState::Parked,
            Some(CloseMode::Stop) => SessionState::Stopped,
            None if resumable => SessionState::Parked,
            None => match error {
                Some(reason) => SessionState::Failed { reason },
                None => SessionState::Stopped,
            },
        };
        self.drop_background();
        if terminal != SessionState::Parked || requested.is_none() {
            self.live.jobs_revoked.store(true, Ordering::Release);
            if requested.is_none() {
                self.env.jobs.cancel_for(self.id, "harness_ended");
            }
            self.env.jobs.stop(self.id).await;
        }
        if terminal == SessionState::Parked
            && self
                .closing
                .as_ref()
                .is_some_and(|c| c.policy == ClosePolicy::IdleTimeout)
        {
            // A client observing Parked must already see this park counted,
            // even while other actors in the reaper's batch are still closing.
            self.env.counters.idle_parks.fetch_add(1, Ordering::Relaxed);
        }
        let pending_ends: Vec<_> = self.history_ends.keys().copied().collect();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            for turn in pending_ends {
                let _ = self.write_history_end(turn, true).await;
            }
        })
        .await;
        let failure_turn =
            (teardown_only && !report_wait && matches!(terminal, SessionState::Failed { .. }))
                .then_some(self.history_checkpoint)
                .flatten();
        let terminal_committed = self
            .transition_acknowledged(terminal.clone(), None, true, failure_turn)
            .await;
        if self.requires_history_checkpoint {
            if let Err(error) = Box::pin(self.env.confirm_dispatch_exit(
                self.id,
                &self.owned_history,
                self.marker_owner(),
                self.turnless_history_failed,
                self.close_started,
                self.live.handle.as_ref(),
            ))
            .await
            {
                self.history_exit_proof_failed = true;
                tracing::warn!(session = %self.id, %error, "checkpoint exit proof was not acknowledged");
            }
            if !self.owned_history.is_empty() && !self.env.source_uses.exit_pending(self.id) {
                #[cfg(feature = "test-support")]
                self.env.checkpoint_proof_pause.pause(self.id).await;
                if let Err(error) = self.env.reconcile_cold_dispatch(self.id, true).await {
                    tracing::debug!(session = %self.id, %error, "dispatch checkpoint remains pending");
                }
            }
            #[cfg(feature = "test-support")]
            if !self.owned_history.is_empty() {
                self.env.checkpoint_exit_pause.pause(self.id).await;
            }
        }
        if self.compaction_exit_received
            && terminal_committed
            && !self.history_failed
            && !self.history_items_lost
            && let Some(proof) = self.live.handle.thread_compaction_release()
        {
            let markers = self
                .live
                .compaction_markers
                .lock()
                .iter()
                .filter(|entry| entry.submitted)
                .map(|entry| entry.key.clone())
                .collect::<Vec<_>>();
            if !markers.is_empty() {
                let project = self.live.row.lock().project_id;
                self.env
                    .release_compaction_markers(
                        self.id,
                        project,
                        markers,
                        super::compact::ReleasePending {
                            items: self.pending.take(),
                            prompts: self.prompt_marks.all(),
                        },
                        proof,
                        self.live.handle.thread_compaction_gap(),
                    )
                    .await;
            }
        }
        if !self.pending.is_empty()
            && self.live.row.lock().harness.kind == fleet_core::model::HarnessKind::Codex
        {
            let project = self.live.row.lock().project_id;
            Box::pin(self.env.record_transcript_gap(self.id, project)).await;
        }
        self.finished = true;
        let charged = self.charged_turn();
        let owned = self.closing_owned_end.take().map(|end| *end).or_else(|| {
            if confirmed {
                charged.and_then(|turn| self.take_charged_end(turn, TurnEndSource::Provider))
            } else {
                None
            }
        });
        let uncharged_delegate_fenced =
            self.owned_turn.is_some() && self.live.row.lock().parent.is_some();
        if park && let Some(hooks) = self.env.hooks().cloned() {
            let (session, parent) = (self.id, self.live.row.lock().parent);
            hooks.report_wait_exit(session, true);
            if parent.is_some()
                && let Some(turn) = released_uncharged
            {
                hooks.uncharged_turn_released(session, turn, true);
            }
            let publish = move |end: OwnedEnd| {
                hooks.turn_ended(TurnEnd {
                    session,
                    parent,
                    endpoint: None,
                    turn: end.turn.turn,
                    outcome: TurnOutcome::Interrupted,
                    retry: false,
                    source: TurnEndSource::ReportPark,
                    owned: Some(end),
                    final_message: None,
                    closing: true,
                    report_wait_close: true,
                    background: false,
                });
            };
            if let Some(end) = owned {
                publish(end);
            } else if let Some(end) =
                charged.and_then(|id| self.take_charged_end(id, TurnEndSource::Provider))
            {
                let handle = Arc::clone(&self.live.handle);
                let shutdown = self.env.deps.shutdown.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        () = shutdown.cancelled() => {},
                        gone = handle.wait_history_process_exit() => if gone { publish(end); },
                    }
                });
            }
        } else if owned.is_none()
            && (report_wait || charged.is_some() || uncharged_delegate_fenced)
            && !confirmed
        {
            tracing::error!(session = %self.id, "harness exited without release proof");
            if let Some(hooks) = self.env.hooks() {
                hooks.report_wait_exit(self.id, false);
            }
        } else if let Some(hooks) = self.env.hooks() {
            let parent = self.live.row.lock().parent;
            let unused = if parent.is_some()
                && owned.is_none()
                && matches!(
                    terminal,
                    SessionState::Stopped | SessionState::Failed { .. }
                ) {
                Box::pin(self.unused_reservation()).await.map(Box::new)
            } else {
                None
            };
            if let Some(cap) = self.closing.as_mut().and_then(|end| end.reclaimed.take())
                && confirmed
                && terminal_committed
                && terminal == SessionState::Stopped
                && let Some(parent) = parent
            {
                hooks.background_reclaimed(self.id, parent, *cap);
            }
            let continued = {
                let row = self.live.row.lock();
                let record = row.interrupted.as_ref();
                record.is_some_and(|record| record.mid_turn && record.continued)
            };
            let turn_cut = open_turn.is_some() || self.cut_turn || owned.is_some();
            hooks.session_ended(SessionEnd {
                session: self.id,
                parent,
                continued,
                state: terminal.clone(),
                ancestor: self.closing_ancestor,
                turn_cut,
                owned,
                unused,
                writer_life: self.live.writer_life,
            });
            if parent.is_some()
                && let Some(turn) = released_uncharged
            {
                hooks.uncharged_turn_released(self.id, turn, terminal == SessionState::Parked);
            }
            self.tell_own_end(terminal == SessionState::Parked && !turn_cut);
        }
        if report_wait && confirmed {
            self.reg.unregister();
        }
    }

    /// Gives the end of the agent's own turn to the broker, which then looks at all that waits.
    /// During a close nothing can start, so it waits until the close is `over`.
    fn tell_own_end(&mut self, over: bool) {
        if over
            && let Some(answer) = self.own_end.take()
            && let Some(hooks) = self.env.hooks()
        {
            hooks.provider_turn_ended(self.id, self.live.writer_life, answer);
        }
    }

    fn closing_report_wait(&self) -> bool {
        self.closing
            .as_ref()
            .is_some_and(|closing| closing.policy == ClosePolicy::ReportDelivery)
    }

    // ---- state -------------------------------------------------------------

    /// Moves to `new`: update the row, persist it, then publish `lead` (the
    /// event that caused the move), the lifecycle item, `State` and row upsert
    /// after commit. A failed write withholds state publication; the causal
    /// harness event still reports what happened to turn waiters.
    async fn transition(&mut self, new: SessionState, lead: Option<EventKind>, durable: bool) {
        let _ = Box::pin(self.transition_acknowledged(new, lead, durable, None)).await;
    }

    async fn transition_acknowledged(
        &mut self,
        new: SessionState,
        lead: Option<EventKind>,
        durable: bool,
        failure_turn: Option<TurnId>,
    ) -> bool {
        // Awaiting approval always carries the request it waits on, listed.
        debug_assert!(
            !matches!(new, SessionState::AwaitingApproval { .. })
                || self.approvals.iter().any(PendingApproval::blocks)
        );
        if self.state == new {
            if let Some(EventKind::TurnEnded { turn, .. }) = &lead {
                self.settle_history(*turn).await;
            }
            if let Some(kind) = lead {
                self.emitter
                    .emit_with_turn_signal(kind, &self.env.turn_signal_tap);
            }
            return false;
        }
        let history = self.env.source_uses.invalidate(self.id).await;
        let now = Timestamp::now();
        let snapshot = {
            let mut row = self.live.row.lock();
            row.state = new.clone();
            row.last_active_at = now;
            // A shutdown close, or one whose harness close failed while the
            // daemon still went down (the drivers' shutdown ends it).
            let shutdown = self
                .closing
                .as_ref()
                .is_some_and(|closing| matches!(closing.policy, ClosePolicy::Shutdown { .. }))
                || (self.closing.is_none()
                    && self.shutdown_interruption.is_some()
                    && self.env.is_closing());
            if shutdown
                && matches!(&new, SessionState::Parked | SessionState::Stopped)
                && let Some(interruption) = self.shutdown_interruption.take()
            {
                if !row
                    .interrupted
                    .as_ref()
                    .is_some_and(|record| record.mid_turn)
                {
                    self.interruption_binding = Change::of(interruption.turn);
                } else if row.interrupted.as_ref().is_some_and(|record| {
                    record.cause != InterruptionCause::UsageLimit && interruption.record.mid_turn
                }) {
                    self.interruption_binding = Change::Reset;
                }
                row.interrupted = Some(Box::new(merge_interruption(
                    row.interrupted.take(),
                    interruption.record,
                )));
            } else if !shutdown
                && self
                    .closing
                    .as_ref()
                    .is_some_and(|closing| closing.mode == CloseMode::Stop)
            {
                row.interrupted = None;
            }
            row.clone()
        };
        #[cfg(test)]
        if self.state == SessionState::Starting && new == SessionState::Idle {
            self.env.starting_gate.pause(self.id).await;
        }
        let previous = std::mem::replace(&mut self.state, new.clone());
        self.sync_phase();
        if matches!(
            self.state,
            SessionState::Idle | SessionState::Running { .. }
        ) {
            self.live
                .last_active
                .store(now.as_millis(), Ordering::Relaxed);
        }
        // History must follow every earlier item, including pending messages.
        self.flush_items().await;
        let idle = matches!(new, SessionState::Idle);
        let acp_exit = (!new.is_live())
            .then(|| self.live.handle.take_acp_exit())
            .flatten();
        let guarded_acp_exit = acp_exit.is_some();
        let (mut cmd, committed) = if let Some(exit) = acp_exit {
            let outcome = exit.outcome.map_err(super::acp::failure);
            let success = outcome.is_ok();
            let orphan = WriteCmd::ChangeAcpOperation {
                key: exit.key.clone(),
                change: fleet_store::acp_lifecycle::OperationChange::FinishOrphanClose {
                    attempt: exit.attempt,
                    outcome: outcome.clone(),
                },
            };
            let row = WriteCmd::FinishAcpClose {
                key: exit.key,
                attempt: exit.attempt,
                row: snapshot.clone(),
                outcome,
            };
            (
                super::acp::live_close_cutoff(row, success, exit.commit_before),
                Some((
                    exit.committed,
                    super::acp::live_close_cutoff(orphan, success, exit.commit_before),
                )),
            )
        } else {
            (self.row_write(snapshot.clone()), None)
        };
        if matches!(new, SessionState::Failed { .. }) {
            cmd = WriteCmd::Batch(vec![
                cmd,
                WriteCmd::SetDispatchFailure(self.id, failure_turn),
            ]);
        }
        let ended = match &lead {
            Some(EventKind::TurnEnded { turn, .. }) if idle && !self.native_write_inflight => {
                Some(*turn)
            }
            _ => None,
        };
        let dispatch = ended
            .filter(|turn| {
                self.dispatch_hold
                    .as_ref()
                    .is_some_and(|(active, _)| active == turn)
            })
            .and_then(|_| self.dispatch_hold.take());
        let compact = ended
            .filter(|turn| {
                self.compact_hold
                    .as_ref()
                    .is_some_and(|(active, _)| active == turn)
            })
            .and_then(|_| self.compact_hold.take());
        let settle = ended.filter(|turn| {
            self.history_quiet == Some(*turn)
                && !self.history_ends.contains_key(turn)
                && !self.history_failed
        });
        if let Some(turn) = settle {
            cmd = WriteCmd::Batch(vec![cmd, WriteCmd::SettleCleanHistory(self.id, turn)]);
        }
        let mut selection_guard = None;
        let mut settled_selection = None;
        let mut read_error = None;
        if idle && self.pending_copies {
            let service = &self.env.deps.plugins;
            selection_guard = Some(service.selection_lock().lock_owned().await);
            let selection = match self.env.store().flush().await {
                Ok(()) => service.session_selection(self.id).await,
                Err(error) => Err(ServiceError::from(error)),
            };
            if let Ok(Some(mut record)) = selection {
                let desired = &self.live.plugins.desired;
                desired.fetch_max(record.generation, Ordering::AcqRel);
                let mut changed = false;
                for copy in &mut record.selection.extensions {
                    if let Some(project) = copy.stamp.pending_from.take() {
                        copy.stamp.inherited_from = Some(project);
                        changed = true;
                    }
                }
                if changed {
                    settled_selection = Some(record.clone());
                }
                #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
                self.live.scopes.retain(&record.selection);
                let settle = WriteCmd::UpdatePluginSelection {
                    scope: fleet_store::SelectionScope::Session(self.id),
                    record,
                    required: true,
                };
                cmd = WriteCmd::Batch(vec![cmd, settle]);
            } else {
                read_error = selection.err();
            }
        }
        let mut holds = Some((history, dispatch, compact));
        let write = self.emitter.state_committed(
            self.env.store(),
            cmd,
            Some(previous),
            &snapshot,
            lead.clone(),
            &self.env.turn_signal_tap,
            (settle.map(|turn| (self.env.as_ref(), turn)), || {
                drop(holds.take());
            }),
        );
        let result = if let Some((committed, orphan)) = committed {
            let deadline = Instant::now() + Duration::from_secs(5);
            let result = tokio::time::timeout_at(deadline, write)
                .await
                .unwrap_or_else(|_| {
                    Err(fleet_store::StoreError::Refused(
                        "ACP close publication timed out".into(),
                    ))
                });
            if result.is_err() {
                if matches!(result, Err(fleet_store::StoreError::Refused(_)))
                    && Instant::now() < deadline
                {
                    let _ = tokio::time::timeout_at(deadline, self.env.store().write(orphan)).await;
                }
                self.failed = Some("ACP close publication was not confirmed".into());
            }
            let _ = committed.send(result.is_ok());
            result
        } else {
            write.await
        };
        let acknowledged = result.is_ok();
        if acknowledged && let Some(record) = settled_selection {
            self.env.bus().publish(EventBody::SessionPlugins(
                self.env.plugins_info_of(&snapshot, record),
            ));
        }
        drop(selection_guard);
        if idle && self.pending_copies {
            self.pending_copies = read_error.is_some() || !acknowledged;
            if self.pending_copies {
                warn_copy_retry(self.id, read_error.as_ref());
            }
        }
        if let Err(e) = result {
            if settle.is_some() {
                self.history_settlement_failed = true;
            } else if let Some(EventKind::TurnEnded { turn, .. }) = &lead {
                self.fail_history_write_for(Some(*turn)).await;
            } else {
                self.fail_history_write().await;
            }
            tracing::warn!(session = %self.id, error = %e, "persisting session state failed");
            // The end once more, alone. The slot is still held, so the row is the same as above.
            // Also a park: else a healthy session looks like one whose end was not saved.
            if !new.is_live() {
                let end = WriteCmd::UpsertSession(snapshot.clone());
                let write =
                    tokio::time::timeout(Duration::from_secs(5), self.env.store().write(end));
                if matches!(write.await, Ok(Ok(_))) {
                    self.env.bus().publish(EventBody::SessionUpserted(snapshot));
                }
            }
            // The harness event is still true when storage is unavailable.
            // Keep it separately from the cloned commit-gated event so a
            // failed write cannot strand turn waiters or invent history.
            if let Some(kind) = lead
                && !guarded_acp_exit
            {
                self.emitter
                    .emit_with_turn_signal(kind, &self.env.turn_signal_tap);
            }
        } else {
            self.clear_commit_item();
            if let Some(turn) = settle {
                if self.history_checkpoint == Some(turn) {
                    self.history_checkpoint = None;
                    self.history_settlement_failed = false;
                }
                self.owned_history.remove(&turn);
                self.history_quiet = None;
                self.env.source_uses.clear_dispatch_block(self.id, turn);
                self.env.source_uses.clear_unresolved(
                    self.id,
                    Some(turn),
                    HistoryWriteFailure::Checkpoint,
                );
            }
            self.env.bus().publish(EventBody::SessionUpserted(snapshot));
        }
        if durable && (!guarded_acp_exit || acknowledged) {
            self.persist_event_seq().await;
        }
        if idle {
            // A possible eviction victim for admission waiters.
            self.env.admission.maybe_victim();
        }
        acknowledged
    }

    /// Mirrors `self.state` into the lock-free phase and the running counter.
    fn sync_phase(&mut self) {
        let phase = match self.state {
            SessionState::Starting => Phase::Starting,
            SessionState::Idle => Phase::Idle,
            SessionState::Running { .. } | SessionState::AwaitingApproval { .. } => Phase::Busy,
            SessionState::Parked | SessionState::Stopped | SessionState::Failed { .. } => {
                Phase::Closing
            }
        };
        self.live.set_phase(if self.closing.is_some() {
            Phase::Closing
        } else {
            phase
        });
        let busy = self.state.is_busy();
        if busy != self.reg.counted_running {
            self.reg.counted_running = busy;
            if busy {
                self.env.counters.running.fetch_add(1, Ordering::AcqRel);
            } else {
                self.env.counters.running.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    fn touch(&self) {
        self.live
            .last_active
            .store(Timestamp::now().as_millis(), Ordering::Relaxed);
    }

    /// Counts harness output during a running turn as activity, at most once
    /// per [`ACTIVITY_STAMP_MS`]: the row (what `get`/`list` read) and the
    /// lock-free clock move, without a store write or a row event.
    fn stamp_activity(&mut self) {
        if !matches!(self.state, SessionState::Running { .. }) {
            return;
        }
        let now = Timestamp::now();
        if now.as_millis().saturating_sub(self.activity_stamped) < ACTIVITY_STAMP_MS {
            return;
        }
        self.activity_stamped = now.as_millis();
        self.live.row.lock().last_active_at = now;
        self.live
            .last_active
            .store(now.as_millis(), Ordering::Relaxed);
    }

    /// An item upsert: published now, written behind (see the module docs).
    async fn on_item(&mut self, item: Item) {
        self.on_item_with_display(item, None, None).await;
    }

    fn on_tool_approval_display(
        &mut self,
        ApprovalDisplayUpdate { mut item, order }: ApprovalDisplayUpdate,
    ) {
        item.order = self
            .pending
            .get(item.id)
            .and_then(|item| item.order)
            .or_else(|| self.orders.known.get(&item.id).copied())
            .or_else(|| order.as_ref().and_then(ApprovalItemOrder::get));
        if item.order.is_some() {
            scrub::item(&mut item);
            self.emitter.emit(EventKind::ItemUpserted { item });
        }
    }

    async fn checkpoint_buffered_history(&mut self, turn: Option<TurnId>) {
        if self.requires_history_checkpoint
            && self.buffered_history.is_none()
            && turn.is_none_or(|turn| !self.has_turn(turn))
        {
            self.buffered_history = Some(self.env.source_uses.invalidate(self.id).await);
            if !self.history_failed {
                Box::pin(self.begin_buffered_history(turn)).await;
            }
        }
    }

    async fn begin_buffered_history(&mut self, turn: Option<TurnId>) {
        match self.env.store().write(self.begin_turnless_history()).await {
            Ok(result) => self.buffered_history_checkpoint = result.rows == 1,
            Err(error) => {
                self.fail_history_write_for(turn).await;
                tracing::warn!(session = %self.id, %error, "could not checkpoint transcript items");
            }
        }
    }

    fn begin_turnless_history(&self) -> WriteCmd {
        self.marker_owner()
            .map_or(WriteCmd::BeginHistory(self.id, None), |owner| {
                WriteCmd::BeginTurnlessHistory(self.id, owner)
            })
    }

    fn marker_owner(&self) -> Option<HistoryMarkerOwner> {
        match (self.opening_marker, self.live.history_process()) {
            (Some(open), Some(process)) => Some(HistoryMarkerOwner::Opened { open, process }),
            (Some(open), None) => Some(HistoryMarkerOwner::Opening(open)),
            (None, process) => process.map(HistoryMarkerOwner::Process),
        }
    }

    async fn on_item_with_display(
        &mut self,
        mut item: Item,
        display: Option<ToolStatus>,
        approval_order: Option<ApprovalItemOrder>,
    ) {
        self.checkpoint_buffered_history(item.turn).await;
        self.env
            .counters
            .item_upserts
            .fetch_add(1, Ordering::Relaxed);
        if let ItemBody::AccountTransition(change) = &mut item.body {
            change.from_label = None;
            change.to_label = None;
        }
        self.last_error = None;
        item = fleet_core::handoff::without_focus_note(item);
        // The turn that carries the handoff context shows its own blocks:
        // every harness echoes, and Codex rebuilds, the whole input.
        if let ItemBody::Message {
            role: Role::User,
            content,
        } = &mut item.body
            && let Some(run) = self.handoff_run.as_deref()
            && let Some((_, original)) = &run.display
            && run.echo == Some(item.id)
        {
            // Only the exact user item of the input that carried the context:
            // never a steer, nor a later item that copies the context's text.
            content.clone_from(original);
        }
        let Some(mut item) = self.offload_large_output(item).await else {
            return;
        };
        let from_user = matches!(
            &item.body,
            ItemBody::Message {
                role: Role::User,
                ..
            }
        );
        if from_user {
            self.message_in_chat(&item);
            item.source = self.source_of_echo(item.id);
            self.unsourced.retain(|id| *id != item.id);
            if item.source.is_none() {
                if self.unsourced.len() >= MAX_UNSOURCED {
                    self.unsourced.pop_front();
                }
                self.unsourced.push_back(item.id);
            }
        }
        let terminal = matches!(&item.body, ItemBody::ToolCall(call) if call.status.is_terminal());
        if matches!(&item.body, ItemBody::ToolCall(call) if call.name == NATIVE_WAIT_TOOL)
            && self.state.is_busy()
        {
            self.note_native_wait(item.id, !terminal);
        }
        if let ItemBody::Message {
            role: Role::User,
            content,
        } = &item.body
            && self.state.is_busy()
            && !self.echoed.contains(&item.id)
            && let Some(ContentBlock::Text { text }) = content.first()
            && let Some(hooks) = self.env.hooks()
        {
            self.echoed.push(item.id);
            hooks.user_echoed(self.id, text);
        }
        // Progress is the agent doing something: not the person's prompt,
        // nor the daemon's own record of an error or of how the turn ended (a
        // refusal writes those too).
        if let Some(implementing) = &mut self.implementing
            && item.turn == Some(implementing.turn)
            && !matches!(
                &item.body,
                ItemBody::Message {
                    role: Role::User,
                    ..
                } | ItemBody::TurnEnd(_)
                    | ItemBody::Notice(_)
            )
        {
            implementing.progressed = true;
        }
        let plan_turn = matches!(*self.live.turn_mode.lock(), Some(PermissionMode::Plan));
        let plan = is_proposed_plan(&item, plan_turn);
        if item.parent.is_none() && (plan || (!self.final_is_plan && is_answer_text(&item))) {
            self.final_message = Some(item.id);
            self.final_is_plan |= plan;
        }
        // The item's place in the transcript, fixed at first appearance: the
        // store keeps it as the row's `seq`, and clients get it with every
        // version so they can place an update of an item they have not loaded.
        let order = self.order_of(item.id).await;
        item.order = Some(order);
        if let Some(approval_order) = approval_order {
            approval_order.remember(order);
        }
        // The interval only matters to the upsert that arms the deadline; ask
        // the store how busy it is just then, not on every event.
        let after = if self.pending.deadline().is_none() {
            self.flush_after()
        } else {
            self.flush_interval
        };
        self.pending.upsert(item.clone(), after);
        if let (Some(status), ItemBody::ToolCall(call)) = (display, &mut item.body) {
            call.status = status;
        }
        self.emitter.emit(EventKind::ItemUpserted { item });
        // A crash must not take the words of the user out of the chat: no wait for the timer.
        if from_user || terminal || self.flush_interval.is_zero() || self.pending.is_full() {
            Box::pin(self.flush_items()).await;
        }
    }

    /// How long a pending item may wait now: the configured interval, longer
    /// while the store's writer is busy (see `pending::stretched`).
    fn flush_after(&self) -> Duration {
        stretched(self.flush_interval, self.env.store().writer_load_permille())
    }

    /// The position of item `id`: the one it already has, or for a new item
    /// the number its first `ItemUpserted` event is about to get (so the
    /// stored `seq` and the event numbering agree, and both only grow).
    async fn order_of(&mut self, id: ItemId) -> u64 {
        if let Some(order) = self.pending.get(id).and_then(|i| i.order) {
            return order;
        }
        if let Some(&order) = self.orders.known.get(&id) {
            return order;
        }
        if self.may_be_stored().await {
            let session = self.id;
            match self
                .env
                .store()
                .read(move |conn| fleet_store::items::seq_of(conn, session, id))
                .await
            {
                Ok(Some(order)) => {
                    self.orders.remember(id, order);
                    return order;
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(session = %self.id, error = %e, "looking up an item position failed");
                }
            }
        }
        let order = self.emitter.seq() + 1;
        self.orders.remember(id, order);
        order
    }

    /// Whether an item this actor has not numbered may already be stored:
    /// the session had items when the actor started, or the actor forgot some
    /// it numbered itself ([`ItemOrders::remember`] at its cap). Looked up
    /// once, lazily; a brand-new session never pays for a lookup.
    async fn may_be_stored(&mut self) -> bool {
        if let Some(stored) = self.orders.stored {
            return stored;
        }
        let session = self.id;
        let stored = match self
            .env
            .store()
            .read(move |conn| fleet_store::items::max_seq(conn, session))
            .await
        {
            Ok(max) => max > 0,
            // Unknown: look every item up rather than guess.
            Err(_) => true,
        };
        self.orders.stored = Some(stored);
        stored
    }

    /// The periodic flush. When the store's write queue is nearly full the
    /// writer is behind, and waiting for queue space here would stall this
    /// actor's event loop (and so every event of the session, and the bus
    /// behind it). A streaming item need not reach disk this instant: keep
    /// the latest version pending and look again after another interval. The
    /// buffer stays bounded (`MAX_PENDING_*` force a waiting flush), and the
    /// durable points (tool call done, turn end, close, `open_session`) still
    /// write and wait as before.
    async fn flush_items_timed(&mut self) {
        if !self.pending.is_full()
            && self.pending.deferred_for() < MAX_DEFERRED
            && !self.env.store().has_room(STORE_HEADROOM)
        {
            self.pending.defer(self.flush_interval.max(MIN_DEFER));
            self.env
                .counters
                .item_flush_deferrals
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.flush_items().await;
    }

    /// Writes earlier pending items in order and waits for acknowledgement.
    async fn flush_items(&mut self) {
        if let Err(error) = self.flush_items_checked().await {
            tracing::warn!(session = %self.id, %error, "persisting session data failed");
        }
    }

    async fn flush_items_checked(&mut self) -> fleet_store::Result<()> {
        let items = self.pending.take();
        let compaction = !self.live.compaction_markers.lock().is_empty();
        let written = if !items.is_empty() || compaction {
            self.write_history_items(items).await
        } else {
            Ok(())
        };
        let settled =
            if std::mem::take(&mut self.buffered_history_checkpoint) && !self.history_failed {
                Box::pin(self.settle_buffered_history()).await
            } else {
                Ok(())
            };
        self.buffered_history = None;
        written.and(settled)
    }

    async fn settle_buffered_history(&mut self) -> fleet_store::Result<()> {
        let result = self
            .env
            .store()
            .write(WriteCmd::SettleHistory(self.id))
            .await;
        if result.is_err() {
            self.fail_history_write_for(None).await;
        }
        result.map(|_| ())
    }

    /// [`Self::write_history_items_unmarked`]; a prompt whose write succeeded
    /// loses its mark (a failed one keeps it for the retry).
    async fn write_history_items(&mut self, items: Vec<Item>) -> fleet_store::Result<()> {
        let prompts: Vec<Item> = items
            .iter()
            .filter(|item| self.prompt_marks.is_prompt(item))
            .cloned()
            .collect();
        let result = self.write_history_items_unmarked(items).await;
        if result.is_ok() {
            self.prompt_marks.written(&prompts);
        }
        result
    }

    /// Retries refused transcript items and marks failed history checkpoints.
    async fn write_history_items_unmarked(&mut self, items: Vec<Item>) -> fleet_store::Result<()> {
        let result = self.write_items(items.clone()).await;
        if result.is_err() {
            let codex = self.live.row.lock().harness.kind == HarnessKind::Codex;
            if self.requires_history_checkpoint && !codex {
                let mut seen = HashSet::new();
                for turn in items.iter().map(|item| item.turn) {
                    if seen.insert(turn) {
                        self.fail_history_write_for(turn).await;
                    }
                }
            }
            let mut lost = false;
            for item in items {
                lost |= !self
                    .pending
                    .upsert_for_retry(item, self.flush_interval.max(MIN_DEFER));
            }
            if lost && !std::mem::replace(&mut self.history_items_lost, true) && codex {
                let project = self.live.row.lock().project_id;
                Box::pin(self.env.record_transcript_gap(self.id, project)).await;
            }
        }
        result
    }

    /// Writes `items` as one command and waits for the commit. An empty list
    /// is a pure barrier.
    async fn write_items(&self, mut items: Vec<Item>) -> fleet_store::Result<()> {
        let counters = &self.env.counters;
        // The turn's prompt goes in with the naming of its turn, every time it
        // is written (first wins in the store), so a retry names it too.
        let upsert = |item: Item| {
            if self.prompt_marks.is_prompt(&item) {
                WriteCmd::UpsertTurnPrompt {
                    session: self.id,
                    item,
                }
            } else {
                WriteCmd::UpsertItem {
                    session: self.id,
                    item,
                }
            }
        };
        let cmd = match items.len() {
            1 => upsert(items.remove(0)),
            _ => WriteCmd::Batch(items.drain(..).map(upsert).collect()),
        };
        let rows = match &cmd {
            WriteCmd::Batch(cmds) => cmds.len() as u64,
            _ => 1,
        };
        counters.item_writes.fetch_add(rows, Ordering::Relaxed);
        counters.item_flushes.fetch_add(1, Ordering::Relaxed);
        self.env.store().write(cmd).await.map(|_| ())
    }

    /// Moves a very large tool output into a content-addressed blob, leaving
    /// a bounded preview and `output_blob` on the item. If the blob cannot be
    /// written the item is kept as is (the harness sink already bounds
    /// previews, so this only matters for an adapter that bypasses it).
    /// `None` only if the blocking task panicked with the item inside it.
    async fn offload_large_output(&self, mut item: Item) -> Option<Item> {
        let large = matches!(
            &item.body,
            ItemBody::ToolCall(call)
                if call.output.as_ref().is_some_and(|o| o.len() > crate::blobs::OFFLOAD_ABOVE)
        );
        if !large {
            scrub::item(&mut item);
            return Some(item);
        }
        let dir = self.env.deps.paths.blobs.clone();
        let joined = tokio::task::spawn_blocking(move || {
            let mut item = item;
            let result = crate::blobs::offload_tool_output(&dir, &mut item);
            (item, result)
        })
        .await;
        match joined {
            Ok((item, Ok(true))) => {
                self.env
                    .counters
                    .blobs_written
                    .fetch_add(1, Ordering::Relaxed);
                Some(item)
            }
            Ok((item, Ok(false))) => Some(item),
            Ok((item, Err(e))) => {
                tracing::warn!(session = %self.id, error = %e, "writing a tool output blob failed");
                Some(item)
            }
            Err(e) => {
                tracing::error!(session = %self.id, error = %e, "blob task failed; item dropped");
                None
            }
        }
    }

    /// Records how far this session's events are numbered on its row, so a
    /// later actor starts above it (see [`Emitter`]). Queued behind the
    /// events' own writes; skipped when nothing was emitted since last time.
    async fn persist_event_seq(&mut self) {
        let seq = self.emitter.seq();
        if seq > self.persisted_seq {
            self.persisted_seq = seq;
            self.persist_nowait(WriteCmd::SetSessionEventSeq {
                session: self.id,
                seq,
            })
            .await;
        }
    }

    async fn persist_nowait(&mut self, cmd: WriteCmd) {
        #[cfg(test)]
        if self.env.drop_queued_writes.is_on(self.id) {
            return;
        }
        let written = if self.requires_history_checkpoint
            && !matches!(&cmd, WriteCmd::SetSessionEventSeq { .. })
        {
            self.env.store().write(cmd).await.map(|_| ())
        } else {
            self.env.store().write_nowait(cmd).await
        };
        if let Err(e) = written {
            self.fail_history_write().await;
            tracing::warn!(session = %self.id, error = %e, "persisting session data failed");
        }
    }
}

/// The notice of a proposed plan withdrawn `why` ("when the session was
/// stopped").
pub(super) fn plan_withdrawn_notice(why: &str) -> Notice {
    Notice {
        severity: Severity::Info,
        code: "plan_withdrawn".into(),
        message: format!("Proposed plan withdrawn {why}; ask the agent to implement it"),
        limit: None,
        compaction: None,
    }
}

/// The decision that keeps planning without a message among a plan's
/// `options`: the first denying one (`Cancelled` when none is offered).
fn keep_planning_of(options: &[ApprovalOption]) -> Decision {
    options
        .iter()
        .find(|o| !o.effect.allows())
        .map_or(Decision::Cancelled, |o| Decision::Selected {
            option: o.id.clone(),
            effect: o.effect,
            message: None,
        })
}

/// Whether `item` holds a plan the agent proposed (Codex plan mode): a plan
/// item, or, in a turn run in plan mode (`plan_turn`), an assistant message
/// with a `<proposed_plan>` block (outside plan mode such a block is only
/// quoted text).
fn is_proposed_plan(item: &Item, plan_turn: bool) -> bool {
    match &item.body {
        ItemBody::Plan {
            markdown: Some(plan),
            ..
        } => !plan.trim().is_empty(),
        ItemBody::Message {
            role: Role::Assistant,
            content,
        } if plan_turn => content.iter().any(|b| {
            matches!(b, ContentBlock::Text { text } if plan::extract_proposed_plan(text).is_some())
        }),
        _ => false,
    }
}

/// Why a proposed plan cannot be implemented right now.
pub(super) fn implement_while_busy() -> ServiceError {
    ServiceError::conflict(
        "the agent is working; implement the plan once its turn ends, or interrupt it",
    )
}

/// `decision` with every answer hidden (`question::redact_all`).
fn redact_all(mut decision: Decision) -> Decision {
    if let Decision::Answers { answers } = &mut decision {
        question::redact_all(answers);
    }
    decision
}

/// Whether `item` answers the turn: assistant text, or a plan the agent
/// proposed (Codex plan mode), which is what a delegate in plan mode reports.
fn is_answer_text(item: &Item) -> bool {
    match &item.body {
        ItemBody::Message {
            role: Role::Assistant,
            content,
        } => content
            .iter()
            .any(|b| matches!(b, ContentBlock::Text { text } if !text.trim().is_empty())),
        ItemBody::Plan {
            markdown: Some(plan),
            ..
        } => !plan.trim().is_empty(),
        _ => false,
    }
}

/// Waits for a gateway observation, or forever for an unrouted session.
async fn next_route_notice(notices: &mut Option<mpsc::Receiver<RouteEvent>>) -> Option<RouteEvent> {
    match notices {
        Some(notices) => notices.recv().await,
        None => std::future::pending().await,
    }
}

fn steer_write(command: steer::Write) -> WriteCmd {
    WriteCmd::BrokerDelivery(Box::new(broker_delivery::Write::Steer(command)))
}

fn remaining_close_budget(budget: Duration, cutoff: Option<Instant>) -> Duration {
    cutoff.map_or(budget, |deadline| {
        budget.min(deadline.saturating_duration_since(Instant::now()))
    })
}

/// What a naming write sends back: the names that failed, and the wait
/// before they are tried again.
type NamesRetried = (Vec<(TurnId, ItemId)>, Duration);

/// The first wait before a failed naming write is tried again.
const NAME_RETRY_FIRST: Duration = Duration::from_secs(1);
/// The longest wait between naming retries.
const NAME_RETRY_MAX: Duration = Duration::from_secs(30);

/// The result of the naming writes in flight; pending while none are.
async fn names_done(
    in_flight: &mut Option<oneshot::Receiver<NamesRetried>>,
) -> Option<NamesRetried> {
    match in_flight {
        Some(rx) => rx.await.ok(),
        None => std::future::pending().await,
    }
}

/// Sleeps until `deadline`, or forever when there is none.
async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The origin of a block nobody tagged, from who sent the input: a person's
/// send is theirs, a delegate's report is a report, and anything else (an
/// agent's untagged send, the system's) is fleet's, which a handoff never
/// replays as words.
const fn default_origin(provenance: &Provenance) -> InputOrigin {
    match provenance {
        Provenance::Human => InputOrigin::Person,
        Provenance::DelegateNotice { .. } => InputOrigin::Report,
        Provenance::Agent { .. } | Provenance::System => InputOrigin::Fleet,
    }
}

/// Fleet's send record of `input` for `turn` (with the echo id the actor set
/// on it): each block with its origin,
/// the untagged ones (files attached after the tags) from `provenance`'s
/// default. `None` when there are more origins than blocks: nothing is
/// recorded, so the input's echo fails closed in a handoff.
/// Most records an actor holds for echoes not yet seen (a turn start and
/// the steers waiting in one turn).
const MAX_ECHOES_OWED: usize = 64;

/// Most sources an actor keeps for live re-upserts and notices of a loss: those of 64 inputs,
/// each under its echo, its turn (a start) and the item that its proof names.
const MAX_RECENT_SOURCES: usize = 192;

/// Most ids of user items with no source an actor keeps to correct on a
/// proof.
const MAX_UNSOURCED: usize = 64;

/// Byte limit for owed send records.
const MAX_ECHOES_OWED_BYTES: usize = 1024 * 1024;

/// How long a tentative record waits for the harness's proof.
const ECHO_PROOF_DEADLINE: Duration = Duration::from_mins(30);

#[derive(Clone, Copy, PartialEq, Eq)]
enum EchoKind {
    Start,
    Steer,
    JoinedReport,
}

/// An exact ACP prompt receipt, tracked independently of transcript echo expiry.
struct AcpMailReceipt {
    echo: ItemId,
    mail: crate::broker::MailAttempt,
    submission: uuid::Uuid,
    verdict: Option<MailVerdict>,
    claim: parking_lot::Mutex<Option<Box<dyn super::hooks::TurnClaim>>>,
}

impl Drop for Actor {
    fn drop(&mut self) {
        self.finish_acp_mail(true);
    }
}

/// A tentative send record (see [`Actor::echoes_owed`]).
struct Owed {
    /// When the input was sent.
    sent: Instant,
    /// The session's event seq then.
    after_seq: u64,
    /// Its send order among records at `after_seq`.
    n: u64,
    record: fleet_core::handoff::SentInput,
    mail: Option<(crate::broker::MailAttempt, uuid::Uuid)>,
}

impl Owed {
    fn bytes(&self) -> usize {
        self.record
            .parts
            .iter()
            .filter_map(|p| p.text.as_ref())
            .map(String::len)
            .sum()
    }
}

/// The approved-plan prompt: fleet's words, and its source stays fleet's
/// whatever held reports or mail the broker puts in front of it.
fn implement_prompt() -> TurnInput {
    TurnInput::generated_text(plan::IMPLEMENT_PROMPT, InputOrigin::Fleet)
        .with_source(SentSource::of(MessageSource::Fleet))
}

fn sent_record(
    turn: TurnId,
    input: &TurnInput,
    provenance: &Provenance,
) -> Option<fleet_core::handoff::SentInput> {
    let echo = input.meta.echo()?;
    if input.meta.origins().len() > input.content.len() {
        return None;
    }
    let mut origins = input.meta.origins().to_vec();
    origins.resize(input.content.len(), default_origin(provenance));
    let mut record = fleet_core::handoff::SentInput::of(turn, echo, &input.content, &origins);
    // Every new record has a source, so a page never maps its blocks (that
    // map is for records from before sources) and live and page agree.
    record.source = Some(
        input
            .meta
            .source()
            .cloned()
            .or_else(|| default_source(provenance))
            .or_else(|| SentSource::from_legacy_origins(&origins))
            .unwrap_or(SentSource::of(MessageSource::Unknown)),
    );
    Some(record)
}

/// The source of an input no send path tagged, from who sent it: an agent's
/// send is its mail, a delegate's report names the delegate, and the system's
/// is fleet's. A person's untagged send has no known interface, so `None`
/// (no "Sent from" header rather than a wrong one).
fn default_source(provenance: &Provenance) -> Option<SentSource> {
    let source = match provenance {
        Provenance::Human => return None,
        Provenance::Agent { from } => MessageSource::Agent { from: Some(*from) },
        Provenance::DelegateNotice { child } => MessageSource::Delegate {
            child: Some(*child),
        },
        Provenance::System => MessageSource::Fleet,
    };
    Some(SentSource::of(source))
}

/// The refusal of a turn whose owed handoff history could not be read:
/// nothing was sent, and the debt stays for a retry.
fn handoff_unreadable() -> ServiceError {
    ServiceError::unavailable("the handoff history could not be read; nothing was sent, try again")
        .not_sent()
}

fn warn_copy_retry(session: SessionId, error: Option<&ServiceError>) {
    let code = error.map(|error| tracing::field::debug(error.code));
    tracing::warn!(%session, code, "session approval copies stay pending until the next Idle");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approval_retry_warning_logs_only_the_error_code() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let path = dir.path().join("log");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&path).unwrap())
            .with_ansi(false)
            .finish();
        crate::test_tempdir::keep_log_lines();
        let error = ServiceError::internal("test approval detail");
        tracing::subscriber::with_default(subscriber, || {
            warn_copy_retry(SessionId::new(), Some(&error));
        });
        let log = std::fs::read_to_string(path).unwrap();
        assert!(log.contains("session approval copies stay pending until the next Idle"));
        assert!(log.contains("code=Internal"));
        assert!(!log.contains(&error.message));
    }

    #[test]
    fn not_dispatched_busy_remains_retryable_and_unsent() {
        let refusal = CallError::from(HarnessError::Busy.not_dispatched());
        assert!(matches!(refusal, CallError::Busy(error) if error.not_sent));
        let timeout = CallError::from(HarnessError::Timeout("unconfirmed enqueue"));
        assert!(matches!(timeout, CallError::Rejected(error) if !error.not_sent));
    }

    /// `input` as the broker sends it with a held report in front.
    fn behind_a_report(input: TurnInput) -> TurnInput {
        let mut origins = vec![InputOrigin::Report];
        origins.extend(input.meta.origins());
        origins.resize(input.content.len() + 1, InputOrigin::Person);
        let mut content = vec![ContentBlock::Text {
            text: "report".into(),
        }];
        content.extend(input.content);
        let mut prepared = TurnInput::blocks(content);
        prepared.meta = input.meta;
        prepared.meta.set_origins(origins);
        prepared.meta.set_echo(ItemId::new());
        prepared
    }

    #[test]
    fn a_report_in_front_never_gives_a_send_its_source() {
        let source = |input| {
            sent_record(TurnId::new(), &behind_a_report(input), &Provenance::Human)
                .expect("a record")
                .source
        };
        let fleet = Some(SentSource::of(MessageSource::Fleet));
        // The approved-plan prompt carries its own source, not a fallback's.
        assert_eq!(implement_prompt().meta.source().cloned(), fleet);
        assert_eq!(source(implement_prompt()), fleet);
        // A person's untagged words are unknown, whatever is in front.
        let unknown = Some(SentSource::of(MessageSource::Unknown));
        assert_eq!(source(TurnInput::text("go on")), unknown);
        // Fleet's own words behind a report stay fleet's.
        let feedback = TurnInput::text("revise").from_origin(InputOrigin::Fleet);
        assert_eq!(source(feedback), fleet);
        // A handoff context in front of a person's words is not the sender.
        let mut after_handoff = TurnInput::text("go on");
        super::super::handoff::put_context(&mut after_handoff, &mut [], "context".into());
        after_handoff.meta.set_echo(ItemId::new());
        let record = sent_record(TurnId::new(), &after_handoff, &Provenance::Human);
        assert_eq!(record.expect("a record").source, unknown);
        // A turn of riders only is the first rider's.
        let reports = TurnInput::text("more").from_origin(InputOrigin::Report);
        assert_eq!(
            source(reports),
            Some(SentSource::of(MessageSource::Delegate { child: None }))
        );
    }

    fn message(text: &str) -> Item {
        Item {
            id: ItemId::new(),
            turn: None,
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text: text.into() }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    #[test]
    fn a_quoted_plan_block_is_a_proposal_only_in_a_plan_mode_turn() {
        let quoted = message("The tags look like <proposed_plan>x</proposed_plan>.");
        assert!(is_proposed_plan(&quoted, true));
        // A Claude delegate (or any turn outside plan mode) quoting the tags
        // proposes nothing: its last message stays its answer.
        assert!(!is_proposed_plan(&quoted, false));
        assert!(!is_proposed_plan(&message("no block"), true));
        let item = Item {
            body: ItemBody::Plan {
                entries: Vec::new(),
                markdown: Some("# Plan".into()),
                explanation: None,
            },
            ..message("")
        };
        assert!(
            is_proposed_plan(&item, false),
            "a plan item is one in any turn"
        );
    }

    fn active_turn(provenance: Provenance) -> ActiveTurn {
        ActiveTurn {
            id: TurnId::new(),
            started_at: Timestamp(17),
            provenance,
            delegations: 0,
            ingest_captured: false,
            model: Some(CompactString::from("model-at-start")),
            effort: None,
            speed: fleet_core::SessionSpeed::Normal,
        }
    }

    #[test]
    fn ingest_capture_requires_matching_human_turn_and_happens_once() {
        let mut turn = active_turn(Provenance::Human);
        turn.delegations = 4;
        let id = turn.id;

        assert_eq!(
            turn.begin_ingest_capture(TurnId::new()),
            None,
            "a different turn must not be captured"
        );
        assert_eq!(
            turn.begin_ingest_capture(id),
            Some(IngestCapture {
                started_at: Timestamp(17),
                delegations: 4,
                model: Some(CompactString::from("model-at-start")),
            })
        );
        assert_eq!(turn.begin_ingest_capture(id), None);

        let mut agent = active_turn(Provenance::Agent {
            from: SessionId::new(),
        });
        let agent_id = agent.id;
        assert_eq!(agent.begin_ingest_capture(agent_id), None);
    }

    #[test]
    fn delegations_count_on_their_own_turn_or_the_running_one() {
        let mut turn = active_turn(Provenance::Human);
        let id = turn.id;
        turn.note_delegation(Some(TurnId::new()));
        assert_eq!(turn.delegations, 0, "another turn's delegation");
        turn.note_delegation(Some(id));
        assert_eq!(turn.delegations, 1);
        // The per-session HTTP route has no turn id.
        turn.note_delegation(None);
        assert_eq!(turn.delegations, 2);
    }

    #[test]
    fn restart_required_reopens_when_allowed_and_conflicts_otherwise() {
        const REASON: &str = "Restart the session to replace retired plugin links.";
        assert!(matches!(
            resolve_restart_required(true, REASON),
            CallError::Reopen
        ));
        match resolve_restart_required(false, REASON) {
            CallError::Rejected(err) => {
                assert_eq!(err.code, fleet_protocol::ErrorCode::Conflict);
                assert_eq!(err.message, REASON);
            }
            other => panic!("expected Conflict refusal, got {other:?}"),
        }
    }
}
