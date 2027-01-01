//! Session manager: session actors, admission control, parking, persistence.
//!
//! # Shape
//!
//! Only *live* sessions cost anything. A live session is one actor task (see
//! [`actor`]) that owns the harness handle and its event stream, plus a small
//! shared [`index::Live`] record. A `Parked`, `Stopped` or `Failed` session
//! has no task and no index entry: its row in the store is the truth, and
//! `send_turn` resumes it transparently.
//!
//! | module | role |
//! |---|---|
//! | `actor` | per-session event loop, state machine, persistence order |
//! | `index` | live-session index, worktree-hold registry, eviction claims, victim scans |
//! | `env` | shared state, counters, admission permits and worktree holds (RAII) |
//! | `admission` | waiting for a live/starting permit, the reclaimer (LRU eviction) |
//! | `pool` | the live-session pool: people first, then queued delegates (FIFO), resizable live |
//! | `open` | persist `Starting` → open harness → spawn actor (detached) |
//! | `create`, `ops`, `read` | the request handlers |
//! | `recovery`, `lifecycle` | restart recovery, idle parking, shutdown |
//! | `resume` | `resume_session`: bringing a `stopped` session back (idle), or its descendants as `parked` |
//! | `fork` | `fork_session`: a new session on a native fork of a settled session's conversation |
//! | `endpoint` | which endpoint profile a session uses (explicit, harness default, none) |
//! | `hooks` | what the delegation broker observes and shapes (tools, turn/session ends) |
//! | `plugins` | per-session plugin selections: materialized at open, settled at the next turn boundary |
//!
//! # Guarantees
//!
//! - Nothing on a per-event path is O(sessions): actors never touch the
//!   index; scans (eviction victim, idle parking) are O(live) and run only at
//!   admission pressure or every few seconds.
//! - Memory per idle live session: the actor task, one [`index::Live`] with
//!   the session row, two small channels. Nothing grows with transcript size.
//! - Every queue is bounded: command channels (16), the harness sink
//!   (adapter-defined, 1024), the store write queue, the bus lanes.
//! - No lock is held across an `.await`.
//! - A session in a worktree holds a lease on it (see `env::Hold`) from
//!   *before* it resolves the cwd or waits for admission until its harness is
//!   gone, so a removal can neither slip in while the session queues or opens
//!   nor pull the checkout from under a live harness. A forced removal
//!   cancels queued sessions and stops opening and live ones.
//! - Per session, store writes keep the order they were issued in (one FIFO
//!   writer); the transitions to `Idle`/terminal states commit before the
//!   events announcing them are published, so a subscriber that has seen
//!   `TurnEnded` can read that turn's transcript.
//! - `seq` of session events is per-session monotonic; it starts at the
//!   wall-clock microsecond count whenever an actor starts (not persisted).

mod acp;
mod actor;
mod admission;
#[cfg(test)]
mod authority_tests;
mod checkpoint;
mod choice;
mod commands;
mod compact;
pub(crate) use compact::TRANSCRIPT_GAP_NOTICE;
use fleet_store::kv::transcript_gap;
mod create;
pub(crate) use create::ChildLaunch;
mod endpoint;
pub(crate) use endpoint::{DelegateRouteChoice, INHERITED_NATIVE_ENDPOINT};
mod env;
#[cfg(feature = "test-support")]
pub(crate) use env::TestPause;
#[cfg(test)]
mod first_turn_reopen_tests;
pub mod focus;
mod fork;
mod handoff;
pub use handoff::may_force;
mod hooks;
pub(crate) const EXPIRED_WAIT_REFUSAL: &str = "the wait expired; start a new delegate";
#[cfg(test)]
mod implement_restart_tests;
mod index;
pub(crate) use index::Generation as ActorLife;
mod interrupted;
mod jobs;
pub use jobs::BackgroundCommand;
mod lifecycle;
pub(crate) use lifecycle::SHUTDOWN_LIMIT;
mod open;
mod ops;
mod order;
mod pending;
mod plugins;
mod pool;
mod programs;
mod prompt_marks;
pub use compact::CompactRequest;
pub use pool::QueuePlace;
mod read;
mod recovery;
pub(crate) mod repair;
mod replay;
mod resume;
pub(crate) use resume::earlier_turn_message;
mod settings;
mod source_use;
mod tabs;
mod tree;
use tree::Compared;
mod turn_signal;
mod usage;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use compact_str::CompactString;
use fleet_core::commands::SessionCommands;
use fleet_core::event::{Decision, Item, Provenance, TurnInput};
use fleet_core::model::{HarnessKind, InterruptionCause, PermissionMode, Session, SessionState};
use fleet_core::plugins::SessionPluginsInfo;
use fleet_core::{
    Change, ItemId, ProjectId, RequestId, ScheduledSendId, SessionId, Timestamp, TurnId, WorktreeId,
};
use fleet_protocol::page::{Page, PageRequest};
use fleet_protocol::request::{CreateSession, SessionFilter, StopScope};
use fleet_store::Store;
use fleet_store::broker_delivery::{SendBinding, WaitExpiryState, wait_expiry_state};
use tokio::time::Instant;

use crate::credentials::{ToolBusy, ToolRetry};
use crate::ctx::{Caller, HoldPolicy, OpenOrigin, RequestCtx};
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::kernel::{Deps, DriverRegistry};
use crate::plugins::SelectionChange;
use crate::reach::{CallerAuthority, Reach};
use crate::worktrees::WorktreeService;
use actor::{CallError, CloseCmd, Command, ReportSteerCmd, SteerCmd};
pub(crate) use actor::{REPORT_STEER_BUDGET, ReportSteer, ReportSteerOutcome};
use env::Env;
pub(crate) use hooks::{Answer, OwnedEnd};
pub use hooks::{
    OpenGrant, PreparedTurn, Reopen, ReopenId, SessionEnd, SessionHooks, SharedHooks, TurnClaim,
    TurnEnd, TurnEndSource, TurnFrom, TurnRider, UsageLimitHit,
};
pub(crate) use index::Generation as MailActor;
use open::OpenRequest;
pub use read::{OpenSnapshot, SessionDetail};
use tabs::RowPatch;
pub(crate) use turn_signal::clip_model;
pub use turn_signal::{
    EndedTurn, INGEST_CLAUDE_ACP_ID, INGEST_CODEX_ACP_ID, IngestProvider, IngestStatus, IngestTap,
    TurnSignalTap,
};

pub(crate) type ModelEffort = (Option<CompactString>, Option<CompactString>);
pub(crate) type OwnedSend = (SendBinding, Arc<crate::worktrees::ledger::KeyGuard>);
/// The sender of a message, with its key if it has one. It waits for the answer of the start and
/// gets a text back that the agent never got. A start without it reads the end of its turn.
#[derive(Clone)]
pub(crate) struct Waits(pub(crate) Option<OwnedSend>);

tokio::task_local! {
    pub(crate) static STOP_ACCEPTED: (Instant, Arc<std::sync::atomic::AtomicBool>);
}
type SettingsCapture = Arc<FollowupSettings>;
type RetryRoute = (Option<u64>, Option<CompactString>);

#[derive(Debug, Default, PartialEq, Eq)]
struct FollowupSettings {
    pair: std::sync::OnceLock<ModelEffort>,
    broker_effort: Option<CompactString>,
}

#[cfg(test)]
pub(crate) static BEFORE_ORDINARY_SEND: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

#[cfg(test)]
pub(crate) static BEFORE_RESEND: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

#[cfg(test)]
pub(crate) static BEFORE_RESTORE_APPLY: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

/// In the actor: the answer has left its queue and is not compared yet.
#[cfg(test)]
pub(crate) static BEFORE_ANSWER_CHECK: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

#[cfg(test)]
pub(crate) static BEFORE_EDIT_REPLY: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

#[cfg(test)]
pub(crate) static BEFORE_FENCE_WRITE: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

#[cfg(test)]
pub(crate) static FAIL_INPUT_OWNER_READ: std::sync::LazyLock<crate::test_gate::FailOnce> =
    std::sync::LazyLock::new(crate::test_gate::FailOnce::default);

#[cfg(test)]
pub(crate) static FAIL_WAIT_EXPIRY_READ: std::sync::LazyLock<crate::test_gate::FailOnce> =
    std::sync::LazyLock::new(crate::test_gate::FailOnce::default);

pub(crate) async fn check_wait_expiry(store: &Store, id: SessionId) -> ServiceResult<()> {
    let read = store.read(move |conn| wait_expiry_state(conn, id));
    #[cfg(test)]
    let read = async {
        if FAIL_WAIT_EXPIRY_READ.take(id) {
            return Err(fleet_store::StoreError::Closed);
        }
        read.await
    };
    match tokio::time::timeout(std::time::Duration::from_secs(5), read).await {
        Ok(Ok(WaitExpiryState::Clear)) => Ok(()),
        Ok(Ok(WaitExpiryState::Marked)) => Err(ServiceError::unavailable(
            "Retry this delegate after settlement.",
        )),
        Ok(Ok(WaitExpiryState::Legacy)) => Err(ServiceError::conflict(EXPIRED_WAIT_REFUSAL)),
        _ => Err(ServiceError::unavailable(
            "could not check whether the wait expired. Retry the request.",
        )),
    }
    .map_err(|error| error.unsent(UnsentCause::WaitExpiryCheck))
}

/// Counters for status reporting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionCounters {
    /// All sessions known.
    pub total: u64,
    /// Sessions holding a live harness.
    pub live: u64,
    /// Sessions with a turn in flight.
    pub running: u64,
}

/// Finer-grained counters, for tests and `fleet status --metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionStats {
    /// Same as [`SessionCounters`].
    pub counters: SessionCounters,
    /// Highest number of simultaneously live (or starting) sessions seen.
    pub peak_live: u64,
    /// Idle sessions parked to make room for another.
    pub evictions: u64,
    /// Idle sessions parked by the idle-parking task.
    pub idle_parks: u64,
    /// Parked sessions resumed by a turn.
    pub resumes: u64,
    /// Turns that have ended (any outcome).
    pub turns_ended: u64,
    /// Item upserts the actors received from harnesses (each is published
    /// to subscribers immediately).
    pub item_upserts: u64,
    /// Naming-only turn writes that failed and were kept for a retry.
    pub turn_name_failures: u64,
    /// Item rows the actors sent to the store. With coalescing this is far
    /// below `item_upserts`; `item_writes / distinct items` is the write
    /// amplification, and `item_upserts / item_writes` the coalescing ratio.
    pub item_writes: u64,
    /// Coalescing flushes (batches of item rows) the actors issued.
    pub item_flushes: u64,
    /// Timed item flushes postponed because the store's write queue was
    /// nearly full (the actors keep streaming instead of waiting).
    pub item_flush_deferrals: u64,
    /// Large tool outputs moved into content-addressed blobs.
    pub blobs_written: u64,
    /// Gateway routes registered since the daemon started (one per routed
    /// session open).
    pub routes_registered: u64,
    /// Gateway routes live now (sessions whose harness is routed through the
    /// loopback gateway).
    pub routes_active: u64,
    /// Requests served by the live routes.
    pub route_requests: u64,
}

/// What a delegate session is created with beyond the request: its
/// pre-allocated id and project.
#[derive(Debug, Clone, Copy, Default)]
pub struct ChildSpec {
    /// The id to create the session under. The delegation broker allocates it
    /// when it accepts a delegation (a queued delegation has an id before its
    /// session exists). `None` = a fresh id.
    pub id: Option<SessionId>,
    /// Project of a delegate that runs in a plain cwd (no worktree), so it
    /// stays in its parent's project.
    pub project: Option<ProjectId>,
    /// For a delegate that runs in a plain cwd: the fleet checkout that cwd
    /// had to be in when the delegation was accepted. A queued delegate
    /// starts later; if the checkout belongs to another row by then (a later
    /// task reused it), the launch is refused instead of running the old
    /// task's prompt on the new task's branch.
    pub expect_checkout: Option<ExpectedCheckout>,
}

/// The fleet-owned worktree a cwd must still be held by at admission
/// (`None` inside: no fleet checkout at all). See
/// [`ChildSpec::expect_checkout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpectedCheckout(pub Option<fleet_core::WorktreeId>);

/// What a session is doing, as [`SessionManager::activity`] reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activity {
    /// Idle and live, or cold (a send resumes it).
    Free,
    /// Starting, resuming or closing: nothing can be sent to it yet.
    Settling,
    /// Running a turn or waiting on an approval: only a steer goes in.
    Busy,
}

/// How long a firing scheduled send itself waits for a session that turned
/// busy, or started resuming, after the scheduler saw it free (a race window;
/// the scheduler waits out longer ones without holding a delivery slot, see
/// [`SessionManager::activity`]).
pub const SCHEDULED_RACE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

pub(crate) const USAGE_STOP_SUPERSEDED: &str = "the usage-limit stop changed or was cleared";

#[derive(Clone, Copy)]
pub(crate) struct UsageStopGuard {
    pub(crate) schedule: ScheduledSendId,
    pub(crate) stop_at: Timestamp,
}

impl UsageStopGuard {
    fn check(self, row: &Session) -> ServiceResult<()> {
        if row.interrupted.as_ref().is_some_and(|stop| {
            stop.cause == InterruptionCause::UsageLimit && stop.at == self.stop_at
        }) {
            return Ok(());
        }
        tracing::debug!(schedule = %self.schedule, session = %row.id, "usage-limit retry superseded");
        Err(crate::error::ServiceError::conflict(USAGE_STOP_SUPERSEDED)
            .unsent(crate::error::UnsentCause::Superseded))
    }
}

/// Owns every session.
#[derive(Debug)]
pub struct SessionManager {
    env: Arc<Env>,
}

impl SessionManager {
    pub(crate) fn attachment_store(&self) -> &crate::attachments::Attachments {
        &self.env.attachments
    }

    pub(crate) fn check_open_origin(
        &self,
        harness: &fleet_core::model::HarnessRef,
        origin: OpenOrigin,
    ) -> ServiceResult<()> {
        self.env.check_harness_launch(harness, origin)
    }

    pub(crate) async fn post_notice(
        &self,
        id: SessionId,
        notice: fleet_core::event::Notice,
    ) -> ServiceResult<()> {
        self.env.post_notice(id, notice).await
    }

    /// Creates the manager.
    #[must_use]
    pub fn new(deps: Deps, drivers: DriverRegistry, worktrees: Arc<WorktreeService>) -> Self {
        Self {
            env: Env::new(deps, drivers, worktrees),
        }
    }

    /// Returns a shared handle for installing the best-effort human turn tap.
    #[must_use]
    pub fn turn_signal_tap(&self) -> TurnSignalTap {
        self.env.turn_signal_tap.clone()
    }

    /// Returns a shared handle for installing the best-effort completed-turn tap.
    #[must_use]
    pub fn ingest_tap(&self) -> IngestTap {
        self.env.ingest_tap.clone()
    }

    /// Recovers after a restart (live rows → `Parked` or `Failed`).
    pub(crate) async fn recover(&self, previous_children_gone: Option<bool>) -> ServiceResult<()> {
        let recovered = self.env.recover(previous_children_gone).await?;
        if recovered > 0 {
            tracing::info!(
                recovered,
                "recovered sessions left live by the previous daemon"
            );
        }
        Ok(())
    }

    /// Only for a caller with proof that every process of the earlier run is gone.
    pub(crate) async fn reconcile_restart_dispatches(&self) -> ServiceResult<()> {
        // First, because the other step can wake a conversation. An error of one
        // does not hold back the other.
        let settled = self.env.settle_earlier_acp().await;
        self.env.reconcile_restart_dispatches().await?;
        settled
    }

    pub(crate) fn start_idle_parker(&self) {
        lifecycle::spawn_idle_parker(&self.env);
        self.env.start_acp_recovery();
    }

    pub(crate) async fn wait_for_worktrees(&self) -> ServiceResult<()> {
        self.env.worktrees.wait_ready().await
    }

    pub(crate) fn worktrees(&self) -> &Arc<WorktreeService> {
        &self.env.worktrees
    }

    /// Lists sessions.
    pub async fn list(
        &self,
        filter: SessionFilter,
        page: PageRequest,
    ) -> ServiceResult<Page<Session>> {
        self.env.list_sessions(filter, page).await
    }

    /// Fetches one session.
    pub async fn get(&self, id: SessionId) -> ServiceResult<Session> {
        self.env.get_session(id).await
    }

    pub(crate) async fn repair_acp_binding(&self, id: SessionId) -> ServiceResult<Session> {
        self.env.repair_acp_binding(id).await
    }

    pub(crate) async fn acp_fences(
        &self,
        after: Option<fleet_core::OperationId>,
    ) -> ServiceResult<fleet_protocol::response::AcpFencePage> {
        self.env.acp_fences(after).await
    }

    pub(crate) async fn retry_acp_fence(
        &self,
        attempt: fleet_core::OperationId,
    ) -> ServiceResult<()> {
        self.env.retry_acp_fence(attempt).await
    }

    #[cfg(feature = "test-support")]
    pub fn acp_retry_intent_committed_pause(&self) -> &env::TestPause {
        &acp::ACP_RETRY_INTENT_COMMITTED
    }

    #[cfg(feature = "test-support")]
    pub fn acp_recovery_pause(&self) -> &env::TestPause {
        &acp::ACP_RECOVERY_PAUSE
    }

    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn acp_close_waiters(&self, id: SessionId) -> Option<usize> {
        let live = self.env.index.live(id)?;
        live.acp_close
            .lock()
            .as_ref()
            .map(|close| close.result.receiver_count())
    }

    /// Run the same sweep used by the lifecycle supervisor without its timer.
    #[cfg(feature = "test-support")]
    pub async fn sweep_abandoned_acp_for_test(&self) {
        self.env
            .sweep_abandoned_acp(&mut acp::SweepCursor::default())
            .await;
    }

    pub(crate) fn acp_binding_released(&self) {
        self.env.acp_recovery.notify_one();
    }

    pub(crate) async fn get_optional(&self, id: SessionId) -> ServiceResult<Option<Session>> {
        self.env.get_optional_session(id).await
    }

    /// Fetches one session with its pending approvals and capabilities (empty
    /// and `None` unless it is live).
    pub async fn detail(&self, id: SessionId) -> ServiceResult<SessionDetail> {
        self.env.session_detail(id).await
    }

    pub(crate) fn has_park_blocking_command(&self, id: SessionId) -> bool {
        self.env.jobs.blocking_job(id).is_some()
    }

    /// Durable native consumption, independent of actor lifetime.
    pub async fn usage(
        &self,
        id: SessionId,
        page: PageRequest,
    ) -> ServiceResult<fleet_protocol::SessionUsage> {
        self.env.session_usage(id, page).await
    }

    /// A session's plugin selection and whether its harness has caught up.
    pub async fn plugins(&self, id: SessionId) -> ServiceResult<SessionPluginsInfo> {
        self.env.plugins_info(id).await
    }

    /// A session's skills and commands (what its composer's `/` menu lists):
    /// the harness's own list with the plugin selection laid over it.
    pub async fn commands(&self, id: SessionId) -> ServiceResult<SessionCommands> {
        self.env.session_commands(id).await
    }

    /// Changes a session's plugin selection. The harness is switched right
    /// before the next turn starts, never while one runs.
    pub async fn change_plugins(
        &self,
        id: SessionId,
        change: SelectionChange,
    ) -> ServiceResult<SessionPluginsInfo> {
        self.env
            .change_plugins(id, change, OpenOrigin::Internal)
            .await
    }

    pub(crate) async fn change_plugins_from(
        &self,
        id: SessionId,
        change: SelectionChange,
        caller: &Caller,
    ) -> ServiceResult<SessionPluginsInfo> {
        self.env
            .change_plugins(id, change, caller.open_origin())
            .await
    }

    /// Re-announces the selections of `sessions` after a catalog change
    /// (a plugin was replaced or removed) bumped their generation.
    pub async fn plugins_catalog_changed(&self, sessions: Vec<SessionId>) {
        self.env.plugins_catalog_changed(sessions).await;
    }

    /// Creates a session (and starts its first turn if `initial_prompt`).
    ///
    /// Waits for admission up to `ctx.meta.deadline_ms` (30 s by default),
    /// ahead of any queued delegate, while the least-recently-active idle
    /// session is parked if the live limit is reached; `ResourceExhausted` if
    /// no room is made in time. With `ctx.queue` (the broker's delegates) it
    /// waits in the delegates' queue instead, without a deadline.
    pub async fn create(&self, ctx: &RequestCtx, req: CreateSession) -> ServiceResult<Session> {
        let req = (req, create::ChoiceSource::Requested);
        self.env.create_session(ctx, req).await
    }

    /// Creates a session after checking its resolved permission mode against
    /// the caller's floor. The mode is checked before idempotency writes.
    pub async fn create_with_authority(
        &self,
        ctx: &RequestCtx,
        req: CreateSession,
        authority: &CallerAuthority,
    ) -> ServiceResult<Session> {
        self.env
            .create_session_with_authority(
                ctx,
                req,
                create::CreateAuthority::Fixed(authority),
                None,
                "create_session",
            )
            .await
            .map(|receipt| receipt.session)
    }

    pub(crate) async fn create_with_authority_for_method(
        &self,
        ctx: &RequestCtx,
        req: CreateSession,
        reach: &Arc<Reach>,
        create_id: Option<SessionId>,
        method: &'static str,
    ) -> ServiceResult<fleet_protocol::response::SessionCreateReceipt> {
        self.env
            .create_session_with_authority(
                ctx,
                req,
                create::CreateAuthority::Current(reach),
                create_id,
                method,
            )
            .await
    }

    /// Creates a *child* of `parent` (a delegated subagent): same as
    /// [`SessionManager::create`] but the new session hangs under `parent` in
    /// the delegation tree (`parent`, `root` and `depth` are set; it is never
    /// a tab). This is the building block of the delegation broker (5.1) and
    /// what tests use to build trees. Refused past
    /// `Limits::max_delegation_depth`.
    pub async fn create_child(
        &self,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
    ) -> ServiceResult<Session> {
        self.env.create_child(ctx, parent, req).await
    }

    /// [`SessionManager::create_child`] for the delegation broker: the child
    /// is created under `spec.id`, its initial prompt is attributed to
    /// `parent` (`Provenance::Agent`), and if that prompt cannot be started
    /// the child is stopped and the error returned (a delegate without a
    /// task would never report).
    pub async fn create_child_with(
        &self,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
        spec: ChildSpec,
    ) -> ServiceResult<Session> {
        self.env.create_child_with(ctx, parent, req, spec).await
    }

    /// See `Env::barrier_gate`.
    #[cfg(test)]
    pub(crate) fn barrier_gate(&self) -> &crate::test_gate::Gate {
        &self.env.barrier_gate
    }

    #[cfg(test)]
    pub(crate) fn before_settings_edit(&self) -> &crate::test_gate::Gate {
        &self.env.before_settings_edit
    }

    /// Drops every kept implement attempt outcome, as the pruning timer does
    /// once they are old.
    #[cfg(test)]
    pub(crate) fn forget_attempts(&self) {
        self.env.implement_attempts.lock().clear();
    }

    /// See `Env::answered_gate`.
    #[cfg(test)]
    pub(crate) fn answered_gate(&self) -> &crate::test_gate::Gate {
        &self.env.answered_gate
    }

    /// See `Env::implement_gate`.
    #[cfg(test)]
    pub(crate) fn implement_gate(&self) -> &crate::test_gate::Gate {
        &self.env.implement_gate
    }

    /// See `Env::implement_claim_gate`.
    #[cfg(test)]
    pub(crate) fn implement_claim_gate(&self) -> &crate::test_gate::Gate {
        &self.env.implement_claim_gate
    }

    /// See `Env::respond_gate`.
    #[cfg(test)]
    pub(crate) fn respond_gate(&self) -> &crate::test_gate::Gate {
        &self.env.respond_gate
    }

    /// See `Env::record_gate`.
    #[cfg(test)]
    pub(crate) fn record_gate(&self) -> &crate::test_gate::Gate {
        &self.env.record_gate
    }

    /// See `Env::fail_park`.
    #[cfg(test)]
    pub(crate) fn fail_park(&self) -> &crate::test_gate::FailOnce {
        &self.env.fail_park
    }

    /// See `Env::fail_claim`.
    #[cfg(test)]
    pub(crate) fn fail_claim(&self) -> &crate::test_gate::FailOnce {
        &self.env.fail_claim
    }

    /// See `Env::implement_open_gate`.
    #[cfg(test)]
    pub(crate) fn implement_open_gate(&self) -> &crate::test_gate::Gate {
        &self.env.implement_open_gate
    }

    /// See `Env::reopen_first_turn`.
    #[cfg(test)]
    pub(crate) fn reopen_first_turn(&self) -> &crate::test_gate::FailOnce {
        &self.env.reopen_first_turn
    }

    #[cfg(test)]
    pub(crate) fn mailbox_closed_gate(&self) -> &crate::test_gate::Gate {
        &self.env.after_actor_mailbox_close
    }

    /// See `Env::reopen_gate`.
    #[cfg(test)]
    pub(crate) fn reopen_gate(&self) -> &crate::test_gate::Gate {
        &self.env.reopen_gate
    }

    /// Stops every session actor at once, as a crash does: each task is
    /// cancelled where it waits, with nothing flushed or closed, and is gone
    /// when this returns.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn halt_actors(&self) {
        let tasks = std::mem::take(&mut *self.env.actor_tasks.lock());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    /// See `Env::in_place_claim_gate`.
    #[cfg(test)]
    pub(crate) fn in_place_claim_gate(&self) -> &crate::test_gate::Gate {
        &self.env.in_place_claim_gate
    }

    /// See `Env::fail_settle_claim`.
    #[cfg(test)]
    pub(crate) fn fail_settle_claim(&self) -> &crate::test_gate::FailOnce {
        &self.env.fail_settle_claim
    }

    /// See `Env::drop_queued_writes`.
    #[cfg(test)]
    pub(crate) fn drop_queued_writes(&self) -> &crate::test_gate::Switch {
        &self.env.drop_queued_writes
    }

    /// See `Env::fail_implement_open`.
    #[cfg(test)]
    pub(crate) fn fail_implement_open(&self) -> &crate::test_gate::FailOnce {
        &self.env.fail_implement_open
    }

    /// See `Env::panic_implement_open`.
    #[cfg(test)]
    pub(crate) fn panic_implement_open(&self) -> &crate::test_gate::FailOnce {
        &self.env.panic_implement_open
    }

    /// Creates a delegate whose initial prompt is checked after admission and opening.
    pub(crate) async fn create_child_with_guard(
        &self,
        ctx: &RequestCtx,
        parent: SessionId,
        req: CreateSession,
        spec: ChildSpec,
        launch: ChildLaunch,
    ) -> ServiceResult<Session> {
        self.env
            .create_child_with_guard(ctx, parent, req, spec, launch)
            .await
    }

    /// See `Env::open_gate`.
    #[cfg(test)]
    pub(crate) fn open_gate(&self) -> &crate::test_gate::Gate {
        &self.env.open_gate
    }

    #[cfg(test)]
    pub(crate) fn before_first_turn_dispatch(&self) -> &crate::test_gate::Gate {
        &self.env.before_first_turn_dispatch
    }

    #[cfg(test)]
    pub(crate) fn before_owned_input_commit(&self) -> &crate::test_gate::Gate {
        &self.env.before_owned_input_commit
    }

    #[cfg(test)]
    pub(crate) fn mark_managed_stdio_exit_unconfirmed(&self, session: SessionId) {
        self.env.unconfirmed_managed_stdio.lock().insert(session);
    }

    #[cfg(test)]
    pub(crate) fn cancel_worktree_holds(&self, worktree: fleet_core::WorktreeId) -> usize {
        self.env.index.cancel_holds_in(worktree)
    }

    /// See `Env::starting_gate`.
    #[cfg(test)]
    pub(crate) fn starting_gate(&self) -> &crate::test_gate::Gate {
        &self.env.starting_gate
    }

    /// Registers the hooks the delegation broker observes sessions through.
    /// Call once, before the first session is created; later calls are
    /// ignored.
    pub fn set_hooks(&self, hooks: SharedHooks) {
        if self.env.hooks.set(hooks).is_err() {
            tracing::warn!("session hooks were already registered; ignoring the new ones");
        }
    }

    pub(crate) fn attach_scheduled(&self, scheduled: &Arc<crate::scheduled::ScheduledSendService>) {
        if self.env.scheduled.set(Arc::downgrade(scheduled)).is_err() {
            tracing::warn!("a scheduled send service was already attached");
        }
    }

    /// Announces `child` on `parent`'s event stream (`ChildLinked`), in the
    /// parent's own event order. A parent without an actor (parked, stopped)
    /// is skipped: the delegation record carries the link.
    pub async fn link_child(&self, parent: SessionId, child: SessionId) {
        if let Some(live) = self.env.index.live(parent) {
            let _ = live.call_nowait(Command::LinkChild { child }).await;
        }
    }

    /// Whether the running agent of `id` can send focused responses;
    /// `None` when it has no running agent.
    #[must_use]
    pub fn fleet_tools(&self, id: SessionId) -> Option<bool> {
        self.env.index.live(id).map(|live| live.fleet_tools)
    }

    pub(crate) async fn tool_caller(
        &self,
        caller: &Caller,
        generation: Option<u64>,
    ) -> ServiceResult<Session> {
        let mut retry = ToolRetry::default();
        std::future::poll_fn(|cx| {
            retry.poll(cx, ServiceError::run_tool_unauthorized, |retry, _| {
                self.with_tool_caller(retry, caller, generation, Session::clone)
            })
        })
        .await
    }

    // The callback runs under the live index, session row, and credential guards.
    pub(crate) fn with_tool_caller<T>(
        &self,
        retry: &mut ToolRetry,
        caller: &Caller,
        generation: Option<u64>,
        use_caller: impl FnOnce(&Session) -> T,
    ) -> Result<Option<T>, ToolBusy> {
        let (Some(&id), Some(generation)) = (caller.session(), generation) else {
            return Ok(None);
        };
        let credentials = &self.env.deps.credentials;
        credentials.with_tool_probe(retry, caller, generation, |probed| {
            self.env.index.try_with_live(id, |live| {
                if !live.tool_grant || live.credential_generation != Some(generation) {
                    return Ok(None);
                }
                live.try_with_shown_row(|session| {
                    if !session.state.is_live() {
                        return Ok(None);
                    }
                    probed.try_with_authority(false, || Some(use_caller(session)))
                })
            })
        })
    }

    #[cfg(all(test, feature = "ext-host"))]
    pub(crate) fn set_test_modes(&self, id: SessionId, modes: (PermissionMode, PermissionMode)) {
        if let Some(live) = self.env.index.live(id) {
            let mut row = live.row.lock();
            row.permission_mode = modes.0;
            row.authorized_mode = Some(modes.1);
        }
    }

    #[cfg(all(test, feature = "ext-host"))]
    pub(crate) fn unpinned(&self, id: SessionId) -> Option<tokio_util::sync::CancellationToken> {
        Some(self.env.index.live(id)?.plugins.lease.released.clone())
    }

    #[cfg(test)]
    pub(crate) fn hold_tool_row_for_test(&self, id: SessionId, held: impl FnOnce()) {
        let live = self.env.index.live(id).unwrap();
        let _row = live.row.lock();
        held();
    }

    #[cfg(test)]
    pub(crate) fn check_tool_locks_free(&self, id: SessionId) {
        self.env.index.check_tool_locks_free(id);
    }

    #[cfg(any(test, all(unix, feature = "test-support")))]
    pub(crate) fn run_tool_generation(&self, id: SessionId) -> Option<u64> {
        let live = self.env.index.live(id)?;
        live.credential_generation
    }

    /// Writes the agent's focused response `text` into `id`'s transcript, in
    /// its current turn, through the session's item path; the item's id.
    /// `Unsupported` when `id` has no live agent to answer for.
    pub async fn write_focused_response(&self, id: SessionId, text: &str) -> ServiceResult<ItemId> {
        let Some(live) = self.env.index.live(id) else {
            return Err(crate::ServiceError::unsupported(format!(
                "session {id} has no running agent"
            )));
        };
        live.call(|reply| Command::FocusedResponse {
            text: text.into(),
            reply,
        })
        .await
        .map_err(|error| match error {
            CallError::Rejected(error) | CallError::Busy(error) => error,
            CallError::Gone | CallError::Reopen => {
                crate::ServiceError::unsupported(format!("session {id} has no running agent"))
            }
        })
    }

    /// Notes a broker-accepted delegation in the originating active turn.
    /// The actor counts it only when `turn` still matches its active turn.
    pub async fn note_delegation(&self, parent: SessionId, turn: Option<TurnId>) {
        if let Some(live) = self.env.index.live(parent) {
            let _ = live.call_nowait(Command::NoteDelegation { turn }).await;
        }
    }

    /// What [`Self::set_active_delegates`] set for the live session `id`.
    #[cfg(test)]
    pub(crate) fn active_delegates(&self, id: SessionId) -> Option<u32> {
        let live = self.env.index.live(id)?;
        Some(live.delegates.load(Ordering::Relaxed))
    }

    /// Tells the live session `id` how many of its delegates are still
    /// active; above zero it is not evicted or idle-parked. No-op for a
    /// session without an actor (its next open asks the hooks again).
    pub fn set_active_delegates(&self, id: SessionId, active: u32) {
        if let Some(live) = self.env.index.live(id) {
            let was = live.delegates.swap(active, Ordering::Relaxed);
            if was > 0 && active == 0 {
                // No longer pinned: possibly an eviction victim again.
                self.env.admission.maybe_victim();
            }
        }
    }

    /// New activity of the live session `id`: the last resort for room waits again.
    pub(crate) fn touch(&self, id: SessionId) {
        if let Some(live) = self.env.index.live(id) {
            let now = fleet_core::Timestamp::now().as_millis();
            live.last_active.store(now, Ordering::Relaxed);
        }
    }

    /// Starts a turn (resuming a parked session first if needed; a stopped
    /// session that can resume is reopened by a message from a person).
    ///
    /// One turn runs at a time: `Conflict` while one is in flight. A message
    /// is never queued: the caller steers the running turn (where the harness
    /// can) or tries again when it ended. The turn is attributed to a human;
    /// use [`SessionManager::send_turn_as`] for delegation and automation.
    pub async fn send_turn(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
    ) -> ServiceResult<TurnId> {
        self.send_turn_as(ctx, id, input, Provenance::Human).await
    }

    /// [`SessionManager::send_turn`] with an explicit provenance.
    pub async fn send_turn_as(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
    ) -> ServiceResult<TurnId> {
        self.send_turn_as_guarded(ctx, id, input, provenance, None)
            .await
    }

    pub(crate) async fn send_claimed_turn(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        claim: Box<dyn TurnClaim>,
    ) -> (ServiceResult<TurnId>, bool) {
        let delivery = hooks::PendingTurnClaim::new(claim, ctx.cancel.clone());
        let origin = OpenOrigin::from_turn(&ctx.caller, &provenance);
        let sent = self
            .env
            .send_turn_inner(
                id,
                input,
                provenance,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, origin),
                None,
                ops::TurnPlan {
                    delivery: Some(delivery.clone()),
                    ..ops::TurnPlan::default()
                },
            )
            .await
            .map(|(turn, ..)| turn);
        (sent, delivery.may_run())
    }

    /// What `id` is doing right now (a cheap index read): a scheduled send
    /// for a session that is settling, or busy (unless it steers), waits in
    /// line before it takes a delivery slot.
    #[must_use]
    pub fn activity(&self, id: SessionId) -> Activity {
        match self.env.index.get(id) {
            Some(index::Slot::Opening(claim)) if !claim.notice => Activity::Settling,
            Some(index::Slot::Live(live)) => match live.phase() {
                index::Phase::Starting | index::Phase::Closing => Activity::Settling,
                index::Phase::Busy => Activity::Busy,
                index::Phase::Idle => Activity::Free,
            },
            _ => Activity::Free,
        }
    }

    /// Wire send: checks its predicate and copies attachments under session
    /// ownership. `guard`, when present, is re-evaluated immediately before
    /// each start attempt.
    /// [`SessionManager::send_turn_as`] with a guard the send path checks
    /// again at every wait point, last right before the harness (see
    /// [`crate::reach::SendGuard`]).
    pub async fn send_turn_as_guarded(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<TurnId> {
        let send = Some(Waits(None));
        self.send_turn_with_dispatch_fence(ctx, id, input, provenance, guard, None, false, send)
            .await
            .map(|(turn, _)| turn)
    }

    #[expect(clippy::too_many_arguments, reason = "guard, fence and explicit flag")]
    pub(crate) async fn send_turn_with_dispatch_fence(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        guard: Option<crate::reach::SendGuard>,
        dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
        explicit: bool,
        send: Option<Waits>,
    ) -> ServiceResult<(TurnId, ActorLife)> {
        let origin = OpenOrigin::from_turn(&ctx.caller, &provenance);
        self.env
            .send_turn_inner(
                id,
                input,
                provenance,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, origin),
                None,
                ops::TurnPlan {
                    guard,
                    send,
                    dispatch_fence,
                    explicit,
                    interactive_person: matches!(ctx.caller, crate::ctx::Caller::Person),
                    ..ops::TurnPlan::default()
                },
            )
            .await
            .map(|(turn, _, life)| (turn, life))
    }

    pub(crate) async fn send_checked(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        guard: crate::reach::SendGuard,
        check: crate::reach::CommitCheck,
        send: Option<OwnedSend>,
    ) -> ServiceResult<TurnId> {
        let options = send
            .as_ref()
            .filter(|(binding, _)| binding.hosted)
            .map(|_| fleet_protocol::request::SendOptions {
                if_state: Some(vec![fleet_protocol::SessionStateKind::Idle]),
                steer: false,
            });
        let provenance = ctx.caller.provenance();
        let origin = OpenOrigin::from_turn(&ctx.caller, &provenance);
        let plan = ops::TurnPlan {
            guard: Some(guard),
            commit_check: Some(check),
            send: Some(Waits(send)),
            ..ops::TurnPlan::default()
        };
        let wait = create::wait_of(ctx);
        let request = OpenRequest::new(&wait, &ctx.cancel, origin);
        self.env
            .send_turn_inner(id, input, provenance, request, options.as_ref(), plan)
            .await
            .map(|(turn, _, _)| turn)
    }

    pub(crate) fn restart_turns(&self) -> &interrupted::RestartTurns {
        &self.env.restart_turns
    }

    pub(crate) fn restart_refusal(&self, id: SessionId) -> Option<ServiceError> {
        self.env.restart_refusal(id)
    }

    pub(crate) fn tab_closed(&self, id: SessionId) -> Arc<std::sync::atomic::AtomicBool> {
        self.env.tab_closed(id, false)
    }

    /// Holds the row of `id` until its actor waits for it at a park decision, then runs `act`.
    #[cfg(test)]
    pub(crate) async fn at_park_decision(
        &self,
        id: SessionId,
        act: impl FnOnce() + Send + 'static,
    ) {
        let live = self.env.index.live(id).unwrap();
        let (locked, ready) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _row = live.row.lock();
            locked.send(()).unwrap();
            let start = std::time::Instant::now();
            while !live.provisional.is_locked() {
                assert!(start.elapsed() < std::time::Duration::from_secs(30));
                std::thread::yield_now();
            }
            act();
        });
        ready.await.unwrap();
    }

    #[cfg(test)]
    pub(crate) fn show_replay_row(&self, id: SessionId, row: Option<Box<Session>>) {
        *self.env.index.live(id).unwrap().provisional.lock() = row;
    }

    pub(crate) async fn turn_replay(
        &self,
        id: SessionId,
        turn: TurnId,
    ) -> ServiceResult<fleet_protocol::response::TurnReplay> {
        use fleet_protocol::response::TurnReplay;
        let stored = self.stored_replay(id, turn).await?;
        if matches!(stored, TurnReplay::Ended { .. }) {
            return Ok(stored);
        }
        if let Some(live) = self.env.index.live(id)
            && *live.replay_turn.lock() == Some(turn)
        {
            return Ok(TurnReplay::Running);
        }
        self.env.store().flush().await?;
        self.stored_replay(id, turn).await
    }

    async fn stored_replay(
        &self,
        id: SessionId,
        turn: TurnId,
    ) -> ServiceResult<fleet_protocol::response::TurnReplay> {
        use fleet_protocol::response::TurnReplay;
        let store = self.env.store();
        let record = store
            .read(move |db| fleet_store::turns::get(db, id, turn))
            .await?;
        Ok(match record {
            Some(fleet_store::TurnRecord {
                native_end: Some(fleet_store::NativeTurnEnd::Native { .. }),
                ended_at: Some(_),
                outcome: Some(outcome),
                ..
            }) => TurnReplay::Ended { outcome },
            _ => TurnReplay::EndUnknown,
        })
    }

    pub(crate) async fn slack_status(
        &self,
        row: &Session,
        turn: TurnId,
    ) -> ServiceResult<(&'static str, bool)> {
        use fleet_core::event::TurnOutcome::{Completed, Interrupted};
        let id = row.id;
        let entry = self
            .env
            .store()
            .read(move |db| fleet_store::turns::get(db, id, turn))
            .await?;
        let stored = entry.and_then(|entry| entry.outcome);
        let last = row.last_turn.as_ref().filter(|last| last.turn == turn);
        let state = match stored.as_ref().or(last.map(|last| &last.outcome)) {
            Some(Completed) => "completed",
            Some(Interrupted) => "cancelled",
            Some(_) => "failed",
            None => match row.state {
                SessionState::AwaitingApproval { turn: active } if active == turn => {
                    "waiting_on_user"
                }
                SessionState::Running { turn: active } if active == turn => "running",
                _ => "queued",
            },
        };
        Ok((state, row.state == SessionState::Stopped))
    }

    pub(crate) async fn send_queued_mail(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        guard: crate::reach::SendGuard,
        mail: crate::broker::MailClaimHandle,
    ) -> ServiceResult<(TurnId, ActorLife)> {
        let origin = OpenOrigin::from_turn(&ctx.caller, &provenance);
        self.env
            .send_turn_inner(
                id,
                input,
                provenance,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, origin),
                None,
                ops::TurnPlan {
                    guard: Some(guard),
                    mail: Some(mail),
                    ..ops::TurnPlan::default()
                },
            )
            .await
            .map(|(turn, _, life)| (turn, life))
    }

    pub async fn send_turn_with_options(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        options: fleet_protocol::request::SendOptions,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<TurnId> {
        self.submit_send(ctx, id, input, options, guard, (HoldPolicy::Never, None))
            .await
            .map(|(turn, _)| turn)
    }

    pub(crate) async fn submit_send(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        options: fleet_protocol::request::SendOptions,
        guard: Option<crate::reach::SendGuard>,
        (hold_policy, send): (HoldPolicy, Option<OwnedSend>),
    ) -> ServiceResult<(TurnId, bool)> {
        #[cfg(test)]
        BEFORE_ORDINARY_SEND.pause(id).await;
        options
            .validate()
            .map_err(crate::error::ServiceError::invalid)?;
        // From the caller's class, not always the person: an
        // agent's send, steered or not, settles nothing and wakes no
        // stopped session.
        self.env
            .send_turn_inner(
                id,
                input,
                ctx.caller.provenance(),
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, ctx.caller.open_origin()),
                Some(&options),
                ops::TurnPlan {
                    guard,
                    hold_policy,
                    send: Some(Waits(send)),
                    explicit: true,
                    interactive_person: matches!(ctx.caller, crate::ctx::Caller::Person),
                    ..ops::TurnPlan::default()
                },
            )
            .await
            .map(|(turn, held, _)| (turn, held))
    }

    pub(crate) async fn send_person_continuation(
        &self,
        (ctx, origin): (&RequestCtx, OpenOrigin),
        id: SessionId,
        turn: TurnId,
        input: TurnInput,
        options: &fleet_protocol::request::SendOptions,
        dispatch_fence: Arc<crate::broker::FollowupDispatch>,
    ) -> ServiceResult<TurnId> {
        self.env
            .send_turn_inner(
                id,
                input,
                Provenance::Human,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, origin),
                Some(options),
                ops::TurnPlan {
                    turn: Some(turn),
                    dispatch_fence: Some(dispatch_fence),
                    send: Some(Waits(None)),
                    explicit: true,
                    interactive_person: true,
                    ..ops::TurnPlan::default()
                },
            )
            .await
            .map(|(turn, ..)| turn)
    }

    /// A scheduled send firing: [`SessionManager::send_turn_with_options`]
    /// with the provenance of whoever scheduled it and the turn id its record
    /// already names. A session that is starting or resuming, or running a
    /// turn, is waited for (up to [`SCHEDULED_RACE_WAIT`]) rather than refused,
    /// and a `Human` send is not the person's live reply: it settles no open
    /// question or plan and does not mark the session seen. A `System` send
    /// lets held delegate reports lead it, as they lead a person's turn and
    /// the restart continuation. It returns the turn that started, or the
    /// running turn it steered. `guard`, when present, is re-evaluated
    /// immediately before each start attempt.
    #[expect(
        clippy::too_many_arguments,
        reason = "scheduled delivery explicitly supplies its provenance, turn id and authority guard"
    )]
    pub async fn send_turn_scheduled(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        options: &fleet_protocol::request::SendOptions,
        provenance: Provenance,
        turn: TurnId,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<TurnId> {
        let guards = (guard, None);
        self.send_turn_scheduled_guarded(ctx, id, input, options, provenance, turn, guards, false)
            .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "scheduled delivery has an explicit turn and guards"
    )]
    pub(crate) async fn send_turn_scheduled_guarded(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        input: TurnInput,
        options: &fleet_protocol::request::SendOptions,
        provenance: Provenance,
        turn: TurnId,
        (guard, usage_stop): (Option<crate::reach::SendGuard>, Option<UsageStopGuard>),
        wait_for_idle: bool,
    ) -> ServiceResult<TurnId> {
        options
            .validate()
            .map_err(|error| crate::error::ServiceError::invalid(error).not_sent())?;
        // Validate the requested predicate before turning off steering for this attempt.
        let idle_options = wait_for_idle.then(|| fleet_protocol::request::SendOptions {
            steer: false,
            ..options.clone()
        });
        let options = idle_options.as_ref().unwrap_or(options);
        let held_first = matches!(provenance, Provenance::System);
        self.env
            .send_turn_inner(
                id,
                input,
                provenance,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, OpenOrigin::Scheduler),
                Some(options),
                ops::TurnPlan {
                    guard,
                    commit_check: None,
                    dispatch_fence: None,
                    usage_stop,
                    riders: Vec::new(),
                    delivery: None,
                    mail: None,
                    restart_continuation: None,
                    turn: Some(turn),
                    held_first,
                    wait_until: Some(tokio::time::Instant::now() + SCHEDULED_RACE_WAIT),
                    scheduled: true,
                    explicit: false,
                    restarted_idle: false,
                    interactive_person: false,
                    hand_off: false,
                    handoff_deferred: false,
                    hold_policy: HoldPolicy::Never,
                    send: Some(Waits(None)),
                },
            )
            .await
            .map(|(turn, ..)| turn)
    }

    /// Pauses a session's next turn start right before its last checks (the
    /// turn's own guard and its riders'), after every preparation wait.
    #[cfg(feature = "test-support")]
    pub fn turn_checks_pause(&self) -> &env::TestPause {
        &self.env.turn_checks_pause
    }

    /// Pauses a session's next guarded turn start after its last checks ran,
    /// before the authority generation is compared.
    #[cfg(feature = "test-support")]
    pub fn verdicts_pause(&self) -> &env::TestPause {
        &self.env.verdicts_pause
    }

    #[cfg(feature = "test-support")]
    pub fn force_reopen(&self, enabled: bool) {
        self.env.force_reopen.store(enabled, Ordering::SeqCst);
    }

    /// Fails the next handoff context build (the apply then fails).
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_context(&self) {
        self.env
            .fail_handoff_context
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fails the next store read of an owed handoff (its delivery proof or
    /// its stopped work).
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_read(&self) {
        self.env
            .fail_handoff_reads
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fails the next row write of a handoff edit on a live session.
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_edit(&self) {
        self.env
            .fail_handoff_edit
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fails the next write of a handoff's send record (`due_sent`).
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_write(&self) {
        self.env
            .fail_handoff_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a compaction or a handoff's apply holds `id`'s source slot.
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn source_slot_held(&self, id: SessionId) -> bool {
        self.env.source_uses.compacting(id)
    }

    /// Fails the next `n` handoff settle writes: the proof batch of a
    /// context send, or a refused send's cleared `due_sent` (each tries
    /// twice).
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_settles(&self, n: usize) {
        self.env
            .fail_handoff_settle
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fails the next `n` handoff commits (the target row with its
    /// transition; an apply tries twice).
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_commits(&self, n: usize) {
        self.env
            .fail_handoff_commit
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Pauses a send that applies a handoff between the actor's `Reopen` and
    /// the park of the old harness.
    #[cfg(feature = "test-support")]
    pub fn handoff_park_pause(&self) -> &env::TestPause {
        &self.env.handoff_park_pause
    }

    /// Fails the next handoff checkpoint lookup.
    #[cfg(feature = "test-support")]
    pub fn fail_next_handoff_checkpoint_lookup(&self) {
        self.env
            .fail_handoff_checkpoint_lookup
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Pauses a handoff close after its reach check, before its final drain.
    #[cfg(feature = "test-support")]
    pub fn handoff_final_drain_pause(&self) -> &env::TestPause {
        &self.env.handoff_final_drain_pause
    }

    /// Moves the authority generation as a lowered autonomy floor does (a
    /// sender's sticky floor), so a reach verdict taken before it is stale.
    #[cfg(feature = "test-support")]
    pub fn lower_an_authority_floor(&self) {
        self.env.deps.credentials.floor_lowered();
    }

    /// Pauses a forced queue that keeps a pending force's list, between the
    /// row it read and its serialized edit.
    #[cfg(feature = "test-support")]
    pub fn handoff_inherit_pause(&self) -> &env::TestPause {
        &self.env.handoff_inherit_pause
    }

    /// Pauses the actor's park decision after it took the command, before
    /// it applies the harness events already queued.
    #[cfg(feature = "test-support")]
    pub fn handoff_park_decide_pause(&self) -> &env::TestPause {
        &self.env.handoff_park_decide_pause
    }

    /// Pauses a handoff open's actor right before the commit (and the
    /// sender's reach check there).
    #[cfg(feature = "test-support")]
    pub fn handoff_commit_pause(&self) -> &env::TestPause {
        &self.env.handoff_commit_pause
    }

    /// Pauses a session's next turn start right before the harness is asked.
    #[cfg(feature = "test-support")]
    pub fn dispatch_pause(&self) -> &env::TestPause {
        &self.env.dispatch_pause
    }

    /// Pauses a thread compaction after marker installation, before preflight.
    #[cfg(feature = "test-support")]
    pub fn compaction_preflight_pause(&self) -> &env::TestPause {
        &self.env.compaction_preflight_pause
    }

    /// Pauses a thread compaction just before writing its marker.
    #[cfg(feature = "test-support")]
    pub fn compaction_marker_write_pause(&self) -> &env::TestPause {
        &self.env.compaction_marker_write_pause
    }

    #[cfg(test)]
    pub(crate) fn lose_next_submission_ack(&self) {
        self.env
            .lose_submission_ack
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Pauses a turn before writing its outcome.
    #[cfg(feature = "test-support")]
    pub fn turn_end_pause(&self) -> &env::TestPause {
        &self.env.turn_end_pause
    }

    /// Pauses a fork after its admission, before it holds its source and
    /// reads the source row again (keyed by the source).
    #[cfg(feature = "test-support")]
    pub fn fork_admitted_pause(&self) -> &env::TestPause<tokio::time::Instant> {
        &self.env.fork_admitted_pause
    }

    /// Pauses a fork while it holds its source, before the native fork
    /// (keyed by the source).
    #[cfg(feature = "test-support")]
    pub fn fork_held_pause(&self) -> &env::TestPause {
        &self.env.fork_held_pause
    }

    #[cfg(test)]
    pub(crate) fn test_hold_fork_source(&self, id: SessionId) -> ServiceResult<impl Send + use<>> {
        self.env.source_uses.fork(id)
    }

    /// Pauses before reserving the fork row (keyed by the source).
    #[cfg(feature = "test-support")]
    pub fn fork_copy_pause(&self) -> &env::TestPause {
        &self.env.fork_copy_pause
    }

    #[cfg(feature = "test-support")]
    pub fn fork_write_pause(&self) -> &env::TestPause {
        &self.env.fork_write_pause
    }

    #[cfg(feature = "test-support")]
    pub fn pause_fork_commit(
        &self,
        source: SessionId,
        stage: fleet_store::forks::CommitStage,
    ) -> fleet_store::forks::CommitControls {
        let (pause, controls) = fleet_store::forks::CommitPause::new(stage);
        self.env.fork_commit_pauses.lock().insert(source, pause);
        controls
    }

    #[cfg(feature = "test-support")]
    pub fn fork_restore_pause(&self) -> &env::TestPause {
        &self.env.fork_restore_pause
    }

    #[cfg(feature = "test-support")]
    pub async fn run_idle_park(&self) -> usize {
        self.env.park_idle(std::time::Duration::ZERO, 2).await
    }

    /// Pauses a turn's end right after the session reads idle, before the
    /// actor takes its next command.
    #[cfg(feature = "test-support")]
    pub fn turn_idle_pause(&self) -> &env::TestPause {
        &self.env.turn_idle_pause
    }

    /// Pauses the actor before its bounded settlement retry.
    #[cfg(feature = "test-support")]
    pub fn checkpoint_retry_pause(&self) -> &env::TestPause {
        &self.env.checkpoint_retry_pause
    }

    /// Pauses recovery before it settles the checkpoint with the available proof.
    #[cfg(feature = "test-support")]
    pub fn checkpoint_proof_pause(&self) -> &env::TestPause {
        &self.env.checkpoint_proof_pause
    }

    /// Pauses a closing actor after the daemon attempts checkpoint recovery.
    #[cfg(feature = "test-support")]
    pub fn checkpoint_exit_pause(&self) -> &env::TestPause {
        &self.env.checkpoint_exit_pause
    }

    /// Pauses the ending actor as soon as its slot is free for the next actor.
    #[cfg(feature = "test-support")]
    pub fn slot_released_pause(&self) -> &env::TestPause {
        &self.env.slot_released_pause
    }

    #[cfg(feature = "test-support")]
    pub fn close_pauses(&self) -> &env::ClosePauses {
        &self.env.close_pauses
    }

    /// Arms the check at the next close of `id`; resolves to whether an index writer got in.
    #[cfg(feature = "test-support")]
    pub fn arm_close_choice_check(&self, id: SessionId) -> tokio::sync::oneshot::Receiver<bool> {
        self.env.index.arm_close_choice_check(id)
    }

    /// Tells an integration test once a live settings edit for a session is
    /// in its actor's queue (arm it before the edit is sent).
    #[cfg(feature = "test-support")]
    pub fn edit_queued(&self) -> &env::QueuedProbe {
        &self.env.edit_queued
    }

    #[cfg(feature = "test-support")]
    pub fn lineage_route_wait_pause(&self) -> &env::TestPause {
        &endpoint::LINEAGE_ROUTE_WAIT_PAUSE
    }

    #[cfg(feature = "test-support")]
    pub fn endpoint_choice_write_pause(&self) -> &env::TestPause {
        &endpoint::ENDPOINT_CHOICE_WRITE_PAUSE
    }

    /// Pauses a cold reopen at the end of preparation, before launch or row update.
    #[cfg(feature = "test-support")]
    pub fn reopen_prepared_pause(&self) -> &env::TestPause {
        &resume::REOPEN_PREPARED_PAUSE
    }

    #[cfg(feature = "test-support")]
    pub fn acp_admission_expired_pause(&self) -> &env::TestPause {
        &admission::ACP_ADMISSION_EXPIRED
    }

    #[cfg(feature = "test-support")]
    pub fn cold_reopen_preparing_pause(&self) -> &env::TestPause {
        &ops::COLD_REOPEN_PREPARING_PAUSE
    }

    /// Pauses a guarded reopen after the driver returns, before notifying the broker.
    #[cfg(feature = "test-support")]
    pub fn reopen_opened_pause(&self) -> &env::TestPause {
        &open::REOPEN_OPENED_PAUSE
    }

    /// Pauses a reopen while waiting for the parked choice write.
    #[cfg(feature = "test-support")]
    pub fn reopen_choice_write_pause(&self) -> &env::TestPause {
        &open::REOPEN_CHOICE_WRITE_PAUSE
    }

    #[cfg(feature = "test-support")]
    pub fn reopen_choice_prepared_pause(&self) -> &env::TestPause {
        &open::REOPEN_CHOICE_PREPARED_PAUSE
    }

    /// Pauses the next guarded interruption clear before the edit is queued.
    #[cfg(feature = "test-support")]
    pub fn interruption_clear_pause(&self) -> &env::TestPause {
        &interrupted::INTERRUPTION_CLEAR_PAUSE
    }

    /// Injects a person's input into the running turn.
    pub async fn steer(&self, id: SessionId, input: TurnInput) -> ServiceResult<()> {
        self.steer_with_guard(id, input, Provenance::Human, None, None, false)
            .await
    }

    /// Injects input from `provenance` after rechecking `guard` in the
    /// actor, just before the harness receives it. Only a person's steer
    /// (`Provenance::Human`) settles the session's open questions and plan as
    /// answered in chat; an agent's leaves them to the person.
    pub async fn steer_guarded(
        &self,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<()> {
        self.steer_with_guard(id, input, provenance, None, guard, false)
            .await
    }

    /// Injects an explicit request steer after checking it against the
    /// caller's original input before the harness receives it.
    pub(crate) async fn steer_explicit_guarded(
        &self,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<()> {
        self.steer_with_guard(id, input, provenance, None, guard, true)
            .await
    }

    /// [`SessionManager::steer`] with the given provenance: a steer that is
    /// not a person's leaves their open questions and plan alone. With
    /// `turn`, only into that turn (a `Conflict` if another one runs).
    pub async fn steer_as(
        &self,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        turn: Option<TurnId>,
    ) -> ServiceResult<()> {
        self.steer_with_guard(id, input, provenance, turn, None, false)
            .await
    }

    pub(crate) async fn steer_reports(
        &self,
        id: SessionId,
        request: ReportSteer,
    ) -> ServiceResult<ReportSteerOutcome> {
        self.env
            .live_command(id, "steer delegate reports", None, |reply| {
                Command::ReportSteer(Box::new(ReportSteerCmd { request, reply }))
            })
            .await
    }

    #[cfg(test)]
    pub(crate) async fn end_report_wait(
        &self,
        id: SessionId,
        turn: fleet_core::TurnId,
        claim: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> ServiceResult<()> {
        self.env
            .live_command(id, "end unresolved report wait", None, |reply| {
                Command::EndReportWait(Box::new(actor::EndReportWaitCmd { turn, claim, reply }))
            })
            .await
    }

    /// Returns when the actor of `id` is done with its present step and the hooks of it.
    pub(crate) async fn actor_step(&self, id: SessionId) -> ServiceResult<u64> {
        let scope = actor::FlushScope::Accounts;
        self.env.flush_transcript(id, scope).await
    }

    pub(crate) async fn release_wait_install(&self, id: SessionId) -> ServiceResult<()> {
        self.env
            .live_command(id, "release wait", None, Command::ReleaseWaitInstall)
            .await
    }

    pub(crate) async fn expire_wait(
        &self,
        id: SessionId,
        proof: Option<OwnedEnd>,
        operation: uuid::Uuid,
        confirming: bool,
        committed: impl FnOnce() + Send + 'static,
    ) -> ServiceResult<()> {
        self.env
            .live_command(id, "end expired background wait", None, |reply| {
                Command::ExpireWait(Box::new(actor::ExpireWait {
                    proof,
                    operation,
                    confirming,
                    committed: Box::new(committed),
                    reply,
                }))
            })
            .await
    }

    async fn steer_with_guard(
        &self,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        turn: Option<TurnId>,
        guard: Option<crate::reach::SendGuard>,
        explicit: bool,
    ) -> ServiceResult<()> {
        if self.env.index.live(id).is_some_and(|l| l.row.lock().hidden) {
            return Err(tabs::hidden_conflict(id).not_sent());
        }
        self.env
            .live_command(id, "steer", None, |reply| {
                Command::Steer(Box::new(SteerCmd {
                    input,
                    explicit,
                    provenance,
                    turn,
                    guard,
                    reply,
                }))
            })
            .await
    }

    /// Interrupts the running turn of `id` (its children are not touched).
    pub async fn interrupt(&self, id: SessionId) -> ServiceResult<()> {
        self.interrupt_scoped(id, StopScope::Session).await
    }

    /// [`SessionManager::interrupt`] with a scope: `Tree` also interrupts
    /// every busy descendant (each hears `ancestor_interrupted` first) and is
    /// a `Conflict` only if no turn in the tree was running.
    pub async fn interrupt_scoped(&self, id: SessionId, scope: StopScope) -> ServiceResult<()> {
        self.interrupt_from_request(id, scope, None).await
    }

    pub(super) async fn interrupt_from_request(
        &self,
        id: SessionId,
        scope: StopScope,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<()> {
        match scope {
            StopScope::Session => {
                self.env
                    .live_command(id, "interrupt", admission, |reply| Command::Interrupt {
                        reply,
                        ancestor: false,
                    })
                    .await
            }
            StopScope::Tree => self.env.interrupt_tree(id, admission).await,
        }
    }

    /// Answers a pending approval.
    pub async fn respond(
        &self,
        id: SessionId,
        request: RequestId,
        decision: Decision,
    ) -> ServiceResult<()> {
        self.env
            .respond(id, request, decision, (None, OpenOrigin::Internal, None))
            .await
    }

    /// [`SessionManager::respond`] for a caller: plan feedback is the
    /// person's words in fleet's send record only when `by_person`.
    pub async fn respond_as(
        &self,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        by_person: bool,
    ) -> ServiceResult<()> {
        let origin = if by_person {
            OpenOrigin::Internal
        } else {
            OpenOrigin::Agent
        };
        self.env
            .respond(id, request, decision, (None, origin, None))
            .await
    }

    pub(crate) async fn respond_from(
        &self,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        (ctx, guard): (&RequestCtx, Option<resume::AnswerGuard<'_>>),
    ) -> ServiceResult<()> {
        self.env
            .respond(
                id,
                request,
                decision,
                (ctx.sent_source(None), ctx.caller.open_origin(), guard),
            )
            .await
    }

    pub(crate) async fn dismiss_plan(
        &self,
        id: SessionId,
        request: RequestId,
    ) -> ServiceResult<()> {
        let claim = self
            .env
            .claim(id)
            .map_err(|_| ServiceError::conflict("The session is live or changing state."))?;
        let decision = Decision::Cancelled;
        if !self
            .env
            .settle_kept(id, Some(request), decision, None, claim, Some(false))
            .await?
        {
            return Err(ServiceError::conflict("This plan is no longer pending."));
        }
        Ok(())
    }

    /// Parks a session (releases its process; resumable). Only an idle,
    /// parkable session can be parked; parking a parked session is a no-op.
    pub async fn park(&self, id: SessionId) -> ServiceResult<()> {
        self.env.park(id, actor::ClosePolicy::IdleOnly, None).await
    }

    pub(crate) async fn stop_if_unused(&self, id: SessionId) {
        if let Some(live) = self.env.index.live(id) {
            let stop = live.call(|reply| {
                Command::Close(Box::new(CloseCmd {
                    mode: fleet_harness::CloseMode::Stop,
                    policy: actor::ClosePolicy::Unused,
                    reply,
                    ancestor: false,
                    tree_stop: None,
                    accepted: None,
                    guard: None,
                }))
            });
            let _ = stop.await;
        }
    }

    /// Stops a session. Its children (if any) keep running.
    pub async fn stop(&self, id: SessionId) -> ServiceResult<()> {
        self.stop_scoped(id, StopScope::Session).await
    }

    /// [`SessionManager::stop`] with a scope: `Tree` also stops every
    /// descendant (each hears `ancestor_stopped` first). O(subtree).
    pub async fn stop_scoped(&self, id: SessionId, scope: StopScope) -> ServiceResult<()> {
        match scope {
            StopScope::Session => self.env.stop(id).await,
            // In a task of its own: a harness can drop the call of its tool.
            StopScope::Tree => {
                let env = Arc::clone(&self.env);
                let stop = tokio::spawn(async move { env.stop_tree(id, None).await });
                let stopped = stop.await;
                stopped.map_err(|_| ServiceError::internal("tree stop task failed"))?
            }
        }
    }

    pub(crate) async fn close_from_request(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        scope: StopScope,
        mode: fleet_harness::CloseMode,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<()> {
        if scope == StopScope::Tree {
            // No time limit here: `run_request` answers at the limit, and its work goes on.
            return self.env.stop_tree(id, admission).await;
        }
        let start = tokio::time::Instant::now();
        let limit =
            std::time::Duration::from_millis(ctx.meta.deadline_ms.unwrap_or(40_000).min(40_000));
        let deadline = start + limit;
        let reply_margin = std::time::Duration::from_secs(1).min(limit / 2);
        let deadline = STOP_ACCEPTED
            .try_with(|(at, _)| *at + limit - reply_margin)
            .unwrap_or(deadline);
        let close = async {
            match mode {
                fleet_harness::CloseMode::Park => self
                    .env
                    .close_session(
                        id,
                        mode,
                        actor::ClosePolicy::RequestPark(ctx.caller.open_origin()),
                        false,
                        None,
                        admission,
                        None,
                    )
                    .await
                    .map(drop),
                fleet_harness::CloseMode::Stop => self.env.stop_with_admission(id, admission).await,
            }
        };
        let acp = match self.env.index.live(id) {
            Some(live) => live.row.lock().harness.kind == HarnessKind::Acp,
            None => tokio::time::timeout_at(deadline, self.env.load(id))
                .await
                .map_err(|_| {
                    crate::error::ServiceError::unavailable("session close handoff timed out")
                })?
                .is_ok_and(|row| row.harness.kind == HarnessKind::Acp),
        };
        if !acp {
            return close.await;
        }
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(crate::error::ServiceError::unavailable("ACP close requester disconnected")),
            () = tokio::time::sleep_until(deadline) => Err(STOP_ACCEPTED.try_with(|(_, flag)| ServiceError {
                stop_accepted: flag.load(Ordering::Acquire),
                ..ServiceError::new(fleet_protocol::ErrorCode::Timeout, "ACP close deadline expired")
            }).unwrap_or_else(|_| ServiceError::unavailable("ACP close deadline expired"))),
            result = close => result,
        }
    }

    /// Brings a `stopped` (or `parked`) session back: its harness is
    /// started on the native conversation and the session ends `idle`,
    /// without a turn. With `Tree` the stopped descendants are reopened too,
    /// as `parked` (they resume on their first message). A live session is
    /// left as it is.
    ///
    /// # Errors
    ///
    /// `Unsupported` (with the reason) if the session cannot resume (its
    /// harness cannot, or no native id was recorded); `Conflict` if it
    /// failed (a person can), is closed (hidden) or its working directory is gone; whatever
    /// starting the harness fails with (the row stays `parked`).
    pub async fn resume(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        scope: StopScope,
    ) -> ServiceResult<fleet_protocol::response::ResumeOutcome> {
        self.env
            .resume_session(
                id,
                scope,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, ctx.caller.open_origin()),
                None,
            )
            .await
    }

    /// Resumes a session after checking the root and any stopped descendants
    /// in tree scope before clearing interruption state or reopening rows.
    pub async fn resume_with_authority(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        id: SessionId,
        scope: StopScope,
        authority: &CallerAuthority,
    ) -> ServiceResult<fleet_protocol::response::ResumeOutcome> {
        let reach =
            crate::reach::Reach::new(Arc::clone(&self.env.deps.credentials), Arc::clone(self));
        self.env
            .resume_session(
                id,
                scope,
                OpenRequest::new(&create::wait_of(ctx), &ctx.cancel, ctx.caller.open_origin()),
                Some((&reach, authority, &ctx.caller)),
            )
            .await
    }

    /// Forks a top-level session into a new one beside it (see `fork.rs`).
    ///
    /// # Errors
    ///
    /// `Unsupported` if the harness cannot fork or the session has no
    /// history yet; `Conflict` while a turn runs, for a delegate, a closed
    /// tab, or a starting or failed session; whatever creating the new
    /// session fails with.
    pub async fn fork(&self, ctx: &RequestCtx, id: SessionId) -> ServiceResult<Session> {
        self.env.fork_session(ctx, id).await
    }

    /// Compacts a session's conversation in place (`compact_session`):
    /// answers the compaction's turn and whether it waits for the running
    /// turn. The caller's reach is checked before; `request.guard` checks it
    /// again right before the compaction starts.
    pub async fn compact(
        &self,
        id: SessionId,
        request: CompactRequest,
    ) -> ServiceResult<(TurnId, bool)> {
        if self.env.get_session(id).await?.harness.kind == fleet_core::model::HarnessKind::Codex {
            return Err(crate::error::ServiceError::unsupported(
                "use thread-level compaction for Codex",
            ));
        }
        match self
            .env
            .compact_session(id, request, false, false, &RequestCtx::internal())
            .await?
        {
            fleet_protocol::response::ResponseBody::CompactStarted { turn, queued, .. } => {
                Ok((turn, queued))
            }
            _ => Err(crate::error::ServiceError::unsupported(
                "use thread-level compaction for Codex",
            )),
        }
    }

    pub(crate) async fn repair_compaction_marker(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
        apply: Option<String>,
    ) -> ServiceResult<fleet_protocol::response::ResponseBody> {
        self.env.repair_compaction_marker(ctx, session, apply).await
    }

    pub(crate) async fn compact_request(
        &self,
        id: SessionId,
        request: CompactRequest,
        observe: bool,
        own_session: bool,
        ctx: &RequestCtx,
    ) -> ServiceResult<fleet_protocol::response::ResponseBody> {
        self.env
            .compact_session(id, request, observe, own_session, ctx)
            .await
    }

    /// Forks a session after checking the mode the fork will inherit.
    pub(crate) async fn fork_with_authority(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
        reach: &Arc<crate::reach::Reach>,
        authority: &CallerAuthority,
    ) -> ServiceResult<Session> {
        self.env
            .fork_session_with_authority(ctx, id, reach, authority)
            .await
    }

    /// Renames, closes/reopens (`hidden`) or repositions (`tab_order`) one
    /// session. Closing a live session stops it (children untouched);
    /// reopening does not restart it.
    pub async fn update(
        &self,
        id: SessionId,
        title: Option<CompactString>,
        hidden: Option<bool>,
        tab_order: Option<i64>,
    ) -> ServiceResult<Session> {
        self.update_with_pin(id, title, hidden, tab_order, None, None)
            .await
    }

    /// [`Self::update`], and pins (`Some(true)`), unpins (`Some(false)`) or
    /// leaves (`None`) the session's pin, and turns Focus Mode on or off
    /// (`focus`), in the same edit. The actor checks the live tool grant
    /// before it enables Focus Mode.
    pub async fn update_with_pin(
        &self,
        id: SessionId,
        title: Option<CompactString>,
        hidden: Option<bool>,
        tab_order: Option<i64>,
        pinned: Option<bool>,
        focus: Option<bool>,
    ) -> ServiceResult<Session> {
        self.env
            .update_session(
                id,
                RowPatch {
                    title,
                    hidden,
                    tab_order,
                    pinned,
                    focus,
                    ..RowPatch::default()
                },
            )
            .await
    }

    /// The harness process identities `id`'s live agent runs in (none when
    /// it has no live harness, or its harness reports no process), and
    /// whether a reported process could not be identified.
    #[must_use]
    pub fn harness_identities(&self, id: SessionId) -> crate::reach::HarnessProcesses {
        self.env
            .index
            .live(id)
            .map(|live| live.harness_identities())
            .unwrap_or_default()
    }

    /// The bounds of the autonomy `id`'s agent may be running with
    /// (`row_mode` is its row's `permission_mode`, used when it has no live
    /// harness). See [`settings::Autonomy`].
    #[must_use]
    pub fn autonomy(&self, id: SessionId, row_mode: PermissionMode) -> settings::Autonomy {
        self.env
            .index
            .live(id)
            .map_or(settings::Autonomy::settled(row_mode), |live| {
                live.autonomy()
            })
    }

    /// The current in-memory floor, if the sender still has a live harness.
    pub(crate) fn live_floor(&self, id: SessionId) -> Option<PermissionMode> {
        self.env.index.live(id).map(|live| live.autonomy().floor)
    }

    /// Changes a session's model, reasoning effort (`Reset` = back to the
    /// default) and/or permission mode. Stored at once; the harness takes a
    /// model or effort before the next turn, a permission mode at once when
    /// it can (see `sessions::settings`).
    pub async fn update_settings(
        &self,
        id: SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
    ) -> ServiceResult<Session> {
        self.env
            .update_settings(id, model, reasoning_effort, permission_mode, speed)
            .await
    }

    pub(crate) async fn restore_followup_settings(
        &self,
        id: SessionId,
        (model, effort): ModelEffort,
        expected: ModelEffort,
    ) -> ServiceResult<Session> {
        let undo = |old, to| {
            if &old == to {
                Change::Keep
            } else {
                Change::of(old)
            }
        };
        let deadline = Instant::now() + tabs::EDIT_WAIT;
        let mut retries = 3;
        loop {
            let edit = self.env.update_settings_from(
                id,
                undo(model.clone(), &expected.0),
                undo(effort.clone(), &expected.1),
                None,
                None,
                None,
                (false, crate::ctx::OpenOrigin::Internal),
                Some(Arc::new(FollowupSettings {
                    pair: expected.clone().into(),
                    ..Default::default()
                })),
                Some(deadline),
            );
            match edit.await {
                Err(err) if retries > 0 && err.stale_settings && Instant::now() < deadline => {
                    retries -= 1;
                }
                result => return result,
            }
        }
    }

    /// [`SessionManager::update_settings`] from a request: `by_person` is the
    /// caller's class (`Caller::is_person`), never a flag the caller sets.
    /// Only the person's model choice ends a harness's model fault.
    pub async fn update_settings_as(
        &self,
        by_person: bool,
        id: SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
    ) -> ServiceResult<Session> {
        self.env
            .update_settings_guarded(
                id,
                model,
                reasoning_effort,
                permission_mode,
                speed,
                None,
                by_person,
            )
            .await
    }

    pub(crate) async fn update_settings_from(
        &self,
        (caller, guard): (&Caller, Option<crate::reach::SendGuard>),
        id: SessionId,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        permission_mode: Option<PermissionMode>,
        speed: Option<fleet_core::SessionSpeed>,
    ) -> ServiceResult<Session> {
        self.env
            .update_settings_from(
                id,
                model,
                reasoning_effort,
                permission_mode,
                speed,
                guard,
                (caller.is_person(), caller.open_origin()),
                None,
                None,
            )
            .await
    }

    /// `update_session_settings` with `handoff`: queue or cancel a harness
    /// handoff (`sessions::handoff`). `model` and `reasoning_effort` are the
    /// new harness's.
    pub async fn queue_handoff(
        &self,
        by_person: bool,
        id: SessionId,
        change: fleet_protocol::HandoffChange,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
    ) -> ServiceResult<Session> {
        self.queue_handoff_as(
            (by_person, by_person),
            id,
            change,
            model,
            reasoning_effort,
            None,
        )
        .await
    }

    /// [`Self::queue_handoff`] with who may `force` (stop background work):
    /// the person, or the session's own agent, never another agent.
    pub async fn queue_handoff_as(
        &self,
        (by_person, may_force): (bool, bool),
        id: SessionId,
        change: fleet_protocol::HandoffChange,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<Session> {
        self.env
            .queue_handoff(
                id,
                change,
                model,
                reasoning_effort,
                (by_person, may_force, OpenOrigin::Internal),
                guard,
            )
            .await
    }

    pub(crate) async fn queue_handoff_from(
        &self,
        caller: &Caller,
        id: SessionId,
        change: fleet_protocol::HandoffChange,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<Session> {
        self.env
            .queue_handoff(
                id,
                change,
                model,
                reasoning_effort,
                (
                    caller.is_person(),
                    may_force(caller, id),
                    caller.open_origin(),
                ),
                guard,
            )
            .await
    }

    pub(crate) async fn reaffirm_model_choice(
        &self,
        id: SessionId,
        revision: fleet_core::RequestId,
    ) -> ServiceResult<Session> {
        self.env.reaffirm_model_choice(id, revision).await
    }

    /// [`SessionManager::update_settings`] for a model and effort change, with
    /// `guard` checked after every awaited validation and immediately before
    /// the change is stored, so a refusal changes nothing.
    pub(crate) async fn update_settings_guarded(
        &self,
        row: &Session,
        model: Change<CompactString>,
        reasoning_effort: Change<CompactString>,
        guard: Option<crate::reach::SendGuard>,
    ) -> ServiceResult<(Session, Option<ModelEffort>)> {
        let id = row.id;
        let capture = Arc::new(FollowupSettings {
            broker_effort: row.reasoning_effort.clone(),
            ..Default::default()
        });
        let origin = (false, crate::ctx::OpenOrigin::Internal);
        let pair = Some(capture.clone());
        let effort = reasoning_effort;
        let row = self
            .env
            .update_settings_from(id, model, effort, None, None, guard, origin, pair, None)
            .await?;
        let old = capture
            .pair
            .get()
            .filter(|(name, level)| name != &row.model || level != &row.reasoning_effort);
        Ok((row, old.cloned()))
    }

    pub(crate) async fn retry_route(&self, row: &Session) -> Option<RetryRoute> {
        let endpoints = &self.env.deps.endpoints;
        let model = row.model.as_ref();
        endpoints.retry_route(row.endpoint, model).await
    }

    #[cfg(feature = "test-support")]
    pub async fn update_endpoint(
        &self,
        id: SessionId,
        endpoint: Option<fleet_core::EndpointId>,
    ) -> ServiceResult<Session> {
        self.update_endpoint_from(&Caller::Person, id, endpoint)
            .await
    }

    /// Changes a settled conversation's endpoint. `None` selects native
    /// authentication explicitly. Live sessions are parked before it changes.
    pub(crate) async fn update_endpoint_from(
        &self,
        caller: &Caller,
        id: SessionId,
        endpoint: Option<fleet_core::EndpointId>,
    ) -> ServiceResult<Session> {
        // Once accepted, finish closing and persisting even if the request
        // times out or disconnects. The actor/cold claim owns serialization.
        let env = Arc::clone(&self.env);
        let origin = caller.open_origin();
        tokio::spawn(async move { env.update_endpoint(id, endpoint, origin).await })
            .await
            .map_err(|e| {
                crate::error::ServiceError::unavailable(format!("endpoint update task failed: {e}"))
            })?
    }

    /// Checks, without creating or changing anything, that `harness` can run
    /// `effort` with `model` (`None` = its default model): the verdict
    /// `create_session` and [`update_settings`](Self::update_settings) give.
    /// For callers that must refuse a bad level before they take any resource
    /// (the delegation broker).
    ///
    /// # Errors
    ///
    /// `InvalidRequest` naming the accepted levels; `Unsupported` for a
    /// harness that cannot set an effort.
    pub async fn validate_reasoning_effort(
        &self,
        harness: &fleet_core::model::HarnessRef,
        endpoint: Option<fleet_core::EndpointId>,
        model: Option<&str>,
        effort: &str,
    ) -> ServiceResult<()> {
        self.env
            .validate_effort(harness, endpoint, model, effort)
            .await
    }

    /// Sets `tab_order = 0..n` for the listed top-level sessions of
    /// `worktree`, in the order given.
    pub async fn reorder_tabs(
        &self,
        worktree: WorktreeId,
        sessions: Vec<SessionId>,
    ) -> ServiceResult<()> {
        self.env.reorder_tabs(worktree, sessions).await
    }

    /// Moves a top-level tab or delegate beside one of its siblings.
    pub async fn move_session(
        &self,
        session: SessionId,
        anchor: SessionId,
        place: fleet_core::order::Place,
    ) -> ServiceResult<()> {
        self.env.move_session(session, anchor, place).await
    }

    /// Pages through a session's transcript in order.
    pub async fn transcript(&self, id: SessionId, page: PageRequest) -> ServiceResult<Page<Item>> {
        self.env.transcript(id, page, None).await
    }

    /// [`SessionManager::transcript`] that pages backward when `before` is
    /// given: the newest `page.limit` items older than the cursor (an empty
    /// cursor starts at the newest item), ascending within the page, with
    /// `next` the cursor for the next older page.
    pub async fn transcript_paged(
        &self,
        id: SessionId,
        page: PageRequest,
        before: Option<String>,
    ) -> ServiceResult<Page<Item>> {
        self.env.transcript(id, page, before).await
    }

    /// The snapshot behind `open_session`: flushes the session's held-back
    /// item writes, then reads the row and its newest `tail` items. The
    /// caller must have registered its subscription first. The session's
    /// commands are included only with `include_commands`.
    pub async fn open_snapshot(
        &self,
        id: SessionId,
        tail: u32,
        include_commands: bool,
    ) -> ServiceResult<OpenSnapshot> {
        self.env.open_snapshot(id, tail, include_commands).await
    }

    pub(crate) fn mail_actor(&self, id: SessionId) -> Option<ActorLife> {
        Some(self.env.index.live(id)?.generation.clone())
    }

    pub(crate) async fn mail_actor_ended(&self, id: SessionId, actor: &ActorLife) {
        loop {
            let changed = actor.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.mail_actor(id).as_ref() != Some(actor) {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn live_row(&self, id: SessionId) -> Option<Session> {
        self.env.index.live(id).map(|live| live.shown_row())
    }

    /// Whether no turn runs in the live session `id` and no input is on its way to it.
    pub(crate) fn idle_without_input(&self, id: SessionId) -> bool {
        (self.env.index.live(id)).is_some_and(|live| live.idle_without_input())
    }

    pub(crate) fn mail_timer_ready(&self, id: SessionId, actor: &ActorLife) -> bool {
        self.env.index.live(id).is_some_and(|live| {
            if &live.generation != actor || !live.idle_without_input() {
                return false;
            }
            let row = live.row.lock();
            !row.hidden && row.state == SessionState::Idle && live.phase() == index::Phase::Idle
        })
    }

    /// Whether the last turn of the delegate `id` failed at a usage limit.
    pub(crate) fn limited(&self, id: SessionId) -> bool {
        let live = self.env.index.live(id);
        live.is_some_and(|live| live.limited.load(Ordering::Acquire))
    }

    pub(crate) fn idle_mail_actor(&self, id: SessionId, allow_pending: bool) -> Option<MailActor> {
        self.env.index.live(id).and_then(|live| {
            let row = live.row.lock();
            let phase = live.phase();
            // An idle row can precede actor readiness. Let wakes use the actor queue.
            (!row.hidden
                && (self.env.reopen_lines.lock().get(&id)).is_none_or(|line| line.stops == 0)
                && row.state == SessionState::Idle
                && !live.limited.load(Ordering::Acquire)
                && (phase == index::Phase::Idle
                    || (allow_pending && phase != index::Phase::Closing)))
                .then(|| live.generation.clone())
        })
    }

    /// Whether any session holds `worktree`'s checkout: queued for
    /// admission, opening, or live (the `WorktreeService` lease count). O(1).
    /// Informational: the removal guard itself is the lease, enforced by
    /// `WorktreeService::remove`.
    #[must_use]
    pub fn live_in_worktree(&self, worktree: WorktreeId) -> bool {
        self.env.live_in_worktree(worktree)
    }

    /// Whether any session is queued, opening or live in `project`. O(holds).
    /// The kernel refuses `RemoveProject` while this is true.
    #[must_use]
    pub fn live_in_project(&self, project: ProjectId) -> bool {
        self.env.index.live_in_project(project)
    }

    /// Whether `id` holds a slot in the index: live, or claimed by an open,
    /// a reopen or a close in progress. A session that ended has none once
    /// its end was announced. O(1).
    #[must_use]
    pub fn has_slot(&self, id: SessionId) -> bool {
        self.env.index.get(id).is_some()
    }

    #[cfg(test)]
    pub(crate) fn local_end_batch_gate(&self) -> &crate::test_gate::Gate {
        &self.env.local_end_batch_gate
    }

    #[cfg(test)]
    pub(crate) fn turn_settlement_gate(&self) -> &crate::test_gate::Gate {
        &self.env.turn_settlement_gate
    }

    #[cfg(test)]
    pub(crate) fn background_expiry_commit_gate(&self) -> &crate::test_gate::Gate {
        &self.env.background_expiry_committed
    }

    #[cfg(test)]
    pub(crate) fn before_expiry_projection_gate(&self) -> &crate::test_gate::Gate {
        &self.env.before_expiry_projection
    }

    #[cfg(test)]
    pub(crate) fn handoff_echo_write(&self) -> &crate::test_gate::Gate {
        &self.env.handoff_echo_write
    }

    #[cfg(test)]
    pub(crate) async fn queue_active_turn_read(
        &self,
        id: SessionId,
    ) -> tokio::sync::oneshot::Receiver<Option<fleet_core::TurnId>> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.env
            .index
            .live(id)
            .unwrap()
            .call_nowait(Command::ReadActiveTurn(reply))
            .await
            .unwrap();
        result
    }

    /// Whether `id`'s running turn sits in its harness's native wait for its
    /// own sub-agents (Codex's `collab_wait`): it cannot end by itself while
    /// a fleet notice waits for it. O(1).
    #[must_use]
    pub fn in_native_wait(&self, id: SessionId) -> bool {
        self.env
            .index
            .live(id)
            .is_some_and(|l| l.native_wait.load(Ordering::Relaxed))
    }

    pub(crate) fn in_busy_codex(&self, id: SessionId) -> bool {
        self.env.index.live(id).is_some_and(|live| {
            let row = live.row.lock();
            row.harness.kind == HarnessKind::Codex
                && matches!(row.state, SessionState::Running { .. })
                && self
                    .env
                    .drivers
                    .get(row.harness.kind)
                    .is_some_and(|driver| {
                        driver
                            .capabilities(row.harness.agent.as_deref())
                            .steer_mid_turn
                    })
        })
    }

    /// Whether `id` has a live harness (an actor), as opposed to being
    /// stopped, parked or only stored. O(1).
    #[must_use]
    pub fn is_live(&self, id: SessionId) -> bool {
        self.env.index.live(id).is_some()
    }

    pub(crate) fn writer_life(&self, id: SessionId) -> Option<(i64, i64)> {
        self.env.index.live(id)?.writer_life
    }

    /// Queues an index writer behind a list read of `id`; sends whether it got in.
    #[cfg(feature = "test-support")]
    pub(crate) fn queue_index_writer(
        &self,
        id: SessionId,
        result: tokio::sync::oneshot::Sender<bool>,
    ) {
        index::Index::queue_writer(&self.env, id, result);
    }

    pub(crate) fn is_opening(&self, id: SessionId) -> bool {
        matches!(self.env.index.get(id), Some(index::Slot::Opening(_)))
    }

    pub(crate) fn ended_for_restart(&self, row: &Session) -> bool {
        self.env.ended_for_restart(row)
    }

    /// Stops every session in `worktree` for a forced removal (the
    /// architecture's "kill processes in sessions bound to it") and returns
    /// once none holds the checkout any more. Call it after
    /// `WorktreeService::set_draining(id, true)`, so no new session can lease
    /// it meanwhile.
    ///
    /// Covers every stage: sessions still queued for admission are cancelled,
    /// sessions whose harness is opening are stopped as soon as the open
    /// returns, live ones are closed. Returns how many live sessions were
    /// closed. A caller in `by` is compared again in each round and in each close.
    ///
    /// # Errors
    ///
    /// `Unavailable` if sessions still hold the checkout after the budget
    /// (150 s, a little more than the open timeout).
    pub async fn stop_in_worktree(&self, id: WorktreeId, by: Compared) -> ServiceResult<usize> {
        self.env.stop_in_worktree(id, by).await
    }

    pub(crate) async fn clear_removed_worktree_usage(
        &self,
        worktree: WorktreeId,
    ) -> ServiceResult<()> {
        let filter = SessionFilter {
            worktree: Some(worktree),
            include_hidden: true,
            ..SessionFilter::default()
        };
        let mut page = PageRequest::first(500);
        loop {
            let listed = self.list(filter.clone(), page).await?;
            for row in listed.items {
                let before = self.env.usage_mark(row.id);
                if let Some(stop) = row
                    .interrupted
                    .filter(|stop| stop.cause == InterruptionCause::UsageLimit)
                {
                    self.env
                        .clear_interruption_at_before(row.id, stop.at, before)
                        .await?;
                } else {
                    self.env.supersede_usage_resume(row.id, before).await;
                }
            }
            let Some(after) = listed.next else {
                return Ok(());
            };
            page = PageRequest {
                limit: 500,
                after: Some(after),
            };
        }
    }

    /// Counters. O(1).
    #[must_use]
    pub fn counters(&self) -> SessionCounters {
        let c = &self.env.counters;
        SessionCounters {
            total: c.total.load(Ordering::Relaxed),
            live: c.live.load(Ordering::Relaxed),
            running: c.running.load(Ordering::Relaxed),
        }
    }

    /// Counters plus admission statistics. O(1).
    #[must_use]
    pub fn stats(&self) -> SessionStats {
        let c = &self.env.counters;
        let routes = self.env.deps.endpoints.route_counters();
        SessionStats {
            counters: self.counters(),
            peak_live: c.peak_live.load(Ordering::Relaxed),
            evictions: c.evictions.load(Ordering::Relaxed),
            idle_parks: c.idle_parks.load(Ordering::Relaxed),
            resumes: c.resumes.load(Ordering::Relaxed),
            turns_ended: c.turns_ended.load(Ordering::Relaxed),
            item_upserts: c.item_upserts.load(Ordering::Relaxed),
            turn_name_failures: c.turn_name_failures.load(Ordering::Relaxed),
            item_writes: c.item_writes.load(Ordering::Relaxed),
            item_flushes: c.item_flushes.load(Ordering::Relaxed),
            item_flush_deferrals: c.item_flush_deferrals.load(Ordering::Relaxed),
            blobs_written: c.blobs_written.load(Ordering::Relaxed),
            routes_registered: routes.registered,
            routes_active: routes.active,
            route_requests: routes.requests,
        }
    }

    /// The agent limits changed (`set_limits`): applies the live-session cap
    /// in force. A higher cap admits waiting starts at once (people's first,
    /// then queued delegates in order); a lower one stops nothing and admits
    /// again once fewer sessions than the new cap are live.
    pub fn limits_changed(&self) {
        // Read under the pool's lock: of two changes racing, the resize
        // applied last reads the value written last.
        let limits = &self.env.deps.limits;
        self.env
            .admission
            .live
            .resize(|| limits.current().max_live_sessions);
    }

    /// The 1-based place of a delegate's start in the daemon's queue for a
    /// live session, from the ticket its [`crate::ctx::AdmissionWatch`] was
    /// given (`None` once it left the queue). O(place).
    #[must_use]
    pub fn live_queue_position(&self, ticket: u64) -> Option<QueuePlace> {
        self.env.live_queue_position(ticket)
    }

    /// Parks or stops every live session and shuts drivers down.
    pub async fn shutdown(&self) {
        self.env.shutdown_all().await;
    }
}

/// The refusal of a message that is not the person's before that turn.
pub(crate) const RESTART_REFUSAL: &str = "Fleet first continues this session after a restart. \
    Nothing was sent. Send again in a minute.";
/// The single turn sent after a daemon restart interrupts work.
pub(crate) const RESTART_CONTINUATION: &str = "The fleet daemon restarted and interrupted your last turn. \
    Continue where you left off. If all of that work was already complete, do not do it again: \
    give its result once more. If you are not sure, check the state first \
    (files, branch, tasks) and then go on. A message that you sent and that still waited at the \
    restart can be gone: look into the chat of its receiver before you send it again.";
