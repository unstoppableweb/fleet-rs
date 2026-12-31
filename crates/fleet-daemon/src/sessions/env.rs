//! State shared by the manager facade and every session actor.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use fleet_core::acp_lifecycle::NativeKey;
use fleet_core::model::PermissionMode;
use fleet_core::{OperationId, ProjectId, SessionId, WorktreeId};
use fleet_store::Store;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use super::commands::CommandHub;
use super::hooks::SharedHooks;
use super::index::{Index, Slot};
use super::pool::{LivePermit, LivePool};
use crate::bus::EventBus;
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::{Deps, DriverRegistry};
use crate::scheduled::{ScheduledSendService, UsageMark};
use crate::worktrees::{WorktreeLease, WorktreeService};

/// Lock-free counters. `total`, `live` and `running` back
/// [`SessionManager::counters`](super::SessionManager::counters).
#[derive(Debug, Default)]
pub(super) struct Counters {
    pub(super) total: AtomicU64,
    pub(super) live: AtomicU64,
    pub(super) running: AtomicU64,
    pub(super) peak_live: AtomicU64,
    pub(super) evictions: AtomicU64,
    pub(super) idle_parks: AtomicU64,
    pub(super) resumes: AtomicU64,
    pub(super) turns_ended: AtomicU64,
    /// `ItemUpserted` events handled by actors.
    pub(super) item_upserts: AtomicU64,
    /// Naming-only turn writes (`WriteCmd::NameTurn`) that failed and were
    /// kept for a retry.
    pub(super) turn_name_failures: AtomicU64,
    /// Item rows handed to the store (after coalescing).
    pub(super) item_writes: AtomicU64,
    /// Coalescing flushes issued.
    pub(super) item_flushes: AtomicU64,
    /// Timed item flushes postponed because the store was behind.
    pub(super) item_flush_deferrals: AtomicU64,
    /// Tool outputs moved out of their item into a blob.
    pub(super) blobs_written: AtomicU64,
}

/// Admission control: how many harnesses may be live / starting at once.
#[derive(Debug)]
pub(super) struct Admission {
    /// One permit per live session (held from admission until its actor
    /// ends), and the queues of the starts waiting for one (`pool.rs`).
    pub(super) live: Arc<LivePool>,
    /// One permit per session whose harness is being opened, people's starts
    /// first, like the live pool (it never evicts: an open ends by itself).
    pub(super) starting: Arc<LivePool>,
    /// Whether the reclaimer task runs (started by the first start that has
    /// to wait).
    reclaimer: std::sync::Once,
}

impl Admission {
    /// A session may have become an eviction victim (it turned idle, its
    /// background work ended, nothing pins it any more): the reclaimer
    /// looks again if anyone waits. O(1).
    pub(super) fn maybe_victim(&self) {
        self.live.kick();
    }

    /// Starts the reclaimer once.
    pub(super) fn ensure_reclaimer(&self, env: &Arc<Env>) {
        self.reclaimer
            .call_once(|| super::admission::spawn_reclaimer(env));
    }
}

pub(super) struct Env {
    pub(super) deps: Deps,
    pub(super) drivers: DriverRegistry,
    pub(super) attachments: crate::attachments::Attachments,
    pub(super) worktrees: Arc<WorktreeService>,
    pub(super) index: Index,
    pub(super) jobs: super::jobs::Pool,
    pub(super) held_input_pool: Arc<AtomicU64>,
    pub(super) non_person_held_input_pool: Arc<AtomicU64>,
    pub(super) admission: Admission,
    pub(super) counters: Counters,
    /// Shared best-effort tap for human turn starts.
    pub(super) turn_signal_tap: super::TurnSignalTap,
    /// Shared best-effort tap for completed human turns.
    pub(super) ingest_tap: super::IngestTap,
    /// Set once shutdown begins: no new sessions, admission waiters bail out.
    pub(super) closing: AtomicBool,
    pub(super) shutdown_cutoff: OnceLock<tokio::time::Instant>,
    /// Idempotent creates currently executing in this process.
    pub(super) inflight_ops: Mutex<HashSet<OperationId>>,
    /// Sessions whose reopen waits for the store or for a live session: a
    /// stop of the session cancels the wait instead of finding it "starting".
    pub(super) queued_opens: Mutex<HashMap<SessionId, CancellationToken>>,
    /// Cut turns that automatic recovery must still continue. `None`: not known yet.
    pub(super) restart_turns: super::interrupted::RestartTurns,
    /// The reopens and stops of each session that did not end yet.
    pub(super) reopen_lines: Mutex<HashMap<SessionId, super::admission::ReopenLine>>,
    tab_reads: Mutex<HashMap<SessionId, Weak<AtomicBool>>>,
    /// The delegation broker's hooks, registered once after construction
    /// (the broker needs the manager, so the manager cannot take it).
    pub(super) hooks: OnceLock<SharedHooks>,
    pub(super) scheduled: OnceLock<Weak<ScheduledSendService>>,
    /// One lock per worktree whose tabs are being reordered (see
    /// [`Env::tab_lock`]).
    pub(super) tab_locks: Mutex<HashMap<WorktreeId, Arc<tokio::sync::Mutex<()>>>>,
    /// One lock per parent whose delegate siblings are being reordered.
    pub(super) delegate_locks: Mutex<HashMap<SessionId, Arc<tokio::sync::Mutex<()>>>>,
    pub(super) lineage_route_permits: Mutex<HashMap<SessionId, Arc<tokio::sync::Semaphore>>>,
    /// Skills and commands: the shared cache, revisions and workers.
    pub(super) commands: CommandHub,
    /// Restarts under way that reset a model or effort (see
    /// `settings::ResetHints`).
    pub(super) resets: super::settings::ResetHints,
    /// How recorded implement attempts (`PlanImplement::attempt`) ended, by
    /// session, for the answers that wait for them (`Env::wait_for_attempt`).
    /// Kept only for that bounded wait: a timer drops entries older than
    /// `ATTEMPT_RETAIN`. Nothing about an attempt outlives the daemon: its
    /// notice (`attempt_notice`) is best effort on the event stream, and
    /// after a restart the session's plan tells the rest.
    pub(super) implement_attempts: Mutex<HashMap<SessionId, Vec<ImplementAttempt>>>,
    /// The sessions a fork or a compaction holds (see `source_use`).
    pub(super) source_uses: super::source_use::SourceUses,
    pub(super) unconfirmed_managed_stdio: Mutex<HashSet<SessionId>>,
    pub(super) restart_dispatches: Mutex<Vec<super::recovery::RestartDispatches>>,
    pub(super) repair_attempts: super::repair::Attempts,
    #[cfg(test)]
    pub(super) repair_claim_pause: Mutex<Option<fleet_store::forks::CommitPause>>,
    pub(super) compaction_releases: super::compact::CompactionReleases,
    pub(super) model_choice_fences: Mutex<HashMap<SessionId, super::choice::ChoiceFence>>,
    pub(super) model_choice_restores: Mutex<HashSet<SessionId>>,
    pub(super) acp_unsent: Arc<Mutex<HashMap<NativeKey, OperationId>>>,
    pub(super) acp_attempts: Arc<super::acp::RecoveryAttempts>,
    pub(super) acp_recovery: Arc<tokio::sync::Notify>,
    /// Handoff context sends a harness definitely refused whose cleared
    /// `due_sent` the store would not take (the actor then stopped): the
    /// next open of the session still owes that context. In memory only;
    /// after a restart the send counts as unknown (at most once).
    pub(super) refused_handoff_sends: Mutex<HashSet<(SessionId, fleet_core::ItemId)>>,
    /// Pauses `Env::wait_for_attempt` right before its barrier.
    #[cfg(test)]
    pub(crate) barrier_gate: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) before_settings_edit: crate::test_gate::Gate,
    /// Pauses `Env::respond_live` after the actor answered, before it reads
    /// the row.
    #[cfg(test)]
    pub(crate) answered_gate: crate::test_gate::Gate,
    /// Pauses `Env::respond_live` after an answer recorded a plan to
    /// implement on the next open, before that open.
    #[cfg(test)]
    pub(crate) implement_gate: crate::test_gate::Gate,
    /// Pauses the open that implements a recorded plan after its durable
    /// claim, before the harness is asked.
    #[cfg(test)]
    pub(crate) implement_claim_gate: crate::test_gate::Gate,
    /// Pauses `Env::respond` after it read the row, before it picks the
    /// live or the cold path.
    #[cfg(test)]
    pub(crate) respond_gate: crate::test_gate::Gate,
    /// Pauses `Actor::record_implement` after the record is stored, before
    /// the actor parks.
    #[cfg(test)]
    pub(crate) record_gate: crate::test_gate::Gate,
    /// Fails the park after an answer recorded a plan to implement.
    #[cfg(test)]
    pub(crate) fail_park: crate::test_gate::FailOnce,
    /// Fails the store write that claims a recorded plan.
    #[cfg(test)]
    pub(crate) fail_claim: crate::test_gate::FailOnce,
    /// Drops the session's queued row writes (`Actor::persist_nowait`), as
    /// a crash before they commit does.
    #[cfg(test)]
    pub(crate) drop_queued_writes: crate::test_gate::Switch,
    #[cfg(test)]
    pub(crate) local_end_batch_gate: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) turn_settlement_gate: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) background_expiry_committed: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) before_expiry_projection: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) handoff_echo_write: crate::test_gate::Gate,
    /// Pauses a turn start right before its last checks (the turn's own
    /// guard and its riders'), after every preparation wait
    /// (`SessionManager::turn_checks_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) turn_checks_pause: TestPause,
    /// Pauses a turn start after its last checks ran, before the authority
    /// generation is compared (`SessionManager::verdicts_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) verdicts_pause: TestPause,
    /// Pauses a turn start right before the harness is asked
    /// (`SessionManager::dispatch_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) dispatch_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) compaction_preflight_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) compaction_marker_write_pause: TestPause,
    #[cfg(test)]
    pub(crate) lose_submission_ack: AtomicBool,
    /// Pauses a fork after admission, before it holds its source
    /// (`SessionManager::fork_admitted_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) fork_admitted_pause: TestPause<tokio::time::Instant>,
    /// Pauses a fork that holds its source, before the native fork
    /// (`SessionManager::fork_held_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) fork_held_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) fork_copy_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) fork_restore_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) fork_write_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) fork_commit_pauses: Mutex<HashMap<SessionId, fleet_store::forks::CommitPause>>,
    #[cfg(feature = "test-support")]
    pub(crate) turn_end_pause: TestPause,
    /// Pauses a turn's end right after the session reads idle
    /// (`SessionManager::turn_idle_pause`).
    #[cfg(feature = "test-support")]
    pub(crate) turn_idle_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) checkpoint_retry_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) checkpoint_proof_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) checkpoint_exit_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) slot_released_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(super) close_pauses: ClosePauses,
    /// Tells an integration test that a live settings edit is in a session
    /// actor's queue (`SessionManager::edit_queued`).
    #[cfg(feature = "test-support")]
    pub(crate) edit_queued: QueuedProbe,
    #[cfg(feature = "test-support")]
    pub(crate) force_reopen: AtomicBool,
    /// Fails the next handoff record write (`due_sent`) as a store error.
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_writes: std::sync::atomic::AtomicBool,
    /// Fails the next handoff context build.
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_context: std::sync::atomic::AtomicBool,
    /// Fails the next store read of an owed handoff (its delivery proof or
    /// its stopped work).
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_reads: std::sync::atomic::AtomicBool,
    /// Fails the next row write of a handoff edit (queue or cancel).
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_edit: std::sync::atomic::AtomicBool,
    /// How many writes of a refused context send (`due_sent` cleared) to fail.
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_settle: std::sync::atomic::AtomicUsize,
    /// How many handoff commits (the target row and its transition) to fail.
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_commit: std::sync::atomic::AtomicUsize,
    /// Pauses a send between the actor's `Reopen` for a handoff and the park.
    #[cfg(feature = "test-support")]
    pub(crate) handoff_park_pause: TestPause,
    #[cfg(feature = "test-support")]
    pub(crate) fail_handoff_checkpoint_lookup: std::sync::atomic::AtomicBool,
    /// Pauses the actor's park decision (`Command::HandoffPark`) after it
    /// took the command, before it applies the queued harness events and
    /// checks the sender's reach.
    #[cfg(feature = "test-support")]
    pub(crate) handoff_park_decide_pause: TestPause,
    /// Pauses a forced queue that keeps a pending force's list, between the
    /// row it read and its serialized edit.
    #[cfg(feature = "test-support")]
    pub(crate) handoff_inherit_pause: TestPause,
    /// Pauses a handoff close after its reach check, before its final drain.
    #[cfg(feature = "test-support")]
    pub(crate) handoff_final_drain_pause: TestPause,
    /// Pauses a handoff open's actor right before its commit checks.
    #[cfg(feature = "test-support")]
    pub(crate) handoff_commit_pause: TestPause,
    /// Every session actor this daemon started, so a test can stop them
    /// as a crash does (`Sessions::halt_actors`).
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) actor_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// Pauses an in-place implementation after its claim is stored, before
    /// the turn is sent.
    #[cfg(test)]
    pub(crate) in_place_claim_gate: crate::test_gate::Gate,
    /// Fails the store write that settles an in-place claim.
    #[cfg(test)]
    pub(crate) fail_settle_claim: crate::test_gate::FailOnce,
    /// Pauses the open that `Env::wait_for_attempt` starts for a recorded
    /// plan, in its task, before it opens anything.
    #[cfg(test)]
    pub(crate) implement_open_gate: crate::test_gate::Gate,
    /// Makes the first turn of an open return `Reopen` (nothing sent), as a
    /// process a neighbour lowered before the session bound it does.
    #[cfg(test)]
    pub(crate) reopen_first_turn: crate::test_gate::FailOnce,
    #[cfg(test)]
    pub(crate) fail_restart_target_read: crate::test_gate::FailOnce,
    #[cfg(test)]
    pub(crate) close_started_gate: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) before_actor_mailbox_close: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) after_actor_mailbox_close: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) scheduled_waiting_for_actor: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) before_owned_input_commit: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) before_first_turn_dispatch: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) scheduled_command_queued: crate::test_gate::Gate,
    /// Pauses `Env::open_again` after the park and before it claims the
    /// session again.
    #[cfg(test)]
    pub(crate) reopen_gate: crate::test_gate::Gate,
    /// Fails that open, before it opens anything, with a long message that
    /// holds control characters.
    #[cfg(test)]
    pub(crate) fail_implement_open: crate::test_gate::FailOnce,
    /// Panics that open's task, before it opens anything.
    #[cfg(test)]
    pub(crate) panic_implement_open: crate::test_gate::FailOnce,
    /// Pauses a cold open of a session right after it was admitted (the
    /// row still reads as it did before the reopen).
    #[cfg(test)]
    pub(crate) open_gate: crate::test_gate::Gate,
    /// Pauses a cold open right after the row reads `starting`, before the
    /// harness is started. Re-arm it to pause before the Idle phase is published.
    #[cfg(test)]
    pub(crate) starting_gate: crate::test_gate::Gate,
}

/// One finished implement attempt (see `Env::implement_attempts`): its
/// `PlanImplement::attempt`, how it ended, and when.
pub(super) type ImplementAttempt = (u64, AttemptOutcome, std::time::Instant);

/// A probe an integration test arms for one session: it is told once a
/// command for that session is in the actor's queue.
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct QueuedProbe(Mutex<HashMap<SessionId, tokio::sync::oneshot::Sender<()>>>);

#[cfg(feature = "test-support")]
impl QueuedProbe {
    /// Arms the probe for `session`'s next command: the receiver resolves
    /// once it is queued.
    pub fn arm(&self, session: SessionId) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.0.lock().insert(session, tx);
        rx
    }

    pub(crate) fn fire(&self, session: SessionId) {
        if let Some(tx) = self.0.lock().remove(&session) {
            let _ = tx.send(());
        }
    }
}

/// A pause an integration test arms for one session: the code under test
/// stops there once, tells the test, and goes on when the test releases it.
#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct TestPause<T = ()>(Mutex<HashMap<SessionId, TestPauseArmed<T>>>);

#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct ClosePauses {
    pub observed: TestPause,
    pub retrying: TestPause,
    pub job_inspection: TestPause,
    pub job_closing: TestPause,
    pub close_accepted: TestPause,
    pub tree_stop: TestPause,
    pub tree_accepted: TestPause,
    pub forced_close: TestPause,
    pub job_index: TestPause,
    pub job_check: TestPause,
    pub job_start: Arc<TestPause>,
    pub job_reply: TestPause<String>,
}

#[cfg(feature = "test-support")]
impl<T> Default for TestPause<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

#[cfg(feature = "test-support")]
type TestPauseArmed<T> = (
    tokio::sync::oneshot::Sender<T>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(feature = "test-support")]
impl<T> TestPause<T> {
    /// Arms the pause for `session`'s next pass: `(reached, release)`.
    pub fn arm(
        &self,
        session: SessionId,
    ) -> (
        tokio::sync::oneshot::Receiver<T>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (release, release_rx) = tokio::sync::oneshot::channel();
        self.0.lock().insert(session, (reached_tx, release_rx));
        (reached, release)
    }

    pub(crate) async fn pause_with(&self, session: SessionId, value: T) {
        let _ = self.released(session, value).await;
    }

    pub(crate) async fn released(&self, session: SessionId, value: T) -> bool {
        let armed = self.0.lock().remove(&session);
        if let Some((reached, release)) = armed {
            let _ = reached.send(value);
            return release.await.is_ok();
        }
        true
    }
}

#[cfg(feature = "test-support")]
impl TestPause {
    pub(crate) async fn pause(&self, session: SessionId) {
        self.pause_with(session, ()).await;
    }
}

/// Whether a mode change from `before` to `after` lowers the session's
/// autonomy.
fn lowers(before: PermissionMode, after: PermissionMode) -> bool {
    after != before && after.within(before)
}

/// How a recorded implement attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AttemptOutcome {
    /// The implementation was handed to the harness.
    Implemented,
    /// Nothing was handed over (the start was refused before anything
    /// started, or the record was dropped): the plan waits for an answer
    /// again, or the person settled it.
    OfferedAgain,
    /// The harness may or may not have taken the implementation.
    StartUnknown,
}

/// How long `Env::implement_attempts` keeps an outcome: far longer than an
/// answer waits for it.
const ATTEMPT_RETAIN: std::time::Duration = std::time::Duration::from_secs(300);

/// The session notice an implement attempt ends with. Its code says how it
/// ended, and its message names the attempt, so a caller whose answer
/// reported `pending` can learn the outcome. Best effort: a caller that
/// missed it (a restart, a dropped subscription) reads the session's plan
/// instead.
pub(super) fn attempt_notice(outcome: AttemptOutcome, attempt: u64) -> fleet_core::event::Notice {
    use fleet_core::event::{Notice, Severity};
    let (severity, code, what) = match outcome {
        AttemptOutcome::Implemented => (
            Severity::Info,
            "plan_implemented",
            "the approved plan was handed to the agent",
        ),
        AttemptOutcome::OfferedAgain => (
            Severity::Warning,
            "plan_offered_again",
            "the plan was not implemented; answer it again if the session still offers it",
        ),
        AttemptOutcome::StartUnknown => (
            Severity::Warning,
            "plan_start_unknown",
            "the implementation may not have started: check the session before you ask for it again",
        ),
    };
    Notice {
        severity,
        code: code.into(),
        message: format!("implement attempt {attempt}: {what}"),
        limit: None,
        compaction: None,
    }
}

pub(super) fn managed_stdio_exit_error() -> ServiceError {
    ServiceError::unavailable("The managed stdio MCP server did not confirm exit.")
}

impl Env {
    pub(super) fn require_managed_stdio_exit(&self, id: SessionId) -> ServiceResult<()> {
        if self.unconfirmed_managed_stdio.lock().contains(&id) {
            return Err(managed_stdio_exit_error());
        }
        Ok(())
    }

    pub(super) fn scheduled(&self) -> Option<Arc<ScheduledSendService>> {
        self.scheduled.get().and_then(Weak::upgrade)
    }

    pub(super) fn usage_mark(&self, id: SessionId) -> Option<UsageMark> {
        self.scheduled().map(|scheduled| scheduled.usage_mark(id))
    }

    pub(super) async fn supersede_usage_resume(&self, id: SessionId, before: Option<UsageMark>) {
        if let (Some(before), Some(scheduled)) = (before, self.scheduled()) {
            scheduled.supersede_usage_resume(id, before).await;
        }
    }

    /// A live session's mode went from `before` to `after`: if that lowered
    /// it, the authority generation moves. Called under the
    /// row lock, right after the change, so no reader sees the lower mode
    /// before the generation moved.
    pub(super) fn mode_changed(
        &self,
        live: &super::index::Live,
        before: PermissionMode,
        row: &fleet_core::model::Session,
    ) {
        let after = row.permission_mode;
        if lowers(before, after) {
            self.jobs.revoke(live.id);
            self.deps.credentials.floor_lowered();
        } else if before != after && row.reopen_mode() == PermissionMode::FullAccess {
            live.jobs_revoked.store(false, Ordering::Release);
        }
    }

    /// A cold session's mode goes from `before` to `after` in a store
    /// write: if that lowers it, the lowering is marked in progress until
    /// the returned value is dropped, after the write, so no
    /// guard that read the old row can settle meanwhile.
    pub(super) fn cold_lowering(
        &self,
        before: PermissionMode,
        after: PermissionMode,
    ) -> ServiceResult<Option<crate::credentials::ColdLowering>> {
        if lowers(before, after) {
            self.deps.credentials.cold_lowering().map(Some)
        } else {
            Ok(None)
        }
    }

    /// How attempt `attempt` of session `id` ended, if it did and the
    /// outcome is still kept.
    pub(super) fn attempt_outcome(&self, id: SessionId, attempt: u64) -> Option<AttemptOutcome> {
        self.implement_attempts
            .lock()
            .get(&id)
            .and_then(|kept| kept.iter().find(|(a, _, _)| *a == attempt))
            .map(|(_, outcome, _)| *outcome)
    }

    /// Notes how attempt `attempt` of session `id` ended, for the answers
    /// that wait for it. The first note keeps a pruning timer going while
    /// any outcome is kept.
    pub(super) fn note_attempt(
        self: &Arc<Self>,
        id: SessionId,
        attempt: u64,
        outcome: AttemptOutcome,
    ) {
        let arm = {
            let mut attempts = self.implement_attempts.lock();
            let was_empty = attempts.is_empty();
            let kept = attempts.entry(id).or_default();
            kept.retain(|(a, _, _)| *a != attempt);
            kept.push((attempt, outcome, std::time::Instant::now()));
            was_empty
        };
        if !arm {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let env = Arc::downgrade(self);
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(ATTEMPT_RETAIN).await;
                let Some(env) = env.upgrade() else { return };
                if env.prune_attempts() {
                    return;
                }
            }
        });
    }

    /// Drops outcomes older than `ATTEMPT_RETAIN`; `true` when none is left
    /// (the timer stops; the next note starts it again).
    fn prune_attempts(&self) -> bool {
        let now = std::time::Instant::now();
        let mut attempts = self.implement_attempts.lock();
        attempts.retain(|_, kept| {
            kept.retain(|(_, _, at)| now.duration_since(*at) < ATTEMPT_RETAIN);
            !kept.is_empty()
        });
        attempts.is_empty()
    }

    pub(super) fn tab_closed(&self, id: SessionId, hide: bool) -> Arc<AtomicBool> {
        let mut tabs = self.tab_reads.lock();
        if let Some(flag) = tabs.get(&id).and_then(Weak::upgrade)
            && (!hide || flag.swap(true, Ordering::AcqRel))
        {
            return flag;
        }
        if tabs.len() == tabs.capacity() {
            tabs.retain(|_, flag| flag.strong_count() > 0);
        }
        let flag = Arc::new(AtomicBool::new(hide));
        tabs.insert(id, Arc::downgrade(&flag));
        flag
    }

    pub(super) fn new(
        deps: Deps,
        drivers: DriverRegistry,
        worktrees: Arc<WorktreeService>,
    ) -> Arc<Self> {
        let limits = deps.limits.current();
        let jobs = super::jobs::Pool::new(deps.supervisor.clone(), &deps.shutdown);
        Arc::new(Self {
            admission: Admission {
                live: LivePool::new(limits.max_live_sessions),
                starting: LivePool::new(limits.max_starting),
                reclaimer: std::sync::Once::new(),
            },
            attachments: crate::attachments::Attachments::new(&deps.paths),
            queued_opens: Mutex::new(HashMap::new()),
            restart_turns: Mutex::new(Some(HashSet::new())),
            reopen_lines: Mutex::default(),
            tab_reads: Mutex::default(),
            index: Index::with_jobs(jobs.clone()),
            jobs,
            deps,
            drivers,
            worktrees,
            counters: Counters::default(),
            turn_signal_tap: super::TurnSignalTap::default(),
            ingest_tap: super::IngestTap::default(),
            closing: AtomicBool::new(false),
            shutdown_cutoff: OnceLock::new(),
            inflight_ops: Mutex::new(HashSet::new()),
            hooks: OnceLock::new(),
            scheduled: OnceLock::new(),
            tab_locks: Mutex::new(HashMap::new()),
            delegate_locks: Mutex::new(HashMap::new()),
            lineage_route_permits: Mutex::default(),
            commands: CommandHub::default(),
            resets: super::settings::ResetHints::default(),
            implement_attempts: Mutex::new(HashMap::new()),
            source_uses: super::source_use::SourceUses::default(),
            unconfirmed_managed_stdio: Mutex::default(),
            held_input_pool: Arc::default(),
            non_person_held_input_pool: Arc::default(),
            restart_dispatches: Mutex::default(),
            repair_attempts: super::repair::Attempts::default(),
            #[cfg(test)]
            repair_claim_pause: Mutex::new(None),
            compaction_releases: super::compact::CompactionReleases::default(),
            model_choice_fences: Mutex::default(),
            model_choice_restores: Mutex::default(),
            acp_unsent: Arc::default(),
            acp_attempts: Arc::default(),
            acp_recovery: Arc::default(),
            refused_handoff_sends: Mutex::default(),
            #[cfg(test)]
            barrier_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            before_settings_edit: crate::test_gate::Gate::default(),
            #[cfg(test)]
            answered_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            implement_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            implement_claim_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            respond_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            record_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            fail_park: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            fail_claim: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            drop_queued_writes: crate::test_gate::Switch::default(),
            #[cfg(test)]
            local_end_batch_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            turn_settlement_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            background_expiry_committed: crate::test_gate::Gate::default(),
            #[cfg(test)]
            before_expiry_projection: crate::test_gate::Gate::default(),
            #[cfg(test)]
            handoff_echo_write: crate::test_gate::Gate::default(),
            #[cfg(feature = "test-support")]
            turn_checks_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            verdicts_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            dispatch_pause: TestPause::default(),
            #[cfg(test)]
            lose_submission_ack: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            compaction_preflight_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            compaction_marker_write_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_admitted_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_held_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_copy_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_restore_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_write_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fork_commit_pauses: Mutex::new(HashMap::new()),
            #[cfg(feature = "test-support")]
            turn_end_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            turn_idle_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            checkpoint_retry_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            checkpoint_proof_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            checkpoint_exit_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            slot_released_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            close_pauses: ClosePauses::default(),
            #[cfg(feature = "test-support")]
            edit_queued: QueuedProbe::default(),
            #[cfg(feature = "test-support")]
            force_reopen: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            fail_handoff_writes: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            fail_handoff_commit: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            fail_handoff_edit: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            fail_handoff_context: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            fail_handoff_reads: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            fail_handoff_settle: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            handoff_park_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            fail_handoff_checkpoint_lookup: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            handoff_park_decide_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            handoff_inherit_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            handoff_final_drain_pause: TestPause::default(),
            #[cfg(feature = "test-support")]
            handoff_commit_pause: TestPause::default(),
            #[cfg(any(test, feature = "test-support"))]
            actor_tasks: Mutex::new(Vec::new()),
            #[cfg(test)]
            in_place_claim_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            fail_settle_claim: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            implement_open_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            reopen_first_turn: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            fail_restart_target_read: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            close_started_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            before_actor_mailbox_close: crate::test_gate::Gate::default(),
            #[cfg(test)]
            after_actor_mailbox_close: crate::test_gate::Gate::default(),
            #[cfg(test)]
            scheduled_waiting_for_actor: crate::test_gate::Gate::default(),
            #[cfg(test)]
            before_owned_input_commit: crate::test_gate::Gate::default(),
            #[cfg(test)]
            before_first_turn_dispatch: crate::test_gate::Gate::default(),
            #[cfg(test)]
            scheduled_command_queued: crate::test_gate::Gate::default(),
            #[cfg(test)]
            reopen_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            fail_implement_open: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            panic_implement_open: crate::test_gate::FailOnce::default(),
            #[cfg(test)]
            open_gate: crate::test_gate::Gate::default(),
            #[cfg(test)]
            starting_gate: crate::test_gate::Gate::default(),
        })
    }

    /// The registered hooks, if any.
    pub(super) fn hooks(&self) -> Option<&SharedHooks> {
        self.hooks.get()
    }

    pub(super) fn store(&self) -> &Store {
        &self.deps.store
    }

    pub(super) fn bus(&self) -> &EventBus {
        &self.deps.bus
    }

    pub(super) fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire) || self.deps.shutdown.is_cancelled()
    }

    pub(super) fn check_open(&self) -> ServiceResult<()> {
        if self.is_closing() {
            Err(ServiceError::shutting_down())
        } else {
            Ok(())
        }
    }

    /// Reserves `id` for the caller; `Err` carries what already occupies it.
    pub(super) fn claim(self: &Arc<Self>, id: SessionId) -> Result<Claim, Slot> {
        self.claim_for(id, false)
    }

    /// The slot of `id`, for a start or a stop. A claim that only writes a notice is waited out,
    /// until `until` at most, and the slot is read again. So the caller checks the state after it.
    pub(super) async fn slot(&self, id: SessionId, until: tokio::time::Instant) -> Option<Slot> {
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let slot = self.index.get(id);
            if !matches!(&slot, Some(Slot::Opening(claim)) if claim.notice)
                || tokio::time::timeout_at(until, changed).await.is_err()
            {
                return slot;
            }
        }
    }

    pub(super) fn claim_for(self: &Arc<Self>, id: SessionId, notice: bool) -> Result<Claim, Slot> {
        let generation = self.index.try_claim(id, notice)?;
        Ok(Claim {
            env: Arc::clone(self),
            id,
            generation,
            armed: true,
        })
    }
}

impl std::fmt::Debug for Env {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Env")
            .field("index", &self.index)
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

/// A reserved index slot; released on drop unless promoted to a live entry.
#[derive(Debug)]
pub(super) struct Claim {
    env: Arc<Env>,
    id: SessionId,
    pub(super) generation: super::index::Generation,
    armed: bool,
}

impl Claim {
    /// Hands the slot to a live actor; dropping the claim no longer releases it.
    pub(super) fn promote(mut self, live: Arc<super::index::Live>) -> bool {
        self.armed = !self.env.index.promote(self.id, live);
        !self.armed
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if self.armed {
            // A reopen dropped while it waited did not take its entry back.
            self.env.queued_opens.lock().remove(&self.id);
            self.env.index.release_opening(self.id, &self.generation);
            if let Some(hooks) = self.env.hooks() {
                hooks.claim_released(self.id);
            }
        }
    }
}

/// A session's claim on its working directory, from before it waits for
/// admission until its harness is gone.
///
/// For a session in a worktree this owns the [`WorktreeLease`] (taken
/// *before* the cwd is resolved or admission is awaited, so a removal can
/// neither slip in while the session queues nor while its harness runs) and a
/// registration that lets a forced removal cancel the session while it is
/// still queued or opening. Both are released on drop, however the session
/// ends (admission failure, open failure, park, stop, exit).
pub(super) struct Hold {
    env: Arc<Env>,
    // `Option` so `Drop` can release the lease before announcing the release.
    lease: Option<WorktreeLease>,
    key: Option<u64>,
    cancel: CancellationToken,
}

impl Hold {
    /// Cancelled when the worktree is being force-removed under this session.
    pub(super) fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// The leased checkout, if the session is bound to a worktree.
    pub(super) fn leased_path(&self) -> Option<&std::path::Path> {
        self.lease.as_ref().map(WorktreeLease::path)
    }

    /// The worktree covering this hold, if it is a fleet-owned checkout.
    pub(super) fn worktree_id(&self) -> Option<WorktreeId> {
        self.lease.as_ref().map(WorktreeLease::id)
    }

    /// Records the owning project (for `live_in_project`).
    pub(super) fn set_project(&self, project: Option<ProjectId>) {
        if let Some(key) = self.key {
            self.env.index.set_hold_project(key, project);
        }
    }
}

impl std::fmt::Debug for Hold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hold")
            .field("lease", &self.lease)
            .finish_non_exhaustive()
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        // Lease first: whoever is woken by the unregistration (a forced
        // removal waiting for the worktree to empty) must see it released.
        drop(self.lease.take());
        if let Some(key) = self.key {
            self.env.index.unregister_hold(key);
        }
    }
}

impl Env {
    /// Takes the hold for a session that will run in `worktree` (or in a bare
    /// cwd when `None`). Fails if the worktree is gone, not ready, or being
    /// removed.
    pub(super) fn hold(self: &Arc<Self>, worktree: Option<WorktreeId>) -> ServiceResult<Hold> {
        let lease = worktree.map(|id| self.worktrees.lease(id)).transpose()?;
        Ok(self.hold_with_lease(lease))
    }

    /// Canonicalizes a cwd, then holds its owned checkout for admission,
    /// opening, and the harness lifetime. Returns the canonical cwd itself so
    /// callers preserve a subdirectory instead of substituting the checkout
    /// root.
    pub(super) async fn hold_for_cwd(
        self: &Arc<Self>,
        cwd: &Path,
    ) -> ServiceResult<(Hold, PathBuf)> {
        self.hold_for_cwd_preflight(cwd, false).await
    }

    pub(super) async fn hold_for_cwd_preflight(
        self: &Arc<Self>,
        cwd: &Path,
        handoff: bool,
    ) -> ServiceResult<(Hold, PathBuf)> {
        let check_error = |error: std::io::Error| {
            if handoff {
                super::ops::handoff_cwd_refusal(error.kind())
            } else {
                ServiceError::invalid(format!("cwd {}: {error}", cwd.display()))
            }
        };
        fleet_core::check_local_path(cwd, cfg!(windows), true).map_err(|e| {
            if handoff {
                super::ops::handoff_cwd_refusal(e.kind())
            } else {
                ServiceError::invalid(e.to_string())
            }
        })?;
        let res = crate::projects::canonicalize_path(cwd).await;
        let canonical = res.map_err(check_error)?;
        #[cfg(windows)]
        fleet_core::check_local_path(&canonical, true, true).map_err(|e| {
            if handoff {
                super::ops::handoff_cwd_refusal(e.kind())
            } else {
                ServiceError::invalid(e.to_string())
            }
        })?;
        let metadata = tokio::fs::metadata(&canonical).await.map_err(check_error)?;
        if !metadata.is_dir() {
            if handoff {
                return Err(super::ops::handoff_cwd_refusal(
                    std::io::ErrorKind::NotADirectory,
                ));
            }
            return Err(ServiceError::invalid(format!(
                "cwd {} is not a directory",
                cwd.display()
            )));
        }
        let lease = self.worktrees.lease_cwd(&canonical).await?;
        Ok((self.hold_with_lease(lease), canonical))
    }

    /// Refuses to carry `session`'s conversation (a resume or a fork) into
    /// the fleet checkout `hold` holds when that checkout is not the one the
    /// session ran in. A cwd-only session is matched to its checkout by path
    /// alone, and a reuse gives the same directory to a new task as a new
    /// row, created after the session; carrying the old conversation there
    /// would let it edit and commit on the new task's branch.
    pub(super) async fn refuse_reused_checkout(
        &self,
        hold: &Hold,
        session: &fleet_core::model::Session,
        handoff: bool,
    ) -> ServiceResult<()> {
        if session.worktree_id.is_some() {
            return Ok(());
        }
        let refuse_read = |error| super::ops::cold_open_refusal(session.id, handoff, error);
        let held = hold.worktree_id();
        let reused = match session.checkout {
            // Recorded at admission: the same row, or not the same checkout.
            Some(recorded) => held != Some(recorded),
            // Rows from before it was recorded: a checkout row newer than the
            // session is one a later task reused or recreated.
            None => match held {
                Some(worktree) => {
                    self.worktrees
                        .get(worktree)
                        .await
                        .map_err(refuse_read)?
                        .created_at
                        > session.created_at
                }
                None => false,
            },
        };
        if reused {
            let slug = match held {
                Some(worktree) => self
                    .worktrees
                    .get(worktree)
                    .await
                    .map_err(refuse_read)?
                    .slug
                    .to_string(),
                None => "none".to_owned(),
            };
            return Err(ServiceError::conflict(format!(
                "working directory of session {} now belongs to worktree {slug} (a later task \
                 reused or recreated that checkout); start a new session there instead",
                session.id
            )));
        }
        Ok(())
    }

    fn hold_with_lease(self: &Arc<Self>, lease: Option<WorktreeLease>) -> Hold {
        let cancel = CancellationToken::new();
        let key = lease
            .as_ref()
            .map(|lease| self.index.register_hold(lease.id(), cancel.clone()));
        Hold {
            env: Arc::clone(self),
            lease,
            key,
            cancel,
        }
    }

    /// Whether any session holds `worktree`'s checkout (queued, opening or
    /// live). O(1).
    pub(super) fn live_in_worktree(&self, worktree: WorktreeId) -> bool {
        self.worktrees.lease_count(worktree) > 0
    }
}

/// Admission to run a live harness: a live permit (held until the actor ends)
/// and a starting permit (released once `open` returns). Also keeps the
/// live counter exact via RAII and carries the session's [`Hold`], so the
/// worktree stays leased exactly as long as the harness may run.
#[derive(Debug)]
pub(super) struct Admitted {
    env: Arc<Env>,
    starting: Option<LivePermit>,
    hold: Hold,
    /// Things that live exactly as long as the harness (the gateway route);
    /// released when the actor ends, before the live permit.
    attached: Attachments,
    pub(super) managed_stdio: Option<crate::mcp_servers::stdio::StdioAdmission>,
    /// OAuth MCP routes for the currently configured harness. Replaced only
    /// after a boundary update successfully changes the harness's MCP set.
    mcp_routes: Vec<crate::mcp_servers::McpSessionRoute>,
    // Declared last: released after `Drop::drop` has updated the counters, so
    // a new holder can never push `live` above the limit.
    _live: LivePermit,
}

impl Admitted {
    pub(super) fn new(env: &Arc<Env>, live: LivePermit, starting: LivePermit, hold: Hold) -> Self {
        let now = env.counters.live.fetch_add(1, Ordering::AcqRel) + 1;
        env.counters.peak_live.fetch_max(now, Ordering::Relaxed);
        Self {
            env: Arc::clone(env),
            starting: Some(starting),
            hold,
            attached: Attachments::default(),
            managed_stdio: None,
            mcp_routes: Vec::new(),
            _live: live,
        }
    }

    /// Ties `guard` to the harness's life: it is dropped when this admission
    /// is (the actor ended, or the open failed).
    pub(super) fn attach(&mut self, guard: impl Send + Sync + 'static) {
        self.attached.0.push(Box::new(guard));
    }

    /// Revoke the ended harness's routes before publishing a new endpoint,
    /// while retaining its slot and admission until bookkeeping completes.
    pub(super) fn release_routes(&mut self) {
        if let Some(stdio) = &self.managed_stdio {
            stdio.cancel.cancel();
        }
        self.attached.0.clear();
        self.mcp_routes.clear();
    }

    pub(super) fn mcp_routes(&self) -> &[crate::mcp_servers::McpSessionRoute] {
        &self.mcp_routes
    }

    /// Replaces the OAuth MCP routes currently held for the harness.
    pub(super) fn replace_mcp_routes(&mut self, routes: Vec<crate::mcp_servers::McpSessionRoute>) {
        self.mcp_routes = routes;
    }

    /// Releases the starting permit (the harness finished opening).
    pub(super) fn finish_starting(&mut self) {
        self.starting = None;
    }

    pub(super) fn resume_starting(&mut self, permit: LivePermit) {
        self.starting = Some(permit);
    }

    /// Checkout protected by this admission, including cwd-only sessions.
    pub(super) fn worktree_id(&self) -> Option<WorktreeId> {
        self.hold.worktree_id()
    }

    /// Cancelled when a forced worktree removal asks this session to go away.
    pub(super) fn removal_token(&self) -> CancellationToken {
        self.hold.cancel.clone()
    }

    pub(super) fn check_checkout_available(&self) -> ServiceResult<()> {
        if self.hold.cancel_token().is_cancelled() {
            return Err(ServiceError::unavailable(
                "the worktree is being removed; session start abandoned",
            ));
        }
        if let Some(lease) = &self.hold.lease {
            lease.check_available()?;
        }
        Ok(())
    }
}

/// Guards owned by an [`Admitted`].
#[derive(Default)]
struct Attachments(Vec<Box<dyn std::any::Any + Send + Sync>>);

impl std::fmt::Debug for Attachments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Attachments({})", self.0.len())
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        self.env.counters.live.fetch_sub(1, Ordering::AcqRel);
    }
}
