//! [`CodexSession`]: the [`HarnessSession`] handle and its actor.
//!
//! # Handle contract
//!
//! Most [`HarnessSession`] methods are **enqueue-and-return** (see the trait
//! contract). A method validates against the shared state, reserves a slot in
//! the actor's bounded command queue, and only then, with no `.await` left,
//! mutates the shared state and sends the command. The one `.await` is the
//! slot reservation (bounded by `ENQUEUE_TIMEOUT`, which is below
//! [`HANDLE_CALL_BUDGET`]), so dropping a returned future at any point either
//! leaves everything untouched or has already handed the command to the actor:
//! no reserved-but-unreleased turn slot, no taken-but-unanswered approval.
//! Close signals an absolute deadline outside that queue.
//!
//! All protocol round trips (`turn/start`, `turn/steer`, `turn/interrupt`,
//! the replies to approvals) run in the **actor**, which is also the single
//! reader of the thread's inbox and the single emitter of events (so event
//! order stays faithful). Most RPCs are spawned into a `JoinSet`. The actor
//! owns the start reply futures directly, including during teardown. A failure is
//! reported as events (`TurnEnded{Failed}`, a notice), never as a late error
//! to a caller that has long returned. Session RPCs time out after at most
//! `SESSION_RPC_CAP`, below the daemon's 30 s call timeout, and each step
//! of a teardown after `TEARDOWN_STEP`, so a closing session reports
//! `Exited` only within the shared 40 s Codex grace, including the process stop
//! ladder if the connection closed and delivery of earlier events. An archive
//! that does not answer in time stops nothing: the thread is quarantined and
//! the archive finishes in the background (see `teardown`).
//!
//! # Turn lifecycle
//!
//! `start_turn` marks the turn active *before* the command is queued; the
//! actor announces `TurnStarted` when either `turn/started` or the RPC
//! response is seen first. `turn/completed` is the only authoritative end.
//! `interrupt` revokes pending approvals first, then sends `turn/interrupt`
//! (as soon as the Codex turn id is known: an interrupt racing a still-
//! pending `turn/start` is remembered, not waited for); a watchdog ends the
//! turn itself if Codex never confirms, so exactly one
//! `TurnEnded{Interrupted}` is always produced.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::attachment::AttachmentKind;
use fleet_core::commands::CommandReport;
use fleet_core::event::{
    ContentBlock, Decision, EventKind, Item, Severity, TurnInput, TurnOutcome,
};
use fleet_core::model::{NativeRef, PermissionMode};
use fleet_core::{ItemId, RequestId, TurnId};
use fleet_harness::attachments;
use fleet_harness::sink::{EventSink, HarnessEvent, SinkClosed, TurnEnqueueFence};
use fleet_harness::spi::{OpenCheck, check_admission};
use fleet_harness::tools::{ToolCallCtx, ToolHost, ToolOutput};
use fleet_harness::{AuthorityEpoch, CloseMode, HANDLE_CALL_BUDGET, HarnessError, HarnessSession};
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::connection::{Connection, HistoryBoundary, Inbound, Submitted, ThreadInbox};
use crate::engine::{
    Action, ActiveTurn, ClaimedAnswer, Engine, PROMPT_OWNER_LIMIT, Shared, SharedState,
    TEARDOWN_EVENTS, notice,
};
use crate::error::CodexError;
use crate::mapping::ModePolicies;
use crate::plan_mode::{DEFAULT_MODE_DEVELOPER_INSTRUCTIONS, ProposalMode, plan_turn_instructions};
use crate::pool::{Lease, ProcessFloor, ProcessStop, Quarantine};
#[cfg(unix)]
use crate::process::SpawnProfile;
use crate::protocol::RequestId as WireId;
use crate::protocol::envelope::RpcError;
use crate::protocol::methods::{client, content_free_notification, notification};
use crate::protocol::requests::{
    CollaborationMode, CollaborationSettings, ReasoningSummary, SkillsListParams,
    SkillsListResponse, ThreadIdParams, TurnInterruptParams, TurnStartParams, TurnStartResponse,
    TurnSteerParams, UserInput,
};
use crate::protocol::server_requests::dynamic_tool_failure;
use crate::skills::{self, Refresh};

/// Longest a handle method waits for room in the command queue. Below
/// [`HANDLE_CALL_BUDGET`], so a full queue is reported as an error instead of
/// the daemon dropping the future.
pub(crate) const ENQUEUE_TIMEOUT: Duration = Duration::from_secs(4);

/// Upper bound for the RPCs a session runs for its handle (`turn/start`,
/// `turn/steer`, `turn/interrupt`): below the daemon's 30 s call timeout.
pub(crate) const SESSION_RPC_CAP: Duration = Duration::from_secs(25);

/// Longest each step of a teardown waits for the server (learn the turn id,
/// interrupt, archive): at most 6 s, plus the process stop ladder's 9 s,
/// with extra time for shared sessions within the 40 s Codex grace.
pub(crate) const TEARDOWN_STEP: Duration = Duration::from_secs(2);
const EXIT_GRACE: Duration = Duration::from_secs(40);
const TEARDOWN_PROOFS: usize = PROMPT_OWNER_LIMIT + 1;
const COMPACTION_TAIL_BYTES: usize = 1024 * 1024;

/// Pause before the background archive of a quarantined thread is sent again
/// after it failed.
const ARCHIVE_RETRY_PAUSE: Duration = Duration::from_secs(5);

/// Longest a teardown waits for the thread's open lock and the log write (see
/// [`Lease::quarantine`]). After it, a missing lock retires the server, and a
/// late write goes on. Small, so the three
/// teardown steps, this wait and the stop ladder fit the lone session's 16 s.
const QUARANTINE_LOCK_WAIT: Duration = Duration::from_millis(500);

/// A process that drains for longer than this after a quarantine is logged
/// (it is never stopped for this cause: its sessions still run turns).
const LONG_DRAIN: Duration = Duration::from_hours(2);

/// Longest a `skills/list` may take; below the session RPC cap because the
/// answer only feeds a menu.
const SKILLS_TIMEOUT: Duration = Duration::from_secs(15);

/// Dynamic tool calls served at once per session (Claude caps at 16 too).
pub(crate) const MAX_TOOL_CALLS: usize = 16;

/// Steering messages remembered while `turn/start` is still in flight.
const MAX_PENDING_STEERS: usize = 8;

/// Capacity of the handle → actor command queue.
const COMMAND_QUEUE: usize = 64;

const _: () = assert!(ENQUEUE_TIMEOUT.as_millis() < HANDLE_CALL_BUDGET.as_millis());

/// Per-session tunables (copied from the driver config at open).
#[derive(Debug, Clone)]
pub(crate) struct SessionConfig {
    pub policies: ModePolicies,
    pub request_timeout: Duration,
    pub interrupt_grace: Duration,
    pub tool_call_timeout: Duration,
    pub model: Option<String>,
    pub reasoning_effort: Option<String>,
    pub speed: fleet_core::SessionSpeed,
    /// The thread's developer instructions (the session's appended system
    /// prompt), which lead the plan-mode ones (see `plan_mode`).
    pub developer_instructions: Option<String>,
    /// Longest a skill-list refresh is delayed after `skills/changed`.
    pub skills_jitter: Duration,
}

impl SessionConfig {
    /// Timeout of the RPCs run for the handle.
    fn rpc_timeout(&self) -> Duration {
        self.request_timeout.min(SESSION_RPC_CAP)
    }
}

/// Everything `open` hands to a new session.
pub(crate) struct SessionParts {
    pub build_check: Option<OpenCheck>,
    pub lease: Lease,
    pub inbox: ThreadInbox,
    pub sink: EventSink,
    pub mode: PermissionMode,
    pub config: SessionConfig,
    pub host: Option<Arc<dyn ToolHost>>,
    pub fleet_tool_names: Vec<CompactString>,
    /// `NativeRef.extra` of the opened thread (the plugin fingerprint it was
    /// started with); returned by every `native_ref()` so a close does not
    /// erase it.
    pub native_extra: Value,
    /// The thread's working directory (what `skills/list` is asked about).
    pub cwd: String,
    /// Whether the thread loads plugins (`features.plugins`): `skills/list`
    /// lists the ambient plugins' skills either way, so a thread that does
    /// not load them must not offer them (see [`skills::report`]).
    pub plugins_loaded: bool,
    /// The thread has history (resumed, forked or carried over): whether it
    /// is in plan collaboration mode is not known, so the first turn outside
    /// plan mode sends `default` (as Canopy does after a resume).
    pub plan_unknown: bool,
    /// The configured profile and the pool key of the process it got.
    #[cfg(unix)]
    pub install: Arc<(SpawnProfile, SpawnProfile)>,
}

/// Commands from the handle to the actor.
enum Cmd {
    /// A turn whose `turn/start` the handle already sent: the
    /// actor waits for its response.
    StartTurn {
        fleet: TurnId,
        submitted: Result<Submitted, CodexError>,
        deadline: Instant,
    },
    /// A steer the actor sends once the Codex turn id is known, checked
    /// against `epoch` right before it goes; `accepted` answers the handle
    /// then.
    Steer(PendingSteer),
    Interrupt(TurnId),
    /// A `respond` that passed validation; the actor writes the reply.
    Answer {
        request: RequestId,
        answer: ClaimedAnswer,
    },
}

/// Tests find a session's shared state from its handle (see
/// [`test_registry::shared_of`]).
#[cfg(test)]
pub(crate) mod test_registry {
    use std::collections::HashMap;
    use std::sync::{Arc, Weak};

    use fleet_harness::HarnessSession;
    use parking_lot::Mutex;

    use super::{CodexSession, Shared};

    static SESSIONS: Mutex<Option<HashMap<usize, Weak<CodexSession>>>> = Mutex::new(None);

    fn key(session: *const ()) -> usize {
        session as usize
    }

    pub(super) fn record(session: &Arc<CodexSession>) {
        let mut map = SESSIONS.lock();
        map.get_or_insert_with(HashMap::new)
            .insert(key(Arc::as_ptr(session).cast()), Arc::downgrade(session));
    }

    /// The shared state of the Codex session behind `session`.
    pub(crate) fn shared_of(session: &Arc<dyn HarnessSession>) -> Arc<Shared> {
        Arc::clone(&handle_of(session).shared)
    }

    pub(super) fn handle_of(session: &Arc<dyn HarnessSession>) -> Arc<CodexSession> {
        SESSIONS
            .lock()
            .as_ref()
            .and_then(|map| map.get(&key(Arc::as_ptr(session).cast())))
            .and_then(Weak::upgrade)
            .expect("a Codex session opened by this test")
    }

    type Hook = Box<dyn FnOnce() + Send>;

    static START_PICKUP: Mutex<Option<HashMap<usize, tokio::sync::oneshot::Receiver<()>>>> =
        Mutex::new(None);

    pub(super) fn hold_start_pickup(
        session: &Arc<dyn HarnessSession>,
    ) -> tokio::sync::oneshot::Sender<()> {
        let (release, gate) = tokio::sync::oneshot::channel();
        let shared = shared_of(session);
        START_PICKUP
            .lock()
            .get_or_insert_with(HashMap::new)
            .insert(key(Arc::as_ptr(&shared).cast()), gate);
        release
    }

    pub(super) fn start_pickup_gate(
        shared: &Arc<Shared>,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        START_PICKUP
            .lock()
            .as_mut()
            .and_then(|map| map.remove(&key(Arc::as_ptr(shared).cast())))
    }

    static STEER_LOCKED: Mutex<Option<HashMap<usize, Hook>>> = Mutex::new(None);

    /// Runs `hook` once, when a deferred steer of `session` has taken the
    /// state lock: as if it ran while the steer waited for that lock.
    pub(crate) fn on_steer_locked(
        session: &Arc<dyn HarnessSession>,
        hook: impl FnOnce() + Send + 'static,
    ) {
        let shared = shared_of(session);
        STEER_LOCKED
            .lock()
            .get_or_insert_with(HashMap::new)
            .insert(key(Arc::as_ptr(&shared).cast()), Box::new(hook));
    }

    /// Called by the steer task right after it took the state lock.
    pub(super) fn steer_locked(shared: &Arc<Shared>) {
        let hook = STEER_LOCKED
            .lock()
            .as_mut()
            .and_then(|map| map.remove(&key(Arc::as_ptr(shared).cast())));
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// A steer waiting to be sent (see [`Cmd::Steer`]).
struct PendingSteer {
    fleet: TurnId,
    input: Vec<UserInput>,
    /// The input as given, for its attachment bookkeeping once it is sent.
    given: TurnInput,
    epoch: Option<AuthorityEpoch>,
    accepted: tokio::sync::oneshot::Sender<Result<(), HarnessError>>,
}

/// A Codex thread driven as a fleet session.
pub struct CodexSession {
    build_check: Option<OpenCheck>,
    thread_id: String,
    os_pid: Option<u32>,
    /// The sticky floor of the pooled process the thread runs on.
    process_floor: ProcessFloor,
    native_extra: Value,
    shared: Arc<Shared>,
    cmd_tx: mpsc::Sender<Cmd>,
    close_tx: watch::Sender<Option<Instant>>,
    /// The connection, so that a `turn/start` is sent right where its
    /// authority is checked.
    conn: Connection,
    cfg: SessionConfig,
    enqueue: TurnEnqueueFence,
    compact_release: watch::Receiver<Option<fleet_harness::compaction::ThreadCompactionRelease>>,
    history: Arc<HistoryBoundary>,
    #[cfg(unix)]
    install: Arc<(SpawnProfile, SpawnProfile)>,
}

impl fmt::Debug for CodexSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodexSession")
            .field("thread_id", &self.thread_id)
            .finish_non_exhaustive()
    }
}

impl CodexSession {
    /// Spawns the actor for an opened thread and returns its handle.
    pub(crate) fn spawn(parts: SessionParts) -> Arc<Self> {
        let SessionParts {
            build_check,
            lease,
            inbox,
            sink,
            mode,
            config,
            host,
            fleet_tool_names,
            native_extra,
            cwd,
            plugins_loaded,
            plan_unknown,
            #[cfg(unix)]
            install,
        } = parts;
        let thread_id = inbox.thread_id().to_owned();
        let history = Arc::clone(inbox.history());
        let conn = inbox.connection().clone();
        let handle_conn = conn.clone();
        let os_pid = conn.os_pid();
        let process_floor = lease.process_floor();
        let skills_rx = conn.skills_changes();
        let shared = Shared::new(mode, plan_unknown);
        shared.lock().speed = config.speed;
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_QUEUE);
        let (close_tx, close_rx) = watch::channel(None);
        let (compact_proof, compact_release) = watch::channel(None);
        let enqueue = sink.turn_enqueue_fence();
        let mut core = Engine::new(
            &thread_id,
            Arc::clone(&shared),
            fleet_tool_names,
            host.is_some(),
        );
        core.set_rate_limits(conn.rate_limits());
        let actor = Actor {
            build_check: build_check.clone(),
            core,
            inbox,
            sink,
            conn,
            thread_id: thread_id.clone(),
            shared: Arc::clone(&shared),
            cmd_rx,
            close_rx,
            compact_proof,
            compact_close_seen: false,
            compact_process_stop: None,
            host,
            cfg: config.clone(),
            tools: JoinSet::new(),
            tool_wires: std::collections::HashSet::new(),
            tool_cap_reported: false,
            usage_attribution: (None, None),
            usage_rerouted: None,
            rpcs: JoinSet::new(),
            turn_starts: FuturesUnordered::new(),
            steers: Vec::new(),
            interrupt: InterruptState::Idle,
            interrupt_deadline: None,
            out: Vec::with_capacity(8),
            delivery: VecDeque::new(),
            close_replies: CloseReplies::default(),
            closing_turns: std::collections::HashSet::new(),
            saw_end: false,
            teardown_overflow: false,
            gap_notice_sent: false,
            gap_notice_pending: false,
            actions: Vec::new(),
            lease: Some(Arc::new(lease)),
            unload: None,
            skills: Refresh::new(&thread_id, config.skills_jitter),
            skills_rx,
            skills_listening: true,
            skills_seen: None,
            cwd,
            plugins_loaded,
        };
        tokio::spawn(actor.run());
        let session = Arc::new(Self {
            build_check,
            thread_id,
            os_pid,
            process_floor,
            native_extra,
            shared,
            cmd_tx,
            close_tx,
            conn: handle_conn,
            cfg: config,
            enqueue,
            compact_release,
            history,
            #[cfg(unix)]
            install,
        });
        #[cfg(test)]
        test_registry::record(&session);
        session
    }

    /// Reserves a queue slot. The only `.await` of a handle method, and it
    /// happens *before* any state is touched.
    async fn reserve(&self) -> Result<mpsc::Permit<'_, Cmd>, HarnessError> {
        match tokio::time::timeout(ENQUEUE_TIMEOUT, self.cmd_tx.reserve()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(HarnessError::Closed),
            Err(_) => Err(HarnessError::Timeout("session command queue is full")),
        }
    }

    async fn steer_impl(
        &self,
        given: TurnInput,
        epoch: Option<AuthorityEpoch>,
        report: Option<(TurnId, RequestId)>,
    ) -> Result<(), HarnessError> {
        let deadline = tokio::time::Instant::now() + HANDLE_CALL_BUDGET;
        let mut input = to_user_input(&given)?;
        if let Some((_, steer)) = report {
            let [UserInput::Text { text, .. }] = input.as_mut_slice() else {
                return Err(HarnessError::Protocol("report steer must be text".into()));
            };
            *text = format!("{}{steer}]\n{text}", crate::engine::STEER_MARKER);
        }
        let permit = self.reserve().await.map_err(HarnessError::not_dispatched)?;
        let fleet = {
            let st = self.shared.lock();
            if st.closed {
                return Err(HarnessError::Closed.not_dispatched());
            }
            match &st.turn {
                None => {
                    return Err(
                        HarnessError::Protocol("no running turn to steer".to_owned())
                            .not_dispatched(),
                    );
                }
                Some(turn) if report.is_some_and(|(owner, _)| owner != turn.fleet) => {
                    return Err(ended_steer());
                }
                Some(turn) => turn.fleet,
            }
        };
        // The actor resolves the Codex turn id (it may still be in flight),
        // checks the epoch right before it sends the steer, and only then
        // answers. The whole call stays within the call budget:
        // a caller that stops waiting drops `answer`, and the steer is then
        // never sent (the actor sees the closed answer before it submits).
        let (accepted, mut answer) = tokio::sync::oneshot::channel();
        permit.send(Cmd::Steer(PendingSteer {
            fleet,
            input,
            given,
            epoch,
            accepted,
        }));
        if let Ok(answer) = tokio::time::timeout_at(deadline, &mut answer).await {
            return answer.unwrap_or_else(|_| Err(HarnessError::Closed.not_dispatched()));
        }
        // Close first: from here the actor cannot accept the steer. One it
        // accepted just before is reported, since it goes out.
        answer.close();
        answer.try_recv().unwrap_or(Err(HarnessError::Timeout(
            "the steer waited too long for the Codex turn id and was not sent",
        )
        .not_dispatched()))
    }

    /// `turn/start` params from the current mode, model and effort. Called
    /// under the state lock, so the mode a turn is started with is the mode
    /// at the moment the turn was reserved.
    fn turn_params(
        &self,
        st: &SharedState,
        turn: TurnId,
        input: Vec<UserInput>,
    ) -> TurnStartParams {
        let mode = st.mode;
        let policy = self.cfg.policies.get(mode);
        TurnStartParams {
            thread_id: self.thread_id.clone(),
            client_user_message_id: Some(turn),
            input,
            approval_policy: Some(policy.approval),
            approvals_reviewer: Some("user"),
            sandbox_policy: Some(policy.sandbox_policy()),
            collaboration_mode: self.collaboration_mode(st, mode),
            model: st.model_override.clone(),
            effort: st
                .effort_override
                .clone()
                .or_else(|| self.cfg.reasoning_effort.clone()),
            // Unset, `reasoning` items arrive empty: no summary, no content.
            // `auto` costs no measurable output tokens (live, gpt-6.1-sol,
            // codex-cli 0.164.0). Sent on every turn, so a resumed thread
            // gets it too.
            summary: Some(ReasoningSummary::Auto),
            // Explicit default clears a priority tier restored by thread/resume.
            service_tier: match st.speed {
                fleet_core::SessionSpeed::Normal => "default",
                fleet_core::SessionSpeed::Fast => "priority",
                fleet_core::SessionSpeed::Ultrafast => "ultrafast",
            },
        }
    }

    /// The collaboration mode a turn in `mode` carries, as Canopy sends it
    /// (`app-server-client.ts` `startTurn`): in plan mode, `plan` with the
    /// plan-mode developer instructions (a complete plan required while a
    /// proposal is outstanding); on the first turn after it (or after a
    /// resume, when the thread may still be in it), `default` with the
    /// default-mode instructions, once; otherwise nothing.
    fn collaboration_mode(
        &self,
        st: &SharedState,
        mode: PermissionMode,
    ) -> Option<CollaborationMode> {
        let plan = mode == PermissionMode::Plan;
        let model = st
            .model_override
            .clone()
            .or_else(|| self.cfg.model.clone())?;
        // The mode's settings stand in for the turn's own, so the effort the
        // user chose goes along with the model (T3 Code sends it too).
        let settings = |developer_instructions| CollaborationSettings {
            model,
            reasoning_effort: st
                .effort_override
                .clone()
                .or_else(|| self.cfg.reasoning_effort.clone()),
            developer_instructions: Some(developer_instructions),
        };
        if plan {
            let proposal = if st.proposal_outstanding {
                ProposalMode::Required
            } else {
                ProposalMode::Optional
            };
            let instructions =
                plan_turn_instructions(self.cfg.developer_instructions.as_deref(), proposal);
            let settings = settings(Cow::Owned(instructions));
            Some(CollaborationMode {
                mode: "plan",
                settings,
            })
        } else if st.plan_sent {
            // Leaving plan mode: the thread would otherwise stay in it, and
            // an explicit instruction revokes the plan-mode restrictions
            // its history still holds.
            let settings = settings(Cow::Borrowed(DEFAULT_MODE_DEVELOPER_INSTRUCTIONS));
            Some(CollaborationMode {
                mode: "default",
                settings,
            })
        } else {
            None
        }
    }
}

#[async_trait]
impl HarnessSession for CodexSession {
    fn native_ref(&self) -> NativeRef {
        NativeRef {
            id: Some(self.thread_id.clone()),
            extra: self.native_extra.clone(),
        }
    }

    fn start_was_refused(&self, turn: TurnId) -> bool {
        matches!(&self.shared.lock().history_refused_turn, Some((id, _)) if *id == turn)
    }

    fn history_turn_started(&self, turn: TurnId) -> bool {
        self.shared.lock().history_started_turn == Some(turn)
    }

    fn history_turn_closed(&self, turn: TurnId) -> bool {
        self.shared.lock().history_closed_turns.contains(&turn)
    }

    fn os_pid(&self) -> Option<u32> {
        self.os_pid
    }

    async fn wait_history_process_exit(&self) -> bool {
        let mut stop = self.process_floor.stop.clone();
        let result = stop.wait_for(Option::is_some).await;
        matches!(result.as_deref(), Ok(Some(Ok(()))))
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        match self.start_turn_checked(turn, input, None).await {
            Err(HarnessError::NotDispatched(cause)) => Err(*cause),
            result => result,
        }
    }

    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let given = input;
        let input = to_user_input(&given)?;
        let permit = self.reserve().await.map_err(HarnessError::not_dispatched)?;
        // Room on the writer queue too: the last await before the turn goes.
        let slot = self
            .conn
            .reserve()
            .await
            .map_err(|error| HarnessError::from(error).not_dispatched())?;
        // No `.await` from here on: check the authority, reserve
        // the turn and send `turn/start` as one step, so a refusal changes
        // nothing and what goes out is what was checked.
        #[cfg(test)]
        let mut gated = None;
        self.enqueue.commit(turn, || {
            let mut st = self.shared.lock();
            if st.closed {
                return Err(HarnessError::Closed.not_dispatched());
            }
            if st.turn.is_some() {
                return Err(HarnessError::Busy);
            }
            if st.unresolved_prompt_count >= PROMPT_OWNER_LIMIT
                || st.pending_start_reply_count >= PROMPT_OWNER_LIMIT
            {
                return Err(HarnessError::Unavailable(
                    "Codex has too many unresolved turns".to_owned(),
                )
                .not_dispatched());
            }
            check_admission(self.build_check.as_ref())?;
            let params = self.turn_params(&st, turn, input);
            let conn = &self.conn;
            let start = conn.submit_turn_start(slot, &params, turn, epoch.as_ref());
            let submitted = match start {
                Ok(sent) => sent,
                Err(HarnessError::AuthorityChanged) => return Err(HarnessError::AuthorityChanged),
                Err(error) => return Err(error.not_dispatched()),
            };
            let mode_before = Some((st.plan_sent, st.proposal_outstanding));
            if st.mode != PermissionMode::Plan {
                st.proposal_outstanding = false;
            }
            if let Some(mode) = &params.collaboration_mode {
                st.plan_sent = mode.mode == "plan";
            }
            st.attach(&given);
            st.start_echo(turn, given.meta.echo());
            st.start_item = given.meta.echo().map(|id| Item {
                id,
                turn: Some(turn),
                body: fleet_core::event::ItemBody::Message {
                    role: fleet_core::event::Role::User,
                    content: given.content,
                },
                native_id: None,
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            });
            st.turn = Some(ActiveTurn {
                mode_before,
                fleet: turn,
                codex: None,
                started: false,
                provenance: fleet_core::event::Provenance::Human,
                plan: params
                    .collaboration_mode
                    .as_ref()
                    .is_some_and(|m| m.mode == "plan"),
            });
            let cmd = Cmd::StartTurn {
                fleet: turn,
                submitted: Ok(submitted),
                deadline: Instant::now() + self.cfg.rpc_timeout(),
            };
            st.pending_start_reply_count += 1;
            #[cfg(test)]
            if let Some(gate) = test_registry::start_pickup_gate(&self.shared) {
                gated = Some((permit, cmd, gate));
            } else {
                permit.send(cmd);
            }
            #[cfg(not(test))]
            permit.send(cmd);
            Ok(())
        })?;
        #[cfg(test)]
        if let Some((permit, cmd, gate)) = gated {
            tokio::time::timeout(SESSION_RPC_CAP, gate)
                .await
                .unwrap()
                .unwrap();
            permit.send(cmd);
        }
        Ok(())
    }

    async fn compact_thread(
        &self,
        observe: bool,
        admit: fleet_harness::compaction::ThreadCompactionAdmission,
    ) -> Result<fleet_harness::compaction::ThreadCompaction, HarnessError> {
        self.compact_thread_cancellable(observe, &tokio_util::sync::CancellationToken::new(), admit)
            .await
    }

    async fn compact_thread_cancellable(
        &self,
        observe: bool,
        cancel: &tokio_util::sync::CancellationToken,
        admit: fleet_harness::compaction::ThreadCompactionAdmission,
    ) -> Result<fleet_harness::compaction::ThreadCompaction, HarnessError> {
        use fleet_harness::compaction::ThreadCompaction;

        let preflight = Duration::from_secs(4);
        let deadline = Instant::now() + preflight;
        let crate::connection::CompactionReceipt {
            request,
            mut observation,
            enqueued,
        } = tokio::time::timeout_at(deadline, async {
            {
                let state = self.shared.lock();
                if state.closed {
                    return Err(HarnessError::Closed);
                }
                if state.turn.is_some() || state.has_pending() {
                    return Err(HarnessError::Busy);
                }
            }
            let thread = &self.thread_id;
            let revision =
                self.conn
                    .compaction_revision(thread)
                    .ok_or(HarnessError::Unsupported(
                        "Codex thread observation unavailable",
                    ))?;
            let snapshot: Value = self
                .conn
                .read_thread_for_compaction(thread, preflight)
                .await?;
            let snapshot = &snapshot["thread"];
            let quiescent = snapshot["id"].as_str() == Some(thread)
                && snapshot["status"]["type"].as_str() == Some("idle")
                && snapshot["turns"].as_array().is_some_and(|turns| {
                    turns.iter().all(|turn| {
                        matches!(
                            turn["status"].as_str(),
                            Some("completed" | "interrupted" | "failed")
                        )
                    })
                });
            if !quiescent {
                return Err(HarnessError::Busy);
            }
            let slot = self.conn.reserve().await?;
            let mut state = self.shared.lock();
            if Instant::now() >= deadline {
                return Err(HarnessError::Timeout("Codex compaction preflight"));
            }
            if state.closed {
                return Err(HarnessError::Closed);
            }
            if state.turn.is_some() || state.has_pending() {
                return Err(HarnessError::Busy);
            }
            let mut submitted = None;
            admit(Box::new(|| {
                check_admission(self.build_check.as_ref())?;
                submitted = Some(self.conn.submit_compaction(slot, thread, revision)?);
                state.compact_enqueued = true;
                Ok(())
            }))?;
            submitted.ok_or(HarnessError::Unsupported("thread compaction admission"))
        })
        .await
        .map_err(|_| HarnessError::Timeout("Codex compaction preflight"))??;

        let observation_deadline = enqueued + Duration::from_secs(60);
        if observe {
            let response = request.response::<Value>(Duration::from_secs(25));
            tokio::pin!(response);
            let (mut submitted, mut replied) = (false, false);
            let observed = loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break false,
                    seen = &mut observation => break seen.is_ok_and(|when| when <= observation_deadline),
                    () = tokio::time::sleep_until(observation_deadline) => break false,
                    result = &mut response, if !replied => {
                        replied = true;
                        if matches!(result, Err(CodexError::Rpc { .. } | CodexError::Closed(_))) {
                            break false;
                        }
                        submitted = result.is_ok_and(|value| value.as_object().is_some_and(serde_json::Map::is_empty));
                    }
                }
            };
            return Ok(ThreadCompaction {
                submitted,
                observed,
            });
        }
        let submitted = request
            .response::<Value>(Duration::from_secs(25))
            .await
            .is_ok_and(|value| value.as_object().is_some_and(serde_json::Map::is_empty));
        let observed = observation
            .try_recv()
            .is_ok_and(|when| when <= observation_deadline);
        Ok(ThreadCompaction {
            submitted,
            observed,
        })
    }

    fn thread_compaction_writer_gone(&self) -> bool {
        self.compact_release.borrow().is_some()
    }

    fn set_thread_compaction_marker(&self, held: bool) {
        self.history.set_marker_held(held);
    }

    fn thread_compaction_gap(&self) -> Option<fleet_harness::compaction::ThreadCompactionGap> {
        let history = Arc::clone(&self.history);
        Some(async move { history.wait_for_gap().await }.boxed())
    }

    fn thread_compaction_release(
        &self,
    ) -> Option<watch::Receiver<Option<fleet_harness::compaction::ThreadCompactionRelease>>> {
        Some(self.compact_release.clone())
    }

    async fn refresh_transcript(&self) -> Result<Vec<Item>, HarnessError> {
        let reply: Value = self
            .conn
            .request(
                client::THREAD_READ,
                &serde_json::json!({"threadId": self.thread_id, "includeTurns": true}),
                Duration::from_secs(2),
            )
            .await?;
        Ok(backfill_candidates(&reply, &self.thread_id))
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.steer_checked(input, None).await
    }

    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        self.steer_impl(input, epoch, None).await
    }

    async fn steer_report(
        &self,
        turn: TurnId,
        steer: RequestId,
        input: TurnInput,
    ) -> Result<(), HarnessError> {
        self.steer_impl(input, None, Some((turn, steer))).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        let permit = self.reserve().await?;
        let fleet = {
            let mut st = self.shared.lock();
            if st.closed {
                return Err(HarnessError::Closed);
            }
            let Some(turn) = &st.turn else { return Ok(()) };
            let fleet = turn.fleet;
            st.interrupt_requested = true;
            fleet
        };
        permit.send(Cmd::Interrupt(fleet));
        Ok(())
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        self.respond_checked(request, decision, None).await
    }

    async fn respond_checked(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let permit = self.reserve().await?;
        // No `.await` from here to the hand-over: the epoch holds at commit.
        AuthorityEpoch::check(epoch.as_ref())?;
        // Resolves the chosen option against the options this adapter offered
        // (the caller's `effect` is advisory) and marks the request as being
        // answered; the actor removes it when it writes the reply.
        let answer = self.shared.claim_answer(request, decision)?;
        permit.send(Cmd::Answer { request, answer });
        Ok(())
    }

    fn parkable(&self) -> bool {
        let st = self.shared.lock();
        !st.closed && st.turn.is_none() && !st.has_pending()
    }

    #[cfg(unix)]
    async fn install_changed(&self) -> bool {
        let install = Arc::clone(&self.install);
        tokio::task::spawn_blocking(move || install.0.install_moved(&install.1))
            .await
            .unwrap_or(false)
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        let mut st = self.shared.lock();
        if st.closed {
            return Err(HarnessError::Closed);
        }
        if mode == PermissionMode::FullAccess && !st.created_full_access {
            return Err(HarnessError::Unsupported(
                "switching to full access (open the session in full access instead)",
            ));
        }
        // A process is held to the lowest mode it has served. A raise above
        // both that floor and the thread's own mode reopens the thread on a
        // process for the new mode. Any other change applies in place, a
        // lowering on a drained process included. A mode below the floor
        // drains this process (see `pool`).
        if !mode.within(st.mode) && !mode.within(self.process_floor.get()) {
            return Err(HarnessError::Unsupported(
                "raising the permission mode needs a restart onto an app-server process for the new mode (this one has served a lower mode); it applies once the session can restart",
            ));
        }
        self.process_floor.lower(mode);
        // Codex captures policy at turn start: this applies to the next turn.
        st.mode = mode;
        Ok(())
    }

    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        let mut st = self.shared.lock();
        if st.closed {
            return Err(HarnessError::Closed);
        }
        // Sent as the `model` override of every later `turn/start`.
        st.model_override = Some(model.to_string());
        Ok(())
    }

    async fn set_speed(&self, speed: fleet_core::SessionSpeed) -> Result<(), HarnessError> {
        let mut st = self.shared.lock();
        if st.closed {
            return Err(HarnessError::Closed);
        }
        st.speed = speed;
        Ok(())
    }

    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        let mut st = self.shared.lock();
        if st.closed {
            return Err(HarnessError::Closed);
        }
        match effort {
            // Sent as the `effort` override of every later `turn/start`.
            Some(effort) => st.effort_override = Some(effort.to_string()),
            // `effort: null` on `turn/start` means "no override", which keeps
            // the one a thread already runs with: going back to the model's
            // default takes a new thread.
            None if st.effort_override.is_some() || self.cfg.reasoning_effort.is_some() => {
                return Err(HarnessError::Unsupported(
                    "codex keeps the effort a thread was given; restart to go back to the default",
                ));
            }
            None => {}
        }
        Ok(())
    }

    fn begin_tree_stop(&self, started: Instant) {
        self.shared.lock().tree_stop = Some(started);
    }

    async fn close(&self, _mode: CloseMode) -> Result<NativeRef, HarnessError> {
        let deadline = Instant::now() + EXIT_GRACE;
        let mut state = self.shared.lock();
        state.closed = true;
        self.close_tx.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(deadline);
            true
        });
        Ok(self.native_ref())
    }
}

fn backfill_candidates(reply: &Value, thread_id: &str) -> Vec<Item> {
    let thread = &reply["thread"];
    if thread["id"].as_str() != Some(thread_id)
        || thread["historyMode"].as_str() != Some("paginated")
    {
        return Vec::new();
    }
    let Some(turns) = thread["turns"].as_array() else {
        return Vec::new();
    };
    let mut normalizer = crate::normalize::Normalizer::default();
    let mut rows = Vec::new();
    for turn in turns.iter().rev().take(32).rev() {
        if !matches!(
            turn["status"].as_str(),
            Some("completed" | "interrupted" | "failed")
        ) {
            continue;
        }
        normalizer.begin_turn();
        if let Some(items) = turn["items"].as_array() {
            for value in items.iter().take(256) {
                let Ok(item) =
                    serde_json::from_value::<crate::protocol::items::ThreadItem>(value.clone())
                else {
                    continue;
                };
                // A turn start's input went with fleet's turn id as its client
                // id: its user item names that turn, so the daemon can bind it
                // to its send.
                let turn = match &item {
                    crate::protocol::items::ThreadItem::UserMessage {
                        client_id: Some(client),
                        ..
                    } => client.parse::<TurnId>().ok(),
                    _ => None,
                };
                let mut events = Vec::new();
                normalizer.item_completed(None, &item, &mut events);
                rows.extend(events.into_iter().filter_map(|event| match event {
                    EventKind::ItemUpserted { mut item } if item.native_id.is_some() => {
                        item.turn = item.turn.or(turn);
                        Some(item)
                    }
                    _ => None,
                }));
                if rows.len() >= 256 {
                    return rows;
                }
            }
        }
    }
    rows
}

/// Reads a thread's skills. `changed` is the `skills/changed` generation that
/// asked for the read (`None` for the read at open, which the server's cache
/// answers). The first read after a generation forces the server to rescan;
/// the other threads of the process, which all re-ask after the same
/// notification, then read the refreshed cache instead of rescanning too.
async fn list_skills(
    conn: &Connection,
    cwd: String,
    changed: Option<u64>,
    timeout: Duration,
) -> Result<SkillsListResponse, CodexError> {
    let ask = |force_reload| {
        let params = SkillsListParams {
            cwds: vec![cwd.clone()],
            force_reload,
        };
        async move {
            conn.request::<_, SkillsListResponse>(client::SKILLS_LIST, &params, timeout)
                .await
        }
    };
    let Some(generation) = changed else {
        return ask(false).await;
    };
    let mut reloaded = conn.skills_reload().await;
    if *reloaded >= generation {
        drop(reloaded);
        return ask(false).await;
    }
    let response = ask(true).await?;
    *reloaded = generation;
    Ok(response)
}

/// Whether Codex may have taken a turn whose `turn/start` failed with `err`:
/// no answer in time, a lost connection, or an answer fleet could not read
/// (`` `turn/start` result: ``, see `Connection::request`). Such a failure is
/// retryable (fleet keeps what the turn would have replaced, such as a plan
/// to implement). A refusal Codex sent is not, nor a request fleet never
/// sent (it could not be serialized).
fn turn_may_have_started(err: &CodexError) -> bool {
    match err {
        CodexError::Timeout { .. } | CodexError::Closed(_) => true,
        CodexError::Protocol(message) => message.contains("` result: "),
        _ => false,
    }
}

/// Converts fleet input to Codex user input. Attached images become
/// `localImage` inputs (Codex reads them); other attached files are listed by
/// path in the attachment block, a text input ahead of the rest.
fn to_user_input(input: &TurnInput) -> Result<Vec<UserInput>, HarnessError> {
    let mut items = Vec::with_capacity(input.content.len() + 1);
    let mut images = Vec::new();
    let mut by_path = Vec::new();
    for block in &input.content {
        if let Some((path, meta)) = block.as_attachment() {
            match meta.kind {
                AttachmentKind::Image => images.push(UserInput::LocalImage {
                    path: path.into_owned(),
                }),
                AttachmentKind::File | AttachmentKind::Other => by_path.push(path),
            }
            continue;
        }
        items.push(match block {
            ContentBlock::Text { text } => UserInput::text(text.clone()),
            ContentBlock::Resource { uri, .. } => {
                match fleet_core::attachment::paths::literal_reference(uri) {
                    Some(path) => UserInput::Mention {
                        name: path.rsplit('/').next().unwrap_or(path).to_owned(),
                        path: path.to_owned(),
                    },
                    None => UserInput::text(uri.clone()),
                }
            }
            ContentBlock::Image { .. } => {
                return Err(HarnessError::Unsupported(
                    "image input (blob refs cannot be sent to codex)",
                ));
            }
        });
    }
    if let Some(block) = attachments::preamble(by_path) {
        items.insert(0, UserInput::text(block));
    }
    items.append(&mut images);
    Ok(items)
}

// ----------------------------------------------------------------------
// actor
// ----------------------------------------------------------------------

/// Outcome of an RPC the actor spawned for the handle.
enum RpcDone {
    TurnStart {
        fleet: TurnId,
        result: Result<(), CodexError>,
    },
    TurnStartTimedOut {
        fleet: TurnId,
        submitted: Submitted,
        late_deadline: Instant,
    },
    Steer(Result<(), CodexError>),
    /// A steer with this echo ID went out and failed; `true`: Codex refused it.
    SteerLost(ItemId, bool),
    Interrupt(Result<(), CodexError>),
    /// A `skills/list` pass, already normalized.
    Skills(Result<CommandReport, CodexError>),
}

fn ended_steer() -> HarnessError {
    HarnessError::Protocol("the turn ended before the steering message could be sent".to_owned())
        .not_dispatched()
}

/// Progress of an interrupt request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InterruptState {
    Idle,
    /// Requested, but the Codex turn id is not known yet (`turn/start` is
    /// still in flight): sent as soon as it is.
    Wanted(TurnId),
    /// `turn/interrupt` is on its way.
    Sent(TurnId),
}

impl InterruptState {
    fn owner(self) -> Option<TurnId> {
        match self {
            Self::Idle => None,
            Self::Wanted(owner) | Self::Sent(owner) => Some(owner),
        }
    }
}

struct Actor {
    build_check: Option<OpenCheck>,
    core: Engine,
    inbox: ThreadInbox,
    sink: EventSink,
    conn: Connection,
    thread_id: String,
    shared: Arc<Shared>,
    cmd_rx: mpsc::Receiver<Cmd>,
    close_rx: watch::Receiver<Option<Instant>>,
    compact_proof: watch::Sender<Option<fleet_harness::compaction::ThreadCompactionRelease>>,
    compact_close_seen: bool,
    gap_notice_sent: bool,
    gap_notice_pending: bool,
    close_replies: CloseReplies,
    closing_turns: std::collections::HashSet<String>,
    saw_end: bool,
    compact_process_stop: Option<ProcessStop>,
    host: Option<Arc<dyn ToolHost>>,
    cfg: SessionConfig,
    tools: JoinSet<WireId>,
    tool_wires: std::collections::HashSet<WireId>,
    tool_cap_reported: bool,
    /// Model and effort captured when the active turn started.
    usage_attribution: (Option<CompactString>, Option<CompactString>),
    /// A reroute can precede the turn/start response. Preserve that uncertainty
    /// through `TurnStarted`, without carrying it into the next fleet turn.
    usage_rerouted: Option<TurnId>,
    /// In-flight RPCs run for the handle; aborted with the actor.
    rpcs: JoinSet<RpcDone>,
    turn_starts: FuturesUnordered<BoxFuture<'static, RpcDone>>,
    /// Steering inputs accepted while `turn/start` was still in flight; sent
    /// once the Codex turn id is known.
    steers: Vec<PendingSteer>,
    interrupt: InterruptState,
    interrupt_deadline: Option<Instant>,
    out: Vec<EventKind>,
    delivery: VecDeque<HarnessEvent>,
    teardown_overflow: bool,
    actions: Vec<Action>,
    /// The pool slot; released before the final `Exited`.
    lease: Option<Arc<Lease>>,
    /// The unconfirmed unload that goes on after `Exited` (see
    /// `finish_unload`), with this session's inbox.
    unload: Option<PendingUnload>,
    /// When the skill list is read again (see [`skills`]).
    skills: Refresh,
    /// Fires when the connection reports `skills/changed`.
    skills_rx: watch::Receiver<u64>,
    /// `skills_rx` is still usable (its sender lives as long as the
    /// connection, which this actor holds, so this only ends in tests).
    skills_listening: bool,
    /// Fingerprint of the last report sent, so an unchanged list is not
    /// announced again.
    skills_seen: Option<u64>,
    /// The thread's working directory.
    cwd: String,
    /// See [`SessionParts::plugins_loaded`].
    plugins_loaded: bool,
}

#[derive(Default)]
struct CloseReplies {
    pending: VecDeque<(WireId, Result<Value, RpcError>)>,
    failed: bool,
}

impl CloseReplies {
    fn push(&mut self, wire: WireId, reply: Result<Value, RpcError>) {
        if self.pending.len() == TEARDOWN_EVENTS {
            self.failed = true;
        } else {
            self.pending.push_back((wire, reply));
        }
    }

    fn unconfirmed(&self) -> bool {
        self.failed || !self.pending.is_empty()
    }

    async fn send_next(&mut self, conn: &Connection) {
        if let Some((wire, reply)) = self.pending.front() {
            let sent = match reply {
                Ok(value) => conn.respond(wire, value).await,
                Err(error) => conn.respond_error(wire, error).await,
            };
            self.failed |= sent.is_err();
            self.pending.pop_front();
        }
    }
}

enum Exit {
    Closed { deadline: Instant },
    SinkClosed,
    ConnectionLost,
    ThreadGone,
}

struct TerminalDelivery {
    sink: EventSink,
    shared: Arc<Shared>,
    events: VecDeque<HarnessEvent>,
    deadline: Instant,
}

impl TerminalDelivery {
    fn spawn(self) {
        let Self {
            sink,
            shared,
            mut events,
            deadline,
        } = self;
        tokio::spawn(async move {
            while !events.is_empty() && Instant::now() < deadline {
                tokio::select! {
                    biased;
                    () = tokio::time::sleep_until(deadline) => return,
                    delivered = deliver_next(&sink, &shared, &mut events) => {
                        if delivered.is_err() {
                            return;
                        }
                    }
                }
            }
        });
    }
}

async fn close_signal(signal: &mut watch::Receiver<Option<Instant>>) -> Instant {
    if let Some(deadline) = signal
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|value| *value)
    {
        return deadline;
    }
    std::future::pending().await
}

async fn deliver_next(
    sink: &EventSink,
    shared: &Shared,
    delivery: &mut VecDeque<HarnessEvent>,
) -> Result<(), SinkClosed> {
    if matches!(
        delivery.front(),
        Some(HarnessEvent::Event(EventKind::ItemDelta { .. }))
    ) && let Some(event) = delivery.pop_front()
    {
        return sink.send(event).await;
    }
    sink.send_durable_with(|| {
        let event = delivery.pop_front()?;
        if let HarnessEvent::HistoryTurnClosed(turn) = &event {
            shared.lock().record_history_closure(*turn);
        }
        Some(event)
    })
    .await
}

impl Actor {
    async fn run(mut self) {
        // The first read of the skill list is off the open path: the session
        // is usable at once and the menu fills in when the server answers.
        self.skills.begin_initial();
        self.spawn_skills(None);
        let history = Arc::clone(self.inbox.history());
        let exit = loop {
            let deadline = self.interrupt_deadline;
            let skills_due = self.skills.due();
            tokio::select! {
                biased;
                deadline = close_signal(&mut self.close_rx) => break Exit::Closed { deadline },
                () = history.wait_for_gap(), if !self.gap_notice_sent => {
                    if self.flush().await.is_err() {
                        break Exit::SinkClosed;
                    }
                }
                cmd = self.cmd_rx.recv() => match cmd {
                    None => break Exit::Closed { deadline: Instant::now() + EXIT_GRACE },
                    Some(cmd) => {
                        if self.on_cmd(cmd).await.is_err() {
                            break Exit::SinkClosed;
                        }
                    }
                },
                () = sleep_until_opt(deadline), if deadline.is_some() => {
                    self.interrupt_deadline = None;
                    if self.interrupt.owner().is_some_and(|owner| self.core.turn() == Some(owner)) {
                        warn!(thread = %self.thread_id, "turn/completed never followed the interrupt; ending the turn");
                        self.core.force_end_turn(&mut self.out);
                    }
                    self.sync_turn_state();
                    if self.flush().await.is_err() {
                        break Exit::SinkClosed;
                    }
                }
                frame = self.inbox.recv() => match frame {
                    Some(frame) => match self.on_frame(frame).await {
                        Ok(true) => {}
                        Ok(false) => break Exit::ThreadGone,
                        Err(SinkClosed) => break Exit::SinkClosed,
                    },
                    None => break Exit::ConnectionLost,
                },
                Some(done) = self.tools.join_next(), if !self.tools.is_empty() => {
                    if let Ok(wire) = done {
                        self.tool_wires.remove(&wire);
                    }
                }
                Some(done) = self.rpcs.join_next(), if !self.rpcs.is_empty() => {
                    if let Ok(done) = done
                        && self.on_rpc(done).await.is_err()
                    {
                        break Exit::SinkClosed;
                    }
                }
                Some(done) = self.turn_starts.next(), if !self.turn_starts.is_empty() => {
                    if self.on_rpc(done).await.is_err() {
                        break Exit::SinkClosed;
                    }
                }
                changed = self.skills_rx.changed(), if self.skills_listening => {
                    match changed {
                        Ok(()) => self.skills.changed(Instant::now()),
                        Err(_) => self.skills_listening = false,
                    }
                }
                () = sleep_until_opt(skills_due), if skills_due.is_some() => {
                    if self.skills.start() {
                        let generation = *self.skills_rx.borrow();
                        self.spawn_skills(Some(generation));
                    }
                }
            }
        };
        self.finish(exit).await;
    }

    fn stage_events(&mut self, teardown: bool) {
        let settled = std::mem::take(&mut self.shared.lock().settled);
        self.delivery.extend(
            settled
                .into_iter()
                .map(|(echo, item)| HarnessEvent::InputSettled { echo, item }),
        );
        let mut events = std::mem::take(&mut self.out);
        for mut event in events.drain(..) {
            if let EventKind::TurnStarted { turn, .. } = event {
                let state = self.shared.lock();
                self.usage_attribution = if self.usage_rerouted == Some(turn) {
                    (None, None)
                } else {
                    self.usage_rerouted = None;
                    (
                        state
                            .model_override
                            .as_deref()
                            .or(self.cfg.model.as_deref())
                            .map(Into::into),
                        state
                            .effort_override
                            .as_deref()
                            .or(self.cfg.reasoning_effort.as_deref())
                            .map(Into::into),
                    )
                };
            } else if matches!(&event, EventKind::Notice { notice } if notice.code == "model_rerouted")
            {
                // Counters do not split usage by model within a rerouted turn.
                self.usage_rerouted = self.shared.lock().turn.as_ref().map(|turn| turn.fleet);
                self.usage_attribution = (None, None);
            }
            let usage = match &mut event {
                EventKind::TurnEnded { usage, .. } => usage.as_mut(),
                EventKind::Usage { usage } => Some(usage),
                _ => None,
            };
            // Native cumulative counters can span resumed history and model
            // changes. Only the current turn has this captured attribution.
            if let Some(tokens) = usage
                .filter(|usage| usage.scope == fleet_core::event::UsageScope::Turn)
                .and_then(|usage| usage.tokens.as_mut())
            {
                tokens.model.clone_from(&self.usage_attribution.0);
                tokens.effort.clone_from(&self.usage_attribution.1);
            }
            while teardown && self.delivery.len() >= TEARDOWN_EVENTS {
                let send = deliver_next(&self.sink, &self.shared, &mut self.delivery);
                let Some(Ok(())) = tokio::task::unconstrained(send).now_or_never() else {
                    break;
                };
            }
            if teardown && self.delivery.len() >= TEARDOWN_EVENTS {
                self.teardown_overflow = true;
            } else {
                if let EventKind::ItemUpserted { item } = &event
                    && let Some((turn, steer)) = self.core.take_steer_echo(item.id)
                {
                    self.delivery
                        .push_back(HarnessEvent::SteerEcho { turn, steer });
                }
                if let EventKind::TurnEnded { turn, .. } = event
                    && self.core.take_capacity_end(turn)
                {
                    self.delivery.push_back(HarnessEvent::CapacityHint { turn });
                }
                let event = match event {
                    EventKind::TurnEnded {
                        turn,
                        outcome,
                        usage,
                    } if self.core.take_local_end(turn) => HarnessEvent::LocalTurnEnd {
                        turn,
                        outcome,
                        usage,
                    },
                    event => HarnessEvent::Event(event),
                };
                self.delivery.push_back(event);
            }
        }
        events.clear();
        self.out = events;
        if !self.gap_notice_sent
            && (self.inbox.history().notification_gap()
                || (self.inbox.history().marker_held()
                    && (self.core.history_items_lost
                        || self.inbox.observed_history_loss()
                        || self.teardown_overflow)))
        {
            self.gap_notice_sent = true;
            self.gap_notice_pending = true;
        }
        if self.teardown_overflow && teardown {
            self.shared.lock().history_closed_turns.clear();
            self.delivery
                .retain(|event| !matches!(event, HarnessEvent::HistoryTurnClosed(_)));
        }
    }

    async fn flush(&mut self) -> Result<(), SinkClosed> {
        self.stage_events(false);
        while !self.delivery.is_empty() {
            tokio::select! {
                biased;
                _ = close_signal(&mut self.close_rx) => return Ok(()),
                delivered = deliver_next(&self.sink, &self.shared, &mut self.delivery) => delivered?,
            }
        }
        self.publish_gap_notice();
        Ok(())
    }

    fn publish_gap_notice(&mut self) {
        if std::mem::take(&mut self.gap_notice_pending) {
            self.sink.record_codex_transcript_gap();
        }
    }

    /// Resets the interrupt bookkeeping once the turn is over.
    fn sync_turn_state(&mut self) {
        let active = self.core.turn();
        if self.interrupt.owner() != active {
            self.interrupt = InterruptState::Idle;
            self.interrupt_deadline = None;
        }
        #[cfg(test)]
        {
            self.shared.lock().interrupt_control_pending =
                self.interrupt.owner().is_some() || self.interrupt_deadline.is_some();
        }
        if self.steers.iter().any(|steer| Some(steer.fleet) != active) {
            for steer in std::mem::take(&mut self.steers) {
                if Some(steer.fleet) == active {
                    self.steers.push(steer);
                } else {
                    let _ = steer.accepted.send(Err(ended_steer()));
                }
            }
            #[cfg(test)]
            {
                self.shared.lock().deferred_steers = self.steers.len();
            }
            self.out.push(notice(
                Severity::Warning,
                "steer_dropped",
                "the turn ended before a steering message could be delivered".to_owned(),
            ));
        }
    }

    async fn on_cmd(&mut self, cmd: Cmd) -> Result<(), SinkClosed> {
        match cmd {
            Cmd::StartTurn {
                fleet,
                submitted,
                deadline,
            } => self.spawn_turn_start(fleet, submitted, deadline),
            Cmd::Steer(steer) => self.steer(steer),
            Cmd::Interrupt(fleet) => self.interrupt(fleet).await,
            Cmd::Answer { request, answer } => self.answer(request, answer).await,
        }
        self.flush().await
    }

    /// Asks the server for the thread's skills. Never blocks the actor and
    /// never fails the session: the outcome comes back as [`RpcDone::Skills`].
    fn spawn_skills(&mut self, changed: Option<u64>) {
        let conn = self.conn.clone();
        let cwd = self.cwd.clone();
        let timeout = self.cfg.rpc_timeout().min(SKILLS_TIMEOUT);
        let plugins_loaded = self.plugins_loaded;
        self.rpcs.spawn(async move {
            let result = list_skills(&conn, cwd, changed, timeout)
                .await
                .map(|response| skills::report(response, plugins_loaded));
            RpcDone::Skills(result)
        });
    }

    fn spawn_turn_start(
        &mut self,
        fleet: TurnId,
        submitted: Result<Submitted, CodexError>,
        deadline: Instant,
    ) {
        self.turn_starts.push(
            async move {
                let result = match submitted {
                    Ok(mut submitted) => match tokio::time::timeout_at(
                        deadline,
                        submitted.receive::<TurnStartResponse>(),
                    )
                    .await
                    {
                        Ok(result) => result.map(|_| ()),
                        Err(_) => {
                            return RpcDone::TurnStartTimedOut {
                                fleet,
                                submitted,
                                late_deadline: deadline + TEARDOWN_STEP,
                            };
                        }
                    },
                    Err(err) => Err(err),
                };
                RpcDone::TurnStart { fleet, result }
            }
            .boxed(),
        );
    }

    fn retain_turn_start_reply(
        &mut self,
        fleet: TurnId,
        mut submitted: Submitted,
        deadline: Instant,
    ) {
        self.turn_starts.push(
            async move {
                let result = if let Ok(result) =
                    tokio::time::timeout_at(deadline, submitted.receive::<TurnStartResponse>())
                        .await
                {
                    result.map(|_| ())
                } else {
                    submitted.expire();
                    Err(CodexError::Timeout {
                        method: client::TURN_START,
                    })
                };
                RpcDone::TurnStart { fleet, result }
            }
            .boxed(),
        );
    }

    fn steer(&mut self, steer: PendingSteer) {
        if self.core.turn() != Some(steer.fleet) {
            let _ = steer.accepted.send(Err(ended_steer()));
            return;
        }
        if self.steers.len() >= MAX_PENDING_STEERS {
            self.out.push(notice(
                Severity::Warning,
                "steer_dropped",
                "too many steering messages while the turn was starting".to_owned(),
            ));
            let _ = steer.accepted.send(Err(HarnessError::Unavailable(
                "not sent; too many messages wait for this turn; send it again later".to_owned(),
            )
            .not_dispatched()));
            return;
        }
        self.steers.push(steer);
        #[cfg(test)]
        {
            self.shared.lock().deferred_steers = self.steers.len();
        }
        self.send_steers();
    }

    /// Sends the queued steering inputs once the Codex turn id is known.
    fn send_steers(&mut self) {
        if self.steers.is_empty() {
            return;
        }
        let Some(expected_turn_id) = self.core.codex_turn() else {
            return;
        };
        #[cfg(test)]
        {
            self.shared.lock().deferred_steers = 0;
        }
        for steer in std::mem::take(&mut self.steers) {
            let PendingSteer {
                fleet,
                input,
                given,
                epoch,
                accepted,
            } = steer;
            let conn = self.conn.clone();
            let shared = Arc::clone(&self.shared);
            let build_check = self.build_check.clone();
            let timeout = self.cfg.rpc_timeout();
            let echo = given.meta.echo();
            let params = TurnSteerParams {
                thread_id: self.thread_id.clone(),
                expected_turn_id: expected_turn_id.clone(),
                input,
                client_user_message_id: echo.map(|echo| echo.to_string()),
            };
            self.rpcs.spawn(async move {
                let slot = match conn.reserve().await {
                    Ok(slot) => slot,
                    Err(err) => {
                        let _ = accepted.send(Err(HarnessError::Closed.not_dispatched()));
                        return RpcDone::Steer(Err(err));
                    }
                };
                // No await from here to the sent steer, all under the state
                // lock, as for `turn/start`. First the caller:
                // one that stopped waiting may have queued the text otherwise
                // (as mail), so nothing is sent for it. Then the authority:
                // a refusal sends nothing, and the caller hears it. Then the
                // caller hears "sent" before the steer goes, so that a caller
                // gone by then sends nothing either.
                let submitted = {
                    let mut st = shared.lock();
                    #[cfg(test)]
                    test_registry::steer_locked(&shared);
                    if accepted.is_closed() {
                        return RpcDone::Steer(Ok(()));
                    }
                    if !st.turn.as_ref().is_some_and(|turn| {
                        turn.fleet == fleet
                            && turn.codex.as_deref() == Some(&params.expected_turn_id)
                    }) {
                        let _ = accepted.send(Err(ended_steer()));
                        return RpcDone::Steer(Ok(()));
                    }
                    if let Err(changed) = check_admission(build_check.as_ref())
                        .and_then(|()| AuthorityEpoch::check(epoch.as_ref()))
                    {
                        let _ = accepted.send(Err(changed));
                        return RpcDone::Steer(Ok(()));
                    }
                    if accepted.send(Ok(())).is_err() {
                        return RpcDone::Steer(Ok(()));
                    }
                    st.attach(&given);
                    st.pending_steers += 1;
                    conn.submit(slot, client::TURN_STEER, &params)
                };
                let result = match submitted {
                    Ok(submitted) => submitted.response::<Value>(timeout).await.map(|_| ()),
                    Err(err) => Err(err),
                };
                let mut state = shared.lock();
                if state.turn.as_ref().is_some_and(|turn| turn.fleet == fleet) {
                    state.pending_steers -= 1;
                }
                match (echo, result) {
                    (Some(echo), Err(error)) => {
                        RpcDone::SteerLost(echo, !turn_may_have_started(&error))
                    }
                    (_, result) => RpcDone::Steer(result),
                }
            });
        }
    }

    /// Revokes approvals, then (when the Codex turn id is known) asks Codex to
    /// stop. The turn ends on `turn/completed` or on the watchdog.
    async fn interrupt(&mut self, fleet: TurnId) {
        if self.core.turn() != Some(fleet) {
            return;
        }
        // 1. Revoke approvals *before* telling Codex to stop: a late "allow"
        //    after the cancel must not run the tool.
        let revoked = self.revoke_pending().await;
        self.core.approvals_revoked(&revoked, &mut self.out);
        self.cancel_tool_calls().await;
        // 2. Ask Codex to stop; remembered if `turn/start` is still in flight.
        self.interrupt = InterruptState::Wanted(fleet);
        self.interrupt_deadline = Some(Instant::now() + self.cfg.interrupt_grace);
        self.maybe_send_interrupt();
    }

    fn maybe_send_interrupt(&mut self) {
        let InterruptState::Wanted(fleet) = self.interrupt else {
            return;
        };
        if self.core.turn() != Some(fleet) {
            return;
        }
        let Some(turn_id) = self.core.codex_turn() else {
            return;
        };
        self.interrupt = InterruptState::Sent(fleet);
        let conn = self.conn.clone();
        let shared = Arc::clone(&self.shared);
        let timeout = self.cfg.rpc_timeout();
        let params = TurnInterruptParams {
            thread_id: self.thread_id.clone(),
            turn_id,
        };
        self.rpcs.spawn(async move {
            let slot = match conn.reserve().await {
                Ok(slot) => slot,
                Err(err) => return RpcDone::Interrupt(Err(err)),
            };
            let submitted = {
                let state = shared.lock();
                if !state.turn.as_ref().is_some_and(|turn| {
                    turn.fleet == fleet && turn.codex.as_deref() == Some(&params.turn_id)
                }) {
                    return RpcDone::Interrupt(Ok(()));
                }
                conn.submit(slot, client::TURN_INTERRUPT, &params)
            };
            let result = match submitted {
                Ok(submitted) => submitted.response::<Value>(timeout).await.map(|_| ()),
                Err(err) => Err(err),
            };
            RpcDone::Interrupt(result)
        });
    }

    /// Writes the reply of a validated `respond` and reports the outcome.
    async fn answer(&mut self, request: RequestId, answer: ClaimedAnswer) {
        // Gone already: the turn ended (or Codex resolved the request) first
        // and the request was settled with `ApprovalResolved(Cancelled)`.
        let Some(pending) = self.shared.take_pending(request) else {
            debug!(%request, "answer for a request that was already settled");
            return;
        };
        let sent = tokio::select! {
            biased;
            _ = close_signal(&mut self.close_rx) => {
                if let Ok(reply) = pending.kind.reply(&Decision::Cancelled) {
                    self.reply_on_close(&pending.wire, Ok(reply));
                }
                Err(CodexError::Closed(Arc::from("session closing")))
            }
            sent = self.conn.respond(&pending.wire, &answer.reply) => sent,
        };
        if let Err(err) = sent {
            debug!(%err, "could not deliver an approval answer");
            let revoked = [(request, pending.codex_item)];
            self.core.approvals_revoked(&revoked, &mut self.out);
            return;
        }
        self.core.approval_answered(
            request,
            answer.decision,
            &pending.codex_item,
            answer.allowed,
            &mut self.out,
        );
    }

    async fn on_rpc(&mut self, done: RpcDone) -> Result<(), SinkClosed> {
        let mut commands = None;
        if matches!(done, RpcDone::TurnStart { .. }) {
            self.shared.lock().pending_start_reply_count -= 1;
        }
        match done {
            RpcDone::Skills(result) => {
                self.skills.finished(Instant::now());
                match result {
                    Ok(report) => commands = Some(report),
                    Err(err) => {
                        debug!(thread = %self.thread_id, %err, "skills/list failed; the command list stays as it was");
                    }
                }
            }
            RpcDone::TurnStart {
                fleet,
                result: Err(err),
            } => {
                let may_have_started = turn_may_have_started(&err);
                // An interrupt asked for this turn to end anyway.
                let outcome = if self.interrupt.owner() == Some(fleet) {
                    TurnOutcome::Interrupted
                } else {
                    TurnOutcome::Failed {
                        message: err.to_string(),
                        retryable: may_have_started,
                    }
                };
                let refusal = (!may_have_started).then_some(err);
                self.core
                    .turn_start_failed(fleet, outcome, refusal, &mut self.out);
                if !may_have_started {
                    self.core.forget_provisional_end(fleet);
                }
            }
            RpcDone::TurnStart { result: Ok(()), .. }
            | RpcDone::Steer(Ok(()))
            | RpcDone::Interrupt(Ok(()) | Err(CodexError::Rpc { .. })) => {
                // A rejected interrupt means the turn already finished.
            }
            RpcDone::TurnStartTimedOut {
                fleet,
                submitted,
                late_deadline,
            } => {
                self.core.turn_start_failed(
                    fleet,
                    TurnOutcome::Failed {
                        message: "Codex turn/start timed out".into(),
                        retryable: true,
                    },
                    None,
                    &mut self.out,
                );
                self.retain_turn_start_reply(fleet, submitted, late_deadline);
            }
            // The daemon tells it, with the text.
            RpcDone::SteerLost(echo, refused) => {
                let (item, cancelled) = (None, false);
                let refusal = HarnessEvent::InputSettled { echo, item };
                let unknown = HarnessEvent::InputDeliveryUnknown { echo, cancelled };
                self.delivery
                    .push_back(if refused { refusal } else { unknown });
            }
            RpcDone::Steer(Err(err)) => self.out.push(notice(
                Severity::Warning,
                "steer_failed",
                format!("the steering message was not delivered: {err}"),
            )),
            RpcDone::Interrupt(Err(err)) => self.out.push(notice(
                Severity::Warning,
                "interrupt_failed",
                format!("could not ask codex to stop the turn: {err}"),
            )),
        }
        self.emit_history_closure(false);
        self.sync_turn_state();
        self.maybe_send_interrupt();
        self.send_steers();
        self.flush().await?;
        if let Some(report) = commands {
            self.send_commands(report).await?;
        }
        Ok(())
    }

    /// Announces the skill list, unless it is the one already announced.
    async fn send_commands(&mut self, report: CommandReport) -> Result<(), SinkClosed> {
        let fingerprint = skills::fingerprint(&report);
        if self.skills_seen == Some(fingerprint) {
            return Ok(());
        }
        self.skills_seen = Some(fingerprint);
        self.delivery.push_back(HarnessEvent::Commands(report));
        self.flush().await
    }

    fn accept_turn(&mut self, fleet: TurnId, native: &str) {
        self.core.turn_accepted(fleet, native, &mut self.out);
    }

    /// Returns `Ok(false)` when the thread is gone.
    async fn on_frame(&mut self, frame: Inbound) -> Result<bool, SinkClosed> {
        self.core.recheck_retained_start(|native| {
            self.conn.native_start_still_active(&self.thread_id, native)
        });
        match frame {
            Inbound::TurnAccepted { fleet, native } => {
                self.accept_turn(fleet, &native);
            }
            Inbound::Notification { method, params } => {
                self.handle_notification(&method, params.as_deref(), false);
            }
            Inbound::Request { id, method, params } => {
                self.core.on_server_request(
                    id,
                    &method,
                    params.as_deref(),
                    &mut self.out,
                    &mut self.actions,
                );
            }
        }
        self.emit_history_closure(false);
        let mut alive = true;
        let mut actions = std::mem::take(&mut self.actions);
        for action in actions.drain(..) {
            match action {
                Action::Reply { wire, result } => self.reply(&wire, result).await,
                Action::CallTool { wire, call, ctx } => {
                    self.spawn_tool_call(wire, call, ctx).await;
                }
                Action::ThreadGone => alive = false,
            }
        }
        self.actions = actions;
        self.sync_turn_state();
        self.maybe_send_interrupt();
        self.send_steers();
        self.flush().await?;
        Ok(alive)
    }

    fn emit_history_closure(&mut self, teardown: bool) {
        while let Some(turn) = self.core.take_history_closure() {
            self.stage_events(teardown);
            if self.teardown_overflow {
                return;
            }
            if self
                .delivery
                .iter()
                .filter(|event| matches!(event, HarnessEvent::HistoryTurnClosed(_)))
                .count()
                == TEARDOWN_PROOFS
            {
                self.teardown_overflow = true;
            } else {
                self.delivery
                    .push_back(HarnessEvent::HistoryTurnClosed(turn));
            }
        }
    }

    async fn reply(&mut self, wire: &WireId, result: Result<Value, RpcError>) {
        let send = async {
            match result {
                Ok(value) => self.conn.respond(wire, &value).await,
                Err(error) => self.conn.respond_error(wire, &error).await,
            }
        };
        let sent = tokio::select! {
            biased;
            _ = close_signal(&mut self.close_rx) => {
                self.reply_on_close(wire, Err(RpcError::internal("session closing")));
                return;
            }
            sent = send => sent,
        };
        if let Err(err) = sent {
            debug!(%err, "could not answer a server request");
        }
    }

    async fn spawn_tool_call(
        &mut self,
        wire: WireId,
        call: crate::protocol::server_requests::DynamicToolCall,
        ctx: ToolCallCtx,
    ) {
        let Some(host) = self.host.clone() else {
            return;
        };
        if self.tools.len() >= MAX_TOOL_CALLS {
            // A runaway model must not spawn unbounded host calls.
            if !self.tool_cap_reported {
                self.tool_cap_reported = true;
                self.out.push(notice(
                    Severity::Warning,
                    "tool_call_cap",
                    format!("more than {MAX_TOOL_CALLS} concurrent tool calls; extra calls fail"),
                ));
            }
            let result = dynamic_tool_failure(&format!(
                "too many concurrent tool calls (limit {MAX_TOOL_CALLS}); retry later"
            ));
            self.reply(&wire, Ok(result)).await;
            return;
        }
        let conn = self.conn.clone();
        let timeout = self.cfg.tool_call_timeout;
        self.tool_wires.insert(wire.clone());
        self.tools.spawn(async move {
            let output =
                match tokio::time::timeout(timeout, host.call(ctx, &call.tool, call.arguments))
                    .await
                {
                    Ok(output) => output,
                    Err(_) => ToolOutput::error(format!("tool `{}` timed out", call.tool)),
                };
            let result = json!({
                "contentItems": [{ "type": "inputText", "text": output.text }],
                "success": !output.is_error,
            });
            if let Err(err) = conn.respond(&wire, &result).await {
                debug!(%err, "could not deliver a tool result");
            }
            wire
        });
    }

    /// Aborts in-flight tool calls and answers them as failed so Codex does
    /// not wait on them.
    async fn cancel_tool_calls(&mut self) {
        self.tools.abort_all();
        while let Some(done) = tokio::select! {
            biased;
            _ = close_signal(&mut self.close_rx) => return,
            done = self.tools.join_next() => done,
        } {
            if let Ok(wire) = done {
                self.tool_wires.remove(&wire);
            }
        }
        let wires: Vec<WireId> = self.tool_wires.drain().collect();
        for wire in wires {
            let result = dynamic_tool_failure("cancelled: the turn was interrupted");
            self.reply(&wire, Ok(result)).await;
        }
    }

    fn cancel_teardown_requests(&mut self) {
        self.tools.abort_all();
        for wire in std::mem::take(&mut self.tool_wires) {
            self.reply_on_close(
                &wire,
                Ok(dynamic_tool_failure("cancelled: the session closed")),
            );
        }
        let revoked = self
            .shared
            .take_all_pending()
            .into_iter()
            .map(|(request, pending)| {
                if let Ok(reply) = pending.kind.reply(&Decision::Cancelled) {
                    self.reply_on_close(&pending.wire, Ok(reply));
                }
                (request, pending.codex_item)
            })
            .collect::<Vec<_>>();
        self.core.approvals_revoked(&revoked, &mut self.out);
    }

    fn reply_on_close(&mut self, wire: &WireId, result: Result<Value, RpcError>) {
        self.close_replies.push(wire.clone(), result);
    }

    async fn drain_close_replies(&mut self, deadline: Instant) {
        if !self.close_replies.pending.is_empty() {
            self.rpc_draining(
                tokio::time::sleep_until(self.teardown_step(deadline)),
                |actor| actor.close_replies.pending.is_empty().then_some(()),
            )
            .await;
        }
    }

    /// Answers every pending server request with "cancel" and returns what
    /// was revoked.
    async fn revoke_pending(&mut self) -> Vec<(RequestId, String)> {
        let pending = self.shared.take_all_pending();
        let mut revoked = Vec::with_capacity(pending.len());
        for (request, p) in pending {
            if let Ok(reply) = p.kind.reply(&Decision::Cancelled) {
                self.reply(&p.wire, Ok(reply)).await;
            }
            revoked.push((request, p.codex_item));
        }
        revoked
    }

    /// Runs `fut` (an RPC) while discarding inbox traffic, so the connection
    /// reader never stalls on this session's full inbox during teardown.
    /// Server requests that arrive meanwhile are answered fail-closed.
    /// `turn/started` and `turn/completed` still reach the engine (see
    /// `teardown_frame`).
    async fn rpc_draining<T>(
        &mut self,
        fut: impl std::future::Future<Output = T>,
        stop: impl Fn(&Self) -> Option<T>,
    ) -> T {
        tokio::pin!(fut);
        let mut inbox_open = true;
        let mut events_open = true;
        let out = loop {
            if let Some(out) = stop(self) {
                break out;
            }
            let start_pending = !self.turn_starts.is_empty();
            #[cfg(test)]
            let start_pending = start_pending && !self.shared.lock().pause_teardown_start_poll;
            tokio::select! {
                biased;
                out = &mut fut => break out,
                () = self.close_replies.send_next(&self.conn), if !self.close_replies.pending.is_empty() => {},
                Some(done) = self.turn_starts.next(), if start_pending => {
                    self.teardown_turn_start(done);
                }
                delivered = deliver_next(&self.sink, &self.shared, &mut self.delivery), if events_open && !self.delivery.is_empty() => {
                    events_open = delivered.is_ok();
                }
                frame = self.inbox.recv(), if inbox_open => match frame {
                    Some(frame) => self.teardown_frame(frame),
                    None => inbox_open = false,
                },
            }
        };
        self.receive_fence();
        out
    }

    fn receive_fence(&mut self) {
        let frames = self.inbox.queued();
        for _ in 0..frames {
            if let Some(frame) = self.inbox.try_recv() {
                self.teardown_frame(frame);
            }
        }
        for _ in 0..self.turn_starts.len() {
            let Some(Some(done)) =
                tokio::task::unconstrained(self.turn_starts.next()).now_or_never()
            else {
                break;
            };
            self.teardown_turn_start(done);
        }
    }

    fn turn_end_unconfirmed(&self) -> bool {
        !self.closing_turns.is_empty() || self.core.turn_end_unconfirmed()
    }

    /// One inbox frame during a teardown RPC (see `rpc_draining`).
    fn teardown_frame(&mut self, frame: Inbound) {
        self.core.recheck_retained_start(|native| {
            self.conn.native_start_still_active(&self.thread_id, native)
        });
        match frame {
            Inbound::TurnAccepted { fleet, native } => {
                self.accept_turn(fleet, &native);
            }
            Inbound::Request { id, method, .. } => {
                let result = crate::protocol::server_requests::fail_closed_reply(&method);
                self.reply_on_close(&id, result);
            }
            Inbound::Notification { method, params } => {
                use crate::protocol::{Notification, decode_notification};
                if method == notification::TURN_STARTED || method == notification::TURN_COMPLETED {
                    match decode_notification(&method, params.as_deref()) {
                        Ok(Notification::TurnStarted(turn)) => {
                            self.closing_turns.insert(turn.id);
                        }
                        Ok(Notification::TurnCompleted(turn)) => {
                            self.closing_turns.remove(&turn.id);
                            self.saw_end = true;
                        }
                        _ => {}
                    }
                }
                self.handle_notification(&method, params.as_deref(), true);
            }
        }
        let late = self.core.late_interrupt.take();
        self.interrupt_nowait(late);
        self.emit_history_closure(true);
        self.actions.clear();
        self.stage_events(true);
    }

    fn handle_notification(&mut self, method: &str, params: Option<&RawValue>, teardown: bool) {
        if method == notification::THREAD_CLOSED {
            self.compact_close_seen |= self.inbox.confirms_close();
        }
        let recorded = (!teardown || drain_notification(method))
            && self
                .core
                .on_notification(method, params, &mut self.out, &mut self.actions);
        if !recorded && !content_free_notification(method) {
            self.inbox.history().record_omission();
        }
    }

    fn teardown_turn_start(&mut self, done: RpcDone) {
        if matches!(done, RpcDone::TurnStart { .. }) {
            self.shared.lock().pending_start_reply_count -= 1;
        }
        match done {
            RpcDone::TurnStart {
                fleet,
                result: Err(err),
            } => {
                let refused = !turn_may_have_started(&err);
                self.core.turn_start_failed(
                    fleet,
                    TurnOutcome::Interrupted,
                    refused.then_some(err),
                    &mut self.out,
                );
                if refused {
                    self.core.forget_provisional_end(fleet);
                }
            }
            RpcDone::TurnStartTimedOut {
                fleet,
                submitted,
                late_deadline,
            } => {
                self.retain_turn_start_reply(fleet, submitted, late_deadline);
            }
            _ => return,
        }
        self.emit_history_closure(true);
        self.stage_events(true);
    }

    async fn finish(mut self, exit: Exit) {
        let mut exited_error: Option<String> = None;
        let mut lost = None;
        let mut deadline = match exit {
            Exit::Closed { deadline } => deadline,
            _ => Instant::now() + EXIT_GRACE,
        };
        if matches!(&self.lease, Some(lease) if lease.siblings() == 0) {
            deadline -= Duration::from_secs(24); // A lone session keeps 16 s.
        }
        match exit {
            Exit::Closed { .. } => {
                self.teardown(deadline).await;
            }
            Exit::SinkClosed => {
                // Nobody listens: no events, and no `Exited`.
                self.teardown(deadline).await;
                let _ = self.finish_events(None, None, deadline, false).await;
                self.spawn_unload();
                return;
            }
            Exit::ConnectionLost => {
                if !self.conn.is_closed() {
                    // The inbox ended but the process is alive: the connection
                    // dropped this thread's route because the consumer
                    // stalled. The server still runs the thread.
                    self.learn_turn_id(deadline).await;
                    self.abandon_thread().await;
                }
                let clean = self.conn.closed_by_shutdown();
                let reason = self.conn.closed_reason().map_or_else(
                    || "event stream ended (consumer stalled)".to_owned(),
                    |r| r.to_string(),
                );
                if !clean {
                    exited_error = Some(reason.clone());
                }
                lost = Some((reason, clean));
            }
            Exit::ThreadGone => {
                let reason = "the codex server closed the thread".to_owned();
                lost = Some((reason.clone(), false));
                exited_error = Some(reason);
            }
        }
        let terminal = self
            .finish_events(
                exited_error,
                lost,
                deadline,
                matches!(exit, Exit::ThreadGone),
            )
            .await;
        self.spawn_unload();
        terminal.spawn();
    }

    /// Hands an unconfirmed unload, and the thread's inbox, to the
    /// background (see `finish_unload`). The inbox stays routed, so a turn
    /// that the thread starts after the session left is still seen.
    fn spawn_unload(self) {
        let Self {
            unload,
            inbox,
            compact_proof,
            compact_process_stop,
            core,
            shared,
            teardown_overflow,
            close_replies,
            ..
        } = self;
        let tail = (shared.lock().compact_enqueued
            && !teardown_overflow
            && !close_replies.unconfirmed()
            && compact_proof.borrow().is_none())
        .then_some(CompactionCloseTail {
            core,
            proof: compact_proof,
            items: Vec::new(),
            bytes: 0,
        });
        if let Some(unload) = unload {
            tokio::spawn(finish_unload(unload, inbox, tail, close_replies));
        } else if let Some(tail) = tail {
            tokio::spawn(observe_compaction_close(inbox, tail, compact_process_stop));
        }
    }

    /// Best-effort server-side cleanup for a thread whose route is gone, so
    /// nothing keeps running (or waiting for an answer) for a session that
    /// no longer listens: cancel approvals and tool calls, interrupt the
    /// turn, unsubscribe. The last answer, or `TEARDOWN_STEP`, is waited for:
    /// a stop of the process drops what is not written yet.
    async fn abandon_thread(&mut self) {
        warn!(thread = %self.thread_id, "thread route dropped for a stalled consumer; interrupting and unsubscribing");
        self.shared.lock().closed = true;
        let revoked = self.revoke_pending().await;
        self.core.approvals_revoked(&revoked, &mut self.out);
        self.cancel_tool_calls().await;
        if let Some(turn_id) = self.core.codex_turn() {
            self.conn.send_nowait(
                client::TURN_INTERRUPT,
                &TurnInterruptParams {
                    thread_id: self.thread_id.clone(),
                    turn_id,
                },
            );
        }
        let params = ThreadIdParams {
            thread_id: self.thread_id.clone(),
        };
        let step = self.cfg.request_timeout.min(TEARDOWN_STEP);
        let _: Result<Value, _> = self
            .conn
            .request(client::THREAD_UNSUBSCRIBE, &params, step)
            .await;
    }

    async fn finish_events(
        &mut self,
        mut error: Option<String>,
        lost: Option<(String, bool)>,
        deadline: Instant,
        mut confirmed: bool,
    ) -> TerminalDelivery {
        let compact_enqueued = self.shared.lock().compact_enqueued;
        let mut reaped = false;
        self.compact_process_stop = self.lease.as_ref().map(|lease| lease.process_stop());
        if let Some(lease) = self.lease.clone() {
            let stop = loop {
                let closed = self.conn.is_closed();
                if closed {
                    lease.ensure_stopping(
                        "The connection closed before process termination was confirmed",
                    );
                }
                // A retired process may still be stopping. This includes siblings:
                // none may resume the same rollout until the old writer is gone.
                let stop = self
                    .rpc_draining(
                        tokio::time::timeout_at(deadline, lease.wait_for_shutdown()),
                        |_| None,
                    )
                    .await;
                if closed || !self.conn.is_closed() {
                    break stop;
                }
            };
            match stop.unwrap_or_else(|_| {
                Err(CodexError::Shutdown(
                    "process stop was not confirmed before the session exit deadline".into(),
                ))
            }) {
                Ok(stopped) => {
                    reaped = stopped;
                    confirmed |= stopped;
                }
                Err(err) => {
                    error = Some(match error.take() {
                        Some(first) => format!("{first}. Process stop failed: {err}"),
                        None => err.to_string(),
                    });
                }
            }
            // Refuse the thread until its process is gone, also on `Err`. Siblings keep their turns.
            if let Some(cause) = &error
                && !confirmed
                && let Ok(held) = lease
                    .quarantine(&self.thread_id, cause, QUARANTINE_LOCK_WAIT)
                    .await
            {
                tokio::spawn(held.settle_on_stop());
            }
            if error.is_none()
                && let Some(cause) = lease.retirement_cause()
            {
                self.out.push(notice(
                    Severity::Warning,
                    "codex_process_retired",
                    format!("Fleet retired the shared Codex app-server: {cause}. The conversation remains resumable."),
                ));
            }
            self.lease.take();
        }
        // The slot is free before the stream ends: whoever sees `Exited` may
        // immediately open another session on the process.
        // This session's thread is quarantined. If it held the last lease,
        // the drained process is stopping now: report that stop like a
        // retire (no siblings wait on it), so an unconfirmed stop fails this
        // session and keeps it refused, as for a closed connection.
        if self.unload.is_some() {
            self.receive_fence();
        }
        if lost.is_none() {
            self.end_adopted_turn();
        }
        self.drain_close_replies(deadline).await;
        if lost.is_none() {
            self.end_adopted_turn();
        }
        if let Some(unload) = &self.unload
            && !unload.quarantine.process_stopping()
        {
            if self.conn.is_closed() {
                unload
                    .quarantine
                    .retire("The connection closed during thread close");
            } else if self.turn_end_unconfirmed() && !self.close_replies.unconfirmed() {
                unload
                    .quarantine
                    .retire("A turn started during thread close and its end was not confirmed");
            }
        }
        if let Some(unload) = &self.unload
            && unload.quarantine.process_stopping()
        {
            let stop = unload.quarantine.process_stop();
            let result = self
                .rpc_draining(
                    tokio::time::timeout_at(deadline, stop.result_if_stopping()),
                    |_| None,
                )
                .await;
            if lost.is_none() {
                self.end_adopted_turn();
            }
            match result.unwrap_or_else(|_| {
                Some(Err(CodexError::Shutdown(
                    "quarantined process stop was not confirmed before the session exit deadline"
                        .into(),
                )))
            }) {
                Some(Ok(())) => {
                    reaped = true;
                    confirmed = true;
                }
                None => {}
                Some(Err(err)) => {
                    error = Some(match error.take() {
                        Some(first) => format!("{first}. Process stop failed: {err}"),
                        None => err.to_string(),
                    });
                }
            }
        }
        if let Some((reason, clean)) = lost {
            self.core
                .session_lost(&reason, clean, confirmed, &mut self.out);
        }
        self.stage_events(true);
        self.publish_gap_notice();
        if compact_enqueued
            && !self.teardown_overflow
            && !self.close_replies.unconfirmed()
            && !self.inbox.observed_history_loss()
            && self.core.compaction_tail_complete()
            && (self.compact_close_seen || (reaped && self.inbox.drained_to_eof()))
        {
            self.compact_proof.send_replace(Some(
                fleet_harness::compaction::ThreadCompactionRelease {
                    items: Arc::from([]),
                    transcript_gap: self.inbox.history().notification_gap(),
                    // The live session reported its proofs as events.
                    settled: Arc::from([]),
                },
            ));
        }
        if self.teardown_overflow && error.is_none() {
            error = Some("Codex exit event buffer filled".into());
        }
        if self.close_replies.unconfirmed() && error.is_none() {
            error = Some("A Codex server request could not be cancelled during close".into());
        }
        let mut events = std::mem::take(&mut self.delivery);
        events.push_back(if confirmed {
            HarnessEvent::Exited { error }
        } else {
            HarnessEvent::UnconfirmedExit { error }
        });
        TerminalDelivery {
            sink: self.sink.clone(),
            shared: Arc::clone(&self.shared),
            events,
            deadline,
        }
    }

    /// Revokes approvals, interrupts the running turn, ends it, and releases
    /// the thread on the server. Both modes archive: unsubscribe alone leaves
    /// a loaded thread that ignores fresh endpoint config on resume. The
    /// driver unarchives before resuming the same conversation.
    ///
    /// `TEARDOWN_STEP` limits the first archive wait. Outside shutdown, a
    /// shared session can wait up to 30 s from close for a turn end or unload.
    /// If no turn can still run, a failed or slow archive leads to quarantine
    /// ([`Lease::quarantine`]), the process drains (its other sessions keep
    /// their turns), and the archive finishes or is sent again in the
    /// background. The session exits at once and stays resumable; a resume
    /// waits until the old process confirms the unload or has stopped.
    ///
    /// The process is stopped here (retired, see `finish_events`) only when
    /// the connection closed, or when this session's own turn was running
    /// and neither its interrupt nor the unload was confirmed: then nothing
    /// else can end that turn, and a stopped session must not keep running
    /// commands in its worktree.
    async fn teardown(&mut self, deadline: Instant) {
        let close = *self.close_rx.borrow();
        let started = close.map_or_else(Instant::now, |end| end - EXIT_GRACE);
        {
            self.shared.lock().closed = true;
        }
        self.cmd_rx.close();
        for _ in 0..self.cmd_rx.len() {
            if let Ok(Cmd::StartTurn {
                fleet,
                submitted,
                deadline,
            }) = self.cmd_rx.try_recv()
            {
                self.spawn_turn_start(fleet, submitted, deadline);
            }
        }
        self.rpcs.abort_all();
        let late = self.core.late_interrupt.take();
        self.interrupt_nowait(late);
        self.cancel_teardown_requests();
        self.drain_close_replies(deadline).await;
        self.learn_turn_id(deadline).await;

        if let Some(turn_id) = self.core.codex_turn() {
            self.interrupt_and_wait(turn_id, deadline).await;
        }
        // A turn Codex has not ended yet is ended here as interrupted, and
        // recorded as fleet's own end (like the interrupt watchdog's), so a
        // `turn/completed` that comes during the archive wait still counts.
        if self.shared.lock().turn.is_some() {
            self.core.force_end_turn(&mut self.out);
        }
        self.emit_history_closure(true);
        self.stage_events(true);

        if self.conn.is_closed() {
            if let Some(lease) = &self.lease {
                lease.ensure_stopping("The connection closed before thread unload");
            }
            return;
        }
        // The request runs with the full timeout in its own task, so a reply
        // that comes after `TEARDOWN_STEP` still confirms the unload.
        let mut archive = tokio::spawn(archive_thread(
            self.conn.clone(),
            self.thread_id.clone(),
            self.cfg.request_timeout,
        ));
        let archive_deadline = self.teardown_step(deadline);
        let mut first = self
            .rpc_draining(
                tokio::time::timeout_at(archive_deadline, &mut archive),
                |_| None,
            )
            .await;
        #[cfg(test)]
        if let Some(observed) = self.shared.lock().teardown_archive_observed.take() {
            let _ = observed.send(());
        }
        let compact_enqueued = self.shared.lock().compact_enqueued;
        let archive_accepted = matches!(&first, Ok(Ok(Ok(()))));
        if first.is_ok() && (self.core.has_local_ends() || (archive_accepted && compact_enqueued)) {
            self.rpc_draining(tokio::time::sleep_until(archive_deadline), |actor| {
                (!actor.core.has_local_ends()
                    && (!archive_accepted || !compact_enqueued || actor.compact_close_seen))
                    .then_some(())
            })
            .await;
        }
        // A turn that Codex started on its own during the wait: ask it to
        // stop, and count it as unconfirmed (the end it would need has not
        // come).
        self.end_adopted_turn();
        let siblings = self.lease.as_ref().map_or(0, |lease| lease.siblings());
        if !archive_accepted
            && siblings > 0
            && self.turn_end_unconfirmed()
            && !self.close_replies.unconfirmed()
            && let Some(lease) = self.lease.clone()
        {
            let tree = self.shared.lock().tree_stop;
            let cutoff = tree.map_or(deadline, |start| deadline.min(start + EXIT_GRACE));
            let wait = async {
                tokio::select! { biased;
                    () = async {
                        if first.is_err() { first = Ok((&mut archive).await); }
                        if !matches!(first, Ok(Ok(Ok(())))) { std::future::pending::<()>().await; }
                    } => {},
                    () = lease.shutdown.cancelled() => {},
                    () = lease.connection().closed() => {},
                    () = tokio::time::sleep_until(cutoff - Duration::from_secs(10)) => {},
                }
            };
            let ended = |actor: &Self| (!actor.turn_end_unconfirmed()).then_some(());
            self.rpc_draining(wait, ended).await;
            self.end_adopted_turn();
        }
        let unloaded = matches!(first, Ok(Ok(Ok(()))));
        let elapsed_ms = started.elapsed().as_millis();
        let proof = match (unloaded, self.saw_end && !self.turn_end_unconfirmed()) {
            (true, _) => "unload",
            (_, true) => "turn_end",
            _ => "none",
        };
        tracing::info!(siblings, proof, elapsed_ms, "codex unload");
        let (err, pending) = match first {
            Ok(Ok(Ok(()))) => return,
            Ok(Ok(Err(err))) => (err, None),
            Ok(Err(join)) => (
                CodexError::Protocol(format!("archive task failed: {join}")),
                None,
            ),
            Err(_elapsed) => (
                CodexError::Timeout {
                    method: client::THREAD_ARCHIVE,
                },
                Some(archive),
            ),
        };
        let Some(lease) = self.lease.clone() else {
            return;
        };
        if self.conn.is_closed() {
            if let Some(pending) = pending {
                pending.abort();
            }
            lease.ensure_stopping("The connection closed during thread unload");
            return;
        }
        // Whether no turn of this thread can still run on the server: only
        // Codex's `turn/completed` proves a turn is over (a reply to
        // `turn/interrupt` only accepts the request). A turn fleet ended
        // itself (above, the interrupt watchdog, or a `turn/start` Codex may
        // have taken) is not proof either.
        if self.turn_end_unconfirmed() && !self.close_replies.unconfirmed() {
            if let Some(pending) = pending {
                pending.abort();
            }
            warn!(thread = %self.thread_id, %err, other_active_turns = self.conn.other_active_turns(&self.thread_id), "neither the turn interrupt nor the codex thread unload was confirmed; retiring its app-server");
            lease.retire(&format!(
                "The running turn could not be interrupted and the thread unload was not confirmed ({err})"
            ));
            return;
        }
        let thread = self.thread_id.clone();
        let reason = err.to_string();
        let lock_wait =
            QUARANTINE_LOCK_WAIT.min(deadline.saturating_duration_since(Instant::now()));
        // It ends at `lock_wait`: a limit here would stop the server for time alone.
        let quarantine = self
            .rpc_draining(lease.quarantine(&thread, &reason, lock_wait), |_| None)
            .await;
        let quarantine = match quarantine {
            Ok(quarantine) => quarantine,
            // When in doubt, retire: a quarantine that is not safe or not
            // durable must not stand in for a stop.
            Err(why) => {
                if let Some(pending) = pending {
                    pending.abort();
                }
                if self.close_replies.unconfirmed() {
                    warn!(thread = %self.thread_id, %err, why, "codex thread close failed with undelivered replies; leaving sibling sessions running");
                } else {
                    warn!(thread = %self.thread_id, %err, why, "codex thread unload not confirmed and it cannot be quarantined; retiring its app-server");
                    lease.retire(&format!(
                        "The thread unload was not confirmed ({err}), and the thread could not be quarantined: {why}"
                    ));
                }
                return;
            }
        };
        warn!(thread = %self.thread_id, %err, "codex thread unload not confirmed; quarantining the thread and draining its app-server");
        self.unload = Some(PendingUnload {
            quarantine,
            conn: self.conn.clone(),
            thread_id: self.thread_id.clone(),
            timeout: self.cfg.request_timeout,
            pending,
        });
    }

    /// Ends a turn that became active during teardown (Codex started it on
    /// its own): sends `turn/interrupt` without waiting, and ends it as
    /// fleet's own end, so it counts as unconfirmed until Codex ends it.
    fn end_adopted_turn(&mut self) {
        if self.shared.lock().turn.is_none() {
            return;
        }
        self.interrupt_nowait(self.core.codex_turn());
        self.core.force_end_turn(&mut self.out);
    }

    fn interrupt_nowait(&self, native: Option<String>) {
        if let Some(turn_id) = native {
            self.conn.send_nowait(
                client::TURN_INTERRUPT,
                &TurnInterruptParams {
                    thread_id: self.thread_id.clone(),
                    turn_id,
                },
            );
        }
    }

    /// Sends `turn/interrupt` and waits, at most `TEARDOWN_STEP`, for Codex to
    /// end the turn (`turn/completed`), which this processes as usual. Server
    /// requests that arrive meanwhile are answered fail-closed.
    async fn interrupt_and_wait(&mut self, turn_id: String, deadline: Instant) {
        let step = self.teardown_step(deadline);
        let conn = self.conn.clone();
        let params = TurnInterruptParams {
            thread_id: self.thread_id.clone(),
            turn_id,
        };
        let request = async move {
            if let Err(err) = conn
                .request::<_, Value>(
                    client::TURN_INTERRUPT,
                    &params,
                    step.saturating_duration_since(Instant::now()),
                )
                .await
            {
                debug!(%err, "turn/interrupt during close failed");
            }
            std::future::pending::<()>().await;
        };
        self.rpc_draining(async move {
            tokio::select! { biased; () = tokio::time::sleep_until(step) => {}, () = request => {} }
        }, |actor| actor.shared.lock().turn.is_none().then_some(())).await;
    }

    async fn learn_turn_id(&mut self, deadline: Instant) {
        self.rpc_draining(
            tokio::time::sleep_until(self.teardown_step(deadline)),
            |actor| {
                (actor.core.codex_turn().is_some()
                    || actor.shared.lock().turn.is_none()
                    || actor.turn_starts.is_empty())
                .then_some(())
            },
        )
        .await;
    }

    fn teardown_step(&self, deadline: Instant) -> Instant {
        deadline.min(Instant::now() + self.cfg.request_timeout.min(TEARDOWN_STEP))
    }
}

/// `thread/archive` for `thread_id`.
async fn archive_thread(
    conn: Connection,
    thread_id: String,
    timeout: Duration,
) -> Result<(), CodexError> {
    conn.archive_thread(thread_id, timeout).await.map(drop)
}

/// An unconfirmed unload handed from `Actor::teardown` to `finish_unload`.
struct PendingUnload {
    quarantine: Quarantine,
    conn: Connection,
    thread_id: String,
    timeout: Duration,
    /// The first `thread/archive`, still in flight.
    pending: Option<tokio::task::JoinHandle<Result<(), CodexError>>>,
}

fn drain_notification(method: &str) -> bool {
    matches!(
        method,
        notification::TURN_STARTED
            | notification::TURN_COMPLETED
            | notification::ITEM_STARTED
            | notification::ITEM_COMPLETED
    )
}

struct CompactionCloseTail {
    core: Engine,
    proof: watch::Sender<Option<fleet_harness::compaction::ThreadCompactionRelease>>,
    items: Vec<Item>,
    bytes: usize,
}

impl CompactionCloseTail {
    fn record(&mut self, inbox: &ThreadInbox, frame: &Inbound) -> bool {
        if let Inbound::TurnAccepted { fleet, native } = frame {
            let mut events = Vec::new();
            self.core.turn_accepted(*fleet, native, &mut events);
            self.record_items(events);
        }
        let Inbound::Notification { method, params } = frame else {
            return self.items.len() <= TEARDOWN_EVENTS;
        };
        if method == notification::THREAD_CLOSED {
            if inbox.confirms_close() {
                self.finish(inbox);
            }
            return false;
        }
        let mut recorded = false;
        if drain_notification(method) {
            self.bytes += params.as_deref().map_or(0, |raw| raw.get().len());
            if self.bytes > COMPACTION_TAIL_BYTES {
                return false;
            }
            let mut events = Vec::new();
            recorded =
                self.core
                    .on_notification(method, params.as_deref(), &mut events, &mut Vec::new());
            recorded &= matches!(
                method.as_str(),
                notification::ITEM_STARTED | notification::ITEM_COMPLETED
            );
            self.record_items(events);
        }
        if !recorded && !content_free_notification(method) {
            inbox.history().record_omission();
        }
        !self.core.history_items_lost && self.items.len() <= TEARDOWN_EVENTS
    }

    fn record_items(&mut self, events: Vec<EventKind>) {
        self.items
            .extend(events.into_iter().filter_map(|event| match event {
                EventKind::ItemUpserted { item } => Some(item),
                _ => None,
            }));
    }

    fn finish(&mut self, inbox: &ThreadInbox) {
        if self.core.compaction_tail_complete() && !inbox.observed_thread_history_loss() {
            self.proof
                .send_replace(Some(fleet_harness::compaction::ThreadCompactionRelease {
                    items: std::mem::take(&mut self.items).into(),
                    transcript_gap: inbox.history().notification_gap(),
                    settled: self.core.take_settled().into(),
                }));
        }
    }
}

async fn observe_compaction_close(
    mut inbox: ThreadInbox,
    mut tail: CompactionCloseTail,
    process_stop: Option<ProcessStop>,
) {
    while let Some(frame) = inbox.recv().await {
        if !tail.record(&inbox, &frame) {
            return;
        }
        if let Inbound::Request { id, method, .. } = frame {
            inbox.connection().respond_nowait(
                &id,
                crate::protocol::server_requests::fail_closed_reply(&method),
            );
        }
    }
    if inbox.drained_to_eof()
        && !inbox.observed_history_loss()
        && let Some(stop) = process_stop
        && matches!(stop.wait().await, Some(Ok(())))
    {
        tail.finish(&inbox);
    }
}

/// The background end of an unconfirmed unload (see `Actor::teardown`).
/// Detached from the session, so none of it counts against the exit grace:
/// waits for the archive still in flight, else sends it once more; a
/// confirmed archive clears the quarantine. Otherwise the quarantine ends when
/// the drained process has stopped.
///
/// Until then the thread is still loaded on the process, so its inbox is
/// kept and read here: a `turn/started` means Codex started a turn on its
/// own (a goal follow-up) after the session left, and only a stop of the
/// process can end it, so the process is retired. So does a lost route
/// while the connection is open: nothing would see such a turn then. Server
/// requests are answered fail-closed.
async fn finish_unload(
    unload: PendingUnload,
    inbox: ThreadInbox,
    compaction_tail: Option<CompactionCloseTail>,
    close_replies: CloseReplies,
) {
    let PendingUnload {
        quarantine,
        conn,
        thread_id,
        timeout,
        pending,
    } = unload;
    let mut watch = UnloadWatch {
        inbox: Some(inbox),
        inbox_open: true,
        conn: conn.clone(),
        quarantine: &quarantine,
        thread_id: &thread_id,
        compaction_tail,
        close_replies,
    };
    let confirmed = watch
        .run(async {
            let mut confirmed = match pending {
                Some(pending) => pending.await.unwrap_or_else(|join| {
                    Err(CodexError::Protocol(format!("archive task failed: {join}")))
                }),
                None => Err(CodexError::Protocol("archive refused".into())),
            };
            if confirmed.is_err() && !conn.is_closed() {
                tokio::time::sleep(ARCHIVE_RETRY_PAUSE).await;
                if !conn.is_closed() {
                    confirmed = archive_thread(conn.clone(), thread_id.clone(), timeout).await;
                }
            }
            confirmed
        })
        .await;
    // A retire during the wait leaves the thread loaded until the process
    // has stopped: only that stop clears the quarantine then.
    if confirmed.is_ok() && !quarantine.process_stopping() {
        let replies = &mut watch.close_replies;
        let _ = tokio::time::timeout(TEARDOWN_STEP.min(timeout), async {
            while !replies.pending.is_empty() {
                replies.send_next(&conn).await;
            }
        })
        .await;
        debug!(thread = %thread_id, "codex thread unload confirmed late; quarantine cleared");
        let tail = watch.compaction_tail.take();
        let inbox = watch.inbox.take();
        drop(watch);
        let stop = quarantine.process_stop();
        quarantine.clear();
        if let (Some(inbox), Some(tail)) = (inbox, tail) {
            observe_compaction_close(inbox, tail, Some(stop)).await;
        }
        return;
    }
    if let Err(err) = &confirmed {
        warn!(thread = %thread_id, %err, "codex thread unload still not confirmed; it stays quarantined until its app-server stops");
    }
    let stop = quarantine.process_stop();
    let stopped = watch.run(async { tokio::time::timeout(LONG_DRAIN, stop.wait()).await });
    let stopped = if let Ok(stopped) = stopped.await {
        stopped
    } else {
        warn!(
            thread = %thread_id,
            drain_secs = LONG_DRAIN.as_secs(),
            "a codex app-server has drained for a long time with a quarantined thread; its sessions still run, and daemon shutdown stops it"
        );
        watch.run(stop.wait()).await
    };
    let tail = watch.inbox.take().zip(watch.compaction_tail.take());
    drop(watch);
    quarantine.settle_on_stop().await;
    if matches!(stopped, Some(Ok(())))
        && let Some((inbox, tail)) = tail
    {
        observe_compaction_close(inbox, tail, Some(stop)).await;
    }
}

/// Reads a quarantined thread's inbox while `finish_unload` waits.
struct UnloadWatch<'a> {
    inbox: Option<ThreadInbox>,
    inbox_open: bool,
    conn: Connection,
    quarantine: &'a Quarantine,
    thread_id: &'a str,
    close_replies: CloseReplies,
    compaction_tail: Option<CompactionCloseTail>,
}

impl UnloadWatch<'_> {
    /// Runs `fut` while it reads the inbox (see `finish_unload`).
    async fn run<T>(&mut self, fut: impl std::future::Future<Output = T>) -> T {
        tokio::pin!(fut);
        loop {
            let Some(inbox) = self.inbox.as_mut().filter(|_| self.inbox_open) else {
                return fut.await;
            };
            tokio::select! {
                out = &mut fut => return out,
                () = self.close_replies.send_next(&self.conn), if !self.close_replies.pending.is_empty() => {},
                frame = inbox.recv() => {
                    if let Some(frame) = &frame
                        && self.compaction_tail.as_mut().is_some_and(|tail| !tail.record(inbox, frame))
                    {
                        self.compaction_tail = None;
                    }
                    match frame {
                    Some(Inbound::TurnAccepted { .. }) => {}
                    Some(Inbound::Request { id, method, .. }) => {
                        let reply = crate::protocol::server_requests::fail_closed_reply(&method);
                        self.close_replies.push(id, reply);
                    }
                    Some(Inbound::Notification { method, .. }) => {
                        if method == notification::TURN_STARTED && !self.quarantine.process_stopping() {
                            warn!(thread = %self.thread_id, "a quarantined codex thread started a turn after its session left; retiring its app-server");
                            self.quarantine.retire(
                                "A thread whose session had left started a turn, and nothing else can end it",
                            );
                        }
                    }
                    // The connection closed, or the route was dropped (a
                    // stalled consumer). With the connection still open and
                    // the unload not confirmed, nothing would see a turn the
                    // thread starts: when in doubt, retire.
                    None => {
                        self.inbox_open = false;
                        if !inbox.drained_to_eof() {
                            self.compaction_tail = None;
                        }
                        if !self.conn.is_closed() && !self.quarantine.process_stopping() {
                            warn!(thread = %self.thread_id, "a quarantined codex thread lost its route before its unload was confirmed; retiring its app-server");
                            self.quarantine.retire(
                                "A thread whose session had left lost its event route before its unload was confirmed",
                            );
                        }
                    }
                    }
                },
            }
        }
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
pub(crate) mod tests;
