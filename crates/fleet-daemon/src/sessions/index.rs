//! In-memory index of the sessions that hold (or are acquiring) a harness.
//!
//! Only live sessions appear here. A `Parked`/`Stopped`/`Failed` session costs
//! nothing in memory: reads go to the store, and a send to a parked session
//! claims its slot with [`Slot::Opening`] while it is resumed. The map is a
//! single `RwLock<HashMap>`; the per-event paths never touch it (actors keep
//! their own [`Live`] handle), so it is only taken on create/resume/finish and
//! on the O(live) admission and idle scans.
//!
//! Next to the map sits the registry of **holds** (see [`super::env::Hold`]):
//! every session that is queued for admission, opening, or live in a worktree.
//! A forced worktree removal uses it to cancel sessions that have no actor
//! yet, and `RemoveProject` uses it to refuse while sessions run in the
//! project. (The authoritative "is anyone using this checkout" answer is the
//! `WorktreeService` lease count; the registry only adds cancellation and the
//! project attribution.)

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicI64, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};

use crate::error::{ServiceError, UnsentCause};
use compact_str::CompactString;
use fleet_core::commands::CommandReport;
use fleet_core::event::ApprovalRequest;
use fleet_core::model::{PermissionMode, Session};
use fleet_core::{Capabilities, ProjectId, SessionId, WorktreeId};
use fleet_harness::{CloseMode, HarnessSession};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::actor::{CallError, Command};
use super::compact::CompactionMarker;
use crate::credentials::ToolBusy;
use crate::error::ServiceResult;

/// Process identities served by one live session and its current autonomy
/// floor. The opener shares this with the process callback before a [`Live`]
/// exists; the actor keeps it current as row or harness modes change. The
/// credentials registry keeps each bound process floor sticky. The admission
/// owns a revocation guard so retained `Live` handles cannot keep process
/// bindings alive after the harness ends.
pub(super) struct ProcessBindings {
    credentials: Arc<crate::credentials::Credentials>,
    session: SessionId,
    state: Mutex<ProcessBindingState>,
}

struct ProcessBindingState {
    /// The floor to give a process the first time this session sees it. It
    /// tracks current autonomy; the registry keeps already-bound processes
    /// sticky when this value later rises.
    current_floor: PermissionMode,
    /// The lowest floor this session has had during this open. A process
    /// floor below it was lowered by another session sharing the process.
    lowest_floor: PermissionMode,
    /// The harness may share a process between sessions (Codex, ACP). Then
    /// a process floor below the current floor restarts the session, not
    /// only one below `lowest_floor`.
    pooled: bool,
    active: bool,
    identities: HashMap<crate::ctx::ProcessIdentity, crate::credentials::ProcessGuard>,
    /// A harness process was reported whose start time could not be read,
    /// so it is not bound: callers from this session are held to `plan`.
    unresolved: bool,
}

impl ProcessBindings {
    pub(super) fn new(
        credentials: Arc<crate::credentials::Credentials>,
        session: SessionId,
        floor: PermissionMode,
        pooled: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            credentials,
            session,
            state: Mutex::new(ProcessBindingState {
                current_floor: floor,
                lowest_floor: floor,
                pooled,
                active: true,
                identities: HashMap::new(),
                unresolved: false,
            }),
        })
    }

    /// Records a harness process at the instant the callback identifies it.
    /// The start time distinguishes a recycled PID from the old process.
    pub(super) fn bind(&self, pid: u32) {
        let Some(start_time) = fleet_proc::process_start_time(pid) else {
            self.state.lock().unresolved = true;
            return;
        };
        let identity = crate::ctx::ProcessIdentity { pid, start_time };
        let mut state = self.state.lock();
        if !state.active || state.identities.contains_key(&identity) {
            return;
        }
        let floor = state.current_floor;
        let guard = self
            .credentials
            .register_process(identity, self.session, floor);
        state.identities.insert(identity, guard);
    }

    /// The harness process identities bound to this session (usually one),
    /// and whether a reported process could not be identified.
    pub(super) fn identities(&self) -> crate::reach::HarnessProcesses {
        let state = self.state.lock();
        crate::reach::HarnessProcesses {
            identities: state.identities.keys().copied().collect(),
            unresolved: state.unresolved,
        }
    }

    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(super) fn can_list_extensions(&self) -> bool {
        let processes = self.identities();
        let [identity] = processes.identities.as_slice() else {
            return false;
        };
        !processes.unresolved
            && matches!(self.credentials.process_authority(*identity),
            Some((served, PermissionMode::FullAccess)) if served == [self.session])
    }

    pub(super) fn history_process(&self) -> Option<fleet_store::HistoryProcess> {
        let state = self.state.lock();
        if state.unresolved || state.identities.len() != 1 {
            return None;
        }
        state
            .identities
            .keys()
            .next()
            .map(|identity| fleet_store::HistoryProcess {
                pid: identity.pid,
                start_time: identity.start_time,
            })
    }

    /// Updates the current session floor, which may have risen before a
    /// process is first observed. Existing process floors remain sticky in
    /// `Credentials::lower_floor`.
    pub(super) fn set_current_floor(&self, floor: PermissionMode) {
        let mut state = self.state.lock();
        if !state.active {
            return;
        }
        if floor == state.current_floor {
            return;
        }
        state.current_floor = floor;
        if floor.within(state.lowest_floor) {
            state.lowest_floor = floor;
        }
        for identity in state.identities.keys().copied() {
            self.credentials.lower_floor(identity, floor);
        }
    }

    /// Whether a harness process of this open is held below the floor a
    /// restart would give it, so that a restart onto a fresh process frees
    /// the session.
    ///
    /// For a pooled harness (Codex, ACP) that is the session's current
    /// floor: a process can stay held below it after the session itself was
    /// lowered and then raised again (the agent refused a switch to plan, or
    /// raised itself with its own plan tool), or after a pooled neighbour
    /// was lowered on it. For a harness with one process per
    /// session (Claude) only a floor below anything this session ran in
    /// counts, as before: Claude stays out. Its process served
    /// the lower mode itself, and its callers stay held to that floor until
    /// the next restart (fail closed).
    pub(super) fn held_below_floor(&self) -> bool {
        let state = self.state.lock();
        let floor = if state.pooled {
            state.current_floor
        } else {
            state.lowest_floor
        };
        state.identities.keys().any(|identity| {
            self.credentials
                .recorded_floor(*identity)
                .is_some_and(|held| !floor.within(held))
        })
    }

    /// Takes back every binding: `again` before the open's next attempt, else for good.
    pub(super) fn revoke(&self, again: bool) {
        let mut state = self.state.lock();
        state.active &= again;
        state.unresolved &= !again;
        let mut sweep = false;
        for (_, mut guard) in state.identities.drain() {
            sweep |= guard.unregister().is_some();
        }
        drop(state);
        if sweep {
            self.credentials.sweep_exited();
        }
    }

    pub(super) fn admission_guard(self: &Arc<Self>) -> ProcessBindingsAdmission {
        ProcessBindingsAdmission(Arc::clone(self))
    }
}

/// The admission owns this guard independently of the actor's `Live` handle.
pub(super) struct ProcessBindingsAdmission(Arc<ProcessBindings>);

impl Drop for ProcessBindingsAdmission {
    fn drop(&mut self) {
        self.0.revoke(false);
    }
}

/// What the actor is doing, as seen lock-free by the admission and idle scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Phase {
    /// Harness is being opened.
    Starting = 0,
    /// Ready for input, no turn.
    Idle = 1,
    /// A turn is running or blocked on an approval.
    Busy = 2,
    /// Being closed / already terminal.
    Closing = 3,
}

impl Phase {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Starting,
            1 => Self::Idle,
            2 => Self::Busy,
            _ => Self::Closing,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum MailboxClose {
    Other,
    ParkBeforeDispatch,
    Shutdown,
}

/// Shared handle to a live session: the actor's address plus the small amount
/// of state other tasks may read without asking the actor.
pub(super) struct Live {
    pub(super) id: SessionId,
    pub(super) generation: Generation,
    pub(super) writer_life: Option<(i64, i64)>,
    pub(super) worktree: Option<WorktreeId>,
    /// Its harness can send focused responses.
    pub(super) fleet_tools: bool,
    /// The broker granted Fleet tools for this open.
    pub(super) tool_grant: bool,
    pub(super) credential_generation: Option<u64>,
    tx: mpsc::Sender<Command>,
    pub(super) handle: Arc<dyn HarnessSession>,
    /// Process identities served by this open and the current floor callbacks
    /// use when they arrive after the live actor is constructed.
    process_bindings: Arc<ProcessBindings>,
    phase: AtomicU8,
    pub(super) acp_close: Mutex<Option<AcpClose>>,
    mailbox_close: AtomicU8,
    pending_sends: Mutex<usize>,
    pub(super) compaction_markers: Mutex<Vec<CompactionMarker>>,
    /// Wall-clock millis of the last turn start/end or command.
    pub(super) last_active: AtomicI64,
    /// Wall-clock millis of the last time a person was seen at the session:
    /// a client opened its view (`open_session`), a person's turn started,
    /// a person created or reopened it ([`Live::seen_by_person`]); 0 when
    /// none has since it went live. The last-resort park prefers tabs
    /// nobody looked at recently.
    pub(super) opened: AtomicI64,
    /// Harness supports resume *and* a native id is known: parking is safe.
    pub(super) resumable: AtomicBool,
    /// Claimed by an evictor / idle parker; skipped by further scans. Cleared
    /// by [`EvictionClaim`]'s drop, never by hand.
    evicting: AtomicBool,
    /// Live background tasks or a delegate awaiting their native follow-up:
    /// never evicted or idle-parked while set. The row keeps only actual tasks.
    pub(super) background: AtomicBool,
    /// The last turn of a delegate failed at a usage limit: queued mail waits for its next turn.
    pub(super) limited: AtomicBool,
    pub(super) jobs_revoked: AtomicBool,
    /// The last background report dropped tasks past the cap: a forced
    /// handoff is refused while set (it would stop work nobody was shown).
    /// Only the actor writes it.
    pub(super) background_truncated: AtomicBool,
    /// The running turn sits in the harness's native wait for its own
    /// sub-agents ([`NATIVE_WAIT_TOOL`](fleet_core::event::NATIVE_WAIT_TOOL)).
    /// Only the actor writes it.
    pub(super) native_wait: AtomicBool,
    /// Reasons the broker wants this session kept (set by the broker): a
    /// top-level session waiting for its delegates, a notice still to be
    /// delivered. While above zero it is never evicted or idle-parked. An
    /// explicit park is still allowed. A delegate is never pinned: it is
    /// resumed when something must be delivered to it.
    pub(super) delegates: AtomicU32,
    /// The authoritative session row. Only the actor writes it (briefly,
    /// never across an await); readers clone it.
    pub(super) row: Mutex<Session>,
    /// While a handoff's target opens, until its commit is stored: the row
    /// the store has (the old harness), which reads show instead of `row`.
    /// Boxed: one pointer per live session, the row only while it opens.
    pub(super) provisional: Mutex<Option<Box<Session>>>,
    /// Approval requests the harness asked that nobody answered, oldest
    /// first. Only the actor writes it (briefly, never across an await);
    /// readers (`get_session_detail`, `open_session`) clone it.
    pub(super) approvals: Mutex<Vec<ApprovalRequest>>,
    /// What the harness reported: set by the actor when it starts and
    /// replaced on each later `HarnessEvent::Capabilities` (the live values,
    /// such as an agent's plan). Only the actor writes it (briefly, never
    /// across an await); readers clone it.
    pub(super) caps: Mutex<Option<Capabilities>>,
    /// The plugin selection generations and the harness's plugin lease.
    pub(super) plugins: super::plugins::PluginState,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(super) scopes: crate::ext_scope::Scopes,
    /// The model and reasoning effort the harness runs, which can lag the
    /// row's until the next turn starts (see `sessions::settings`). Only the
    /// actor writes it.
    pub(super) settings: Mutex<super::settings::Applied>,
    /// The permission mode the running turn started in, while one runs. A
    /// harness may keep it for the whole turn (Codex fixes its policy at
    /// `turn/start`) even after a switch, so it bounds the session's
    /// autonomy until the turn ends ([`Live::autonomy`]). Only the actor
    /// writes it.
    pub(super) turn_mode: Mutex<Option<fleet_core::model::PermissionMode>>,
    pub(super) replay_turn: Mutex<Option<fleet_core::TurnId>>,
    /// The endpoint profile's model renaming (requested model -> upstream
    /// id) as of the open; `None` when the session has no endpoint or the
    /// profile renames nothing. A model switched in place goes through it
    /// like the one the session opened with.
    pub(super) endpoint_models: Option<Arc<BTreeMap<CompactString, CompactString>>>,
    pub(super) route_digest: Option<u64>,
    /// The skills and commands the harness last reported (before the
    /// plugin selection is laid over them, see `commands.rs`).
    pub(super) commands: Mutex<Option<Arc<CommandReport>>>,
    /// Permission mode edits received for this session and not yet applied
    /// by its actor ([`ModeEditPending`]).
    pub(super) mode_edits: Arc<AtomicUsize>,
}

pub(super) struct AcpClose {
    pub(super) mode: CloseMode,
    pub(super) tree_stop_admitted: bool,
    /// Stops that joined before the harness accepted the close. `None`: it has.
    pub(super) joined: Option<Vec<Arc<AtomicBool>>>,
    pub(super) result: watch::Sender<Option<ServiceResult<()>>>,
}

/// A permission mode edit received for a live session and not yet applied:
/// while one is held, no automatic allow is proposed for the session. It is
/// registered with the harness too (`HarnessSession::begin_mode_edit`),
/// before the edit is queued.
pub(super) struct ModeEditPending {
    count: Arc<AtomicUsize>,
    harness: Arc<dyn HarnessSession>,
    /// The harness's id for the edit (`None`: it keeps no record).
    pub(super) edit: Option<fleet_harness::ModeEditId>,
    /// The mode the edit asks for: only a report of it settles the edit
    /// once the switch was not confirmed.
    pub(super) mode: fleet_core::model::PermissionMode,
}

pub(super) struct PendingSend<'a>(&'a Mutex<usize>);

impl Drop for PendingSend<'_> {
    fn drop(&mut self) {
        *self.0.lock() -= 1;
    }
}

impl Drop for ModeEditPending {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
        if let Some(edit) = self.edit {
            self.harness.end_mode_edit(edit);
        }
    }
}

impl Live {
    pub(super) fn pending_send(&self) -> PendingSend<'_> {
        *self.pending_sends.lock() += 1;
        PendingSend(&self.pending_sends)
    }

    pub(super) fn idle_without_input(&self) -> bool {
        self.phase() == Phase::Idle && *self.pending_sends.lock() == 0
    }

    pub(super) fn with_no_pending_send(
        &self,
        enqueue: impl FnOnce() -> Result<(), fleet_harness::HarnessError>,
    ) -> Result<(), fleet_harness::HarnessError> {
        let pending = self.pending_sends.lock();
        if *pending != 0 || self.phase() != Phase::Idle {
            return Err(fleet_harness::HarnessError::Busy);
        }
        enqueue()
    }
    /// Counts a mode edit to `mode` as received and registers it with the
    /// harness; it stays pending until the returned value is dropped (once
    /// the actor applied it, or it was refused). A `guarded` edit can be
    /// refused, so it only holds automatic answers: its switch withdraws them.
    pub(super) fn mode_edit_pending(
        &self,
        mode: fleet_core::model::PermissionMode,
        guarded: bool,
    ) -> ModeEditPending {
        let registered = if guarded {
            PermissionMode::FullAccess
        } else {
            mode
        };
        self.mode_edits.fetch_add(1, Ordering::SeqCst);
        ModeEditPending {
            count: Arc::clone(&self.mode_edits),
            harness: Arc::clone(&self.handle),
            edit: self.handle.begin_mode_edit(registered),
            mode,
        }
    }

    /// Whether a mode edit is received but not yet applied.
    pub(super) fn mode_edits_pending(&self) -> bool {
        self.mode_edits.load(Ordering::SeqCst) > 0
    }

    /// The bounds of the autonomy the session's agent may be running with
    /// right now: the row's mode, the mode the harness was last told, and
    /// the one the running turn started in can all differ while a change is
    /// pending (see `sessions::settings`).
    pub(super) fn autonomy(&self) -> super::settings::Autonomy {
        let row = self.row.lock().permission_mode;
        let applied = self.settings.lock().mode;
        let turn = *self.turn_mode.lock();
        super::settings::Autonomy::of(row, applied, turn)
    }

    /// Updates the floor for future bindings and lowers existing process
    /// identities when live autonomy narrows. Existing process floors remain
    /// monotonic in the credentials registry.
    /// The harness process identities bound to this live session.
    pub(super) fn harness_identities(&self) -> crate::reach::HarnessProcesses {
        self.process_bindings.identities()
    }

    /// Sample the three modes separately without waiting under the live index.
    pub(super) fn try_autonomy(&self) -> Result<super::settings::Autonomy, ToolBusy> {
        let row = self.row.try_lock().ok_or(ToolBusy)?.permission_mode;
        let applied = self.settings.try_lock().ok_or(ToolBusy)?.mode;
        let turn = *self.turn_mode.try_lock().ok_or(ToolBusy)?;
        Ok(super::settings::Autonomy::of(row, applied, turn))
    }

    /// Check for one dedicated process without waiting for a binding update.
    pub(super) fn try_dedicated_root(
        &self,
    ) -> Result<Option<crate::ctx::ProcessIdentity>, ToolBusy> {
        let state = self.process_bindings.state.try_lock().ok_or(ToolBusy)?;
        if !state.active || state.pooled || state.unresolved || state.identities.len() != 1 {
            return Ok(None);
        }
        Ok(state.identities.keys().next().copied())
    }

    /// Its harness processes, and this session if they serve no other one. `None`
    /// while the binding is busy: that is no answer.
    pub(super) fn agent(&self) -> Option<(Vec<crate::ctx::ProcessIdentity>, Option<SessionId>)> {
        let state = self.process_bindings.state.try_lock()?;
        let agent = (!state.pooled).then_some(self.id);
        Some((state.identities.keys().copied().collect(), agent))
    }

    pub(super) fn bound_harness_process(&self, pid: u32) -> Option<crate::ctx::ProcessIdentity> {
        let bindings = self.process_bindings.state.lock();
        let mut matching = bindings
            .identities
            .keys()
            .filter(|identity| identity.pid == pid);
        let identity = *matching.next()?;
        matching.next().is_none().then_some(identity)
    }

    pub(super) fn history_process(&self) -> Option<fleet_store::HistoryProcess> {
        self.process_bindings.history_process()
    }

    pub(super) fn sync_process_floor(&self) {
        self.process_bindings
            .set_current_floor(self.autonomy().floor);
    }

    /// Whether a process this open runs on is held below the floor a
    /// restart would give it (see
    /// `ProcessBindings::held_below_floor`).
    pub(super) fn process_held_below_floor(&self) -> bool {
        self.process_bindings.held_below_floor()
    }

    /// Updates the harness's applied settings and synchronizes any narrower
    /// mode before another callback or request can observe the session.
    pub(super) fn set_applied_mode(&self, mode: PermissionMode) {
        self.settings.lock().mode = mode;
        self.sync_process_floor();
    }

    pub(super) fn set_applied_settings(&self, settings: super::settings::Applied) {
        *self.settings.lock() = settings;
        self.sync_process_floor();
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a live session owns its harness, process bindings and plugin state independently"
    )]
    pub(super) fn new(
        session: Session,
        generation: Generation,
        tx: mpsc::Sender<Command>,
        handle: Arc<dyn HarnessSession>,
        process_bindings: Arc<ProcessBindings>,
        resumable: bool,
        delegates: u32,
        plugins: super::plugins::PluginState,
        endpoint_models: Option<Arc<BTreeMap<CompactString, CompactString>>>,
    ) -> Self {
        // A harness is opened from the row, so it runs what the row says.
        let settings = super::settings::Applied::wanted(&session);
        Self {
            id: session.id,
            generation,
            writer_life: None,
            worktree: session.worktree_id,
            fleet_tools: false,
            tool_grant: false,
            credential_generation: None,
            tx,
            handle,
            process_bindings,
            phase: AtomicU8::new(Phase::Starting as u8),
            acp_close: Mutex::default(),
            mailbox_close: AtomicU8::new(MailboxClose::Other as u8),
            pending_sends: Mutex::new(0),
            compaction_markers: Mutex::new(Vec::new()),
            last_active: AtomicI64::new(session.last_active_at.as_millis()),
            opened: AtomicI64::new(0),
            resumable: AtomicBool::new(resumable),
            evicting: AtomicBool::new(false),
            mode_edits: Arc::default(),
            background: AtomicBool::new(false),
            limited: AtomicBool::new(false),
            jobs_revoked: AtomicBool::new(false),
            background_truncated: AtomicBool::new(false),
            native_wait: AtomicBool::new(false),
            delegates: AtomicU32::new(delegates),
            row: Mutex::new(session),
            provisional: Mutex::new(None),
            approvals: Mutex::new(Vec::new()),
            caps: Mutex::new(None),
            plugins,
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            scopes: crate::ext_scope::Scopes::default(),
            settings: Mutex::new(settings),
            turn_mode: Mutex::new(None),
            replay_turn: Mutex::new(None),
            endpoint_models,
            route_digest: None,
            commands: Mutex::new(None),
        }
    }

    /// The capabilities a read shows: none while a handoff's target is not
    /// committed yet (they are the target's, the row shown is not).
    pub(super) fn shown_caps(&self) -> Option<Capabilities> {
        if self.provisional.lock().is_some() {
            return None;
        }
        self.caps.lock().clone()
    }

    /// The row a read shows: the stored one while a handoff's target is not
    /// committed yet, else the live one.
    pub(super) fn shown_row(&self) -> Session {
        self.with_shown_row(Session::clone)
    }

    /// Pin the visible row without waiting for a handoff or a row edit.
    pub(super) fn try_with_shown_row<T>(
        &self,
        use_row: impl FnOnce(&Session) -> Result<Option<T>, ToolBusy>,
    ) -> Result<Option<T>, ToolBusy> {
        let provisional = self.provisional.try_lock().ok_or(ToolBusy)?;
        if let Some(row) = provisional.as_deref() {
            use_row(row)
        } else {
            let row = self.row.try_lock().ok_or(ToolBusy)?;
            use_row(&row)
        }
    }

    pub(super) fn with_shown_row<T>(&self, use_row: impl FnOnce(&Session) -> T) -> T {
        match self.provisional.lock().as_deref() {
            Some(row) => use_row(row),
            None => use_row(&self.row.lock()),
        }
    }

    /// Whether this session may be parked right now without losing work (the
    /// scan-side check; the actor re-checks authoritatively). An async
    /// question does not count: it must not pin a session (ignored ones would
    /// fill the live set), so a park withdraws it with a notice.
    fn parkable_now(&self) -> bool {
        self.delegates.load(Ordering::Relaxed) == 0 && self.parkable_unpinned()
    }

    /// [`Live::parkable_now`] leaving the broker's pin aside.
    fn parkable_unpinned(&self) -> bool {
        self.resumable.load(Ordering::Relaxed)
            && !self.background.load(Ordering::Relaxed)
            && self.handle.parkable()
    }

    /// A person is at this session now (see `opened`).
    pub(super) fn seen_by_person(&self) {
        self.opened
            .store(fleet_core::Timestamp::now().as_millis(), Ordering::Relaxed);
    }

    pub(super) fn phase(&self) -> Phase {
        Phase::from_u8(self.phase.load(Ordering::Acquire))
    }

    pub(super) fn set_phase(&self, phase: Phase) {
        let _claim = (phase == Phase::Closing).then(|| self.job_claim());
        self.store_phase(phase);
    }

    fn store_phase(&self, phase: Phase) {
        #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
        if phase == Phase::Closing {
            self.scopes.close();
        }
        self.phase.store(phase as u8, Ordering::Release);
    }

    pub(super) fn job_claim(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.process_bindings.credentials.job_claim()
    }

    pub(super) fn set_mailbox_close(&self, cause: MailboxClose) {
        self.mailbox_close.store(cause as u8, Ordering::Release);
    }

    pub(super) fn undispatched_start_error(&self, queued: bool) -> ServiceError {
        let cause = self.mailbox_close.load(Ordering::Acquire);
        if cause == MailboxClose::Shutdown as u8 {
            ServiceError::shutting_down()
        } else if cause == MailboxClose::ParkBeforeDispatch as u8 {
            ServiceError::conflict("the session parked before dispatch")
                .unsent(UnsentCause::ParkBeforeDispatch)
        } else if !queued {
            ServiceError::unavailable("the session closed before the send was queued")
                .unsent(UnsentCause::ClosingMailbox)
        } else {
            ServiceError::conflict("the session closed before dispatch").not_sent()
        }
    }

    /// Queues a command that has no answer. `Gone` if the actor ended.
    pub(super) async fn call_nowait(&self, command: Command) -> Result<(), CallError> {
        self.tx.send(command).await.map_err(|_| CallError::Gone)
    }

    /// Sends a command and waits for the actor's answer. Dropping the returned
    /// future after the command was queued does not cancel it.
    pub(super) async fn call<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, CallError>>) -> Command,
    ) -> Result<T, CallError> {
        self.call_then(make, || {}).await
    }

    /// [`Live::call`], running `queued` once the command is in the actor's
    /// queue, before its answer.
    pub(super) async fn call_then<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, CallError>>) -> Command,
        queued: impl FnOnce(),
    ) -> Result<T, CallError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(make(tx)).await.map_err(|_| CallError::Gone)?;
        queued();
        rx.await.map_err(|_| CallError::Gone)?
    }
}

impl std::fmt::Debug for Live {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Live")
            .field("id", &self.id)
            .field("phase", &self.phase())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Generation {
    pub(super) changed: Arc<Notify>,
    /// The claim only writes a notice: nothing opens or closes.
    pub(super) notice: bool,
}

impl PartialEq for Generation {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.changed, &other.changed)
    }
}

/// An index entry.
#[derive(Debug, Clone)]
pub(super) enum Slot {
    /// Reserved by an in-progress create/resume/cold edit.
    Opening(Generation),
    /// Has an actor.
    Live(Arc<Live>),
}

/// Exclusive right to evict (or idle-park) one session. Dropping it, however
/// the attempt ended — parked, refused, timed out, cancelled — makes the
/// session a candidate again, so a refused or abandoned eviction can never
/// exclude a session from eviction for life. (After a successful park the
/// actor is gone and the flag is moot.)
#[derive(Debug)]
pub(super) struct EvictionClaim {
    live: Arc<Live>,
    /// `last_active` as the scan read it before its checks: the park refuses if it changed.
    pub(super) active: i64,
}

impl EvictionClaim {
    /// Takes the claim, or `None` if somebody else holds it.
    fn take((active, live): (i64, Arc<Live>)) -> Option<Self> {
        live.evicting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            .then(|| Self { live, active })
    }

    pub(super) fn live(&self) -> &Arc<Live> {
        &self.live
    }
}

impl Drop for EvictionClaim {
    fn drop(&mut self) {
        self.live.evicting.store(false, Ordering::Release);
    }
}

/// One registered hold.
#[derive(Debug)]
struct HoldInfo {
    worktree: WorktreeId,
    project: Option<ProjectId>,
    cancel: CancellationToken,
}

/// The index plus the registry of holds.
#[derive(Default)]
pub(super) struct Index {
    jobs: Option<super::jobs::Pool>,
    map: RwLock<HashMap<SessionId, Slot>>,
    /// Claim count and most recent live generation per session, even after the slot is released.
    claims: Mutex<HashMap<SessionId, (u64, Option<Generation>)>>,
    #[cfg(feature = "test-support")]
    close_choice_check: Mutex<Option<(SessionId, oneshot::Sender<bool>)>>,
    holds: Mutex<HashMap<u64, HoldInfo>>,
    next_hold: AtomicU64,
    /// Pulsed whenever a hold is released.
    hold_released: Notify,
    /// Pulsed whenever a slot is released, promoted to a live entry, or a
    /// live entry removed: what a tab edit waits on instead of polling.
    slot_changed: Notify,
}

#[cfg(test)]
tokio::task_local! { static JOB_CHECK: Arc<Live>; }

impl Index {
    pub(super) fn with_jobs(jobs: super::jobs::Pool) -> Self {
        Self {
            jobs: Some(jobs),
            ..Self::default()
        }
    }

    fn blocking_job(&self, id: SessionId) -> Option<String> {
        #[cfg(test)]
        let _ = JOB_CHECK.try_with(|live| {
            live.last_active.store(2, Ordering::Relaxed);
            live.delegates.store(1, Ordering::Relaxed);
        });
        self.jobs.as_ref()?.blocking_job(id)
    }

    /// `chosen`: the activity that the scan saw when it chose this session (see [`EvictionClaim`]).
    pub(super) fn begin_close(
        &self,
        live: &Live,
        check_jobs: bool,
        chosen: Option<i64>,
    ) -> ServiceResult<()> {
        let _claim = live.job_claim();
        if check_jobs && let Some(id) = self.blocking_job(live.id) {
            return Err(ServiceError::conflict(format!(
                "Job {id} prevents park. Wait for the job to exit, then retry. \
                 At the time limit, Fleet tries to stop the job. To stop the whole session \
                 and request that its jobs stop, use fleet session stop {}.",
                live.id
            )));
        }
        // After the job check: a job that ended has told the session, which is new activity.
        if chosen.is_some_and(|active| active != live.last_active.load(Ordering::Relaxed)) {
            return Err(ServiceError::conflict("the session is active again"));
        }
        live.store_phase(Phase::Closing);
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(super) fn arm_close_choice_check(&self, id: SessionId) -> oneshot::Receiver<bool> {
        let (send, receive) = oneshot::channel();
        *self.close_choice_check.lock() = Some((id, send));
        receive
    }

    /// Test seam at a close's model-choice check. Reports whether an index writer got in in time.
    #[cfg(feature = "test-support")]
    pub(super) fn check_close_choice(env: &Arc<super::env::Env>, row: &Session) {
        use std::time::{Duration, Instant};
        let armed = env
            .index
            .close_choice_check
            .lock()
            .take_if(|(id, _)| *id == row.id);
        let Some((id, result)) = armed else {
            return;
        };
        let bound = Duration::from_secs(5);
        let (read_held, held) = std::sync::mpsc::channel();
        let list = Arc::clone(env);
        std::thread::spawn(move || {
            let map = list.index.map.read();
            let _ = read_held.send(());
            if let Some(Slot::Live(live)) = map.get(&id) {
                live.shown_row();
            }
        });
        let read = held.recv_timeout(bound);
        assert!(read.is_ok(), "the list read did not start");
        let writer = Arc::clone(env);
        std::thread::spawn(move || {
            let _ = result.send(writer.index.map.try_write_for(bound).is_some());
        });
        let deadline = Instant::now() + bound;
        while env.index.map.try_read().is_some() {
            assert!(Instant::now() < deadline, "the index writer did not queue");
            std::thread::yield_now();
        }
    }

    pub(super) fn get(&self, id: SessionId) -> Option<Slot> {
        self.map.read().get(&id).cloned()
    }

    /// The live handle of `id`, if it has an actor.
    pub(super) fn live(&self, id: SessionId) -> Option<Arc<Live>> {
        match self.map.read().get(&id) {
            Some(Slot::Live(live)) => Some(Arc::clone(live)),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn check_tool_locks_free(&self, id: SessionId) {
        let map = self.map.try_write().expect("the live index must be free");
        let Some(Slot::Live(live)) = map.get(&id) else {
            panic!("expected a live session");
        };
        assert!(live.provisional.try_lock().is_some());
        assert!(live.row.try_lock().is_some());
    }

    /// Pin the live slot for a synchronous check or return busy during a map write.
    pub(super) fn try_with_live<T>(
        &self,
        id: SessionId,
        use_live: impl FnOnce(&Live) -> Result<Option<T>, ToolBusy>,
    ) -> Result<Option<T>, ToolBusy> {
        match self.map.try_read().ok_or(ToolBusy)?.get(&id) {
            Some(Slot::Live(live)) => use_live(live),
            _ => Ok(None),
        }
    }

    /// Reserves `id` for an operation that must be the only one touching it.
    pub(super) fn try_claim(&self, id: SessionId, notice: bool) -> Result<Generation, Slot> {
        use std::collections::hash_map::Entry;
        match self.map.write().entry(id) {
            Entry::Occupied(e) => Err(e.get().clone()),
            Entry::Vacant(e) => {
                let changed = Arc::new(Notify::new());
                let generation = Generation { changed, notice };
                e.insert(Slot::Opening(generation.clone()));
                self.claims.lock().entry(id).or_default().0 += 1;
                Ok(generation)
            }
        }
    }

    pub(super) fn claims(&self, id: SessionId) -> Option<u64> {
        self.claims.lock().get(&id).map(|(count, _)| *count)
    }

    pub(super) fn was_last_live(&self, id: SessionId, generation: &Generation) -> bool {
        let claims = self.claims.lock();
        matches!(claims.get(&id), Some((_, Some(live))) if live == generation)
    }

    pub(super) fn forget_claims(&self, id: SessionId) {
        self.claims.lock().remove(&id);
    }

    pub(super) fn release_opening(&self, id: SessionId, generation: &Generation) {
        let mut map = self.map.write();
        if !matches!(map.get(&id), Some(Slot::Opening(current)) if current == generation) {
            return;
        }
        map.remove(&id);
        drop(map);
        self.slot_changed.notify_waiters();
    }

    pub(super) fn promote(&self, id: SessionId, live: Arc<Live>) -> bool {
        let mut map = self.map.write();
        if !matches!(map.get(&id), Some(Slot::Opening(current)) if *current == live.generation) {
            return false;
        }
        self.claims.lock().entry(id).or_default().1 = Some(live.generation.clone());
        map.insert(id, Slot::Live(live));
        drop(map);
        self.slot_changed.notify_waiters();
        true
    }

    /// Removes `live` if it is still the registered handle for its session.
    pub(super) fn remove_live(&self, live: &Arc<Live>) {
        let mut map = self.map.write();
        if !matches!(map.get(&live.id), Some(Slot::Live(current)) if current.generation == live.generation)
        {
            return;
        }
        map.remove(&live.id);
        drop(map);
        live.generation.changed.notify_waiters();
        self.slot_changed.notify_waiters();
    }

    /// Resolves once any slot changes. Create the future *before* looking at
    /// the slot (and `enable` it) so a change in between is not missed.
    pub(super) fn slot_changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.slot_changed.notified()
    }

    /// Every live handle. O(live).
    pub(super) fn live_snapshot(&self) -> Vec<Arc<Live>> {
        self.map
            .read()
            .values()
            .filter_map(|s| match s {
                Slot::Live(l) => Some(Arc::clone(l)),
                Slot::Opening(_) => None,
            })
            .collect()
    }

    /// Whether no session is live or opening.
    pub(super) fn is_empty(&self) -> bool {
        self.map.read().is_empty()
    }

    /// Replaces rows of live sessions in `rows` with their in-memory state.
    pub(super) fn overlay(&self, rows: &mut [Session]) {
        let map = self.map.read();
        if map.is_empty() {
            return;
        }
        for row in rows {
            if let Some(Slot::Live(live)) = map.get(&row.id) {
                *row = live.shown_row();
            }
        }
    }

    /// Test seam: queues an index writer behind a list read of `id`.
    #[cfg(feature = "test-support")]
    pub(super) fn queue_writer(
        env: &Arc<super::env::Env>,
        id: SessionId,
        result: oneshot::Sender<bool>,
    ) {
        use std::time::{Duration, Instant};
        let bound = Duration::from_secs(5);
        let (read_held, held) = std::sync::mpsc::channel();
        let list = Arc::clone(env);
        std::thread::spawn(move || {
            let map = list.index.map.read();
            let _ = read_held.send(());
            if let Some(Slot::Live(live)) = map.get(&id) {
                live.shown_row();
            }
        });
        let read = held.recv_timeout(bound);
        assert!(read.is_ok(), "the list read did not start");
        let done = Arc::new(AtomicBool::new(false));
        let (writer, finished) = (Arc::clone(env), Arc::clone(&done));
        std::thread::spawn(move || {
            let entered = writer.index.map.try_write_for(bound).is_some();
            finished.store(true, Ordering::Release);
            let _ = result.send(entered);
        });
        let deadline = Instant::now() + bound;
        while !done.load(Ordering::Acquire) && env.index.map.try_read().is_some() {
            assert!(Instant::now() < deadline, "the index writer did not queue");
            std::thread::yield_now();
        }
    }

    /// The least-recently-active idle, parkable, resumable session, claimed
    /// so concurrent scans pick a different one. O(live).
    pub(super) fn pick_victim(&self) -> Option<EvictionClaim> {
        for _ in 0..4 {
            let best = {
                let map = self.map.read();
                map.values()
                    .filter_map(|s| match s {
                        Slot::Live(l) => Some((l.last_active.load(Ordering::Relaxed), l)),
                        Slot::Opening(_) => None,
                    })
                    .filter(|(_, l)| {
                        l.phase() == Phase::Idle
                            && !l.evicting.load(Ordering::Relaxed)
                            && self.blocking_job(l.id).is_none()
                            && l.parkable_now()
                    })
                    .min_by_key(|(active, _)| *active)
                    .map(|(active, l)| (active, Arc::clone(l)))
            };
            if let Some(claim) = EvictionClaim::take(best?) {
                return Some(claim);
            }
        }
        None
    }

    /// The last resort when the live pool wants room and
    /// [`Index::pick_victim`] finds none: an idle, parkable session that only
    /// the broker pins (a person's tab waiting for its delegates, or with a
    /// report to deliver), claimed. Parking it is safe (the reports wait for
    /// its person's next turn) and is what keeps tabs that hold every live
    /// session from blocking the delegates they wait for. Preferred: the tab
    /// least recently opened by a client (never, first), then the least
    /// recently active. A session with a turn in flight or background work
    /// is never one (and the actor re-checks). O(live).
    pub(super) fn pick_pinned_victim(&self, activity: i64) -> Option<EvictionClaim> {
        for _ in 0..4 {
            let best = {
                let map = self.map.read();
                map.values()
                    .filter_map(|s| match s {
                        Slot::Live(l) => Some((l.last_active.load(Ordering::Relaxed), l)),
                        Slot::Opening(_) => None,
                    })
                    .filter(|(_, l)| {
                        l.phase() == Phase::Idle
                            && !l.evicting.load(Ordering::Relaxed)
                            && l.delegates.load(Ordering::Relaxed) > 0
                            && l.parkable_unpinned()
                            && self.blocking_job(l.id).is_none()
                            && l.last_active.load(Ordering::Relaxed) <= activity
                    })
                    .min_by_key(|(active, l)| (l.opened.load(Ordering::Relaxed), *active))
                    .map(|(active, l)| (active, Arc::clone(l)))
            };
            if let Some(claim) = EvictionClaim::take(best?) {
                return Some(claim);
            }
        }
        None
    }

    /// When no live session will free its permit by itself: how many are
    /// live, and the latest activity among them (the largest `last_active`,
    /// which a turn starting or ending moves: the caller restarts its clock
    /// when it changes). `None` when one may free its permit. A session does
    /// when it is opening, closing, being parked (claimed by an eviction or
    /// the idle parker), or running a turn that waits on nothing but the
    /// agent, or that is idle with nothing holding it and was active within
    /// `settling` while its harness reports it not parkable. One that is
    /// idle otherwise (with background work, or one that cannot resume,
    /// included: neither ends by itself) or whose turn is blocked on
    /// a person (`AwaitingApproval`: a blocking approval or question; an
    /// async question left unanswered does not block its turn) does not.
    /// (Sessions still opening are not live: the caller compares the count
    /// with the permits held to see them.) O(live).
    pub(super) fn none_will_free(&self, settling: std::time::Duration) -> Option<(usize, i64)> {
        let now_ms = fleet_core::Timestamp::now().as_millis();
        let settling_ms = i64::try_from(settling.as_millis()).unwrap_or(i64::MAX);
        let map = self.map.read();
        let (mut live, mut activity) = (0, i64::MIN);
        for s in map.values() {
            let Slot::Live(l) = s else { continue };
            live += 1;
            if l.evicting.load(Ordering::Relaxed) {
                return None;
            }
            let stays = match l.phase() {
                // An idle session nothing holds (no pin, no background work,
                // resumable) whose harness says it is not parkable may only be
                // settling right after its turn; for `settling` after its last
                // activity it counts as freeing by itself. A harness may also
                // refuse for long (a scheduled wake-up), so past that it does
                // not, and cannot keep the last resort from firing.
                Phase::Idle
                    if l.delegates.load(Ordering::Relaxed) == 0
                        && l.resumable.load(Ordering::Relaxed)
                        && !l.background.load(Ordering::Relaxed)
                        && self.blocking_job(l.id).is_none()
                        && !l.handle.parkable()
                        && now_ms.saturating_sub(l.last_active.load(Ordering::Relaxed))
                            < settling_ms =>
                {
                    false
                }
                Phase::Idle => true,
                Phase::Busy => matches!(
                    l.row.lock().state,
                    fleet_core::model::SessionState::AwaitingApproval { .. }
                ),
                Phase::Starting | Phase::Closing => false,
            };
            if !stays {
                return None;
            }
            activity = activity.max(l.last_active.load(Ordering::Relaxed));
        }
        Some((live, activity))
    }

    /// What holds the live sessions, for a refusal that says so: those
    /// running a turn, and those idle but kept (waiting for their delegates,
    /// with background work, or unable to resume). O(live); only on a
    /// refusal.
    pub(super) fn holders(&self) -> (usize, usize) {
        let map = self.map.read();
        let (mut busy, mut kept) = (0, 0);
        for s in map.values() {
            if let Slot::Live(l) = s {
                match l.phase() {
                    Phase::Idle => kept += 1,
                    Phase::Busy | Phase::Starting => busy += 1,
                    Phase::Closing => {}
                }
            }
        }
        (busy, kept)
    }

    /// Idle sessions inactive since before `cutoff_ms` that can be parked,
    /// each checked and claimed only when the iterator reaches it: until then
    /// the reclaimer can evict it. O(live).
    pub(super) fn idle_candidates(&self, cutoff_ms: i64) -> impl Iterator<Item = EvictionClaim> {
        // Weak: a slow pass must not keep the handle of a session that ended.
        let live: Vec<_> = self.live_snapshot().iter().map(Arc::downgrade).collect();
        live.into_iter()
            .filter_map(|l| l.upgrade())
            .map(|l| (l.last_active.load(Ordering::Relaxed), l))
            .filter(move |(_, l)| {
                l.phase() == Phase::Idle
                    && l.last_active.load(Ordering::Relaxed) <= cutoff_ms
                    && self.blocking_job(l.id).is_none()
                    && l.parkable_now()
            })
            .filter_map(EvictionClaim::take)
    }

    // ---- holds -----------------------------------------------------------

    pub(super) fn register_hold(&self, worktree: WorktreeId, cancel: CancellationToken) -> u64 {
        let key = self.next_hold.fetch_add(1, Ordering::Relaxed);
        self.holds.lock().insert(
            key,
            HoldInfo {
                worktree,
                project: None,
                cancel,
            },
        );
        key
    }

    pub(super) fn set_hold_project(&self, key: u64, project: Option<ProjectId>) {
        if let Some(info) = self.holds.lock().get_mut(&key) {
            info.project = project;
        }
    }

    pub(super) fn unregister_hold(&self, key: u64) {
        self.holds.lock().remove(&key);
        self.hold_released.notify_waiters();
    }

    /// Cancels every hold in `worktree`; returns how many there were.
    pub(super) fn cancel_holds_in(&self, worktree: WorktreeId) -> usize {
        let holds = self.holds.lock();
        let mut n = 0;
        for info in holds.values().filter(|i| i.worktree == worktree) {
            info.cancel.cancel();
            n += 1;
        }
        n
    }

    /// Waits for `hold_released` pulses (register before checking, so none is
    /// lost).
    pub(super) fn released(&self) -> &Notify {
        &self.hold_released
    }

    /// Whether any hold (queued, opening or live session) is in `project`.
    /// O(holds); only used by project removal.
    pub(super) fn live_in_project(&self, project: ProjectId) -> bool {
        self.holds
            .lock()
            .values()
            .any(|i| i.project == Some(project))
    }
}

impl std::fmt::Debug for Index {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Index")
            .field("entries", &self.map.read().len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_trait::async_trait;
    use fleet_core::event::{Decision, TurnInput};
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};
    use fleet_core::{RequestId, Timestamp, TurnId};
    use fleet_harness::{CloseMode, HarnessError};

    #[derive(Debug)]
    struct Stub;

    #[async_trait]
    impl HarnessSession for Stub {
        fn native_ref(&self) -> NativeRef {
            NativeRef::default()
        }
        async fn start_turn(&self, _: TurnId, _: TurnInput) -> Result<(), HarnessError> {
            Ok(())
        }
        async fn interrupt(&self) -> Result<(), HarnessError> {
            Ok(())
        }
        async fn respond(&self, _: RequestId, _: Decision) -> Result<(), HarnessError> {
            Ok(())
        }
        async fn close(&self, _: CloseMode) -> Result<NativeRef, HarnessError> {
            Ok(NativeRef::default())
        }
    }

    #[test]
    fn process_probes_leave_binding_state_available_on_bind_and_revoke() {
        use crate::credentials::{Credentials, DURING_LIVENESS, Liveness};

        let credentials = Credentials::new();
        let pid = std::process::id();
        let old = fleet_proc::process_start_time(pid).unwrap().wrapping_add(1);
        let guard = credentials.bind_process(pid, old, SessionId::new(), PermissionMode::Ask);
        DURING_LIVENESS.sync_scope(Box::new(|| Liveness::Unknown), || drop(guard));
        let bindings =
            ProcessBindings::new(credentials, SessionId::new(), PermissionMode::Ask, true);
        let (send, receive) = std::sync::mpsc::sync_channel(2);
        let make_probe = || {
            let observer = Arc::clone(&bindings);
            let send = send.clone();
            Box::new(move || {
                let state = observer.state.try_lock().expect("probe held binding state");
                send.try_send((state.active, state.identities.len()))
                    .unwrap();
                Liveness::Current
            })
        };
        // Binding does not sweep exited history (reclaimed at issue/revoke).
        DURING_LIVENESS.sync_scope(make_probe(), || {
            bindings.bind(pid);
        });
        assert!(receive.try_recv().is_err());

        // Revoking sweeps with the binding state lock released.
        DURING_LIVENESS.sync_scope(make_probe(), || {
            bindings.revoke(false);
        });
        assert_eq!(receive.try_recv().unwrap(), (false, 0));
    }

    #[test]
    fn process_bindings_lower_monotonically_and_revoke_at_admission_drop() {
        let credentials = crate::credentials::Credentials::new();
        let session = SessionId::new();
        let pid = std::process::id();
        let start_time = fleet_proc::process_start_time(pid).expect("current process identity");
        let identity = crate::ctx::ProcessIdentity { pid, start_time };
        let bindings = ProcessBindings::new(
            Arc::clone(&credentials),
            session,
            PermissionMode::Ask,
            false,
        );
        let admission = bindings.admission_guard();

        // A raised autonomy before the first callback is the floor to bind.
        bindings.set_current_floor(PermissionMode::FullAccess);
        bindings.bind(pid);
        assert_eq!(
            credentials.process_authority(identity),
            Some((vec![session], PermissionMode::FullAccess))
        );
        bindings.set_current_floor(PermissionMode::Plan);
        bindings.set_current_floor(PermissionMode::FullAccess);
        assert_eq!(
            credentials.process_authority(identity),
            Some((vec![session], PermissionMode::Plan))
        );

        // The live binding can outlast the admission handle; the admission
        // still removes its process identity and leaves only the sticky floor.
        drop(admission);
        assert_eq!(
            credentials.process_authority(identity),
            Some((Vec::new(), PermissionMode::Plan))
        );
    }

    /// A pooled session lowered to plan and raised again (an agent that
    /// refused the switch, or raised itself) has a process still held at
    /// plan: it is below the current floor, so the session restarts. A
    /// session with its own process (Claude) keeps the old rule: only a
    /// floor below anything it ran in counts.
    #[test]
    fn a_pooled_process_held_below_the_current_floor_restarts_the_session() {
        let pid = std::process::id();
        for pooled in [true, false] {
            let credentials = crate::credentials::Credentials::new();
            let bindings = ProcessBindings::new(
                Arc::clone(&credentials),
                SessionId::new(),
                PermissionMode::FullAccess,
                pooled,
            );
            let _admission = bindings.admission_guard();
            bindings.bind(pid);
            assert!(!bindings.held_below_floor(), "pooled={pooled}");
            bindings.set_current_floor(PermissionMode::Plan);
            assert!(!bindings.held_below_floor(), "at plan, pooled={pooled}");
            bindings.set_current_floor(PermissionMode::FullAccess);
            assert_eq!(bindings.held_below_floor(), pooled);
        }
    }

    fn idle_live(index: &Index, dir: &std::path::Path) -> Arc<Live> {
        let id = SessionId::new();
        let now = Timestamp::now();
        let session = Session {
            pinned: false,
            speed: fleet_core::SessionSpeed::Normal,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            native_sign_in: None,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "t".into(),
            state: SessionState::Idle,
            native: NativeRef::default(),
            created_at: now,
            last_active_at: now,
            tab_order: now.as_millis(),
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        };
        let (tx, _rx) = mpsc::channel(1);
        let store = fleet_plugins::PluginStore::open(dir).unwrap();
        let plugins = super::super::plugins::PluginState::inert(
            crate::plugins::PluginLease::detached(store, "test"),
        );
        let generation = index.try_claim(id, false).unwrap();
        let live = Arc::new(Live::new(
            session,
            generation,
            tx,
            Arc::new(Stub),
            ProcessBindings::new(
                crate::credentials::Credentials::new(),
                id,
                PermissionMode::Ask,
                false,
            ),
            true,
            0,
            plugins,
            None,
        ));
        live.set_phase(Phase::Idle);
        assert!(index.promote(id, Arc::clone(&live)));
        live
    }

    /// A pooled process has no agent, also with one session.
    #[test]
    fn only_a_dedicated_process_has_an_agent() {
        let (dir, index) = (tempfile::tempdir().unwrap(), Index::default());
        let live = idle_live(&index, dir.path());
        live.process_bindings.bind(std::process::id());
        let agent = || live.agent().map(|(found, agent)| (found.len(), agent));
        assert_eq!(agent(), Some((1, Some(live.id))));
        live.process_bindings.state.lock().pooled = true;
        assert_eq!(agent(), Some((1, None)));
        let _busy = live.process_bindings.state.lock();
        assert_eq!(agent(), None);
    }

    #[test]
    fn job_line_keeps_the_session_open_during_a_park_scan() {
        let (dir, index) = (tempfile::tempdir().unwrap(), Index::default());
        let live = idle_live(&index, dir.path());
        for (scan, pins) in [("room", 0), ("idle", 0), ("last resort", 1)] {
            live.delegates.store(pins, Ordering::Relaxed);
            live.last_active.store(1, Ordering::Relaxed);
            let victim = JOB_CHECK.sync_scope(Arc::clone(&live), || match scan {
                "room" => index.pick_victim(),
                "idle" => index.idle_candidates(1).next(),
                _ => index.pick_pinned_victim(1),
            });
            assert!(victim.is_none(), "scan {scan}");
            assert_eq!(live.last_active.load(Ordering::Relaxed), 2);
        }
    }

    #[test]
    fn park_takes_the_job_claim_only_once() {
        let dir = tempfile::tempdir().unwrap();
        let index = Index::default();
        let live = idle_live(&index, dir.path());
        let (send, done) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            index.begin_close(&live, true, None).unwrap();
            send.send(live.phase()).unwrap();
        });
        assert_eq!(
            done.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
            Phase::Closing
        );
        worker.join().unwrap();
    }

    #[test]
    fn compaction_enqueue_excludes_new_pending_input() {
        let dir = tempfile::tempdir().unwrap();
        let index = Index::default();
        let live = idle_live(&index, dir.path());
        live.with_no_pending_send(|| {
            if let Some(mut arriving_send) = live.pending_sends.try_lock() {
                *arriving_send += 1;
                return Err(HarnessError::Busy);
            }
            Ok(())
        })
        .expect("a send arriving at enqueue cannot register before enqueue returns");

        let _send = live.pending_send();
        assert!(matches!(
            live.with_no_pending_send(|| panic!("send registered before admission")),
            Err(HarnessError::Busy)
        ));
    }

    #[test]
    fn an_abandoned_eviction_claim_makes_the_session_a_candidate_again() {
        let dir = tempfile::tempdir().unwrap();
        let index = Index::default();
        let live = idle_live(&index, dir.path());

        let claim = index.pick_victim().expect("idle, resumable, parkable");
        assert!(Arc::ptr_eq(claim.live(), &live));
        assert!(
            index.pick_victim().is_none(),
            "claimed: nobody else may take it"
        );
        assert!(index.idle_candidates(i64::MAX).next().is_none());

        // The attempt ends however it likes (refused, timed out, cancelled):
        // dropping the claim is all it takes.
        drop(claim);
        let again = index.pick_victim().expect("candidate again");
        drop(again);
        let scan: Vec<_> = index.idle_candidates(i64::MAX).collect();
        assert_eq!(scan.len(), 1);
        assert!(
            index.idle_candidates(i64::MAX).next().is_none(),
            "claimed by the scan"
        );
        assert!(index.pick_victim().is_none());
        drop(scan);
        assert!(index.pick_victim().is_some());
    }

    #[test]
    fn background_work_and_busy_phases_exclude_a_session_from_every_scan() {
        let dir = tempfile::tempdir().unwrap();
        let index = Index::default();
        let live = idle_live(&index, dir.path());

        live.background.store(true, Ordering::Relaxed);
        assert!(index.pick_victim().is_none());
        assert!(index.idle_candidates(i64::MAX).next().is_none());
        live.background.store(false, Ordering::Relaxed);

        let mut pass = index.idle_candidates(i64::MAX);
        live.set_phase(Phase::Busy);
        assert!(pass.next().is_none(), "checked when the pass reaches it");
        assert!(index.pick_victim().is_none());
        live.set_phase(Phase::Idle);

        live.resumable.store(false, Ordering::Relaxed);
        assert!(
            index.pick_victim().is_none(),
            "cannot be resumed after parking"
        );
        live.resumable.store(true, Ordering::Relaxed);
        assert!(index.pick_victim().is_some());
    }

    #[test]
    fn holds_are_cancelled_per_worktree_and_attributed_to_projects() {
        let index = Index::default();
        let (wt, other) = (WorktreeId::new(), WorktreeId::new());
        let project = ProjectId::new();
        let (a, b, c) = (
            CancellationToken::new(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let ka = index.register_hold(wt, a.clone());
        let kb = index.register_hold(wt, b.clone());
        let kc = index.register_hold(other, c.clone());
        index.set_hold_project(ka, Some(project));
        assert!(index.live_in_project(project));
        assert_eq!(index.cancel_holds_in(wt), 2);
        assert!(a.is_cancelled() && b.is_cancelled() && !c.is_cancelled());
        index.unregister_hold(ka);
        assert!(!index.live_in_project(project), "released with the hold");
        index.unregister_hold(kb);
        index.unregister_hold(kc);
        assert_eq!(index.cancel_holds_in(wt), 0);
        assert!(index.holds.lock().is_empty(), "no entry left behind");
    }

    #[test]
    fn claims_are_exclusive_and_release_only_openings() {
        let index = Index::default();
        let id = SessionId::new();
        let generation = index.try_claim(id, false).unwrap();
        assert!(matches!(index.try_claim(id, false), Err(Slot::Opening(_))));
        index.release_opening(id, &generation);
        assert!(index.get(id).is_none());
        let current = index.try_claim(id, false).unwrap();
        index.release_opening(id, &generation);
        assert!(matches!(index.get(id), Some(Slot::Opening(owner)) if owner == current));
    }
}
