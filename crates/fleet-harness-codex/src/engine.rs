//! The synchronous heart of a session: turn lifecycle, approvals, and
//! notification → event translation, with no I/O.
//!
//! The session actor feeds [`Engine`] every inbound frame and every command from
//! the session handle, and performs the [`Action`]s (wire replies, tool calls)
//! it returns. Because `Engine` is synchronous and deterministic, recorded
//! fixtures replay through exactly the production path.
//!
//! State shared with the handle lives in [`Shared`] behind a short-held mutex
//! (never held across an `.await`): the active turn (so `steer` /
//! `interrupt` know the Codex turn id) and the pending server requests (so
//! `respond` can find the wire id).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::attachment::Attachment;
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, EventKind, Item, ItemBody,
    LimitNotice, Notice, Provenance, Severity, ToolCall, ToolKind, ToolStatus, TurnInput,
    TurnOutcome,
};
use fleet_core::model::{PermissionMode, UsageLimitKind};
use fleet_core::question::{self, Question, QuestionDelivery};
use fleet_core::{ItemId, RequestId, TurnId};
use fleet_harness::{HarnessError, ToolCallCtx};
use parking_lot::Mutex;
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::mapping::{ApprovalKind, async_questions, resolve_decision, user_input_questions};
use crate::normalize::{DeltaKind, Normalizer};
use crate::protocol::items::{ThreadItem, UserContent};
use crate::protocol::methods::notification;
use crate::protocol::notifications::Notification;
use crate::protocol::requests::{TurnInfo, TurnStatus};
use crate::protocol::server_requests::{
    DynamicToolCall, NetworkApprovalContext, ServerRequest, dynamic_tool_failure, fail_closed_reply,
};
use crate::protocol::{RequestId as WireId, RpcError, decode_notification};

const TURN_HISTORY_LIMIT: usize = 8;
pub(crate) const PROMPT_OWNER_LIMIT: usize = 8;
pub(crate) const TEARDOWN_EVENTS: usize = 64;
const UNASSIGNED_ID_BYTES: usize = 256;
const UNASSIGNED_FRAME_LIMIT: usize = 32;
const UNASSIGNED_FRAME_BYTES: usize = 64 * 1024;
const ITEM_OWNER_LIMIT: usize = 256;
pub(crate) const STEER_MARKER: &str = "[fleet steer ";

pub(crate) fn split_steer_marker(text: &str) -> Option<(RequestId, &str)> {
    let (id, text) = text.strip_prefix(STEER_MARKER)?.split_once("]\n")?;
    Some((id.parse().ok()?, text))
}

/// How many agent messages with async questions to remember, so their
/// `item/started`, `item/completed` (and any repeat) ask once.
const ASKED_MEMORY: usize = 256;

/// Prefix of the transcript item fleet records for a `requestUserInput`
/// (Codex shows the question with no item of its own).
const USER_INPUT_ITEM: &str = "request_user_input:";

/// The tool name of that item.
pub(crate) const USER_INPUT_TOOL: &str = "request_user_input";

/// The turn currently running on the thread.
#[derive(Debug, Clone)]
pub(crate) struct ActiveTurn {
    /// Fleet id minted by the daemon (or by us for unsolicited turns).
    pub fleet: TurnId,
    /// Codex's id, once known.
    pub codex: Option<String>,
    /// Whether `TurnStarted` was emitted.
    pub started: bool,
    /// Who caused the turn.
    pub provenance: Provenance,
    /// Started in plan collaboration mode: a proposed plan ending it is
    /// offered for approval.
    pub plan: bool,
    /// The collaboration-mode bookkeeping before this turn's `turn/start`
    /// was built (`plan_sent`, `proposal_outstanding`): put back if Codex
    /// never accepts the turn, so the next one sends the mode again (Canopy
    /// records the applied mode only once `turn/start` succeeded).
    pub mode_before: Option<(bool, bool)>,
}

impl ActiveTurn {
    fn system(codex: String) -> Self {
        Self {
            fleet: TurnId::new(),
            codex: Some(codex),
            started: false,
            provenance: Provenance::System,
            plan: false,
            mode_before: None,
        }
    }
}

/// What the running plan-mode turn proposed so far: Canopy's
/// `extractCompletedProposedPlan` prefers a `<proposed_plan>` block of a
/// completed agent message, and falls back to Codex's own `plan` item.
#[derive(Debug, Default)]
struct Proposal {
    /// From the first completed agent message holding a block, with its item.
    tagged: Option<(Option<ItemId>, String)>,
    /// From the latest completed `plan` item, with its item.
    native: Option<(Option<ItemId>, String)>,
}

impl Proposal {
    fn take(&mut self) -> Option<(Option<ItemId>, String)> {
        let tagged = self.tagged.take();
        let native = self.native.take();
        tagged.or(native)
    }
}

/// A server request waiting for `respond`.
#[derive(Debug)]
pub(crate) struct Pending {
    /// The id to echo on the wire.
    pub wire: WireId,
    /// How to interpret the decision.
    pub kind: ApprovalKind,
    /// Codex item the request gates (may be empty).
    pub codex_item: String,
    /// The options this adapter offered for the request. A decision is
    /// resolved against these, never against what the caller claims.
    pub options: Vec<ApprovalOption>,
    /// A `respond` was accepted and its reply is queued for the actor; a
    /// second `respond` for the same request is refused.
    pub answering: bool,
}

/// A validated answer, ready for the actor to put on the wire.
#[derive(Debug)]
pub(crate) struct ClaimedAnswer {
    /// The JSON-RPC result to send.
    pub reply: Value,
    /// The decision with the effect of the option that was *offered*.
    pub decision: Decision,
    /// Whether it lets the gated action proceed (`None` for questions).
    pub allowed: Option<bool>,
}

#[derive(Debug)]
pub(crate) struct SharedState {
    pub tree_stop: Option<tokio::time::Instant>,
    pub mode: PermissionMode,
    /// Whether the session was created in full access (the only way to be in
    /// it later).
    pub created_full_access: bool,
    /// Model chosen with `set_model`; sent with every later `turn/start`.
    pub model_override: Option<String>,
    /// Reasoning effort chosen with `set_reasoning_effort`; sent with every
    /// later `turn/start` in place of the one the thread was opened with.
    pub effort_override: Option<String>,
    pub speed: fleet_core::SessionSpeed,
    /// Whether the thread may be in plan collaboration mode (it persists on
    /// the thread until replaced): a `plan` mode was sent, or the thread was
    /// resumed, forked or carried over and nobody knows. The next turn outside
    /// plan mode sends `default` and clears it.
    pub plan_sent: bool,
    /// A turn ended with a proposed plan and no turn has run outside plan
    /// mode since: the next plan-mode turn must end with a complete plan
    /// (`ProposalMode::Required`).
    pub proposal_outstanding: bool,
    /// Files the handle attached since the actor last looked, by the path
    /// Codex was given; the actor hands them to the normalizer before it
    /// shows an echoed user message (bounded: see [`SharedState::attach`]).
    attached: Vec<(String, Attachment)>,
    /// Inputs Codex proved it took and not yet reported: fleet's echo id
    /// and the item that echoes it.
    pub(crate) settled: Vec<(ItemId, Option<ItemId>)>,
    /// The echo id of each recent turn start the daemon gave one, by fleet
    /// turn: a turn's start goes with the turn id as its
    /// `clientUserMessageId`, so its echo names the turn.
    start_echoes: VecDeque<(TurnId, ItemId)>,
    /// The message that the turn in flight starts with, until Codex accepts the turn.
    pub start_item: Option<Item>,
    pub turn: Option<ActiveTurn>,
    pub interrupt_requested: bool,
    pub pending_steers: usize,
    pub compact_enqueued: bool,
    pub history_started_turn: Option<TurnId>,
    pub history_closed_turns: VecDeque<TurnId>,
    pub history_native_end: Option<(TurnId, String)>,
    pub history_refused_turn: Option<(TurnId, crate::CodexError)>,
    pub unresolved_prompt_count: usize,
    pub pending_start_reply_count: usize,
    pub complete_turn_history: bool,
    pending: HashMap<RequestId, Pending>,
    by_wire: HashMap<WireId, RequestId>,
    pub closed: bool,
    /// How many steers wait in the actor for the Codex turn id (tests).
    #[cfg(test)]
    pub deferred_steers: usize,
    #[cfg(test)]
    pub interrupt_control_pending: bool,
    #[cfg(test)]
    pub pause_teardown_start_poll: bool,
    #[cfg(test)]
    pub teardown_archive_observed: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Most proven inputs kept for the next flush.
const MAX_SETTLED: usize = 256;

/// Most attachments queued for the actor between two user messages.
const MAX_QUEUED_ATTACHED: usize = 64;

impl SharedState {
    pub(crate) fn record_history_closure(&mut self, turn: TurnId) {
        if !self.history_closed_turns.contains(&turn) {
            if self.history_closed_turns.len() == TEARDOWN_EVENTS {
                self.history_closed_turns.pop_front();
            }
            self.history_closed_turns.push_back(turn);
        }
    }

    /// Notes the files `input` attaches, for the echo of the message.
    pub(crate) fn attach(&mut self, input: &TurnInput) {
        for (path, meta) in fleet_harness::attachments::attached(input) {
            if self.attached.len() == MAX_QUEUED_ATTACHED {
                self.attached.remove(0);
            }
            self.attached.push((path.into_owned(), meta.clone()));
        }
    }

    /// The turn `turn` starts with the input the daemon gave `echo`.
    pub(crate) fn start_echo(&mut self, turn: TurnId, echo: Option<ItemId>) {
        if let Some(echo) = echo {
            if self.start_echoes.len() == MAX_SETTLED {
                self.start_echoes.pop_front();
            }
            self.start_echoes.push_back((turn, echo));
        }
    }

    /// Whether a server request is waiting for `respond`.
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }
}

/// Session state visible to both the handle and the actor.
#[derive(Debug)]
pub(crate) struct Shared {
    state: Mutex<SharedState>,
}

impl Shared {
    /// `plan_unknown`: the thread has history (resumed, forked, carried
    /// over), so it may be in plan mode already (see
    /// [`SharedState::plan_sent`]).
    pub(crate) fn new(mode: PermissionMode, plan_unknown: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SharedState {
                tree_stop: None,
                mode,
                created_full_access: mode == PermissionMode::FullAccess,
                model_override: None,
                effort_override: None,
                speed: fleet_core::SessionSpeed::Normal,
                plan_sent: plan_unknown,
                proposal_outstanding: false,
                #[cfg(test)]
                deferred_steers: 0,
                #[cfg(test)]
                interrupt_control_pending: false,
                attached: Vec::new(),
                settled: Vec::new(),
                start_echoes: VecDeque::new(),
                start_item: None,
                turn: None,
                interrupt_requested: false,
                pending_steers: 0,
                compact_enqueued: false,
                history_started_turn: None,
                history_closed_turns: VecDeque::new(),
                history_native_end: None,
                history_refused_turn: None,
                unresolved_prompt_count: 0,
                pending_start_reply_count: 0,
                complete_turn_history: !plan_unknown,
                #[cfg(test)]
                pause_teardown_start_poll: false,
                #[cfg(test)]
                teardown_archive_observed: None,
                pending: HashMap::new(),
                by_wire: HashMap::new(),
                closed: false,
            }),
        })
    }

    pub(crate) fn lock(&self) -> parking_lot::MutexGuard<'_, SharedState> {
        self.state.lock()
    }

    /// Removes and returns every pending request.
    pub(crate) fn take_all_pending(&self) -> Vec<(RequestId, Pending)> {
        let mut st = self.state.lock();
        st.by_wire.clear();
        st.pending.drain().collect()
    }

    /// Removes and returns one pending request.
    pub(crate) fn take_pending(&self, request: RequestId) -> Option<Pending> {
        let mut st = self.state.lock();
        let pending = st.pending.remove(&request)?;
        st.by_wire.remove(&pending.wire);
        Some(pending)
    }

    /// Validates `decision` against the options that were offered for
    /// `request` and marks the request as being answered. Nothing is removed:
    /// the actor takes the request when it writes the reply, so a dropped
    /// caller cannot lose it (and a turn that ends first settles it).
    pub(crate) fn claim_answer(
        &self,
        request: RequestId,
        decision: Decision,
    ) -> Result<ClaimedAnswer, HarnessError> {
        let mut st = self.state.lock();
        let pending = st
            .pending
            .get_mut(&request)
            .filter(|p| !p.answering)
            .ok_or(HarnessError::UnknownRequest(request))?;
        let decision = resolve_decision(&pending.kind, &pending.options, decision)?;
        let reply = pending.kind.reply(&decision)?;
        let allowed = pending.kind.allows(&decision);
        pending.answering = true;
        Ok(ClaimedAnswer {
            reply,
            decision,
            allowed,
        })
    }
}

/// Something the actor must do after [`Engine`] handled a frame.
#[derive(Debug)]
pub(crate) enum Action {
    /// Answer a server request.
    Reply {
        wire: WireId,
        result: Result<Value, RpcError>,
    },
    /// Serve a dynamic tool call asynchronously, then reply.
    CallTool {
        wire: WireId,
        call: DynamicToolCall,
        ctx: ToolCallCtx,
    },
    /// The server unloaded the thread: the session cannot continue.
    ThreadGone,
}

#[derive(Default)]
struct RecentTurnIds {
    ids: VecDeque<String>,
}

impl RecentTurnIds {
    fn contains(&self, native: &str) -> bool {
        self.ids.iter().any(|id| id == native)
    }

    fn insert(&mut self, native: String) -> bool {
        if self.contains(&native) {
            return false;
        }
        let evicted = self.ids.len() == TURN_HISTORY_LIMIT;
        if evicted {
            self.ids.pop_front();
        }
        self.ids.push_back(native);
        evicted
    }
}

#[derive(Debug)]
struct UnassignedTurn {
    native: String,
    started: bool,
    completion: Option<TurnCompletion>,
}

struct UnassignedFrame {
    native: String,
    method: Box<str>,
    params: Box<RawValue>,
}

impl UnassignedTurn {
    fn completion(self) -> Option<TurnCompletion> {
        self.completion.map(|mut completion| {
            completion.0.id = self.native;
            completion
        })
    }
}

const CAPACITY_TEXT: &str = "Selected model is at capacity. Please try a different model.";
type TurnCompletion = (TurnInfo, &'static str, Option<u64>, bool, bool, bool);

fn turn_completion(mut info: TurnInfo, buffered: bool) -> TurnCompletion {
    let buffered_error = info.error.take_if(|_| buffered);
    let error = buffered_error.as_ref().or(info.error.as_ref());
    let code = error.and_then(|err| err.info_name());
    let status = error
        .and_then(|err| err.codex_error_info.as_ref()?[code?]["httpStatusCode"].as_u64())
        .filter(|status| (100..=599).contains(status));
    let mut names = "contextWindowExceeded sessionBudgetExceeded usageLimitExceeded rateLimitExceeded flexUnavailable serverOverloaded \
                     cyberPolicy misalignmentPolicyViolation tooManyDenials internalServerError unauthorized badRequest threadRollbackFailed sandboxError \
                     other httpConnectionFailed responseStreamConnectionFailed responseStreamDisconnected responseTooManyFailedAttempts activeTurnNotSteerable"
        .split_ascii_whitespace();
    let name = code.and_then(|code| names.find(|known| *known == code));
    let name = if info.status == TurnStatus::Interrupted && error.is_none() {
        "none"
    } else {
        name.unwrap_or("unknown")
    };
    let reason = "stream closed before response.completed";
    let stream_closed = error.is_some_and(|err| {
        let message = err.message.as_str();
        let prefix = "stream disconnected before completion: ";
        err.additional_details.as_deref() == Some(reason)
            || message.strip_prefix(prefix).unwrap_or(message) == reason
    });
    let retryable = error.is_some_and(crate::protocol::requests::TurnError::retryable);
    let capacity = info.status == TurnStatus::Failed
        && error.is_some_and(|error| error.message == CAPACITY_TEXT);
    (info, name, status, stream_closed, retryable, capacity)
}

fn warn_failed_completion((info, code, status, stream_closed, ..): &TurnCompletion) {
    if info.status == TurnStatus::Failed {
        tracing::warn!(
            codex_error_info = code,
            http_status = status,
            stream_closed_before_response_completed = stream_closed,
            "Codex turn failed."
        );
    }
}

pub(crate) struct Engine {
    thread_id: String,
    last_item: &'static str,
    shared: Arc<Shared>,
    norm: Normalizer,
    ended_system: Option<(TurnId, String)>,
    ended_prompts: HashMap<TurnId, Option<String>>,
    pub(crate) late_interrupt: Option<String>,
    ended_native: RecentTurnIds,
    compaction_items: HashMap<(String, String, String), bool>,
    unassigned: VecDeque<UnassignedTurn>,
    unassigned_frames: VecDeque<UnassignedFrame>,
    item_owners: HashSet<String>,
    steer_echoes: HashMap<ItemId, (TurnId, RequestId)>,
    local_ends: Vec<TurnId>,
    capacity_ends: HashSet<TurnId>,
    reply_ids: HashMap<TurnId, String>,
    echo_owners: HashSet<TurnId>,
    provisional_ends: VecDeque<(TurnId, String)>,
    history_closures: VecDeque<TurnId>,
    pub(crate) history_items_lost: bool,
    /// Agent messages whose async questions were asked (oldest first).
    asked: VecDeque<String>,
    /// The questions of each open `requestUserInput`, by its recorded item,
    /// to write the answer into the transcript (secrets hidden).
    user_inputs: HashMap<String, Arc<[Question]>>,
    /// What the running plan-mode turn proposed.
    proposal: Proposal,
    /// The proposal offer of the turn being completed, emitted right before
    /// its `TurnEnded`.
    offer: Option<EventKind>,
    warned: HashSet<String>,
    tools_enabled: bool,
    /// The account's rate-limit windows, to name when a usage limit resets.
    rate_limits: Option<Arc<crate::rate_limits::RateWindows>>,
}

impl Engine {
    /// Names the account's rate-limit windows, so a turn a usage limit stops
    /// says when the limit resets.
    pub(crate) fn set_rate_limits(&mut self, windows: Arc<crate::rate_limits::RateWindows>) {
        self.rate_limits = Some(windows);
    }

    pub(crate) fn new(
        thread_id: &str,
        shared: Arc<Shared>,
        fleet_tools: impl IntoIterator<Item = CompactString>,
        tools_enabled: bool,
    ) -> Self {
        Self {
            thread_id: thread_id.to_owned(),
            last_item: "none",
            shared,
            norm: Normalizer::new(fleet_tools),
            ended_system: None,
            ended_prompts: HashMap::new(),
            late_interrupt: None,
            ended_native: RecentTurnIds::default(),
            compaction_items: HashMap::new(),
            unassigned: VecDeque::new(),
            unassigned_frames: VecDeque::new(),
            item_owners: HashSet::new(),
            steer_echoes: HashMap::new(),
            local_ends: Vec::new(),
            capacity_ends: HashSet::new(),
            reply_ids: HashMap::new(),
            echo_owners: HashSet::new(),
            provisional_ends: VecDeque::new(),
            history_closures: VecDeque::new(),
            history_items_lost: false,
            asked: VecDeque::new(),
            user_inputs: HashMap::new(),
            proposal: Proposal::default(),
            offer: None,
            warned: HashSet::new(),
            tools_enabled,
            rate_limits: None,
        }
    }

    pub(crate) fn turn(&self) -> Option<TurnId> {
        self.shared.lock().turn.as_ref().map(|t| t.fleet)
    }

    /// Takes the inputs proved since the last take (see
    /// `SharedState::settled`): a compaction tail hands them to the daemon.
    pub(crate) fn take_settled(&self) -> Vec<(ItemId, Option<ItemId>)> {
        std::mem::take(&mut self.shared.lock().settled)
    }

    pub(crate) fn take_steer_echo(&mut self, item: ItemId) -> Option<(TurnId, RequestId)> {
        self.steer_echoes.remove(&item)
    }

    fn turn_for_output(&mut self, out: &mut Vec<EventKind>) -> Option<TurnId> {
        let (turn, started) = {
            let mut st = self.shared.lock();
            let active = st.turn.as_ref()?;
            let turn = active.fleet;
            let started = mark_started(&mut st);
            (turn, started)
        };
        if let Some((turn, provenance)) = started {
            self.norm.begin_turn();
            out.push(EventKind::TurnStarted { turn, provenance });
        }
        Some(turn)
    }

    /// Before a user message is shown, takes the attachments the handle
    /// noted, so the echo can name them.
    fn sync_attached(&mut self, item: &ThreadItem) {
        if matches!(item, ThreadItem::UserMessage { .. }) {
            let fresh = std::mem::take(&mut self.shared.lock().attached);
            self.norm.remember_attached(fresh);
        }
    }

    /// A user message carrying the `clientId` fleet sent with an input
    /// (a steer's echo id, or a turn start's fleet turn id) proves Codex
    /// took exactly that input. Its transcript item's id is fixed here, so
    /// the item shown later (if its turn's frames are shown at all) is the
    /// one the proof names. No other evidence (order, timing) settles one.
    fn prove_echo(&mut self, note: &Notification<'_>) {
        let (Notification::ItemStarted(event) | Notification::ItemCompleted(event)) = note else {
            return;
        };
        let ThreadItem::UserMessage {
            id: codex_id,
            client_id: Some(client_id),
            ..
        } = &event.item
        else {
            return;
        };
        let mut st = self.shared.lock();
        // A steer goes under its echo id; a turn's start under its turn id.
        let echo = client_id.parse::<ItemId>().ok().or_else(|| {
            let turn = client_id.parse::<TurnId>().ok()?;
            let at = st.start_echoes.iter().position(|(t, _)| *t == turn)?;
            st.start_echoes.remove(at).map(|(_, echo)| echo)
        });
        let Some(echo) = echo else {
            return;
        };
        // The user item takes the echo id itself, as on every harness: the
        // daemon names the exact item of an input by it.
        let item = self.norm.lookup(codex_id).unwrap_or_else(|| {
            self.norm.bind_echo(codex_id, echo);
            echo
        });
        if st.settled.len() < MAX_SETTLED {
            st.settled.push((echo, Some(item)));
        }
    }

    #[cfg(test)]
    pub(crate) fn norm_lookup_for_test(&self, codex_id: &str) -> Option<fleet_core::ItemId> {
        self.norm.lookup(codex_id)
    }

    // ------------------------------------------------------------------
    // notifications
    // ------------------------------------------------------------------

    pub(crate) fn on_notification(
        &mut self,
        method: &str,
        params: Option<&RawValue>,
        out: &mut Vec<EventKind>,
        actions: &mut Vec<Action>,
    ) -> bool {
        let Ok(note) = decode_notification(method, params) else {
            // Report each malformed method once per session.
            if self.warned.insert(method.to_owned()) {
                let message = "Invalid params".to_owned();
                out.push(notice(Severity::Warning, "decode_error", message));
            }
            return false;
        };
        // Proof first, before the frame is routed to a turn: a turn that
        // ended before its start reply drops its frames, not its proof.
        self.prove_echo(&note);
        let mut completion = None;
        if let Some((fleet, codex)) = Self::item_echo(&note) {
            completion = self.bind_prompt(fleet, codex, true, out);
            if !self
                .shared
                .lock()
                .turn
                .as_ref()
                .is_some_and(|turn| turn.fleet == fleet && turn.codex.as_deref() == Some(codex))
            {
                self.recheck_unassigned(out);
                return false;
            }
        }
        let before = out.len();
        let partial_plan = matches!(note, Notification::TurnPlanUpdated { partial: true, .. });
        if let Some((native, item)) = Self::scoped_frame_owner(&note) {
            let Some(native) = native else {
                if item.is_some_and(|id| self.item_owners.contains(id)) {
                    self.render_scoped_frame(note, out);
                } else if matches!(note, Notification::ItemCompleted(_)) {
                    self.mark_compaction_history_gap();
                }
                return !partial_plan && recorded_item(method, &out[before..]);
            };
            let (bound, unbound) = {
                let state = self.shared.lock();
                (
                    state
                        .turn
                        .as_ref()
                        .is_some_and(|turn| turn.codex.as_deref() == Some(native)),
                    state.turn.as_ref().is_some_and(|turn| turn.codex.is_none()),
                )
            };
            if self.shared.lock().closed
                && let Notification::ItemCompleted(event) = &note
                && let Some(owner) = self.ended_prompts.iter().find_map(|(owner, id)| {
                    (id.as_deref() == Some(native)
                        && (self.echo_owners.contains(owner)
                            || self.reply_ids.get(owner).is_some_and(|id| id == native)))
                    .then_some(*owner)
                })
            {
                self.norm.item_completed(Some(owner), &event.item, out);
                return recorded_item(method, &out[before..]);
            }
            return if bound {
                if let Some(info) = completion {
                    self.finish_native_turn(&info, out);
                } else {
                    self.render_scoped_frame(note, out);
                }
                let recorded = !partial_plan && recorded_item(method, &out[before..]);
                self.recheck_unassigned(out);
                recorded
            } else if (unbound || self.has_unbound_predecessor() || self.provisional_native(native))
                && !self.is_ended_prompt_id(native)
                && let Some(params) = params
            {
                self.retain_frame(native, method, params, out);
                false
            } else {
                if matches!(note, Notification::ItemCompleted(_)) {
                    self.mark_compaction_history_gap();
                }
                false
            };
        }
        let partial_turn = match &note {
            Notification::TurnStarted(info) => info.has_items || info.error.is_some(),
            Notification::TurnCompleted(info) => info.has_items,
            _ => false,
        };
        let mut start_echo = false;
        match note {
            Notification::TurnStarted(info) => {
                if info.status == TurnStatus::InProgress {
                    start_echo = self.shared.lock().turn.as_ref().is_some_and(|turn| {
                        turn.started && turn.codex.as_deref() == Some(info.id.as_str())
                    });
                    self.turn_started(&info.id, out);
                }
            }
            Notification::TurnCompleted(info) => self.turn_completed(info, out),
            Notification::ItemStarted(_)
            | Notification::ItemCompleted(_)
            | Notification::TurnPlanUpdated { .. }
            | Notification::AgentMessageDelta(_)
            | Notification::ReasoningSummaryDelta(_)
            | Notification::ReasoningTextDelta(_)
            | Notification::ReasoningSummaryPartAdded { .. }
            | Notification::CommandOutputDelta(_)
            | Notification::FileChangeOutputDelta(_)
            | Notification::FileChangePatchUpdated { .. }
            | Notification::McpToolProgress { .. } => unreachable!(),
            Notification::TokenUsageUpdated { turn_id, usage } => {
                self.turn_for_output(out);
                // A delayed report from an older turn cannot charge the active turn.
                if turn_id.as_deref().is_none_or(|id| {
                    self.codex_turn()
                        .as_deref()
                        .is_none_or(|active| active == id)
                }) {
                    self.norm.usage_updated(&usage, out);
                } else {
                    self.norm.advance_usage_baseline(&usage);
                }
            }
            Notification::ServerRequestResolved(wire) => self.request_resolved(&wire, out),
            Notification::Error { error, will_retry } => {
                if will_retry {
                    out.push(notice(Severity::Info, "retrying", error.display()));
                } else {
                    out.push(notice(Severity::Error, "error", error.display()));
                }
            }
            Notification::Warning { method, message } => {
                let (severity, code) = match method {
                    "guardianWarning" => (Severity::Warning, "guardian_warning"),
                    "deprecationNotice" => (Severity::Debug, "deprecation"),
                    _ => (Severity::Warning, "codex_warning"),
                };
                out.push(notice(severity, code, message));
            }
            Notification::ThreadClosed => actions.push(Action::ThreadGone),
            Notification::CompactionItem {
                thread_id,
                turn_id,
                item_id,
                completed,
            } => {
                self.compaction_item(thread_id, turn_id, item_id, completed, out);
                self.recheck_unassigned(out);
                return true;
            }
            Notification::ModelRerouted { from, to, reason } => out.push(notice(
                Severity::Warning,
                "model_rerouted",
                format!("model rerouted from {from} to {to} ({reason})"),
            )),
            Notification::ThreadCompacted | Notification::Ignored(_) => {}
            Notification::Unknown { method, .. } => {
                out.push(notice(Severity::Debug, "unknown_message", method));
            }
        }
        let recorded = out[before..].iter().any(|event| match (method, event) {
            (notification::TURN_STARTED, EventKind::TurnStarted { .. })
            | (notification::TURN_COMPLETED, EventKind::TurnEnded { .. }) => true,
            (notification::ERROR, EventKind::Notice { notice }) => {
                notice.severity == Severity::Error
            }
            _ => false,
        });
        self.recheck_unassigned(out);
        (recorded || start_echo) && !partial_turn
    }

    fn mark_compaction_history_gap(&mut self) {
        self.history_items_lost = true;
    }

    pub(crate) fn compaction_tail_complete(&self) -> bool {
        !self.history_items_lost && self.unassigned_frames.is_empty()
    }

    fn compaction_item(
        &mut self,
        thread_id: String,
        turn_id: String,
        item_id: String,
        completed: bool,
        out: &mut Vec<EventKind>,
    ) {
        let matched = self
            .shared
            .lock()
            .turn
            .as_ref()
            .is_some_and(|turn| turn.codex.as_deref() == Some(&turn_id));
        if matched {
            self.last_item = "contextCompaction";
        }
        let key = (thread_id, turn_id, item_id);
        let previous = self.compaction_items.get(&key).copied();
        if previous.is_none() {
            out.push(EventKind::ItemUpserted {
                item: Item {
                    created_at: None,
                    source: None,
                    id: ItemId::new(),
                    turn: None,
                    body: ItemBody::Notice(Notice {
                        severity: Severity::Info,
                        code: "compaction_observed".into(),
                        message: "Compaction observed; trigger unknown".into(),
                        limit: None,
                        compaction: None,
                    }),
                    native_id: Some(json!([&key.0, &key.1, &key.2]).to_string().into()),
                    parent: None,
                    order: None,
                    hosted_message_id: None,
                },
            });
        }
        self.compaction_items
            .insert(key, completed || previous == Some(true));
        if completed && matched && previous != Some(true) {
            self.norm.item_completed(
                self.turn(),
                &ThreadItem::ContextCompaction { id: String::new() },
                out,
            );
        }
    }

    fn scoped_frame_owner<'note>(
        note: &'note Notification<'_>,
    ) -> Option<(Option<&'note str>, Option<&'note str>)> {
        match note {
            Notification::ItemStarted(event) | Notification::ItemCompleted(event) => {
                Some((event.turn_id.as_deref(), event.item.id()))
            }
            Notification::TurnPlanUpdated { turn_id, .. } => Some((Some(turn_id.as_str()), None)),
            Notification::AgentMessageDelta(delta)
            | Notification::ReasoningSummaryDelta(delta)
            | Notification::ReasoningTextDelta(delta)
            | Notification::CommandOutputDelta(delta)
            | Notification::FileChangeOutputDelta(delta) => {
                Some((delta.turn_id.as_deref(), Some(delta.item_id.as_ref())))
            }
            Notification::ReasoningSummaryPartAdded {
                turn_id, item_id, ..
            }
            | Notification::FileChangePatchUpdated {
                turn_id, item_id, ..
            }
            | Notification::McpToolProgress {
                turn_id, item_id, ..
            } => Some((turn_id.as_deref(), Some(item_id.as_str()))),
            _ => None,
        }
    }

    fn render_scoped_frame(&mut self, note: Notification<'_>, out: &mut Vec<EventKind>) {
        if let Some((_, Some(item))) = Self::scoped_frame_owner(&note) {
            self.record_item_owner(item);
        }
        let turn = self.turn_for_output(out);
        let completed = matches!(note, Notification::ItemCompleted(_));
        match note {
            Notification::ItemStarted(event) | Notification::ItemCompleted(event) => {
                let steer_echo = self.scoped_steer_echo(&event);
                let item = event.item;
                self.last_item = match &item {
                    ThreadItem::UserMessage { .. } => "userMessage",
                    ThreadItem::AgentMessage { .. } => "agentMessage",
                    ThreadItem::Plan { .. } => "plan",
                    ThreadItem::Reasoning { .. } => "reasoning",
                    ThreadItem::CommandExecution { .. } => "commandExecution",
                    ThreadItem::FileChange { .. } => "fileChange",
                    ThreadItem::McpToolCall { .. } => "mcpToolCall",
                    ThreadItem::DynamicToolCall { .. } => "dynamicToolCall",
                    ThreadItem::CollabAgentToolCall { .. } => "collabAgentToolCall",
                    ThreadItem::SubAgentActivity { .. } => "subAgentActivity",
                    ThreadItem::WebSearch { .. } => "webSearch",
                    ThreadItem::ImageView { .. } => "imageView",
                    ThreadItem::ContextCompaction { .. } => "contextCompaction",
                    ThreadItem::HookPrompt { .. } => "hookPrompt",
                    ThreadItem::Sleep { .. } => "sleep",
                    ThreadItem::EnteredReviewMode { .. } => "enteredReviewMode",
                    ThreadItem::ExitedReviewMode { .. } => "exitedReviewMode",
                    ThreadItem::FunctionCallOutput { .. } => "functionCallOutput",
                    ThreadItem::Other => "other",
                };
                let from = out.len();
                self.sync_attached(&item);
                if completed {
                    self.norm.item_completed(turn, &item, out);
                    self.note_proposal(&item);
                } else {
                    self.norm.item_started(turn, &item, out);
                }
                if let Some(echo) = steer_echo
                    && let [EventKind::ItemUpserted { item }] = &out[from..]
                {
                    self.steer_echoes.insert(item.id, echo);
                }
                self.ask_async(turn, &item, out);
            }
            Notification::TurnPlanUpdated {
                turn_id,
                plan,
                explanation,
                ..
            } => {
                self.norm
                    .plan_updated(turn, &turn_id, plan, explanation, out);
            }
            Notification::AgentMessageDelta(d) => {
                self.norm
                    .delta(turn, DeltaKind::Message, &d.item_id, &d.delta, None, out);
            }
            Notification::ReasoningSummaryDelta(d) => self.norm.delta(
                turn,
                DeltaKind::ReasoningSummary,
                &d.item_id,
                &d.delta,
                d.summary_index,
                out,
            ),
            Notification::ReasoningTextDelta(d) => {
                self.norm.delta(
                    turn,
                    DeltaKind::ReasoningText,
                    &d.item_id,
                    &d.delta,
                    None,
                    out,
                );
            }
            Notification::ReasoningSummaryPartAdded {
                item_id,
                summary_index,
                ..
            } => {
                self.norm.reasoning_part_added(&item_id, summary_index, out);
            }
            Notification::CommandOutputDelta(d) => {
                self.norm.delta(
                    turn,
                    DeltaKind::CommandOutput,
                    &d.item_id,
                    &d.delta,
                    None,
                    out,
                );
            }
            Notification::FileChangeOutputDelta(d) => self.norm.delta(
                turn,
                DeltaKind::FileChangeOutput,
                &d.item_id,
                &d.delta,
                None,
                out,
            ),
            Notification::FileChangePatchUpdated {
                item_id, changes, ..
            } => {
                self.norm.patch_updated(turn, &item_id, &changes, out);
            }
            Notification::McpToolProgress {
                item_id, message, ..
            } => {
                self.norm
                    .delta(turn, DeltaKind::McpProgress, &item_id, &message, None, out);
            }
            _ => unreachable!(),
        }
    }

    fn scoped_steer_echo(
        &self,
        event: &crate::protocol::notifications::ItemEvent,
    ) -> Option<(TurnId, RequestId)> {
        let ThreadItem::UserMessage { content, .. } = &event.item else {
            return None;
        };
        let Some(UserContent::Text { text }) = content.first() else {
            return None;
        };
        let (steer, _) = split_steer_marker(text)?;
        let native = event.turn_id.as_deref()?;
        let state = self.shared.lock();
        let turn = state.turn.as_ref()?.fleet;
        (state.turn.as_ref()?.codex.as_deref() == Some(native)).then_some((turn, steer))
    }

    fn record_item_owner(&mut self, id: &str) {
        if id.len() <= UNASSIGNED_ID_BYTES
            && self.item_owners.len() < ITEM_OWNER_LIMIT
            && !self.item_owners.contains(id)
        {
            self.item_owners.insert(id.to_owned());
        }
    }

    fn replay_frames(&mut self, native: &str, out: &mut Vec<EventKind>) {
        let mut frames = std::mem::take(&mut self.unassigned_frames);
        while let Some(frame) = frames.pop_front() {
            if frame.native != native {
                self.unassigned_frames.push_back(frame);
            } else if let Ok(note) = decode_notification(&frame.method, Some(&frame.params)) {
                self.render_scoped_frame(note, out);
            }
        }
    }

    fn turn_started(&mut self, codex_id: &str, out: &mut Vec<EventKind>) {
        if codex_id.len() > UNASSIGNED_ID_BYTES {
            self.shared.lock().complete_turn_history = false;
            self.warn_evidence_limit(out);
            return;
        }
        if self.is_ended_prompt_id(codex_id) {
            return;
        }
        let unbound_predecessor = self.has_unbound_predecessor();
        let started = {
            let mut st = self.shared.lock();
            let complete_turn_history = st.complete_turn_history;
            match &mut st.turn {
                Some(t) if t.codex.is_none() => {
                    drop(st);
                    self.remember_unassigned(codex_id, None, out);
                    return;
                }
                Some(t) if t.codex.as_deref() == Some(codex_id) => {}
                Some(_) => {
                    drop(st);
                    self.remember_unassigned(codex_id, None, out);
                    return;
                }
                None => {
                    if unbound_predecessor || self.ended_system.is_some() {
                        drop(st);
                        self.remember_unassigned(codex_id, None, out);
                        return;
                    }
                    if !complete_turn_history
                        || self
                            .unassigned
                            .iter()
                            .any(|turn| turn.native == codex_id && turn.completion.is_some())
                    {
                        return;
                    }
                    st.turn = Some(ActiveTurn::system(codex_id.to_owned()));
                }
            }
            mark_started(&mut st)
        };
        if let Some((turn, provenance)) = started {
            self.norm.begin_turn();
            out.push(EventKind::TurnStarted { turn, provenance });
        }
    }

    fn item_echo<'note>(note: &'note Notification<'_>) -> Option<(TurnId, &'note str)> {
        let (Notification::ItemStarted(event) | Notification::ItemCompleted(event)) = note else {
            return None;
        };
        let ThreadItem::UserMessage {
            client_id: Some(client_id),
            ..
        } = &event.item
        else {
            return None;
        };
        Some((client_id.parse().ok()?, event.turn_id.as_deref()?))
    }

    /// `turn/start` was accepted with Codex turn id `codex`.
    pub(crate) fn turn_accepted(&mut self, fleet: TurnId, codex: &str, out: &mut Vec<EventKind>) {
        if self.reply_ids.contains_key(&fleet)
            || codex.len() > UNASSIGNED_ID_BYTES
            || self
                .shared
                .lock()
                .turn
                .as_ref()
                .is_some_and(|turn| turn.fleet != fleet && turn.codex.as_deref() == Some(codex))
        {
            return;
        }
        let provisional = self
            .provisional_ends
            .iter()
            .position(|(turn, _)| *turn == fleet)
            .and_then(|index| self.provisional_ends.remove(index));
        let predecessor = self.ended_prompts.contains_key(&fleet) || provisional.is_some();
        let active = {
            let mut state = self.shared.lock();
            let active = state.turn.as_mut().filter(|turn| turn.fleet == fleet);
            if let Some(turn) = active {
                if turn.codex.as_deref() != Some(codex) {
                    self.echo_owners.remove(&fleet);
                    turn.codex = None;
                    self.item_owners.clear();
                }
                state.history_started_turn = Some(fleet);
                true
            } else {
                false
            }
        };
        if !active && !predecessor {
            return;
        }
        if provisional
            .as_ref()
            .is_some_and(|(_, native)| native == codex)
        {
            self.replay_history_items(fleet, codex, out);
            self.confirm_history_closure(fleet);
            return;
        }
        if self.ended_native.contains(codex)
            || self
                .ended_system
                .as_ref()
                .is_some_and(|(_, id)| id == codex)
            || self.reply_ids.values().any(|id| id == codex)
            || self
                .ended_prompts
                .iter()
                .any(|(owner, id)| *owner != fleet && id.as_deref() == Some(codex))
        {
            return;
        }
        self.reply_ids.insert(fleet, codex.to_owned());
        if predecessor {
            if self.ended_prompts.get(&fleet).and_then(Option::as_deref) != Some(codex) {
                self.echo_owners.remove(&fleet);
            }
            self.ended_prompts.insert(fleet, None);
            self.shared.lock().unresolved_prompt_count = self.ended_prompts.len();
        }
        if let Some(info) = self.bind_prompt(fleet, codex, false, out) {
            self.finish_native_turn(&info, out);
        }
        self.recheck_unassigned(out);
    }

    fn provisional_native(&self, native: &str) -> bool {
        self.ended_prompts
            .iter()
            .any(|(turn, id)| id.as_deref() == Some(native) && !self.reply_ids.contains_key(turn))
    }

    fn confirm_history_closure(&mut self, turn: TurnId) {
        self.history_closures.push_back(turn);
    }

    pub(crate) fn take_history_closure(&mut self) -> Option<TurnId> {
        self.history_closures.pop_front()
    }

    pub(crate) fn has_local_ends(&self) -> bool {
        self.turn_end_unconfirmed() || !self.provisional_ends.is_empty()
    }

    fn remember_provisional_end(&mut self, fleet: TurnId, native: &str) {
        if self.provisional_ends.len() == PROMPT_OWNER_LIMIT {
            self.provisional_ends.pop_front();
        }
        self.provisional_ends.push_back((fleet, native.to_owned()));
    }

    pub(crate) fn forget_provisional_end(&mut self, fleet: TurnId) {
        self.provisional_ends.retain(|(turn, _)| *turn != fleet);
    }

    fn replay_history_items(&mut self, fleet: TurnId, codex: &str, out: &mut Vec<EventKind>) {
        if !self.shared.lock().closed {
            return;
        }
        let mut frames = std::mem::take(&mut self.unassigned_frames);
        while let Some(frame) = frames.pop_front() {
            if frame.native != codex {
                self.unassigned_frames.push_back(frame);
            } else if let Ok(Notification::ItemCompleted(event)) =
                decode_notification(&frame.method, Some(&frame.params))
            {
                self.norm.item_completed(Some(fleet), &event.item, out);
            }
        }
    }

    fn bind_prompt(
        &mut self,
        fleet: TurnId,
        codex: &str,
        echoed: bool,
        out: &mut Vec<EventKind>,
    ) -> Option<TurnCompletion> {
        if self.is_ended_prompt_id(codex)
            && self.reply_ids.get(&fleet).is_none_or(|id| id != codex)
            && self.ended_prompts.get(&fleet).and_then(Option::as_deref) != Some(codex)
        {
            return None;
        }
        if codex.len() > UNASSIGNED_ID_BYTES {
            self.shared.lock().complete_turn_history = false;
            self.warn_evidence_limit(out);
            return None;
        }
        if let Some(native) = self.ended_prompts.get_mut(&fleet) {
            if self.reply_ids.get(&fleet).is_some_and(|id| id != codex)
                || native.as_deref().is_some_and(|id| id != codex)
                || self
                    .shared
                    .lock()
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.codex.as_deref() == Some(codex))
            {
                return None;
            }
            if echoed {
                self.echo_owners.insert(fleet);
            }
            if native.is_none() {
                let first_binding = echoed || !self.echo_owners.contains(&fleet);
                *native = Some(codex.to_owned());
                if echoed || self.reply_ids.contains_key(&fleet) {
                    self.replay_history_items(fleet, codex, out);
                }
                if let Some(completion) = self
                    .take_unassigned(codex)
                    .and_then(UnassignedTurn::completion)
                {
                    self.ended_prompts.remove(&fleet);
                    let mut st = self.shared.lock();
                    st.unresolved_prompt_count = self.ended_prompts.len();
                    st.complete_turn_history &= !self.ended_native.insert(codex.to_owned());
                    drop(st);
                    warn_failed_completion(&completion);
                    if self.take_history_identity(fleet, codex) {
                        self.confirm_history_closure(fleet);
                    } else {
                        self.remember_provisional_end(fleet, codex);
                    }
                } else if first_binding && self.shared.lock().closed {
                    self.late_interrupt = Some(codex.to_owned());
                }
            }
            return None;
        }
        let started = {
            let mut st = self.shared.lock();
            match &mut st.turn {
                Some(t) if t.fleet == fleet && t.codex.as_deref().is_none_or(|id| id == codex) => {
                    if t.codex.is_none() {
                        t.codex = Some(codex.to_owned());
                    }
                }
                _ => return None,
            }
            if echoed {
                self.echo_owners.insert(fleet);
                st.history_started_turn = Some(fleet);
            }
            mark_started(&mut st)
        };
        if let Some((turn, provenance)) = started {
            self.norm.begin_turn();
            out.push(EventKind::TurnStarted { turn, provenance });
        }
        // Codex can compact for minutes before it sends this message back. It proves nothing:
        // only the one that comes back does (`prove_echo`).
        if let Some(item) = self.shared.lock().start_item.take() {
            self.norm.start_shown = item.turn.zip(Some(item.id));
            out.push(EventKind::ItemUpserted { item });
        }
        self.replay_frames(codex, out);
        self.take_unassigned(codex)
            .and_then(UnassignedTurn::completion)
    }

    fn take_history_identity(&mut self, fleet: TurnId, native: &str) -> bool {
        let echoed = self.echo_owners.remove(&fleet);
        self.reply_ids
            .remove(&fleet)
            .map_or(echoed, |reply| reply == native)
    }

    fn has_unbound_predecessor(&self) -> bool {
        self.ended_prompts.values().any(Option::is_none)
    }

    fn is_ended_prompt_id(&self, native: &str) -> bool {
        self.ended_native.contains(native)
            || self
                .ended_system
                .as_ref()
                .is_some_and(|(_, id)| id == native)
            || self
                .ended_prompts
                .values()
                .any(|id| id.as_deref() == Some(native))
    }

    fn take_unassigned(&mut self, native: &str) -> Option<UnassignedTurn> {
        let index = self
            .unassigned
            .iter()
            .position(|turn| turn.native == native)?;
        self.unassigned.remove(index)
    }

    fn remember_unassigned(
        &mut self,
        native: &str,
        completion: Option<TurnInfo>,
        out: &mut Vec<EventKind>,
    ) {
        if let Some(turn) = self.unassigned_turn(native, out) {
            turn.started |= completion.is_none() && turn.completion.is_none();
            if turn.completion.is_none() {
                turn.completion = completion.map(|info| turn_completion(info, true));
            }
        }
    }

    fn warn_evidence_limit(&mut self, out: &mut Vec<EventKind>) {
        if self.warned.insert("codex_turn_history_limit".to_owned()) {
            out.push(notice(
                Severity::Warning,
                "codex_turn_history_limit",
                "Codex turn history reached its retention limit".to_owned(),
            ));
        }
    }

    fn unassigned_turn(
        &mut self,
        native: &str,
        out: &mut Vec<EventKind>,
    ) -> Option<&mut UnassignedTurn> {
        if let Some(index) = self
            .unassigned
            .iter()
            .position(|turn| turn.native == native)
        {
            return self.unassigned.get_mut(index);
        }
        let oversized = native.len() > UNASSIGNED_ID_BYTES;
        let at_capacity = self.unassigned.len() == TURN_HISTORY_LIMIT;
        if oversized || at_capacity {
            self.shared.lock().complete_turn_history = false;
            self.warn_evidence_limit(out);
        }
        if oversized {
            return None;
        }
        if at_capacity && let Some(oldest) = self.unassigned.pop_front() {
            let retained_frames = self.unassigned_frames.len();
            self.unassigned_frames
                .retain(|frame| frame.native != oldest.native);
            self.history_items_lost |=
                self.shared.lock().closed || self.unassigned_frames.len() < retained_frames;
        }
        self.unassigned.push_back(UnassignedTurn {
            native: native.to_owned(),
            started: false,
            completion: None,
        });
        self.unassigned.back_mut()
    }

    fn retain_frame(
        &mut self,
        native: &str,
        method: &str,
        params: &RawValue,
        out: &mut Vec<EventKind>,
    ) {
        if params.get().len() > UNASSIGNED_FRAME_BYTES {
            self.record_frame_loss(method);
            self.warn_evidence_limit(out);
            return;
        }
        if self
            .unassigned_turn(native, out)
            .is_none_or(|turn| turn.completion.is_some())
        {
            self.record_frame_loss(method);
            return;
        }
        let mut bytes: usize = self
            .unassigned_frames
            .iter()
            .map(|frame| frame.params.get().len())
            .sum();
        while self.unassigned_frames.len() >= UNASSIGNED_FRAME_LIMIT
            || bytes + params.get().len() > UNASSIGNED_FRAME_BYTES
        {
            let Some(oldest) = self.unassigned_frames.pop_front() else {
                break;
            };
            self.warn_evidence_limit(out);
            self.record_frame_loss(&oldest.method);
            bytes -= oldest.params.get().len();
        }
        self.unassigned_frames.push_back(UnassignedFrame {
            native: native.to_owned(),
            method: method.into(),
            params: params.to_owned(),
        });
    }

    fn record_frame_loss(&mut self, method: &str) {
        self.history_items_lost |=
            self.shared.lock().closed || method == notification::ITEM_COMPLETED;
    }

    pub(crate) fn recheck_retained_start(&mut self, active_at_ingress: impl Fn(&str) -> bool) {
        for candidate in &mut self.unassigned {
            candidate.started &= active_at_ingress(&candidate.native);
        }
    }

    fn recheck_unassigned(&mut self, out: &mut Vec<EventKind>) {
        if self.unassigned.is_empty() {
            return;
        }
        let shared = Arc::clone(&self.shared);
        let next = self.take_system_start(&mut shared.lock());
        if let Some((native, fleet)) = next {
            self.start_system_output(&native, fleet, out);
        }
    }

    fn take_system_start(&mut self, state: &mut SharedState) -> Option<(String, TurnId)> {
        if state.turn.is_some() || self.has_unbound_predecessor() || self.ended_system.is_some() {
            return None;
        }
        while let Some(candidate) = self.unassigned.pop_front() {
            if !state.complete_turn_history
                || !candidate.started
                || candidate.completion.is_some()
                || self.is_ended_prompt_id(&candidate.native)
            {
                self.unassigned_frames.retain(|frame| {
                    let keep = frame.native != candidate.native;
                    self.history_items_lost |=
                        !keep && frame.method.as_ref() == notification::ITEM_COMPLETED;
                    keep
                });
                if candidate.completion.is_some() {
                    state.complete_turn_history &= !self.ended_native.insert(candidate.native);
                }
                continue;
            }
            let mut turn = ActiveTurn::system(candidate.native.clone());
            turn.started = true;
            let fleet = turn.fleet;
            state.turn = Some(turn);
            return Some((candidate.native, fleet));
        }
        None
    }

    fn start_system_output(&mut self, native: &str, fleet: TurnId, out: &mut Vec<EventKind>) {
        self.norm.begin_turn();
        out.push(EventKind::TurnStarted {
            turn: fleet,
            provenance: Provenance::System,
        });
        self.replay_frames(native, out);
    }

    /// `turn/start` failed (error response, timeout, lost connection). Ends
    /// the reserved turn as failed, unless Codex already announced it (the
    /// response was merely lost) in which case `turn/completed` ends it.
    /// `may_have_started`: Codex may have taken the turn anyway; ending it
    /// here then leaves a turn no id names (see [`Self::turn_end_unconfirmed`]).
    pub(crate) fn turn_start_failed(
        &mut self,
        fleet: TurnId,
        outcome: TurnOutcome,
        refusal: Option<crate::CodexError>,
        out: &mut Vec<EventKind>,
    ) {
        let may_have_started = refusal.is_none();
        let ours = {
            let mut st = self.shared.lock();
            let reserved = st
                .turn
                .as_ref()
                .filter(|t| t.fleet == fleet && t.codex.is_none());
            let restore = reserved.map(|t| t.mode_before);
            if let Some(Some((plan_sent, outstanding))) = restore {
                // Codex may not have taken the turn: what it would have
                // cleared is set again (never lowered: after a timeout Codex
                // may have taken it after all, and sending `default` or
                // asking for a complete plan once more is harmless).
                st.plan_sent |= plan_sent;
                st.proposal_outstanding |= outstanding;
            }
            if restore.is_some()
                && let Some(error) = refusal
            {
                st.record_history_closure(fleet);
                st.history_refused_turn = Some((fleet, error));
            }
            restore.is_some()
        };
        if ours {
            if may_have_started {
                self.ended_prompts.insert(fleet, None);
            }
            self.end_active_turn(outcome, !may_have_started, None, out);
        } else if !may_have_started && self.ended_prompts.get(&fleet).is_some_and(Option::is_none) {
            self.ended_prompts.remove(&fleet);
            self.shared.lock().unresolved_prompt_count = self.ended_prompts.len();
            self.confirm_history_closure(fleet);
        }
        self.recheck_unassigned(out);
    }

    pub(crate) fn take_local_end(&mut self, turn: TurnId) -> bool {
        self.local_ends
            .iter()
            .position(|id| *id == turn)
            .is_some_and(|index| {
                self.local_ends.swap_remove(index);
                true
            })
    }

    pub(crate) fn take_capacity_end(&mut self, turn: TurnId) -> bool {
        self.capacity_ends.remove(&turn)
    }

    /// Whether a locally ended turn may still be running during unload.
    /// This is not proof that any specific dispatch ended.
    pub(crate) fn turn_end_unconfirmed(&self) -> bool {
        self.ended_system.is_some() || !self.ended_prompts.is_empty()
    }

    /// Codex's id of the running turn, once known.
    pub(crate) fn codex_turn(&self) -> Option<String> {
        self.shared
            .lock()
            .turn
            .as_ref()
            .and_then(|t| t.codex.clone())
    }

    fn turn_completed(&mut self, mut info: TurnInfo, out: &mut Vec<EventKind>) {
        let mut st = self.shared.lock();
        info.end_requested = st.interrupt_requested || st.closed || st.tree_stop.is_some();
        if let Some(fleet) = self.ended_prompts.iter().find_map(|(fleet, native)| {
            (native.as_deref() == Some(info.id.as_str())).then_some(*fleet)
        }) {
            self.ended_prompts.remove(&fleet);
            st.unresolved_prompt_count = self.ended_prompts.len();
            st.complete_turn_history &= !self.ended_native.insert(info.id.clone());
            drop(st);
            if self.take_history_identity(fleet, &info.id) {
                self.confirm_history_closure(fleet);
            } else {
                self.remember_provisional_end(fleet, &info.id);
            }
            warn_failed_completion(&turn_completion(info, false));
            return;
        }
        if self
            .ended_system
            .as_ref()
            .is_some_and(|(_, id)| id == &info.id)
        {
            self.ended_system = None;
            st.complete_turn_history &= !self.ended_native.insert(info.id.clone());
            drop(st);
            warn_failed_completion(&turn_completion(info, false));
            return;
        }
        if self.ended_native.contains(&info.id) {
            return;
        }
        if st
            .turn
            .as_ref()
            .is_none_or(|turn| turn.codex.as_deref() != Some(&info.id))
        {
            let retain = st.complete_turn_history
                || self.has_unbound_predecessor()
                || st.turn.as_ref().is_some_and(|turn| {
                    turn.codex.is_none() || (!self.reply_ids.contains_key(&turn.fleet))
                })
                || self.unassigned.iter().any(|turn| turn.native == info.id);
            tracing::debug!(turn = %info.id, "turn/completed has no matching active turn");
            drop(st);
            if retain {
                let native = std::mem::take(&mut info.id);
                self.remember_unassigned(&native, Some(info), out);
            }
            return;
        }
        // The turn stays reserved (sends get `Busy`) until its end below.
        drop(st);
        self.finish_native_turn(&turn_completion(info, false), out);
    }

    fn finish_native_turn(&mut self, completion: &TurnCompletion, out: &mut Vec<EventKind>) {
        let (ref info, .., retryable, capacity) = *completion;
        // Offered before `TurnEnded`, so the daemon knows of the plan by the
        // time anyone hears the turn ended (a waiting client reads it then);
        // the daemon publishes it after the turn's end, for older clients.
        let offer = match info.status {
            TurnStatus::Completed => self.proposal_offer(),
            _ => None,
        };
        let outcome = match info.status {
            TurnStatus::Completed => TurnOutcome::Completed,
            TurnStatus::Interrupted => TurnOutcome::Interrupted,
            TurnStatus::Failed => {
                warn_failed_completion(completion);
                let message = match &info.error {
                    Some(error) => error.display(),
                    None if capacity => CAPACITY_TEXT.to_owned(),
                    None => "turn failed".to_owned(),
                };
                // A usage or rate limit says so the way Claude's rejected
                // limit does, before the turn ends, with when it resets.
                if let Some(code) = info
                    .error
                    .as_ref()
                    .and_then(crate::protocol::requests::TurnError::info_name)
                    && matches!(code, "usageLimitExceeded" | "rateLimitExceeded")
                {
                    // A full window names itself and its reset; without one, a
                    // rate limit has no window to name.
                    let exhausted = self
                        .rate_limits
                        .as_ref()
                        .and_then(|windows| windows.exhausted());
                    let kind = if code == "rateLimitExceeded" && exhausted.is_none() {
                        UsageLimitKind::Rate
                    } else {
                        UsageLimitKind::Account
                    };
                    let (window, resets_at) = exhausted.unwrap_or_else(|| match code {
                        "rateLimitExceeded" => ("rate_limit".into(), None),
                        _ => ("usage".into(), None),
                    });
                    out.push(EventKind::Notice {
                        notice: Notice {
                            severity: Severity::Error,
                            code: "rate_limited".into(),
                            message: message.clone(),
                            limit: Some(LimitNotice {
                                window,
                                percent: Some(100),
                                resets_at,
                                change: None,
                                kind: Some(kind),
                            }),
                            compaction: None,
                        },
                    });
                }
                TurnOutcome::Failed { message, retryable }
            }
            TurnStatus::InProgress | TurnStatus::Other => TurnOutcome::Failed {
                message: "turn ended with an unrecognized status".to_owned(),
                retryable: false,
            },
        };
        self.offer = offer;
        let owner = self
            .shared
            .lock()
            .turn
            .as_ref()
            .filter(|turn| turn.provenance != Provenance::System)
            .map(|turn| turn.fleet);
        if let Some(fleet) = owner {
            if capacity {
                self.capacity_ends.insert(fleet);
            }
            if self.take_history_identity(fleet, &info.id) {
                let mut state = self.shared.lock();
                state.history_started_turn = Some(fleet);
                state.record_history_closure(fleet);
                state.history_native_end = Some((fleet, info.id.clone()));
            } else {
                self.remember_provisional_end(fleet, &info.id);
            }
        }
        let interrupted = (info.status == TurnStatus::Interrupted).then_some(completion);
        self.end_active_turn(outcome, true, interrupted, out);
    }

    /// Remembers a proposed plan of the running plan-mode turn, from a
    /// completed agent message or `plan` item.
    fn note_proposal(&mut self, item: &ThreadItem) {
        if !self.shared.lock().turn.as_ref().is_some_and(|t| t.plan) {
            return;
        }
        match item {
            ThreadItem::AgentMessage { id, text, .. } if self.proposal.tagged.is_none() => {
                if let Some(plan) = fleet_core::plan::extract_proposed_plan(text) {
                    self.proposal.tagged = Some((self.norm.lookup(id), plan.to_owned()));
                }
            }
            ThreadItem::Plan { id, text } if !text.trim().is_empty() => {
                self.proposal.native = Some((self.norm.lookup(id), text.trim().to_owned()));
            }
            _ => {}
        }
    }

    /// The plan-mode turn completed: offers what it proposed, if anything,
    /// for the person to implement or refine (Canopy's plan approval).
    /// Nothing waits on it in Codex, so nothing is pending here: the daemon
    /// answers it. An interrupted or failed turn proposes nothing.
    fn proposal_offer(&mut self) -> Option<EventKind> {
        let (item, plan) = self.proposal.take()?;
        let turn = {
            let mut st = self.shared.lock();
            let turn = st.turn.as_ref().filter(|t| t.plan).map(|t| t.fleet)?;
            st.proposal_outstanding = true;
            turn
        };
        Some(EventKind::ApprovalRequested {
            request: ApprovalRequest {
                id: RequestId::new(),
                turn,
                item,
                subject: ApprovalSubject::Plan {
                    plan: fleet_core::plan::clamp(&plan),
                },
                options: fleet_core::plan::options(),
            },
        })
    }

    /// Ends the active turn (if any): cancels its approvals, settles open
    /// items when it did not complete normally, and emits exactly one
    /// `TurnEnded`.
    fn end_active_turn(
        &mut self,
        outcome: TurnOutcome,
        confirmed: bool,
        interrupted: Option<&TurnCompletion>,
        out: &mut Vec<EventKind>,
    ) {
        self.proposal = Proposal::default();
        let offer = self.offer.take();
        let shared = Arc::clone(&self.shared);
        let (active, pending, next, requested, steering) = {
            let mut st = shared.lock();
            let Some(mut t) = st.turn.take() else { return };
            let requested = interrupted.is_none_or(|(info, ..)| info.end_requested);
            st.interrupt_requested = false;
            st.start_item = None;
            let steering = std::mem::take(&mut st.pending_steers) != 0;
            st.unresolved_prompt_count = self.ended_prompts.len();
            if let Some(native) = t.codex.take() {
                st.complete_turn_history &= !self.ended_native.insert(native);
            }
            if !t.started {
                // Ended before the start was announced: announce it first.
                t.started = true;
                out.push(EventKind::TurnStarted {
                    turn: t.fleet,
                    provenance: t.provenance.clone(),
                });
                self.norm.begin_turn();
            }
            st.by_wire.clear();
            let pending: Vec<RequestId> = st.pending.drain().map(|(id, _)| id).collect();
            let next = if confirmed && !self.unassigned.is_empty() {
                self.take_system_start(&mut st)
            } else {
                None
            };
            (t, pending, next, requested, steering)
        };
        let turn = active.fleet;
        let last_item = std::mem::replace(&mut self.last_item, "none");
        if let Some((info, code, ..)) = interrupted.filter(|_| !requested) {
            let compacting = self
                .compaction_items
                .iter()
                .any(|((_, native, _), done)| native == &info.id && !*done);
            tracing::warn!(
                thread = %self.thread_id, native_turn = %info.id, fleet_turn = %turn,
                codex_error_info = code, last_item, steering, compacting,
                "Codex interrupted the turn without a request from Fleet."
            );
            // An item, not an event: the app drops notice events at the next turn.
            out.push(EventKind::ItemUpserted {
                item: Item {
                    id: ItemId::new(),
                    turn: Some(turn),
                    body: ItemBody::Notice(Notice {
                        severity: Severity::Warning,
                        code: "codex_turn_interrupted".into(),
                        message: "Codex ended the turn without a request from Fleet.".into(),
                        limit: None,
                        compaction: None,
                    }),
                    native_id: None,
                    parent: None,
                    order: None,
                    created_at: None,
                    source: None,
                    hosted_message_id: None,
                },
            });
        }
        self.item_owners.clear();
        for request in pending {
            out.push(EventKind::ApprovalResolved {
                request,
                decision: Decision::Cancelled,
            });
        }
        if outcome != TurnOutcome::Completed {
            self.norm.settle_open_items(Some(turn), out);
        }
        let usage = self.norm.finish_turn();
        if !confirmed {
            self.local_ends.push(turn);
        }
        // A completed turn's proposal, right before its end (after a late
        // `TurnStarted`, if the start was not announced yet).
        out.extend(offer);
        out.push(EventKind::TurnEnded {
            turn,
            outcome,
            usage,
        });
        if let Some((native, fleet)) = next {
            self.start_system_output(&native, fleet, out);
        }
    }

    /// The interrupt watchdog fired: end the turn ourselves.
    pub(crate) fn force_end_turn(&mut self, out: &mut Vec<EventKind>) {
        let active = self.shared.lock().turn.as_ref().map(|turn| {
            (
                turn.fleet,
                turn.codex.clone(),
                turn.provenance == Provenance::System,
            )
        });
        if let Some((fleet, native, system)) = active {
            if system {
                self.ended_system = native.map(|native| (fleet, native));
            } else {
                self.ended_prompts.insert(fleet, native);
            }
        }
        self.end_active_turn(TurnOutcome::Interrupted, false, None, out);
    }

    /// The connection / thread is gone. `clean` = we shut it down on purpose.
    pub(crate) fn session_lost(
        &mut self,
        reason: &str,
        clean: bool,
        confirmed: bool,
        out: &mut Vec<EventKind>,
    ) {
        let outcome = if clean {
            TurnOutcome::Interrupted
        } else {
            TurnOutcome::Failed {
                message: reason.to_owned(),
                retryable: true,
            }
        };
        self.unassigned.clear();
        self.end_active_turn(outcome, confirmed, None, out);
        self.shared.lock().closed = true;
    }

    // ------------------------------------------------------------------
    // handle → actor commands
    // ------------------------------------------------------------------

    /// An agent message that asks questions while the turn goes on
    /// (`delivery: "async"`): asked once per message, as an async
    /// `ApprovalSubject::Questions` on the message's item. Nothing is pending
    /// here: the daemon sends the answer as an ordinary message.
    fn ask_async(&mut self, turn: Option<TurnId>, item: &ThreadItem, out: &mut Vec<EventKind>) {
        let ThreadItem::AgentMessage {
            id,
            delivery: Some(delivery),
            questions: Some(questions),
            ..
        } = item
        else {
            return;
        };
        if delivery != "async" || questions.is_empty() || self.asked.contains(id) {
            return;
        }
        let Some(turn) = turn else {
            return;
        };
        if self.asked.len() == ASKED_MEMORY {
            self.asked.pop_front();
        }
        self.asked.push_back(id.clone());
        out.push(EventKind::ApprovalRequested {
            request: ApprovalRequest {
                id: RequestId::new(),
                turn,
                item: self.norm.lookup(id),
                subject: ApprovalSubject::Questions {
                    delivery: QuestionDelivery::Async,
                    questions: async_questions(questions),
                },
                options: Vec::new(),
            },
        });
    }

    /// Ends the transcript record of a `requestUserInput` with the answer
    /// (secrets hidden), or as not answered.
    fn finish_user_input(
        &mut self,
        codex_item: &str,
        decision: &Decision,
        out: &mut Vec<EventKind>,
    ) {
        let Some(questions) = self.user_inputs.remove(codex_item) else {
            return;
        };
        let (status, output) = match decision {
            Decision::Answers { answers } => (
                ToolStatus::Completed,
                question::render_answers(&questions, answers, false),
            ),
            _ => (
                ToolStatus::Failed,
                "Not answered: the request was withdrawn".to_owned(),
            ),
        };
        let turn = self.turn();
        self.norm
            .finish_tool(turn, codex_item, status, Some(output), out);
    }

    /// The handle revoked approvals (interrupt / close).
    pub(crate) fn approvals_revoked(
        &mut self,
        revoked: &[(RequestId, String)],
        out: &mut Vec<EventKind>,
    ) {
        let turn = self.turn();
        for (request, codex_item) in revoked {
            self.finish_user_input(codex_item, &Decision::Cancelled, out);
            if !codex_item.is_empty() {
                self.norm.approval_answered(turn, codex_item, false, out);
            }
            out.push(EventKind::ApprovalResolved {
                request: *request,
                decision: Decision::Cancelled,
            });
        }
    }

    /// The handle answered an approval.
    pub(crate) fn approval_answered(
        &mut self,
        request: RequestId,
        decision: Decision,
        codex_item: &str,
        allowed: Option<bool>,
        out: &mut Vec<EventKind>,
    ) {
        if let (Some(allowed), false) = (allowed, codex_item.is_empty()) {
            let turn = self.turn();
            self.norm.approval_answered(turn, codex_item, allowed, out);
        }
        self.finish_user_input(codex_item, &decision, out);
        out.push(EventKind::ApprovalResolved { request, decision });
    }

    // ------------------------------------------------------------------
    // server requests
    // ------------------------------------------------------------------

    fn request_resolved(&mut self, wire: &WireId, out: &mut Vec<EventKind>) {
        let (request, codex_item) = {
            let mut st = self.shared.lock();
            let Some(request) = st.by_wire.remove(wire) else {
                return;
            };
            let codex_item = st.pending.remove(&request).map(|p| p.codex_item);
            (request, codex_item)
        };
        if let Some(codex_item) = codex_item {
            self.finish_user_input(&codex_item, &Decision::Cancelled, out);
        }
        // Codex settled it without us (turn aborted / ended).
        out.push(EventKind::ApprovalResolved {
            request,
            decision: Decision::Cancelled,
        });
    }

    pub(crate) fn on_server_request(
        &mut self,
        wire: WireId,
        method: &str,
        params: Option<&RawValue>,
        out: &mut Vec<EventKind>,
        actions: &mut Vec<Action>,
    ) {
        let text = params.map_or("null", |p| p.get());
        let request = match ServerRequest::decode(method, text) {
            Ok(r) => r,
            Err(err) => {
                actions.push(Action::Reply {
                    wire,
                    result: Err(RpcError {
                        code: -32602,
                        message: format!("invalid params for {method}: {err}"),
                        data: None,
                    }),
                });
                return;
            }
        };
        match request {
            ServerRequest::CommandApproval(c) => {
                let command = c.command.clone().unwrap_or_default();
                let network = c
                    .network_approval_context
                    .as_ref()
                    .map(NetworkApprovalContext::describe);
                let stdin = c.kind.as_deref() == Some("writeStdin");
                // What is being granted must be readable from the title alone:
                // a network approval names the destination, a stdin approval
                // says it is input to a running process.
                let (name, tool_kind, title) = match (&network, stdin) {
                    (Some(net), _) if command.is_empty() => {
                        ("network", ToolKind::Fetch, format!("network access: {net}"))
                    }
                    (Some(net), _) => (
                        "network",
                        ToolKind::Fetch,
                        format!("network access: {net} (for `{command}`)"),
                    ),
                    (None, true) => (
                        "shell_stdin",
                        ToolKind::Execute,
                        format!("write to stdin of: {command}"),
                    ),
                    (None, false) => ("shell", ToolKind::Execute, command.clone()),
                };
                let subject = ApprovalSubject::Tool {
                    name: name.into(),
                    tool_kind,
                    title,
                    input: json!({
                        "command": c.command,
                        "environmentId": c.environment_id.filter(|id| id != "local"),
                        "additionalPermissions": c.additional_permissions,
                        "cwd": c.cwd,
                        "reason": c.reason,
                        "kind": c.kind.as_deref().unwrap_or("command"),
                        "networkApprovalContext": c.network_approval_context.as_ref().map(|n| {
                            json!({ "host": n.host, "protocol": n.protocol })
                        }),
                    }),
                };
                self.approval(
                    wire,
                    method,
                    ApprovalKind::Command,
                    subject,
                    c.item_id,
                    out,
                    actions,
                );
            }
            ServerRequest::FileChangeApproval(f) => {
                let (mut title, mut input) = match self.norm.tool_call(&f.item_id) {
                    Some(call) => (call.title.clone(), call.input.clone()),
                    None => (
                        f.reason
                            .clone()
                            .unwrap_or_else(|| "apply file changes".to_owned()),
                        json!({"! Not shown": true, "changes": "Codex did not send the changes"}),
                    ),
                };
                // The approval may cover more than the one patch (`grantRoot`
                // is a directory subtree): never hide that behind the tool
                // call's own title and input.
                if let Some(root) = f.grant_root.as_deref().filter(|r| !r.is_empty()) {
                    title = format!("{title} (grants write access under {root})");
                }
                if let Value::Object(map) = &mut input {
                    map.insert("grantRoot".to_owned(), json!(f.grant_root));
                    map.insert("reason".to_owned(), json!(f.reason));
                } else {
                    input = json!({ "reason": f.reason, "grantRoot": f.grant_root });
                }
                let subject = ApprovalSubject::Tool {
                    name: "apply_patch".into(),
                    tool_kind: ToolKind::Edit,
                    title,
                    input,
                };
                self.approval(
                    wire,
                    method,
                    ApprovalKind::FileChange,
                    subject,
                    f.item_id,
                    out,
                    actions,
                );
            }
            ServerRequest::PermissionsApproval(p) => {
                let subject = ApprovalSubject::Tool {
                    name: "request_permissions".into(),
                    tool_kind: ToolKind::Other,
                    title: p
                        .reason
                        .clone()
                        .unwrap_or_else(|| "additional permissions".to_owned()),
                    input: json!({"permissions":p.permissions, "cwd":p.cwd,
                        "environmentId":p.environment_id, "reason":p.reason}),
                };
                let kind = ApprovalKind::Permissions {
                    requested: p.permissions,
                };
                self.approval(wire, method, kind, subject, p.item_id, out, actions);
            }
            ServerRequest::UserInput(u) => {
                let questions = user_input_questions(&u.questions);
                // Codex has no item for the question: record one, so the
                // transcript keeps what was asked and what was answered.
                let codex_item = format!("{USER_INPUT_ITEM}{}", u.item_id);
                if let Some(turn) = self.turn_for_output(out) {
                    let call = ToolCall {
                        name: USER_INPUT_TOOL.into(),
                        kind: ToolKind::Other,
                        title: questions
                            .first()
                            .map(|q| q.prompt.clone())
                            .unwrap_or_default(),
                        input: json!({ "questions": question::render_questions(&questions) }),
                        status: ToolStatus::AwaitingApproval,
                        output: None,
                        output_blob: None,
                    };
                    self.norm.record_tool(Some(turn), &codex_item, call, out);
                    self.user_inputs
                        .insert(codex_item.clone(), questions.clone().into());
                }
                let subject = ApprovalSubject::Questions {
                    delivery: QuestionDelivery::Blocking,
                    questions: questions.clone(),
                };
                let kind = ApprovalKind::UserInput { questions };
                self.approval(wire, method, kind, subject, codex_item, out, actions);
            }
            ServerRequest::McpElicitation(e) if e.is_tool_call_approval() => {
                let item = e
                    .meta
                    .as_ref()
                    .and_then(|m| m.get("codex_mcp_tool_call_id"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let meta = e.meta.unwrap_or_default();
                let prefix = format!("mcp__{}__", e.server_name);
                let call = self.norm.tool_call(&item);
                let (tool, args) = match call.filter(|call| call.name.starts_with(&prefix)) {
                    Some(call) => (Some(&call.name[prefix.len()..]), &call.input),
                    None => (meta["tool_name"].as_str(), &Value::Null),
                };
                let sources = [args, &meta["tool_params"], &meta["tool_params_display"]];
                let arguments = sources.into_iter().find(|arg| !arg.is_null());
                let mut input = json!({"messageFromAgent":e.message, "server":e.server_name,
                    "tool":tool,
                    "arguments":arguments.unwrap_or(&json!("Codex did not send the arguments"))});
                if arguments.is_none() {
                    input["! Not shown"] = json!(true);
                }
                // The linked call and the request can disagree: show both.
                let raw = ["tool_params", "tool_params_display"][usize::from(sources[1].is_null())];
                for (key, sent) in [("tool", "tool_name"), ("arguments", raw)] {
                    if !meta[sent].is_null() && meta[sent] != input[key] {
                        input[format!("{key}InRequest")] = meta[sent].clone();
                    }
                }
                let title = Some(e.message).filter(|text| !text.trim().is_empty());
                let subject = ApprovalSubject::Tool {
                    name: format!("mcp__{}", e.server_name).into(),
                    tool_kind: ToolKind::Other,
                    input,
                    title: title.unwrap_or_else(|| "MCP tool call".to_owned()),
                };
                self.approval(
                    wire,
                    method,
                    ApprovalKind::McpToolCall,
                    subject,
                    item,
                    out,
                    actions,
                );
            }
            ServerRequest::McpElicitation(e) => {
                // We cannot render arbitrary forms: decline, and say so.
                out.push(notice(
                    Severity::Warning,
                    "mcp_elicitation_declined",
                    format!("declined an MCP form request from `{}`", e.server_name),
                ));
                actions.push(Action::Reply {
                    wire,
                    result: Ok(json!({ "action": "decline" })),
                });
            }
            ServerRequest::LegacyExecApproval(a) => {
                let command = a.command.join(" ");
                let subject = ApprovalSubject::Tool {
                    name: "shell".into(),
                    tool_kind: ToolKind::Execute,
                    title: command.clone(),
                    input: json!({ "command": command, "cwd": a.cwd, "reason": a.reason }),
                };
                self.approval(
                    wire,
                    method,
                    ApprovalKind::LegacyExec,
                    subject,
                    a.call_id,
                    out,
                    actions,
                );
            }
            ServerRequest::LegacyPatchApproval(a) => {
                let mut changes = Vec::new();
                for (path, kind) in &a.file_changes {
                    let diff = kind.get("unified_diff").unwrap_or(&kind["content"]);
                    let diff = diff.as_str().unwrap_or_default();
                    changes.push(crate::normalize::change_input(path, kind, diff));
                }
                let subject = ApprovalSubject::Tool {
                    name: "apply_patch".into(),
                    tool_kind: ToolKind::Edit,
                    title: a.reason.clone().unwrap_or_else(|| "apply patch".to_owned()),
                    input: json!({"reason": a.reason, "grantRoot": a.grant_root, "changes":changes}),
                };
                self.approval(
                    wire,
                    method,
                    ApprovalKind::LegacyPatch,
                    subject,
                    a.call_id,
                    out,
                    actions,
                );
            }
            ServerRequest::DynamicToolCall(call) => {
                if self.tools_enabled && self.norm.is_fleet_tool(&call.tool) {
                    let ctx = ToolCallCtx {
                        turn: self.turn_for_output(out),
                        item: self.norm.lookup(&call.call_id),
                        native_call_id: (!call.call_id.is_empty())
                            .then(|| CompactString::new(&call.call_id)),
                    };
                    actions.push(Action::CallTool { wire, call, ctx });
                } else {
                    self.tool_unavailable(wire, &call, out, actions);
                }
            }
            ServerRequest::Unsupported { method } => {
                actions.push(Action::Reply {
                    wire,
                    result: fail_closed_reply(&method),
                });
            }
        }
    }

    /// Answers a dynamic tool call nobody can serve and tells the user, once
    /// per tool: the model reports the failure in its own words (or works
    /// around it), and the transcript should say what actually happened.
    ///
    /// Codex keeps offering the dynamic tools a thread was started with, so
    /// this is reached by a resumed thread whose session has no tool host, or
    /// whose tool has since left fleet's set.
    fn tool_unavailable(
        &mut self,
        wire: WireId,
        call: &DynamicToolCall,
        out: &mut Vec<EventKind>,
        actions: &mut Vec<Action>,
    ) {
        let tool = &call.tool;
        let message = if self.tools_enabled {
            format!(
                "fleet tool `{tool}` is not available in this session (fleet no longer offers \
                 it to a thread that was started with it)"
            )
        } else {
            format!(
                "fleet tool `{tool}` is not available in this session (resumed thread without \
                 a tool host)"
            )
        };
        actions.push(Action::Reply {
            wire,
            result: Ok(dynamic_tool_failure(&message)),
        });
        if self.warned.insert(format!("tool:{tool}")) {
            out.push(notice(Severity::Warning, "tool_unavailable", message));
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal helper threading request context"
    )]
    fn approval(
        &mut self,
        wire: WireId,
        method: &str,
        kind: ApprovalKind,
        mut subject: ApprovalSubject,
        codex_item: String,
        out: &mut Vec<EventKind>,
        actions: &mut Vec<Action>,
    ) {
        let Some(turn) = self.turn_for_output(out) else {
            out.push(notice(
                Severity::Warning,
                "approval_without_turn",
                format!("{method} arrived with no active turn; answered fail-closed"),
            ));
            actions.push(Action::Reply {
                wire,
                result: fail_closed_reply(method),
            });
            return;
        };
        let request = RequestId::new();
        let item = self.norm.lookup(&codex_item);
        let mut options = kind.options();
        if let ApprovalSubject::Tool {
            input, title, name, ..
        } = &mut subject
        {
            if title.len() > 1024 {
                title.truncate(title.floor_char_boundary(1021));
                title.push('…');
            }
            let envelope = json!([request, turn, item, name, title, options]);
            if let Some(cut) = crate::normalize::fit(input, envelope.to_string().len()) {
                options.retain_mut(|opt| match opt.id.as_str() {
                    "deny" => true,
                    "allow_session" => !cut && session_grant(&kind, input, opt).is_some(),
                    _ => input["! Not shown"]["commandBytes"].is_null(),
                });
            } else {
                *name = "approval".into();
                "Requested rights too large to show".clone_into(title);
                options.retain(|opt| opt.id == "deny");
            }
        }
        if !codex_item.is_empty() {
            self.norm.awaiting_approval(Some(turn), &codex_item, out);
        }
        {
            let mut st = self.shared.lock();
            st.by_wire.insert(wire.clone(), request);
            st.pending.insert(
                request,
                Pending {
                    wire,
                    kind,
                    codex_item,
                    options: options.clone(),
                    answering: false,
                },
            );
        }
        out.push(EventKind::ApprovalRequested {
            request: ApprovalRequest {
                id: request,
                turn,
                item,
                subject,
                options,
            },
        });
    }
}

// Codex 0.164.0 and 0.177.1: session keys differ by action.
fn session_grant(kind: &ApprovalKind, input: &mut Value, opt: &mut ApprovalOption) -> Option<()> {
    let network = &input["networkApprovalContext"];
    let present = |text: &&str| !text.trim().is_empty();
    let scope = match kind {
        ApprovalKind::Command if !network.is_null() => {
            let host = network["host"].as_str().filter(present)?;
            opt.label = format!("For this session: allow {host} for any command").into();
            "Codex does not ask again for this host, for any command."
        }
        ApprovalKind::Command if input["kind"] == "command" => {
            input["command"].as_str().filter(present)?;
            let cwd = input["cwd"].as_str().filter(present)?;
            let rights = &input["additionalPermissions"];
            let net = rights["network"]["enabled"] == true;
            let extra = match (net, !rights["fileSystem"].is_null()) {
                (true, true) => " with network and file access",
                (true, false) => " with network access",
                (false, true) => " with extra file access",
                _ => "",
            };
            opt.label = format!("For this session: allow this command in {cwd}{extra}").into();
            "Codex does not ask again for this command in this folder with the same rights. Codex decides what counts as the same command."
        }
        ApprovalKind::FileChange if input["grantRoot"].is_null() => {
            let files = input["changes"].as_array()?;
            files.first()?;
            for file in files {
                file["path"].as_str().filter(present)?;
            }
            opt.label = "For this session: allow any later edit of these files".into();
            "Codex does not ask again for any later edit of these files."
        }
        ApprovalKind::Permissions { .. } => {
            opt.label = "For this session: allow these permissions".into();
            "Keep these permissions until the session ends"
        }
        _ => return None,
    };
    let breaks = |ch: char| ch != ' ' && fleet_core::source::clean_label(&ch.to_string()).is_none();
    (opt.label.chars().count() <= 120 && !opt.label.contains(breaks)).then_some(())?;
    input["forThisSession"] = json!(scope);
    Some(())
}

/// Flips `started` and returns what to announce, if not yet announced.
fn mark_started(st: &mut SharedState) -> Option<(TurnId, Provenance)> {
    let t = st.turn.as_mut()?;
    if t.started {
        return None;
    }
    t.started = true;
    Some((t.fleet, t.provenance.clone()))
}

fn recorded_item(method: &str, events: &[EventKind]) -> bool {
    matches!(
        method,
        notification::ITEM_STARTED
            | notification::ITEM_COMPLETED
            | notification::TURN_PLAN_UPDATED
            | notification::FILE_CHANGE_PATCH_UPDATED
    ) && events.iter().any(|event| {
        matches!(event, EventKind::ItemUpserted { item }
            if !matches!(item.body, ItemBody::Notice(_)))
    })
}

pub(crate) fn notice(severity: Severity, code: &str, message: String) -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity,
            code: code.into(),
            message,
            limit: None,
            compaction: None,
        },
    }
}

#[cfg(test)]
mod tests;
