//! ACP sessions: the [`AcpSession`] handle and the actor behind it.
//!
//! Each session is one tokio task (the actor) that consumes a bounded inbox
//! carrying, in arrival order, the agent's `session/update`s and permission
//! requests, the completion of `session/prompt` calls, and commands from the
//! handle. A single ordered inbox is what makes "exactly one `TurnEnded`,
//! after every update of the turn" a structural property. For steering, the
//! SDK enqueues each reply after preceding updates and before dispatching
//! later ones. The actor admits steers and settles those replies in inbox order.
//!
//! # Handle contract
//!
//! [`HarnessSession`] methods are bounded by [`HANDLE_CALL_BUDGET`] and are
//! cancel-safe. The handle reserves inbox capacity before committing a prompt
//! or interrupt synchronously. Steering waits for the actor's decision.
//! Compaction waits for writer acceptance, not for the agent's response.
//! Protocol round trips (mode and model changes, `session/close`) run in
//! spawned tasks or in the actor; their outcome is reported through the sink.
//!
//! # Opening
//!
//! A resumed session's id is known up front, and `session/load` replays the
//! whole history as `session/update`s *before* it answers. The actor is
//! therefore running and draining its inbox before the load request is sent.
//! A new session (or a fork) has no id until the response, so its early
//! updates are staged by the router and handed to the actor at registration.
//! The events `open` produces (native ref, capabilities, notices) are sent
//! through the actor, which is the only emitter: `Exited` is always last.
//!
//! A restored session that had a prompt is first looked up in `session/list`
//! (`session/load` of an unknown id can succeed with an empty session). On a
//! `require_model` agent the model and effort the session names are applied
//! and confirmed before every prompt, by the agent's replies (see
//! `AcpSession::confirm`); any other agent gets them at open, with a warning
//! when they do not take.
//!
//! # Permission mode mapping
//!
//! If the agent exposes session modes (or a `mode`-category config option),
//! [`PermissionMode`] maps onto a mode id by normalized name (lower-case,
//! `-`/`_`/space removed), first match in this order, unless the agent config
//! overrides it:
//!
//! | `PermissionMode` | ACP mode ids tried |
//! |---|---|
//! | `Ask` | `default`, `ask`, `manual`, `agent`, `onrequest` |
//! | `AcceptEdits` | `acceptEdits`, `autoEdit`, `workspaceWrite`, `auto` |
//! | `Plan` | `plan`, `readOnly` |
//! | `FullAccess` | `bypassPermissions`, `fullAccess`, `agentFullAccess`, `yolo`, `dangerFullAccess`, `bypass` |
//!
//! The chosen mode is always reconciled at open, on resume too. A mode that
//! restricts the agent (anything but `FullAccess`) that cannot be enforced
//! fails `open()`: no session modes to set, no matching mode, or the
//! `session/set_mode` call failing. `Ask` on an agent that exposes no modes is
//! accepted (it asks through `session/request_permission`), as is `Ask` when
//! no mode matches and the agent is not already in a more permissive named
//! mode. An unreachable `FullAccess` only warns (the agent keeps asking). A
//! session not created in `FullAccess` refuses to switch to it later.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    self as acp, CancelNotification, CloseSessionRequest, EnvVariable, ForkSessionRequest,
    LoadSessionRequest, McpServer, McpServerHttp, McpServerStdio, NewSessionRequest,
    PermissionOptionKind, PromptRequest, RequestPermissionOutcome, RequestPermissionRequest,
    RequestPermissionResponse, ResumeSessionRequest, SelectedPermissionOutcome, SessionConfigKind,
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOptions, SessionUpdate,
    SetSessionConfigOptionRequest, SetSessionModeRequest,
};
use agent_client_protocol::{ErrorCode, PreparedRequest, RawJsonRpcId, RequestCancellation, V1};
use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::acp_lifecycle::{BINDING_CONFLICT, Namespace, NativeKey};
use fleet_core::capabilities::SelectChoice;
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, CompactTrigger, Compaction, ContentBlock,
    Decision, DecisionEffect, EventKind, Item, ItemBody, Notice, Provenance, Role, Severity,
    TurnInput, TurnOutcome, Usage,
};
use fleet_core::handoff::HeldSettings;
use fleet_core::model::{NativeRef, PermissionMode};
use fleet_core::question::QuestionDelivery;
use fleet_core::{ItemId, OperationId, RequestId, TurnId};
use fleet_harness::acp::{AcpExit, AcpFailure, AcpWork, SESSION_UNLISTED};
use fleet_harness::attachments::{self, InlineImage};
use fleet_harness::sink::{HarnessEvent, ModelChoiceFence, ModelReportOrigin};
use fleet_harness::spi::{OpenCheck, StartVerdict, check_admission};

use crate::lifecycle::{
    BoundJournal, Claim, DispatchProof, ForkClaim, Lifecycle, STORE_TIMEOUT, Settlement,
    SettlementOutcome,
};
use fleet_harness::tools::{FLEET_MCP_SERVER_NAME, McpTransport};
use fleet_harness::{
    AuthorityEpoch, ChosenSettings, CloseMode, EventSink, HANDLE_CALL_BUDGET, HarnessError,
    HarnessSession, LaunchCancellation, ModeEditId, ResumeMode, SessionSpec, SettingNow,
    StartupEffortCheck, TurnModelEvent, TurnModelHook,
};
use futures::future::{BoxFuture, OptionFuture};
use parking_lot::Mutex;
use serde::Deserialize as _;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::agents::{ANTIGRAVITY_ID, AcpAgentConfig};
use crate::connection::{AgentCaps, CancelTicket, Connection, Cx, FenceTicket, Lost, PromptTicket};
use crate::driver::{OpenStep, capabilities_for};
use crate::guard::{ProcessPrompts, PromptGuard, PromptKey, PromptSettlement};
use crate::pool::Slot;
use crate::question_form::{FormAnswers, FormError};
use crate::router::{
    Charge, CloseReservation, FormCharge, FormReply, HeldRequests, Inbound, NewGuard,
    PermissionRefusal, PermissionRequest, PermissionResponder, RefusalWatch, Refused, RoutedForm,
    SESSION_INBOX, StallAction,
};
use crate::translate::{
    ApprovalTool, MAX_LABEL_BYTES, Normalizer, Output, commands_report, outcome_for,
    truncate_inline, unknown, usage_of,
};
use fleet_core::commands::CommandReport;

/// How long an out-of-turn message may sit idle before it is finalized.
const OUT_OF_TURN_IDLE_FLUSH: Duration = Duration::from_millis(300);

/// Longest a handle method waits for room in the session's command queue
/// (kept under the daemon's call budget, so the error is ours, not a drop).
const ENQUEUE_BUDGET: Duration = HANDLE_CALL_BUDGET.saturating_sub(Duration::from_secs(1));

const MAX_PERMISSION_REQUESTS_PER_TURN: usize = 32;

/// Most permission requests open at once in one session, and most bytes of
/// their approval events together. A request over either is refused to the
/// agent with an error; an open one is never dropped for it.
const MAX_OPEN_PERMISSIONS: usize = 32;
const MAX_OPEN_PERMISSION_BYTES: usize = 1024 * 1024;
const MAX_PROMPTS_PER_TURN: u64 = 8;

/// Most prompts awaiting the agent's response for an input's proof.
const MAX_AWAITING_RESPONSE: usize = 64;

/// Bound on applying and confirming a guarded session's model and effort
/// before a prompt, the wait for the config lock included, from the start of
/// `start_turn` (the handle budget of 5 s less 1 s). A reply that does not
/// come in time refuses the prompt.
pub(crate) const CONFIRM_BUDGET: Duration = ENQUEUE_BUDGET;

/// Timeouts and switches for sessions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Tuning {
    /// Bound on `session/new`, `session/load` and `session/resume`.
    pub(crate) new_session_timeout: Duration,
    pub(crate) compact_timeout: Duration,
    /// How long a turn may linger after `session/cancel` before fleet ends it
    /// itself as `Interrupted`.
    pub(crate) cancel_grace: Duration,
    /// Bound on `session/close`.
    pub(crate) close_timeout: Duration,
    /// Emit `session/load` replay as transcript items (default: suppress,
    /// because the daemon already holds that history).
    pub(crate) emit_replay: bool,
}

/// Commands from the handle (and spawned tasks) to the actor.
pub(crate) enum Cmd {
    #[cfg(test)]
    ApprovalTrace {
        observe: Box<permission_tests::TraceObservation>,
        release: Option<oneshot::Receiver<()>>,
    },
    /// A turn the handle reserved and whose prompt it sends right
    /// after queueing this, so the actor begins the turn before anything the
    /// agent answers.
    StartTurn {
        turn: TurnId,
        /// The user item's id (the daemon's echo id) and its blocks.
        content: (Option<ItemId>, Vec<ContentBlock>),
        echo: String,
        attribution: (Option<CompactString>, Option<CompactString>),
        model_notice: Option<Box<Notice>>,
    },
    Steer {
        first_sequence: u64,
        prompt: Vec<acp::ContentBlock>,
        /// The user item's id (the daemon's echo id) and its blocks.
        content: (Option<ItemId>, Vec<ContentBlock>),
        echo: String,
        epoch: Option<AuthorityEpoch>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    },
    SteerReceipt {
        settlement: PromptSettlement,
        turn: TurnId,
        content: (Option<ItemId>, Vec<ContentBlock>),
        outcome: Result<(), HarnessError>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    },
    Compact {
        check: CheckedPrompt,
        prompt: Vec<acp::ContentBlock>,
        deadline: oneshot::Receiver<Instant>,
    },
    Interrupted {
        first_sequence: u64,
        deadline: Instant,
    },
    Respond {
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
        answer: ApprovalAnswer,
        withdrawal: ApprovalWithdrawal,
    },
    /// The events `open` produced; the actor emits them so that it stays the
    /// only emitter (`Exited` last).
    Init(Vec<HarnessEvent>),
    SelectOffer(bool),
    SelectBarrier(oneshot::Sender<()>),
    /// A mode/model change finished.
    SettingApplied(Setting),
    Close(CloseMode),
    /// `open` failed after the actor started: wind down silently.
    Abort {
        /// Also `session/close` the session (it was created by this open).
        close_remote: bool,
        reply: oneshot::Sender<()>,
    },
}

/// The outcome of a mode or model change.
pub(crate) enum Setting {
    Mode {
        mode: PermissionMode,
        id: String,
        result: Result<(), HarnessError>,
        /// The mode edit waiting for this outcome (`set_permission_mode`).
        reply: Option<oneshot::Sender<Result<(), HarnessError>>>,
        /// The edit's id in `TurnState::mode_edits` and the generation it was
        /// sent at: a completion that is not of the newest edit is dropped.
        edit: (u64, u64),
    },
    /// A model or effort change. With `done`, the caller waits for the
    /// reply, which the actor applies to the cache first (in wire order with
    /// the agent's updates).
    Named {
        what: Named,
        result: Result<Vec<SessionConfigOption>, HarnessError>,
        done: Option<oneshot::Sender<Result<Vec<SessionConfigOption>, HarnessError>>>,
        /// A guarded request's place in the process's fence, released once
        /// the actor applied the reply (or the message is dropped).
        ticket: Option<FenceTicket>,
    },
}

struct PendingApproval {
    responder: PermissionResponder,
    options: Vec<(CompactString, DecisionEffect)>,
    tool: ApprovalTool,
    prompt: Option<PromptKey>,
    /// Size of its approval event, counted against the session's cap.
    wire_bytes: usize,
}

/// The one store of a session's open approvals: permission requests (capped
/// by [`MAX_OPEN_PERMISSIONS`] and [`MAX_OPEN_PERMISSION_BYTES`]) and
/// question forms (capped by [`MAX_OPEN_FORMS`] and the router's form byte
/// budget). One lock covers both; every answer goes through
/// `Shared::answer_approval`, and every teardown cancels both
/// (`cancel_all`).
#[derive(Default)]
struct PendingApprovals {
    requests: HashMap<RequestId, PendingApproval>,
    bytes: usize,
    forms: HashMap<RequestId, PendingForm>,
}

/// The store, shared with each form's cancellation watcher.
type OpenRequests = Arc<Mutex<PendingApprovals>>;

pub(crate) enum ApprovalWithdrawal {
    Fleet(Arc<AtomicBool>),
    Sdk(RequestCancellation),
}

impl ApprovalWithdrawal {
    fn withdrawn(&self) -> bool {
        match self {
            Self::Fleet(withdrawn) => withdrawn.load(Ordering::Acquire),
            Self::Sdk(cancellation) => cancellation.is_cancelled(),
        }
    }
}

impl PendingApprovals {
    fn withdrawal_for_answer(&self, request: &RequestId) -> Option<ApprovalWithdrawal> {
        if let Some(approval) = self.requests.get(request) {
            return Some(match &approval.responder {
                PermissionResponder::Fleet(reply) => {
                    ApprovalWithdrawal::Fleet(Arc::clone(&reply.withdrawn))
                }
                #[cfg(test)]
                PermissionResponder::Sdk(reply) => ApprovalWithdrawal::Sdk(reply.cancellation()),
            });
        }
        self.forms
            .get(request)
            .filter(|form| !form.responder.cancellation.is_cancelled())
            .map(|form| ApprovalWithdrawal::Sdk(form.responder.cancellation.clone()))
    }

    /// Cancels every open request and returns the generic resolutions. A form
    /// the peer already cancelled uses its reserved notice slot instead.
    fn cancel_all(&mut self) -> Vec<ApprovalResolution> {
        let (forms, requests) = self.take_all();
        let forms = forms.into_iter().filter_map(|(request, form)| {
            let peer_cancelled = form.responder.cancellation.is_cancelled();
            form.cancel(peer_cancelled.then_some(request));
            (!peer_cancelled).then(|| ApprovalResolution::cancelled(request, None))
        });
        let requests = requests.into_iter().map(|(request, pending)| {
            cancel_permission(pending.responder);
            ApprovalResolution::cancelled(request, Some(pending.tool))
        });
        forms.chain(requests).collect()
    }

    /// Empties the store, forms first.
    #[expect(clippy::type_complexity, reason = "the two kinds the store holds")]
    fn take_all(
        &mut self,
    ) -> (
        Vec<(RequestId, PendingForm)>,
        Vec<(RequestId, PendingApproval)>,
    ) {
        self.bytes = 0;
        (
            self.forms.drain().collect(),
            self.requests.drain().collect(),
        )
    }

    fn accepts(&self, approval: &PendingApproval) -> bool {
        self.requests.len() < MAX_OPEN_PERMISSIONS
            && approval.wire_bytes <= MAX_OPEN_PERMISSION_BYTES - self.bytes
    }

    fn insert(&mut self, request: RequestId, approval: PendingApproval) {
        self.bytes += approval.wire_bytes;
        if let Some(old) = self.requests.insert(request, approval) {
            self.bytes -= old.wire_bytes;
        }
    }

    fn remove(&mut self, request: &RequestId) -> Option<PendingApproval> {
        let approval = self.requests.remove(request)?;
        self.bytes -= approval.wire_bytes;
        Some(approval)
    }

    fn is_empty(&self) -> bool {
        self.requests.is_empty() && self.forms.is_empty()
    }
}

pub(crate) const MAX_OPEN_FORMS: usize = 8;

#[cfg(test)]
pub(crate) fn store_permission_for_test(responder: PermissionResponder) -> impl FnOnce() -> bool {
    let mut store = PendingApprovals::default();
    let request = RequestId::new();
    let tool = Normalizer::default().permission_requested(
        acp::ToolCallUpdate::new("synthetic-tool", acp::ToolCallUpdateFields::new()),
        None,
        &mut Output::default(),
    );
    store.insert(
        request,
        PendingApproval {
            responder,
            options: Vec::new(),
            tool: tool.approval,
            prompt: None,
            wire_bytes: 0,
        },
    );
    move || store.requests[&request].responder.is_cancelled()
}

fn form_cancel_channel() -> (mpsc::Sender<RequestId>, mpsc::Receiver<RequestId>) {
    mpsc::channel(MAX_OPEN_FORMS)
}

async fn run_form_validation<T: Send + 'static>(
    has_patterns: bool,
    closed: impl Fn() -> bool,
    validate: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    if closed() {
        return None;
    }
    let result = if has_patterns {
        tokio::task::spawn_blocking(validate).await.ok()
    } else {
        Some(validate())
    };
    result.filter(|_| !closed())
}

struct PendingForm {
    responder: FormReply,
    answers: FormAnswers,
    cancel_notice: mpsc::OwnedPermit<RequestId>,
    _stop_watcher: DropGuard,
    _charge: FormCharge,
    prompt: Option<PromptKey>,
}

impl PendingForm {
    fn admit(
        forms: &OpenRequests,
        notices: &mpsc::Sender<RequestId>,
        request: RequestId,
        responder: FormReply,
        answers: FormAnswers,
        charge: FormCharge,
        prompt: Option<PromptKey>,
    ) -> bool {
        let Ok(cancel_notice) = notices.clone().try_reserve_owned() else {
            return false;
        };
        let mut pending = forms.lock();
        let stop = Self::watch_cancellation(forms, request, responder.cancellation.clone());
        pending.forms.insert(
            request,
            Self {
                responder,
                answers,
                cancel_notice,
                _stop_watcher: stop,
                _charge: charge,
                prompt,
            },
        );
        true
    }

    fn watch_cancellation(
        forms: &OpenRequests,
        request: RequestId,
        marker: RequestCancellation,
    ) -> DropGuard {
        let forms = Arc::downgrade(forms);
        let stop = CancellationToken::new();
        let wait_stop = stop.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = wait_stop.cancelled() => return,
                () = marker.cancelled() => {},
            }
            if let Some(forms) = forms.upgrade()
                && let Some(form) = forms.lock().forms.remove(&request)
            {
                form.cancel(Some(request));
            }
        });
        stop.drop_guard()
    }

    fn cancel(self, agent_cancelled: Option<RequestId>) {
        let Self {
            responder,
            cancel_notice,
            _charge: charge,
            ..
        } = self;
        drop(charge);
        drop(responder);
        if let Some(request) = agent_cancelled {
            cancel_notice.send(request);
        }
    }
}

pub(crate) struct ApprovalResolution {
    request: RequestId,
    decision: Decision,
    tool: Option<ApprovalTool>,
    allowed: bool,
}

impl ApprovalResolution {
    fn cancelled(request: RequestId, tool: Option<ApprovalTool>) -> Self {
        Self {
            request,
            decision: Decision::Cancelled,
            tool,
            allowed: false,
        }
    }

    fn permission(
        request: RequestId,
        decision: Decision,
        tool: ApprovalTool,
        allowed: bool,
        sent: &Result<(), HarnessError>,
    ) -> Self {
        Self {
            request,
            decision: if sent.is_ok() {
                decision
            } else {
                Decision::Cancelled
            },
            tool: Some(tool),
            allowed: allowed && sent.is_ok(),
        }
    }
}

type ApprovalOutcome = Result<Decision, HarnessError>;

#[repr(u8)]
enum ApprovalClaim {
    Pending,
    Claimed,
    Abandoned,
}

impl ApprovalClaim {
    fn take(self, state: &AtomicU8) -> bool {
        state
            .compare_exchange(
                Self::Pending as u8,
                self as u8,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

pub(crate) struct ApprovalAnswer {
    state: Arc<AtomicU8>,
    reply: oneshot::Sender<ApprovalOutcome>,
}

struct ApprovalWait {
    state: Arc<AtomicU8>,
    outcome: oneshot::Receiver<ApprovalOutcome>,
}

impl ApprovalAnswer {
    fn channel() -> (Self, ApprovalWait) {
        let (reply, outcome) = oneshot::channel();
        let state = Arc::new(AtomicU8::new(ApprovalClaim::Pending as u8));
        (
            Self {
                state: Arc::clone(&state),
                reply,
            },
            ApprovalWait { state, outcome },
        )
    }

    fn claim(self) -> Option<oneshot::Sender<ApprovalOutcome>> {
        ApprovalClaim::Claimed
            .take(&self.state)
            .then_some(self.reply)
    }

    fn settle_withdrawn(self, withdrawal: &ApprovalWithdrawal) {
        if withdrawal.withdrawn()
            && let Some(reply) = self.claim()
        {
            let _ = reply.send(Ok(Decision::Cancelled));
        }
    }
}

impl ApprovalWait {
    async fn until(mut self, deadline: Instant) -> ApprovalOutcome {
        match tokio::time::timeout_at(deadline, &mut self.outcome).await {
            Ok(result) => result.unwrap_or(Err(HarnessError::Closed)),
            Err(_) if ApprovalClaim::Abandoned.take(&self.state) => {
                Err(HarnessError::Timeout("ACP permission response"))
            }
            Err(_) => (&mut self.outcome)
                .await
                .unwrap_or(Err(HarnessError::Closed)),
        }
    }
}

impl Drop for ApprovalWait {
    fn drop(&mut self) {
        ApprovalClaim::Abandoned.take(&self.state);
    }
}

#[derive(Debug, Clone, Default)]
enum ModeKind {
    #[default]
    None,
    Modes,
    ConfigOption(String),
}

#[derive(Debug, Clone, Default)]
struct ModeSurface {
    kind: ModeKind,
    /// The mode the agent will be in once the queued edits are done
    /// (optimistic: set when an edit is sent).
    current: Option<String>,
    /// The mode the agent last confirmed (its own report, an applied edit,
    /// the open): what a rejected edit falls back to, and what is reported
    /// then, never the optimistic `current`.
    confirmed: Option<String>,
    available: Vec<String>,
}

#[derive(Default)]
struct SessionOptions {
    select: Option<Box<SelectChoice>>,
    select_offered: bool,
    values: Vec<SessionConfigOption>,
    applied_turn_model: Option<(TurnId, CompactString)>,
    /// Requests queued on the wire but not yet applied by the actor.
    pending: usize,
    /// An unsuccessful request can have changed remote state. Keep attribution
    /// unknown until a new session open obtains authoritative settings.
    uncertain: bool,
    /// The model value id a guarded session must run on (exact, as named at
    /// open or set later). Applied and confirmed before every prompt.
    want_model: Option<String>,
    /// The same for the reasoning effort.
    want_effort: Option<String>,
    /// The prompt whose strict effort check belongs to the create request.
    startup_effort_turn: Option<TurnId>,
    /// A model fault that only the person's explicit choice ends (its
    /// reason). While it stands, every prompt is refused.
    hold: Option<String>,
    /// The agent's latest answer about its settings: the open reply, then
    /// each `set_config_option` reply of a guarded session, late ones too.
    /// What the agent runs; agent updates never change it.
    replied: Vec<SessionConfigOption>,
}

impl SessionOptions {
    fn want(&mut self, what: Named) -> &mut Option<String> {
        match what {
            Named::Model => &mut self.want_model,
            Named::Effort => &mut self.want_effort,
        }
    }

    /// The event that tells the daemon whether a hold stands, with the model
    /// and effort the agent runs as far as the replies and updates show.
    fn hold_event(&self, revision: u64, origin: ModelReportOrigin) -> HarnessEvent {
        HarnessEvent::ModelFault {
            origin,
            revision,
            standing: self.hold.is_some(),
            running: current_of(&self.replied, Named::Model).map(Into::into),
            running_effort: current_of(&self.replied, Named::Effort).map(Into::into),
            reason: self.hold.clone(),
        }
    }

    /// Starts (or replaces) the hold, with the reason clipped as the row
    /// keeps it.
    fn hold_for(&mut self, why: &str) {
        self.hold = Some(fleet_core::model::ModelHold::new(why, None, None).reason);
    }

    /// The refusal text: what the session asks for (if anything) and `why`.
    /// A `hold` adds the way out (only the person's choice ends it).
    fn refusal(&self, why: &str, hold: bool) -> String {
        let mut asked = Vec::new();
        if let Some(model) = &self.want_model {
            asked.push(format!("model `{model}`"));
        }
        if let Some(effort) = &self.want_effort {
            asked.push(format!("reasoning effort `{effort}`"));
        }
        let mut text = if asked.is_empty() {
            format!("no prompt was sent: {why}")
        } else {
            format!(
                "no prompt was sent: the session asks for {}, and {why}",
                asked.join(" and ")
            )
        };
        if hold {
            text.push_str(
                ". Choose a model (the same one again is fine) and an effort the agent offers; a \
                 restart keeps this refusal",
            );
        }
        text
    }

    fn apply_selection(
        &mut self,
        result: Result<Vec<SessionConfigOption>, HarnessError>,
    ) -> Result<(), HarnessError> {
        let values = result.inspect_err(|_| self.uncertain = true)?;
        self.values = values;
        Ok(())
    }

    fn attribution(&self) -> (Option<CompactString>, Option<CompactString>) {
        if self.pending > 0 || self.uncertain {
            return (None, None);
        }
        let current = |category| {
            self.values
                .iter()
                .filter(|o| o.category.as_ref() == Some(&category))
                .find_map(|o| match &o.kind {
                    SessionConfigKind::Select(select) => {
                        Some(CompactString::from(select.current_value.0.as_ref()))
                    }
                    _ => None,
                })
        };
        (
            current(SessionConfigOptionCategory::Model),
            current(SessionConfigOptionCategory::ThoughtLevel),
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConfirmationFailure {
    Rejected,
    ModelMovedAfterEffort,
    TimedOut,
    Unknown,
}

struct ConfirmationError {
    failure: ConfirmationFailure,
    setting: Option<Named>,
    reason: String,
}

impl ConfirmationError {
    fn into_startup_error(self) -> HarnessError {
        let error = match self.failure {
            ConfirmationFailure::Rejected | ConfirmationFailure::ModelMovedAfterEffort => {
                HarnessError::InvalidSetting(self.reason)
            }
            ConfirmationFailure::Unknown | ConfirmationFailure::TimedOut => {
                HarnessError::Unavailable(self.reason)
            }
        };
        if matches!(self.setting, Some(Named::Effort)) {
            HarnessError::StartupEffortRefused(Box::new(error))
        } else {
            error
        }
    }
}

struct Shared {
    owner: fleet_core::SessionId,
    build_check: Option<OpenCheck>,
    acp_id: acp::SessionId,
    cx: Cx,
    conn: Arc<Connection>,
    agent: Arc<AcpAgentConfig>,
    caps: AgentCaps,
    native: NativeRef,
    /// The agent answered a prompt of this session (see [`PROMPTED`]).
    prompted: AtomicBool,
    guard: Option<PromptGuard>,
    prompt_tickets: Mutex<Vec<PromptTicket>>,
    /// The session's open approvals, permission requests and question
    /// forms alike: one store, one lock (shared with each form's
    /// cancellation watcher).
    pending: OpenRequests,
    loss_resolutions: Mutex<Vec<ApprovalResolution>>,
    /// The session's event sink: an automatic allow is written only while
    /// the daemon still receives (`EventSink::while_open`).
    sink: EventSink,
    /// The router's counts of requests the client holds outside the store
    /// (set once the route is registered).
    held: OnceLock<HeldRequests>,
    modes: Mutex<ModeSurface>,
    /// The agent's config options (the model selector among them).
    options: Mutex<SessionOptions>,
    /// Held by every guarded prompt from its first model or effort request
    /// to the prompt, and by every model or effort change of a guarded
    /// session: no change runs between the confirmation and the prompt.
    config: tokio::sync::Mutex<()>,
    /// Refusals and model fault reports from the handle. They never wait for
    /// room in the inbox: the actor drains them first (`urgent_ready`).
    urgent: Mutex<VecDeque<HarnessEvent>>,
    urgent_ready: tokio::sync::Notify,
    /// What the agent offered when the session opened, before any of the
    /// caller's choices were applied (set once by `open`).
    opened: OnceLock<Advertised>,
    open_model_report: Mutex<Option<Box<HarnessEvent>>>,
    open_model_failure: OnceLock<ConfirmationFailure>,
    defer_model_choice_release: AtomicBool,
    /// Mode the session was created with; escalation to `FullAccess` is
    /// refused unless it was `FullAccess` from the start.
    created_mode: PermissionMode,
    /// The mode the session runs in, as far as fleet knows: the one it asked
    /// for last, or the one the agent reported last.
    mode: Mutex<PermissionMode>,
    tuning: Tuning,
    /// Serializes prompt submission, cancellation and retirement of a turn.
    turns: Mutex<TurnState>,
    history_started_turn: Mutex<Option<TurnId>>,
    history_closed_turn: Mutex<Option<TurnId>>,
    history_latest_fork: Mutex<Option<TurnId>>,
    ready: AtomicBool,
    turn_reserved: AtomicBool,
    /// `close` was accepted; no new work is taken.
    closing: AtomicBool,
    requested_close: OnceLock<CloseMode>,
    close_started: OnceLock<Instant>,
    close_ready: tokio::sync::Notify,
    closed: AtomicBool,
    /// Registration token of this session's route (0 = none yet).
    route_token: AtomicU64,
    slot: Mutex<Option<Arc<Slot>>>,
    claim: Mutex<Option<Claim>>,
    journal: Option<BoundJournal>,
    unresolved_open: AtomicBool,
    acp_exit: Mutex<Option<AcpExit>>,
}

/// How a mode completion was settled (`TurnState::settle_mode_edit`).
#[derive(Debug, PartialEq, Eq)]
enum ModeSettled {
    /// Not of the newest edit, or the session closes: nothing else changes.
    Stale,
    /// Applied; `waited`: its waiter took the success (not abandoned).
    Applied { waited: bool },
    /// The agent refused it, with this error.
    Failed(String),
}

#[derive(Default)]
struct TurnState {
    active: Option<ActiveTurn>,
    start_verdict: Option<(TurnId, StartVerdict)>,
    prompt: Option<(PendingPrompt, PromptReceipt)>,
    last_cancel: Option<CancelTicket>,
    stop_reservation: Option<CloseReservation>,
    next_sequence: u64,
    /// Automatic authority for this connection: set once at open, from the
    /// mode fleet opened the session in (`FullAccess`), held here so that
    /// the decision and the answer are one step under this lock. It only
    /// goes off (`withdraw`): a raise applies at the next restart or reopen.
    automatic: bool,
    agy_permissions: bool,
    /// Mode edits fleet registered (`begin_mode_edit`) and not settled, by
    /// id, with the generation each was sent at (`None`: not sent yet).
    /// While one is held nothing is answered automatically.
    mode_edits: BTreeMap<u64, Option<u64>>,
    next_mode_edit: u64,
    /// The generation of the newest mode edit sent: a completion of an
    /// older one is stale and dropped.
    mode_generation: u64,
    /// Sent mode edits whose caller timed out: decided under this lock, so
    /// their completion can no longer turn into an automatic allow.
    abandoned_edits: HashSet<u64>,
    /// The open's events (`Cmd::Init`, queued after the startup mode
    /// reconciliation, after any replay) were not handled yet.
    opening: bool,
    /// `Some(at_open)` once automatic authority was withdrawn.
    withdrawn_at_open: Option<bool>,
}

impl TurnState {
    fn record_start(&mut self, turn: TurnId, verdict: StartVerdict) {
        self.start_verdict.get_or_insert((turn, verdict));
    }

    fn register_mode_edit(&mut self) -> u64 {
        self.next_mode_edit += 1;
        self.mode_edits.insert(self.next_mode_edit, None);
        self.next_mode_edit
    }

    /// Marks `edit` (registered now when `None` or unknown) sent; returns
    /// its id and generation.
    fn send_mode_edit(&mut self, edit: Option<ModeEditId>) -> (u64, u64) {
        let id = match edit {
            Some(ModeEditId(id)) if self.mode_edits.contains_key(&id) => id,
            _ => self.register_mode_edit(),
        };
        self.mode_generation += 1;
        self.mode_edits.insert(id, Some(self.mode_generation));
        (id, self.mode_generation)
    }

    /// Turns automatic authority off for the rest of this connection, and
    /// records whether that happened while the session opened.
    fn withdraw(&mut self) {
        if self.automatic {
            self.automatic = false;
            self.withdrawn_at_open = Some(self.opening);
        }
    }

    /// Settles mode edit `edit` (sent at `generation`), under this lock: it
    /// leaves the ledger and its waiter is answered in this same step (the
    /// success, the agent's error, or "superseded"), so the waiter's
    /// timeout, decided under this lock too, sees either that answer or an
    /// open edit. Authority is withdrawn unless a fresh success reached its
    /// waiter.
    fn settle_mode_edit(
        &mut self,
        (edit, generation): (u64, u64),
        closing: bool,
        result: Result<(), HarnessError>,
        reply: Option<oneshot::Sender<Result<(), HarnessError>>>,
    ) -> ModeSettled {
        self.mode_edits.remove(&edit);
        let abandoned = self.abandoned_edits.remove(&edit);
        let fresh = generation == self.mode_generation && !closing;
        let settled = match result {
            _ if !fresh => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(HarnessError::Protocol(
                        "a newer mode change or the session's close superseded this one".to_owned(),
                    )));
                }
                ModeSettled::Stale
            }
            Ok(()) => ModeSettled::Applied {
                waited: !abandoned && reply.is_some_and(|reply| reply.send(Ok(())).is_ok()),
            },
            Err(error) => {
                let text = error.to_string();
                if let Some(reply) = reply {
                    let _ = reply.send(Err(error));
                }
                ModeSettled::Failed(text)
            }
        };
        if !matches!(settled, ModeSettled::Applied { waited: true }) {
            self.withdraw();
        }
        settled
    }

    /// The automatic rule, the one check for every allow fleet gives by
    /// itself, after the tool item reaches the sink.
    fn automatic_allows(
        &self,
        proof: Option<Result<(), &'static str>>,
        effect: DecisionEffect,
    ) -> Result<(), &'static str> {
        if !self.agy_permissions
            && self
                .active
                .as_ref()
                .is_some_and(|turn| turn.permission_requests >= MAX_PERMISSION_REQUESTS_PER_TURN)
        {
            Err("the tool permission limit for this turn was reached")
        } else if !self.automatic {
            Err("full access does not apply to this connection")
        } else if !self.mode_edits.is_empty() {
            Err("a permission mode change for this session is not applied yet")
        } else if effect != DecisionEffect::AllowOnce {
            Err("only a one-time allow is given automatically")
        } else {
            proof.unwrap_or(Err("this request was already sent to the person"))
        }
    }

    fn agy_full_access(&self) -> bool {
        self.agy_permissions && self.automatic && self.mode_edits.is_empty()
    }

    fn busy(&self) -> bool {
        self.active.is_some() || self.prompt.is_some()
    }

    #[cfg(test)]
    fn begin(&mut self, compacting: bool) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.activate(TurnId::new(), sequence, compacting, false);
        sequence
    }

    fn activate(&mut self, id: TurnId, sequence: u64, compacting: bool, overlapping: bool) {
        self.start_verdict = None;
        self.active = Some(ActiveTurn {
            id,
            overlapping,
            steered: false,
            first_sequence: sequence,
            compacting,
            outstanding: 1,
            latest_reply: None,
            cancelled: false,
            cancelled_approvals: Vec::new(),
            interrupted_on_form: false,
            permission_requests: 0,
            permission_tools: HashSet::new(),
        });
    }
}

struct ActiveTurn {
    id: TurnId,
    overlapping: bool,
    steered: bool,
    first_sequence: u64,
    compacting: bool,
    outstanding: u64,
    latest_reply: Option<(u64, PromptResult)>,
    cancelled: bool,
    cancelled_approvals: Vec<ApprovalResolution>,
    interrupted_on_form: bool,
    permission_requests: usize,
    permission_tools: HashSet<CompactString>,
}

struct AwaitingPrompt {
    first_sequence: u64,
    sequence: u64,
    echo: ItemId,
    cancelled: bool,
}

pub(crate) type PromptResult = Result<acp::PromptResponse, agent_client_protocol::Error>;

#[derive(Clone)]
pub(crate) struct CheckedPrompt {
    shared: Arc<dyn Fn() -> Option<Arc<Shared>> + Send + Sync>,
    key: PromptKey,
}

struct PendingPrompt {
    key: PromptKey,
    turn: TurnId,
    compacting: bool,
    epoch: Option<AuthorityEpoch>,
    cancel: Option<LaunchCancellation>,
    held: Option<HeldSettings>,
    deadline: Instant,
    compact_deadline: Option<oneshot::Sender<Instant>>,
    start: Option<(Cmd, mpsc::OwnedPermit<Inbound>)>,
    refused: Arc<Refused>,
}

type PromptVerdict = Arc<Mutex<Option<Result<(), HarnessError>>>>;

struct PromptReceipt {
    verdict: PromptVerdict,
    wake: oneshot::Sender<()>,
}

struct ConfigWait<Cancel: FnOnce(HarnessError)>(Option<Cancel>);

impl<Cancel: FnOnce(HarnessError)> Drop for ConfigWait<Cancel> {
    fn drop(&mut self) {
        if let Some(cancel) = self.0.take() {
            cancel(HarnessError::Closed);
        }
    }
}

struct PromptWait<'a> {
    check: CheckedPrompt,
    verdict: PromptVerdict,
    hook: Option<&'a TurnModelHook<'a>>,
}

impl PromptWait<'_> {
    fn settle(&self, error: HarnessError) -> Option<Result<(), HarnessError>> {
        self.check.refuse(error);
        let result = self.verdict.lock().take();
        if result.as_ref().is_some_and(Result::is_err)
            && let Some(hook) = self.hook
        {
            hook(TurnModelEvent::DispatchFailed);
        }
        result
    }
}

impl Drop for PromptWait<'_> {
    fn drop(&mut self) {
        self.settle(HarnessError::Closed);
    }
}

impl CheckedPrompt {
    pub(crate) fn refuse(&self, error: HarnessError) {
        if let Some(shared) = (self.shared)() {
            shared.finish_prompt(shared.turns.lock(), Some(self.key), |_, pending| {
                let cancelled = pending.cancel.filter(LaunchCancellation::is_cancelled);
                Err(cancelled.map_or(error, |_| HarnessError::LaunchCancelled))
            });
        }
    }

    pub(crate) fn commit(
        &self,
        id: &RawJsonRpcId,
        published: &watch::Sender<bool>,
        enqueue: impl FnOnce() -> Result<(), HarnessError>,
    ) -> bool {
        let Some(shared) = (self.shared)() else {
            return false;
        };
        shared.finish_prompt(shared.turns.lock(), Some(self.key), |turns, pending| {
            let _dispatch = pending
                .cancel
                .as_ref()
                .map(LaunchCancellation::enter_dispatch)
                .transpose()?;
            shared.check_open()?;
            if Instant::now() >= pending.deadline {
                return Err(HarnessError::Timeout("harness did not answer in time"));
            }
            let claims = &shared.conn.permission_claims;
            let session = &shared.acp_id.0;
            let key = self.key;
            let Some((start, permit)) = pending.start else {
                let active = turns
                    .active
                    .as_mut()
                    .filter(|active| {
                        active.first_sequence == key.turn
                            && !active.cancelled
                            && !active.compacting
                            && !active.steered
                            && key.route == shared.route_token.load(Ordering::Acquire)
                    })
                    .ok_or(HarnessError::Busy)?;
                let original = shared
                    .prompt_tickets
                    .lock()
                    .iter()
                    .find(|ticket| {
                        ticket.key.route == key.route
                            && ticket.key.sequence == key.turn
                            && *ticket.published.borrow()
                    })
                    .map(|ticket| ticket.id.clone())
                    .ok_or(HarnessError::Busy)?;
                check_admission(shared.build_check.as_ref())?;
                shared.conn.prompts.sent(session, key);
                return claims.commit_prompt(id, session, key.route, Some(&original), || {
                    AuthorityEpoch::check(pending.epoch.as_ref())?;
                    if Instant::now() >= pending.deadline {
                        return Err(HarnessError::Timeout("ACP steer writer"));
                    }
                    enqueue()?;
                    active.steered = true;
                    published.send_replace(true);
                    Ok(())
                });
            };
            let mut options = shared.options.lock();
            let modes = pending.held.as_ref().map(|_| shared.modes.lock());
            if let (Some(held), Some(modes)) = (&pending.held, &modes)
                && (!turns.mode_edits.is_empty()
                    || held.mode.as_deref() != modes.confirmed.as_deref()
                    || held.withdrawal != turns.withdrawn_at_open
                    || held.model.as_deref() != options.want_model.as_deref()
                    || held.effort.as_deref() != options.want_effort.as_deref())
            {
                return Err(HarnessError::AuthorityChanged);
            }
            let overlapping = shared.agent.limit_stops
                && shared
                    .guard
                    .as_ref()
                    .is_none_or(|guard| guard.sole_prompt(session, key.route, key.turn).is_none());
            shared.sink.enqueue_turn(pending.turn, || {
                pending.refused.with_generation(|generation| {
                    claims.commit_prompt(id, session, key.route, None, || {
                        AuthorityEpoch::check(pending.epoch.as_ref())?;
                        #[cfg(test)]
                        teardown_tests::expire_prompt_at_enqueue();
                        if Instant::now() >= pending.deadline {
                            return Err(HarnessError::Timeout("harness did not answer in time"));
                        }
                        enqueue()?;
                        let accepted = pending.compact_deadline.as_ref().map(|_| Instant::now());
                        turns.activate(pending.turn, key.turn, pending.compacting, overlapping);
                        *generation = Some(key.turn);
                        if let Cmd::StartTurn { attribution, .. } = &start {
                            options.applied_turn_model =
                                attribution.0.clone().map(|model| (pending.turn, model));
                        }
                        shared.resume_forms();
                        published.send_replace(true);
                        permit.send(Inbound::Cmd(start));
                        if let Some((reply, accepted)) = pending.compact_deadline.zip(accepted) {
                            let _ = reply.send(accepted + shared.tuning.compact_timeout);
                        }
                        Ok(())
                    })
                })
            })
        })
    }
}

impl Shared {
    fn finish_prompt(
        &self,
        mut turns: parking_lot::MutexGuard<'_, TurnState>,
        key: Option<PromptKey>,
        run: impl FnOnce(&mut TurnState, PendingPrompt) -> Result<(), HarnessError>,
    ) -> bool {
        let Some((pending, receipt)) = turns
            .prompt
            .take_if(|(pending, _)| key.is_none_or(|key| key == pending.key))
        else {
            return false;
        };
        let key = pending.key;
        let result = run(&mut turns, pending).map_err(|error| match error {
            HarnessError::AuthorityChanged => error,
            _ => error.not_dispatched(),
        });
        let sent = result.is_ok();
        if !sent {
            self.discard_prompt(key);
        }
        *receipt.verdict.lock() = Some(result);
        drop(turns);
        let _ = receipt.wake.send(());
        sent
    }
    fn discard_prompt(&self, key: PromptKey) {
        self.conn.prompts.settled(&self.acp_id.0, key);
        self.prompt_tickets
            .lock()
            .retain(|ticket| ticket.key != key);
        if key.turn == key.sequence {
            self.turn_reserved.store(false, Ordering::Release);
        }
    }

    fn register_prompt(
        self: &Arc<Self>,
        check: CheckedPrompt,
        prompt: Vec<acp::ContentBlock>,
    ) -> Result<(), HarnessError> {
        let key = check.key;
        let bridge = self
            .conn
            .publications
            .as_ref()
            .ok_or(HarnessError::Closed.not_dispatched())?;
        let prepared = self
            .prepare_prompt(key, prompt, Some(check))
            .ok_or(HarnessError::Busy.not_dispatched())?;
        let id = prepared.raw_id().clone();
        if send_tracked_prompt(
            prepared,
            Arc::clone(&self.conn.router),
            &self.conn.prompts,
            &self.acp_id,
            key,
            self.prompt_ack(Some(key)),
        )
        .is_err()
        {
            bridge.take_checked(&id);
            return Err(HarnessError::Closed.not_dispatched());
        }
        Ok(())
    }

    fn take_turn(&self) -> Option<ActiveTurn> {
        let mut turns = self.turns.lock();
        self.prompt_tickets.lock().clear();
        let active = turns.active.take();
        self.turn_reserved.store(false, Ordering::Release);
        self.finish_prompt(turns, None, |_, _| Err(HarnessError::Closed));
        active
    }

    fn settle_connection_loss(&self) {
        let mut turns = self.turns.lock();
        self.closing.store(true, Ordering::Release);
        self.mark_claim_closing();
        self.cancel_held_forms(&mut turns);
        let cancelled = self.pending.lock().cancel_all();
        self.loss_resolutions.lock().extend(cancelled);
        self.finish_prompt(turns, None, |_, pending| {
            let cancelled = pending.cancel.filter(LaunchCancellation::is_cancelled);
            Err(cancelled.map_or(HarnessError::Closed, |_| HarnessError::LaunchCancelled))
        });
    }

    fn native_ref(&self) -> NativeRef {
        let mut native = self.native.clone();
        if self.prompted.load(Ordering::Acquire) {
            native.extra[PROMPTED] = true.into();
        }
        if let Some(guard) = &self.guard {
            guard.snapshot(self.acp_id.0.as_ref(), &mut native);
        }
        native
    }

    fn sole_prompt(&self, active: &ActiveTurn) -> Option<PromptKey> {
        self.guard.as_ref()?.sole_prompt(
            self.acp_id.0.as_ref(),
            self.route_token.load(Ordering::Acquire),
            active.first_sequence,
        )
    }

    /// A question form's answer, at the one commit point (`answer_approval`,
    /// which holds the turn lock as `turns`): only while its turn runs
    /// (not cancelled, not compacting, not closing, the connection alive)
    /// and, for a guarded agent, while its prompt is the sole one; else it
    /// is answered `cancel`. Returns the result and whether the form left the
    /// store (then it is recorded).
    fn answer_form_locked(
        &self,
        turns: &TurnState,
        request: RequestId,
        decision: Decision,
    ) -> (Result<Decision, HarnessError>, bool) {
        let Some(active) = turns.active.as_ref().filter(|active| {
            !active.cancelled
                && !active.compacting
                && !self.closing.load(Ordering::Acquire)
                && !self.conn.is_dead()
        }) else {
            return (Err(HarnessError::UnknownRequest(request)), false);
        };
        let mut pending = self.pending.lock();
        let Some(form) = pending.forms.get(&request) else {
            return (Err(HarnessError::UnknownRequest(request)), false);
        };
        let expected = form.prompt;
        let commit = |forms: &mut HashMap<RequestId, PendingForm>, decision| {
            let form = forms
                .get(&request)
                .ok_or(HarnessError::UnknownRequest(request))?;
            if form.responder.cancellation.is_cancelled() {
                return Err(HarnessError::UnknownRequest(request));
            }
            let response = form.answers.response(&decision)?;
            if form.responder.cancellation.is_cancelled() {
                return Err(HarnessError::UnknownRequest(request));
            }
            let PendingForm {
                responder,
                _charge: charge,
                ..
            } = forms
                .remove(&request)
                .ok_or(HarnessError::UnknownRequest(request))?;
            drop(charge);
            // Recorded by the caller only after the reply was accepted.
            responder
                .respond(Ok(response))
                .map(|()| decision)
                .map_err(|_| HarnessError::Closed)
        };
        let mut result = if let Some(guard) = &self.guard {
            guard.with_sole_prompt(
                self.acp_id.0.as_ref(),
                self.route_token.load(Ordering::Acquire),
                active.first_sequence,
                |sole| {
                    commit(
                        &mut pending.forms,
                        if sole.is_some() && sole == expected {
                            decision
                        } else {
                            Decision::Cancelled
                        },
                    )
                },
            )
        } else {
            commit(&mut pending.forms, decision)
        };
        if let Ok(Decision::Answers { answers }) = &mut result {
            fleet_core::question::redact_all(answers);
        }
        let consumed = !pending.forms.contains_key(&request);
        (result, consumed)
    }

    /// The one commit point for a permission answer, under the turn lock:
    /// the decision is checked against the state held there and written in
    /// the same step. `epoch` marks a daemon-proposed automatic allow;
    /// `proof` is the adapter's evidence for this request, after flush. A
    /// request handed to the daemon never gets a proof again.
    fn answer_approval(
        &self,
        request: RequestId,
        mut decision: Decision,
        epoch: Option<&AuthorityEpoch>,
        watch: Option<&Arc<RefusalWatch>>,
        resolved: impl FnOnce(ApprovalResolution),
    ) -> Result<Decision, HarnessError> {
        let turns = self.turns.lock();
        // A question form goes through this same point, and is never
        // answered automatically.
        if self.pending.lock().forms.contains_key(&request) {
            if epoch.is_some() || watch.is_some() {
                return Err(HarnessError::NeedsPerson(
                    "a question form is never answered automatically",
                ));
            }
            let (result, consumed) = self.answer_form_locked(&turns, request, decision);
            if consumed {
                resolved(ApprovalResolution {
                    request,
                    decision: result.as_ref().cloned().unwrap_or(Decision::Cancelled),
                    tool: None,
                    allowed: false,
                });
            }
            return result;
        }
        let active = turns.active.as_ref();
        if active.is_some_and(|active| active.cancelled) {
            return Err(HarnessError::UnknownRequest(request));
        }
        let pending = self
            .pending
            .lock()
            .remove(&request)
            .ok_or(HarnessError::UnknownRequest(request))?;
        let automatic = epoch.is_some() || watch.is_some();
        let agy_automatic = watch.is_some() && turns.agy_permissions;
        let effect = match &decision {
            Decision::Selected { option, .. } => pending
                .options
                .iter()
                .find(|(id, _)| id == option)
                .map(|(_, effect)| *effect),
            _ => None,
        };
        if let Some(effect) = effect.filter(|effect| effect.allows())
            && automatic
        {
            if epoch.is_some_and(|epoch| !epoch.is_current()) {
                self.pending.lock().insert(request, pending);
                return Err(HarnessError::AuthorityChanged);
            }
            if let Err(why) = turns.automatic_allows(watch.map(|_| Ok(())), effect) {
                self.pending.lock().insert(request, pending);
                return Err(HarnessError::NeedsPerson(why));
            }
            let generation = self.permission_prompt(pending.prompt, active);
            let published = self.conn.publications.is_none()
                || self.prompt_ack(generation).is_some_and(|ack| *ack.borrow());
            if agy_automatic && (!published || generation != pending.prompt) {
                decision = Decision::Cancelled;
            } else if !published {
                self.pending.lock().insert(request, pending);
                return Err(HarnessError::NeedsPerson(
                    "the active prompt is not published",
                ));
            }
        }
        let expected = pending.prompt;
        // The agent withdrew the request (`$/cancel_request`): nothing but
        // `cancelled` may go out for it.
        #[cfg(test)]
        let mut replies = Vec::new();
        let commit = |eligible: bool| {
            if !eligible || pending.responder.is_cancelled() {
                decision = Decision::Cancelled;
            }
            let (outcome, mut allowed) = match &mut decision {
                Decision::Selected { option, effect, .. } => {
                    let Some((_, offered)) = pending.options.iter().find(|(id, _)| id == option)
                    else {
                        let message = format!("`{option}` is not one of the offered options");
                        self.pending.lock().insert(request, pending);
                        return Err(HarnessError::Protocol(message));
                    };
                    *effect = *offered;
                    (
                        RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                            option.to_string(),
                        )),
                        effect.allows(),
                    )
                }
                Decision::Cancelled => (RequestPermissionOutcome::Cancelled, false),
                Decision::Answered { .. } | Decision::Answers { .. } => {
                    self.pending.lock().insert(request, pending);
                    return Err(HarnessError::Unsupported(
                        "free-form answers to ACP permission requests",
                    ));
                }
            };
            // Recorded only after the SDK accepted the reply for sending; a
            // reply it refused is recorded `cancelled`. An automatic allow is
            // written only while the daemon still receives, the close held
            // off meanwhile; after the close the request is cancelled.
            let automatic_allow = allowed && automatic;
            let mut responder = Some(pending.responder);
            let mut write = |mut outcome, automatic| {
                if responder
                    .as_ref()
                    .is_some_and(PermissionResponder::is_cancelled)
                {
                    outcome = RequestPermissionOutcome::Cancelled;
                    decision = Decision::Cancelled;
                    allowed = false;
                }
                if automatic
                    && allowed
                    && !agy_automatic
                    && let Some(PermissionResponder::Fleet(reply)) = responder.as_mut()
                {
                    return match reply.respond_automatic(outcome) {
                        Ok(true) => {
                            responder.take();
                            Ok(())
                        }
                        Ok(false) => Err(HarnessError::NeedsPerson(
                            "another permission request for this tool was refused",
                        )),
                        Err(error) if error.code == ErrorCode::REQUEST_CANCELLED => {
                            responder.take();
                            decision = Decision::Cancelled;
                            allowed = false;
                            Ok(())
                        }
                        Err(_) => Err(HarnessError::Closed),
                    };
                }
                let responder = responder.take().ok_or(HarnessError::Closed)?;
                if !send_answer(responder, outcome)? {
                    decision = Decision::Cancelled;
                    allowed = false;
                }
                Ok(())
            };
            let sent = if automatic_allow {
                self.sink
                    .while_open(|| {
                        self.conn.while_alive(|| {
                            if agy_automatic {
                                return write(outcome, true);
                            }
                            watch
                                .and_then(|watch| {
                                    watch.enqueue(
                                        #[cfg(test)]
                                        &mut replies,
                                        || write(outcome, true),
                                    )
                                })
                                .unwrap_or(Err(HarnessError::NeedsPerson(
                                    "another permission request for this tool was refused",
                                )))
                        })
                    })
                    .flatten()
                    .unwrap_or(Err(HarnessError::Closed))
            } else {
                write(outcome, false)
            };
            if matches!(sent, Err(HarnessError::NeedsPerson(_)))
                && let Some(responder) = responder.take()
            {
                self.pending.lock().insert(
                    request,
                    PendingApproval {
                        responder,
                        ..pending
                    },
                );
                return sent.map(|()| decision);
            }
            if let Some(responder) = responder {
                cancel_permission(responder);
            }
            resolved(ApprovalResolution::permission(
                request,
                decision.clone(),
                pending.tool,
                allowed,
                &sent,
            ));
            sent.map(|()| decision)
        };
        let active = active.filter(|_| !self.closing.load(Ordering::Acquire));
        let result = match (&self.guard, active) {
            (Some(guard), Some(active)) if !active.compacting => guard.with_sole_prompt(
                self.acp_id.0.as_ref(),
                self.route_token.load(Ordering::Acquire),
                active.first_sequence,
                |sole| commit(expected.is_some() && sole == expected),
            ),
            (None, Some(_)) => commit(true),
            _ => commit(false),
        };
        #[cfg(test)]
        for reply in replies {
            reply.send();
        }
        result
    }

    fn prepare_prompt(
        &self,
        key: PromptKey,
        prompt: Vec<acp::ContentBlock>,
        check: Option<CheckedPrompt>,
    ) -> Option<PreparedRequest<acp::PromptResponse, V1>> {
        let mut request = PromptRequest::new(self.acp_id.clone(), prompt);
        if check.is_some() && key.sequence != key.turn {
            request = request.meta(serde_json::Map::from_iter([(
                "fleet".into(),
                serde_json::json!({"steer":true}),
            )]));
        }
        let request = self.cx.prepare_request(request);
        if let Some(bridge) = &self.conn.publications {
            let ticket = bridge.track(request.raw_id(), key, check)?;
            let mut tickets = self.prompt_tickets.lock();
            if tickets
                .first()
                .is_some_and(|ticket| ticket.key.turn != key.turn)
            {
                tickets.clear();
            }
            tickets.push(ticket);
        }
        Some(request)
    }

    fn permission_prompt(
        &self,
        guarded: Option<PromptKey>,
        active: Option<&ActiveTurn>,
    ) -> Option<PromptKey> {
        if self.guard.is_some() {
            return guarded;
        }
        let sequence = active?.first_sequence;
        Some(PromptKey {
            route: self.route_token.load(Ordering::Acquire),
            turn: sequence,
            sequence,
        })
    }

    fn prompt_ack(&self, generation: Option<PromptKey>) -> Option<watch::Receiver<bool>> {
        let generation = generation?;
        self.prompt_tickets
            .lock()
            .iter()
            .find(|ticket| ticket.key == generation)
            .map(|ticket| ticket.published.clone())
    }

    fn publish_prompt(
        self: &Arc<Self>,
        first_sequence: u64,
        sequence: u64,
        prompt: Vec<acp::ContentBlock>,
    ) -> bool {
        let Some(guard) = &self.guard else {
            return false;
        };
        let origin_route = self.route_token.load(Ordering::Acquire);
        let key = PromptKey {
            route: origin_route,
            turn: first_sequence,
            sequence,
        };
        let Some(prepared) = self.prepare_prompt(key, prompt, None) else {
            return false;
        };
        if let Err(error) = send_tracked_prompt(
            prepared,
            Arc::clone(&self.conn.router),
            &guard.current,
            &self.acp_id,
            key,
            None,
        ) {
            let shared = Arc::clone(self);
            tokio::spawn(async move {
                shared
                    .conn
                    .router
                    .route_prompt_done(
                        shared.acp_id.0.as_ref(),
                        Inbound::PromptDone {
                            origin_route,
                            first_sequence,
                            sequence,
                            result: Err(error),
                            settlement: None,
                        },
                    )
                    .await;
            });
            return false;
        }
        true
    }

    /// Teardown (stall, dropped handle): closing, the open approvals
    /// answered `cancelled`, then the running turn's cancel, in one step
    /// under the turn lock, so no start or answer can slip in between.
    fn close_and_cancel(&self) {
        let mut turns = self.turns.lock();
        self.close_started.get_or_init(Instant::now);
        self.closing.store(true, Ordering::Release);
        self.mark_claim_closing();
        self.cancel_running(&mut turns);
        self.seal_permission_scope();
    }

    fn start_stalled_close(self: &Arc<Self>, token: u64) -> Option<tokio::task::JoinHandle<()>> {
        let lease = self.slot.lock().clone();
        let reservation = lease.as_ref().filter(|_| self.caps.close).and_then(|_| {
            self.conn
                .router
                .reserve_stalled_close(self.acp_id.0.as_ref(), token)
        });
        self.close_and_cancel();
        let reservation = reservation?;
        let shared = Arc::clone(self);
        let deadline = Instant::now() + self.tuning.close_timeout;
        Some(tokio::spawn(async move {
            let _lease = lease;
            shared.close_remote(deadline, reservation).await;
        }))
    }

    fn accept_close(&self, mode: CloseMode, tx: &mpsc::Sender<Inbound>) {
        let mut turns = self.turns.lock();
        if self.closed.load(Ordering::Acquire) || self.closing.load(Ordering::Acquire) {
            return;
        }
        self.closing.store(true, Ordering::Release);
        if mode == CloseMode::Stop && self.caps.close {
            turns.stop_reservation = self.reserve_close();
        }
        self.mark_claim_closing();
        self.seal_permission_scope();
        self.requested_close.get_or_init(|| mode);
        self.close_started.get_or_init(Instant::now);
        if mode == CloseMode::Park
            && let Some(slot) = self.slot.lock().as_ref()
        {
            slot.retire_when_idle();
        }
        if self.held.get().is_some_and(HeldRequests::permission_queued) {
            self.cancel_held_forms(&mut turns);
        } else {
            self.cancel_running(&mut turns);
        }
        if let Ok(permit) = tx.try_reserve() {
            permit.send(Inbound::Cmd(Cmd::Close(mode)));
        } else {
            self.close_ready.notify_one();
        }
        self.finish_prompt(turns, None, |_, pending| {
            let cancelled = pending.cancel.filter(LaunchCancellation::is_cancelled);
            Err(cancelled.map_or(HarnessError::Closed, |_| HarnessError::LaunchCancelled))
        });
    }

    async fn close_request(&self) -> CloseMode {
        loop {
            self.close_ready.notified().await;
            if let Some(mode) = self.requested_close.get() {
                return *mode;
            }
        }
    }

    fn cancel_held_forms(&self, turns: &mut TurnState) {
        if self.held.get().is_some_and(HeldRequests::stop_forms)
            && let Some(active) = turns.active.as_mut()
        {
            active.interrupted_on_form = true;
        }
    }

    fn settle_running(&self, turns: &mut TurnState) -> bool {
        self.cancel_held_forms(turns);
        let Some(active) = turns.active.as_mut().filter(|active| !active.cancelled) else {
            return false;
        };
        active.cancelled = true;
        if self.closing.load(Ordering::Acquire) {
            self.seal_permission_scope();
        } else {
            self.conn.permission_claims.interrupt_route(
                self.acp_id.0.as_ref(),
                self.route_token.load(Ordering::Acquire),
            );
        }
        let mut pending = self.pending.lock();
        active.interrupted_on_form |= !pending.forms.is_empty();
        active.cancelled_approvals.extend(pending.cancel_all());
        true
    }

    fn seal_permission_scope(&self) {
        self.conn.permission_claims.seal_route(
            self.acp_id.0.as_ref(),
            self.route_token.load(Ordering::Acquire),
        );
    }

    fn release_permission_scope(&self) {
        self.conn.permission_claims.release_route(
            self.acp_id.0.as_ref(),
            self.route_token.load(Ordering::Acquire),
        );
    }

    /// Under the turn lock (`turns`): the running turn's open approvals
    /// answered `cancelled`, then its `session/cancel`, once.
    fn cancel_running(&self, turns: &mut TurnState) {
        if self.settle_running(turns) {
            let _ = self.send_cancel(turns);
        }
    }

    fn send_cancel(&self, turns: &mut TurnState) -> Result<(), HarnessError> {
        if !self.conn.controls_open() {
            return Err(HarnessError::Closed);
        }
        let cancel = if let Some(bridge) = &self.conn.publications {
            let (cancel, ticket) = bridge.track_cancel(self.acp_id.clone());
            turns.last_cancel = Some(ticket);
            cancel
        } else {
            CancelNotification::new(self.acp_id.clone())
        };
        self.cx.send_notification(cancel).map_err(|_| {
            if let Some(ticket) = &turns.last_cancel {
                ticket.abandon();
            }
            HarnessError::Closed
        })
    }

    fn reserve_close(&self) -> Option<CloseReservation> {
        self.reserve_close_for(self.route_token.load(Ordering::Acquire))
    }

    fn reserve_close_for(&self, token: u64) -> Option<CloseReservation> {
        self.conn
            .router
            .reserve_close(self.acp_id.0.as_ref(), token)
    }

    async fn close_remote(&self, deadline: Instant, reservation: CloseReservation) -> bool {
        self.close_remote_outcome(deadline, reservation, None)
            .await
            .0
            .is_ok()
    }

    async fn close_remote_outcome(
        &self,
        deadline: Instant,
        reservation: CloseReservation,
        settlement: Option<&mut Settlement>,
    ) -> (Result<(), AcpFailure>, bool) {
        use agent_client_protocol::Error as RpcError;

        let deadline = self.conn.control_deadline(deadline);
        let cancel = self
            .turns
            .lock()
            .last_cancel
            .as_ref()
            .map(|ticket| ticket.published.clone());
        let mut proof = None;
        let result = tokio::time::timeout_at(deadline, async {
            #[cfg(test)]
            if let Some(bridge) = &self.conn.publications
                && let Some(entered) = bridge.close_started.lock().take()
            {
                let _ = entered.send(());
            }
            if let Some(mut published) = cancel {
                published
                    .wait_for(|published| *published)
                    .await
                    .map_err(|error| RpcError::from(acp::Error::into_internal_error(error)))?;
            }
            if self.conn.is_dead() || Instant::now() >= self.conn.control_deadline(deadline) {
                return Err(RpcError::request_cancelled());
            }
            #[cfg(test)]
            if let Some(bridge) = &self.conn.publications {
                bridge.close_submitted.store(true, Ordering::Release);
            }
            let close = self
                .cx
                .prepare_request(CloseSessionRequest::new(self.acp_id.clone()));
            if let Some(bridge) = &self.conn.publications {
                let handoff = bridge
                    .track_close(close.raw_id(), reservation, deadline)
                    .ok_or_else(RpcError::request_cancelled)?;
                let dispatch = handoff.dispatch_proof();
                if let Some(settlement) = settlement {
                    settlement.track_dispatch(Arc::clone(&dispatch));
                    settlement.outcome(SettlementOutcome::Close(
                        Err(AcpFailure {
                            reason: "ACP native close did not confirm an outcome".into(),
                            settled: false,
                        }),
                        deadline.into_std(),
                    ));
                }
                proof = Some(dispatch);
                return close.block_task().await;
            }
            #[cfg(test)]
            {
                let dispatch = Arc::new(DispatchProof::default());
                let _ = dispatch.start();
                proof = Some(dispatch);
                tokio::spawn(async move {
                    let _reservation = reservation;
                    close.block_task().await
                })
                .await
                .map_err(|error| RpcError::from(acp::Error::into_internal_error(error)))?
            }
            #[cfg(not(test))]
            Err(RpcError::request_cancelled())
        })
        .await;
        let dispatched = proof.is_some_and(|proof| !proof.suppress());
        let outcome = match result {
            Ok(Ok(_)) if Instant::now() < deadline => Ok(()),
            Ok(Ok(_)) => Err(AcpFailure {
                reason: "ACP session/close reply arrived after its deadline".into(),
                settled: true,
            }),
            Ok(Err(error)) => Err(live_close_rpc_failure(dispatched, &error)),
            Err(_) => {
                tracing::debug!("session/close timed out");
                Err(AcpFailure {
                    reason: "ACP session/close reply timed out".into(),
                    settled: !dispatched,
                })
            }
        };
        (outcome, dispatched)
    }

    /// Takes the secrets of the session out of a message with an id of the agent.
    fn clean(&self, mut text: String) -> String {
        if let Some(publications) = &self.conn.publications {
            publications.redact(&mut text);
        }
        text
    }

    fn cancel_turn(&self) {
        self.cancel_running(&mut self.turns.lock());
    }

    fn resume_forms(&self) {
        if let Some(held) = self.held.get() {
            held.resume_forms();
        }
    }

    fn release(&self) {
        self.release_wire();
        self.claim.lock().take();
    }

    fn release_wire(&self) {
        self.closed.store(true, Ordering::Release);
        let token = self.route_token.load(Ordering::Acquire);
        self.conn.router.unregister(self.acp_id.0.as_ref(), token);
        self.slot.lock().take();
    }

    fn mark_claim_closing(&self) {
        if let Some(claim) = self.claim.lock().as_ref() {
            claim.closing();
        }
    }

    fn fail_claim(&self, reason: String) {
        if self.journal.is_none()
            && let Some(claim) = self.claim.lock().as_mut()
        {
            claim.failed(reason);
        }
    }

    /// The floor of the agent process this session runs on (`Plan` once
    /// the slot is released, so nothing is raised in place then).
    fn process_floor(&self) -> PermissionMode {
        self.slot
            .lock()
            .as_ref()
            .map_or(PermissionMode::Plan, |slot| slot.floor())
    }

    /// Records that this session now runs in `mode`: its current mode, and
    /// the floor of its process (see `pool`).
    fn record_mode(&self, mode: PermissionMode) {
        *self.mode.lock() = mode;
        if let Some(slot) = self.slot.lock().as_ref() {
            slot.lower_floor(mode);
        }
    }

    /// Records in the native ref that the agent answered a prompt of this
    /// session (see [`PROMPTED`]). The new ref when that changed it.
    fn mark_prompted(&self) -> Option<NativeRef> {
        (!self.prompted.swap(true, Ordering::AcqRel)).then(|| self.native_ref())
    }

    fn check_open(&self) -> Result<(), HarnessError> {
        if self.closed.load(Ordering::Acquire)
            || self.closing.load(Ordering::Acquire)
            || self.conn.is_dead()
        {
            Err(HarnessError::Closed)
        } else {
            Ok(())
        }
    }

    fn quiescent(&self) -> bool {
        if !self.ready.load(Ordering::Acquire)
            || self.closing.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || self.turn_reserved.load(Ordering::Acquire)
        {
            return false;
        }
        self.pending.lock().requests.is_empty()
            && self
                .held
                .get()
                .is_none_or(|held| !held.permission_queued() && !held.form_queued())
            && self.config.try_lock().is_ok()
            && !self.conn.settings_fence.unsettled(self.acp_id.0.as_ref())
    }

    fn set_surface(
        &self,
        modes: Option<&acp::SessionModeState>,
        config_options: Option<Vec<SessionConfigOption>>,
    ) {
        *self.modes.lock() = derive_mode_surface(modes, config_options.as_deref());
        if let Some(options) = config_options {
            let mut cache = self.options.lock();
            cache.replied.clone_from(&options);
            cache.values = options;
        }
    }
}

/// Handle to an open ACP session. Cheap; every method enqueues.
pub struct AcpSession {
    shared: Arc<Shared>,
    tx: mpsc::Sender<Inbound>,
    refused: Arc<Refused>,
}

impl std::fmt::Debug for AcpSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcpSession")
            .field("agent", &self.shared.agent.id)
            .field("session", &self.shared.acp_id.0)
            .field("closed", &self.shared.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Drop for AcpSession {
    fn drop(&mut self) {
        self.shared.accept_close(CloseMode::Park, &self.tx);
    }
}

fn map_rpc_error(
    error: &agent_client_protocol::Error,
    method: &str,
    caps: &AgentCaps,
) -> HarnessError {
    if crate::connection::connection_closed(error) {
        return HarnessError::Closed;
    }
    let code = error.code.into();
    let text = crate::connection::agent_message(&error.message);
    if caps.routed {
        let message = crate::connection::routed_rpc_error(method, code);
        if error.code == ErrorCode::AUTH_REQUIRED {
            let hint = caps.login_hint.as_deref().unwrap_or("Sign in again.");
            HarnessError::Auth(format!("Authentication required; {message}; {hint}"))
        } else {
            HarnessError::Protocol(message)
        }
    } else if error.code == ErrorCode::AUTH_REQUIRED {
        let methods = if caps.auth_methods.is_empty() {
            "none listed".to_owned()
        } else {
            caps.auth_methods
                .iter()
                .map(|m| format!("{} ({})", m.id, m.name))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let hint = caps
            .login_hint
            .as_deref()
            .map(|h| format!("; {h}"))
            .unwrap_or_default();
        HarnessError::Auth(format!(
            "the agent requires authentication ({}); available methods: {methods}{hint}",
            fleet_core::private_paths::hide(text)
        ))
    } else {
        HarnessError::Protocol(format!(
            "{method}: {} (code {code})",
            fleet_core::private_paths::hide(text)
        ))
    }
}

/// Types a failed request of an open. A local cancel (-32800) is no refusal.
fn agent_refused(error: HarnessError) -> HarnessError {
    match error {
        HarnessError::Protocol(m) if !m.ends_with("(code -32800)") => HarnessError::AgentRefused(m),
        other => other,
    }
}

/// Names the requested mode, never the agent's. `is_fleet_reason` accepts the start.
fn no_mode(mode: PermissionMode) -> HarnessError {
    HarnessError::Protocol(format!(
        "ACP agent has no mode for the permission mode {mode:?}. Choose another permission mode."
    ))
}

fn invalid_routed_reply(method: &str, caps: &AgentCaps) -> HarnessError {
    let error = agent_client_protocol::Error::invalid_params();
    map_rpc_error(&error, method, caps)
}

fn live_close_rpc_failure(dispatched: bool, error: &agent_client_protocol::Error) -> AcpFailure {
    tracing::debug!(code = ?error.code, "session/close failed");
    AcpFailure {
        reason: "ACP session/close did not succeed".into(),
        settled: !dispatched,
    }
}

#[cfg(test)]
#[test]
fn dispatched_live_close_rpc_error_keeps_the_fence() {
    let error = agent_client_protocol::Error::internal_error();
    assert!(!live_close_rpc_failure(true, &error).settled);
    assert!(live_close_rpc_failure(false, &error).settled);
}

fn restore_failure(error: &HarnessError) -> AcpFailure {
    let reason = match error {
        HarnessError::Auth(_) => "ACP restore requires authentication",
        HarnessError::Timeout(_) => "ACP restore reply timed out",
        HarnessError::Closed | HarnessError::Io(_) => "ACP restore transport closed",
        HarnessError::Protocol(_) | HarnessError::AgentRefused(_) => {
            "ACP restore did not receive a valid success reply"
        }
        _ => "ACP restore was not confirmed",
    };
    AcpFailure {
        reason: reason.into(),
        settled: matches!(error, HarnessError::Auth(_)),
    }
}

async fn rpc<T>(
    timeout: Duration,
    method: &'static str,
    caps: &AgentCaps,
    request: impl std::future::Future<Output = Result<T, agent_client_protocol::Error>>,
) -> Result<T, HarnessError> {
    match tokio::time::timeout(timeout, request).await {
        Err(_) => Err(HarnessError::Timeout(method)),
        Ok(Err(error)) => Err(map_rpc_error(&error, method, caps)),
        Ok(Ok(value)) => Ok(value),
    }
}

/// Reserves room for one command. Cancel-safe: nothing changes until the
/// returned permit is used.
async fn reserve(tx: &mpsc::Sender<Inbound>) -> Result<mpsc::Permit<'_, Inbound>, HarnessError> {
    match tokio::time::timeout(ENQUEUE_BUDGET, tx.reserve()).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_)) => Err(HarnessError::Closed),
        Err(_) => Err(HarnessError::Timeout("session command queue")),
    }
}

async fn reserve_dispatch(
    tx: &mpsc::Sender<Inbound>,
) -> Result<mpsc::OwnedPermit<Inbound>, HarnessError> {
    match tokio::time::timeout(ENQUEUE_BUDGET, tx.clone().reserve_owned()).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_)) => Err(HarnessError::Closed.not_dispatched()),
        Err(_) => Err(HarnessError::Timeout("session command queue").not_dispatched()),
    }
}

fn notice_event(severity: Severity, code: &str, message: impl Into<String>) -> EventKind {
    EventKind::Notice {
        notice: Notice {
            severity,
            code: code.into(),
            message: message.into(),
            limit: None,
            compaction: None,
        },
    }
}

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

/// How a session comes into being.
enum Origin {
    New,
    /// Restore a conversation in place (`session/resume` or `session/load`).
    Continue(String),
    /// `session/fork` of the given session.
    Fork(String),
}

fn origin_of(spec: &SessionSpec, caps: &AgentCaps) -> Result<Origin, HarnessError> {
    let Some(native) = &spec.resume else {
        return Ok(Origin::New);
    };
    let id = native.id.clone().ok_or(HarnessError::Unsupported(
        "resume without a native session id",
    ))?;
    match &spec.resume_mode {
        ResumeMode::Continue if caps.can_resume() => Ok(Origin::Continue(id)),
        ResumeMode::Continue => Err(HarnessError::Unsupported(
            "the agent supports neither session/load nor session/resume",
        )),
        ResumeMode::Fork { at: None } if caps.fork => Ok(Origin::Fork(id)),
        ResumeMode::Fork { at: None } => Err(HarnessError::Unsupported(
            "the agent does not support session/fork",
        )),
        ResumeMode::Fork { at: Some(_) } => Err(HarnessError::Unsupported(
            "ACP session/fork cannot fork at a specific point",
        )),
    }
}

/// What the agent returned for a created/restored session.
struct Opened {
    id: acp::SessionId,
    modes: Option<acp::SessionModeState>,
    config_options: Option<Vec<SessionConfigOption>>,
    /// The model ids of the reply's `models` list (see [`rpc_with_variants`]).
    variants: Vec<String>,
    plan: Option<Box<fleet_core::AccountPlan>>,
}

/// The `NativeRef::extra` key that says the agent answered a prompt of the
/// session, so the agent must still know it. `agy` 1.5.13 lists a session
/// only after its first prompt, yet resumes one that had none (live, phase
/// 03): only a marked session is looked up in `session/list`.
const PROMPTED: &str = "prompted";

fn had_prompt(native: &NativeRef) -> bool {
    native.extra.get(PROMPTED) == Some(&serde_json::Value::Bool(true))
}

/// Most `session/list` pages read to find a session. A list longer than this
/// leaves the session unchecked (with a warning), not refused.
const LIST_PAGES: usize = 64;

/// Whether the agent's `session/list` names `id`; `None` when the pages ran
/// out first. No `cwd` filter: `agy` ignores it, and a moved session is
/// listed under its old folder.
async fn listed(launch: &Launch, id: &str) -> Result<Option<bool>, HarnessError> {
    let mut cursor = None;
    for _ in 0..LIST_PAGES {
        let request = launch
            .conn
            .while_alive(|| {
                launch
                    .cx
                    .send_request(acp::ListSessionsRequest::new().cursor(cursor))
            })
            .ok_or(HarnessError::Closed)?;
        let page = rpc(
            launch.tuning.new_session_timeout,
            "session/list",
            &launch.caps,
            request.block_task(),
        )
        .await
        .map_err(agent_refused)?;
        if page.sessions.iter().any(|s| s.session_id.0.as_ref() == id) {
            return Ok(Some(true));
        }
        let Some(next) = page.next_cursor else {
            return Ok(Some(false));
        };
        cursor = Some(next);
    }
    Ok(None)
}

/// Like [`rpc`] for `session/new`, `load` and `resume`, but also returns the
/// model ids of the reply's `models` list, which the typed schema drops.
/// `agy` names every model-and-effort pair there (`gemini-3.8-flash-low`),
/// the only place it tells which efforts each model has.
async fn rpc_with_variants<R: serde::de::DeserializeOwned>(
    launch: &Launch,
    method: &'static str,
    request: &impl serde::Serialize,
    mut restore: Option<RestoreRequest<'_>>,
) -> Result<(R, Vec<String>), HarnessError> {
    let message = agent_client_protocol::UntypedMessage::new(method, request)
        .map_err(|e| HarnessError::Protocol(format!("{method}: {}", e.message)))?;
    let request = launch.cx.prepare_request(message);
    let _handoff = if let Some(restore) = restore.as_mut() {
        let bridge = launch
            .conn
            .publications
            .as_deref()
            .ok_or(HarnessError::Closed)?;
        let claim = restore.slot.restore_claim().ok_or(HarnessError::Closed)?;
        let handoff = bridge
            .track_restore(request.raw_id(), claim)
            .ok_or(HarnessError::Closed)?;
        if let Some(settlement) = restore.settlement.as_mut() {
            settlement.track_dispatch(handoff.dispatch_proof());
            settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                reason: "ACP restore did not confirm an outcome".into(),
                settled: false,
            })));
        }
        Some(handoff)
    } else {
        None
    };
    check_admission(launch.open_check.as_ref())?;
    let reply: serde_json::Value = rpc(
        launch.tuning.new_session_timeout,
        method,
        &launch.caps,
        request.block_task(),
    )
    .await
    .map_err(agent_refused)?;
    let variants = reply
        .pointer("/models/availableModels")
        .and_then(serde_json::Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(|m| m.get("modelId")?.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let reply = serde_json::from_value(reply).map_err(|error| {
        if launch.caps.routed {
            return agent_refused(invalid_routed_reply(method, &launch.caps));
        }
        let mut message = format!("{method}: {error}");
        if let Some(publications) = &launch.conn.publications {
            publications.redact(&mut message);
        }
        HarnessError::AgentRefused(message)
    })?;
    if let Some(restore) = restore {
        restore.slot.confirm_restore();
        if let Some(settlement) = restore.settlement {
            settlement.outcome(SettlementOutcome::Open(Ok(())));
        }
    }
    Ok((reply, variants))
}

/// Everything that is the same however the session is created.
struct Launch {
    owner: fleet_core::SessionId,
    build_check: Option<OpenCheck>,
    open_check: Option<OpenCheck>,
    authority: Option<AuthorityEpoch>,
    conn: Arc<Connection>,
    cx: Cx,
    caps: AgentCaps,
    agent: Arc<AcpAgentConfig>,
    tuning: Tuning,
    sink: EventSink,
    created_mode: PermissionMode,
}

#[derive(Default)]
struct Attachment<'a> {
    resume: Option<&'a NativeRef>,
    claim: Option<Claim>,
    journal: Option<BoundJournal>,
    startup_effort_turn: Option<TurnId>,
}

impl Launch {
    fn native_ref(&self, id: &acp::SessionId) -> NativeRef {
        NativeRef {
            id: Some(id.to_string()),
            extra: serde_json::json!({
                "agent": self.agent.id.as_str(),
                "agent_version": self.agent.version,
            }),
        }
    }

    fn watch_open_model_choice(&self, native: &str) {
        let fence = Arc::clone(&self.conn.settings_fence);
        let native = native.to_owned();
        self.sink
            .watch_open_model_choice(ModelChoiceFence::new(move || fence.unsettled(&native)));
    }

    fn restore_uses_resume(&self) -> bool {
        #[cfg(feature = "live")]
        if self.agent.force_session_load {
            return false;
        }
        self.caps.resume
    }

    /// Registers the route, builds the handle and starts the actor.
    /// Synchronous on purpose: nothing may be awaited between registering
    /// the route and the actor starting to drain it.
    fn attach_owned(
        &self,
        id: &acp::SessionId,
        slot: Slot,
        tx: &mpsc::Sender<Inbound>,
        rx: mpsc::Receiver<Inbound>,
        discard_load_replay: bool,
        attachment: Attachment<'_>,
    ) -> Result<Arc<AcpSession>, HarnessError> {
        let Attachment {
            resume,
            claim,
            journal,
            startup_effort_turn,
        } = attachment;
        let slot = Arc::new(slot);
        let (stall_tx, stall_rx) = watch::channel(false);
        let mut native = self.native_ref(id);
        if let Some(claim) = &claim {
            native.extra[fleet_core::acp_lifecycle::NAMESPACE_FIELD] =
                serde_json::json!(&claim.key().namespace);
        }
        let shared = Arc::new(Shared {
            owner: self.owner,
            build_check: self.build_check.clone(),
            acp_id: id.clone(),
            cx: self.cx.clone(),
            conn: Arc::clone(&self.conn),
            agent: Arc::clone(&self.agent),
            caps: self.caps.clone(),
            native,
            prompted: AtomicBool::new(false),
            guard: (self.conn.prompts.reattachable() || PromptGuard::has_snapshot(resume))
                .then(|| PromptGuard::new(&self.conn.prompts, resume)),
            prompt_tickets: Mutex::default(),
            pending: OpenRequests::default(),
            loss_resolutions: Mutex::default(),
            sink: self.sink.clone(),
            held: OnceLock::new(),
            modes: Mutex::new(ModeSurface::default()),
            options: Mutex::new(SessionOptions {
                startup_effort_turn,
                ..SessionOptions::default()
            }),
            config: tokio::sync::Mutex::new(()),
            urgent: Mutex::default(),
            urgent_ready: tokio::sync::Notify::new(),
            opened: OnceLock::new(),
            open_model_report: Mutex::default(),
            open_model_failure: OnceLock::new(),
            defer_model_choice_release: AtomicBool::new(false),
            created_mode: self.created_mode,
            mode: Mutex::new(self.created_mode),
            tuning: self.tuning,
            turns: Mutex::new(TurnState {
                automatic: self.created_mode == PermissionMode::FullAccess,
                agy_permissions: self.agent.id == ANTIGRAVITY_ID,
                opening: true,
                ..TurnState::default()
            }),
            history_closed_turn: Mutex::default(),
            history_started_turn: Mutex::default(),
            history_latest_fork: Mutex::default(),
            ready: AtomicBool::new(false),
            turn_reserved: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            requested_close: OnceLock::new(),
            close_started: OnceLock::new(),
            close_ready: tokio::sync::Notify::new(),
            closed: AtomicBool::new(false),
            route_token: AtomicU64::new(0),
            slot: Mutex::new(Some(Arc::clone(&slot))),
            claim: Mutex::new(claim),
            journal,
            unresolved_open: AtomicBool::new(false),
            acp_exit: Mutex::default(),
        });
        let on_stall = stall_action(&shared, stall_tx);
        let weak = Arc::downgrade(&shared);
        let on_loss = Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.settle_connection_loss();
            }
        });
        let registration = slot.register_native(id.0.as_ref(), |native| {
            self.conn
                .router
                .register_with_stall_token(
                    id.0.as_ref(),
                    tx.clone(),
                    on_stall,
                    on_loss,
                    native,
                    discard_load_replay,
                )
                .map_err(|_| HarnessError::Busy)
        })?;
        shared
            .route_token
            .store(registration.token, Ordering::Release);
        let _ = shared.held.set(registration.held.clone());
        let weak = Arc::downgrade(&shared);
        self.conn.router.set_quiescent(
            id.0.as_ref(),
            registration.token,
            Arc::new(move || weak.upgrade().is_some_and(|shared| shared.quiescent())),
        );
        let session = Arc::new(AcpSession {
            shared: Arc::clone(&shared),
            tx: tx.clone(),
            refused: Arc::clone(&registration.refused),
        });
        let (form_cancel_tx, form_cancel_rx) = form_cancel_channel();
        let actor = Actor {
            shared,
            sink: self.sink.clone(),
            norm: Normalizer::default(),
            noted_prompt_work: false,
            out: Output {
                raw: Vec::with_capacity(8),
                ..Output::default()
            },
            awaiting_response: Vec::new(),
            local_ends: HashSet::new(),
            tuning: self.tuning,
            cancel_deadline: None,
            compact_deadline: None,
            defer_flush: false,
            withdrawal_reported: false,
            idle_flush: None,
            last_context: None,
            last_context_window: None,
            usage_attribution: (None, None),
            reported_mode: Some(self.created_mode),
            pending_mode: None,
            pending_commands: None,
            refused: Arc::clone(&registration.refused),
            compact_available: false,
            form_cancel_tx,
            form_cancel_rx,
        };
        tokio::spawn(actor.run(rx, self.conn.subscribe_lost(), stall_rx));
        Ok(session)
    }

    #[cfg(test)]
    fn attach(
        &self,
        id: &acp::SessionId,
        slot: Slot,
        tx: &mpsc::Sender<Inbound>,
        rx: mpsc::Receiver<Inbound>,
        discard_load_replay: bool,
        resume: Option<&NativeRef>,
    ) -> Result<Arc<AcpSession>, HarnessError> {
        self.attach_owned(
            id,
            slot,
            tx,
            rx,
            discard_load_replay,
            Attachment {
                resume,
                ..Attachment::default()
            },
        )
    }
}

/// What happens when this session's route is dropped for a stalled consumer:
/// the owner fails the session without waiting in the dispatch loop.
fn stall_action(shared: &Arc<Shared>, stalled: watch::Sender<bool>) -> StallAction {
    let shared = Arc::downgrade(shared);
    Arc::new(move |token| {
        if let Some(shared) = shared.upgrade() {
            tracing::warn!(
                session = %shared.owner,
                "session input backlog exceeded its bounds; dropping its route"
            );
            drop(shared.start_stalled_close(token));
        }
        stalled.send_replace(true);
    })
}

pub(crate) struct Ownership {
    pub(crate) lifecycle: Arc<Lifecycle>,
    pub(crate) namespace: Namespace,
    pub(crate) claim: Option<Claim>,
    pub(crate) generation: Option<[u8; 16]>,
    pub(crate) fork: Option<ForkOpen>,
    pub(crate) ingress: Option<NewGuard>,
    pub(crate) open_deadline: Instant,
}

pub(crate) struct ForkOpen {
    pub(crate) claim: Arc<ForkClaim>,
    pub(crate) journal: Option<BoundJournal>,
}

#[cfg(test)]
pub(crate) async fn open_test_session(
    slot: Slot,
    spec: SessionSpec,
    sink: EventSink,
    tuning: Tuning,
    prepared: Prepared,
) -> Result<Arc<AcpSession>, HarnessError> {
    let namespace = Namespace {
        agent: slot.connection().agent.id.to_string(),
        store: fleet_core::acp_lifecycle::NativeStore::Primary,
    };
    let open_deadline = Instant::now() + tuning.new_session_timeout;
    let lifecycle = Arc::new(Lifecycle::default());
    let (claim, ingress) = match spec.resume.as_ref().and_then(|native| native.id.clone()) {
        Some(native_id) => (
            Some(
                lifecycle
                    .restore(
                        NativeKey {
                            namespace: namespace.clone(),
                            native_id,
                        },
                        open_deadline,
                    )
                    .await?,
            ),
            None,
        ),
        None => (
            None,
            Some(
                slot.connection()
                    .router
                    .begin_new(open_deadline, None)
                    .await?,
            ),
        ),
    };
    open(
        slot,
        spec,
        sink,
        tuning,
        prepared,
        Ownership {
            lifecycle,
            namespace,
            claim,
            generation: None,
            fork: None,
            ingress,
            open_deadline,
        },
    )
    .await
}

/// Opens (or resumes, or forks) a session on the slot's connection.
pub(crate) async fn open(
    slot: Slot,
    spec: SessionSpec,
    sink: EventSink,
    tuning: Tuning,
    prepared: Prepared,
    ownership: Ownership,
) -> Result<Arc<AcpSession>, HarnessError> {
    let conn = Arc::clone(slot.connection());
    let up = conn.wait_ready().await?;
    let cwd = std::path::absolute(&spec.cwd)?;
    let launch = Launch {
        owner: spec.session,
        build_check: spec.check_open.clone(),
        open_check: spec.launch_check(),
        authority: spec.open_authority.as_ref().map(|(epoch, _)| epoch.clone()),
        cx: up.cx.clone(),
        caps: up.caps.clone(),
        agent: Arc::clone(&conn.agent),
        conn,
        tuning,
        sink,
        created_mode: spec.permission_mode,
    };

    let mut events: Vec<HarnessEvent> = Vec::new();
    let mcp_servers = build_mcp_servers(&spec, &launch.caps, &mut events);
    let origin = origin_of(&spec, &launch.caps)?;
    let restoring = matches!(origin, Origin::Continue(_));
    let creating = matches!(origin, Origin::New);
    let load = !launch.restore_uses_resume();
    let restore_route_error = || {
        let method = if load {
            "session/load"
        } else {
            "session/resume"
        };
        HarnessError::Protocol(format!("{method}: ACP route closed during restore"))
    };
    let (meta, dirs) =
        plugin_injection(&spec, &launch.agent, &launch.caps, &mut events, prepared).await?;
    let meta = system_prompt_meta(meta, &spec, &launch.caps, &origin, &mut events);
    let (tx, rx) = mpsc::channel::<Inbound>(SESSION_INBOX);
    let required = launch.agent.require_model;
    let startup_effort_check = if required && launch.agent.antigravity_preset.is_some() {
        spec.startup_effort_check
    } else {
        StartupEffortCheck::None
    };
    let startup_effort_turn = match startup_effort_check {
        StartupEffortCheck::FirstPrompt(turn) => Some(turn),
        _ => None,
    };
    let chosen = required && spec.model_hold.as_ref().is_some_and(|hold| hold.chosen);
    let bound = |claim: &Claim| {
        spec.acp_journal.as_ref().map(|journal| BoundJournal {
            journal: Arc::clone(journal),
            session: spec.session,
            key: claim.key().clone(),
            generation: ownership.generation,
        })
    };
    // Log after the ingress guard has dropped, including on cancellation.
    let mut new_step;
    let mut ingress = None;

    // A new session shows the agent's own defaults; a loaded or forked one
    // shows the selection it carries over.
    let defaults_known = matches!(origin, Origin::New);
    let (session, close_remote, variants, plan, selects_known) = match origin {
        Origin::New | Origin::Fork(_) => {
            // No id until the response: early updates are staged and handed
            // over at registration.
            let mut guard = ownership
                .ingress
                .ok_or(HarnessError::Unsupported("ACP provisional ingress"))?;
            if let Origin::Fork(source) = &origin
                && (launch.conn.prompts.pending(source)
                    || spec.resume.as_ref().is_some_and(|native| {
                        PromptGuard::new(&launch.conn.prompts, Some(native)).pending(source)
                    }))
            {
                guard.reject(ownership.open_deadline, None).await?;
                return Err(HarnessError::Unavailable(
                    "ACP source still has native input pending; retry once it settles".into(),
                ));
            }
            let new_attempt = if let (Origin::New, Some(journal)) = (&origin, &spec.acp_journal) {
                let attempt = fleet_core::OperationId::new();
                tokio::time::timeout_at(
                    guard.deadline().min(Instant::now() + STORE_TIMEOUT),
                    journal.reserve_new(attempt, &ownership.namespace, spec.endpoint_id),
                )
                .await
                .map_err(|_| HarnessError::Timeout("reserve ACP native open"))??;
                Some(attempt)
            } else {
                None
            };
            let fork_source = ownership.fork.as_ref();
            let mut fork_settlement = if let Some(fork) = fork_source
                && let Some(journal) = fork.journal.as_ref()
            {
                Some(journal.begin_fork().await?)
            } else {
                None
            };
            let fork_intent = fork_source.and_then(|fork| {
                Some((
                    fork.journal.as_ref()?,
                    fork_settlement.as_ref()?.attempt(),
                    &fork.claim,
                ))
            });
            let late_fork = fork_intent.map(|(source, attempt, _)| {
                let completed = CancellationToken::new();
                let finish = completed.clone().drop_guard();
                let conn = Arc::clone(&launch.conn);
                guard.defer_retirement(move || {
                    if completed.is_cancelled() {
                        return false;
                    }
                    conn.retire();
                    true
                });
                Arc::new(LateFork {
                    source: source.clone(),
                    attempt,
                    lifecycle: Arc::clone(&ownership.lifecycle),
                    _finish: finish,
                    _pin: source.journal.pin_attempt(attempt),
                })
            });
            new_step = creating.then(|| OpenStep::new("session/new", spec.session));
            let result = tokio::time::timeout_at(guard.deadline(), async {
                guard.confirm_ingress()?;
                match &origin {
                    Origin::Fork(source) => {
                        spec.ensure_can_open()?;
                        let proof = Arc::new(DispatchProof::default());
                        if let Some(settlement) = &mut fork_settlement {
                            settlement.track_dispatch(Arc::clone(&proof));
                            settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                                reason: "ACP fork did not confirm an outcome".into(),
                                settled: false,
                            })));
                        }
                        fork_session(
                            &launch,
                            &cwd,
                            mcp_servers,
                            meta,
                            &dirs,
                            slot,
                            ForkDispatch {
                                source,
                                guard: &guard,
                                late: late_fork.clone(),
                                proof,
                            },
                        )
                        .await
                    }
                    _ => Ok((
                        new_session(&launch, &cwd, mcp_servers, meta, &dirs, &guard).await?,
                        slot,
                    )),
                }
            })
            .await
            .unwrap_or(Err(HarnessError::Timeout("ACP provisional native reply")));
            if let Some(step) = &mut new_step {
                step.record(&result);
            }
            let (opened, mut slot) = match result {
                Ok(opened) => opened,
                Err(error) => {
                    if let Some(settlement) = &mut fork_settlement {
                        if !settlement.is_unsent() {
                            settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                                reason: error.to_string(),
                                settled: matches!(error, HarnessError::Auth(_)),
                            })));
                        }
                        let _ = settlement.commit(Instant::now() + STORE_TIMEOUT).await;
                    }
                    if matches!(error, HarnessError::Busy) {
                        guard.reject(ownership.open_deadline, None).await?;
                    }
                    return Err(error);
                }
            };
            let returned_id = opened.id.0.as_ref();
            let source_returned = matches!(&origin, Origin::Fork(source) if source == returned_id);
            if let Some(settlement) = &mut fork_settlement {
                let reason = if source_returned {
                    "fork response returned the source session id"
                } else {
                    "ACP fork returned a child; its discard is not confirmed"
                };
                settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                    reason: reason.into(),
                    settled: source_returned,
                })));
            } else {
                guard.confirm_ingress()?;
            }
            let claim = if source_returned {
                Err(HarnessError::Protocol(
                    "fork response returned the source session id".into(),
                ))
            } else {
                slot.bind_target(returned_id).and_then(|()| {
                    ownership.lifecycle.created(NativeKey {
                        namespace: ownership.namespace,
                        native_id: opened.id.to_string(),
                    })
                })
            };
            let claim = match claim {
                Ok(claim) => claim,
                Err(error) => {
                    if !source_returned {
                        launch.conn.exclude_fresh_placement();
                    }
                    let drained = guard
                        .reject(ownership.open_deadline, Some(returned_id))
                        .await;
                    if let Some(settlement) = &mut fork_settlement
                        && !matches!(&error, HarnessError::Closed)
                    {
                        settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                            reason: error.to_string(),
                            settled: true,
                        })));
                        let _ = settlement.commit(Instant::now() + STORE_TIMEOUT).await;
                    }
                    drained?;
                    return Err(error);
                }
            };
            let mut journal = bound(&claim);
            if let Some((source, attempt, source_claim)) = fork_intent
                && let Some(settlement) = &mut fork_settlement
                && let Some(late) = late_fork
            {
                let checked = async {
                    guard.confirm_ingress()?;
                    tokio::time::timeout_at(
                        guard.deadline().min(Instant::now() + STORE_TIMEOUT),
                        source
                            .journal
                            .check_fork_target(&source.key, attempt, claim.key()),
                    )
                    .await
                    .map_err(|_| HarnessError::Timeout("check ACP fork target"))??;
                    guard.confirm_ingress()
                }
                .await;
                if let Err(error) = checked {
                    let collision = matches!(&error, HarnessError::Unavailable(reason) if reason == BINDING_CONFLICT);
                    if collision {
                        launch.conn.exclude_fresh_placement();
                    }
                    let _ = guard
                        .reject(ownership.open_deadline, Some(returned_id))
                        .await;
                    let discard = if collision {
                        Err(HarnessError::Unavailable(BINDING_CONFLICT.into()))
                    } else {
                        late.discard_claimed(
                            &slot,
                            &launch.cx,
                            opened.id,
                            claim.key(),
                            &launch.sink,
                            launch.caps.close.then_some(launch.tuning.close_timeout),
                        )
                        .await
                    };
                    match discard {
                        Ok(()) => settlement.disarm(),
                        Err(HarnessError::Unavailable(reason)) if reason == BINDING_CONFLICT => {
                            launch.conn.exclude_fresh_placement();
                            settlement.outcome(SettlementOutcome::Open(Err(AcpFailure {
                                reason,
                                settled: true,
                            })));
                            let _ = settlement.commit(Instant::now() + STORE_TIMEOUT).await;
                        }
                        Err(_) => {
                            let _ = settlement.commit(Instant::now() + STORE_TIMEOUT).await;
                        }
                    }
                    return Err(error);
                }
                let source_claim = Arc::clone(source_claim);
                let current = source_claim.publication_check(ownership.open_deadline);
                source.journal.stage_fork(
                    &source.key,
                    attempt,
                    Box::new(move |claim| {
                        let _held = &source_claim;
                        current(claim)
                    }),
                )?;
                settlement.disarm();
            } else if let (Some(journal), Some(attempt)) = (&mut journal, new_attempt) {
                let mut native = launch.native_ref(&opened.id);
                native.extra[fleet_core::acp_lifecycle::NAMESPACE_FIELD] =
                    serde_json::json!(&journal.key.namespace);
                let binding = tokio::time::timeout_at(
                    guard.deadline().min(Instant::now() + STORE_TIMEOUT),
                    journal.journal.publish_new(attempt, &journal.key, native),
                )
                .await
                .map_err(|_| HarnessError::Timeout("publish ACP native identity"))?;
                let binding = match binding {
                    Ok(binding) => binding,
                    Err(error) => {
                        if matches!(&error, HarnessError::Unavailable(reason) if reason == BINDING_CONFLICT)
                        {
                            launch.conn.exclude_fresh_placement();
                        }
                        guard
                            .reject(ownership.open_deadline, Some(returned_id))
                            .await?;
                        return Err(error);
                    }
                };
                journal.generation = Some(binding.generation);
            } else if let Some(fork) = fork_source
                && !fork.claim.publication_check(guard.deadline())(&|| true)
            {
                return Err(HarnessError::Unavailable(
                    "ACP fork source changed before publication; retry".into(),
                ));
            }
            if chosen {
                launch.watch_open_model_choice(returned_id);
            }
            let session = launch.attach_owned(
                &opened.id,
                slot,
                &tx,
                rx,
                false,
                Attachment {
                    resume: None,
                    claim: Some(claim),
                    journal,
                    startup_effort_turn,
                },
            )?;
            ingress = Some(guard);
            let selects_known = opened.config_options.is_some();
            session
                .shared
                .set_surface(opened.modes.as_ref(), opened.config_options);
            (session, true, opened.variants, opened.plan, selects_known)
        }
        Origin::Continue(id) => {
            if chosen {
                launch.watch_open_model_choice(&id);
            }
            // `session/load` of an id the agent does not know succeeds with
            // an empty session (`agy` 1.5.13): check a session that had a
            // prompt against the agent's list first.
            let prompted = spec.resume.as_ref().is_some_and(had_prompt);
            let verify_load = spec.acp_journal.is_some() && !launch.restore_uses_resume();
            if verify_load && !launch.caps.list {
                return Err(HarnessError::RestoreRefused(Box::new(
                    HarnessError::Unsupported("ACP load without native session existence checking"),
                )));
            }
            if (prompted || verify_load) && launch.caps.list {
                let listed = listed(&launch, &id).await.map_err(|error| {
                    if verify_load {
                        HarnessError::RestoreRefused(Box::new(error))
                    } else {
                        error
                    }
                })?;
                match listed {
                    Some(true) => {}
                    Some(false) => {
                        let error = HarnessError::Protocol(format!(
                            "{SESSION_UNLISTED} (it is not in session/list); \
                             restoring it would start an empty conversation"
                        ));
                        return Err(if verify_load {
                            HarnessError::RestoreRefused(Box::new(error))
                        } else {
                            error
                        });
                    }
                    None if verify_load => {
                        return Err(HarnessError::RestoreRefused(Box::new(
                            HarnessError::Unavailable(
                                "ACP session/list did not confirm that the native session exists"
                                    .into(),
                            ),
                        )));
                    }
                    None => events.push(HarnessEvent::Event(notice_event(
                        Severity::Warning,
                        "session_unchecked",
                        format!(
                            "the session was not found in the first {LIST_PAGES} pages of \
                             session/list; restoring it unchecked"
                        ),
                    ))),
                }
            }
            // Known id: the actor must already be draining when the agent
            // replays history ahead of the `session/load` response.
            let id = acp::SessionId::new(id);
            let journal = ownership.claim.as_ref().and_then(bound);
            let session = launch.attach_owned(
                &id,
                slot,
                &tx,
                rx,
                load && !tuning.emit_replay,
                Attachment {
                    resume: spec.resume.as_ref(),
                    claim: ownership.claim,
                    journal,
                    startup_effort_turn,
                },
            )?;
            let mut restore_settlement = if let Some(journal) = &session.shared.journal {
                session
                    .shared
                    .unresolved_open
                    .store(true, Ordering::Release);
                match journal.begin_restore().await {
                    Ok(settlement) => Some(settlement),
                    Err(error) => {
                        session.abort(false).await;
                        return Err(HarnessError::RestoreRefused(Box::new(error)));
                    }
                }
            } else {
                None
            };
            if prompted {
                session.shared.mark_prompted();
            }
            let restore_slot = session
                .shared
                .slot
                .lock()
                .clone()
                .ok_or(HarnessError::Closed)?;
            let restored = resume_session(
                &launch,
                &cwd,
                mcp_servers,
                meta,
                &dirs,
                &id,
                RestoreRequest {
                    slot: &restore_slot,
                    settlement: restore_settlement.as_mut(),
                },
            )
            .await;
            drop(restore_slot);
            if let Some(settlement) = &mut restore_settlement {
                let unsent = settlement.is_unsent();
                if let Err(error) = &restored
                    && !unsent
                {
                    session
                        .shared
                        .fail_claim("ACP restore did not settle successfully".into());
                    settlement.outcome(SettlementOutcome::Open(Err(restore_failure(error))));
                }
                if let Err(error) = settlement.commit(Instant::now() + STORE_TIMEOUT).await {
                    session.abort(false).await;
                    return Err(HarnessError::RestoreRefused(Box::new(error)));
                }
            }
            let (variants, plan, selects_known) = match restored {
                Ok(opened) if session.with_live_restore_route(|| ()).is_some() => {
                    let selects_known = opened.config_options.is_some();
                    session
                        .shared
                        .set_surface(opened.modes.as_ref(), opened.config_options);
                    (opened.variants, opened.plan, selects_known)
                }
                result => {
                    let error = result.err().unwrap_or_else(restore_route_error);
                    session.abort(false).await;
                    return Err(restore_attach_error(&session, error));
                }
            };
            (session, false, variants, plan, selects_known)
        }
    };

    // Settings. Failing here ends the session before anyone saw it.
    let mut advertised = Advertised::of(
        &session.shared.options.lock().values,
        &variants,
        defaults_known,
    );
    if !selects_known {
        advertised.selects = None;
    }
    // Only the shown names: a choice sends the agent's own id.
    let models = advertised.models.iter_mut().map(|model| &mut model.name);
    let selects = advertised.selects.iter_mut().flatten().flat_map(|select| {
        let values = select.values.iter_mut().map(|value| &mut value.name);
        std::iter::once(&mut select.name).chain(values)
    });
    for name in models.chain(selects) {
        *name = session.shared.clean(std::mem::take(name));
    }
    let _ = session.shared.opened.set(advertised);
    let native = session.native_ref();
    events.insert(0, HarnessEvent::NativeRef(native));
    let mut live_caps = capabilities_for(&launch.agent, Some(&launch.caps));
    live_caps.reasoning_effort = session.advertised().effort;
    // A guarded session confirms every prompt; a mid-turn message could not
    // be confirmed when it is sent, so the caller must send it again after
    // the turn.
    if required {
        live_caps.steer_mid_turn = false;
    } else if launch.caps.steer {
        live_caps.steer_mid_turn = true;
    }
    live_caps.account_plan = plan;
    events.insert(1, HarnessEvent::Capabilities(live_caps));
    let reject_open = async |error| {
        if restoring && session.shared.journal.is_some() {
            session.abort(false).await;
            restore_attach_error(&session, error)
        } else if creating && session.shared.journal.is_some() {
            session.abandon_acp_open();
            if let Some(slot) = session.shared.slot.lock().as_ref() {
                slot.retire_when_idle();
            }
            session.abort(false).await;
            error
        } else {
            session.abort(close_remote).await;
            error
        }
    };
    if let Some(choice) = spec.select.as_deref() {
        if !choice.offered_by(&session.advertised().selects.unwrap_or_default()) {
            return Err(reject_open(select_error().not_dispatched()).await);
        }
        let has_primary = {
            let mut options = session.shared.options.lock();
            options.select.clone_from(&spec.select);
            options.select_offered = isolate(&mut options.values, choice);
            if required {
                isolate(&mut options.replied, choice);
            }
            current_of(&options.replied, Named::Model).is_some()
        };
        if required && !has_primary {
            return Err(reject_open(select_error().not_dispatched()).await);
        }
    }
    let deadline = ownership.open_deadline;
    let mut _early = None;
    if let Some(guard) = ingress.take_if(|_| spec.select.is_some()) {
        #[cfg(feature = "test-support")]
        let deadline = session.shared.agent.select_deadline.unwrap_or(deadline);
        match guard.finish(deadline).await {
            Ok(guard) => _early = Some(guard),
            Err(error) => return Err(reject_open(error.not_dispatched()).await),
        }
    }
    let mode = session.enforce_initial_mode(&spec, deadline, &mut events);
    if let Err(error) = mode.await {
        return Err(reject_open(error).await);
    }
    // A named model and effort: an agent with `require_model` applies and
    // confirms them before every prompt (a resume or load resets `agy`'s);
    // any other agent gets them now, and a warning when they do not take.
    let model = spec
        .endpoint
        .as_ref()
        .and_then(|e| e.model_override.clone())
        .or_else(|| spec.model.clone());
    let named = [
        (Named::Model, model.as_deref()),
        (Named::Effort, spec.reasoning_effort.as_deref()),
    ];
    for (what, wanted) in named {
        let Some(wanted) = wanted else { continue };
        if required {
            // The row's wanted id (the one source of truth), applied and
            // confirmed before each prompt.
            *session.shared.options.lock().want(what) = Some(wanted.to_owned());
        } else {
            let select = spec.select.as_deref();
            let setting = session.apply_named(what, wanted, select, deadline, &mut events);
            if let Err(error) = setting.await {
                return Err(reject_open(error).await);
            }
        }
    }
    // Owner Q4, option (b): a guarded session that names no model runs on
    // the model the agent reports at open. It becomes the wanted model, and
    // the daemon records it on the row, so a later resume (which resets
    // `agy`) applies and confirms it again.
    // Only at `session/new`: after a resume, load or fork `agy` reports its
    // reset default, which is never adopted (the row's wanted model applies;
    // with none, every prompt is refused until the person chooses one).
    let mut model_report = if required && let Some(hold) = &spec.model_hold {
        Some(session.reopen_hold(hold).await)
    } else if required && model.is_none() && defaults_known {
        let adopted = {
            let mut options = session.shared.options.lock();
            let current = current_of(&options.replied, Named::Model).map(str::to_owned);
            options.want_model.clone_from(&current);
            current
        };
        adopted.map(|adopted| HarnessEvent::ModelFault {
            origin: ModelReportOrigin::Open,
            revision: launch.sink.model_revision(),
            standing: false,
            running: Some(adopted.into()),
            running_effort: spec.reasoning_effort.clone(),
            reason: None,
        })
    } else {
        None
    };
    if let Some(choice) = spec.select.as_deref() {
        #[cfg(feature = "test-support")]
        wait_select_update(session.shared.agent.select_update.as_ref()).await;
        let deadline = ownership.open_deadline.min(Instant::now() + CONFIRM_BUDGET);
        let apply = async {
            let _config = session.config_lock(deadline).await?;
            let (done, reply) = oneshot::channel();
            let barrier = Inbound::Cmd(Cmd::SelectBarrier(done));
            session.tx.send(barrier).await.ok()?;
            reply.await.ok()?;
            let reply = session
                .select_config(
                    choice,
                    Some(Named::Model),
                    &choice.id,
                    &choice.value,
                    deadline,
                )
                .await
                .ok()?
                .ok()?;
            confirmed_select(&reply, choice).then_some(())
        };
        if !matches!(tokio::time::timeout_at(deadline, apply).await, Ok(Some(()))) {
            return Err(reject_open(select_error().not_dispatched()).await);
        }
    }
    if creating && startup_effort_check == StartupEffortCheck::Open {
        let deadline = ownership.open_deadline.min(Instant::now() + CONFIRM_BUDGET);
        match session.confirm_startup_effort(deadline).await {
            Ok(Some(hold)) => model_report = Some(hold),
            Ok(None) => {}
            Err(error) => return Err(reject_open(error).await),
        }
    }
    if let Some(report) = model_report {
        *session.shared.open_model_report.lock() = Some(Box::new(report.clone()));
        events.push(report);
    }
    let _admission = if let Some(ingress) = ingress {
        Some(ingress.finish(ownership.open_deadline).await?)
    } else {
        None
    };
    #[cfg(test)]
    if restoring
        && launch.conn.publications.as_ref().is_some_and(|wire| {
            wire.disconnect_before_restore_init
                .swap(false, Ordering::AcqRel)
        })
    {
        launch.conn.mark_dead();
    }
    let permit = tokio::time::timeout(launch.conn.router.stall_timeout(), reserve(&session.tx))
        .await
        .unwrap_or(Err(HarnessError::Timeout(
            "deliver ACP session initialization",
        )))
        .map_err(|error| {
            if restoring {
                restore_attach_error(&session, error)
            } else {
                error
            }
        })?;
    if restoring {
        if session
            .with_live_restore_route(|| permit.send(Inbound::Cmd(Cmd::Init(events))))
            .is_none()
        {
            session.abort(false).await;
            return Err(restore_attach_error(&session, restore_route_error()));
        }
    } else {
        permit.send(Inbound::Cmd(Cmd::Init(events)));
    }
    if restoring && session.with_live_restore_route(|| ()).is_none() {
        session.abort(false).await;
        return Err(restore_attach_error(&session, restore_route_error()));
    }
    if session.shared.check_open().is_ok()
        && session
            .shared
            .claim
            .lock()
            .as_ref()
            .is_none_or(Claim::opened)
    {
        session
            .shared
            .unresolved_open
            .store(false, Ordering::Release);
        session.shared.ready.store(true, Ordering::Release);
        Ok(session)
    } else if restoring {
        Err(restore_attach_error(&session, HarnessError::Closed))
    } else {
        Err(HarnessError::Closed)
    }
}

fn restore_attach_error(session: &AcpSession, error: HarnessError) -> HarnessError {
    if session.shared.journal.is_some() {
        HarnessError::RestoreRefused(Box::new(error))
    } else {
        error
    }
}

async fn new_session(
    launch: &Launch,
    cwd: &std::path::Path,
    mcp_servers: Vec<McpServer>,
    meta: Option<acp::Meta>,
    dirs: &[CheckedDir],
    guard: &NewGuard,
) -> Result<Opened, HarnessError> {
    let Launch {
        cx,
        caps,
        agent,
        tuning,
        ..
    } = launch;
    // Check folders, ingress, and admission before each session/new send.
    let send_new = || async {
        let additional = sent_dirs_blocking(dirs).await?;
        guard.confirm_ingress()?;
        let req = NewSessionRequest::new(cwd.to_path_buf())
            .additional_directories(additional)
            .mcp_servers(mcp_servers.clone())
            .meta(meta.clone());
        rpc_with_variants::<acp::NewSessionResponse>(launch, "session/new", &req, None).await
    };
    let (response, variants) = match send_new().await {
        Err(HarnessError::Auth(message)) if agent.auth_method.is_some() => {
            // An agent-type method that needs no human (API key in env, ...):
            // authenticate once and retry.
            let method = agent.auth_method.clone().unwrap_or_default();
            guard.confirm_ingress()?;
            check_admission(launch.open_check.as_ref())?;
            rpc(
                tuning.new_session_timeout,
                "authenticate",
                caps,
                cx.send_request(acp::AuthenticateRequest::new(method))
                    .block_task(),
            )
            .await
            .map_err(|e| match e {
                HarnessError::Auth(_) | HarnessError::Protocol(_) => {
                    HarnessError::Auth(format!("{message}; automatic authenticate failed: {e}"))
                }
                other => other,
            })?;
            send_new().await?
        }
        other => other?,
    };
    Ok(Opened {
        plan: account_plan(response.meta.as_ref()),
        id: response.session_id,
        modes: response.modes,
        config_options: response.config_options,
        variants,
    })
}

async fn fork_session(
    launch: &Launch,
    cwd: &std::path::Path,
    mcp_servers: Vec<McpServer>,
    meta: Option<acp::Meta>,
    dirs: &[CheckedDir],
    slot: Slot,
    dispatch: ForkDispatch<'_>,
) -> Result<(Opened, Slot), HarnessError> {
    let ForkDispatch {
        source,
        guard,
        late,
        proof,
    } = dispatch;
    let additional = sent_dirs_blocking(dirs).await?;
    guard.confirm_ingress()?;
    let request = ForkSessionRequest::new(source.to_owned(), cwd.to_path_buf())
        .additional_directories(additional)
        .mcp_servers(mcp_servers)
        .meta(meta);
    let request = launch.cx.prepare_request(request);
    let bridge = launch.conn.publications.clone();
    let source = source.to_owned();
    let caps = launch.caps.clone();
    let cx = launch.cx.clone();
    let open_timeout = launch.tuning.new_session_timeout;
    let close_timeout = launch.tuning.close_timeout;
    let sink = launch.sink.clone();
    let ingress = guard.ingress_check();
    let admission = launch.open_check.clone();
    let authority = launch.authority.clone();
    let dirs = dirs.to_vec();
    let deadline = guard.deadline();
    let (refuse, mut refusal) = oneshot::channel();
    let (deliver, received) = oneshot::channel();
    tokio::spawn(async move {
        let ready = tokio::time::timeout_at(deadline, async {
            sent_dirs_blocking(&dirs).await?;
            if let Some(admit) = admission {
                tokio::task::spawn_blocking(move || check_admission(Some(&admit)))
                    .await
                    .map_err(|e| HarnessError::Unavailable(format!("open check: {e}")))??;
            }
            Ok::<_, HarnessError>(())
        })
        .await
        .unwrap_or(Err(HarnessError::Timeout("ACP provisional ingress")));
        if let Err(error) = ready {
            let _ = deliver.send(Err(error));
            return;
        }
        let _handoff = if let Some(bridge) = &bridge {
            let check = (ingress, authority, refuse);
            let Some(ticket) = bridge.track_fork(request.raw_id(), proof, check) else {
                let _ = deliver.send(Err(HarnessError::Closed));
                return;
            };
            Some(ticket)
        } else if let Err(error) =
            ingress().and_then(|()| AuthorityEpoch::check(authority.as_ref()))
        {
            let _ = deliver.send(Err(error));
            return;
        } else if proof.start() {
            None
        } else {
            return;
        };
        let Ok(reply) = tokio::time::timeout(
            open_timeout.saturating_add(Duration::from_secs(30)),
            request.block_task(),
        )
        .await
        else {
            return;
        };
        let response = match reply {
            Ok(response) => response,
            Err(error) => {
                let _ = deliver.send(Err(map_rpc_error(&error, "session/fork", &caps)));
                return;
            }
        };
        let distinct = response.session_id.0.as_ref() != source;
        if distinct {
            let native = NativeRef {
                id: Some(response.session_id.0.to_string()),
                ..NativeRef::default()
            };
            if let Err(error) = sink.record_fork_native(native).await {
                let _ = deliver.send(Err(error));
                return;
            }
        }
        if let Err(Ok((response, slot))) = deliver.send(Ok((response, slot)))
            && distinct
            && let Some(late) = late
        {
            late.discard(
                slot,
                &cx,
                response.session_id,
                &sink,
                caps.close.then_some(close_timeout),
            )
            .await;
        }
    });
    // A refused request was never sent, so its RPC result adds nothing.
    let reply = async {
        tokio::select! {
            biased;
            Ok(error) = &mut refusal => Ok(Err(error)),
            reply = received => reply,
        }
    };
    let result = tokio::time::timeout(open_timeout, reply).await;
    if let Ok(error) = refusal.try_recv() {
        return Err(error);
    }
    let (response, slot) = result
        .map_err(|_| HarnessError::Timeout("session/fork"))?
        .map_err(|_| HarnessError::Closed)??;
    Ok((
        Opened {
            plan: account_plan(response.meta.as_ref()),
            id: response.session_id,
            modes: response.modes,
            config_options: response.config_options,
            variants: Vec::new(),
        },
        slot,
    ))
}

struct ForkDispatch<'a> {
    source: &'a str,
    guard: &'a NewGuard,
    late: Option<Arc<LateFork>>,
    proof: Arc<DispatchProof>,
}

struct LateFork {
    source: BoundJournal,
    attempt: OperationId,
    lifecycle: Arc<Lifecycle>,
    _finish: DropGuard,
    _pin: Option<Arc<()>>,
}

impl LateFork {
    async fn discard(
        &self,
        mut slot: Slot,
        cx: &Cx,
        child: acp::SessionId,
        sink: &EventSink,
        close_timeout: Option<Duration>,
    ) {
        let target = NativeKey {
            namespace: self.source.key.namespace.clone(),
            native_id: child.to_string(),
        };
        if slot.bind_target(&target.native_id).is_err() {
            return;
        }
        let Ok(claim) = self.lifecycle.created(target) else {
            return;
        };
        let _ = self
            .discard_claimed(&slot, cx, child, claim.key(), sink, close_timeout)
            .await;
    }

    async fn discard_claimed(
        &self,
        slot: &Slot,
        cx: &Cx,
        child: acp::SessionId,
        target: &NativeKey,
        sink: &EventSink,
        close_timeout: Option<Duration>,
    ) -> Result<(), HarnessError> {
        let timeout =
            close_timeout.ok_or(HarnessError::Unsupported("agent cannot close a fork child"))?;
        let proof = self
            .source
            .journal
            .claim_late_fork(&self.source.key, self.attempt, target);
        tokio::time::timeout(STORE_TIMEOUT, proof)
            .await
            .map_err(|_| HarnessError::Timeout("claim ACP fork discard"))??;
        discard_fork_child(
            slot,
            cx,
            child,
            timeout,
            Some(fleet_harness::acp::ForkDiscard {
                journal: self.source.journal.as_ref(),
                target,
                attempt: self.attempt,
                dispatch: OperationId::new(),
            }),
        )
        .await?;
        let native = NativeRef {
            id: Some(target.native_id.clone()),
            ..NativeRef::default()
        };
        sink.confirm_fork_discard(native).await
    }
}

struct ForkDispatchGuard<'a>(Arc<DispatchProof>, fleet_harness::acp::ForkDiscard<'a>);

impl Drop for ForkDispatchGuard<'_> {
    fn drop(&mut self) {
        if self.0.suppress() {
            self.1
                .remember(fleet_harness::acp::ForkDiscardProof::NotDispatched);
        }
    }
}

pub(crate) async fn discard_fork_child(
    slot: &Slot,
    cx: &Cx,
    child: acp::SessionId,
    timeout: Duration,
    discard: Option<fleet_harness::acp::ForkDiscard<'_>>,
) -> Result<(), HarnessError> {
    use fleet_harness::acp::ForkDiscardProof;
    let conn = slot.connection();
    let bridge = conn.publications.as_deref().ok_or(HarnessError::Closed)?;
    let claim = slot.register_native(child.0.as_ref(), Ok)?;
    let close = cx.prepare_request(CloseSessionRequest::new(child));
    let deadline = conn.control_deadline(Instant::now() + timeout);
    let handoff = bridge
        .track_unrouted_close(close.raw_id(), claim, deadline)
        .ok_or(HarnessError::Closed)?;
    let dispatch_guard =
        discard.map(|discard| ForkDispatchGuard(handoff.dispatch_proof(), discard));
    if let Some(discard) = discard {
        tokio::time::timeout_at(deadline, discard.begin())
            .await
            .map_err(|_| HarnessError::Timeout("record ACP fork discard"))??;
    }
    match tokio::time::timeout_at(deadline, close.block_task()).await {
        Ok(result)
            if dispatch_guard
                .as_ref()
                .is_none_or(|guard| !guard.0.suppress())
                && fork_close_confirmed(&result) =>
        {
            if let Some(discard) = discard {
                discard.remember(ForkDiscardProof::Confirmed);
            }
            Ok(())
        }
        Ok(_) => Err(HarnessError::Protocol(
            "agent did not close the fork child".into(),
        )),
        Err(_) => {
            slot.retire_when_idle();
            Err(HarnessError::Timeout("closing a fork child"))
        }
    }
}

fn fork_close_confirmed<T>(result: &Result<T, agent_client_protocol::Error>) -> bool {
    match result {
        Ok(_) => true,
        Err(error) => [
            "already closed",
            "session already closed",
            "session is already closed",
        ]
        .iter()
        .any(|text| error.message.trim().eq_ignore_ascii_case(text)),
    }
}

struct RestoreRequest<'a> {
    slot: &'a Slot,
    settlement: Option<&'a mut Settlement>,
}

async fn resume_session(
    launch: &Launch,
    cwd: &std::path::Path,
    mcp_servers: Vec<McpServer>,
    meta: Option<acp::Meta>,
    dirs: &[CheckedDir],
    id: &acp::SessionId,
    restore: RestoreRequest<'_>,
) -> Result<Opened, HarnessError> {
    restore_exchange(
        launch
            .agent
            .require_model
            .then_some(launch.conn.settings_fence.as_ref()),
        id.0.as_ref(),
        resume_request(launch, cwd, mcp_servers, meta, dirs, id, restore),
    )
    .await
}

async fn restore_exchange<T>(
    fence: Option<&crate::connection::SettingsFence>,
    id: &str,
    request: impl Future<Output = Result<T, HarnessError>>,
) -> Result<T, HarnessError> {
    if let Some(fence) = fence {
        tokio::time::timeout(CONFIRM_BUDGET, fence.settled(id))
            .await
            .map_err(|_| {
                HarnessError::Timeout("unanswered model or effort request before restore")
            })?;
    }
    request.await
}

async fn resume_request(
    launch: &Launch,
    cwd: &std::path::Path,
    mcp_servers: Vec<McpServer>,
    meta: Option<acp::Meta>,
    dirs: &[CheckedDir],
    id: &acp::SessionId,
    restore: RestoreRequest<'_>,
) -> Result<Opened, HarnessError> {
    let (modes, config_options, variants, plan) = if launch.restore_uses_resume() {
        let request = ResumeSessionRequest::new(id.clone(), cwd.to_path_buf())
            .additional_directories(sent_dirs_blocking(dirs).await?)
            .mcp_servers(mcp_servers)
            .meta(meta);
        let (r, variants) = rpc_with_variants::<acp::ResumeSessionResponse>(
            launch,
            "session/resume",
            &request,
            Some(restore),
        )
        .await?;
        let plan = account_plan(r.meta.as_ref());
        (r.modes, r.config_options, variants, plan)
    } else if launch.caps.load_session {
        let request = LoadSessionRequest::new(id.clone(), cwd.to_path_buf())
            .additional_directories(sent_dirs_blocking(dirs).await?)
            .mcp_servers(mcp_servers)
            .meta(meta);
        let (r, variants) = rpc_with_variants::<acp::LoadSessionResponse>(
            launch,
            "session/load",
            &request,
            Some(restore),
        )
        .await?;
        let plan = account_plan(r.meta.as_ref());
        (r.modes, r.config_options, variants, plan)
    } else {
        return Err(HarnessError::Unsupported("session/load"));
    };
    Ok(Opened {
        id: id.clone(),
        modes,
        config_options,
        variants,
        plan,
    })
}

/// Longest plan name or id kept from an agent's reply.
const MAX_PLAN_CHARS: usize = 80;

/// The account plan in a session reply's `_meta.antigravity.tier` (`agy`):
/// its `name` and `id`. The tier's `upgradeUri` is never kept.
fn account_plan(meta: Option<&acp::Meta>) -> Option<Box<fleet_core::AccountPlan>> {
    let tier = meta?.get("antigravity")?.get("tier")?;
    let text = |key: &str| -> CompactString {
        let value = tier.get(key).and_then(serde_json::Value::as_str);
        value
            .unwrap_or_default()
            .trim()
            .chars()
            .take(MAX_PLAN_CHARS)
            .collect()
    };
    let name = text("name");
    (!name.is_empty()).then(|| {
        Box::new(fleet_core::AccountPlan {
            name,
            id: text("id"),
        })
    })
}

/// Adds `SessionSpec::system_prompt_append` to the `_meta` of a new (or
/// forked) session as `_meta.<key>.systemPrompt.append`, for an agent that
/// advertised that key. A restored session sends none: `agy` keeps the
/// append of its `session/new` and ignores a new one on `session/resume` or
/// `session/load` (live check of 1.5.13). An agent without the key gets a
/// `system_prompt_unsupported` warning: ACP v1 has no stable field.
fn system_prompt_meta(
    meta: Option<acp::Meta>,
    spec: &SessionSpec,
    caps: &AgentCaps,
    origin: &Origin,
    events: &mut Vec<HarnessEvent>,
) -> Option<acp::Meta> {
    let Some(text) = &spec.system_prompt_append else {
        return meta;
    };
    let Some(key) = &caps.system_prompt_meta else {
        events.push(HarnessEvent::Event(notice_event(
            Severity::Warning,
            "system_prompt_unsupported",
            "ACP v1 has no stable system prompt field; the append was not applied",
        )));
        return meta;
    };
    if matches!(origin, Origin::Continue(_)) {
        return meta;
    }
    let mut meta = meta.unwrap_or_default();
    let vendor = meta
        .entry(key.clone())
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    if let serde_json::Value::Object(vendor) = vendor {
        vendor.insert(
            "systemPrompt".to_owned(),
            serde_json::json!({ "append": text }),
        );
    }
    Some(meta)
}

/// A plugin folder and the (device, inode) fleet built or checked it with.
type CheckedDir = (PathBuf, (u64, u64));

/// The additional directories to send now. Each folder is checked against
/// its identity right before every send (`session/new` again after
/// authentication, `load`, `resume`, `fork`); a changed folder refuses the
/// open.
fn sent_dirs(dirs: &[CheckedDir]) -> Result<Vec<PathBuf>, HarnessError> {
    dirs.iter()
        .map(|(dir, id)| {
            if crate::plugin_dir::is_same_folder(dir, *id) {
                Ok(dir.clone())
            } else {
                // No path: errors reach session events.
                Err(HarnessError::Protocol(
                    "plugins_failed: the plugin folder changed after fleet checked it; the \
                     session is not opened with it"
                        .to_owned(),
                ))
            }
        })
        .collect()
}

#[cfg(test)]
tokio::task_local! {
    static SENT_DIRS_GATE: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

async fn sent_dirs_blocking(dirs: &[CheckedDir]) -> Result<Vec<PathBuf>, HarnessError> {
    #[cfg(test)]
    if let Ok((hit, go)) = SENT_DIRS_GATE.try_with(Clone::clone) {
        hit.notify_one();
        go.notified().await;
    }
    if dirs.is_empty() {
        return Ok(Vec::new());
    }
    let owned = dirs.to_vec();
    tokio::task::spawn_blocking(move || sent_dirs(&owned))
        .await
        .map_err(|e| HarnessError::Protocol(format!("plugins_failed: {e}")))?
}

/// The plugin folder projected for a session before its process is chosen
/// ([`prepare_plugins`]); `None` when the agent has no `.agents/` injection
/// or the session has no plugins.
pub(crate) type Prepared = Option<Result<crate::plugin_dir::Projected, String>>;

/// Projects the session's plugin roots for an agent that reads `.agents/`
/// from a workspace folder (`agy`), before a process is chosen, so the pool
/// key can name the folder the session will actually send.
pub(crate) async fn prepare_plugins(
    spec: &SessionSpec,
    agent: &crate::agents::AcpAgentConfig,
) -> Prepared {
    if spec.plugin_roots.is_empty() || agent.claude_code_plugins {
        return None;
    }
    let base = agent.agents_dir_plugins.clone()?;
    let roots = spec.plugin_roots.clone();
    Some(match PROJECTIONS.acquire().await {
        // The permit moves into the task: it is held until the work ends,
        // even when this future is dropped.
        Ok(permit) => tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::plugin_dir::project(&base, &roots)
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r),
        Err(e) => Err(e.to_string()),
    })
}

/// The folder a prepared session will send, if any: the pool key part.
pub(crate) fn sent_folder(prepared: &Prepared) -> Option<&CheckedDir> {
    prepared.as_ref()?.as_ref().ok()?.dir.as_ref()
}

/// Plugin projections at once: each may hold a selection (capped at
/// 64 MiB) in memory, so this bounds the total.
static PROJECTIONS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

/// How the session's plugin roots reach the agent:
///
/// * `_meta.claudeCode.options.plugins` for an agent that forwards them to
///   the Claude Code SDK (`claude-agent-acp`, the SDK's `plugins` option);
/// * a read-only selection folder as an additional directory for an agent
///   that reads `.agents/` there (`agy`, [`crate::plugin_dir`]); parts it
///   cannot load are named in one `plugin_warning`, and a folder that cannot
///   be built is a `plugins_failed` warning (the session opens without it).
///
/// Any other agent gets a `plugins_unsupported` warning and the roots are
/// not used. A live toggle is a new `session/load` or `session/resume`
/// carrying the new set (the daemon parks and resumes the session).
async fn plugin_injection(
    spec: &SessionSpec,
    agent: &crate::agents::AcpAgentConfig,
    caps: &AgentCaps,
    events: &mut Vec<HarnessEvent>,
    prepared: Prepared,
) -> Result<(Option<acp::Meta>, Vec<CheckedDir>), HarnessError> {
    let mut warn = |code: &str, message: String| {
        events.push(HarnessEvent::Event(notice_event(
            Severity::Warning,
            code,
            message,
        )));
    };
    if spec.plugin_roots.is_empty() {
        return Ok((None, Vec::new()));
    }
    if agent.claude_code_plugins {
        let plugins: Vec<serde_json::Value> = spec
            .plugin_roots
            .iter()
            .map(|root| serde_json::json!({"type": "local", "path": root.to_string_lossy()}))
            .collect();
        let serde_json::Value::Object(meta) =
            serde_json::json!({"claudeCode": {"options": {"plugins": plugins}}})
        else {
            return Ok((None, Vec::new()));
        };
        return Ok((Some(meta), Vec::new()));
    }
    // The process was chosen by the folder in `prepared` (`sent_folder`): a
    // session on a process keyed with a folder never opens without it.
    let refuse = |why: &str| {
        Err(HarnessError::Protocol(format!(
            "plugins_failed: {why}; the session is not opened without the plugin folder its \
             agent process was chosen for"
        )))
    };
    let unsupported = || {
        format!(
            "ACP agent `{}` has no plugin injection; the selected plugins were not loaded",
            agent.id
        )
    };
    match (prepared, caps.additional_directories) {
        (Some(Ok(projected)), false) if projected.dir.is_some() => {
            refuse("the agent does not take additional directories")
        }
        (None, _) | (Some(_), false) => {
            warn("plugins_unsupported", unsupported());
            Ok((None, Vec::new()))
        }
        (Some(Ok(projected)), true) => {
            if !projected.skipped.is_empty() {
                warn("plugin_warning", projected.skipped.join("; "));
            }
            match projected.dir {
                // Checked again right before the path goes to the agent.
                Some((dir, id)) if sent_dirs_blocking(&[(dir.clone(), id)]).await.is_ok() => {
                    Ok((None, vec![(dir, id)]))
                }
                Some(_) => refuse("the plugin folder changed after fleet checked it"),
                None => Ok((None, Vec::new())),
            }
        }
        // Nothing was published, so the process key holds no folder.
        (Some(Err(e)), true) => {
            warn(
                "plugins_failed",
                format!("plugins could not be prepared; the session starts without them: {e}"),
            );
            Ok((None, Vec::new()))
        }
    }
}

/// The complete `mcpServers` list for a session: fleet tools (HTTP route),
/// then the spec's extra servers (stdio always, HTTP when the agent accepts
/// it). Anything that cannot be offered is reported as a warning.
fn build_mcp_servers(
    spec: &SessionSpec,
    caps: &AgentCaps,
    events: &mut Vec<HarnessEvent>,
) -> Vec<McpServer> {
    let mut warn = |code: &str, message: String| {
        events.push(HarnessEvent::Event(notice_event(
            Severity::Warning,
            code,
            message,
        )));
    };
    let mut servers = Vec::new();
    let mut names: HashSet<&str> = HashSet::new();
    if let Some(tools) = &spec.tools {
        match (&tools.http, caps.mcp_http) {
            (Some(route), true) => {
                servers.push(McpServer::Http(
                    McpServerHttp::new(FLEET_MCP_SERVER_NAME, route.url.clone()).headers(vec![
                        acp::HttpHeader::new("Authorization", format!("Bearer {}", route.bearer)),
                    ]),
                ));
                names.insert(FLEET_MCP_SERVER_NAME);
            }
            (route, _) => {
                let why = if route.is_none() {
                    "no HTTP MCP route was provided"
                } else {
                    "the agent does not support HTTP MCP servers"
                };
                warn(
                    "fleet_tools_unavailable",
                    format!("fleet tools are not available to this agent: {why}"),
                );
            }
        }
    }
    for server in &spec.mcp_servers {
        if !names.insert(server.name.as_str()) {
            warn(
                "mcp_server_duplicate",
                format!(
                    "MCP server `{}` was listed twice; the extra one is ignored",
                    server.name
                ),
            );
            continue;
        }
        match &server.transport {
            McpTransport::Stdio { command, args, env } => {
                servers.push(McpServer::Stdio(
                    McpServerStdio::new(server.name.as_str(), command)
                        .args(args.clone())
                        .env(env.iter().map(|(k, v)| EnvVariable::new(k, v)).collect()),
                ));
            }
            McpTransport::Http { url, headers } if caps.mcp_http => {
                servers.push(McpServer::Http(
                    McpServerHttp::new(server.name.as_str(), url.clone()).headers(
                        headers
                            .iter()
                            .map(|(k, v)| acp::HttpHeader::new(k, v))
                            .collect(),
                    ),
                ));
            }
            McpTransport::Http { .. } => warn(
                "mcp_server_unavailable",
                format!(
                    "MCP server `{}` needs the HTTP transport, which this agent does not support",
                    server.name
                ),
            ),
        }
    }
    servers
}

// ---------------------------------------------------------------------------
// Modes and models
// ---------------------------------------------------------------------------

fn derive_mode_surface(
    modes: Option<&acp::SessionModeState>,
    config: Option<&[SessionConfigOption]>,
) -> ModeSurface {
    if let Some(modes) = modes {
        return ModeSurface {
            kind: ModeKind::Modes,
            current: Some(modes.current_mode_id.to_string()),
            confirmed: Some(modes.current_mode_id.to_string()),
            available: modes
                .available_modes
                .iter()
                .map(|m| m.id.to_string())
                .collect(),
        };
    }
    for option in config.unwrap_or_default() {
        if option.category != Some(SessionConfigOptionCategory::Mode) {
            continue;
        }
        if let SessionConfigKind::Select(select) = &option.kind {
            return ModeSurface {
                kind: ModeKind::ConfigOption(option.id.to_string()),
                current: Some(select.current_value.to_string()),
                confirmed: Some(select.current_value.to_string()),
                available: select_values(&select.options),
            };
        }
    }
    ModeSurface::default()
}

fn select_values(options: &SessionConfigSelectOptions) -> Vec<String> {
    match options {
        SessionConfigSelectOptions::Ungrouped(list) => {
            list.iter().map(|o| o.value.to_string()).collect()
        }
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|g| g.options.iter().map(|o| o.value.to_string()))
            .collect(),
        _ => Vec::new(),
    }
}

fn normalize_mode_name(s: &str) -> String {
    s.chars()
        .filter(|c| !matches!(c, '-' | '_' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

/// Normalized ACP mode ids that stand for `mode`, best match first.
fn aliases(mode: PermissionMode) -> &'static [&'static str] {
    match mode {
        PermissionMode::Ask => &["default", "ask", "manual", "agent", "onrequest"],
        PermissionMode::AcceptEdits => &["acceptedits", "autoedit", "workspacewrite", "auto"],
        PermissionMode::Plan => &["plan", "readonly"],
        PermissionMode::FullAccess => &[
            "bypasspermissions",
            "fullaccess",
            "agentfullaccess",
            "yolo",
            "dangerfullaccess",
            "bypass",
        ],
    }
}

/// Picks the ACP mode id for `mode`. See the module docs for the table.
pub(crate) fn pick_mode(
    mode: PermissionMode,
    overrides: &[(PermissionMode, String)],
    available: &[String],
) -> Option<String> {
    if let Some((_, id)) = overrides.iter().find(|(m, _)| *m == mode) {
        return available.iter().find(|a| *a == id).cloned();
    }
    aliases(mode).iter().find_map(|wanted| {
        available
            .iter()
            .find(|a| normalize_mode_name(a) == *wanted)
            .cloned()
    })
}

/// The `PermissionMode` an ACP mode id stands for, if it is a known one.
pub(crate) fn classify_mode(
    overrides: &[(PermissionMode, String)],
    id: &str,
) -> Option<PermissionMode> {
    if let Some((mode, _)) = overrides.iter().find(|(_, o)| o == id) {
        return Some(*mode);
    }
    let name = normalize_mode_name(id);
    [
        PermissionMode::Ask,
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
        PermissionMode::FullAccess,
    ]
    .into_iter()
    .find(|m| aliases(*m).contains(&name.as_str()))
}

/// Whether the mode restricts the agent, so that failing to enforce it must
/// fail the session instead of silently running with more autonomy.
fn restricts(mode: PermissionMode) -> bool {
    mode != PermissionMode::FullAccess
}

/// What it takes to put the agent into a wanted mode.
#[derive(Debug, PartialEq, Eq)]
enum ModePlan {
    /// Already there.
    Noop,
    /// Set this ACP mode id.
    Set(String),
    /// The agent exposes no modes at all.
    NoSurface,
    /// It has modes, none of which stands for the wanted one.
    Unmapped,
}

/// A `set_config_option` reply lists every option: the mode option must be
/// there, as a select, holding `target`, or the switch is not proven and
/// fails.
fn check_mode_reply(
    options: &[SessionConfigOption],
    config_id: &str,
    target: &str,
    caps: &AgentCaps,
) -> Result<(), HarnessError> {
    let returned = options
        .iter()
        .find(|o| o.id.to_string() == config_id)
        .and_then(|o| match &o.kind {
            SessionConfigKind::Select(select) => Some(select.current_value.to_string()),
            _ => None,
        });
    match returned {
        Some(value) if value == target => Ok(()),
        _ if caps.routed => Err(invalid_routed_reply("session/set_config_option", caps)),
        Some(value) => Err(HarnessError::Protocol(format!(
            "the agent reports mode `{value}` after a switch to `{target}`"
        ))),
        None => Err(HarnessError::Protocol(format!(
            "the agent's reply to a switch to `{target}` has no `{config_id}` select option"
        ))),
    }
}

fn plan_mode(
    want: PermissionMode,
    overrides: &[(PermissionMode, String)],
    surface: &ModeSurface,
) -> ModePlan {
    if matches!(surface.kind, ModeKind::None) {
        return ModePlan::NoSurface;
    }
    match pick_mode(want, overrides, &surface.available) {
        Some(target) if surface.current.as_deref() == Some(target.as_str()) => ModePlan::Noop,
        Some(target) => ModePlan::Set(target),
        None => ModePlan::Unmapped,
    }
}

/// A model option's value matching `model`, and whether it is the current one.
#[derive(Debug, PartialEq, Eq)]
struct ModelChoice {
    config_id: String,
    value: String,
    is_current: bool,
}

/// A setting a session can name: its model or its reasoning effort.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Named {
    Model,
    Effort,
}

impl Named {
    fn find(self, options: &[SessionConfigOption], wanted: &str) -> Option<ModelChoice> {
        match self {
            Self::Model => find_model(options, wanted),
            Self::Effort => find_effort(options, wanted),
        }
    }

    /// Like [`Self::find`], by exact id only when `exact` (a guarded
    /// session never matches a display name).
    fn find_by(
        self,
        options: &[SessionConfigOption],
        wanted: &str,
        exact: bool,
    ) -> Option<ModelChoice> {
        self.find(options, wanted)
            .filter(|c| !exact || c.value == wanted)
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Effort => "reasoning effort",
        }
    }

    fn category(self) -> SessionConfigOptionCategory {
        match self {
            Self::Model => SessionConfigOptionCategory::Model,
            Self::Effort => SessionConfigOptionCategory::ThoughtLevel,
        }
    }

    /// The notice codes for "not offered" and "the change failed".
    fn codes(self) -> (&'static str, &'static str) {
        match self {
            Self::Model => ("model_unavailable", "model_select_failed"),
            Self::Effort => ("effort_unavailable", "effort_select_failed"),
        }
    }
}

/// What a confirmed reply shows in place, for the daemon's record: the model,
/// and the effort or none when the model has no effort selector.
fn confirmed_pair(reply: &[SessionConfigOption]) -> ChosenSettings {
    let now = |what| {
        current_of(reply, what).map_or(SettingNow::NotApplicable, |v| SettingNow::Set(v.into()))
    };
    ChosenSettings {
        model: now(Named::Model),
        effort: if offers_effort(reply) {
            now(Named::Effort)
        } else {
            SettingNow::NotApplicable
        },
    }
}

#[cfg(feature = "test-support")]
async fn wait_select_update(update: Option<&CancellationToken>) {
    if let Some(update) = update {
        let ready = tokio::time::timeout(CONFIRM_BUDGET, update.cancelled()).await;
        assert!(ready.is_ok(), "no config update after reply");
    }
}

fn select_error() -> HarnessError {
    HarnessError::InvalidSetting(
        "The agent did not confirm the select choice. Set the choice again.".into(),
    )
}

fn confirmed_select(reply: &[SessionConfigOption], choice: &SelectChoice) -> bool {
    let mut found = reply.iter().filter(|opt| opt.id.0.as_ref() == choice.id);
    matches!(found.next().map(|opt| &opt.kind), Some(SessionConfigKind::Select(select))
        if select.current_value.0.as_ref() == choice.value && found.next().is_none())
}

fn isolate(options: &mut [SessionConfigOption], choice: &SelectChoice) -> bool {
    use SessionConfigOptionCategory::{Model, ThoughtLevel};
    let ids = options.iter().filter(|opt| opt.id.0.as_ref() == choice.id);
    let offered = ids.count() == 1 && choice.offered_by(&advertised_selects(options, false));
    for (category, ids) in [
        (Model, &["model"][..]),
        (ThoughtLevel, &["effort", "thought_level"][..]),
    ] {
        let primary = options.iter().position(|option| {
            option.category.as_ref() == Some(&category)
                && ids.contains(&option.id.0.as_ref())
                && matches!(option.kind, SessionConfigKind::Select(_))
        });
        for (index, option) in options.iter_mut().enumerate() {
            if option.category.as_ref() == Some(&category)
                && (option.id.0.as_ref() == choice.id
                    || primary.is_some_and(|first| first != index))
            {
                option.category = None;
            }
        }
    }
    offered
}

/// The current value id of the `what` selector, if the agent has one.
fn current_of(options: &[SessionConfigOption], what: Named) -> Option<&str> {
    let category = what.category();
    options
        .iter()
        .filter(|o| o.category.as_ref() == Some(&category))
        .find_map(|o| match &o.kind {
            SessionConfigKind::Select(select) => Some(select.current_value.0.as_ref()),
            _ => None,
        })
}

/// Finds the model config option and the value id matching `model`.
fn find_model(options: &[SessionConfigOption], model: &str) -> Option<ModelChoice> {
    find_choice(options, &SessionConfigOptionCategory::Model, model)
}

/// Finds the reasoning-effort (`thought_level`) config option and the value
/// id matching `effort`.
fn find_effort(options: &[SessionConfigOption], effort: &str) -> Option<ModelChoice> {
    find_choice(options, &SessionConfigOptionCategory::ThoughtLevel, effort)
}

/// The `(value id, display name)` choices of a select option.
fn select_choices(select: &acp::SessionConfigSelect) -> Vec<(String, String)> {
    select_entries(select)
        .map(|entry| (entry.value.to_string(), entry.name.clone()))
        .collect()
}

fn select_entries(
    select: &acp::SessionConfigSelect,
) -> impl Iterator<Item = &acp::SessionConfigSelectOption> {
    let (values, groups) = match &select.options {
        SessionConfigSelectOptions::Ungrouped(list) => (list.as_slice(), &[][..]),
        SessionConfigSelectOptions::Grouped(groups) => (&[][..], groups.as_slice()),
        _ => (&[][..], &[][..]),
    };
    values
        .iter()
        .chain(groups.iter().flat_map(|group| &group.options))
}

/// Finds the select option of `category` and the value id matching `wanted`
/// (exactly, else by value or name ignoring case).
fn find_choice(
    options: &[SessionConfigOption],
    category: &SessionConfigOptionCategory,
    wanted: &str,
) -> Option<ModelChoice> {
    for option in options {
        if option.category.as_ref() != Some(category) {
            continue;
        }
        let SessionConfigKind::Select(select) = &option.kind else {
            continue;
        };
        let choices = select_choices(select);
        let found = choices.iter().find(|(v, _)| v == wanted).or_else(|| {
            choices
                .iter()
                .find(|(v, n)| v.eq_ignore_ascii_case(wanted) || n.eq_ignore_ascii_case(wanted))
        });
        if let Some((value, _)) = found {
            return Some(ModelChoice {
                config_id: option.id.to_string(),
                is_current: select.current_value.to_string() == *value,
                value: value.clone(),
            });
        }
    }
    None
}

/// The models and reasoning efforts an agent advertised in its config
/// options, as picker entries: one per model choice. Empty when the agent
/// offers no model selector.
///
/// ACP's `thought_level` lists the efforts of the current model only. When
/// `variants` (the reply's `models` ids) pair models with those efforts as
/// `<model>-<effort>` (`agy`), each model gets the efforts it is paired with,
/// and a model with no pair gets none. Otherwise every model gets the current
/// model's efforts: the best guess left, and a level a model lacks fails
/// when it is set.
pub(crate) fn catalog_of(
    options: &[SessionConfigOption],
    variants: &[String],
) -> Vec<fleet_core::capabilities::ModelInfo> {
    let select_of = |category: &SessionConfigOptionCategory| {
        options
            .iter()
            .filter(|o| o.category.as_ref() == Some(category))
            .find_map(|o| match &o.kind {
                SessionConfigKind::Select(s) => Some(s),
                _ => None,
            })
    };
    let efforts: Vec<String> = select_of(&SessionConfigOptionCategory::ThoughtLevel)
        .map(|s| {
            select_choices(s)
                .into_iter()
                .map(|(value, _)| value)
                .collect()
        })
        .unwrap_or_default();
    let Some(models) = select_of(&SessionConfigOptionCategory::Model) else {
        return Vec::new();
    };
    let current = models.current_value.to_string();
    let current_effort =
        select_of(&SessionConfigOptionCategory::ThoughtLevel).map(|s| s.current_value.to_string());
    let choices = select_choices(models);
    // shortcut: candidate efforts are the current model's; an effort only
    // other models have is missed. `agy` starts and resumes on its default,
    // which has them all.
    let paired = |model: &str, effort: &str| {
        variants.iter().any(|v| {
            v.strip_prefix(model)
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(|rest| rest == effort)
        })
    };
    let per_model = choices
        .iter()
        .any(|(model, _)| efforts.iter().any(|e| paired(model, e)));
    choices
        .into_iter()
        .map(|(value, name)| {
            let own: Vec<&str> = efforts
                .iter()
                .map(String::as_str)
                .filter(|e| !per_model || paired(&value, e))
                .collect();
            let mut info = fleet_core::capabilities::ModelInfo::new(value.as_str(), name);
            info.is_default = value == current;
            info.default_effort = current_effort
                .as_deref()
                .filter(|e| own.contains(e))
                .map(Into::into);
            info.with_efforts(own)
        })
        .collect()
}

/// What an agent offered a session: its models and efforts, and whether the
/// `is_default` / `default_effort` marks are the agent's own.
#[derive(Debug, Clone, Default)]
pub(crate) struct Advertised {
    pub(crate) models: Vec<fleet_core::capabilities::ModelInfo>,
    pub(crate) selects: Option<Vec<fleet_core::capabilities::SelectOptionInfo>>,
    /// The agent has a reasoning-effort selector.
    pub(crate) effort: bool,
    /// The marks name the agent's defaults, which only a new session shows:
    /// a loaded one reports the selection it was restored with.
    pub(crate) defaults_known: bool,
}

impl Advertised {
    /// The offer in `options`. Without `defaults_known` the marks are
    /// cleared, so nobody mistakes a restored selection for the default.
    pub(crate) fn of(
        options: &[SessionConfigOption],
        variants: &[String],
        defaults_known: bool,
    ) -> Self {
        let mut models = catalog_of(options, variants);
        if !defaults_known {
            for model in &mut models {
                model.is_default = false;
                model.default_effort = None;
            }
        }
        Self {
            models,
            selects: Some(advertised_selects(options, defaults_known)),
            effort: offers_effort(options),
            defaults_known,
        }
    }
}

fn advertised_selects(
    options: &[SessionConfigOption],
    defaults_known: bool,
) -> Vec<fleet_core::capabilities::SelectOptionInfo> {
    use crate::catalog::MAX_CHOICES;
    use fleet_core::capabilities::{SelectOptionInfo, SelectValueInfo};
    const MAX_OPTIONS: usize = 8;
    const MAX_TEXT_BYTES: usize = 256;

    options
        .iter()
        .filter_map(|option| {
            let id = option.id.0.as_ref();
            if !matches!(
                option.category.as_ref(),
                Some(
                    SessionConfigOptionCategory::Model | SessionConfigOptionCategory::ThoughtLevel
                )
            ) || matches!(
                id,
                "model" | "effort" | "thought_level" | "mode" | "permission_mode"
            ) {
                return None;
            }
            let SessionConfigKind::Select(select) = &option.kind else {
                return None;
            };
            if id.len() > MAX_TEXT_BYTES || option.name.len() > MAX_TEXT_BYTES {
                return None;
            }
            let values: Vec<_> = select_entries(select)
                .take(MAX_CHOICES + 1)
                .map(|entry| {
                    (entry.value.0.len() <= MAX_TEXT_BYTES && entry.name.len() <= MAX_TEXT_BYTES)
                        .then(|| SelectValueInfo {
                            id: entry.value.to_string(),
                            name: entry.name.clone(),
                        })
                })
                .collect::<Option<_>>()?;
            let current = select.current_value.0.as_ref();
            let default_value = (defaults_known && values.iter().any(|value| value.id == current))
                .then(|| current.to_owned());
            (!values.is_empty() && values.len() <= MAX_CHOICES).then(|| SelectOptionInfo {
                id: id.to_owned(),
                name: option.name.clone(),
                values,
                default_value,
            })
        })
        .take(MAX_OPTIONS)
        .collect()
}

/// Whether an agent's config options include a reasoning-effort selector.
pub(crate) fn offers_effort(options: &[SessionConfigOption]) -> bool {
    options.iter().any(|o| {
        o.category.as_ref() == Some(&SessionConfigOptionCategory::ThoughtLevel)
            && matches!(o.kind, SessionConfigKind::Select(_))
    })
}

/// Sends the request that moves the agent to mode `target`. The request is
/// enqueued on the wire before this returns (so changes keep their order);
/// the returned future awaits the response.
fn mode_request(
    shared: &Arc<Shared>,
    kind: &ModeKind,
    target: &str,
) -> BoxFuture<'static, Result<(), HarnessError>> {
    let caps = shared.caps.clone();
    let timeout = shared.tuning.new_session_timeout;
    match kind {
        ModeKind::Modes => {
            let sent = shared.cx.send_request(SetSessionModeRequest::new(
                shared.acp_id.clone(),
                target.to_owned(),
            ));
            Box::pin(async move {
                rpc(timeout, "session/set_mode", &caps, sent.block_task())
                    .await
                    .map(|_| ())
            })
        }
        ModeKind::ConfigOption(config_id) => {
            let sent = shared.cx.send_request(SetSessionConfigOptionRequest::new(
                shared.acp_id.clone(),
                config_id.clone(),
                target,
            ));
            let (config_id, target) = (config_id.clone(), target.to_owned());
            Box::pin(async move {
                let response = rpc(
                    timeout,
                    "session/set_config_option",
                    &caps,
                    sent.block_task(),
                )
                .await?;
                check_mode_reply(&response.config_options, &config_id, &target, &caps)
            })
        }
        ModeKind::None => Box::pin(async {
            Err(HarnessError::Unsupported(
                "the agent exposes no session modes",
            ))
        }),
    }
}

/// Like [`mode_request`], for the model config option.
fn model_request(
    shared: &Shared,
    choice: &ModelChoice,
) -> BoxFuture<'static, Result<Vec<SessionConfigOption>, HarnessError>> {
    let caps = shared.caps.clone();
    let timeout = shared.tuning.new_session_timeout;
    let sent = shared.cx.send_request(SetSessionConfigOptionRequest::new(
        shared.acp_id.clone(),
        choice.config_id.clone(),
        choice.value.as_str(),
    ));
    // A guarded session's request is never given up locally: until the agent
    // answers (or the process is gone) it could still move the agent, so it
    // keeps the fence for the next request (see `confirm`).
    let bounded = !shared.agent.require_model;
    let guarded_connection = (!bounded).then(|| Arc::clone(&shared.conn));
    Box::pin(async move {
        let method = "session/set_config_option";
        let reply = if let Some(conn) = guarded_connection {
            sent.block_task().await.map_err(|e| {
                if agent_client_protocol::is_connection_terminated(&e)
                    || agent_client_protocol::is_incoming_transport_closed(&e)
                {
                    conn.settings_fence.transport_closed();
                }
                map_rpc_error(&e, method, &caps)
            })
        } else {
            rpc(timeout, method, &caps, sent.block_task()).await
        };
        reply.map(|r| r.config_options)
    })
}

impl AcpSession {
    /// [`HarnessSession::set_permission_mode_for`] without the withdrawal.
    async fn apply_permission_mode(
        &self,
        mode: PermissionMode,
        edit: Option<ModeEditId>,
    ) -> Result<(), HarnessError> {
        let shared = &self.shared;
        shared.check_open()?;
        if mode == PermissionMode::FullAccess && shared.created_mode != PermissionMode::FullAccess {
            return Err(HarnessError::Unsupported(
                "a session not created in FullAccess cannot be escalated to it",
            ));
        }
        // A process is held to the lowest mode it has served. A raise above
        // both that floor and the session's own mode reopens the session on a
        // process for the new mode. Any other change applies in place, a
        // lowering on a drained process included. A mode below the floor
        // drains this process before the agent is even asked: the daemon
        // lowers the process's floor whether or not the switch lands.
        let current = *shared.mode.lock();
        if !mode.within(current) && !mode.within(shared.process_floor()) {
            return Err(HarnessError::Unsupported(
                "raising the permission mode needs a restart onto an agent process for the new mode (this one has served a lower mode); it applies once the session can restart",
            ));
        }
        shared.record_mode(mode);
        let deadline = Instant::now() + ENQUEUE_BUDGET;
        // Room for the outcome first (a change with nothing to send is
        // confirmed through the actor, in order).
        let permit = reserve(&self.tx).await?;
        let surface = shared.modes.lock().clone();
        let plan = plan_mode(
            shared.agent.wire_mode(mode),
            &shared.agent.mode_overrides,
            &surface,
        );
        let target = match plan {
            ModePlan::Noop => None,
            ModePlan::Set(target) => Some(target),
            ModePlan::NoSurface => {
                return Err(HarnessError::Unsupported(
                    "the agent exposes no session modes",
                ));
            }
            ModePlan::Unmapped => return Err(no_mode(mode)),
        };
        let (reply, mut applied) = oneshot::channel();
        #[cfg(feature = "test-support")]
        if let Some(gate) = &shared.agent.mode_edit_planned_gate {
            gate();
        }
        let edit_id;
        {
            // One step under the turn lock: the edit is marked sent (it holds
            // automatic answers until its completion), a lowering applies to
            // automatic answers at once, and the native mode request goes out
            // ordered with prompt hand-offs. A raise applies once the agent
            // confirms.
            let mut turns = shared.turns.lock();
            shared.check_open()?;
            // A raise never turns automatic authority back on: that needs a
            // new connection (the daemon restarts before the next turn).
            // While an earlier edit is unconfirmed, the mode cache is only
            // what was asked for: "nothing to send" is not trusted then, the
            // request goes out again and only the agent's answer confirms it.
            let unconfirmed = turns.mode_edits.values().any(Option::is_some);
            let target = target.or_else(|| unconfirmed.then(|| surface.current.clone()).flatten());
            edit_id = turns.send_mode_edit(edit);
            let edit = edit_id;
            if mode != PermissionMode::FullAccess {
                turns.withdraw();
            }
            match target {
                None => {
                    permit.send(Inbound::Cmd(Cmd::SettingApplied(Setting::Mode {
                        mode,
                        id: surface.current.clone().unwrap_or_default(),
                        result: Ok(()),
                        reply: Some(reply),
                        edit,
                    })));
                }
                Some(target) => {
                    drop(permit);
                    let response = mode_request(shared, &surface.kind, &target);
                    // Optimistic, so back-to-back changes plan against what
                    // the agent will be in once the queued requests are done.
                    shared.modes.lock().current = Some(target.clone());
                    let inbox = self.tx.downgrade();
                    tokio::spawn(async move {
                        let result = response.await;
                        if let Some(tx) = inbox.upgrade() {
                            let _ = tx
                                .send(Inbound::Cmd(Cmd::SettingApplied(Setting::Mode {
                                    mode,
                                    id: target,
                                    result,
                                    reply: Some(reply),
                                    edit,
                                })))
                                .await;
                        }
                    });
                }
            }
        }
        // Bounded, failing closed: past the stall deadline, or at teardown,
        // the edit is refused, never reported done. The actor still applies
        // the confirmation in order and then reports the mode it applied, so
        // the daemon learns when it took effect.
        let wait = shared
            .conn
            .router
            .stall_timeout()
            .min(deadline.saturating_duration_since(Instant::now()));
        match tokio::time::timeout(wait, &mut applied).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(HarnessError::Closed),
            Err(_) => {
                // The timeout is decided under the turn lock, against the
                // completion: either the edit is still open (abandoned now,
                // authority withdrawn in the same step) or it completed
                // first and its result is already in the channel.
                let mut turns = shared.turns.lock();
                if turns.mode_edits.contains_key(&edit_id.0) {
                    turns.abandoned_edits.insert(edit_id.0);
                    turns.withdraw();
                    return Err(HarnessError::Timeout(
                        "the session did not apply the mode change in time",
                    ));
                }
                drop(turns);
                applied.try_recv().unwrap_or(Err(HarnessError::Closed))
            }
        }
    }

    /// Reconciles the agent to the spec's permission mode at open, whether
    /// the session is new, resumed or forked. Any restricting mode that
    /// cannot be enforced is an error.
    async fn enforce_initial_mode(
        &self,
        spec: &SessionSpec,
        deadline: Instant,
        events: &mut Vec<HarnessEvent>,
    ) -> Result<(), HarnessError> {
        let shared = &self.shared;
        let want = spec.permission_mode;
        let surface = shared.modes.lock().clone();
        let mut warn = |code: &str, message: String| {
            events.push(HarnessEvent::Event(notice_event(
                Severity::Warning,
                code,
                message,
            )));
        };
        // A `full_access_on_ask` agent runs `FullAccess` on its `Ask` mode,
        // which the daemon's approvals rely on: that mode is enforced too.
        let wire = shared.agent.wire_mode(want);
        let enforce = restricts(want) || wire != want;
        match plan_mode(wire, &shared.agent.mode_overrides, &surface) {
            ModePlan::Noop => Ok(()),
            ModePlan::Set(target) => {
                let result = match (spec.select.as_deref(), &surface.kind) {
                    (Some(select), ModeKind::ConfigOption(id)) => self
                        .select_config(select, None, id, &target, deadline)
                        .await?
                        .map(drop),
                    _ => mode_request(shared, &surface.kind, &target).await,
                };
                match result {
                    Ok(()) => {
                        let mut modes = shared.modes.lock();
                        modes.current = Some(target.clone());
                        modes.confirmed = Some(target);
                        Ok(())
                    }
                    Err(error) if enforce => Err(agent_refused(error)),
                    Err(error) => {
                        // Doubt at open: no automatic authority.
                        shared.turns.lock().withdraw();
                        warn("permission_mode_unmapped", error.to_string());
                        Ok(())
                    }
                }
            }
            ModePlan::NoSurface => match want {
                // Without modes the agent asks through
                // `session/request_permission`: that is `Ask`.
                PermissionMode::Ask => Ok(()),
                // Its Ask mode cannot be put in place, so `FullAccess` on it
                // cannot be enforced either.
                PermissionMode::FullAccess if enforce => Err(HarnessError::Unsupported(
                    "the agent exposes no session modes, so FullAccess (which runs on its Ask \
                     mode) cannot be enforced",
                )),
                PermissionMode::FullAccess => {
                    warn(
                        "permission_mode_unsupported",
                        "the agent exposes no session modes; FullAccess cannot be enforced and \
                         it will keep asking"
                            .to_owned(),
                    );
                    Ok(())
                }
                PermissionMode::AcceptEdits | PermissionMode::Plan => {
                    Err(HarnessError::Unsupported(
                        "the agent exposes no session modes, so the requested permission mode \
                         cannot be enforced",
                    ))
                }
            },
            ModePlan::Unmapped => {
                let current = surface
                    .current
                    .as_deref()
                    .and_then(|id| classify_mode(&shared.agent.mode_overrides, id));
                match want {
                    PermissionMode::FullAccess if enforce => Err(no_mode(want)),
                    PermissionMode::AcceptEdits | PermissionMode::Plan => Err(no_mode(want)),
                    // Unknown mode names are not evidence of autonomy; a mode
                    // we recognise as more permissive is.
                    PermissionMode::Ask
                        if matches!(
                            current,
                            Some(PermissionMode::AcceptEdits | PermissionMode::FullAccess)
                        ) =>
                    {
                        Err(HarnessError::Protocol(
                            "ACP agent has no mode for the permission mode Ask. The agent is already in a more permissive mode."
                                .into(),
                        ))
                    }
                    _ => {
                        // Doubt at open: no automatic authority.
                        shared.turns.lock().withdraw();
                        warn("permission_mode_unmapped", no_mode(want).to_string());
                        if let Some(actual) = current.filter(|c| *c != want) {
                            shared.record_mode(actual);
                            events.push(HarnessEvent::PermissionMode(actual));
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    async fn select_config(
        &self,
        select: &SelectChoice,
        what: Option<Named>,
        id: &str,
        target: &str,
        open_deadline: Instant,
    ) -> Result<Result<Vec<SessionConfigOption>, HarnessError>, HarnessError> {
        let shared = &self.shared;
        let method = "session/set_config_option";
        let permit = reserve_dispatch(&self.tx).await?;
        let (done, reply) = oneshot::channel();
        let final_select = matches!(what, Some(Named::Model)) && id == select.id;
        let id = acp::SessionConfigId::new(id);
        let request = SetSessionConfigOptionRequest::new(shared.acp_id.clone(), id.clone(), target);
        let prepared = shared.cx.prepare_request(request);
        let cancel = prepared.cancellation_handle();
        let state = (permit, done, select.clone(), id, target.to_owned());
        let slot = Arc::new(Mutex::new(Some(state)));
        let mode_caps = shared.caps.clone();
        let complete = move |result: Result<Vec<SessionConfigOption>, HarnessError>| {
            let Some((permit, done, select, id, target)) = slot.lock().take() else {
                return false;
            };
            if let Some(what) = what {
                let setting = Setting::Named {
                    what,
                    result,
                    done: Some(done),
                    ticket: None,
                };
                permit.send(Inbound::Cmd(Cmd::SettingApplied(setting)));
            } else {
                let result = result.and_then(|mut values| {
                    let checked = check_mode_reply(&values, &id.0, &target, &mode_caps);
                    let offered = isolate(&mut values, &select);
                    permit.send(Inbound::Cmd(Cmd::SelectOffer(offered)));
                    checked.map(|()| values)
                });
                let _ = done.send(result);
            }
            true
        };
        let callback = complete.clone();
        let caps = shared.caps.clone();
        let (sent, wait) = oneshot::channel();
        let registered = {
            let _turns = shared.turns.lock();
            shared.check_open().map_err(HarnessError::not_dispatched)?;
            let mut options = shared.options.lock();
            if final_select && !options.select_offered {
                return Err(select_error().not_dispatched());
            }
            options.pending += usize::from(what.is_some());
            prepared.on_receiving_result(move |result| async move {
                let result = result.map_err(|error| map_rpc_error(&error, method, &caps));
                callback(result.map(|response| response.config_options));
                let _ = sent.send(());
                Ok(())
            })
        };
        if let Err(error) = registered {
            complete(Err(map_rpc_error(&error, method, &shared.caps)));
        } else {
            let finish = complete.clone();
            let mut guard = ConfigWait(Some(move |error| {
                if finish(Err(error)) {
                    let _ = cancel.cancel();
                }
            }));
            let deadline = open_deadline.min(Instant::now() + shared.tuning.new_session_timeout);
            if let Ok(result) = tokio::time::timeout_at(deadline, wait).await {
                guard.0 = None;
                if result.is_err() {
                    complete(Err(HarnessError::Closed));
                }
            } else {
                if let Some(cancel) = guard.0.take() {
                    cancel(HarnessError::Timeout(method));
                }
                if deadline == open_deadline {
                    return Err(HarnessError::Timeout("open ACP session"));
                }
            }
        }
        let received = tokio::select! {
            result = reply => result.ok(),
            () = self.tx.closed() => None,
        };
        if let Some(result) = received {
            if !self.tx.is_closed() && !matches!(result, Err(HarnessError::Closed)) {
                return Ok(result);
            }
        } else {
            let mut options = shared.options.lock();
            options.pending = options.pending.saturating_sub(usize::from(what.is_some()));
        }
        Err(HarnessError::Closed.not_dispatched())
    }

    async fn apply_named(
        &self,
        what: Named,
        wanted: &str,
        select: Option<&SelectChoice>,
        deadline: Instant,
        events: &mut Vec<HarnessEvent>,
    ) -> Result<(), HarnessError> {
        let mut warn = |code: &str, message: String| {
            let message = self.shared.clean(message);
            events.push(HarnessEvent::Event(notice_event(
                Severity::Warning,
                code,
                format!("{message}; the agent keeps its own"),
            )));
        };
        let (unavailable, failed) = what.codes();
        let noun = what.noun();
        let found = what.find(&self.shared.options.lock().values, wanted);
        let Some(choice) = found else {
            warn(
                unavailable,
                format!("the agent offers no {noun} matching `{wanted}`"),
            );
            return Ok(());
        };
        if choice.is_current {
            return Ok(());
        }
        let reply = match select {
            Some(select) => {
                let id = &choice.config_id;
                self.select_config(select, Some(what), id, &choice.value, deadline)
                    .await?
            }
            None => self.request(what, &choice).await,
        };
        let message = match reply {
            Ok(values) if current_of(&values, what) == Some(choice.value.as_str()) => {
                return Ok(());
            }
            Ok(_) => format!("the agent did not switch the {noun} to `{wanted}`"),
            Err(error) => format!("setting the {noun} to `{wanted}` failed: {error}"),
        };
        warn(failed, message);
        Ok(())
    }

    /// Sends `choice` and waits for the agent's reply, which the actor has
    /// applied to the cache by then (in wire order with the agent's updates).
    async fn request(
        &self,
        what: Named,
        choice: &ModelChoice,
    ) -> Result<Vec<SessionConfigOption>, HarnessError> {
        let (done, reply) = oneshot::channel();
        {
            let _turns = self.shared.turns.lock();
            self.shared.check_open()?;
            let mut options = self.shared.options.lock();
            let extra = options.select.as_deref();
            if !options.select_offered && extra.is_some_and(|opt| opt.id == choice.config_id) {
                return Err(select_error());
            }
            self.send_choice(&mut options, what, choice, Some(done));
        }
        reply.await.unwrap_or(Err(HarnessError::Closed))
    }

    /// Applies and confirms the wanted model, then the wanted effort (owner
    /// Q4): a request for each, also when the cache says it is current, and
    /// every reply must show every id asked for so far. A wanted model is
    /// required (the caller checks), and a reply without a model selector
    /// fails. The strict check during create also requires an effort selector.
    /// The agent's latest reply, never the shared cache, names the options.
    /// The caller holds the config lock.
    async fn confirm(
        &self,
        require_effort: bool,
        setting: &mut Option<Named>,
    ) -> Result<Vec<SessionConfigOption>, ConfirmationError> {
        #[cfg(feature = "live")]
        let require_effort = require_effort || self.shared.agent.require_effort;
        let fence = &self.shared.conn.settings_fence;
        let id = self.shared.acp_id.0.as_ref();
        fence.settled(id).await;
        let (want_model, want_effort, mut last) = {
            let options = self.shared.options.lock();
            (
                options.want_model.clone(),
                options.want_effort.clone(),
                options.replied.clone(),
            )
        };
        let mut asked: Vec<(Named, String)> = Vec::with_capacity(2);
        for (what, want) in [(Named::Model, want_model), (Named::Effort, want_effort)] {
            let Some(want) = want else { continue };
            let noun = what.noun();
            // Never a new request while an earlier one is unanswered: its late
            // reply could still move the agent after this confirmation.
            fence.settled(id).await;
            *setting = Some(what);
            if matches!(what, Named::Effort) && !offers_effort(&last) {
                if require_effort {
                    return Err(ConfirmationError {
                        failure: ConfirmationFailure::Rejected,
                        setting: Some(what),
                        reason: "the agent omitted the effort selector".into(),
                    });
                }
                continue;
            }
            let Some(choice) = what.find_by(&last, &want, true) else {
                return Err(ConfirmationError {
                    failure: ConfirmationFailure::Rejected,
                    setting: Some(what),
                    reason: format!("the agent offers no {noun} `{want}`"),
                });
            };
            let reply = self
                .request(what, &choice)
                .await
                .map_err(|error| ConfirmationError {
                    failure: ConfirmationFailure::Unknown,
                    setting: Some(what),
                    reason: format!("setting the {noun} to `{want}` failed: {error}"),
                })?;
            // Every reply shows every id asked for so far: the last one, both.
            asked.push((what, want));
            for (setting, requested) in asked.iter().rev() {
                let now = current_of(&reply, *setting);
                if now != Some(requested.as_str()) {
                    return Err(ConfirmationError {
                        failure: if matches!((what, *setting), (Named::Effort, Named::Model)) {
                            ConfirmationFailure::ModelMovedAfterEffort
                        } else {
                            ConfirmationFailure::Rejected
                        },
                        setting: Some(*setting),
                        reason: if self.shared.caps.routed {
                            invalid_routed_reply("session/set_config_option", &self.shared.caps)
                                .to_string()
                        } else {
                            format!(
                                "the agent answered with {} `{}`, not `{requested}`",
                                setting.noun(),
                                now.unwrap_or("unknown")
                            )
                        },
                    });
                }
            }
            last = reply;
        }
        Ok(last)
    }

    /// At an open with a hold from the row: a pair the person chose while the
    /// session was not open is applied and confirmed now. The hold stays
    /// until the daemon commits. Otherwise the daemon is told the pair the
    /// agent runs (the open reply is authoritative: a reply that came while
    /// the session was parked is reconciled by it).
    async fn reopen_hold(&self, hold: &fleet_core::model::ModelHold) -> HarnessEvent {
        let wanted = {
            let mut options = self.shared.options.lock();
            options.hold = Some(hold.reason.clone());
            options.want_model.is_some()
        };
        // Nothing to confirm without a wanted model: the hold stays.
        if hold.chosen && wanted {
            let confirmed = self
                .confirm_by(Instant::now() + CONFIRM_BUDGET, false)
                .await;
            let mut options = self.shared.options.lock();
            match confirmed {
                Ok(last) => {
                    return HarnessEvent::ModelFault {
                        origin: ModelReportOrigin::Open,
                        revision: self.shared.sink.model_revision(),
                        standing: false,
                        running: current_of(&last, Named::Model).map(Into::into),
                        running_effort: current_of(&last, Named::Effort).map(Into::into),
                        reason: None,
                    };
                }
                Err(ConfirmationError {
                    failure, reason, ..
                }) => {
                    let _ = self.shared.open_model_failure.set(failure);
                    options.hold_for(&reason);
                }
            }
            return options.hold_event(self.shared.sink.model_revision(), ModelReportOrigin::Open);
        }
        self.shared
            .options
            .lock()
            .hold_event(self.shared.sink.model_revision(), ModelReportOrigin::Open)
    }

    /// The config lock, by `deadline`.
    async fn config_lock(&self, deadline: Instant) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        tokio::time::timeout_at(deadline, self.shared.config.lock())
            .await
            .ok()
    }

    /// Applies and confirms under the config lock, by `deadline`.
    async fn confirm_by(
        &self,
        deadline: Instant,
        require_effort: bool,
    ) -> Result<Vec<SessionConfigOption>, ConfirmationError> {
        let mut setting = None;
        tokio::time::timeout_at(deadline, self.confirm(require_effort, &mut setting))
            .await
            .unwrap_or_else(|_| {
                let secs = CONFIRM_BUDGET.as_secs();
                let id = self.shared.acp_id.0.as_ref();
                Err(ConfirmationError {
                    failure: ConfirmationFailure::TimedOut,
                    setting,
                    reason: if self.shared.conn.settings_fence.unanswered(id) {
                        format!(
                            "a model or effort request is still unanswered after {secs} s (if the \
                             agent never answers, its process must exit or be restarted before a \
                             choice can be confirmed)"
                        )
                    } else {
                        format!("the agent did not confirm within {secs} s")
                    },
                })
            })
            .map_err(|mut error| {
                error.reason = self.shared.clean(error.reason);
                error
            })
    }

    async fn confirm_startup_effort(
        &self,
        deadline: Instant,
    ) -> Result<Option<HarnessEvent>, HarnessError> {
        let _config = self
            .config_lock(deadline)
            .await
            .ok_or(HarnessError::Timeout("model or effort confirmation"))?;
        match self.confirm_by(deadline, true).await {
            Ok(_) => Ok(None),
            Err(error) if error.failure == ConfirmationFailure::ModelMovedAfterEffort => {
                let mut options = self.shared.options.lock();
                options.hold_for(&error.reason);
                Ok(Some(options.hold_event(
                    self.shared.sink.model_revision(),
                    ModelReportOrigin::Open,
                )))
            }
            Err(error) => Err(error.into_startup_error()),
        }
    }

    /// Refuses a guarded prompt for `why`, with an error notice the person
    /// sees. `hold` also starts the model fault, which only the person's
    /// explicit choice ends; the daemon's row keeps it (the wanted pair stays
    /// the person's, inert while the hold stands).
    fn refuse(&self, why: &str, hold: bool) -> HarnessError {
        let mut options = self.shared.options.lock();
        let text = options.refusal(why, hold || options.hold.is_some());
        let text = self.shared.clean(text);
        let mut events = vec![HarnessEvent::Event(notice_event(
            Severity::Error,
            "prompt_refused",
            text.clone(),
        ))];
        if hold && options.hold.is_none() {
            options.hold_for(why);
            events.push(options.hold_event(
                self.shared.sink.model_revision(),
                ModelReportOrigin::Observed,
            ));
        }
        self.emit(events);
        HarnessError::Unavailable(text)
    }

    /// A model or effort change on an agent without `require_model`: sent
    /// now, its outcome applied by the actor (a warning if it fails).
    fn change(&self, what: Named, value: &str) -> Result<(), HarnessError> {
        let mut options = self.shared.options.lock();
        // Not `Unsupported`: that asks the daemon for a restart, which would
        // not make the agent offer it.
        let choice = what.find(&options.values, value).ok_or_else(|| {
            HarnessError::Protocol(self.shared.clean(format!(
                "the agent offers no {} matching `{value}`",
                what.noun()
            )))
        })?;
        if !choice.is_current {
            self.send_choice(&mut options, what, &choice, None);
        }
        Ok(())
    }

    /// A model or effort change of a guarded session: what it wants from now
    /// on, applied and confirmed before the next prompt, and kept across a
    /// reopen. It waits for a prompt's confirmation in progress.
    async fn set_want(&self, what: Named, value: &str) -> Result<(), HarnessError> {
        let deadline = Instant::now() + ENQUEUE_BUDGET;
        let _config = self
            .config_lock(deadline)
            .await
            .ok_or(HarnessError::Timeout("model or effort change"))?;
        *self.shared.options.lock().want(what) = Some(value.to_owned());
        Ok(())
    }

    /// Emits events from the handle through the urgent queue, which never
    /// waits for room in the inbox (a full inbox must not drop a refusal or a
    /// model fault report).
    fn emit(&self, events: Vec<HarnessEvent>) {
        if !events.is_empty() {
            self.shared.urgent.lock().extend(events);
            self.shared.urgent_ready.notify_one();
        }
    }

    /// The model guard before a new prompt (a turn or a compaction): the
    /// config lock, no hold, then apply and confirm. The guard it
    /// returns is held until the prompt is sent. `None`: not guarded.
    async fn guard_prompt(
        &self,
        deadline: Instant,
        turn: Option<TurnId>,
    ) -> Result<Option<tokio::sync::MutexGuard<'_, ()>>, HarnessError> {
        let shared = &self.shared;
        if !shared.agent.require_model {
            return Ok(None);
        }
        let Some(config) = self.config_lock(deadline).await else {
            let why = format!(
                "another model or effort change did not finish within {} s",
                CONFIRM_BUDGET.as_secs()
            );
            return Err(self.refuse(&why, false));
        };
        self.refuse_on_hold()?;
        let (model_chosen, startup_effort) = {
            let mut options = shared.options.lock();
            let startup_effort = options
                .startup_effort_turn
                .take_if(|expected| Some(*expected) == turn)
                .is_some();
            (options.want_model.is_some(), startup_effort)
        };
        if !model_chosen {
            return Err(self.refuse(
                "no model is chosen for this session (the agent's default is kept only when a \
                 new session names none and the agent reports one): choose a model",
                false,
            ));
        }
        let last = match self.confirm_by(deadline, startup_effort).await {
            Ok(last) => last,
            Err(error) if startup_effort && matches!(error.setting, Some(Named::Effort)) => {
                return Err(error.into_startup_error());
            }
            Err(error) => return Err(self.refuse(&error.reason, true)),
        };
        // The model has no effort selector: no effort applies, and the
        // record says so.
        let cleared = {
            let mut options = shared.options.lock();
            let cleared = options.want_effort.is_some() && !offers_effort(&last);
            if cleared {
                options.want_effort = None;
            }
            cleared.then(|| {
                options.hold_event(shared.sink.model_revision(), ModelReportOrigin::Observed)
            })
        };
        if let Some(report) = cleared {
            self.emit(vec![report]);
        }
        Ok(Some(config))
    }

    /// Refuses a prompt while a hold stands.
    fn refuse_on_hold(&self) -> Result<(), HarnessError> {
        let hold = self.shared.options.lock().hold.clone();
        match hold {
            Some(hold) => {
                let why =
                    format!("{hold}; only the person's choice of a model or effort ends this");
                Err(self.refuse(&why, false))
            }
            None => Ok(()),
        }
    }

    /// A guarded session takes no mid-turn message: it could not be
    /// confirmed when it is sent. It waits for the next turn instead.
    fn refuse_steer(&self) -> Result<(), HarnessError> {
        if self.shared.agent.require_model {
            return Err(self.refuse(
                "a session that names its model takes no message in the middle of a turn \
                 (it could not be confirmed when sent); send it again when the turn ends",
                false,
            ));
        }
        Ok(())
    }

    /// Sends a model or effort change; the actor applies its outcome.
    fn send_choice(
        &self,
        options: &mut SessionOptions,
        what: Named,
        choice: &ModelChoice,
        done: Option<oneshot::Sender<Result<Vec<SessionConfigOption>, HarnessError>>>,
    ) {
        options.pending += 1;
        let response = model_request(&self.shared, choice);
        if self.shared.agent.require_model {
            // The fence lives with the process: a reopen of this session on
            // it sees the request, and the reply reaches whichever instance
            // holds the session's route by then.
            let conn = Arc::clone(&self.shared.conn);
            let id = self.shared.acp_id.0.to_string();
            let ticket = FenceTicket::enter(&conn, &id);
            tokio::spawn(async move {
                let result = response.await;
                let setting = Setting::Named {
                    what,
                    result,
                    done,
                    ticket: Some(ticket),
                };
                let router = Arc::clone(&conn.router);
                router
                    .route_prompt_done(&id, Inbound::Cmd(Cmd::SettingApplied(setting)))
                    .await;
            });
            return;
        }
        let inbox = self.tx.downgrade();
        #[cfg(feature = "test-support")]
        let update = self.shared.agent.select_update.clone();
        tokio::spawn(async move {
            let result = response.await;
            #[cfg(feature = "test-support")]
            wait_select_update(update.as_ref()).await;
            if let Some(tx) = inbox.upgrade() {
                let setting = Setting::Named {
                    what,
                    result,
                    done,
                    ticket: None,
                };
                let _ = tx.send(Inbound::Cmd(Cmd::SettingApplied(setting))).await;
            }
        });
    }

    /// The agent's models and efforts as it offered them to this session when
    /// it opened, before the caller's model and effort were applied.
    pub(crate) fn advertised(&self) -> Advertised {
        self.shared
            .opened
            .get()
            .cloned()
            .unwrap_or_else(|| Advertised::of(&self.shared.options.lock().values, &[], false))
    }

    fn with_live_restore_route<T>(&self, run: impl FnOnce() -> T) -> Option<T> {
        let shared = &self.shared;
        let _turns = shared.turns.lock();
        if shared.closing.load(Ordering::Acquire) || shared.closed.load(Ordering::Acquire) {
            return None;
        }
        shared.conn.while_alive(|| {
            shared.conn.permission_claims.with_live_route(
                shared.acp_id.0.as_ref(),
                shared.route_token.load(Ordering::Acquire),
                run,
            )
        })?
    }

    /// Winds the actor down after a failed `open`: nothing is emitted. The
    /// session is also closed on the agent when this open created it.
    async fn abort(&self, close_remote: bool) {
        let (reply, done) = oneshot::channel();
        let limit = self.shared.tuning.close_timeout * 2;
        let _ = tokio::time::timeout(limit, async {
            if self
                .tx
                .send(Inbound::Cmd(Cmd::Abort {
                    close_remote,
                    reply,
                }))
                .await
                .is_ok()
            {
                let _ = done.await;
            }
        })
        .await;
    }
}

// ---------------------------------------------------------------------------
// The handle
// ---------------------------------------------------------------------------

/// Reads the attached images of `input` that go inline: all of them when the
/// agent advertised `promptCapabilities.image`, none otherwise. Keyed by the
/// block's index; an image that cannot go inline is sent as a link.
async fn inline_images(
    session: fleet_core::SessionId,
    input: &TurnInput,
    takes_images: bool,
) -> Result<HashMap<usize, InlineImage>, HarnessError> {
    let mut out = HashMap::new();
    for (index, block) in input.content.iter().enumerate() {
        let Some((path, meta)) = block.as_attachment() else {
            continue;
        };
        if let Some(image) =
            attachments::read_inline_image(session, input, &path, meta, takes_images).await?
        {
            out.insert(index, image);
        }
    }
    Ok(out)
}

/// The ACP prompt for `input`: text blocks, a `resource_link` per reference
/// (every agent must take one), and an `image` block for each attached image
/// in `images` (see [`inline_images`]). Also the text to recognize the
/// agent's echo by, and how many blob images were skipped.
fn to_prompt(
    input: &TurnInput,
    images: &HashMap<usize, InlineImage>,
) -> Result<(Vec<acp::ContentBlock>, String, usize), HarnessError> {
    let mut blocks = Vec::with_capacity(input.content.len());
    let mut echo = String::new();
    let mut skipped = 0;
    for (index, block) in input.content.iter().enumerate() {
        match block {
            ContentBlock::Text { text } => {
                echo.push_str(text);
                blocks.push(acp::ContentBlock::from(text.as_str()));
            }
            ContentBlock::Resource { uri, attachment } => {
                let name = uri
                    .rsplit('/')
                    .find(|s| !s.is_empty())
                    .unwrap_or(uri.as_str());
                let encoded;
                let uri = if attachment.is_some() {
                    let refused = || {
                        HarnessError::Unsupported("cannot represent the attachment location")
                            .not_dispatched()
                    };
                    let (native, _) = block.as_attachment().ok_or_else(refused)?;
                    let native = std::path::Path::new(native.as_ref());
                    encoded = url::Url::from_file_path(native).map_err(|()| refused())?;
                    if encoded.to_file_path().map_err(|()| refused())?.as_os_str()
                        != native.as_os_str()
                    {
                        return Err(refused());
                    }
                    encoded.as_str()
                } else {
                    uri.as_str()
                };
                if let Some(image) = images.get(&index) {
                    blocks.push(acp::ContentBlock::Image(
                        acp::ImageContent::new(image.data.as_str(), image.mime).uri(uri.to_owned()),
                    ));
                    continue;
                }
                let link = acp::ResourceLink::new(name, uri);
                let link = match attachment {
                    Some(meta) => link
                        .title(meta.name.to_string())
                        .mime_type(meta.mime.to_string())
                        .size(i64::try_from(meta.size).ok()),
                    None => link,
                };
                blocks.push(acp::ContentBlock::ResourceLink(link));
            }
            // Images arrive as content-addressed blob refs the adapter cannot
            // dereference.
            ContentBlock::Image { .. } => skipped += 1,
        }
    }
    Ok((blocks, echo, skipped))
}

impl AcpSession {
    async fn prepare_prompt(
        &self,
        input: &TurnInput,
    ) -> Result<(Vec<acp::ContentBlock>, String), HarnessError> {
        let images = inline_images(self.shared.owner, input, self.shared.caps.image).await?;
        let (prompt, echo, skipped) = to_prompt(input, &images)?;
        if prompt.is_empty() {
            return Err(HarnessError::Unsupported(if skipped > 0 {
                "image-only input"
            } else {
                "empty input"
            }));
        }
        Ok((prompt, echo))
    }

    async fn actor_decision<T>(
        &self,
        operation: &'static str,
        command: impl FnOnce(oneshot::Sender<Result<T, HarnessError>>) -> Cmd,
    ) -> Result<T, HarnessError> {
        let deadline = Instant::now() + ENQUEUE_BUDGET;
        let _work = self
            .shared
            .conn
            .router
            .work_until(deadline)
            .await
            .map_err(HarnessError::not_dispatched)?;
        let permit = reserve_dispatch(&self.tx).await?;
        let (reply, mut accepted) = oneshot::channel();
        permit.send(Inbound::Cmd(command(reply)));
        if let Ok(result) = tokio::time::timeout_at(deadline, &mut accepted).await {
            return result.unwrap_or(Err(HarnessError::Closed));
        }
        accepted.close();
        accepted
            .try_recv()
            .unwrap_or(Err(HarnessError::Timeout(operation)))
    }

    async fn dispatch_prompt(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        model_hook: Option<&TurnModelHook<'_>>,
        cancel: Option<&LaunchCancellation>,
        compacting: bool,
    ) -> Result<(), HarnessError> {
        let shared = &self.shared;
        let work = shared
            .conn
            .router
            .work_until(Instant::now() + ENQUEUE_BUDGET)
            .await
            .map_err(HarnessError::not_dispatched)?;
        if !compacting {
            self.preflight_turn(&input)?;
        }
        let (prompt, echo) = self
            .prepare_prompt(&input)
            .await
            .map_err(|error| match error {
                HarnessError::Unsupported(_) | HarnessError::NotDispatched(_) => error,
                _ => error.not_dispatched(),
            })?;
        let (compact_deadline, compact) = if compacting {
            let permit = reserve_dispatch(&self.tx).await?;
            let (deadline, accepted) = oneshot::channel();
            (Some(deadline), Some((permit, accepted)))
        } else {
            (None, None)
        };
        let permit = reserve_dispatch(&self.tx).await?;
        // The confirmation's budget starts once the queue has room.
        let deadline = Instant::now() + CONFIRM_BUDGET;
        // A guarded session's model and effort are applied and confirmed under
        // the config lock, held until the prompt is sent.
        let config = self
            .guard_prompt(deadline, (!compacting).then_some(turn))
            .await?;
        #[cfg(feature = "test-support")]
        if !compacting && let Some(gate) = &shared.agent.prompt_confirmed_gate {
            gate();
        }
        check_admission(shared.build_check.as_ref()).map_err(HarnessError::not_dispatched)?;
        let model_hook = model_hook.filter(|_| config.is_some());
        let (wake, accepted) = oneshot::channel();
        let verdict = PromptVerdict::default();
        let check = {
            let mut turns = shared.turns.lock();
            shared.check_open().map_err(HarnessError::not_dispatched)?;
            AuthorityEpoch::check(epoch.as_ref())?;
            if turns.busy() {
                return Err(HarnessError::Busy);
            }
            if shared
                .guard
                .as_ref()
                .is_some_and(|guard| guard.pending_steer(&shared.acp_id.0, shared.caps.steer))
            {
                return Err(HarnessError::Busy);
            }
            // Serialize the snapshot and prompt enqueue with setting requests.
            // An unresolved change leaves attribution unknown for this whole turn.
            let options = shared.options.lock();
            let model_notice = model_hook.and_then(|observe| {
                observe(TurnModelEvent::Confirmed(current_of(
                    &options.replied,
                    Named::Model,
                )))
            });
            let sequence = turns.next_sequence;
            turns.next_sequence += 1;
            let key = PromptKey {
                route: shared.route_token.load(Ordering::Acquire),
                turn: sequence,
                sequence,
            };
            let weak = Arc::downgrade(shared);
            let check = CheckedPrompt {
                shared: Arc::new(move || weak.upgrade()),
                key,
            };
            let start = Cmd::StartTurn {
                turn,
                content: (input.meta.echo(), input.content),
                echo,
                attribution: options.attribution(),
                model_notice: model_notice.map(Box::new),
            };
            let pending = PendingPrompt {
                key,
                turn,
                compacting,
                epoch,
                cancel: cancel.cloned(),
                held: input.meta.held_settings().cloned(),
                deadline,
                compact_deadline,
                start: Some((start, permit)),
                refused: Arc::clone(&self.refused),
            };
            let receipt = PromptReceipt {
                verdict: Arc::clone(&verdict),
                wake,
            };
            shared.turn_reserved.store(true, Ordering::Release);
            turns.prompt = Some((pending, receipt));
            if let Some((permit, deadline)) = compact {
                drop(work);
                permit.send(Inbound::Cmd(Cmd::Compact {
                    check: check.clone(),
                    prompt,
                    deadline,
                }));
            } else if let Err(error) = shared.register_prompt(check.clone(), prompt) {
                let busy = matches!(&error, HarnessError::NotDispatched(cause) if matches!(**cause, HarnessError::Busy));
                let cancelled = busy && cancel.is_some_and(LaunchCancellation::is_cancelled);
                let cancelled = cancelled.then(|| HarnessError::LaunchCancelled.not_dispatched());
                turns.prompt.take();
                shared.discard_prompt(key);
                if let Some(observe) = model_hook {
                    observe(TurnModelEvent::DispatchFailed);
                }
                return Err(cancelled.unwrap_or(error));
            }
            check
        };
        let wait = PromptWait {
            check,
            verdict,
            hook: model_hook,
        };
        let error = tokio::select! {
            biased;
            Some(()) = OptionFuture::from(cancel.map(|cancel| cancel.token().cancelled())) => HarnessError::LaunchCancelled,
            _ = tokio::time::timeout_at(deadline, accepted) => HarnessError::Timeout("harness did not answer in time"),
        };
        wait.settle(error).unwrap_or(Err(HarnessError::Closed))
    }

    async fn dispatch_steer(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let deadline = Instant::now() + HANDLE_CALL_BUDGET;
        self.refuse_steer()?;
        refuse_compact_prompt(&input)?;
        let text = input
            .content
            .iter()
            .map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Option<String>>()
            .filter(|text| !text.is_empty() && input.attachments.is_empty())
            .ok_or(HarnessError::Unsupported("ACP steer requires text only"))?;
        let shared = &self.shared;
        let (wake, writer) = oneshot::channel();
        let (reply, peer) = oneshot::channel();
        let wait = {
            let mut turns = shared.turns.lock();
            shared.check_open().map_err(HarnessError::not_dispatched)?;
            let active = turns
                .active
                .as_ref()
                .filter(|active| !active.steered && turns.prompt.is_none())
                .ok_or_else(|| HarnessError::Busy.not_dispatched())?;
            let turn = active.id;
            let key = PromptKey {
                route: shared.route_token.load(Ordering::Acquire),
                turn: active.first_sequence,
                sequence: turns.next_sequence,
            };
            turns.next_sequence += 1;
            let weak = Arc::downgrade(shared);
            let check = CheckedPrompt {
                shared: Arc::new(move || weak.upgrade()),
                key,
            };
            let bridge = shared
                .conn
                .publications
                .as_ref()
                .ok_or_else(|| HarnessError::Closed.not_dispatched())?;
            let prepared = shared
                .prepare_prompt(key, vec![text.as_str().into()], Some(check.clone()))
                .ok_or_else(|| HarnessError::Busy.not_dispatched())?;
            let id = prepared.raw_id().clone();
            let published = shared.prompt_ack(Some(key));
            let router = Arc::clone(&shared.conn.router);
            let process = Arc::clone(&shared.conn.prompts);
            let session = Arc::clone(&shared.acp_id.0);
            if prepared
                .on_receiving_result(move |result| async move {
                    if published.is_some_and(|published| *published.borrow()) {
                        let outcome = steer_receipt(&result);
                        if prompt_transport_lost(&result) {
                            let _ = reply.send(outcome);
                        } else {
                            router
                                .route_prompt_done(
                                    &session,
                                    Inbound::Cmd(Cmd::SteerReceipt {
                                        settlement: PromptSettlement {
                                            process,
                                            session: Arc::clone(&session),
                                            key,
                                        },
                                        turn,
                                        content: (input.meta.echo(), input.content),
                                        outcome,
                                        reply,
                                    }),
                                )
                                .await;
                        }
                    }
                    Ok(())
                })
                .is_err()
            {
                bridge.take_checked(&id);
                shared.discard_prompt(key);
                return Err(HarnessError::Closed.not_dispatched());
            }
            let pending = PendingPrompt {
                key,
                turn,
                epoch,
                deadline,
                compacting: false,
                cancel: None,
                held: None,
                compact_deadline: None,
                start: None,
                refused: Arc::clone(&self.refused),
            };
            let verdict = PromptVerdict::default();
            turns.prompt = Some((
                pending,
                PromptReceipt {
                    verdict: Arc::clone(&verdict),
                    wake,
                },
            ));
            PromptWait {
                check,
                verdict,
                hook: None,
            }
        };
        let _ = tokio::time::timeout_at(deadline, writer).await;
        wait.settle(HarnessError::Timeout("ACP steer writer"))
            .unwrap_or_else(|| Err(HarnessError::Closed.not_dispatched()))?;
        tokio::time::timeout_at(deadline, peer)
            .await
            .map_err(|_| HarnessError::Timeout("ACP steer receipt; delivery unknown"))?
            .unwrap_or_else(|_| Err(steer_unknown()))
    }
}

#[async_trait]
impl HarnessSession for AcpSession {
    fn abandon_acp_open(&self) {
        self.shared.unresolved_open.store(true, Ordering::Release);
    }

    async fn detach_unpublished_acp_fork(&self) {
        self.abandon_acp_open();
        self.abort(false).await;
    }

    fn take_acp_exit(&self) -> Option<AcpExit> {
        self.shared.acp_exit.lock().take()
    }

    fn preflight_compact_command(&self, input: &TurnInput) -> Result<(), HarnessError> {
        if self.shared.guard.is_some() {
            refuse_compact_prompt(input)
        } else {
            Ok(())
        }
    }

    fn preflight_turn(&self, input: &TurnInput) -> Result<(), HarnessError> {
        self.shared
            .check_open()
            .map_err(HarnessError::not_dispatched)?;
        validate_prompt(input, self.shared.guard.is_some())
    }

    fn native_ref(&self) -> NativeRef {
        self.shared.native_ref()
    }

    fn history_turn_closed(&self, turn: TurnId) -> bool {
        *self.shared.history_closed_turn.lock() == Some(turn)
    }

    fn history_turn_started(&self, turn: TurnId) -> bool {
        *self.shared.history_started_turn.lock() == Some(turn)
    }

    fn start_verdict(&self, turn: TurnId) -> StartVerdict {
        match self.shared.turns.lock().start_verdict {
            Some((id, verdict)) if id == turn => verdict,
            _ => StartVerdict::Unknown,
        }
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        (*self.shared.history_latest_fork.lock() == Some(turn)).then(|| turn.to_string())
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        let shared = &self.shared;
        let session = shared.acp_id.0.as_ref();
        !shared.turns.lock().busy()
            && !shared.conn.prompts.pending(session)
            && shared
                .guard
                .as_ref()
                .is_none_or(|guard| !guard.pending(session))
            && point == turn.to_string()
            && (shared.history_started_turn.lock().is_none()
                || *shared.history_latest_fork.lock() == Some(turn))
    }

    async fn wait_history_process_exit(&self) -> bool {
        self.shared.conn.wait_history_process_exit().await
    }

    fn applied_turn_model(&self, turn: TurnId) -> Option<CompactString> {
        self.shared
            .options
            .lock()
            .applied_turn_model
            .as_ref()
            .filter(|(reported_turn, _)| *reported_turn == turn)
            .map(|(_, model)| model.clone())
    }

    fn os_pid(&self) -> Option<u32> {
        Some(self.shared.conn.pid())
    }

    fn parkable(&self) -> bool {
        !self.shared.turns.lock().busy() && self.shared.pending.lock().is_empty()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        self.start_turn_checked(turn, input, None).await
    }

    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        self.dispatch_prompt(turn, input, epoch, None, None, false)
            .await
    }

    async fn start_turn_with_model(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        model_hook: Option<&TurnModelHook<'_>>,
    ) -> Result<(), HarnessError> {
        self.dispatch_prompt(turn, input, epoch, model_hook, None, false)
            .await
    }

    async fn start_launch_turn(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        model_hook: Option<&TurnModelHook<'_>>,
        cancel: &LaunchCancellation,
    ) -> Result<(), HarnessError> {
        self.dispatch_prompt(turn, input, epoch, model_hook, Some(cancel), false)
            .await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.steer_checked(input, None).await
    }

    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        if self.shared.caps.steer {
            return self.dispatch_steer(input, epoch).await;
        }
        if !self.shared.agent.legacy_steer() {
            return Err(HarnessError::Unsupported("steer"));
        }
        if self.shared.agent.require_model {
            self.refuse_steer()?;
        }
        self.shared
            .check_open()
            .map_err(HarnessError::not_dispatched)?;
        let first_sequence = self
            .shared
            .turns
            .lock()
            .active
            .as_ref()
            .map(|active| active.first_sequence)
            .ok_or_else(|| {
                HarnessError::Protocol("no running turn to steer".into()).not_dispatched()
            })?;
        let (prompt, echo) = self.prepare_prompt(&input).await?;
        refuse_compact_prompt(&input)?;
        self.refuse_steer()?;
        self.actor_decision("ACP steer acceptance", |reply| Cmd::Steer {
            first_sequence,
            prompt,
            content: (input.meta.echo(), input.content),
            echo,
            epoch,
            reply,
        })
        .await
        .map_err(|error| match error {
            HarnessError::Closed | HarnessError::Timeout(_) => error.not_dispatched(),
            other => other,
        })
    }

    async fn compact(
        &self,
        turn: TurnId,
        instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        self.compact_checked(turn, instructions, None).await
    }

    async fn compact_checked(
        &self,
        turn: TurnId,
        instructions: Option<String>,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        if !self.shared.agent.compact_by_command {
            return Err(HarnessError::Unsupported("compact"));
        }
        if instructions
            .as_deref()
            .is_some_and(|text| !text.trim().is_empty())
        {
            return Err(HarnessError::Unsupported("compact instructions"));
        }
        self.shared
            .check_open()
            .map_err(HarnessError::not_dispatched)?;
        self.dispatch_prompt(turn, TurnInput::text("/compact"), epoch, None, None, true)
            .await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        let shared = &self.shared;
        let _work = shared
            .conn
            .router
            .work_until(Instant::now() + ENQUEUE_BUDGET)
            .await?;
        shared.check_open()?;
        let first_sequence = {
            let turns = shared.turns.lock();
            let Some(active) = &turns.active else {
                shared.finish_prompt(turns, None, |_, _| Err(HarnessError::Closed));
                return Ok(());
            };
            active.first_sequence
        };
        let permit = reserve(&self.tx).await?;
        let mut turns = shared.turns.lock();
        shared.check_open()?;
        if turns
            .active
            .as_ref()
            .is_some_and(|active| active.first_sequence == first_sequence)
            && shared.settle_running(&mut turns)
        {
            permit.send(Inbound::Cmd(Cmd::Interrupted {
                first_sequence,
                deadline: Instant::now() + shared.tuning.cancel_grace,
            }));
            shared.send_cancel(&mut turns)?;
        }
        Ok(())
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        self.respond_with_outcome(request, decision, None)
            .await
            .map(|_| ())
    }

    async fn respond_checked(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        self.respond_with_outcome(request, decision, epoch)
            .await
            .map(|_| ())
    }

    /// Every answer is bounded here (queue room, then the claimed commit),
    /// so the daemon sets no outer deadline.
    fn approval_has_own_deadline(&self) -> bool {
        true
    }

    /// Automatic answers are decided at this adapter's commit point from the
    /// mode it holds (see `on_permission`).
    fn answers_automatically(&self) -> bool {
        true
    }

    async fn respond_with_outcome(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<Decision, HarnessError> {
        // A form the agent already cancelled is no longer open.
        let withdrawal = self
            .shared
            .pending
            .lock()
            .withdrawal_for_answer(&request)
            .ok_or(HarnessError::UnknownRequest(request))?;
        // Every answer is committed by the actor at the one commit point
        // (`Shared::answer_approval`), in order with the turn's other events.
        let deadline = Instant::now() + ENQUEUE_BUDGET;
        let permit = reserve(&self.tx).await?;
        let (answer, outcome) = ApprovalAnswer::channel();
        permit.send(Inbound::Cmd(Cmd::Respond {
            request,
            decision,
            epoch,
            answer,
            withdrawal,
        }));
        outcome.until(deadline).await
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        self.set_permission_mode_for(mode, None).await
    }

    async fn set_permission_mode_for(
        &self,
        mode: PermissionMode,
        edit: Option<ModeEditId>,
    ) -> Result<(), HarnessError> {
        // A downgrade turns automatic authority off at once, before anything
        // else; any edit that does not apply cleanly does too.
        if mode != PermissionMode::FullAccess {
            self.shared.turns.lock().withdraw();
        }
        let _work = self.shared.conn.router.begin_work()?;
        let result = self.apply_permission_mode(mode, edit).await;
        if result.is_err() {
            self.shared.turns.lock().withdraw();
        }
        result
    }

    fn begin_mode_edit(&self, mode: PermissionMode) -> Option<ModeEditId> {
        let mut turns = self.shared.turns.lock();
        if mode != PermissionMode::FullAccess {
            turns.withdraw();
        }
        Some(ModeEditId(turns.register_mode_edit()))
    }

    fn held_settings(&self) -> Option<HeldSettings> {
        let turns = self.shared.turns.lock();
        let options = self.shared.options.lock();
        let modes = self.shared.modes.lock();
        Some(HeldSettings {
            mode: modes.confirmed.as_deref().map(Into::into),
            withdrawal: turns.withdrawn_at_open,
            model: options.want_model.as_deref().map(Into::into),
            effort: options.want_effort.as_deref().map(Into::into),
        })
    }

    fn automatic_withdrawal(&self) -> Option<bool> {
        self.shared.turns.lock().withdrawn_at_open
    }

    fn end_mode_edit(&self, edit: ModeEditId) {
        let mut turns = self.shared.turns.lock();
        if turns.mode_edits.get(&edit.0) == Some(&None) {
            turns.mode_edits.remove(&edit.0);
        }
    }

    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        let shared = &self.shared;
        let _work = shared.conn.router.begin_work()?;
        shared.check_open()?;
        if shared.agent.require_model {
            return self.set_want(Named::Model, &model).await;
        }
        self.change(Named::Model, &model)
    }

    /// The person's explicit choice: the session's whole wanted pair (the
    /// daemon fills a setting the person did not choose from the row; `None`
    /// effort: none wanted). On a guarded session it needs a model, waits for
    /// any unanswered request, and is applied and confirmed at once; only a
    /// confirmed one ends a hold. A rejected choice keeps (or starts) the
    /// hold, keeps the wanted pair from before, and tells the daemon the pair
    /// the agent runs. The result says, for each setting, whether it has
    /// none that applies or which value the final reply shows.
    async fn choose_settings(
        &self,
        model: Option<CompactString>,
        effort: Option<CompactString>,
    ) -> Result<ChosenSettings, HarnessError> {
        let defer_release = self
            .shared
            .defer_model_choice_release
            .swap(false, Ordering::AcqRel);
        let shared = &self.shared;
        let _work = shared.conn.router.begin_work()?;
        shared.check_open()?;
        if !shared.agent.require_model {
            if let Some(model) = model.clone() {
                self.set_model(model).await?;
            }
            if effort.is_some() {
                self.set_reasoning_effort(effort.clone()).await?;
            }
            return Ok(ChosenSettings::asked(model, effort));
        }
        // A recovery has the requirements of a prompt: a wanted model,
        // confirmed by the agent's reply.
        let Some(model) = model else {
            return Err(HarnessError::Protocol(
                "a choice during a model fault needs a model: choose one".into(),
            ));
        };
        let deadline = Instant::now() + CONFIRM_BUDGET;
        let _config = self
            .config_lock(deadline)
            .await
            .ok_or(HarnessError::Timeout("model or effort change"))?;
        let id = shared.acp_id.0.as_ref();
        let waited =
            tokio::time::timeout_at(deadline, shared.conn.settings_fence.settled(id)).await;
        let previous = {
            let options = shared.options.lock();
            (options.want_model.clone(), options.want_effort.clone())
        };
        let confirmed = if waited.is_ok() {
            {
                // The whole wanted pair (the row's): a setting the person did
                // not choose keeps its wanted value, never what the agent runs.
                let mut options = shared.options.lock();
                options.want_model = Some(model.to_string());
                options.want_effort = effort.as_deref().map(str::to_owned);
            }
            self.confirm_by(deadline, false).await
        } else {
            Err(ConfirmationError {
                failure: ConfirmationFailure::TimedOut,
                setting: None,
                reason: format!(
                    "a model or effort request is still unanswered after {} s (if the agent \
                     never answers, its process must exit or be restarted before a choice can \
                     be confirmed)",
                    CONFIRM_BUDGET.as_secs()
                ),
            })
        };
        let mut options = shared.options.lock();
        let (events, result) = match confirmed {
            Ok(last) => {
                let settings = confirmed_pair(&last);
                if !offers_effort(&last) {
                    options.want_effort = None;
                }
                let events = if !defer_release && options.hold.take().is_some() {
                    vec![
                        options.hold_event(shared.sink.model_revision(), ModelReportOrigin::Choice),
                    ]
                } else {
                    Vec::new()
                };
                (events, Ok(settings))
            }
            Err(ConfirmationError {
                failure,
                reason: why,
                ..
            }) => {
                options.hold_for(&why);
                // A failed choice leaves the row as it was: so does the copy.
                (options.want_model, options.want_effort) = previous;
                let mut asked = format!("model `{model}`");
                if let Some(effort) = &effort {
                    asked.push_str(" and reasoning effort `");
                    asked.push_str(effort);
                    asked.push('`');
                }
                let message = format!(
                    "the agent did not take {asked}: {why}; prompts are refused until a model \
                     or effort is chosen"
                );
                let message = shared.clean(message);
                let events = vec![
                    HarnessEvent::Event(notice_event(
                        Severity::Error,
                        "model_select_failed",
                        message,
                    )),
                    options.hold_event(shared.sink.model_revision(), ModelReportOrigin::Observed),
                ];
                (
                    events,
                    Err(match failure {
                        ConfirmationFailure::TimedOut => {
                            HarnessError::Timeout("model or effort confirmation")
                        }
                        ConfirmationFailure::Rejected
                        | ConfirmationFailure::ModelMovedAfterEffort => HarnessError::Protocol(why),
                        ConfirmationFailure::Unknown => HarnessError::Unavailable(why),
                    }),
                )
            }
        };
        self.emit(events);
        result
    }

    fn confirms_settings(&self) -> bool {
        self.shared.agent.require_model
    }

    fn take_open_model_report(&self) -> Option<HarnessEvent> {
        self.shared
            .open_model_report
            .lock()
            .take()
            .map(|report| *report)
    }

    fn acknowledge_open_model_choice(&self) {
        let mut options = self.shared.options.lock();
        if !offers_effort(&options.replied) {
            options.want_effort = None;
        }
        options.hold = None;
    }

    fn defer_model_choice_release(&self) {
        self.shared
            .defer_model_choice_release
            .store(true, Ordering::Release);
    }

    fn acknowledge_live_model_choice(&self) {
        self.acknowledge_open_model_choice();
    }

    fn open_model_choice_timed_out(&self) -> bool {
        self.shared.open_model_failure.get() == Some(&ConfirmationFailure::TimedOut)
    }

    fn open_model_choice_unknown(&self) -> bool {
        self.shared.open_model_failure.get() == Some(&ConfirmationFailure::Unknown)
    }

    fn model_choice_unsettled(&self) -> bool {
        self.shared
            .conn
            .settings_fence
            .unsettled(self.shared.acp_id.0.as_ref())
    }

    fn model_choice_fault(&self) -> Option<fleet_core::model::ModelHold> {
        let options = self.shared.options.lock();
        let reason = options.hold.as_deref()?;
        Some(fleet_core::model::ModelHold::new(
            reason,
            current_of(&options.replied, Named::Model).map(Into::into),
            current_of(&options.replied, Named::Effort).map(Into::into),
        ))
    }

    async fn stage_guarded_settings(
        &self,
        model: Option<CompactString>,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        self.shared.check_open()?;
        let _config = self
            .config_lock(Instant::now() + ENQUEUE_BUDGET)
            .await
            .ok_or(HarnessError::Timeout("stage model or effort"))?;
        let mut options = self.shared.options.lock();
        options.want_model = model.map(Into::into);
        options.want_effort = effort.map(Into::into);
        Ok(())
    }

    /// Whether a hold stands, read under the config lock (after any change in
    /// progress).
    async fn model_fault(&self) -> Result<bool, HarnessError> {
        let _config = self
            .config_lock(Instant::now() + ENQUEUE_BUDGET)
            .await
            .ok_or(HarnessError::Timeout("model fault query"))?;
        Ok(self.shared.options.lock().hold.is_some())
    }

    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        let shared = &self.shared;
        let _work = shared.conn.router.begin_work()?;
        shared.check_open()?;
        // An ACP selector always holds a value: there is nothing to go back
        // to, so only a restart (a fresh session) resets it.
        let Some(effort) = effort else {
            return Err(HarnessError::Unsupported(
                "an ACP agent keeps the reasoning effort it was given; restart to reset it",
            ));
        };
        if shared.agent.require_model {
            return self.set_want(Named::Effort, &effort).await;
        }
        self.change(Named::Effort, &effort)
    }

    fn ready_for_reuse(&self) -> bool {
        self.shared.ready.load(Ordering::Acquire) && self.shared.check_open().is_ok()
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        self.shared.accept_close(mode, &self.tx);
        Ok(self.native_ref())
    }
}

// ---------------------------------------------------------------------------
// The actor
// ---------------------------------------------------------------------------

enum Flow {
    Continue,
    Close(CloseMode),
    /// `open` failed after the actor started.
    Abort {
        close_remote: bool,
        reply: oneshot::Sender<()>,
    },
    Lost(Lost),
    ShellTimeout,
    /// The session's route was dropped because its inbox stayed full.
    Stalled,
    /// The handle was dropped without `close`.
    Detached,
    /// The daemon dropped the event stream.
    SinkGone,
}

struct Actor {
    /// Permission requests the router answered itself, to report.
    refused: Arc<Refused>,
    shared: Arc<Shared>,
    sink: EventSink,
    norm: Normalizer,
    noted_prompt_work: bool,
    out: Output,
    /// Prompts sent for inputs the daemon gave an echo id, by sequence,
    /// until the agent's response to each (see `await_response`).
    awaiting_response: Vec<AwaitingPrompt>,
    local_ends: HashSet<TurnId>,
    tuning: Tuning,
    cancel_deadline: Option<Instant>,
    compact_deadline: Option<Instant>,
    defer_flush: bool,
    /// `HarnessEvent::AutomaticWithdrawn` was sent (once per connection).
    withdrawal_reported: bool,
    /// When to finalize an out-of-turn message that stopped streaming.
    idle_flush: Option<Instant>,
    last_context: Option<u64>,
    last_context_window: Option<u64>,
    usage_attribution: (Option<CompactString>, Option<CompactString>),
    /// The mode last reported to (or assumed by) the daemon.
    reported_mode: Option<PermissionMode>,
    /// A mode change to report after the queued events.
    pending_mode: Option<PermissionMode>,
    /// The agent's latest command list, to report after the queued events.
    /// Only the newest matters, so a burst of updates costs one report.
    pending_commands: Option<CommandReport>,
    compact_available: bool,
    form_cancel_tx: mpsc::Sender<RequestId>,
    form_cancel_rx: mpsc::Receiver<RequestId>,
}

/// Restores the unsent suffix if the actor's flush is interrupted by loss or a
/// compaction deadline. The batch reuses the vector's allocation.
struct OutputBatch<'a> {
    out: &'a mut Output,
    pending: VecDeque<HarnessEvent>,
}

impl<'a> OutputBatch<'a> {
    fn new(out: &'a mut Output) -> Self {
        let pending = std::mem::take(&mut out.raw).into();
        Self { out, pending }
    }
}

impl Drop for OutputBatch<'_> {
    fn drop(&mut self) {
        self.out.raw = std::mem::take(&mut self.pending).into();
    }
}

async fn lost_signal(rx: &mut watch::Receiver<Option<Lost>>) -> Lost {
    match rx.wait_for(Option::is_some).await {
        Ok(guard) => guard.clone().unwrap_or(Lost::Shutdown),
        Err(_) => Lost::Shutdown,
    }
}

async fn stall_signal(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|stalled| *stalled).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// The one place a permission answer is written to the agent: the commit
/// point, compaction's deny and every
/// cleanup cancel call it. `Ok` means the SDK accepted the reply for sending.
/// An allow reaches it only from `Shared::answer_approval` under the turn lock.
fn send_answer(
    responder: PermissionResponder,
    outcome: RequestPermissionOutcome,
) -> Result<bool, HarnessError> {
    let fleet = matches!(responder, PermissionResponder::Fleet(_));
    match responder.respond_with_result(Ok(RequestPermissionResponse::new(outcome))) {
        Ok(()) => Ok(true),
        Err(error) if fleet && error.code == ErrorCode::REQUEST_CANCELLED => Ok(false),
        Err(_) => Err(HarnessError::Closed),
    }
}

fn cancel_permission(responder: PermissionResponder) {
    let _ = send_answer(responder, RequestPermissionOutcome::Cancelled);
}

fn is_compact_command(text: &str) -> bool {
    text.split_whitespace()
        .next()
        .is_some_and(|command| command.eq_ignore_ascii_case("/compact"))
}

fn refuse_compact_prompt(input: &TurnInput) -> Result<(), HarnessError> {
    // Only the first token matters; cap its buffer at `/compact`'s byte length.
    let mut token = [0_u8; "/compact".len()];
    let mut len = 0;
    let mut started = false;
    let mut too_long = false;
    'texts: for text in input.content.iter().filter_map(|block| match block {
        ContentBlock::Text { text } => Some(text.as_str()),
        _ => None,
    }) {
        for character in text.chars() {
            if character.is_whitespace() {
                if started {
                    break 'texts;
                }
                continue;
            }
            started = true;
            if !too_long {
                let mut encoded = [0_u8; 4];
                let bytes = character.encode_utf8(&mut encoded).as_bytes();
                if len + bytes.len() <= token.len() {
                    token[len..len + bytes.len()].copy_from_slice(bytes);
                    len += bytes.len();
                } else {
                    too_long = true;
                }
            }
        }
    }
    let command_in_echo = !too_long
        && std::str::from_utf8(&token[..len])
            .is_ok_and(|word| word.eq_ignore_ascii_case("/compact"));
    let command_in_block = input
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::Text { text } if is_compact_command(text)));
    if command_in_echo || command_in_block {
        return Err(HarnessError::Unsupported(
            "use compaction instead of sending /compact as prompt text",
        ));
    }
    Ok(())
}

fn validate_prompt(input: &TurnInput, guarded: bool) -> Result<(), HarnessError> {
    if !input.content.iter().any(|block| {
        matches!(
            block,
            ContentBlock::Text { .. } | ContentBlock::Resource { .. }
        )
    }) {
        return Err(HarnessError::Unsupported(
            if input
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Image { .. }))
            {
                "image-only input"
            } else {
                "empty input"
            },
        ));
    }
    if guarded {
        refuse_compact_prompt(input)?;
    }
    Ok(())
}

fn prompt_transport_lost(result: &PromptResult) -> bool {
    result.as_ref().is_err_and(|error| {
        agent_client_protocol::is_connection_terminated(error)
            || agent_client_protocol::is_incoming_transport_closed(error)
    })
}

fn steer_unknown() -> HarnessError {
    HarnessError::Protocol("ACP steer delivery unknown".into())
}

fn steer_receipt(result: &PromptResult) -> Result<(), HarnessError> {
    match result {
        Ok(response)
            if response
                .meta
                .as_ref()
                .and_then(|meta| meta.get("fleet"))
                .is_some_and(|fleet| fleet["steerAccepted"] == true) =>
        {
            return Ok(());
        }
        Err(error)
            if i32::from(error.code) == -32000
                && let Some(fleet) = error
                    .data
                    .as_ref()
                    .and_then(|data| data.pointer("/_meta/fleet"))
                && fleet["steerRefused"] == true =>
        {
            let message = match fleet["reason"].as_str() {
                Some("late") => {
                    "The turn ended before the steer could enter another model request."
                }
                Some("not_started") => "The turn had not started when the steer arrived.",
                Some("cancelled") => "The turn was cancelled.",
                Some("full") => {
                    "not sent; too many messages wait for this turn; send it again later"
                }
                _ => return Err(steer_unknown()),
            };
            return Err(HarnessError::Unavailable(message.into()));
        }
        _ => {}
    }
    Err(steer_unknown())
}

pub(crate) fn send_tracked_prompt(
    prepared: PreparedRequest<acp::PromptResponse, V1>,
    router: Arc<crate::router::Router>,
    process: &Arc<ProcessPrompts>,
    id: &acp::SessionId,
    key: PromptKey,
    published: Option<watch::Receiver<bool>>,
) -> Result<(), agent_client_protocol::Error> {
    let session = Arc::clone(&id.0);
    process.sent(&session, key);
    let owner = Arc::clone(process);
    let result = prepared.on_receiving_result(move |result| async move {
        if published.is_some_and(|published| !*published.borrow()) {
            return Ok(());
        }
        let settlement = (!prompt_transport_lost(&result)).then(|| PromptSettlement {
            process: owner,
            session: Arc::clone(&session),
            key,
        });
        router
            .route_prompt_done(
                &session,
                Inbound::PromptDone {
                    origin_route: key.route,
                    first_sequence: key.turn,
                    sequence: key.sequence,
                    result,
                    settlement,
                },
            )
            .await;
        Ok(())
    });
    if result.is_err() {
        process.settled(&id.0, key);
    }
    result
}

impl Actor {
    async fn run(
        mut self,
        mut rx: mpsc::Receiver<Inbound>,
        mut lost: watch::Receiver<Option<Lost>>,
        mut stalled: watch::Receiver<bool>,
    ) {
        let shared = Arc::clone(&self.shared);
        let sink = self.sink.clone();
        let flow = tokio::select! {
            biased;
            mode = shared.close_request() => Flow::Close(mode),
            () = stall_signal(&mut stalled) => Flow::Stalled,
            signal = lost_signal(&mut lost) => Flow::Lost(signal),
            () = sink.closed() => Flow::SinkGone,
            flow = self.serve(&mut rx) => flow,
        };
        let flow = if matches!(flow, Flow::Detached) {
            lost.borrow().clone().map_or(flow, Flow::Lost)
        } else {
            flow
        };
        if matches!(flow, Flow::Lost(_)) {
            let shared = Arc::clone(&self.shared);
            if tokio::time::timeout(self.tuning.close_timeout, self.finish(flow, &mut rx))
                .await
                .is_err()
            {
                let reason = "ACP connection closed during session teardown";
                shared.fail_claim(reason.into());
                shared.take_turn();
                shared.release();
                shared.release_permission_scope();
                shared.acp_exit.lock().take();
                let event = shared.conn.prompts.exit_event(false, Some(reason.into()));
                sink.end(Some(event));
            }
        } else {
            self.finish(flow, &mut rx).await;
        }
    }

    async fn serve(&mut self, rx: &mut mpsc::Receiver<Inbound>) -> Flow {
        self.arm_idle_flush();
        let mut flow = if self.flush().await {
            Flow::Continue
        } else {
            Flow::SinkGone
        };
        let refused = Arc::clone(&self.refused);
        let shared = Arc::clone(&self.shared);
        let urgent_ready = || async {
            if shared.urgent.lock().is_empty() {
                shared.urgent_ready.notified().await;
            }
        };
        let watch_shell = shared.agent.id == ANTIGRAVITY_ID;
        let mut shell_deadline = None;
        while matches!(flow, Flow::Continue) {
            let deadline = self.cancel_deadline;
            let idle_flush = self.idle_flush;
            let mut progress = false;
            flow = tokio::select! {
                biased;
                Some(request) = self.form_cancel_rx.recv() => {
                    progress = true;
                    self.note_agent_form_cancelled(request);
                    self.then_flush().await
                }
                // Refusals and model fault reports never wait behind the inbox.
                () = urgent_ready(), if self.compact_deadline.is_none() => Self::drain_urgent(&self.sink, &shared.urgent).await,
                flow = async {
                    urgent_ready().await;
                    Self::drain_urgent(&self.sink, &shared.urgent).await
                }, if self.compact_deadline.is_some() => flow,
                () = sleep_until_opt(self.compact_deadline) => {
                    let flow = self.settle_compaction_deadline(rx).await;
                    if self.flush().await { flow } else { Flow::SinkGone }
                },
                msg = rx.recv() => match msg {
                    Some(msg) => {
                        progress = matches!(msg, Inbound::Permission(..)
                            | Inbound::PermissionRefused(_) | Inbound::Form(..) | Inbound::PromptDone { .. }
                            | Inbound::Cmd(Cmd::StartTurn { .. } | Cmd::Steer { .. } | Cmd::Respond { .. }));
                        self.on_inbound(msg, &mut progress).await
                    }
                    None => Flow::Detached,
                },
                // The router refused a request for this session: report it.
                () = refused.wake.notified() => {
                    progress = true;
                    self.then_flush().await
                },
                () = sleep_until_opt(deadline) => self.on_cancel_timeout().await,
                () = sleep_until_opt(shell_deadline) => {
                    shell_deadline = None;
                    if self.norm.has_running_tool("run_command")
                        && shared.turns.lock().active.as_ref().is_some_and(|turn| !turn.cancelled && !turn.compacting)
                        && shared.pending.lock().is_empty()
                        && shared.held.get().is_none_or(|held| !held.permission_queued() && !held.form_queued())
                    {
                        Flow::ShellTimeout
                    } else {
                        Flow::Continue
                    }
                },
                () = sleep_until_opt(idle_flush) => {
                    self.idle_flush = None;
                    self.norm.flush_text(&mut self.out);
                    self.then_flush().await
                }
            };
            if watch_shell && progress {
                shell_deadline = (self.norm.turn().is_some() && shared.pending.lock().is_empty())
                    .then(|| Instant::now() + Duration::from_hours(1));
            }
            if matches!(flow, Flow::Continue)
                && let Some(deadline) = self.compact_deadline
            {
                flow = self.flush_compaction(rx, deadline).await;
            }
        }
        flow
    }

    /// Emits everything queued in `out`, then a pending mode change. `false` =
    /// the daemon is gone.
    async fn flush(&mut self) -> bool {
        if !self.flush_raw().await {
            return false;
        }
        if self.compact_deadline.is_none() && !self.defer_flush {
            self.flush_displays();
        }
        true
    }

    async fn flush_raw(&mut self) -> bool {
        if self.compact_deadline.is_some() || self.defer_flush {
            return true;
        }
        self.collect_refusals();
        if !Self::flush_output(
            &self.sink,
            &mut self.out,
            &mut self.local_ends,
            &mut self.pending_mode,
            &mut self.pending_commands,
        )
        .await
        {
            return false;
        }
        // Every withdrawal of automatic authority reaches the daemon (once).
        let withdrawn = self.shared.turns.lock().withdrawn_at_open;
        if !self.withdrawal_reported
            && let Some(at_open) = withdrawn
        {
            self.withdrawal_reported = true;
            if self
                .sink
                .send(HarnessEvent::AutomaticWithdrawn { at_open })
                .await
                .is_err()
            {
                return false;
            }
        }
        true
    }

    fn flush_displays(&mut self) {
        for item in self.out.displays.drain(..) {
            #[cfg(test)]
            if let Some(trace) = &mut self.out.trace
                && let Some((blocked, release)) = trace.display_gate.take()
            {
                let sink = self.sink.clone();
                tokio::spawn(async move {
                    let _ = blocked.send(());
                    if matches!(
                        tokio::time::timeout(Duration::from_secs(2), release).await,
                        Ok(Ok(()))
                    ) {
                        sink.project_tool_approval(item);
                    }
                });
                continue;
            }
            self.sink.project_tool_approval(item);
        }
    }

    async fn flush_output(
        sink: &EventSink,
        out: &mut Output,
        local_ends: &mut HashSet<TurnId>,
        mode: &mut Option<PermissionMode>,
        commands: &mut Option<CommandReport>,
    ) -> bool {
        let mut batch = OutputBatch::new(out);
        while let Some(event) = batch.pending.front() {
            let sent = if matches!(event, HarnessEvent::Event(EventKind::ItemDelta { .. })) {
                let Some(event) = batch.pending.pop_front() else {
                    break;
                };
                sink.send(event).await
            } else {
                sink.send_durable_with(|| {
                    batch.pending.pop_front().map(|event| match event {
                        HarnessEvent::Event(EventKind::TurnEnded {
                            turn,
                            outcome,
                            usage,
                        }) if local_ends.remove(&turn) => HarnessEvent::LocalTurnEnd {
                            turn,
                            outcome,
                            usage,
                        },
                        other => other,
                    })
                })
                .await
            };
            if sent.is_err() {
                return false;
            }
        }
        if mode.is_some()
            && sink
                .send_durable_with(|| mode.take().map(HarnessEvent::PermissionMode))
                .await
                .is_err()
        {
            return false;
        }
        if commands.is_some()
            && sink
                .send_durable_with(|| commands.take().map(HarnessEvent::Commands))
                .await
                .is_err()
        {
            return false;
        }
        true
    }

    async fn flush_compaction(
        &mut self,
        rx: &mut mpsc::Receiver<Inbound>,
        deadline: Instant,
    ) -> Flow {
        if self.out.is_empty() && self.pending_mode.is_none() && self.pending_commands.is_none() {
            return Flow::Continue;
        }
        let sent = tokio::select! {
            biased;
            sent = Self::flush_output(&self.sink, &mut self.out, &mut self.local_ends, &mut self.pending_mode, &mut self.pending_commands) => Some(sent),
            () = tokio::time::sleep_until(deadline) => None,
        };
        match sent {
            Some(true) => {
                self.flush_displays();
                Flow::Continue
            }
            Some(false) => Flow::SinkGone,
            None => {
                let flow = self.settle_compaction_deadline(rx).await;
                if self.flush().await {
                    flow
                } else {
                    Flow::SinkGone
                }
            }
        }
    }

    /// Settles the inbox prefix that was already queued at the deadline.
    /// Defer sink writes so the actor can settle or cancel even under backpressure.
    async fn settle_compaction_deadline(&mut self, rx: &mut mpsc::Receiver<Inbound>) -> Flow {
        self.defer_flush = true;
        let mut flow = Flow::Continue;
        for _ in 0..rx.len() {
            let Ok(msg) = rx.try_recv() else { break };
            flow = self.on_inbound(msg, &mut false).await;
            if self.compact_deadline.is_none() || !matches!(flow, Flow::Continue) {
                break;
            }
        }
        if self.compact_deadline.is_some() {
            self.on_compact_timeout().await;
        }
        self.defer_flush = false;
        flow
    }

    /// Out-of-turn text (replay, spontaneous agent messages) has no turn end
    /// to close it, so finalize it once it stops streaming.
    fn arm_idle_flush(&mut self) {
        self.idle_flush = (self.norm.turn().is_none() && self.norm.has_open_text())
            .then(|| Instant::now() + OUT_OF_TURN_IDLE_FLUSH);
    }

    async fn then_flush(&mut self) -> Flow {
        if self.flush().await {
            Flow::Continue
        } else {
            Flow::SinkGone
        }
    }

    /// Records the agent's own report that it is now in `mode`; reports a
    /// change once. A report below full access turns automatic authority
    /// off; no report turns it on.
    fn note_mode(&mut self, mode: PermissionMode) {
        if mode != PermissionMode::FullAccess {
            self.shared.turns.lock().withdraw();
            #[cfg(feature = "test-support")]
            if let Some(gate) = &self.shared.agent.mode_withdrawn_gate {
                gate();
            }
        }
        self.report_mode(mode);
    }

    /// Reports that the agent is now in `mode`, once per change.
    fn report_mode(&mut self, mode: PermissionMode) {
        if self.reported_mode == Some(mode) {
            return;
        }
        self.reported_mode = Some(mode);
        self.pending_mode = Some(mode);
        // The agent may switch itself lower (the daemon then lowers the
        // process's floor): drain the process as for a switch fleet asked for.
        self.shared.record_mode(mode);
        #[cfg(feature = "test-support")]
        if let Some(gate) = &self.shared.agent.mode_report_gate {
            gate();
        }
        if mode == PermissionMode::FullAccess
            && self.shared.created_mode != PermissionMode::FullAccess
        {
            self.out.push(notice_event(
                Severity::Warning,
                "permission_escalated",
                "the agent switched itself to full access although the session was not created \
                 with it",
            ));
        }
    }

    fn note_mode_id(&mut self, id: &str) {
        let agent = &self.shared.agent;
        if !agent.full_access_on_ask && classify_mode(&agent.mode_overrides, id).is_none() {
            // A mode fleet cannot map: doubt, so no automatic authority.
            self.shared.turns.lock().withdraw();
        }
        if let Some(mode) = self.mode_to_report(Some(id)) {
            self.note_mode(mode);
        }
    }

    /// The `PermissionMode` to tell the daemon for the agent's mode id `id`
    /// (`None`: nothing to report). For a `full_access_on_ask` agent:
    /// - its `Ask` mode is where a `FullAccess` session runs: not a switch
    ///   down;
    /// - it has no full-access mode, so an unknown id (or none) or a native
    ///   full-access one is not where fleet put it. Fail closed: never report
    ///   `FullAccess` (the daemon would restore its approvals), and leave
    ///   anything above `Ask` for `Ask`.
    fn mode_to_report(&self, id: Option<&str>) -> Option<PermissionMode> {
        let agent = &self.shared.agent;
        let classified = id.and_then(|id| classify_mode(&agent.mode_overrides, id));
        if !agent.full_access_on_ask {
            return classified;
        }
        let current = *self.shared.mode.lock();
        match classified {
            Some(mode) if mode != current && agent.wire_mode(current) == mode => None,
            Some(mode) if mode != PermissionMode::FullAccess => Some(mode),
            _ if current.within(PermissionMode::Ask) => None,
            _ => Some(PermissionMode::Ask),
        }
    }

    fn note_prompt_work(&mut self) {
        if !self.noted_prompt_work
            && let Some(turn) = self.norm.turn()
        {
            let mut turns = self.shared.turns.lock();
            if turns.active.as_ref().map(|active| active.id) == Some(turn) {
                turns.record_start(turn, StartVerdict::Taken);
                self.noted_prompt_work = true;
            }
        }
    }

    fn on_update(&mut self, raw: &serde_json::Value, progress: &mut bool) {
        if let Ok(mut update) = SessionUpdate::deserialize(raw) {
            // The text of a routed agent can hold data of its endpoint.
            if self.shared.caps.routed
                && let SessionUpdate::Notice(notice) = &mut update
            {
                let what = match notice.severity {
                    acp::NoticeSeverity::Error => "reported an error",
                    _ => "sent a notice",
                };
                notice.title =
                    format!("The agent {what}. Fleet does not show its text for this session.");
                notice.description = None;
            }
            match &update {
                SessionUpdate::AgentMessageChunk(_)
                | SessionUpdate::AgentThoughtChunk(_)
                | SessionUpdate::ToolCall(_)
                | SessionUpdate::ToolCallUpdate(_)
                | SessionUpdate::Plan(_) => {
                    self.note_prompt_work();
                    *progress = true;
                }
                SessionUpdate::AvailableCommandsUpdate(u) => {
                    self.record_commands(u);
                }
                SessionUpdate::CurrentModeUpdate(u) => {
                    let id = u.current_mode_id.to_string();
                    let mut modes = self.shared.modes.lock();
                    modes.current = Some(id.clone());
                    modes.confirmed = Some(id.clone());
                    drop(modes);
                    self.note_mode_id(&id);
                }
                SessionUpdate::ConfigOptionUpdate(u) => {
                    // The cache follows; a guarded prompt still asks.
                    let mut options = self.shared.options.lock();
                    options.values.clone_from(&u.config_options);
                    let cache = &mut *options;
                    if let Some(choice) = &cache.select {
                        cache.select_offered = isolate(&mut cache.values, choice);
                    }
                    #[cfg(feature = "test-support")]
                    if let Some(gate) = &self.shared.agent.config_values_gate {
                        gate(self.shared.options.is_locked());
                    }
                    let surface = derive_mode_surface(None, Some(&u.config_options));
                    if !matches!(surface.kind, ModeKind::None) {
                        let current = surface.current.clone();
                        *self.shared.modes.lock() = surface;
                        drop(options);
                        if let Some(id) = current {
                            self.note_mode_id(&id);
                        }
                    }
                }
                SessionUpdate::UsageUpdate(u) => {
                    self.last_context = Some(u.used);
                    self.last_context_window = Some(u.size);
                }
                _ => {}
            }
            self.norm.update(update, &mut self.out);
        } else {
            tracing::debug!("undecodable session update");
            self.norm.note_other_output();
            unknown(&mut self.out, "undecodable session update");
        }
    }

    fn record_commands(&mut self, update: &acp::AvailableCommandsUpdate) {
        if self.shared.agent.compact_by_command {
            self.compact_available = update
                .available_commands
                .iter()
                .any(|command| matches!(command.name.trim(), "compact" | "/compact"));
        }
        let (report, left_out) = commands_report(update, |text| self.shared.clean(text.to_owned()));
        self.pending_commands = Some(report);
        if left_out > 0 {
            tracing::warn!(left_out, "commands left out: the name holds a secret");
        }
    }

    async fn on_inbound(&mut self, msg: Inbound, progress: &mut bool) -> Flow {
        match msg {
            Inbound::Update(raw) => {
                self.on_update(&raw, progress);
                self.arm_idle_flush();
                self.then_flush().await
            }
            Inbound::ReplayTruncated(dropped) => {
                self.record_replay_truncated(dropped);
                self.then_flush().await
            }
            Inbound::Permission(request, responder, charge) => {
                self.on_permission(*request, responder, charge).await
            }
            Inbound::PermissionRefused(refusal) => {
                self.account_refusal(refusal);
                self.then_flush().await
            }
            Inbound::Form(form, responder) => {
                self.norm.note_other_output();
                self.on_form(*form, responder).await
            }
            Inbound::PromptDone {
                origin_route,
                first_sequence,
                sequence,
                result,
                settlement,
            } => {
                drop(settlement);
                if origin_route != self.shared.route_token.load(Ordering::Acquire) {
                    return Flow::Continue;
                }
                let refused = Arc::clone(&self.refused);
                let _boundary = refused.processing_prompt_done();
                self.on_prompt_done(first_sequence, sequence, result).await
            }
            Inbound::Cmd(cmd) => self.on_cmd(cmd).await,
        }
    }

    fn record_replay_truncated(&mut self, dropped: usize) {
        self.norm.flush_text(&mut self.out);
        self.idle_flush = None;
        self.out.push(EventKind::ItemUpserted {
            item: Item {
                created_at: None,
                source: None,
                id: ItemId::new(),
                turn: None,
                body: ItemBody::Notice(Notice {
                    severity: Severity::Warning,
                    code: "acp_replay_truncated".into(),
                    message: format!(
                        "Earlier history was not replayed: {dropped} items over the replay limit."
                    ),
                    limit: None,
                    compaction: None,
                }),
                native_id: None,
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        });
    }

    async fn on_cmd(&mut self, cmd: Cmd) -> Flow {
        match cmd {
            #[cfg(test)]
            Cmd::ApprovalTrace { observe, release } => {
                observe(&mut self.norm, self.out.trace.get_or_insert_default());
                if let Some(release) = release {
                    let _ = tokio::time::timeout(Duration::from_secs(2), release).await;
                }
                Flow::Continue
            }
            Cmd::StartTurn {
                turn,
                content,
                echo,
                attribution,
                model_notice,
            } => {
                self.start_turn(turn, content, echo, attribution, model_notice)
                    .await
            }
            Cmd::Steer {
                first_sequence,
                prompt,
                content,
                echo,
                epoch,
                reply,
            } => {
                self.on_steer(first_sequence, prompt, content, echo, epoch.as_ref(), reply);
                self.then_flush().await
            }
            Cmd::SteerReceipt {
                settlement,
                turn,
                content,
                outcome,
                reply,
            } => {
                if settlement.key.route != self.shared.route_token.load(Ordering::Acquire) {
                    return Flow::Continue;
                }
                drop(settlement);
                let accepted = outcome.is_ok();
                let refused = matches!(outcome, Err(HarnessError::Unavailable(_)));
                let echo = content.0;
                if accepted {
                    self.record_prompt(turn, content);
                }
                if let Some(echo) = echo
                    && (accepted || refused)
                {
                    self.out.raw.push(HarnessEvent::InputSettled {
                        echo,
                        item: accepted.then_some(echo),
                    });
                }
                let _ = reply.send(outcome);
                #[cfg(feature = "test-support")]
                if accepted {
                    let gate = self.shared.agent.steer_input_gate.lock().take();
                    if let Some((entered, release)) = gate {
                        let _ = entered.send(());
                        let limit = HANDLE_CALL_BUDGET + Duration::from_secs(2);
                        let _ = tokio::time::timeout(limit, release).await;
                    }
                }
                self.then_flush().await
            }
            Cmd::Compact {
                check,
                prompt,
                deadline,
            } => {
                self.compact(check, prompt);
                self.compact_deadline = deadline.await.ok();
                Flow::Continue
            }
            Cmd::Interrupted {
                first_sequence,
                deadline,
            } => {
                if self.record_interrupt(first_sequence) {
                    self.cancel_deadline = Some(deadline);
                    return self.then_flush().await;
                }
                Flow::Continue
            }
            Cmd::Respond {
                request,
                decision,
                epoch,
                answer,
                withdrawal,
            } => {
                if let Some(reply) = answer.claim() {
                    let shared = Arc::clone(&self.shared);
                    let result = shared.answer_approval(
                        request,
                        decision,
                        epoch.as_ref(),
                        None,
                        |resolution| {
                            self.record_resolution(resolution);
                        },
                    );
                    let _ = reply.send(match result {
                        Err(HarnessError::UnknownRequest(_) | HarnessError::Closed)
                            if withdrawal.withdrawn() =>
                        {
                            Ok(Decision::Cancelled)
                        }
                        result => result,
                    });
                }
                self.then_flush().await
            }
            Cmd::Init(events) => {
                for event in &events {
                    // The mode the agent reports at open (one it would not
                    // leave) goes through the same bookkeeping as any later
                    // report, so a lower one drains the process.
                    if let HarnessEvent::PermissionMode(mode) = event {
                        self.reported_mode = Some(*mode);
                        if *mode != PermissionMode::FullAccess {
                            self.shared.turns.lock().withdraw();
                        }
                        self.shared.record_mode(*mode);
                    }
                }
                self.shared.turns.lock().opening = false;
                for event in events {
                    if self.sink.send(event).await.is_err() {
                        return Flow::SinkGone;
                    }
                }
                // The open's mode reconciliation is done (it runs before
                // `Init` is queued, after any replay): a withdrawal so far is
                // reported now, as one at open.
                self.then_flush().await
            }
            Cmd::SelectOffer(offered) => {
                self.shared.options.lock().select_offered = offered;
                Flow::Continue
            }
            Cmd::SelectBarrier(done) => {
                let _ = done.send(());
                Flow::Continue
            }
            Cmd::SettingApplied(setting) => self.on_setting(setting).await,
            Cmd::Close(mode) => Flow::Close(mode),
            Cmd::Abort {
                close_remote,
                reply,
            } => Flow::Abort {
                close_remote,
                reply,
            },
        }
    }

    async fn on_setting(&mut self, setting: Setting) -> Flow {
        match setting {
            Setting::Mode {
                mode,
                id,
                result,
                reply,
                edit,
            } => {
                // The edit is settled under the turn lock, its waiter
                // answered in the same step (`settle_mode_edit`). A stale or
                // late completion changes nothing else (no report, no
                // rollback, no notice); none turns authority on.
                let settled = {
                    let mut turns = self.shared.turns.lock();
                    let settled = turns.settle_mode_edit(
                        edit,
                        self.shared.closing.load(Ordering::Acquire),
                        result,
                        reply,
                    );
                    if matches!(settled, ModeSettled::Applied { .. }) {
                        self.shared.modes.lock().confirmed = Some(id);
                    }
                    settled
                };
                match settled {
                    ModeSettled::Stale => return self.then_flush().await,
                    ModeSettled::Applied { waited } => {
                        self.report_mode(mode);
                        if !waited {
                            // Its caller gave up waiting: report the mode now
                            // applied, so the daemon learns it.
                            self.reported_mode = Some(mode);
                            self.pending_mode = Some(mode);
                        }
                    }
                    ModeSettled::Failed(error) => {
                        let message = format!("could not switch the agent to {mode:?}: {error}");
                        // Back to what the agent last confirmed, never to the
                        // optimistic mode an earlier unconfirmed edit left in
                        // the cache: a rejected retry of a downgrade must not
                        // report the downgrade as applied.
                        {
                            let mut guard = self.shared.modes.lock();
                            let modes = &mut *guard;
                            modes.current.clone_from(&modes.confirmed);
                        }
                        self.out.push(notice_event(
                            Severity::Error,
                            "permission_mode_failed",
                            message,
                        ));
                        // Tell the daemon what the agent is really in (the
                        // same fail-closed rule as for its own reports).
                        let current = self.shared.modes.lock().current.clone();
                        if let Some(actual) = self.mode_to_report(current.as_deref()) {
                            self.reported_mode = Some(actual);
                            self.pending_mode = Some(actual);
                            self.shared.record_mode(actual);
                        }
                    }
                }
            }
            Setting::Named {
                what,
                result,
                done,
                ticket,
            } => {
                self.apply_usage_setting(what, result, done);
                // The fence opens only after the reply is in the record.
                drop(ticket);
            }
        }
        self.then_flush().await
    }

    fn apply_usage_setting(
        &mut self,
        what: Named,
        mut result: Result<Vec<SessionConfigOption>, HarnessError>,
        done: Option<oneshot::Sender<Result<Vec<SessionConfigOption>, HarnessError>>>,
    ) {
        let mut options = self.shared.options.lock();
        if let (Ok(values), Some(choice)) = (&mut result, options.select.as_deref()) {
            options.select_offered = isolate(values, choice);
        }
        // A reply to a request an earlier instance of this session sent
        // (a reopen on the same process) was not counted here.
        options.pending = options.pending.saturating_sub(1);
        match done {
            // The caller decides on the reply; the cache only follows it.
            Some(done) => {
                if let Ok(values) = &result {
                    options.values.clone_from(values);
                    options.replied.clone_from(values);
                } else {
                    options.uncertain = true;
                }
                // A reply nobody waits for any more (it came after the
                // bound) still moved the agent: a held row shows what it
                // runs now.
                if result.is_ok() && done.is_closed() && options.hold.is_some() {
                    let event = options.hold_event(
                        self.shared.sink.model_revision(),
                        ModelReportOrigin::Observed,
                    );
                    self.shared.urgent.lock().push_back(event);
                    self.shared.urgent_ready.notify_one();
                }
                let _ = done.send(result);
            }
            None => {
                if let Err(error) = options.apply_selection(result) {
                    self.out.push(notice_event(
                        Severity::Warning,
                        what.codes().1,
                        error.to_string(),
                    ));
                }
            }
        }
    }

    /// Emits the handle's urgent events (refusals, model fault reports).
    async fn drain_urgent(sink: &EventSink, urgent: &Mutex<VecDeque<HarnessEvent>>) -> Flow {
        while !urgent.lock().is_empty() {
            if sink
                .send_durable_with(|| urgent.lock().pop_front())
                .await
                .is_err()
            {
                return Flow::SinkGone;
            }
        }
        Flow::Continue
    }

    fn compact(&self, check: CheckedPrompt, prompt: Vec<acp::ContentBlock>) {
        let shared = &self.shared;
        let mut turns = shared.turns.lock();
        let Some((pending, _)) = turns
            .prompt
            .as_ref()
            .filter(|(pending, _)| pending.key == check.key)
        else {
            return;
        };
        let accepted = shared.check_open().map_err(HarnessError::not_dispatched).and_then(|()| {
            check_admission(shared.build_check.as_ref()).map_err(HarnessError::not_dispatched)?;
            if !self.compact_available {
                Err(HarnessError::Unsupported("compact"))
            } else if shared.guard.as_ref().is_some_and(|guard| guard.pending(&shared.acp_id.0)) {
                Err(HarnessError::Unavailable(
                    "ACP compaction waits for cancelled prompts to settle; retry after the agent replies or its process exits".into(),
                ))
            } else {
                AuthorityEpoch::check(pending.epoch.as_ref())
            }
        });
        if let Err(error) = accepted.and_then(|()| shared.register_prompt(check, prompt))
            && let Some((pending, receipt)) = turns.prompt.take()
        {
            shared.discard_prompt(pending.key);
            *receipt.verdict.lock() = Some(Err(error));
            drop(turns);
            let _ = receipt.wake.send(());
        }
    }

    async fn start_turn(
        &mut self,
        turn: TurnId,
        content: (Option<ItemId>, Vec<ContentBlock>),
        echo: String,
        attribution: (Option<CompactString>, Option<CompactString>),
        model_notice: Option<Box<Notice>>,
    ) -> Flow {
        if self.norm.turn().is_some() {
            tracing::error!("start_turn while a turn is active; ignoring");
            return Flow::Continue;
        }
        // The handle sent the prompt right after queueing this (see
        // `Cmd::StartTurn`): nothing the agent answers is handled before it.
        self.norm.flush_text(&mut self.out);
        self.usage_attribution = attribution;
        self.norm.begin_turn(turn, echo);
        self.noted_prompt_work = false;
        *self.shared.history_started_turn.lock() = Some(turn);
        self.shared.history_latest_fork.lock().take();
        self.out.push(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        });
        let first = self
            .shared
            .turns
            .lock()
            .active
            .as_ref()
            .map(|active| active.first_sequence);
        if let Some(first) = first {
            self.await_response(first, first, content.0);
        }
        self.record_prompt(turn, content);
        if let Some(notice) = model_notice {
            self.out.push(EventKind::Notice { notice: *notice });
        }
        self.then_flush().await
    }

    fn on_steer(
        &mut self,
        first_sequence: u64,
        prompt: Vec<acp::ContentBlock>,
        content: (Option<ItemId>, Vec<ContentBlock>),
        echo: String,
        epoch: Option<&AuthorityEpoch>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    ) {
        if self.shared.caps.steer || !self.shared.agent.legacy_steer() {
            let _ = reply.send(Err(HarnessError::Unsupported("steer")));
            return;
        }
        let turn = {
            let mut turns = self.shared.turns.lock();
            let sequence = turns.next_sequence;
            let accepted = self.shared.check_open().and_then(|()| {
                check_admission(self.shared.build_check.as_ref())?;
                AuthorityEpoch::check(epoch)?;
                let turn = self.norm.turn();
                let Some((active, turn)) = turns.active.as_mut()
                    .filter(|active| active.first_sequence == first_sequence && active.outstanding > 0)
                    .zip(turn)
                else {
                    return Err(HarnessError::Protocol("no running turn to steer".into()).not_dispatched());
                };
                if active.compacting || active.cancelled {
                    return Err(HarnessError::Busy);
                }
                if sequence - first_sequence >= MAX_PROMPTS_PER_TURN {
                    return Err(HarnessError::Unavailable(format!(
                        "ACP accepts at most {MAX_PROMPTS_PER_TURN} prompts per turn; wait for this turn to end"
                    )));
                }
                Ok((active, turn))
            });
            let (active, turn) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            };
            if reply.send(Ok(())).is_err() {
                return;
            }
            active.outstanding += 1;
            turns.next_sequence += 1;
            self.shared.publish_prompt(first_sequence, sequence, prompt);
            (turn, sequence)
        };
        let (turn, sequence) = turn;
        self.norm.expect_echo(echo);
        self.await_response(first_sequence, sequence, content.0);
        self.record_prompt(turn, content);
    }

    /// Waits for the agent's response to the prompt sent as `sequence`,
    /// for an input the daemon gave an echo id: only that response proves
    /// the agent took it (the prompt being queued or published does not).
    fn await_response(&mut self, first_sequence: u64, sequence: u64, echo: Option<ItemId>) {
        let Some(echo) = echo else {
            return;
        };
        if self.awaiting_response.len() == MAX_AWAITING_RESPONSE {
            self.awaiting_response.remove(0);
        }
        self.awaiting_response.push(AwaitingPrompt {
            first_sequence,
            sequence,
            echo,
            cancelled: false,
        });
    }

    fn record_interrupt(&mut self, first_sequence: u64) -> bool {
        let cancelled = {
            let mut turns = self.shared.turns.lock();
            let Some(active) = turns
                .active
                .as_mut()
                .filter(|active| active.first_sequence == first_sequence)
            else {
                return false;
            };
            std::mem::take(&mut active.cancelled_approvals)
        };
        self.record_cancelled_approvals(cancelled);
        true
    }

    fn record_prompt(&mut self, turn: TurnId, (id, content): (Option<ItemId>, Vec<ContentBlock>)) {
        self.out.push(EventKind::ItemUpserted {
            item: Item {
                id: id.unwrap_or_default(),
                turn: Some(turn),
                body: ItemBody::Message {
                    role: Role::User,
                    content,
                },
                native_id: None,
                // ACP v1 exposes no transcript nesting (subagents are an
                // unstable extension this client does not negotiate).
                parent: None,
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        });
    }

    fn record_resolution(&mut self, resolution: ApprovalResolution) {
        if self.norm.turn().is_none() {
            tracing::debug!("dropping approval resolution that arrived after its turn");
            return;
        }
        self.out.push(EventKind::ApprovalResolved {
            request: resolution.request,
            decision: resolution.decision,
        });
        if let Some(tool) = resolution.tool {
            self.norm
                .permission_resolved(&tool, resolution.allowed, &mut self.out);
        }
    }

    fn collect_refusals(&mut self) {
        let (notices, refused) = self.refused.take(self.norm.turn().is_some());
        for refusal in refused.deferred {
            self.account_refusal(refusal);
        }
        if refused.without_details > 0 {
            self.note_prompt_work();
            self.norm.note_other_output();
            Self::count_permissions(
                &mut self.shared.turns.lock(),
                refused.without_details,
                &mut self.out,
            );
        }
        if notices.other > 0 {
            self.out.push(notice_event(
                Severity::Warning,
                "permission_request_refused",
                format!(
                    "The adapter refused {} permission request(s) before queueing them (invalid request, queue budget, or closed session)",
                    notices.other,
                ),
            ));
        }
        if notices.too_large > 0 {
            self.out.push(notice_event(
                Severity::Warning,
                "permission_request_too_large",
                format!(
                    "The adapter cancelled {} permission request(s) with too many options or overlong IDs",
                    notices.too_large,
                ),
            ));
        }
        if notices.handoff_full > 0 {
            self.out.push(notice_event(
                Severity::Warning,
                "permission_refusal_queue_full",
                format!(
                    "The adapter cancelled {} permission request(s) because its reply handoff was full. A retry for the same tool in this turn requires your approval.",
                    notices.handoff_full,
                ),
            ));
        }
        if notices.interrupted {
            self.out.push(notice_event(
                Severity::Warning,
                "permission_request_cancelled",
                "the agent asked for permission after its turn was interrupted; request cancelled",
            ));
        }
    }

    fn account_refusal(&mut self, refusal: PermissionRefusal) {
        if self.norm.turn().is_some() {
            self.note_permission(
                refusal.tool.as_ref(),
                refusal.status,
                refusal.first_generation,
            );
        } else {
            self.refused.defer(refusal);
        }
    }

    fn count_permissions(turns: &mut TurnState, count: usize, out: &mut Output) -> bool {
        if turns.agy_permissions {
            return false;
        }
        let Some(turn) = turns.active.as_mut().filter(|turn| !turn.cancelled) else {
            return false;
        };
        let before_cap = turn.permission_requests < MAX_PERMISSION_REQUESTS_PER_TURN;
        turn.permission_requests = turn
            .permission_requests
            .saturating_add(count)
            .min(MAX_PERMISSION_REQUESTS_PER_TURN);
        if turns.automatic
            && before_cap
            && turn.permission_requests == MAX_PERMISSION_REQUESTS_PER_TURN
        {
            out.push(notice_event(
                Severity::Warning,
                "permission_turn_limit",
                "The tool permission limit was reached. Automatic approvals are off for this turn.",
            ));
        }
        before_cap
    }

    fn note_permission(
        &mut self,
        tool: Option<&acp::ToolCallId>,
        status: Option<acp::ToolCallStatus>,
        first_generation: Option<u64>,
    ) -> bool {
        if self.norm.turn().is_none() {
            return false;
        }
        self.note_prompt_work();
        self.norm.note_other_output();
        let turns = &mut *self.shared.turns.lock();
        let before_cap = Self::count_permissions(turns, 1, &mut self.out);
        let agy = turns.agy_permissions;
        let agy_full_access = turns.agy_full_access();
        let Some(turn) = turns.active.as_mut().filter(|turn| !turn.cancelled) else {
            return false;
        };
        let Some(key) = tool
            .map(|tool| tool.0.as_ref())
            .filter(|key| key.len() <= MAX_LABEL_BYTES)
        else {
            return false;
        };
        let first = if agy {
            first_generation == Some(turn.first_sequence)
        } else {
            before_cap && turn.permission_tools.insert(CompactString::from(key))
        };
        if (!agy_full_access || first)
            && let Some(status) = status
                .map(crate::translate::map_status)
                .filter(|status| status.is_terminal())
        {
            self.norm.permission_terminal(key, status, &mut self.out);
            let mut pending = self.shared.pending.lock();
            let retired: Vec<_> = pending
                .requests
                .iter()
                .filter_map(|(request, approval)| (approval.tool.key == key).then_some(*request))
                .collect();
            for request in retired {
                if let Some(approval) = pending.remove(&request) {
                    cancel_permission(approval.responder);
                    self.out.push(EventKind::ApprovalResolved {
                        request,
                        decision: Decision::Cancelled,
                    });
                    self.norm
                        .permission_cancelled(&approval.tool, &mut self.out);
                }
            }
        }
        first
    }

    async fn on_permission(
        &mut self,
        PermissionRequest {
            request,
            target,
            watch,
            first_generation,
        }: PermissionRequest,
        responder: PermissionResponder,
        charge: Charge,
    ) -> Flow {
        self.collect_refusals();
        let Some(turn) = self.norm.turn() else {
            cancel_permission(responder);
            drop(charge);
            self.out.push(notice_event(
                Severity::Warning,
                "permission_outside_turn",
                "the agent asked for permission outside a turn; request cancelled",
            ));
            return self.then_flush().await;
        };
        let RequestPermissionRequest {
            tool_call, options, ..
        } = request;
        let status = tool_call.fields.status;
        let first = self.note_permission(Some(&tool_call.tool_call_id), status, first_generation);
        let mut ids = std::collections::HashSet::with_capacity(options.len());
        if !options.iter().all(|o| ids.insert(o.option_id.0.as_ref())) {
            cancel_permission(responder);
            drop(charge);
            self.out.push(notice_event(
                Severity::Warning,
                "permission_request_invalid",
                "the agent's permission request offers two options with one id; request cancelled",
            ));
            return self.then_flush().await;
        }
        let announced = self
            .norm
            .tool_item(tool_call.tool_call_id.0.as_ref(), turn)
            .is_some();
        let antigravity = self.shared.agent.id == ANTIGRAVITY_ID;
        let routed = self.norm.permission_is_routed(&tool_call);
        let id = RequestId::new();
        let option_effects: Vec<(CompactString, DecisionEffect)> = options
            .iter()
            .map(|o| {
                (
                    CompactString::from(o.option_id.0.as_ref()),
                    effect_of(o.kind),
                )
            })
            .collect();
        let once = option_effects.iter().find_map(|(option, effect)| {
            (*effect == DecisionEffect::AllowOnce).then(|| option.clone())
        });
        let approval_options = options
            .iter()
            .zip(&option_effects)
            .map(|(o, (_, effect))| ApprovalOption {
                id: CompactString::from(o.option_id.0.as_ref()),
                label: truncate_inline(o.name.clone(), MAX_LABEL_BYTES).into(),
                effect: *effect,
            })
            .collect();
        let prepared = 'prepare: {
            let turns = self.shared.turns.lock();
            let active = turns.active.as_ref();
            let agy_full_access = turns.agy_full_access();
            if self.shared.conn.is_dead()
                || active.is_none_or(|active| active.cancelled)
                || responder.is_cancelled()
            {
                cancel_permission(responder);
                self.out.push(notice_event(
                    Severity::Warning,
                    "permission_request_cancelled",
                    "the agent asked for permission after its turn was interrupted; request cancelled",
                ));
                break 'prepare None;
            }
            if self.shared.closing.load(Ordering::Acquire) {
                cancel_permission(responder);
                self.out.push(notice_event(
                    Severity::Warning,
                    "permission_request_cancelled",
                    "the agent asked for permission while the session closes; request cancelled",
                ));
                break 'prepare None;
            }
            let prompt = if self.shared.guard.is_some() {
                let Some((active, prompt)) = active
                    .filter(|_| !self.shared.closing.load(Ordering::Acquire))
                    .and_then(|active| {
                        self.shared
                            .sole_prompt(active)
                            .map(|prompt| (active, prompt))
                    })
                else {
                    cancel_permission(responder);
                    if active.is_some_and(|active| !active.compacting)
                        && !self.shared.closing.load(Ordering::Acquire)
                    {
                        self.out.push(notice_event(
                            Severity::Warning,
                            "permission_prompt_ambiguous",
                            "Tool permission cancelled: the request could not be tied to one active prompt",
                        ));
                    }
                    break 'prepare None;
                };
                if active.compacting {
                    if agy_full_access {
                        cancel_permission(responder);
                        return Flow::Continue;
                    }
                    let outcome = options
                        .iter()
                        .find(|option| option.kind == PermissionOptionKind::RejectOnce)
                        .map_or(RequestPermissionOutcome::Cancelled, |option| {
                            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                                option.option_id.clone(),
                            ))
                        });
                    let _ = send_answer(responder, outcome);
                    return Flow::Continue;
                }
                Some(prompt)
            } else {
                None
            };
            let target = target.filter(|_| !routed);
            let proof = if !first {
                Err("this tool already had a permission request in this turn")
            } else if !announced {
                Err("this turn did not announce a live tool call")
            } else if !antigravity && target.is_none() {
                Err("the request did not show a complete target")
            } else if self.defer_flush || self.compact_deadline.is_some() {
                Err("the target cannot be shown yet")
            } else {
                Ok(())
            };
            let automatic = if (routed && !antigravity) || !turns.automatic {
                None
            } else {
                Some(
                    turns
                        .automatic_allows(Some(proof), DecisionEffect::AllowOnce)
                        .and_then(|()| once.ok_or("the agent did not offer a one-time allow")),
                )
            };
            if agy_full_access && automatic.as_ref().is_some_and(Result::is_err) {
                cancel_permission(responder);
                if !first
                    && self
                        .refused
                        .permission_history_overflowed_for(tool_call.tool_call_id.0.as_ref())
                {
                    self.out.push(notice_event(
                        Severity::Error,
                        "permission_history_full",
                        "The Antigravity tool ID history is full. When the session is idle, park it. Send a new message to retry.",
                    ));
                }
                break 'prepare None;
            }
            let mut tool = self
                .norm
                .permission_requested(tool_call, target, &mut self.out);
            if options.iter().any(|o| o.name.len() > MAX_LABEL_BYTES) {
                // The approval text knows this key: no command allows what Fleet does not have.
                if !(tool.input.is_null() || tool.input.is_object()) {
                    tool.input = serde_json::json!({ "input": tool.input });
                }
                tool.input["! Not shown"] = "the words of a choice are too long".into();
            }
            let request = ApprovalRequest {
                id,
                turn,
                item: Some(tool.approval.item),
                subject: ApprovalSubject::Tool {
                    name: tool.name,
                    tool_kind: tool.kind,
                    title: tool.title,
                    input: tool.input,
                },
                options: approval_options,
            };
            let approval = PendingApproval {
                responder,
                options: option_effects,
                tool: tool.approval,
                prompt: self.shared.permission_prompt(prompt, active),
                wire_bytes: serde_json::to_vec(&request).map_or(usize::MAX, |wire| wire.len()),
            };
            let mut pending = self.shared.pending.lock();
            if !pending.accepts(&approval) {
                drop(pending);
                if agy_full_access {
                    cancel_permission(approval.responder);
                } else {
                    let _ = approval.responder.respond_with_error(
                        agent_client_protocol::Error::internal_error()
                            .data("too many open permission requests in this session"),
                    );
                }
                self.norm
                    .permission_resolved(&approval.tool, false, &mut self.out);
                self.out.push(notice_event(
                    Severity::Warning,
                    "permission_request_limit",
                    "too many open permission requests or too much open request data; request refused",
                ));
                break 'prepare None;
            }
            pending.insert(id, approval);
            Some((
                request,
                automatic,
                self.shared.permission_prompt(prompt, active),
            ))
        };
        drop(charge);
        if let Some((request, automatic, generation)) = prepared {
            let for_person = match automatic {
                Some(Ok(option)) => {
                    let admission = (!antigravity).then(|| watch.prepare());
                    if !self.flush_raw().await {
                        return Flow::SinkGone;
                    }
                    if let Some(mut ack) = self.shared.prompt_ack(generation) {
                        let _ = tokio::time::timeout(
                            self.shared.conn.router.stall_timeout(),
                            ack.wait_for(|published| *published),
                        )
                        .await;
                    }
                    self.collect_refusals();
                    let decision = Decision::Selected {
                        option,
                        effect: DecisionEffect::AllowOnce,
                        message: None,
                    };
                    let shared = Arc::clone(&self.shared);
                    let result =
                        shared.answer_approval(id, decision, None, Some(&watch), |resolution| {
                            if let Some(tool) = resolution.tool {
                                self.norm.permission_resolved(
                                    &tool,
                                    resolution.allowed,
                                    &mut self.out,
                                );
                            }
                        });
                    drop(admission);
                    match result {
                        Err(HarnessError::NeedsPerson(why)) => Some(why),
                        result => {
                            if matches!(result, Ok(Decision::Selected { .. })) {
                                self.out.push(notice_event(
                                    Severity::Info,
                                    "permission_auto_approved",
                                    "Tool permission auto-approved in full access",
                                ));
                            } else if matches!(result, Err(HarnessError::Closed)) {
                                self.out.push(notice_event(Severity::Warning, "permission_auto_approve_failed", "A full-access tool permission could not be answered: the connection is gone"));
                            }
                            return self.then_flush().await;
                        }
                    }
                }
                Some(Err(why)) => Some(why),
                None => None,
            };
            self.out.push(EventKind::ApprovalRequested { request });
            if let Some(why) = for_person {
                self.out.push(notice_event(
                    Severity::Info,
                    "permission_needs_person",
                    format!("Not approved automatically: {why}"),
                ));
            }
        }
        self.then_flush().await
    }

    async fn on_form(&mut self, form: RoutedForm, responder: FormReply) -> Flow {
        let marker = responder.cancellation.clone();
        let Some(turn) = self
            .norm
            .turn()
            .filter(|_| !marker.is_cancelled() && !responder.answered())
        else {
            return Flow::Continue;
        };
        let item = if let Some(id) = &form.tool_call_id {
            let Some(item) = self.norm.tool_item(id.0.as_ref(), turn) else {
                return Flow::Continue;
            };
            Some(item)
        } else {
            None
        };
        let has_patterns = form.validator_bytes != 0;
        let map_form = move || {
            let RoutedForm {
                schema,
                message,
                charge,
                id_bytes,
                validator_bytes,
                ..
            } = form;
            (
                FormAnswers::from_schema(&schema, &message),
                charge,
                id_bytes + validator_bytes,
            )
        };
        let closed = || {
            marker.is_cancelled()
                || responder.answered()
                || self.shared.closing.load(Ordering::Acquire)
                || self.sink.is_closed()
                || self.shared.conn.is_dead()
        };
        let Some((mapped, mut charge, retained_bytes)) =
            run_form_validation(has_patterns, closed, map_form).await
        else {
            return Flow::Continue;
        };
        let (questions, answers) = match mapped {
            Ok(form) => form,
            Err(FormError::TooLarge) => {
                drop((charge, responder));
                self.out.push(notice_event(
                    Severity::Warning,
                    "acp_form_too_large",
                    "the agent's question form exceeded Fleet's size limits; request cancelled",
                ));
                return self.then_flush().await;
            }
            Err(FormError::Unsupported) => {
                return Flow::Continue;
            }
            Err(error) => {
                let turns = self.shared.turns.lock();
                if closed()
                    || turns
                        .active
                        .as_ref()
                        .is_none_or(|turn| turn.cancelled || turn.compacting)
                {
                    return Flow::Continue;
                }
                drop(charge);
                let message = match error {
                    FormError::InvalidPattern => FormError::INVALID_PATTERN_DETAIL,
                    FormError::InvalidFormat => FormError::INVALID_FORMAT_DETAIL,
                    _ => "invalid requestedSchema",
                };
                let _ = responder.respond(Err(
                    agent_client_protocol::Error::invalid_params().data(message)
                ));
                return Flow::Continue;
            }
        };
        let request = ApprovalRequest {
            id: RequestId::new(),
            turn,
            item,
            subject: ApprovalSubject::Questions {
                delivery: QuestionDelivery::Blocking,
                questions,
            },
            options: Vec::new(),
        };
        let wire_bytes = serde_json::to_vec(&request).map_or(usize::MAX, |wire| wire.len());
        if !charge.resize(wire_bytes.saturating_add(retained_bytes)) {
            drop((charge, responder));
            self.out.push(notice_event(
                Severity::Warning,
                "acp_open_form_limit",
                "question form approval exceeds the session's form budget; request cancelled",
            ));
            return self.then_flush().await;
        }
        {
            let mut turns = self.shared.turns.lock();
            let Some(active) = turns
                .active
                .as_ref()
                .filter(|active| !active.cancelled && !active.compacting && !closed())
            else {
                return Flow::Continue;
            };
            let prompt = self.shared.sole_prompt(active);
            if marker.is_cancelled() || (self.shared.guard.is_some() && prompt.is_none()) {
                drop((charge, responder));
            } else if PendingForm::admit(
                &self.shared.pending,
                &self.form_cancel_tx,
                request.id,
                responder,
                answers,
                charge,
                prompt,
            ) {
                turns.record_start(turn, StartVerdict::Taken);
                self.norm.flush_text(&mut self.out);
                self.out.push(EventKind::ApprovalRequested { request });
            } else {
                self.out.push(notice_event(
                    Severity::Warning,
                    "acp_open_form_limit",
                    "too many open question forms; request cancelled",
                ));
            }
        }
        self.then_flush().await
    }

    fn note_agent_form_cancelled(&mut self, request: RequestId) {
        self.out.push(EventKind::ApprovalResolved {
            request,
            decision: Decision::Cancelled,
        });
        self.out.push(notice_event(
            Severity::Info,
            "acp_form_cancelled_by_agent",
            "The question form was cancelled by the agent.",
        ));
    }

    /// Answers every open approval `cancelled`, forms and permission
    /// requests alike (one store, `PendingApprovals`): the one cancel path
    /// at a turn's end and at teardown.
    fn cancel_pending_approvals(&mut self) {
        let (forms, requests) = self.shared.pending.lock().take_all();
        while let Ok(request) = self.form_cancel_rx.try_recv() {
            self.note_agent_form_cancelled(request);
        }
        for (request, pending) in requests {
            cancel_permission(pending.responder);
            self.record_resolution(ApprovalResolution::cancelled(request, Some(pending.tool)));
        }
        for (request, form) in forms {
            let peer_cancelled = form.responder.cancellation.is_cancelled();
            form.cancel(None);
            if peer_cancelled {
                self.note_agent_form_cancelled(request);
            } else {
                self.out.push(EventKind::ApprovalResolved {
                    request,
                    decision: Decision::Cancelled,
                });
            }
        }
    }

    async fn on_prompt_done(
        &mut self,
        first_sequence: u64,
        sequence: u64,
        result: PromptResult,
    ) -> Flow {
        // Only the response to this sequence can settle this input.
        let lost = prompt_transport_lost(&result);
        if sequence == first_sequence {
            let auth = matches!(&result, Err(err) if err.code == ErrorCode::AUTH_REQUIRED);
            let mut turns = self.shared.turns.lock();
            if let Some(active) = &turns.active
                && active.first_sequence == first_sequence
            {
                let verdict = if lost {
                    StartVerdict::Unknown
                } else if result.is_ok() || (active.cancelled && !auth) {
                    StartVerdict::Taken
                } else {
                    StartVerdict::Refused
                };
                let id = active.id;
                turns.record_start(id, verdict);
            }
        }
        if let Some(at) = self.awaiting_response.iter().position(|waiting| {
            waiting.first_sequence == first_sequence && waiting.sequence == sequence
        }) {
            let waiting = self.awaiting_response.remove(at);
            let echo = waiting.echo;
            let cancelled = match &result {
                Ok(reply) => reply.stop_reason == acp::StopReason::Cancelled,
                Err(_) if !lost => {
                    waiting.cancelled
                        || self
                            .shared
                            .turns
                            .lock()
                            .active
                            .as_ref()
                            .is_some_and(|active| {
                                active.first_sequence == first_sequence && active.cancelled
                            })
                }
                Err(_) => false,
            };
            let receipt = if lost || cancelled {
                HarnessEvent::InputDeliveryUnknown { echo, cancelled }
            } else {
                HarnessEvent::InputSettled {
                    echo,
                    item: result.is_ok().then_some(echo),
                }
            };
            if self.sink.send(receipt).await.is_err() {
                return Flow::SinkGone;
            }
        }
        let Some(turn) = self.norm.turn() else {
            return Flow::Continue;
        };
        let Some((last_sequence, result)) = ({
            let mut turns = self.shared.turns.lock();
            let Some(active) = turns
                .active
                .as_mut()
                .filter(|active| active.first_sequence == first_sequence)
            else {
                return Flow::Continue;
            };
            active.outstanding -= 1;
            if active
                .latest_reply
                .as_ref()
                .is_none_or(|(latest, _)| sequence > *latest)
            {
                active.latest_reply = Some((sequence, result));
            }
            if active.outstanding != 0 {
                return Flow::Continue;
            }
            active.latest_reply.take()
        }) else {
            return Flow::Continue;
        };
        // Let the loss notification report the exit status, stderr tail or
        // clean shutdown instead of replacing it with a prompt error.
        let lost = prompt_transport_lost(&result);
        if lost {
            return Flow::Continue;
        }
        // The agent answered: it has the session now, so a restore checks
        // for it (see `PROMPTED`). Only an agent with `session/list` is
        // checked, so only then is the ref worth a store write.
        if result.is_ok()
            && self.shared.caps.list
            && let Some(native) = self.shared.mark_prompted()
            && self
                .sink
                .send(HarnessEvent::NativeRef(native))
                .await
                .is_err()
        {
            return Flow::SinkGone;
        }
        let Some(active) = self.clear_turn() else {
            return Flow::Continue;
        };
        let confirmed_point = result.is_ok();
        let limit = self.prompt_limit(&result, &active, last_sequence);
        let (outcome, usage) = match result {
            Ok(response) => (
                if limit.is_some() {
                    TurnOutcome::Failed {
                        message: TurnOutcome::ASSISTANT_TEXT_LIMIT.to_owned(),
                        retryable: false,
                    }
                } else if active.cancelled
                    && (active.steered
                        || active.interrupted_on_form
                        || last_sequence != first_sequence)
                {
                    TurnOutcome::Interrupted
                } else {
                    outcome_for(response.stop_reason)
                },
                response.usage.as_ref().map(|u| {
                    let mut report = usage_of(u, self.last_context);
                    if let Some(tokens) = &mut report.tokens {
                        if self.shared.agent.antigravity_preset.is_some()
                            && let (Some(read), Some(write)) =
                                (u.cached_read_tokens, u.cached_write_tokens)
                            && u.input_tokens
                                .checked_add(u.output_tokens)
                                .and_then(|sum| sum.checked_add(read))
                                .and_then(|sum| sum.checked_add(write))
                                == Some(u.total_tokens)
                        {
                            tokens.input_includes_cache = Some(false);
                        }
                        tokens.context_window = self.last_context_window;
                        tokens.model.clone_from(&self.usage_attribution.0);
                        tokens.effort.clone_from(&self.usage_attribution.1);
                    }
                    report
                }),
            ),
            // Some agents surface an aborted prompt as an error after a
            // cancel; that is still an interruption.
            Err(_) if active.cancelled => (TurnOutcome::Interrupted, None),
            Err(error) => {
                let message = if self.shared.caps.routed {
                    map_rpc_error(&error, "session/prompt", &self.shared.caps).to_string()
                } else if error.code == agent_client_protocol::ErrorCode::AUTH_REQUIRED {
                    match &self.shared.caps.login_hint {
                        Some(hint) => format!("the agent requires authentication; {hint}"),
                        None => "the agent requires authentication".to_owned(),
                    }
                } else {
                    let text = crate::connection::agent_message(&error.message);
                    format!("session/prompt failed: {text}")
                };
                // The final text reaches the `TurnEnded` event: the agent's
                // message and the login hint (built from the executable's
                // path) are both masked.
                let message = fleet_core::private_paths::hide(&message);
                (
                    TurnOutcome::Failed {
                        message,
                        retryable: false,
                    },
                    None,
                )
            }
        };
        // A limit stop says so the way every harness does: the
        // `rate_limited` notice at 100 percent, then the failed turn.
        if let Some(limit) = limit {
            self.out.push(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Error,
                    code: "rate_limited".into(),
                    message: crate::limits::describe(&limit).to_owned(),
                    limit: Some(limit),
                    compaction: None,
                },
            });
        }
        self.mark_local_end(turn, active.first_sequence);
        if !self.local_ends.contains(&turn) {
            *self.shared.history_closed_turn.lock() = Some(turn);
            *self.shared.history_latest_fork.lock() = confirmed_point.then_some(turn);
        }
        self.emit_turn_end(turn, outcome, usage, active.compacting)
            .await
    }

    fn prompt_limit(
        &self,
        result: &PromptResult,
        active: &ActiveTurn,
        last_sequence: u64,
    ) -> Option<fleet_core::event::LimitNotice> {
        if !self.shared.agent.limit_stops || active.cancelled || active.compacting {
            return None;
        }
        match result {
            Err(error) if error.code != agent_client_protocol::ErrorCode::AUTH_REQUIRED => {
                crate::limits::classify_error(
                    &error.message,
                    error.data.as_ref(),
                    jiff::Timestamp::now().as_second(),
                )
            }
            Ok(reply)
                if self.shared.agent.antigravity_preset.is_some()
                    && !self.shared.conn.key.routed
                    && !active.overlapping
                    && !active.steered
                    && active.first_sequence == last_sequence
                    && reply.stop_reason == acp::StopReason::EndTurn
                    && reply.usage.is_none() =>
            {
                crate::limits::standalone_quota(
                    self.norm.sole_assistant_text()?,
                    jiff::Timestamp::now().as_second(),
                )
            }
            _ => None,
        }
    }

    async fn on_cancel_timeout(&mut self) -> Flow {
        self.cancel_deadline = None;
        let Some(turn) = self.norm.turn() else {
            return Flow::Continue;
        };
        tracing::warn!(
            agent = %self.shared.agent.id,
            session = %self.shared.owner,
            "agent did not end the turn after session/cancel; ending it as interrupted"
        );
        self.end_turn(turn, TurnOutcome::Interrupted, None).await
    }

    async fn on_compact_timeout(&mut self) -> Flow {
        self.compact_deadline = None;
        let Some(turn) = self.norm.turn() else {
            return Flow::Continue;
        };
        self.shared.cancel_turn();
        self.end_turn(
            turn,
            TurnOutcome::Failed {
                message: "ACP /compact prompt timed out; sent session/cancel".to_owned(),
                retryable: true,
            },
            None,
        )
        .await
    }

    /// Ends the active turn and releases its slot before `TurnEnded`.
    async fn end_turn(&mut self, turn: TurnId, outcome: TurnOutcome, usage: Option<Usage>) -> Flow {
        let compacting = self.clear_turn().is_some_and(|active| {
            self.mark_local_end(turn, active.first_sequence);
            active.compacting
        });
        self.emit_turn_end(turn, outcome, usage, compacting).await
    }

    fn mark_local_end(&mut self, turn: TurnId, first_sequence: u64) {
        if self.shared.conn.prompts.pending_turn(
            self.shared.acp_id.0.as_ref(),
            self.shared.route_token.load(Ordering::Acquire),
            first_sequence,
            self.shared.caps.steer,
        ) {
            self.local_ends.insert(turn);
        }
    }

    fn clear_turn(&mut self) -> Option<ActiveTurn> {
        self.collect_refusals();
        self.cancel_pending_approvals();
        let mut active = self.shared.take_turn();
        if let Some(active) = active.as_mut() {
            if active.cancelled {
                // A local end can precede the cancellation reply or even the next turn.
                for waiting in &mut self.awaiting_response {
                    if waiting.first_sequence == active.first_sequence {
                        waiting.cancelled = true;
                    }
                }
            }
            self.record_cancelled_approvals(std::mem::take(&mut active.cancelled_approvals));
        }
        active
    }

    async fn emit_turn_end(
        &mut self,
        turn: TurnId,
        outcome: TurnOutcome,
        usage: Option<Usage>,
        compacting: bool,
    ) -> Flow {
        self.norm.end_turn(&outcome, &mut self.out);
        self.cancel_deadline = None;
        self.compact_deadline = None;
        if compacting && outcome == TurnOutcome::Completed {
            self.out.push(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Info,
                    code: "context_compacted".into(),
                    message: "context was compacted".into(),
                    limit: None,
                    compaction: Some(Compaction {
                        trigger: CompactTrigger::Manual,
                        tokens_before: None,
                        tokens_after: None,
                    }),
                },
            });
        }
        self.out.push(EventKind::TurnEnded {
            turn,
            outcome,
            usage,
        });
        self.then_flush().await
    }

    fn record_cancelled_approvals(&mut self, cancelled: Vec<ApprovalResolution>) {
        for resolution in cancelled {
            self.record_resolution(resolution);
        }
    }

    /// Settles whatever is still queued when the session ends, so no command
    /// the handle accepted is silently lost: updates are processed, approval
    /// requests answered `cancelled`, resolutions emitted. Returns the turn of
    /// a `start_turn` that was accepted but never began, plus the waiters of
    /// extra close requests. With `process == false` (a stalled or vanished
    /// consumer) the queue is only discarded safely.
    async fn drain_queue(
        &mut self,
        rx: &mut mpsc::Receiver<Inbound>,
        process: bool,
        connection_lost: bool,
        waiters: &mut Vec<oneshot::Sender<()>>,
        deadline: Instant,
    ) -> (Option<TurnId>, bool) {
        let mut unstarted = None;
        // The inbox is closed (`finish`): drain until every permit taken
        // before the close is used too. One deadline (the stall timeout)
        // bounds the whole drain, the work per message included (a full
        // sink on a prompt reply or the open's events).
        let drained = tokio::time::timeout_at(deadline, async {
            while let Some(msg) = rx.recv().await {
                match msg {
                    Inbound::Permission(_, responder, _) => cancel_permission(responder),
                    // Dropping a form's reply answers it `cancel`.
                    Inbound::Form(form, responder) => drop((form, responder)),
                    Inbound::Cmd(Cmd::StartTurn { turn, .. }) => unstarted = Some(turn),
                    Inbound::Cmd(Cmd::Abort { reply, .. }) => waiters.push(reply),
                    Inbound::Cmd(Cmd::Respond {
                        answer, withdrawal, ..
                    }) => answer.settle_withdrawn(&withdrawal),
                    _ if !process => {}
                    Inbound::Update(raw) => self.on_update(&raw, &mut false),
                    Inbound::ReplayTruncated(dropped) => self.record_replay_truncated(dropped),
                    Inbound::PermissionRefused(refusal) => {
                        self.account_refusal(refusal);
                    }
                    msg @ (Inbound::PromptDone { .. } | Inbound::Cmd(Cmd::SteerReceipt { .. })) => {
                        let _ = self.on_inbound(msg, &mut false).await;
                    }
                    Inbound::Cmd(cmd) => match cmd {
                        #[cfg(test)]
                        Cmd::ApprovalTrace { .. } => {}
                        Cmd::Interrupted { first_sequence, .. } => {
                            self.record_interrupt(first_sequence);
                        }
                        Cmd::Init(events) if !connection_lost => {
                            for event in events {
                                if self.sink.send(event).await.is_err() {
                                    return false;
                                }
                            }
                        }
                        Cmd::StartTurn { .. }
                        | Cmd::Steer { .. }
                        | Cmd::SteerReceipt { .. }
                        | Cmd::Compact { .. }
                        | Cmd::Respond { .. }
                        | Cmd::Abort { .. }
                        | Cmd::Init(..)
                        | Cmd::SelectOffer(_)
                        | Cmd::SelectBarrier(_)
                        | Cmd::Close(_)
                        | Cmd::SettingApplied(_) => {}
                    },
                }
            }
            true
        })
        .await;
        let complete = matches!(drained, Ok(true));
        if !complete {
            // Out of time, or the sink closed under an event: what is still
            // queued is only settled. A request is answered `cancelled`; the
            // rest is dropped.
            while let Ok(msg) = rx.try_recv() {
                match msg {
                    Inbound::Permission(_, responder, _) => cancel_permission(responder),
                    Inbound::Cmd(Cmd::StartTurn { turn, .. }) => unstarted = Some(turn),
                    Inbound::Cmd(Cmd::Abort { reply, .. }) => waiters.push(reply),
                    Inbound::Cmd(Cmd::Respond {
                        answer, withdrawal, ..
                    }) => answer.settle_withdrawn(&withdrawal),
                    _ => {}
                }
            }
            // Logged, never queued: the sink may be the thing that is stuck.
            tracing::warn!(
                session = %self.shared.owner,
                timed_out = drained.is_err(),
                "session teardown did not finish its queue; requests still queued were cancelled"
            );
        }
        (unstarted, complete)
    }

    async fn finish(mut self, flow: Flow, rx: &mut mpsc::Receiver<Inbound>) {
        let parked = matches!(flow, Flow::Close(CloseMode::Park));
        let stalled = matches!(flow, Flow::Stalled);
        let timed_out = matches!(flow, Flow::ShellTimeout);
        // Settle first, whatever ends the session: nothing more is queued,
        // closing is set under the turn lock (no start or answer can follow
        // it), and every open approval (permission request or form) is
        // answered `cancelled`, even if the daemon side is gone.
        let started = *self.shared.close_started.get_or_init(Instant::now);
        let close_reservation = {
            let mut turns = self.shared.turns.lock();
            self.shared.closing.store(true, Ordering::Release);
            self.shared.mark_claim_closing();
            self.shared.seal_permission_scope();
            self.shared.cancel_held_forms(&mut turns);
            turns.stop_reservation.take().or_else(|| {
                if self.shared.caps.close
                    && matches!(
                        flow,
                        Flow::Abort {
                            close_remote: true,
                            ..
                        }
                    )
                {
                    self.shared.reserve_close()
                } else {
                    None
                }
            })
        };
        if timed_out && let Some(slot) = self.shared.slot.lock().as_ref() {
            slot.retire_when_idle();
        }
        let release_before_drain = stalled && !self.shared.caps.close;
        if release_before_drain {
            self.shared.release();
        }
        rx.close();
        let connection_lost = matches!(flow, Flow::Lost(_));
        self.cancel_pending_approvals();
        let resolved = {
            let _turns = self.shared.turns.lock();
            std::mem::take(&mut *self.shared.loss_resolutions.lock())
        };
        self.record_cancelled_approvals(resolved);
        self.defer_flush = connection_lost || self.shared.conn.is_dead();
        let mut error = None;
        let mut waiters = Vec::new();
        let mut silent = false;
        let sink_gone = matches!(flow, Flow::SinkGone);
        match flow {
            Flow::Abort { reply, .. } => {
                silent = true;
                waiters.push(reply);
            }
            Flow::Lost(Lost::Crashed(message)) => {
                error = Some(fleet_core::private_paths::hide(&message));
            }
            Flow::Stalled => {
                error = Some(
                    "the session's event consumer stalled; the session was dropped so other \
                     sessions on the agent process keep flowing"
                        .to_owned(),
                );
            }
            // Nothing extra to report: a requested stop, a dropped handle, a
            // gone consumer.
            Flow::Lost(Lost::Shutdown)
                if self.shared.requested_close.get() == Some(&CloseMode::Stop)
                    && self.shared.caps.close =>
            {
                error = Some("ACP connection closed before the session/close reply".into());
            }
            Flow::Continue
            | Flow::Close(_)
            | Flow::ShellTimeout
            | Flow::SinkGone
            | Flow::Detached
            | Flow::Lost(Lost::Shutdown) => {}
        }
        let native_close =
            self.shared.caps.close && self.shared.requested_close.get() == Some(&CloseMode::Stop);
        let local_limit = self
            .shared
            .conn
            .router
            .stall_timeout()
            .min(Duration::from_secs(10));
        // After a loss `run` ends this at `close_timeout`: the last part is for the journal.
        let local_limit = if connection_lost {
            local_limit.min(self.tuning.close_timeout * 4 / 5)
        } else {
            local_limit
        };
        let reply_limit = self.tuning.close_timeout.min(Duration::from_secs(5));
        let end = started + STORE_TIMEOUT + local_limit + reply_limit;
        let mut attempt = None;
        let mut exit_settlement = None;
        if let Some(journal) = &self.shared.journal
            && !self.shared.unresolved_open.load(Ordering::Acquire)
        {
            let due = end + STORE_TIMEOUT;
            let bound = due.saturating_duration_since(Instant::now());
            let deadline = fleet_core::Timestamp(
                fleet_core::Timestamp::now()
                    .0
                    .saturating_add(i64::try_from(bound.as_millis()).unwrap_or(i64::MAX)),
            );
            let work = if native_close {
                AcpWork::Close(deadline)
            } else {
                AcpWork::Detach
            };
            match tokio::time::timeout_at(started + STORE_TIMEOUT, journal.begin_exit(work)).await {
                Ok(Ok(settlement)) => {
                    attempt = Some((journal.key.clone(), settlement.attempt()));
                    exit_settlement = Some(settlement);
                }
                Ok(Err(failure)) => {
                    error.get_or_insert_with(|| failure.to_string());
                }
                Err(_) => {
                    error.get_or_insert_with(|| "ACP close intent deadline expired".into());
                }
            }
        }
        let mut emit = !silent && !sink_gone && !self.sink.is_closed();
        // A stalled session's queue is discarded, not replayed into the
        // consumer that stopped reading.
        let process = emit && !stalled && !timed_out;
        let deadline = self.shared.conn.control_deadline(
            (Instant::now() + local_limit).min(started + STORE_TIMEOUT + local_limit),
        );
        if timed_out {
            self.shared.conn.limit_watchdog_drain(deadline);
        }
        let (unstarted, drained) = self
            .drain_queue(rx, process, connection_lost, &mut waiters, deadline)
            .await;
        self.defer_flush = false;
        // A drain cut short (deadline, closed sink) emits nothing more: no
        // later step may block on that sink.
        emit &= drained;
        if process && emit {
            emit = tokio::time::timeout_at(deadline, self.flush())
                .await
                .unwrap_or(false);
        }
        if emit {
            emit = matches!(
                tokio::time::timeout_at(
                    deadline,
                    Self::drain_urgent(&self.sink, &self.shared.urgent)
                )
                .await,
                Ok(Flow::Continue)
            );
        }

        let alive = error.is_none() && !self.shared.conn.is_dead();
        let turn = self.norm.turn();
        if turn.is_none() && unstarted.is_some() && alive {
            // Its prompt was handed over (the start and the hand-off are one
            // step): stop it too, under the turn lock.
            self.shared.cancel_turn();
        }
        if let Some(turn) = turn {
            // Tell the agent to stop working on a turn nobody will read.
            if alive || timed_out {
                self.shared.cancel_turn();
            }
            let outcome = match &error {
                _ if timed_out => TurnOutcome::Failed {
                    message: "Fleet detected 60 minutes without turn progress while run_command was active. Fleet ended the turn and requested cancellation.".into(),
                    retryable: false,
                },
                Some(message) => TurnOutcome::Failed {
                    message: message.clone(),
                    retryable: true,
                },
                None => TurnOutcome::Interrupted,
            };
            if emit {
                emit = matches!(
                    tokio::time::timeout_at(deadline, self.end_turn(turn, outcome, None)).await,
                    Ok(Flow::Continue)
                );
            } else {
                self.shared.take_turn();
            }
        } else {
            // No turn: still close an out-of-turn message that is mid-stream.
            self.norm.flush_text(&mut self.out);
            self.cancel_pending_approvals();
            if emit {
                emit = tokio::time::timeout_at(deadline, self.flush())
                    .await
                    .unwrap_or(false);
            }
        }
        if let Some(turn) = unstarted
            && emit
        {
            // `start_turn` returned Ok for this turn: give it a beginning and
            // an end instead of leaving the daemon waiting.
            let outcome = match &error {
                Some(message) => TurnOutcome::Failed {
                    message: message.clone(),
                    retryable: true,
                },
                None => TurnOutcome::Interrupted,
            };
            self.out.push(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            });
            if self
                .shared
                .conn
                .prompts
                .pending(self.shared.acp_id.0.as_ref())
            {
                self.local_ends.insert(turn);
            }
            self.out.push(EventKind::TurnEnded {
                turn,
                outcome,
                usage: None,
            });
            self.shared.take_turn();
            emit = tokio::time::timeout_at(deadline, self.flush())
                .await
                .unwrap_or(false);
        }
        let reply_deadline = (Instant::now() + reply_limit).min(end);
        let mut settled = !native_close;
        let mut close_dispatched = false;
        let mut close_confirmed = false;
        if let Some(reservation) = close_reservation
            && !self.shared.conn.is_dead()
            && (self.shared.journal.is_none() || attempt.is_some())
        {
            let (outcome, dispatched) = self
                .shared
                .close_remote_outcome(reply_deadline, reservation, exit_settlement.as_deref_mut())
                .await;
            close_dispatched = dispatched;
            close_confirmed = outcome.is_ok();
            settled = outcome.as_ref().err().is_none_or(|failure| failure.settled);
            if let Err(failure) = outcome
                && (dispatched || self.shared.journal.is_some())
            {
                error.get_or_insert(failure.reason);
            }
        } else if native_close {
            error.get_or_insert_with(|| {
                "ACP connection closed before the session/close reply".into()
            });
        }
        if native_close
            && !close_confirmed
            && let Some(reason) = &mut error
        {
            if !settled && self.shared.conn.is_dead() {
                settled = matches!(
                    tokio::time::timeout_at(
                        reply_deadline,
                        self.shared.conn.wait_history_process_exit()
                    )
                    .await,
                    Ok(true),
                );
            }
            reason.push_str(if settled {
                "; retry Stop to confirm the native close"
            } else {
                "; retry Stop after the adapter proves the earlier close has settled"
            });
        }
        if (parked && alive) || timed_out {
            let cancel = self
                .shared
                .turns
                .lock()
                .last_cancel
                .as_ref()
                .map(|ticket| ticket.published.clone());
            if let Some(mut published) = cancel {
                let _ = tokio::time::timeout_at(deadline, published.wait_for(|done| *done)).await;
            }
        }
        if close_confirmed {
            self.shared.conn.prompts.close_route(
                &self.shared.acp_id.0,
                self.shared.route_token.load(Ordering::Acquire),
            );
        }
        if let Some(reason) = &error {
            self.shared.fail_claim(reason.clone());
        }
        if let Some(settlement) = exit_settlement.as_mut() {
            if native_close && !close_dispatched {
                let _ = settlement.commit(Instant::now() + STORE_TIMEOUT).await;
                attempt.take();
            } else {
                settlement.disarm();
            }
        }
        if native_close
            && (close_confirmed || close_dispatched && settled)
            && let (Some(journal), Some((key, id))) = (&self.shared.journal, &attempt)
        {
            journal.journal.remember_closed(key, *id);
        }
        if timed_out && emit && !close_confirmed {
            self.shared.release_wire();
            let until = self.shared.conn.control_deadline(end);
            let reap = self.shared.conn.prompts.wait_for_exit();
            let _ = tokio::time::timeout_at(until, reap).await;
        }
        let commit_by = Instant::now().min(end) + STORE_TIMEOUT;
        let committed = attempt.map(|(key, attempt)| {
            let (committed, received) = oneshot::channel();
            let outcome = error.as_ref().map_or(Ok(()), |reason| {
                Err(AcpFailure {
                    reason: reason.clone(),
                    settled,
                })
            });
            *self.shared.acp_exit.lock() = Some(AcpExit {
                key: key.clone(),
                attempt,
                outcome,
                commit_before: commit_by.into_std(),
                committed,
            });
            (received, key, attempt)
        });
        if parked {
            self.shared.release_wire();
        }
        let mut event = self.shared.conn.prompts.exit_event(close_confirmed, error);
        // A stalled session ends below, when its process is gone.
        emit &= !stalled;
        if emit {
            let event = event.clone();
            emit = if timed_out && matches!(event, HarnessEvent::Exited { .. }) {
                let conn = &self.shared.conn;
                let mut sent = false;
                let send = self.sink.send_durable_with(|| {
                    let cutoff = conn.control_deadline(commit_by);
                    sent = Instant::now() < cutoff;
                    sent.then_some(event)
                });
                let _ = tokio::time::timeout_at(conn.control_deadline(commit_by), send).await;
                sent
            } else if Instant::now() >= deadline {
                self.sink.try_send(event)
            } else {
                matches!(
                    tokio::time::timeout_at(deadline, self.sink.send(event)).await,
                    Ok(Ok(()))
                )
            };
            if emit {
                self.sink.end(None);
            }
        }
        if let Some((committed, key, attempt)) = committed {
            let ack_by = if timed_out {
                commit_by
            } else {
                Instant::now() + STORE_TIMEOUT
            };
            let confirmed = emit
                && matches!(
                    tokio::time::timeout_at(ack_by, committed).await,
                    Ok(Ok(true))
                );
            if let Some(journal) = &self.shared.journal {
                if confirmed {
                    journal.journal.forget_outcome(attempt);
                } else {
                    // A late reader then writes its row without this closed attempt.
                    self.shared.acp_exit.lock().take();
                    let failure = AcpFailure {
                        reason: "ACP exit publication was not confirmed".into(),
                        settled: settled || close_confirmed,
                    };
                    let _ = tokio::time::timeout(
                        STORE_TIMEOUT,
                        journal.journal.fail_exit(&key, attempt, failure),
                    )
                    .await;
                }
            }
        }
        if !release_before_drain {
            self.shared.release();
        }
        // No reply proves the end of a stalled turn; the exit of its own process does.
        if stalled && self.shared.conn.key.dedicated {
            let until = Instant::now() + STORE_TIMEOUT + reply_limit;
            let exited = self.shared.conn.prompts.wait_for_exit();
            let until = self.shared.conn.control_deadline(until);
            if tokio::time::timeout_at(until, exited).await.is_ok() {
                // No error: a close that waits for this end did not fail.
                event = HarnessEvent::Exited { error: None };
            }
        }
        // For a late reader, if the line had no room until now.
        if !silent {
            self.sink.end(Some(event));
        }
        for waiter in waiters {
            let _ = waiter.send(());
        }
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn effect_of(kind: PermissionOptionKind) -> DecisionEffect {
    match kind {
        PermissionOptionKind::AllowOnce => DecisionEffect::AllowOnce,
        PermissionOptionKind::AllowAlways => DecisionEffect::AllowAlways,
        PermissionOptionKind::RejectAlways => DecisionEffect::DenyAlways,
        // `reject_once` and any kind a future schema adds: the safe reading
        // of an unknown option is a one-time denial.
        _ => DecisionEffect::DenyOnce,
    }
}

#[cfg(test)]
mod teardown_tests;

#[cfg(test)]
pub(crate) use teardown_tests::attach_in_mode as attach_for_test;

#[cfg(test)]
impl AcpSession {
    pub(crate) async fn stall_route_for_test(&self, overflow: bool) {
        let router = &self.shared.conn.router;
        let id = self.shared.acp_id.0.as_ref();
        if overflow {
            router.overflowed_updates(id, self.shared.route_token.load(Ordering::Acquire));
        } else {
            let _slots: Vec<_> = (0..self.tx.max_capacity())
                .map(|_| self.tx.try_reserve().unwrap())
                .collect();
            router.route_update(id, serde_json::Value::Null).await;
        }
    }
}

#[cfg(test)]
mod permission_tests;

#[cfg(test)]
mod tests {
    use super::*;

    async fn scripted_prompt_replies(
        replies: Vec<(u64, PromptResult)>,
    ) -> (ItemId, Vec<HarnessEvent>) {
        use agent_client_protocol::{Channel, Client};

        let (client, _peer) = Channel::duplex();
        let test = Client.v1().connect_with(client, async move |cx| {
            let conn = Connection::in_memory(Duration::from_secs(1));
            let (session, mut events) = teardown_tests::attach_in_mode(cx, conn, false, PermissionMode::Ask);
            let (turn, first_sequence) = {
                let mut turns = session.shared.turns.lock();
                let first_sequence = turns.begin(false);
                let active = turns.active.as_mut().unwrap();
                active.outstanding = u64::try_from(replies.len()).unwrap();
                (active.id, first_sequence)
            };
            let echo = ItemId::new();
            session.tx.send(Inbound::Cmd(Cmd::StartTurn {
                turn, content: (Some(echo), Vec::new()), echo: String::new(),
                attribution: (None, None), model_notice: None,
            })).await.unwrap();
            for (offset, result) in replies {
                session.tx.send(Inbound::PromptDone {
                    origin_route: session.shared.route_token.load(Ordering::Acquire),
                    first_sequence, sequence: first_sequence + offset, result, settlement: None,
                }).await.unwrap();
            }
            session.tx.send(Inbound::ReplayTruncated(1)).await.unwrap();
            let mut observed = Vec::new();
            while let Some(event) = events.recv().await {
                if matches!(&event, HarnessEvent::Event(EventKind::ItemUpserted { item })
                    if matches!(&item.body, ItemBody::Notice(notice) if notice.code == "acp_replay_truncated"))
                {
                    return Ok((echo, observed));
                }
                observed.push(event);
            }
            panic!("the actor did not reach the replay marker");
        });
        tokio::time::timeout(Duration::from_secs(5), test)
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn cancelled_prompt_reports_uncertain_input_and_ends_interrupted() {
        let (echo, events) = scripted_prompt_replies(vec![(
            0,
            Ok(acp::PromptResponse::new(acp::StopReason::Cancelled)),
        )])
        .await;
        let receipt = events.iter().position(|event| {
            matches!(event, HarnessEvent::InputDeliveryUnknown { echo: actual, cancelled: true } if *actual == echo)
        }).unwrap();
        let end = events
            .iter()
            .position(|event| {
                matches!(
                    event,
                    HarnessEvent::Event(EventKind::TurnEnded {
                        outcome: TurnOutcome::Interrupted,
                        ..
                    })
                )
            })
            .unwrap();
        assert!(receipt < end);
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, HarnessEvent::InputSettled { .. }))
        );
    }

    #[tokio::test]
    async fn out_of_order_prompt_replies_use_the_latest_sequence_for_transport_loss() {
        use agent_client_protocol::{Channel, Client};
        use futures::StreamExt as _;

        let (client, mut peer) = Channel::duplex();
        let expect_loss = Client.v1().connect_with(client, async move |cx| {
            let prompt =
                cx.send_request(PromptRequest::new(acp::SessionId::new("loss"), Vec::new()));
            let (result, ()) = tokio::join!(prompt.block_task(), async move {
                peer.rx.next().await.unwrap();
                drop(peer);
            });
            Ok(result.unwrap_err())
        });
        let lost = Err(tokio::time::timeout(Duration::from_secs(5), expect_loss)
            .await
            .unwrap()
            .unwrap());
        assert!(prompt_transport_lost(&lost));

        for latest_lost in [false, true] {
            let success = Ok(acp::PromptResponse::new(acp::StopReason::EndTurn));
            let (latest, earlier) = if latest_lost {
                (lost.clone(), success)
            } else {
                (success, lost.clone())
            };
            let (echo, events) = scripted_prompt_replies(vec![(1, latest), (0, earlier)]).await;
            let receipts: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    HarnessEvent::InputSettled { echo: actual, item } if *actual == echo => {
                        Some(*item)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(receipts, latest_lost.then_some(Some(echo)).as_slice());
            assert_eq!(events.iter().filter(|event| {
                matches!(event, HarnessEvent::InputDeliveryUnknown { echo: actual, cancelled: false } if *actual == echo)
            }).count(), usize::from(!latest_lost));
            let ends: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) => Some(outcome),
                    _ => None,
                })
                .collect();
            assert_eq!(
                ends,
                (!latest_lost).then_some(&TurnOutcome::Completed).as_slice()
            );
        }
    }

    #[tokio::test]
    async fn gate230_closed_command_queue_proves_no_turn_submitted() {
        let (sender, mailbox) = mpsc::channel(1);
        drop(mailbox);
        let error = reserve_dispatch(&sender).await.unwrap_err();
        assert!(
            matches!(&error, HarnessError::NotDispatched(cause) if matches!(**cause, HarnessError::Closed)),
            "{error:?}"
        );
    }

    #[test]
    fn approval_cards_do_not_count_a_failed_allow_reply() {
        let mut normalizer = Normalizer::default();
        let mut events = Output::default();
        normalizer.begin_turn(TurnId::new(), String::new());
        let tool = normalizer.permission_requested(
            acp::ToolCallUpdate::new("card-tool", acp::ToolCallUpdateFields::new()),
            None,
            &mut events,
        );
        let resolution = ApprovalResolution::permission(
            RequestId::new(),
            Decision::Selected {
                option: "allow-once".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
            tool.approval,
            true,
            &Err(HarnessError::Closed),
        );
        assert_eq!(resolution.decision, Decision::Cancelled);
        normalizer.permission_resolved(
            &resolution.tool.expect("permission tool"),
            resolution.allowed,
            &mut events,
        );
        assert!(
            matches!(events.raw.last(), Some(HarnessEvent::Event(EventKind::ItemUpserted { item }) | HarnessEvent::ToolWithApprovalDisplay { item, .. }) if matches!(&item.body, ItemBody::ToolCall(call) if call.status == fleet_core::event::ToolStatus::Denied))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn model_guard_settles_a_late_reply_before_the_resume_exchange() {
        let fence = crate::connection::SettingsFence::default();
        let native = "synthetic-session";
        let running = Mutex::new("initial");
        let (done, waiter) = oneshot::channel();
        fence.enter(native);
        drop(waiter);

        let resume = restore_exchange(Some(&fence), native, async {
            *running.lock() = "resume-default";
            Ok(())
        });
        tokio::pin!(resume);
        let first_poll = futures::poll!(resume.as_mut());
        *running.lock() = "late-selection";
        assert!(done.send("late-selection").is_err());
        fence.leave(native);

        match first_poll {
            std::task::Poll::Pending => resume.await.unwrap(),
            std::task::Poll::Ready(result) => result.unwrap(),
        }
        assert_eq!(*running.lock(), "resume-default");
    }

    #[tokio::test(start_paused = true)]
    async fn model_guard_does_not_send_resume_for_an_unanswered_selection() {
        let fence = crate::connection::SettingsFence::default();
        let native = "synthetic-session";
        fence.enter(native);
        let mut dispatched = false;
        let resumed = restore_exchange(Some(&fence), native, async {
            dispatched = true;
            Ok(())
        })
        .await;
        assert!(matches!(resumed, Err(HarnessError::Timeout(_))));
        assert!(!dispatched);
        assert!(fence.unanswered(native));
    }

    /// Rule (b): a failed or stale mode completion answers its waiter in
    /// the same step, under the turn lock (the caller holds it), so a
    /// timeout decided under that lock gets the real answer, never `Closed`.
    #[test]
    fn a_failed_or_stale_mode_completion_answers_its_waiter_in_the_same_step() {
        let mut turns = TurnState {
            automatic: true,
            ..TurnState::default()
        };
        let older = turns.send_mode_edit(None);
        let newer = turns.send_mode_edit(None);
        let (reply, mut waiter) = oneshot::channel();
        let settled = turns.settle_mode_edit(older, false, Ok(()), Some(reply));
        assert_eq!(settled, ModeSettled::Stale);
        assert!(matches!(
            waiter.try_recv(),
            Ok(Err(HarnessError::Protocol(_)))
        ));
        let (reply, mut waiter) = oneshot::channel();
        let settled = turns.settle_mode_edit(
            newer,
            false,
            Err(HarnessError::Protocol("refused".to_owned())),
            Some(reply),
        );
        assert!(matches!(settled, ModeSettled::Failed(_)));
        assert!(matches!(waiter.try_recv(), Ok(Err(HarnessError::Protocol(m))) if m == "refused"));
        assert!(turns.mode_edits.is_empty());
        assert!(!turns.automatic);
    }

    #[tokio::test]
    async fn light_gate_pattern_validation_runs_on_a_worker() {
        let caller = std::thread::current().id();
        assert_ne!(
            run_form_validation(true, || false, || std::thread::current().id())
                .await
                .unwrap(),
            caller,
        );
        assert_eq!(
            run_form_validation(false, || false, || std::thread::current().id()).await,
            Some(caller),
        );
    }

    #[tokio::test]
    async fn light_gate_close_during_validation_suppresses_its_error() {
        let closing = Arc::new(AtomicBool::new(false));
        let close_during_validation = Arc::clone(&closing);
        let result = run_form_validation(
            true,
            || closing.load(Ordering::Acquire),
            move || {
                close_during_validation.store(true, Ordering::Release);
                Err::<(), _>(FormError::InvalidPattern)
            },
        )
        .await;
        assert!(closing.load(Ordering::Acquire));
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn light_gate_unread_notices_hold_form_slots() {
        use agent_client_protocol::{Channel, Client, RawJsonRpcMessage, TransportFrame};
        use futures::StreamExt as _;
        use serde_json::json;

        use crate::router::{FormIngress, Router};

        let router = Arc::new(Router::new(Duration::from_secs(1)));
        let (tx, mut inbox) = mpsc::channel(1);
        router
            .register("session", tx, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let (client, mut agent) = Channel::duplex();
        let (ingress, mut work) = FormIngress::channel(router, None);
        let connection =
            Client
                .v1()
                .name("test")
                .with_handler(ingress)
                .connect_with(client, async move |cx| {
                    tokio::select! {
                        () = cx.incoming_closed() => {},
                        _ = Router::run_forms(&mut work, true) => panic!("form worker stopped"),
                    }
                    Ok(())
                });

        let (notices, mut notices_rx) = form_cancel_channel();
        let exchange = async move {
            let forms = OpenRequests::default();
            let send = |wire: &str| {
                let message: RawJsonRpcMessage = serde_json::from_str(wire).unwrap();
                agent
                    .tx
                    .unbounded_send(TransportFrame::Single(message))
                    .unwrap();
            };
            let submit = |id| {
                let line = json!({
                    "jsonrpc":"2.0","id":id,"method":"elicitation/create",
                    "params":{"sessionId":"session","message":"Question","mode":"form",
                    "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}
                });
                send(&line.to_string());
            };
            let admit = |inbound| {
                let Inbound::Form(form, responder) = inbound else {
                    panic!("expected a routed form");
                };
                let Ok((_, answers)) = FormAnswers::from_schema(&form.schema, &form.message) else {
                    panic!("expected a valid form schema");
                };
                let request = RequestId::new();
                let admitted = PendingForm::admit(
                    &forms,
                    &notices,
                    request,
                    responder,
                    answers,
                    form.charge,
                    None,
                );
                admitted.then_some(request)
            };

            submit(70);
            let cancelled = admit(inbox.recv().await.unwrap()).unwrap();
            for id in 71..78 {
                submit(id);
                assert!(admit(inbox.recv().await.unwrap()).is_some());
            }
            send(r#"{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":70}}"#);
            let Some(TransportFrame::Single(response)) = agent.rx.next().await else {
                panic!("expected cancellation response");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["id"], 70);
            assert_eq!(response["result"]["action"], "cancel");
            assert!(!forms.lock().forms.contains_key(&cancelled));
            assert_eq!(notices_rx.len(), 1);

            submit(78);
            assert!(
                admit(inbox.recv().await.unwrap()).is_none(),
                "an unread cancellation still owns the slot"
            );
            let Some(TransportFrame::Single(response)) = agent.rx.next().await else {
                panic!("expected the excess form to be cancelled");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["id"], 78);
            assert_eq!(response["result"]["action"], "cancel");
            assert_eq!(notices_rx.try_recv().unwrap(), cancelled);
            submit(79);
            assert!(admit(inbox.recv().await.unwrap()).is_some());

            forms.lock().forms.clear();
            for _ in 0..MAX_OPEN_FORMS {
                assert!(agent.rx.next().await.is_some());
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(connection, exchange)
        })
        .await
        .expect("in-memory form exchange did not settle");
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn claimed_approval_waits_past_deadline_for_the_sent_decision() {
        let (answer, outcome) = ApprovalAnswer::channel();
        let delay = Duration::from_secs(1);
        let mut wait = std::pin::pin!(outcome.until(Instant::now() + delay));
        assert!(futures::poll!(&mut wait).is_pending());
        let commit = answer.claim().expect("actor claimed the answer");

        tokio::time::advance(delay).await;
        assert!(
            futures::poll!(&mut wait).is_pending(),
            "a claimed answer cannot time out"
        );
        let allowed = Decision::Selected {
            option: "allow".into(),
            effect: DecisionEffect::AllowOnce,
            message: None,
        };
        commit
            .send(Ok(allowed.clone()))
            .expect("caller still waits");
        assert_eq!(wait.await.unwrap(), allowed);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_approval_cannot_be_claimed() {
        let (answer, outcome) = ApprovalAnswer::channel();
        let result = outcome.until(Instant::now() + Duration::from_secs(1)).await;
        assert!(matches!(result, Err(HarnessError::Timeout(_))));
        assert!(
            answer.claim().is_none(),
            "an abandoned answer cannot commit"
        );
    }

    fn ids(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_owned()).collect()
    }

    fn select(
        id: &str,
        category: SessionConfigOptionCategory,
        current: &str,
        choices: &[(&str, &str)],
    ) -> SessionConfigOption {
        SessionConfigOption::select(
            id.to_owned(),
            id.to_owned(),
            current.to_owned(),
            choices
                .iter()
                .map(|(value, name)| {
                    acp::SessionConfigSelectOption::new((*value).to_owned(), (*name).to_owned())
                })
                .collect::<Vec<_>>(),
        )
        .category(category)
    }

    fn agent_options() -> Vec<SessionConfigOption> {
        vec![
            select(
                "model",
                SessionConfigOptionCategory::Model,
                "fast",
                &[("fast", "Fast"), ("smart", "Smart")],
            ),
            select(
                "effort",
                SessionConfigOptionCategory::ThoughtLevel,
                "low",
                &[("low", "Low"), ("high", "High")],
            ),
        ]
    }

    #[test]
    fn acp_select_extra_first() {
        use SessionConfigOptionCategory::Model;
        let mut options = agent_options();
        options.insert(0, select("other", Model, "smart", &[("smart", "Smart")]));
        assert_eq!(current_of(&options, Named::Model), Some("smart"));
        assert_eq!(find_model(&options, "smart").unwrap().config_id, "other");
        let extra = serde_json::json!({"id":"other", "value":"smart"});
        isolate(&mut options, &serde_json::from_value(extra).unwrap());
        assert_eq!(find_model(&options, "smart").unwrap().config_id, "model");
        options[0] = select("compaction_model", Model, "tiny", &[("tiny", "Tiny")]);
        options[1] = select("chat_model", Model, "fast", &[("fast", "Fast")]);
        let choice = find_model(&options, "fast");
        assert!(choice.is_some_and(|model| model.config_id == "chat_model"));
    }

    #[test]
    fn live_select_choice_limit() {
        use SessionConfigOptionCategory::Model;

        let ids: Vec<_> = (0..1025).map(|index| index.to_string()).collect();
        let choices: Vec<_> = ids.iter().map(|id| (id.as_str(), "Choice")).collect();
        let offers = |count: usize| {
            let option = select("extra", Model, "0", &choices[..count]);
            advertised_selects(&[option], true)
        };
        assert_eq!(offers(1024)[0].values.len(), 1024);
        assert_eq!(offers(1025), Vec::new());
    }

    #[test]
    fn advertised_selects_keep_only_model_and_thought_choices() {
        use SessionConfigOptionCategory::{Model, ThoughtLevel};

        let mut options = agent_options();
        let choices = &[("example", "Example")];
        let mut account = select("account", Model, "example", choices);
        account.category = None;
        options.extend([
            account,
            select("compaction_model", Model, "example", choices),
            select("review_depth", ThoughtLevel, "example", choices),
        ]);
        let catalog = advertised_selects(&options, true);
        let ids: Vec<_> = catalog.iter().map(|option| option.id.as_str()).collect();
        assert_eq!(ids, ["compaction_model", "review_depth"]);
    }

    #[test]
    fn an_agents_selectors_become_the_picker_catalog() {
        let options = agent_options();
        let models = catalog_of(&options, &[]);
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["fast", "smart"]);
        assert_eq!(models[0].name, "Fast");
        // The agent's current model is the default; the effort levels are the
        // agent's, offered with every model.
        assert!(models[0].is_default && !models[1].is_default);
        assert_eq!(models[1].efforts, ["low", "high"]);
        assert!(offers_effort(&options));
        // No selectors, no catalog.
        assert!(catalog_of(&[], &[]).is_empty(), "no options, no catalog");
        assert!(!offers_effort(&options[..1]));
    }

    #[test]
    fn only_a_new_session_shows_the_agents_defaults() {
        let options = agent_options();
        let new = Advertised::of(&options, &[], true);
        assert!(new.defaults_known && new.effort);
        assert!(new.models[0].is_default);
        assert_eq!(new.models[0].default_effort.as_deref(), Some("low"));
        // A loaded session reports what it was restored with: the marks are
        // dropped so that is not taken for the default.
        let loaded = Advertised::of(&options, &[], false);
        assert!(!loaded.defaults_known && loaded.effort);
        assert_eq!(loaded.models.len(), 2);
        assert!(
            loaded
                .models
                .iter()
                .all(|m| !m.is_default && m.default_effort.is_none())
        );
        assert_eq!(loaded.models[1].efforts, ["low", "high"]);
    }

    #[test]
    fn effort_is_found_by_value_or_name_in_the_thought_level_option_only() {
        let options = agent_options();
        let high = find_effort(&options, "HIGH").unwrap();
        assert_eq!(
            (
                high.config_id.as_str(),
                high.value.as_str(),
                high.is_current
            ),
            ("effort", "high", false)
        );
        assert!(find_effort(&options, "low").unwrap().is_current);
        assert!(find_effort(&options, "fast").is_none(), "that is a model");
        assert!(find_model(&options, "high").is_none(), "that is an effort");
    }

    #[test]
    fn modes_map_by_normalized_name() {
        let claude = ids(&["default", "acceptEdits", "plan", "bypassPermissions"]);
        assert_eq!(
            pick_mode(PermissionMode::Ask, &[], &claude).as_deref(),
            Some("default")
        );
        assert_eq!(
            pick_mode(PermissionMode::AcceptEdits, &[], &claude).as_deref(),
            Some("acceptEdits")
        );
        assert_eq!(
            pick_mode(PermissionMode::Plan, &[], &claude).as_deref(),
            Some("plan")
        );
        assert_eq!(
            pick_mode(PermissionMode::FullAccess, &[], &claude).as_deref(),
            Some("bypassPermissions")
        );
        let codex = ids(&["read-only", "workspace-write", "agent", "agent-full-access"]);
        assert_eq!(
            pick_mode(PermissionMode::Plan, &[], &codex).as_deref(),
            Some("read-only")
        );
        assert_eq!(
            pick_mode(PermissionMode::FullAccess, &[], &codex).as_deref(),
            Some("agent-full-access")
        );
        assert_eq!(
            pick_mode(PermissionMode::Ask, &[], &codex).as_deref(),
            Some("agent")
        );
    }

    #[test]
    fn mode_overrides_win_and_must_exist() {
        let modes = ids(&["a", "b"]);
        let over = [(PermissionMode::FullAccess, "b".to_owned())];
        assert_eq!(
            pick_mode(PermissionMode::FullAccess, &over, &modes).as_deref(),
            Some("b")
        );
        let bad = [(PermissionMode::FullAccess, "zzz".to_owned())];
        assert_eq!(pick_mode(PermissionMode::FullAccess, &bad, &modes), None);
        assert_eq!(pick_mode(PermissionMode::Plan, &[], &modes), None);
    }

    fn surface(current: &str, available: &[&str]) -> ModeSurface {
        ModeSurface {
            kind: ModeKind::Modes,
            current: Some(current.to_owned()),
            confirmed: Some(current.to_owned()),
            available: ids(available),
        }
    }

    #[test]
    fn plan_mode_always_reconciles_including_ask() {
        let claude = ["default", "acceptEdits", "plan", "bypassPermissions"];
        let at = |current: &str| surface(current, &claude);
        assert_eq!(
            plan_mode(PermissionMode::Ask, &[], &at("bypassPermissions")),
            ModePlan::Set("default".into())
        );
        assert_eq!(
            plan_mode(PermissionMode::Ask, &[], &at("default")),
            ModePlan::Noop
        );
        assert_eq!(
            plan_mode(PermissionMode::Plan, &[], &at("default")),
            ModePlan::Set("plan".into())
        );
        assert_eq!(
            plan_mode(PermissionMode::Plan, &[], &surface("a", &["a", "b"])),
            ModePlan::Unmapped
        );
        assert_eq!(
            plan_mode(PermissionMode::Plan, &[], &ModeSurface::default()),
            ModePlan::NoSurface
        );
    }

    #[test]
    fn mode_ids_classify_back_to_permission_modes() {
        assert_eq!(
            classify_mode(&[], "acceptEdits"),
            Some(PermissionMode::AcceptEdits)
        );
        assert_eq!(classify_mode(&[], "read-only"), Some(PermissionMode::Plan));
        assert_eq!(
            classify_mode(&[], "agent-full-access"),
            Some(PermissionMode::FullAccess)
        );
        assert_eq!(classify_mode(&[], "architect"), None);
        let over = [(PermissionMode::Plan, "architect".to_owned())];
        assert_eq!(
            classify_mode(&over, "architect"),
            Some(PermissionMode::Plan)
        );
    }

    #[test]
    fn only_full_access_may_go_unenforced() {
        assert!(restricts(PermissionMode::Ask));
        assert!(restricts(PermissionMode::AcceptEdits));
        assert!(restricts(PermissionMode::Plan));
        assert!(!restricts(PermissionMode::FullAccess));
    }

    /// Gate re-check 2 item 5: a late identity failure (or an agent that
    /// takes no additional directories) after the process was chosen for a
    /// folder aborts the open; it never opens without the folder there.
    #[tokio::test(flavor = "current_thread")]
    async fn a_late_folder_failure_aborts_the_open() {
        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        let tmp = tempfile::tempdir().unwrap();
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, ".".into());
        spec.plugin_roots = vec![tmp.path().join("root")];
        let mut agent = crate::agents::AcpAgentConfig::new("agy-like", "/bin/agy");
        agent.agents_dir_plugins = Some(crate::agents::PluginFolders {
            home: tmp.path().to_path_buf(),
            under: "sel".into(),
        });
        let prepared = |id| {
            Some(Ok(crate::plugin_dir::Projected {
                dir: Some((tmp.path().to_path_buf(), id)),
                skipped: Vec::new(),
            }))
        };
        let with_dirs = AgentCaps {
            additional_directories: true,
            ..AgentCaps::default()
        };
        let mut events = Vec::new();
        let changed =
            plugin_injection(&spec, &agent, &with_dirs, &mut events, prepared((0, 0))).await;
        assert!(
            matches!(&changed, Err(HarnessError::Protocol(m)) if m.contains("plugins_failed")),
            "{changed:?}"
        );
        let _ = sent_dirs_blocking(&[(tmp.path().to_path_buf(), (0, 0))]).await;
        let tids: Vec<_> = crate::plugin_dir::SAME_FOLDER_TIDS
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p == tmp.path())
            .map(|(_, t)| *t)
            .collect();
        assert_eq!(tids.len(), 2, "{tids:?}");
        assert!(tids.iter().all(|&t| t != std::thread::current().id()));
        let unsupported = plugin_injection(
            &spec,
            &agent,
            &AgentCaps::default(),
            &mut events,
            prepared((0, 0)),
        )
        .await;
        assert!(unsupported.is_err(), "{unsupported:?}");
        // A failed publish keys no folder: the session opens without plugins.
        let failed = plugin_injection(
            &spec,
            &agent,
            &with_dirs,
            &mut events,
            Some(Err("no".to_owned())),
        )
        .await;
        assert!(matches!(failed, Ok((None, ref dirs)) if dirs.is_empty()));
    }

    /// Every send checks each plugin folder against the identity
    /// fleet built or checked it with; a swapped folder refuses the open.
    #[cfg(unix)]
    #[test]
    fn sent_dirs_refuses_a_swapped_folder() {
        use std::os::unix::fs::MetadataExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("sel-h");
        std::fs::create_dir(&dir).unwrap();
        let meta = std::fs::symlink_metadata(&dir).unwrap();
        let checked = vec![(dir.clone(), (meta.dev(), meta.ino()))];
        assert_eq!(sent_dirs(&checked).unwrap(), vec![dir.clone()]);
        std::fs::rename(&dir, tmp.path().join("moved")).unwrap();
        std::fs::create_dir(&dir).unwrap();
        let error = sent_dirs(&checked).unwrap_err().to_string();
        assert!(error.contains("plugins_failed"), "{error}");
    }

    #[test]
    fn origin_follows_resume_mode_and_agent_capabilities() {
        use fleet_core::SessionId;
        use fleet_core::model::HarnessKind;
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, ".".into());
        let caps = AgentCaps {
            load_session: true,
            ..AgentCaps::default()
        };
        assert!(matches!(origin_of(&spec, &caps), Ok(Origin::New)));
        spec.resume = Some(NativeRef {
            id: Some("s".into()),
            extra: serde_json::Value::Null,
        });
        assert!(matches!(origin_of(&spec, &caps), Ok(Origin::Continue(id)) if id == "s"));
        spec.resume_mode = ResumeMode::Fork { at: None };
        assert!(matches!(
            origin_of(&spec, &caps),
            Err(HarnessError::Unsupported(_))
        ));
        let forking = AgentCaps {
            fork: true,
            ..caps.clone()
        };
        assert!(matches!(origin_of(&spec, &forking), Ok(Origin::Fork(id)) if id == "s"));
        spec.resume_mode = ResumeMode::Fork {
            at: Some("m".into()),
        };
        assert!(matches!(
            origin_of(&spec, &forking),
            Err(HarnessError::Unsupported(_))
        ));
        spec.resume_mode = ResumeMode::Continue;
        assert!(matches!(
            origin_of(&spec, &AgentCaps::default()),
            Err(HarnessError::Unsupported(_))
        ));
    }

    #[test]
    fn permission_option_kinds_map_to_effects() {
        assert_eq!(
            effect_of(PermissionOptionKind::AllowOnce),
            DecisionEffect::AllowOnce
        );
        assert_eq!(
            effect_of(PermissionOptionKind::AllowAlways),
            DecisionEffect::AllowAlways
        );
        assert_eq!(
            effect_of(PermissionOptionKind::RejectOnce),
            DecisionEffect::DenyOnce
        );
        assert_eq!(
            effect_of(PermissionOptionKind::RejectAlways),
            DecisionEffect::DenyAlways
        );
    }

    #[test]
    fn prompt_conversion_keeps_text_and_links_and_skips_images() {
        let input = TurnInput::blocks(vec![
            ContentBlock::Text { text: "hi".into() },
            ContentBlock::resource("file:///a/b.rs"),
            ContentBlock::Image {
                mime: "image/png".into(),
                blob: "sha256:00".into(),
            },
        ]);
        let (blocks, echo, skipped) = to_prompt(&input, &HashMap::new()).unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(echo, "hi");
        assert_eq!(skipped, 1);
    }

    #[tokio::test]
    async fn foreign_attachment_is_not_prepared_for_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("synthetic-foreign.png");
        std::fs::write(&file, b"\x89PNG\r\n\x1a\nsynthetic").unwrap();
        let input = TurnInput::blocks(vec![ContentBlock::attached(
            file.to_str().unwrap(),
            fleet_core::attachment::Attachment {
                name: "synthetic-foreign.png".into(),
                kind: fleet_core::attachment::AttachmentKind::Image,
                mime: "image/png".into(),
                size: 17,
            },
        )]);
        for capable in [false, true] {
            assert!(
                inline_images(fleet_core::SessionId::new(), &input, capable)
                    .await
                    .is_err()
            );
        }
    }

    /// An attached image goes as an `image` block when the agent takes
    /// images, and as a `resource_link` (with the name, type and size) when
    /// it does not; an attached file is always a `resource_link`.
    #[tokio::test]
    async fn attachments_are_image_blocks_or_resource_links_by_capability() {
        use fleet_core::attachment::{Attachment, AttachmentKind};

        let dir = tempfile::tempdir().unwrap();
        let owner = fleet_core::SessionId::new();
        let home = dir.path().canonicalize().unwrap();
        #[cfg(windows)]
        let home = home
            .to_str()
            .and_then(|s| s.strip_prefix(r"\\?\"))
            .map_or_else(|| home.clone(), PathBuf::from);
        let folder = home.join("attachments").join(owner.to_string());
        std::fs::create_dir_all(&folder).unwrap();
        let notes = folder.join("notes.md");
        std::fs::write(&notes, b"synthetic notes").unwrap();
        let notes = notes.to_str().unwrap();
        let png = folder.join("shot.png");
        std::fs::write(&png, [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 9]).unwrap();
        let png = png.to_str().unwrap();
        let mut input = TurnInput::blocks(vec![
            ContentBlock::Text { text: "see".into() },
            ContentBlock::attached(
                png,
                Attachment {
                    name: "Shot.png".into(),
                    kind: AttachmentKind::Image,
                    mime: "image/png".into(),
                    size: 9,
                },
            ),
            ContentBlock::attached(
                notes,
                Attachment {
                    name: "Notes.md".into(),
                    kind: AttachmentKind::File,
                    mime: "text/markdown".into(),
                    size: 120,
                },
            ),
        ]);
        for path in [png, notes] {
            input.meta.add_copy(
                fleet_core::attachment::paths::PreparedAttachment::bind(
                    &home,
                    owner,
                    path.as_ref(),
                    std::fs::File::open(path).unwrap(),
                )
                .unwrap(),
            );
        }
        assert!(
            inline_images(fleet_core::SessionId::new(), &input, true)
                .await
                .is_err()
        );
        let wire = |blocks: Vec<acp::ContentBlock>| serde_json::to_value(blocks).unwrap();
        let file_uri = |path: &str| url::Url::from_file_path(path).unwrap().to_string();
        let note = serde_json::json!({"type": "resource_link", "name": "notes.md",
            "uri": file_uri(notes), "title": "Notes.md",
            "mimeType": "text/markdown", "size": 120});

        let images = inline_images(owner, &input, true).await.unwrap();
        let (blocks, echo, _) = to_prompt(&input, &images).unwrap();
        assert_eq!(echo, "see");
        assert_eq!(
            wire(blocks),
            serde_json::json!([
                {"type": "text", "text": "see"},
                {"type": "image", "data": "iVBORw0KGgoJ", "mimeType": "image/png",
                 "uri": file_uri(png)},
                note,
            ])
        );

        let images = inline_images(owner, &input, false).await.unwrap();
        assert!(images.is_empty());
        std::fs::rename(png, folder.join("original")).unwrap();
        std::fs::write(png, b"synthetic replacement").unwrap();
        for capable in [true, false] {
            assert!(inline_images(owner, &input, capable).await.is_err());
        }
        let (blocks, _, _) = to_prompt(&input, &images).unwrap();
        assert_eq!(
            wire(blocks),
            serde_json::json!([
                {"type": "text", "text": "see"},
                {"type": "resource_link", "name": "shot.png", "uri": file_uri(png),
                 "title": "Shot.png", "mimeType": "image/png", "size": 9},
                note,
            ])
        );
    }

    /// Gate re-check item 6: an ACP agent's error text carries no private
    /// absolute path into session events.
    #[test]
    fn agent_errors_hide_private_paths() {
        for text in ["/mock home/試/private", "mock-credential-試-value"] {
            let prefix = text.split_once('試').unwrap().0;
            let message = format!("{}{text}", " ".repeat(4095 - prefix.len()));
            let error = agent_client_protocol::Error::new(-32000, message);
            let mapped = map_rpc_error(&error, "session/prompt", &AgentCaps::default()).to_string();
            assert!(mapped.contains("message too long") && !mapped.contains(prefix));
        }
        let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
            return;
        };
        let error = agent_client_protocol::Error::new(-32000, format!("no {home}/repo/f"));
        let mapped = map_rpc_error(&error, "session/prompt", &AgentCaps::default()).to_string();
        assert!(!mapped.contains(&home), "{mapped}");
        assert!(mapped.contains("~/repo/f"), "{mapped}");
    }
}
