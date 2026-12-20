//! Per-connection routing of agent-initiated traffic to session actors.
//!
//! One dispatch loop serves every session multiplexed on a connection, so the
//! handlers registered with the SDK only *enqueue* here: they look up the
//! session's bounded inbox and push. A form never waits for a full inbox.
//! Other traffic can wait for a slot, which is
//! deliberate (short-lived) backpressure, **bounded by a stall timeout**: a
//! route whose inbox stays full that long belongs to a stuck consumer, so it
//! is dropped, its [`StallAction`] runs (the session fails, and a server-side
//! cancel/close goes out fire-and-forget), and the dispatch loop moves on.
//! One stuck session can therefore delay the other sessions on the connection
//! by at most the stall timeout, once, never indefinitely.
//!
//! `session/update` notifications can arrive before the `session/new`
//! response that names their session has been processed. While at least one
//! `session/new` is in flight, updates for unknown sessions are *staged*
//! (bounded: [`STAGE_MAX_UPDATES`] updates / [`STAGE_MAX_BYTES`] bytes) and
//! handed to the session's actor at registration. With none in flight, an
//! unknown session id is a stray (a closed session, a buggy agent): drop and
//! log.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    CreateElicitationResponse, ElicitationAction, RequestPermissionOutcome,
    RequestPermissionRequest, RequestPermissionResponse, SessionId, ToolCallId, ToolCallStatus,
};
use agent_client_protocol::{
    Agent, ConnectionTo, Dispatch, HandleDispatchFrom, Handled, JsonRpcNotification, RawJsonRpcId,
    RequestCancellation, Responder,
};
#[cfg(test)]
use agent_client_protocol::{JsonRpcRequest, v1::Responder as V1Responder};
use compact_str::CompactString;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::connection::{WireClaims, WirePermissionReply};
use crate::guard::PromptSettlement;
use crate::pool::NativeClaim;
use crate::question_form::{FormError, incoming_validator_bytes};
use crate::session::{Cmd, MAX_OPEN_FORMS, PromptResult};
use crate::translate::MAX_LABEL_BYTES;

/// Most staged updates across the connection.
pub(crate) const STAGE_MAX_UPDATES: usize = 1024;
/// Most staged bytes across the connection.
pub(crate) const STAGE_MAX_BYTES: usize = 16 * 1024 * 1024;
const NEW_GUARD_TIMEOUT: Duration = Duration::from_secs(20);
/// Capacity of a session's inbox.
pub(crate) const SESSION_INBOX: usize = 256;
pub(crate) const MAX_BOUND_IDS: usize = 1024;
pub(crate) const MAX_BOUND_ID_BYTES: usize = 1024 * 1024;

/// Most options one permission request may offer; ACP agents offer two to
/// four. More is refused as `cancelled`, so an approval always fits a frame.
const MAX_PERMISSION_OPTIONS: usize = 16;
const REOPEN_AFTER_PERMISSION_OWNERS: usize = 4096;
const MAX_PERMISSION_OWNERS: usize = 2 * REOPEN_AFTER_PERMISSION_OWNERS;
const MAX_WAITING_REFUSAL_REPLIES: usize = 16;

/// Runs when a route is dropped because its inbox stayed full past the stall
/// timeout. Must not block (it runs inside the dispatch loop).
pub(crate) type StallAction = Arc<dyn Fn(u64) + Send + Sync>;
type LossAction = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug)]
pub(crate) struct RouteTaken;

/// A successful registration.
pub(crate) struct Registration {
    /// Identifies this registration; [`Router::unregister`] only removes the
    /// route it belongs to.
    pub(crate) token: u64,
    /// Permission requests the router answered itself (over the byte budget
    /// or undeliverable); the session's actor reports them as a notice.
    pub(crate) refused: Arc<Refused>,
    /// The route's counts of requests the client holds outside the
    /// session's store: permission requests queued, and forms queued, in
    /// validation or open (their byte charges).
    pub(crate) held: HeldRequests,
}

/// See [`Registration::held`].
#[derive(Clone, Default)]
pub(crate) struct HeldRequests {
    queued_permission_bytes: Arc<AtomicUsize>,
    forms: Arc<Mutex<HeldForms>>,
}

impl HeldRequests {
    #[cfg(test)]
    pub(crate) fn trace_queued_permission_bytes(&self) -> usize {
        self.queued_permission_bytes.load(Ordering::SeqCst)
    }

    pub(crate) fn permission_queued(&self) -> bool {
        self.queued_permission_bytes.load(Ordering::SeqCst) > 0
    }

    pub(crate) fn form_queued(&self) -> bool {
        self.forms
            .lock()
            .replies
            .iter()
            .any(|form| form.strong_count() > 0)
    }

    pub(crate) fn stop_forms(&self) -> bool {
        let mut forms = self.forms.lock();
        forms.stopped = true;
        let mut cancelled = false;
        for reply in forms.replies.drain(..).filter_map(|reply| reply.upgrade()) {
            cancelled |= cancel_form(&reply);
        }
        cancelled
    }

    pub(crate) fn resume_forms(&self) {
        self.forms.lock().stopped = false;
    }
}

#[derive(Default)]
struct HeldForms {
    stopped: bool,
    replies: Vec<Weak<FormResponseSlot>>,
}

impl HeldForms {
    fn track(&mut self, reply: &FormReply) {
        if self.stopped {
            cancel_form(&reply.responder);
        } else {
            self.replies.retain(|reply| reply.strong_count() != 0);
            self.replies.push(Arc::downgrade(&reply.responder));
        }
    }
}

/// The count of permission requests the router refused for one session,
/// and the wake-up that has its actor report them.
#[derive(Default)]
pub(crate) struct Refused {
    track_permission_owners: bool,
    state: Mutex<Refusals>,
    pub(crate) wake: tokio::sync::Notify,
}

#[derive(Default)]
struct Refusals {
    notices: RefusalNotices,
    open: RefusalBatch,
    before_prompt_done: VecDeque<RefusalBatch>,
    prompt_generation: Option<u64>,
    permission_owners: HashMap<CompactString, PermissionOwner>,
    watches: Vec<(Option<u64>, Weak<RefusalWatch>)>,
    candidate: Option<AutomaticCandidate>,
    #[cfg(test)]
    waiting: Vec<RefusalReply>,
}

struct PermissionOwner {
    generation: Option<u64>,
    requested: bool,
}

type HeldRefusal = (
    WirePermissionReply,
    Result<RequestPermissionResponse, agent_client_protocol::Error>,
);

struct AutomaticCandidate {
    watch: Weak<RefusalWatch>,
    held: Vec<HeldRefusal>,
    expiry: Option<tokio::task::AbortHandle>,
}

impl AutomaticCandidate {
    fn publish(self, incoming: Option<HeldRefusal>) {
        if let Some(expiry) = self.expiry {
            expiry.abort();
        }
        WirePermissionReply::publish_batch(self.held.into_iter().chain(incoming));
    }
}

impl Refusals {
    fn note_tool(&mut self, tool: &str, request: bool) -> Option<u64> {
        if tool.len() > MAX_LABEL_BYTES {
            return None;
        }
        let generation = self.prompt_generation;
        if let Some(owner) = self.permission_owners.get_mut(tool) {
            if request
                && !std::mem::replace(&mut owner.requested, true)
                && owner.generation == generation
            {
                return generation;
            }
        } else if self.permission_owners.len() < MAX_PERMISSION_OWNERS {
            self.permission_owners.insert(
                CompactString::from(tool),
                PermissionOwner {
                    generation,
                    requested: request,
                },
            );
            if request {
                return generation;
            }
        }
        None
    }

    fn first(&mut self) -> &mut RefusalBatch {
        self.before_prompt_done
            .front_mut()
            .unwrap_or(&mut self.open)
    }

    fn finish_candidate(&mut self, watch: &Weak<RefusalWatch>) {
        if let Some(candidate) = self
            .candidate
            .take_if(|candidate| candidate.watch.ptr_eq(watch))
        {
            candidate.publish(None);
        }
    }
}

pub(crate) struct RefusalBoundary<'route>(&'route Refused);

impl Drop for RefusalBoundary<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        if let Some(mut previous) = state.before_prompt_done.pop_front() {
            let next = state.first();
            if !previous.deferred.is_empty() || previous.without_details != 0 {
                let later = std::mem::take(next);
                for refusal in later.deferred {
                    previous.defer(refusal);
                }
                previous.without_details = previous
                    .without_details
                    .saturating_add(later.without_details);
                *next = previous;
            }
            if !next.deferred.is_empty() || next.without_details != 0 {
                self.0.wake.notify_one();
            }
        }
    }
}

pub(crate) struct PermissionRefusal {
    pub(crate) tool: Option<ToolCallId>,
    pub(crate) status: Option<ToolCallStatus>,
    pub(crate) first_generation: Option<u64>,
}

pub(crate) struct RefusalWatch {
    tool: ToolCallId,
    refused: Mutex<bool>,
    pub(crate) terminal: Mutex<bool>,
    owner: Arc<Refused>,
    fleet: bool,
}

pub(crate) struct AutomaticAdmission<'watch>(&'watch Arc<RefusalWatch>);

impl Drop for AutomaticAdmission<'_> {
    fn drop(&mut self) {
        if self.0.fleet {
            self.0
                .owner
                .state
                .lock()
                .finish_candidate(&Arc::downgrade(self.0));
        }
    }
}

impl RefusalWatch {
    pub(crate) fn prepare(self: &Arc<Self>) -> AutomaticAdmission<'_> {
        if self.fleet {
            let mut state = self.owner.state.lock();
            if let Some(previous) = state.candidate.replace(AutomaticCandidate {
                watch: Arc::downgrade(self),
                held: Vec::new(),
                expiry: None,
            }) {
                previous.publish(None);
            }
        }
        AutomaticAdmission(self)
    }

    pub(crate) fn enqueue<T>(
        self: &Arc<Self>,
        #[cfg(test)] replies: &mut Vec<RefusalReply>,
        write: impl FnOnce() -> T,
    ) -> Option<T> {
        #[cfg(test)]
        if !self.fleet {
            let gate = self.refused.try_lock()?;
            let result = (!*gate).then(write);
            let mut state = self.owner.state.lock();
            drop(gate);
            *replies = std::mem::take(&mut state.waiting);
            return result;
        }
        let mut state = self.owner.state.lock();
        let watch = Arc::downgrade(self);
        let armed = state
            .candidate
            .as_ref()
            .is_some_and(|candidate| candidate.watch.ptr_eq(&watch));
        let result = (armed && !*self.refused.lock()).then(write);
        state.finish_candidate(&watch);
        result
    }
}

pub(crate) struct RefusalReply {
    responder: PermissionResponder,
    outcome: Result<RequestPermissionResponse, agent_client_protocol::Error>,
}

impl RefusalReply {
    pub(crate) fn send(self) {
        let _ = self.responder.respond_with_result(self.outcome);
    }
}

#[derive(Default)]
pub(crate) struct RefusalNotices {
    pub(crate) other: u64,
    pub(crate) too_large: u64,
    pub(crate) handoff_full: u64,
    pub(crate) interrupted: bool,
}

#[derive(Default)]
pub(crate) struct RefusalBatch {
    pub(crate) deferred: Vec<PermissionRefusal>,
    pub(crate) without_details: usize,
}

impl RefusalBatch {
    fn defer(&mut self, refusal: PermissionRefusal) {
        if self.deferred.len() < SESSION_INBOX {
            self.deferred.push(refusal);
        } else {
            self.without_details = self.without_details.saturating_add(1);
        }
    }
}

impl Refused {
    fn note_terminal(&self, call: &Value) {
        if !self.track_permission_owners {
            return;
        }
        let Some(tool) = call["toolCallId"].as_str() else {
            return;
        };
        if !call
            .get("status")
            .and_then(|status| ToolCallStatus::deserialize(status).ok())
            .is_some_and(|status| crate::translate::map_status(status).is_terminal())
        {
            return;
        }
        let state = self.state.lock();
        for (generation, watch) in &state.watches {
            if *generation == state.prompt_generation
                && let Some(watch) = watch.upgrade()
                && watch.tool.0.as_ref() == tool
            {
                *watch.terminal.lock() = true;
            }
        }
    }

    pub(crate) fn permission_history_needs_reopen(&self) -> bool {
        self.track_permission_owners
            && self.state.lock().permission_owners.len() >= REOPEN_AFTER_PERMISSION_OWNERS
    }

    pub(crate) fn permission_history_overflowed_for(&self, tool: &str) -> bool {
        let state = self.state.lock();
        state.permission_owners.len() == MAX_PERMISSION_OWNERS
            && !state.permission_owners.contains_key(tool)
    }

    #[cfg(test)]
    pub(crate) fn seed_permission_history(&self, count: usize) {
        let mut state = self.state.lock();
        for index in 0..count {
            state.note_tool(&format!("prior-{index}"), false);
        }
    }

    pub(crate) fn with_generation<T>(&self, run: impl FnOnce(&mut Option<u64>) -> T) -> T {
        run(&mut self.state.lock().prompt_generation)
    }

    #[cfg(test)]
    pub(crate) fn start_turn(&self, generation: u64, queue_start: impl FnOnce()) {
        let mut state = self.state.lock();
        state.prompt_generation = Some(generation);
        queue_start();
    }

    fn note(
        self: &Arc<Self>,
        refusal: Option<(&mpsc::Sender<Inbound>, PermissionRefusal)>,
        too_large: bool,
        reply: RefusalReply,
        stall: Duration,
    ) {
        let reply = {
            let mut state = self.state.lock();
            #[cfg(test)]
            let mut wait = false;
            let mut matching = false;
            if let Some((inbox, mut refusal)) = refusal {
                if let Some(tool) = &refusal.tool {
                    if self.track_permission_owners {
                        refusal.first_generation = state.note_tool(tool.0.as_ref(), true);
                    }
                    reply.responder.bind(state.prompt_generation, tool);
                    for watch in state
                        .watches
                        .iter()
                        .filter(|(generation, _)| {
                            !self.track_permission_owners && *generation == state.prompt_generation
                        })
                        .filter_map(|(_, watch)| watch.upgrade())
                    {
                        if watch.tool != *tool {
                            continue;
                        }
                        #[cfg(test)]
                        if !watch.fleet {
                            if let Some(mut refused) = watch.refused.try_lock() {
                                *refused = true;
                            } else {
                                wait = true;
                            }
                            continue;
                        }
                        *watch.refused.lock() = true;
                        matching |= state.candidate.as_ref().is_some_and(|candidate| {
                            candidate.watch.ptr_eq(&Arc::downgrade(&watch))
                        });
                    }
                }
                if let Err(mpsc::error::TrySendError::Full(Inbound::PermissionRefused(refusal))) =
                    inbox.try_send(Inbound::PermissionRefused(refusal))
                {
                    state.open.defer(refusal);
                }
            }
            let count = if too_large {
                &mut state.notices.too_large
            } else {
                &mut state.notices.other
            };
            *count = count.saturating_add(1);
            #[cfg(test)]
            if wait && state.waiting.len() != MAX_WAITING_REFUSAL_REPLIES {
                state.waiting.push(reply);
                self.wake.notify_one();
                return;
            }
            #[cfg(test)]
            let reply = if wait {
                state.notices.handoff_full = state.notices.handoff_full.saturating_add(1);
                RefusalReply {
                    outcome: Ok(RequestPermissionResponse::new(
                        RequestPermissionOutcome::Cancelled,
                    )),
                    ..reply
                }
            } else {
                reply
            };
            if matching {
                self.hold_reply(&mut state, reply, stall)
            } else {
                Some(reply)
            }
        };
        if let Some(reply) = reply {
            reply.send();
        }
        self.wake.notify_one();
    }

    fn hold_reply(
        self: &Arc<Self>,
        state: &mut Refusals,
        reply: RefusalReply,
        stall: Duration,
    ) -> Option<RefusalReply> {
        let Some(candidate) = state.candidate.as_mut() else {
            return Some(reply);
        };
        #[cfg(not(test))]
        let PermissionResponder::Fleet(responder) = reply.responder;
        #[cfg(test)]
        let PermissionResponder::Fleet(responder) = reply.responder else {
            return Some(reply);
        };
        if candidate.held.len() == MAX_WAITING_REFUSAL_REPLIES {
            state.notices.handoff_full = state.notices.handoff_full.saturating_add(1);
            if let Some(candidate) = state.candidate.take() {
                candidate.publish(Some((
                    responder,
                    Ok(RequestPermissionResponse::new(
                        RequestPermissionOutcome::Cancelled,
                    )),
                )));
            }
            return None;
        }
        if !responder.hold() {
            return None;
        }
        candidate.held.push((responder, reply.outcome));
        if candidate.expiry.is_none() {
            let owner = Arc::downgrade(self);
            let watch = candidate.watch.clone();
            let deadline = tokio::time::Instant::now() + stall;
            candidate.expiry = Some(
                tokio::spawn(async move {
                    tokio::time::sleep_until(deadline).await;
                    if let Some(owner) = owner.upgrade() {
                        owner.state.lock().finish_candidate(&watch);
                    }
                })
                .abort_handle(),
            );
        }
        None
    }

    pub(crate) fn defer(&self, refusal: PermissionRefusal) {
        self.state.lock().first().defer(refusal);
    }

    fn send(&self, permit: mpsc::Permit<'_, Inbound>, mut msg: Inbound, route: u64) {
        let _order = match &mut msg {
            Inbound::PromptDone {
                origin_route,
                first_sequence,
                ..
            } if *origin_route == route => {
                let mut state = self.state.lock();
                let preceding = std::mem::take(&mut state.open);
                state.before_prompt_done.push_back(preceding);
                state
                    .watches
                    .retain(|(generation, _)| *generation != Some(*first_sequence));
                Some(state)
            }
            Inbound::Permission(request, responder, _) => {
                let mut state = self.state.lock();
                let generation = state.prompt_generation;
                state.watches.retain(|(_, watch)| watch.strong_count() != 0);
                state
                    .watches
                    .push((generation, Arc::downgrade(&request.watch)));
                if self.track_permission_owners {
                    request.first_generation = state.note_tool(request.watch.tool.0.as_ref(), true);
                } else {
                    responder.bind(generation, &request.watch.tool);
                }
                Some(state)
            }
            Inbound::Update(update)
                if self.track_permission_owners
                    && matches!(
                        update["sessionUpdate"].as_str(),
                        Some("tool_call" | "tool_call_update")
                    )
                    && let Some(tool) = update["toolCallId"].as_str() =>
            {
                let mut state = self.state.lock();
                state.note_tool(tool, false);
                Some(state)
            }
            _ => None,
        };
        permit.send(msg);
    }

    pub(crate) fn processing_prompt_done(&self) -> RefusalBoundary<'_> {
        RefusalBoundary(self)
    }

    /// Report refusals immediately but hand over the details only to a turn.
    pub(crate) fn take(&self, account_in_turn: bool) -> (RefusalNotices, RefusalBatch) {
        let mut state = self.state.lock();
        let notices = std::mem::take(&mut state.notices);
        let batch = if account_in_turn {
            std::mem::take(state.first())
        } else {
            RefusalBatch::default()
        };
        (notices, batch)
    }
}

/// `session/update`, decoded only as far as routing needs. The `update`
/// payload stays a [`serde_json::Value`] so that (a) a variant this crate
/// version does not know cannot make the SDK drop the notification, and
/// (b) the parse happens in the session's own task, off the dispatch loop.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "session/update")]
pub(crate) struct RawSessionUpdate {
    #[serde(rename = "sessionId")]
    pub session_id: String,
    pub update: serde_json::Value,
}

pub(crate) enum PermissionResponder {
    Fleet(WirePermissionReply),
    #[cfg(test)]
    Sdk(V1Responder<RequestPermissionResponse>),
}

impl PermissionResponder {
    fn bind(&self, generation: Option<u64>, tool: &ToolCallId) {
        match self {
            Self::Fleet(reply) => reply.bind(generation, tool),
            #[cfg(test)]
            Self::Sdk(_) => {}
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        match self {
            Self::Fleet(reply) => reply.is_cancelled(),
            #[cfg(test)]
            Self::Sdk(reply) => reply.cancellation().is_cancelled(),
        }
    }

    pub(crate) fn respond_with_result(
        self,
        result: Result<RequestPermissionResponse, agent_client_protocol::Error>,
    ) -> Result<(), agent_client_protocol::Error> {
        match self {
            Self::Fleet(reply) => reply.respond(result),
            #[cfg(test)]
            Self::Sdk(reply) => reply.respond_with_result(result),
        }
    }

    pub(crate) fn respond_with_error(
        self,
        error: agent_client_protocol::Error,
    ) -> Result<(), agent_client_protocol::Error> {
        self.respond_with_result(Err(error))
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "session/request_permission", response = RequestPermissionResponse)]
#[serde(transparent)]
pub(crate) struct RawPermissionRequest(pub Value);

pub(crate) struct PermissionRequest {
    pub(crate) request: RequestPermissionRequest,
    pub(crate) target: Option<String>,
    pub(crate) watch: Arc<RefusalWatch>,
    pub(crate) first_generation: Option<u64>,
}
pub(crate) type FormResponder = Responder<CreateElicitationResponse>;
type FormResponseSlot = Mutex<Option<FormResponder>>;

fn cancel_form(responder: &FormResponseSlot) -> bool {
    responder.lock().take().is_some_and(|responder| {
        responder
            .respond(CreateElicitationResponse::new(ElicitationAction::Cancel))
            .is_ok()
    })
}

/// A form dropped during delivery or teardown must cancel, not emit an SDK error.
pub(crate) struct FormReply {
    responder: Arc<FormResponseSlot>,
    pub(crate) cancellation: RequestCancellation,
}

impl From<FormResponder> for FormReply {
    fn from(responder: FormResponder) -> Self {
        Self {
            cancellation: responder.cancellation(),
            responder: Arc::new(Mutex::new(Some(responder))),
        }
    }
}

impl FormReply {
    pub(crate) fn answered(&self) -> bool {
        self.responder.lock().is_none()
    }

    pub(crate) fn respond(
        self,
        result: Result<CreateElicitationResponse, agent_client_protocol::Error>,
    ) -> Result<(), agent_client_protocol::Error> {
        let mut slot = self.responder.lock();
        slot.take()
            .ok_or_else(agent_client_protocol::Error::internal_error)?
            .respond_with_result(result)
    }
}

impl Drop for FormReply {
    fn drop(&mut self) {
        cancel_form(&self.responder);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireForm {
    mode: String,
    session_id: Option<SessionId>,
    tool_call_id: Option<ToolCallId>,
    message: String,
    requested_schema: Option<serde_json::Value>,
}

#[cfg(test)]
#[derive(Clone, Debug, Deserialize, Serialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "elicitation/create", response = CreateElicitationResponse)]
struct TestFormRequest {}

const MAX_FORM_BYTES_PER_SESSION: usize = 1024 * 1024;
const MAX_FORM_ID_BYTES: usize = 256;
const UNREPLYABLE_REQUEST: &str =
    "the agent sent a request Fleet could not answer (oversized question form ID)";

/// Holds a full session's form burst and lets the session reject the excess form.
const FORM_INGRESS_SLOTS: usize = MAX_OPEN_FORMS + 1;
const FORM_INGRESS_BYTES: usize = 2 * 1024 * 1024;

struct FormJob {
    params: Value,
    responder: FormReply,
    route: Option<Route>,
    id_bytes: usize,
    charge: OwnedSemaphorePermit,
}

pub(crate) struct FatalForm {
    pub(crate) reason: &'static str,
    _responder: Option<FormResponder>,
}

enum FormRejection {
    Reply(&'static str),
    Close(&'static str),
}

/// Takes ownership of the SDK's parsed request. Validation runs in `run_forms`, not in
/// the SDK dispatch loop. The handler checks the ID and charges the retained JSON
/// tree to a connection-wide budget before handing it off. The session byte budget
/// applies before inbox delivery.
/// One blocking job can reclaim rejected input. If it is busy, one last job reclaims
/// the terminal request as the connection closes instead of building a backlog.
pub(crate) struct FormIngress {
    router: Arc<Router>,
    claims: Option<Arc<WireClaims>>,
    jobs: mpsc::Sender<FormJob>,
    fatal: mpsc::Sender<FatalForm>,
    bytes: Arc<Semaphore>,
    reclaim_slot: Arc<Semaphore>,
    #[cfg(test)]
    before_reclaim: Option<Box<dyn FnOnce() + Send>>,
}

pub(crate) struct FormWork {
    jobs: mpsc::Receiver<FormJob>,
    fatal: mpsc::Receiver<FatalForm>,
}

impl FormIngress {
    pub(crate) fn channel(
        router: Arc<Router>,
        claims: Option<Arc<WireClaims>>,
    ) -> (Self, FormWork) {
        let (jobs, receive) = mpsc::channel(FORM_INGRESS_SLOTS);
        let (fatal, oversized) = mpsc::channel(1);
        (
            Self {
                router,
                claims,
                jobs,
                fatal,
                bytes: Arc::new(Semaphore::new(FORM_INGRESS_BYTES)),
                reclaim_slot: Arc::new(Semaphore::new(1)),
                #[cfg(test)]
                before_reclaim: None,
            },
            FormWork {
                jobs: receive,
                fatal: oversized,
            },
        )
    }

    fn charge(&self, params: &Value, id_bytes: usize) -> Option<OwnedSemaphorePermit> {
        let available = self.bytes.available_permits();
        let remaining = available.checked_sub(size_of::<FormJob>() + id_bytes)?;
        let remaining = charge_json(params, remaining)?;
        let bytes = u32::try_from(available - remaining).ok()?;
        Arc::clone(&self.bytes).try_acquire_many_owned(bytes).ok()
    }

    fn reclaim(&mut self, params: Value, closing: bool) {
        let slot = Arc::clone(&self.reclaim_slot).try_acquire_owned().ok();
        if slot.is_none() && !closing {
            return;
        }
        #[cfg(test)]
        let before_reclaim = self.before_reclaim.take();
        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(before_reclaim) = before_reclaim {
                before_reclaim();
            }
            drop(params);
            drop(slot);
        });
    }

    async fn reject(&mut self, params: Value, responder: FormReply, rejection: FormRejection) {
        match rejection {
            FormRejection::Reply(reason) => {
                let _ = responder.respond(Err(agent_client_protocol::Error::new(-32000, reason)));
                self.reclaim(params, false);
            }
            FormRejection::Close(reason) => {
                self.reclaim(params, true);
                let raw = responder.responder.lock().take();
                let _retained = self.fatal.try_send(FatalForm {
                    reason,
                    _responder: raw,
                });
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Charge allocated JSON payload and container footprints without scanning string
/// contents or visiting children of a container that already exceeds the budget.
fn charge_json(value: &Value, remaining: usize) -> Option<usize> {
    match value {
        Value::String(value) => remaining.checked_sub(value.capacity()),
        Value::Array(values) => {
            let remaining =
                remaining.checked_sub(values.capacity().checked_mul(size_of::<Value>())?)?;
            values
                .iter()
                .try_fold(remaining, |remaining, value| charge_json(value, remaining))
        }
        Value::Object(fields) => {
            let entry_bytes = size_of::<(String, Value)>() + 2 * size_of::<usize>();
            let remaining = remaining.checked_sub(fields.len().checked_mul(entry_bytes)?)?;
            fields
                .iter()
                .try_fold(remaining, |remaining, (key, value)| {
                    charge_json(value, remaining.checked_sub(key.capacity())?)
                })
        }
        _ => Some(remaining),
    }
}

impl HandleDispatchFrom<Agent> for FormIngress {
    fn describe_chain(&self) -> impl std::fmt::Debug {
        "Fleet form ingress"
    }

    async fn handle_dispatch_from(
        &mut self,
        dispatch: Dispatch,
        _cx: ConnectionTo<Agent>,
    ) -> Result<Handled<Dispatch>, agent_client_protocol::Error> {
        match dispatch {
            Dispatch::Request(message, responder) if message.method == "elicitation/create" => {
                let responder = responder.cast();
                let route = message
                    .params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .and_then(|id| self.router.ingress_route(id));
                let id_bytes = if let Some(claims) = &self.claims {
                    let Some((id, token)) = claims.sdk_claim(responder.raw_id()) else {
                        drop(FormReply::from(responder));
                        self.reclaim(message.params, false);
                        return Ok(Handled::Yes);
                    };
                    if token != route.as_ref().map(|route| route.token) {
                        drop(FormReply::from(responder));
                        self.reclaim(message.params, false);
                        return Ok(Handled::Yes);
                    }
                    form_id_bytes(&id)
                } else {
                    form_id_bytes(responder.raw_id())
                };
                let Some(id_bytes) = id_bytes else {
                    self.reject(
                        message.params,
                        FormReply::from(responder),
                        FormRejection::Close(UNREPLYABLE_REQUEST),
                    )
                    .await;
                    return Ok(Handled::Yes);
                };
                let responder = FormReply::from(responder);
                if let Some(route) = &route {
                    route.forms.lock().track(&responder);
                }
                if responder.answered() {
                    self.reclaim(message.params, false);
                    return Ok(Handled::Yes);
                }
                let reason = if let Ok(slot) = self.jobs.try_reserve() {
                    if let Some(charge) = self.charge(&message.params, id_bytes) {
                        slot.send(FormJob {
                            params: message.params,
                            responder,
                            route,
                            id_bytes,
                            charge,
                        });
                        return Ok(Handled::Yes);
                    }
                    "question form ingress byte budget exceeded"
                } else {
                    "question form worker is unavailable"
                };
                self.reject(message.params, responder, FormRejection::Reply(reason))
                    .await;
                Ok(Handled::Yes)
            }
            message => Ok(Handled::No {
                message,
                retry: false,
            }),
        }
    }
}

pub(crate) struct FormCharge {
    total: Arc<Mutex<usize>>,
    bytes: usize,
}

impl FormCharge {
    fn reserve(total: &Arc<Mutex<usize>>, bytes: usize) -> Option<Self> {
        let mut used = total.lock();
        if bytes > MAX_FORM_BYTES_PER_SESSION - *used {
            return None;
        }
        *used += bytes;
        Some(Self {
            total: Arc::clone(total),
            bytes,
        })
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> bool {
        let mut used = self.total.lock();
        let remaining = *used - self.bytes;
        if bytes > MAX_FORM_BYTES_PER_SESSION - remaining {
            return false;
        }
        *used = remaining + bytes;
        self.bytes = bytes;
        true
    }
}

impl Drop for FormCharge {
    fn drop(&mut self) {
        *self.total.lock() -= self.bytes;
    }
}

pub(crate) struct RoutedForm {
    pub(crate) tool_call_id: Option<ToolCallId>,
    pub(crate) message: String,
    pub(crate) schema: Box<RawValue>,
    pub(crate) charge: FormCharge,
    pub(crate) id_bytes: usize,
    pub(crate) validator_bytes: usize,
}

/// Everything a session actor consumes, in arrival order.
pub(crate) enum Inbound {
    /// A raw `session/update` payload.
    Update(serde_json::Value),
    ReplayTruncated(usize),
    /// An agent request for a permission decision.
    /// (With its share of the session's queued-request budget.)
    Permission(Box<PermissionRequest>, PermissionResponder, Charge),
    PermissionRefused(PermissionRefusal),
    /// An agent's question form (`elicitation/create`), with its own
    /// byte budget charge (`RoutedForm::charge`).
    Form(Box<RoutedForm>, FormReply),
    /// One of this turn's `session/prompt` calls returned.
    PromptDone {
        origin_route: u64,
        first_sequence: u64,
        sequence: u64,
        result: PromptResult,
        settlement: Option<PromptSettlement>,
    },
    /// A command from the session handle.
    Cmd(Cmd),
}

#[derive(Default)]
struct Staged {
    updates: VecDeque<(String, Value, usize)>,
    bytes: usize,
    faulted: bool,
    neighbors: HashMap<Arc<str>, u64>,
}

impl Staged {
    fn pop_update(&mut self) -> Option<Value> {
        let (_, update, size) = self.updates.pop_front()?;
        self.bytes -= size;
        Some(update)
    }
}

#[derive(Clone)]
struct Route {
    token: u64,
    delivery: CancellationToken,
    closes: CloseLeases,
    tx: mpsc::Sender<Inbound>,
    on_stall: StallAction,
    /// Bytes of permission requests not yet answered or moved to the store
    /// (at most [`MAX_QUEUED_PERMISSION_BYTES`]).
    queued_bytes: Arc<AtomicUsize>,
    /// See [`Registration::refused`].
    refused: Arc<Refused>,
    on_loss: LossAction,
    form_bytes: Arc<Mutex<usize>>,
    forms: Arc<Mutex<HeldForms>>,
    quiescent: Arc<dyn Fn() -> bool + Send + Sync>,
}

#[derive(Clone, Copy, Default)]
struct CloseLeases {
    explicit: bool,
    stalled: bool,
}

#[derive(Clone, Copy)]
enum CloseKind {
    Explicit,
    Stalled,
}

impl CloseLeases {
    fn get_mut(&mut self, kind: CloseKind) -> &mut bool {
        match kind {
            CloseKind::Explicit => &mut self.explicit,
            CloseKind::Stalled => &mut self.stalled,
        }
    }
}

pub(crate) struct CloseReservation {
    router: Arc<Router>,
    session: Arc<str>,
    token: u64,
    kind: CloseKind,
}

impl Drop for CloseReservation {
    fn drop(&mut self) {
        let mut inner = self.router.inner.lock();
        let Some(route) = inner
            .sessions
            .get_mut(&self.session)
            .filter(|route| route.token == self.token)
        else {
            return;
        };
        *route.closes.get_mut(self.kind) = false;
        if !route.closes.explicit && !route.closes.stalled {
            self.router
                .remove_route(&mut inner, &self.session, self.token, true);
        }
    }
}

/// Most bytes of permission requests not yet answered or moved to the store.
/// A request over it is refused with an error before it is queued.
const MAX_QUEUED_PERMISSION_BYTES: usize = 4 * 1024 * 1024;

/// A permission request's share of its session's ingress budget, given back
/// when it is answered, moved to the store or dropped.
pub(crate) struct Charge {
    bytes: usize,
    budget: Arc<AtomicUsize>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Charges `bytes` to `budget`, or `None` if they do not fit.
fn charge(budget: &Arc<AtomicUsize>, bytes: usize) -> Option<Charge> {
    budget
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |queued| {
            queued
                .checked_add(bytes)
                .filter(|total| *total <= MAX_QUEUED_PERMISSION_BYTES)
        })
        .ok()?;
    Some(Charge {
        bytes,
        budget: Arc::clone(budget),
    })
}

#[derive(Default)]
struct Inner {
    sessions: HashMap<Arc<str>, Route>,
    registered_id_bytes: usize,
    closed: bool,
    opening: bool,
    draining_neighbors: bool,
    staged: Option<Staged>,
    work: usize,
}

impl Inner {
    fn remove_session(&mut self, id: &str) {
        if let Some((session, route)) = self.sessions.remove_entry(id) {
            self.registered_id_bytes -= session.len();
            route.delivery.cancel();
        }
    }
}

/// Session id -> inbox map for one connection.
pub(crate) struct Router {
    inner: Mutex<Inner>,
    stall_timeout: Duration,
    next_token: AtomicU64,
    stalled_routes: AtomicU64,
    provisional: Arc<tokio::sync::Mutex<()>>,
    claims: Option<Arc<WireClaims>>,
    track_permission_owners: bool,
}

pub(crate) struct NewGuard {
    router: Arc<Router>,
    exclusive: Option<OwnedMutexGuard<()>>,
    deadline: Instant,
    retire: Option<LossAction>,
    defer_retirement: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    committed: bool,
    rejected_id: Option<String>,
}

impl NewGuard {
    pub(crate) fn defer_retirement(&mut self, defer: impl Fn() -> bool + Send + Sync + 'static) {
        self.defer_retirement = Some(Box::new(defer));
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn confirm_ingress(&self) -> Result<(), fleet_harness::HarnessError> {
        if Instant::now() >= self.deadline {
            return Err(fleet_harness::HarnessError::Timeout(
                "ACP provisional ingress",
            ));
        }
        if self
            .router
            .inner
            .lock()
            .staged
            .as_ref()
            .is_some_and(|staged| !staged.faulted)
            && !self
                .router
                .claims
                .as_ref()
                .is_some_and(|claims| claims.provisional_faulted())
        {
            Ok(())
        } else {
            Err(fleet_harness::HarnessError::Protocol(
                "ACP provisional window lost its ingress".into(),
            ))
        }
    }

    pub(crate) async fn finish(
        mut self,
        deadline: Instant,
    ) -> Result<Self, fleet_harness::HarnessError> {
        self.finish_window(deadline, true).await?;
        Ok(self)
    }

    pub(crate) async fn reject(
        mut self,
        deadline: Instant,
        rejected_id: Option<&str>,
    ) -> Result<(), fleet_harness::HarnessError> {
        self.rejected_id = rejected_id.map(str::to_owned);
        self.finish_window(deadline, false).await
    }

    async fn finish_window(
        &mut self,
        deadline: Instant,
        commit: bool,
    ) -> Result<(), fleet_harness::HarnessError> {
        use fleet_harness::HarnessError;
        let end = deadline.min(self.deadline);
        loop {
            let next = {
                let mut inner = self.router.inner.lock();
                if Instant::now() >= end {
                    return Err(HarnessError::Timeout("finish ACP provisional handoff"));
                }
                if self
                    .router
                    .claims
                    .as_ref()
                    .is_some_and(|claims| claims.provisional_faulted())
                {
                    return Err(HarnessError::Protocol(
                        "ACP provisional reply credits exhausted".into(),
                    ));
                }
                let staged = inner
                    .staged
                    .as_ref()
                    .filter(|staged| !staged.faulted)
                    .ok_or_else(provisional_ingress_lost)?;
                let Some((id, _, _)) = staged.updates.front() else {
                    inner.staged = None;
                    self.committed = true;
                    if let Some(claims) = &self.router.claims
                        && !claims.end_provisional(commit)
                    {
                        return Err(HarnessError::Protocol(
                            "ACP provisional reply credits exhausted".into(),
                        ));
                    }
                    return Ok(());
                };
                let neighbor = staged.neighbors.get(id.as_str()).copied();
                let route = inner.sessions.get(id.as_str());
                if self.rejected_id.as_deref() == Some(id)
                    || (neighbor.is_none() && route.is_none())
                {
                    inner.staged.as_mut().and_then(Staged::pop_update);
                    continue;
                }
                if neighbor.is_some() && neighbor != route.map(|route| route.token) {
                    return Err(HarnessError::Protocol(
                        "ACP provisional neighbor retired before handoff".into(),
                    ));
                }
                route.cloned().ok_or_else(provisional_ingress_lost)?
            };
            let reserve_end = end.min(Instant::now() + self.router.stall_timeout);
            let permit = tokio::select! {
                biased;
                () = next.delivery.cancelled() => return Err(provisional_ingress_lost()),
                permit = tokio::time::timeout_at(reserve_end, next.tx.reserve()) => permit,
            };
            let Ok(Ok(permit)) = permit else {
                return Err(HarnessError::Timeout("finish ACP provisional handoff"));
            };
            let mut inner = self.router.inner.lock();
            if Instant::now() >= reserve_end {
                return Err(HarnessError::Timeout("finish ACP provisional handoff"));
            }
            if next.delivery.is_cancelled() {
                return Err(provisional_ingress_lost());
            }
            let update = inner
                .staged
                .as_mut()
                .filter(|staged| !staged.faulted)
                .and_then(Staged::pop_update)
                .ok_or_else(provisional_ingress_lost)?;
            next.refused
                .send(permit, Inbound::Update(update), next.token);
        }
    }
}

fn provisional_ingress_lost() -> fleet_harness::HarnessError {
    fleet_harness::HarnessError::Protocol("ACP provisional window lost its ingress".into())
}

impl Drop for NewGuard {
    fn drop(&mut self) {
        let (neighbors, retire) = {
            let mut inner = self.router.inner.lock();
            inner.opening = false;
            if self.committed {
                return;
            }
            let staged = inner.staged.take();
            let reply_fault = self
                .router
                .claims
                .as_ref()
                .is_some_and(|claims| !claims.end_provisional(false));
            let deferred = staged.as_ref().is_some_and(|staged| {
                !staged.faulted
                    && (reply_fault
                        || staged.neighbors.is_empty()
                            && self.defer_retirement.as_ref().is_some_and(|defer| defer()))
            });
            let neighbors: Vec<_> =
                staged
                    .filter(|_| !inner.closed)
                    .map_or_else(Vec::new, |staged| {
                        staged
                            .updates
                            .into_iter()
                            .filter_map(|(id, update, _)| {
                                let token = *staged.neighbors.get(id.as_str())?;
                                (self.rejected_id.as_deref() != Some(id.as_str()))
                                    .then_some((id, token, update))
                            })
                            .collect()
                    });
            if !neighbors.is_empty() {
                inner.opening = true;
                inner.draining_neighbors = true;
            }
            (neighbors, (!deferred).then(|| self.retire.take()).flatten())
        };
        if neighbors.is_empty() {
            if let Some(retire) = retire {
                retire();
            }
        } else {
            let router = Arc::clone(&self.router);
            let exclusive = self.exclusive.take();
            tokio::spawn(async move {
                let _exclusive = exclusive;
                for (id, token, update) in neighbors {
                    if let Some(route) = router.lookup(&id).filter(|route| route.token == token) {
                        let _ = router.deliver(&id, &route, Inbound::Update(update)).await;
                    }
                }
                {
                    let mut inner = router.inner.lock();
                    inner.opening = false;
                    inner.draining_neighbors = false;
                }
                if let Some(retire) = retire {
                    retire();
                }
            });
        }
    }
}

pub(crate) struct WorkGuard(Arc<Router>);

impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.0.inner.lock().work -= 1;
    }
}

impl Router {
    /// A router whose full inboxes block the dispatch loop for at most
    /// `stall_timeout`.
    pub(crate) fn new(stall_timeout: Duration) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            stall_timeout,
            next_token: AtomicU64::new(1),
            stalled_routes: AtomicU64::new(0),
            provisional: Arc::default(),
            claims: None,
            track_permission_owners: false,
        }
    }

    pub(crate) fn with_claims(stall_timeout: Duration, claims: Arc<WireClaims>) -> Self {
        Self {
            claims: Some(claims),
            ..Self::new(stall_timeout)
        }
    }

    pub(crate) fn track_permission_owners(mut self, enabled: bool) -> Self {
        self.track_permission_owners = enabled;
        self
    }

    /// Routes dropped so far because their consumer stalled.
    #[cfg(test)]
    pub(crate) fn stalled_routes(&self) -> u64 {
        self.stalled_routes.load(Ordering::Relaxed)
    }

    pub(crate) fn eligible(&self, provisional: bool) -> bool {
        let inner = self.inner.lock();
        if inner.closed {
            return false;
        }
        if provisional {
            inner.opening
                || (inner.work == 0 && inner.sessions.values().all(|route| (route.quiescent)()))
        } else {
            inner.staged.is_none() && !inner.draining_neighbors
        }
    }

    pub(crate) fn begin_work(self: &Arc<Self>) -> Result<WorkGuard, fleet_harness::HarnessError> {
        let mut inner = self.inner.lock();
        if inner.closed {
            return Err(fleet_harness::HarnessError::Closed);
        }
        if inner.staged.is_some() || inner.draining_neighbors {
            return Err(fleet_harness::HarnessError::Unavailable(
                "ACP process is opening another session".into(),
            ));
        }
        inner.work += 1;
        Ok(WorkGuard(Arc::clone(self)))
    }

    pub(crate) async fn work_until(
        self: &Arc<Self>,
        deadline: Instant,
    ) -> Result<WorkGuard, fleet_harness::HarnessError> {
        loop {
            match self.begin_work() {
                Err(fleet_harness::HarnessError::Unavailable(_)) => {
                    drop(
                        tokio::time::timeout_at(deadline, self.provisional.lock())
                            .await
                            .map_err(|_| {
                                fleet_harness::HarnessError::Timeout("ACP connection admission")
                            })?,
                    );
                }
                result => return result,
            }
        }
    }

    pub(crate) async fn begin_new(
        self: &Arc<Self>,
        deadline: Instant,
        retire: Option<LossAction>,
    ) -> Result<NewGuard, fleet_harness::HarnessError> {
        self.begin_provisional(deadline, retire, NEW_GUARD_TIMEOUT)
            .await
    }

    pub(crate) async fn begin_fork(
        self: &Arc<Self>,
        deadline: Instant,
        retire: Option<LossAction>,
    ) -> Result<NewGuard, fleet_harness::HarnessError> {
        self.begin_provisional(deadline, retire, self.stall_timeout)
            .await
    }

    async fn begin_provisional(
        self: &Arc<Self>,
        deadline: Instant,
        retire: Option<LossAction>,
        guard_timeout: Duration,
    ) -> Result<NewGuard, fleet_harness::HarnessError> {
        let exclusive =
            tokio::time::timeout_at(deadline, Arc::clone(&self.provisional).lock_owned())
                .await
                .map_err(|_| {
                    fleet_harness::HarnessError::Timeout("ACP provisional ingress admission")
                })?;
        let mut inner = self.inner.lock();
        let now = Instant::now();
        if now >= deadline {
            return Err(fleet_harness::HarnessError::Timeout(
                "ACP provisional ingress admission",
            ));
        }
        if inner.closed
            || inner.work > 0
            || inner.sessions.values().any(|route| !(route.quiescent)())
        {
            return Err(fleet_harness::HarnessError::Busy);
        }
        inner.opening = true;
        inner.staged = Some(Staged {
            neighbors: inner
                .sessions
                .iter()
                .map(|(id, route)| (Arc::clone(id), route.token))
                .collect(),
            ..Staged::default()
        });
        if let Some(claims) = &self.claims {
            claims.begin_provisional(self.next_token.load(Ordering::Relaxed));
        }
        Ok(NewGuard {
            router: Arc::clone(self),
            exclusive: Some(exclusive),
            deadline: deadline.min(now + guard_timeout),
            retire,
            defer_retirement: None,
            committed: false,
            rejected_id: None,
        })
    }

    pub(crate) fn set_quiescent(
        &self,
        id: &str,
        token: u64,
        check: Arc<dyn Fn() -> bool + Send + Sync>,
    ) {
        if let Some(route) = self
            .inner
            .lock()
            .sessions
            .get_mut(id)
            .filter(|route| route.token == token)
        {
            route.quiescent = check;
        }
    }

    /// Registers `tx` as the inbox of ACP session `id` and returns the
    /// updates staged for it, oldest first. Registration and the take happen
    /// atomically, so no update can overtake the staged ones.
    ///
    /// Refuses when a live session already owns `id`: overwriting its route
    /// would silently steal that session's traffic.
    pub(crate) fn register_with_stall_token(
        &self,
        id: &str,
        tx: mpsc::Sender<Inbound>,
        on_stall: StallAction,
        on_loss: LossAction,
        native: Option<Arc<NativeClaim>>,
        discard_load_replay: bool,
    ) -> Result<Registration, RouteTaken> {
        let mut inner = self.inner.lock();
        let existing = inner.sessions.get(id);
        if inner.closed || existing.is_some_and(|r| r.delivery.is_cancelled() || !r.tx.is_closed())
        {
            return Err(RouteTaken);
        }
        let bytes = if existing.is_some() {
            inner.registered_id_bytes
        } else {
            inner.registered_id_bytes + id.len()
        };
        if inner.sessions.len() >= MAX_BOUND_IDS
            || inner.registered_id_bytes >= MAX_BOUND_ID_BYTES
            || bytes > MAX_BOUND_ID_BYTES
        {
            if let Some(claims) = &self.claims {
                claims.retire_bindings();
            }
            return Err(RouteTaken);
        }
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let refused = Arc::new(Refused {
            track_permission_owners: self.track_permission_owners,
            ..Refused::default()
        });
        let held = HeldRequests::default();
        let session: Arc<str> = Arc::from(id);
        if let Some(claims) = &self.claims {
            claims
                .register_owned_route(Arc::clone(&session), token, native, discard_load_replay)
                .map_err(|()| RouteTaken)?;
        }
        inner.registered_id_bytes = bytes;
        let replaced = inner.sessions.insert(
            session,
            Route {
                token,
                delivery: CancellationToken::new(),
                closes: CloseLeases::default(),
                tx,
                on_stall,
                queued_bytes: Arc::clone(&held.queued_permission_bytes),
                refused: Arc::clone(&refused),
                on_loss,
                form_bytes: Arc::default(),
                forms: Arc::clone(&held.forms),
                quiescent: Arc::new(|| true),
            },
        );
        if let Some(replaced) = replaced {
            replaced.delivery.cancel();
        }
        Ok(Registration {
            token,
            refused,
            held,
        })
    }

    #[cfg(test)]
    pub(crate) fn register(
        &self,
        id: &str,
        tx: mpsc::Sender<Inbound>,
        on_stall: LossAction,
        on_loss: LossAction,
    ) -> Result<Registration, RouteTaken> {
        self.register_with_stall_token(id, tx, Arc::new(move |_| on_stall()), on_loss, None, false)
    }

    /// Detaches the session registered under `token` without releasing its
    /// close seal. A newer registration of the same id is left alone.
    pub(crate) fn unregister(&self, id: &str, token: u64) {
        let mut inner = self.inner.lock();
        if inner.sessions.contains_key(id) {
            self.remove_route(&mut inner, id, token, false);
        } else if !inner.closed
            && let Some(claims) = &self.claims
        {
            claims.release_route(id, token);
        }
    }

    fn detach_dispatch(&self, id: &str, token: u64) {
        let mut inner = self.inner.lock();
        if let Some(claims) = &self.claims {
            claims.seal_route(id, token);
        }
        if inner
            .sessions
            .get(id)
            .is_some_and(|route| route.token == token && !route.delivery.is_cancelled())
        {
            inner.remove_session(id);
        }
    }

    pub(crate) fn reserve_close(
        self: &Arc<Self>,
        id: &str,
        token: u64,
    ) -> Option<CloseReservation> {
        self.reserve_native_close(id, token, CloseKind::Explicit)
    }

    pub(crate) fn reserve_stalled_close(
        self: &Arc<Self>,
        id: &str,
        token: u64,
    ) -> Option<CloseReservation> {
        self.reserve_native_close(id, token, CloseKind::Stalled)
    }

    fn reserve_native_close(
        self: &Arc<Self>,
        id: &str,
        token: u64,
        kind: CloseKind,
    ) -> Option<CloseReservation> {
        let mut inner = self.inner.lock();
        let session = Arc::clone(inner.sessions.get_key_value(id)?.0);
        let route = inner.sessions.get_mut(id)?;
        if route.token != token || *route.closes.get_mut(kind) {
            return None;
        }
        *route.closes.get_mut(kind) = true;
        route.delivery.cancel();
        if let Some(claims) = &self.claims {
            claims.seal_route(id, token);
        }
        Some(CloseReservation {
            router: Arc::clone(self),
            session,
            token,
            kind,
        })
    }

    fn remove_route(&self, inner: &mut Inner, id: &str, token: u64, closing: bool) {
        if inner
            .sessions
            .get(id)
            .is_some_and(|r| r.token == token && r.delivery.is_cancelled() == closing)
        {
            if let Some(claims) = &self.claims {
                claims.release_route(id, token);
            }
            inner.remove_session(id);
        }
    }

    /// Settles every route before announcing loss and dropping its inbox sender.
    pub(crate) fn clear(&self, announce_loss: impl FnOnce()) {
        let routes = {
            let mut inner = self.inner.lock();
            inner.closed = true;
            inner.staged = None;
            if let Some(claims) = &self.claims {
                claims.end_provisional(false);
            }
            inner.registered_id_bytes = 0;
            for route in inner.sessions.values() {
                route.delivery.cancel();
            }
            std::mem::take(&mut inner.sessions)
        };
        for route in routes.values() {
            (route.on_loss)();
        }
        announce_loss();
    }

    fn lookup(&self, id: &str) -> Option<Route> {
        self.inner
            .lock()
            .sessions
            .get(id)
            .filter(|route| !route.delivery.is_cancelled())
            .cloned()
    }

    fn ingress_route(&self, id: &str) -> Option<Route> {
        let inner = self.inner.lock();
        let route = inner
            .sessions
            .get(id)
            .filter(|route| !route.delivery.is_cancelled())?;
        if inner
            .staged
            .as_ref()
            .is_some_and(|stage| stage.neighbors.get(id) != Some(&route.token))
        {
            return None;
        }
        Some(route.clone())
    }

    /// Delivers `msg` to the session's inbox, waiting at most the stall
    /// timeout for room. A full inbox that does not drain drops the route and
    /// runs its stall action. Returns the message back when nobody can take
    /// it (route gone, receiver gone, or stalled).
    async fn deliver(&self, id: &str, route: &Route, msg: Inbound) -> Result<(), Box<Inbound>> {
        // `reserve` (not `send`) so an undelivered message stays ours: a
        // permission request must still be answered.
        let permit = tokio::select! {
            biased;
            () = route.delivery.cancelled() => return Err(Box::new(msg)),
            permit = tokio::time::timeout(self.stall_timeout, route.tx.reserve()) => permit,
        };
        match permit {
            Ok(Ok(permit)) => {
                let _routes = self.inner.lock();
                if route.delivery.is_cancelled() {
                    return Err(Box::new(msg));
                }
                route.refused.send(permit, msg, route.token);
                Ok(())
            }
            Ok(Err(_closed)) => {
                self.detach_dispatch(id, route.token);
                Err(Box::new(msg))
            }
            Err(_) => {
                self.drop_stalled(id, route);
                Err(Box::new(msg))
            }
        }
    }

    pub(crate) fn overflowed_updates(&self, id: &str, token: u64) {
        if let Some(route) = self
            .lookup(id)
            .filter(|route| route.token == token && !route.tx.is_closed())
        {
            self.drop_stalled(id, &route);
        }
    }

    pub(crate) async fn route_replay_truncated(&self, id: &str, token: u64, dropped: usize) {
        if let Some(route) = self.lookup(id).filter(|route| route.token == token) {
            let _ = self
                .deliver(id, &route, Inbound::ReplayTruncated(dropped))
                .await;
        }
    }

    fn drop_stalled(&self, id: &str, route: &Route) {
        if route.delivery.is_cancelled() {
            return;
        }
        self.stalled_routes.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            session = id,
            "session input backlog exceeded its bounds; dropping its route"
        );
        (route.on_stall)(route.token);
        self.detach_dispatch(id, route.token);
    }

    pub(crate) async fn route_prompt_done(&self, id: &str, msg: Inbound) {
        if let Some(route) = self.lookup(id) {
            if matches!(&msg, Inbound::Cmd(Cmd::SteerReceipt { settlement, .. })
                if settlement.key.route != route.token)
            {
                return;
            }
            let _ = self.deliver(id, &route, msg).await;
        } else if matches!(msg, Inbound::Cmd(Cmd::SettingApplied(_))) {
            // A model or effort reply for a session that is not open (parked,
            // closed): the next open's reply is authoritative and reconciles
            // it (the session's hold reports the pair the agent runs then).
            tracing::debug!(session = id, "a late setting reply found no open session");
        }
    }

    /// How long a delivery may wait for a session's inbox.
    pub(crate) fn stall_timeout(&self) -> Duration {
        self.stall_timeout
    }

    /// Routes a `session/update`. Never awaits a protocol request.
    pub(crate) async fn route_update(&self, id: &str, update: serde_json::Value) {
        let route = loop {
            {
                let mut inner = self.inner.lock();
                if let Some(staged) = &mut inner.staged {
                    let size = approx_size(&update).saturating_add(id.len());
                    if staged.updates.len() >= STAGE_MAX_UPDATES
                        || staged.bytes.saturating_add(size) > STAGE_MAX_BYTES
                    {
                        staged.faulted = true;
                    }
                    if !staged.faulted {
                        staged.bytes += size;
                        staged.updates.push_back((id.to_owned(), update, size));
                    }
                    return;
                }
                if !inner.draining_neighbors {
                    break inner.sessions.get(id).cloned();
                }
            }
            drop(self.provisional.lock().await);
        };
        if let Some(route) = route {
            if matches!(
                update["sessionUpdate"].as_str(),
                Some("tool_call" | "tool_call_update")
            ) {
                route.refused.note_terminal(&update);
            }
            let _ = self.deliver(id, &route, Inbound::Update(update)).await;
        }
    }

    pub(crate) fn report_interrupted_permission(&self, raw: &Value, token: u64) {
        if let Some(route) = raw["sessionId"]
            .as_str()
            .and_then(|id| self.lookup(id))
            .filter(|route| route.token == token)
        {
            route.refused.note_terminal(&raw["toolCall"]);
            let mut state = route.refused.state.lock();
            if route.refused.track_permission_owners
                && let Some(tool) = raw["toolCall"]["toolCallId"].as_str()
            {
                state.note_tool(tool, true);
            }
            state.notices.interrupted = true;
            route.refused.wake.notify_one();
        }
    }

    /// Routes a permission request. An unknown session is answered
    /// `cancelled` right away (nobody could ever resolve it).
    pub(crate) async fn route_permission(&self, raw: &Value, responder: PermissionResponder) {
        let cancelled = || {
            Ok(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            ))
        };
        let Some((id, route)) = raw["sessionId"]
            .as_str()
            .and_then(|id| self.ingress_route(id).map(|route| (id, route)))
        else {
            tracing::debug!("permission request has no known session; cancelling");
            RefusalReply {
                responder,
                outcome: cancelled(),
            }
            .send();
            return;
        };
        if self.claims.is_some()
            && matches!(&responder, PermissionResponder::Fleet(reply) if reply.route != Some(route.token))
        {
            RefusalReply {
                responder,
                outcome: cancelled(),
            }
            .send();
            return;
        }
        route.refused.note_terminal(&raw["toolCall"]);
        let connection_over_budget = match &responder {
            PermissionResponder::Fleet(reply) => reply.over_budget,
            #[cfg(test)]
            PermissionResponder::Sdk(_) => false,
        };
        let charged = if connection_over_budget {
            None
        } else {
            let mut measure = ByteBudget(MAX_QUEUED_PERMISSION_BYTES);
            let bytes = serde_json::to_writer(&mut measure, raw)
                .map_or(usize::MAX, |()| MAX_QUEUED_PERMISSION_BYTES - measure.0);
            charge(&route.queued_bytes, bytes)
        };
        let over_budget = charged.is_none();
        let parsed = charged
            .as_ref()
            .and_then(|_| RequestPermissionRequest::deserialize(raw).ok());
        let (charge, request) = match (charged, parsed) {
            (Some(charge), Some(request)) if permission_fits(&request) => (charge, request),
            (charge, request) => {
                let tool = &raw["toolCall"];
                let key = tool["toolCallId"]
                    .as_str()
                    .filter(|key| key.len() <= MAX_LABEL_BYTES)
                    .map(|key| ToolCallId::new(key.to_owned()));
                let status = ToolCallStatus::deserialize(&tool["status"]).ok();
                let refusal = PermissionRefusal {
                    tool: key,
                    status,
                    first_generation: None,
                };
                let outcome = if request.is_some() || connection_over_budget {
                    cancelled()
                } else {
                    Err(if over_budget {
                        agent_client_protocol::Error::internal_error()
                            .data("too much permission request data is queued for this session")
                    } else {
                        agent_client_protocol::Error::invalid_params()
                            .data("invalid permission request")
                    })
                };
                route.refused.note(
                    Some((&route.tx, refusal)),
                    request.is_some(),
                    RefusalReply { responder, outcome },
                    self.stall_timeout,
                );
                drop(charge);
                return;
            }
        };
        let target = crate::translate::same_frame_target(&raw["toolCall"], &request.tool_call);
        let watch = Arc::new(RefusalWatch {
            tool: request.tool_call.tool_call_id.clone(),
            refused: Mutex::new(false),
            terminal: Mutex::new(false),
            owner: Arc::clone(&route.refused),
            fleet: matches!(responder, PermissionResponder::Fleet(_)),
        });
        let msg = Inbound::Permission(
            Box::new(PermissionRequest {
                request,
                target,
                watch,
                first_generation: None,
            }),
            responder,
            charge,
        );
        if let Err(undelivered) = self.deliver(id, &route, msg).await
            && let Inbound::Permission(_, responder, _) = *undelivered
        {
            RefusalReply {
                responder,
                outcome: cancelled(),
            }
            .send();
        }
    }

    /// Validates one parsed request at a time, off the SDK dispatch loop and in
    /// arrival order. Return a fatal responder for retention until the connection
    /// shuts down; dropping it earlier would make the SDK send an error with its ID.
    pub(crate) async fn run_forms(work: &mut FormWork, enabled: bool) -> Option<FatalForm> {
        let validate = async {
            while let Some(job) = work.jobs.recv().await {
                let _ = tokio::task::spawn_blocking(move || Self::route_form(job, enabled)).await;
            }
            None
        };
        tokio::select! {
            biased;
            fatal = work.fatal.recv() => fatal,
            result = validate => result,
        }
    }

    fn route_form(job: FormJob, enabled: bool) {
        let FormJob {
            params,
            responder,
            route,
            id_bytes,
            charge,
        } = job;
        if responder.answered() || responder.cancellation.is_cancelled() {
            return;
        }
        let prepared = Self::prepare_form(params, id_bytes, enabled, route);
        drop(charge);
        let form = match prepared {
            Ok(form) => form,
            Err(detail) => {
                let _ = responder.respond(Err(
                    agent_client_protocol::Error::invalid_params().data(detail)
                ));
                return;
            }
        };
        let Some((route, form)) = form else {
            return;
        };
        if route.delivery.is_cancelled()
            || responder.answered()
            || responder.cancellation.is_cancelled()
        {
            return;
        }
        match route.tx.try_reserve() {
            Ok(permit) if !route.delivery.is_cancelled() => {
                permit.send(Inbound::Form(Box::new(form), responder));
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                let _ = responder.respond(Err(agent_client_protocol::Error::new(
                    -32000,
                    "session inbox is full",
                )));
            }
            Ok(_) | Err(mpsc::error::TrySendError::Closed(())) => {}
        }
    }

    fn prepare_form(
        params: serde_json::Value,
        id_bytes: usize,
        enabled: bool,
        route: Option<Route>,
    ) -> Result<Option<(Route, RoutedForm)>, &'static str> {
        const OVER_BUDGET: &str = "question form exceeds the session's 1 MiB form budget";
        const INVALID: &str = "invalid elicitation/create parameters";
        if !enabled {
            return Err("elicitation mode was not advertised");
        }
        let mut counter = ByteBudget(MAX_FORM_BYTES_PER_SESSION - id_bytes);
        serde_json::to_writer(&mut counter, &params).map_err(|_| OVER_BUDGET)?;
        let bytes = MAX_FORM_BYTES_PER_SESSION - counter.0;
        let request: WireForm = serde_json::from_value(params).map_err(|_| INVALID)?;
        if request.mode != "form" {
            return Err("elicitation mode was not advertised");
        }
        let schema = request.requested_schema.ok_or(INVALID)?;
        let Some(route) = request.session_id.and(route) else {
            return Ok(None);
        };
        let validator_bytes = incoming_validator_bytes(&schema).map_err(|error| match error {
            FormError::InvalidFormat => FormError::INVALID_FORMAT_DETAIL,
            FormError::InexactNumberLimit => FormError::INEXACT_NUMBER_LIMIT_DETAIL,
            _ => INVALID,
        })?;
        let charge =
            FormCharge::reserve(&route.form_bytes, bytes + validator_bytes).ok_or(OVER_BUDGET)?;
        let form = RoutedForm {
            tool_call_id: request.tool_call_id,
            message: request.message,
            schema: serde_json::value::to_raw_value(&schema).map_err(|_| INVALID)?,
            charge,
            id_bytes,
            validator_bytes,
        };
        Ok(Some((route, form)))
    }
}

fn permission_fits(request: &RequestPermissionRequest) -> bool {
    request.options.len() <= MAX_PERMISSION_OPTIONS
        && request.tool_call.tool_call_id.0.len() <= MAX_LABEL_BYTES
        && request
            .options
            .iter()
            .all(|option| option.option_id.0.len() <= MAX_LABEL_BYTES)
}

fn form_id_bytes(id: &RawJsonRpcId) -> Option<usize> {
    if matches!(id, RawJsonRpcId::Str(value) if value.len() > MAX_FORM_ID_BYTES) {
        return None;
    }
    let size = serde_json::to_vec(id).ok()?.len();
    (size <= MAX_FORM_ID_BYTES).then_some(size)
}

struct ByteBudget(usize);

impl io::Write for ByteBudget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::InvalidData)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Cheap size estimate for staging accounting (staging is the rare path, so
/// serializing is acceptable there).
fn approx_size(value: &serde_json::Value) -> usize {
    serde_json::to_vec(value).map_or(1024, |v| v.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(n: usize) -> serde_json::Value {
        serde_json::json!({"sessionUpdate": "agent_message_chunk", "n": n})
    }

    fn router() -> Arc<Router> {
        Arc::new(Router::new(Duration::from_secs(5)))
    }

    fn noop() -> LossAction {
        Arc::new(|| {})
    }

    #[test]
    fn queued_permission_bytes_are_bounded_per_session() {
        let budget = Arc::new(AtomicUsize::new(0));
        let first = charge(&budget, 3 * 1024 * 1024).expect("fits");
        assert!(
            charge(&budget, 2 * 1024 * 1024).is_none(),
            "over the budget"
        );
        assert!(charge(&budget, usize::MAX).is_none());
        drop(first);
        assert_eq!(budget.load(Ordering::SeqCst), 0, "given back when taken");
        assert!(charge(&budget, MAX_QUEUED_PERMISSION_BYTES).is_some());
    }

    #[tokio::test]
    async fn light_gate_stalled_form_does_not_delay_another_session() {
        use agent_client_protocol::{Client, Lines};
        use futures::{SinkExt as _, StreamExt as _};
        use tokio_util::codec::{Framed, LinesCodec};

        let router = router();
        let (blocked_tx, _blocked_rx) = mpsc::channel(1);
        blocked_tx
            .try_send(Inbound::Update(update(1)))
            .ok()
            .unwrap();
        router
            .register("blocked", blocked_tx, noop(), noop())
            .unwrap();
        let (ready_tx, mut ready_rx) = mpsc::channel(1);
        router.register("ready", ready_tx, noop(), noop()).unwrap();

        let (client, peer) = tokio::io::duplex(2048);
        let (sink, stream) = Framed::new(client, LinesCodec::new()).split();
        let (ingress, mut work) = FormIngress::channel(router, None);
        let transport = Lines::new(
            sink.sink_map_err(std::io::Error::other),
            stream.map(|line| line.map_err(std::io::Error::other)),
        );
        let connection = Client.v1().name("test").with_handler(ingress).connect_with(
            transport,
            async move |cx| {
                tokio::select! {
                    () = cx.incoming_closed() => {},
                    _ = Router::run_forms(&mut work, true) => panic!("form worker stopped"),
                }
                Ok(())
            },
        );
        let exchange =
            async move {
                let mut peer = Framed::new(peer, LinesCodec::new());
                for (session, id) in [("blocked", 73), ("ready", 74)] {
                    peer.send(serde_json::json!({
                    "jsonrpc":"2.0","method":"elicitation/create","id":id,
                    "params":{"sessionId":session,"mode":"form","message":"Question",
                    "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}
                }).to_string()).await.unwrap();
                }
                let Some(Inbound::Form(form, responder)) = ready_rx.recv().await else {
                    panic!("ready session did not receive its form");
                };
                drop((form, responder));
                for (id, rejected) in [(73, true), (74, false)] {
                    let reply: serde_json::Value =
                        serde_json::from_str(&peer.next().await.unwrap().unwrap()).unwrap();
                    assert_eq!(reply["id"], id);
                    if rejected {
                        assert!(reply["error"]["code"].is_number());
                    } else {
                        assert_eq!(reply["result"]["action"], "cancel");
                    }
                }
            };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(connection, exchange)
        })
        .await
        .expect("a full inbox must not stall another session on the same connection");
        result.unwrap();
    }

    #[tokio::test]
    async fn dispatch_routes_one_full_form_burst_even_before_worker_starts() {
        use agent_client_protocol::{Channel, Client, TransportFrame};
        use futures::StreamExt as _;
        use tokio::sync::Notify;

        let router = router();
        let (tx, mut inbox) = mpsc::channel(9);
        router.register("session", tx, noop(), noop()).unwrap();
        let (ingress, mut work) = FormIngress::channel(router, None);
        let (client, mut peer) = Channel::duplex();
        let wake = Arc::new(Notify::new());
        let marker = Arc::clone(&wake);
        let connection = Client
            .v1()
            .name("test")
            .with_handler(ingress)
            .on_receive_notification(
                async move |_: RawSessionUpdate, _cx| {
                    marker.notify_one();
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client, async move |cx| {
                wake.notified().await;
                tokio::select! {
                    () = cx.incoming_closed() => {},
                    _ = Router::run_forms(&mut work, true) => panic!("form worker stopped"),
                }
                Ok(())
            });
        let exchange = async move {
            let send = |message| {
                peer.tx
                    .unbounded_send(TransportFrame::Single(
                        serde_json::from_value(message).unwrap(),
                    ))
                    .unwrap();
            };
            for id in 70..79 {
                send(serde_json::json!({
                    "jsonrpc":"2.0","method":"elicitation/create","id":id,
                    "params":{"sessionId":"session","mode":"form","message":"Question",
                    "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}
                }));
            }
            send(serde_json::json!({
                "jsonrpc":"2.0","method":"session/update",
                "params":{"sessionId":"session","update":{}}
            }));
            for id in 70..79 {
                let received = tokio::select! {
                    biased;
                    rejected = peer.rx.next() => panic!("ingress rejected the burst: {rejected:?}"),
                    received = inbox.recv() => received,
                };
                assert!(matches!(received, Some(Inbound::Form(..))));
                drop(received);
                let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                    panic!("expected a response for the routed form");
                };
                let response = serde_json::to_value(response).unwrap();
                assert_eq!(response["id"], id);
                assert_eq!(response["result"]["action"], "cancel");
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(connection, exchange)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn gate_3_ingress_rejects_byte_overflow_without_waiting_for_worker() {
        use agent_client_protocol::{Channel, Client, TransportFrame};
        use futures::StreamExt as _;

        let (ingress, _work) = FormIngress::channel(router(), None);
        let (client, mut peer) = Channel::duplex();
        let connection = Client
            .v1()
            .with_handler(ingress)
            .connect_with(client, async |cx| {
                cx.incoming_closed().await;
                Ok(())
            });
        let exchange = async move {
            for id in 70..74 {
                let form = serde_json::json!({
                    "jsonrpc":"2.0","method":"elicitation/create","id":id,
                    "params":{"sessionId":"session","mode":"form","message":"Question",
                    "requestedSchema":{"type":"object","properties":{}},
                    "padding":"x".repeat(600 * 1024)}
                });
                peer.tx
                    .unbounded_send(TransportFrame::Single(
                        serde_json::from_value(form).unwrap(),
                    ))
                    .unwrap();
            }
            let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                panic!("expected an immediate byte-budget refusal");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["id"], 73, "the first three forms fit");
            assert_eq!(response["error"]["code"], -32000);
            assert_eq!(
                response["error"]["message"],
                "question form ingress byte budget exceeded"
            );
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(connection, exchange)
        })
        .await
        .expect("byte overflow waited for the stopped worker");
        result.unwrap();
    }

    #[tokio::test]
    async fn regression_form_overflow_with_busy_reclaimer_isolated_from_other_sessions() {
        use agent_client_protocol::{Channel, Client, TransportFrame};
        use futures::StreamExt as _;
        use tokio::sync::oneshot;

        let router = router();
        let (ready_tx, mut ready_rx) = mpsc::channel(1);
        let ready = router.register("ready", ready_tx, noop(), noop()).unwrap();
        let (stopped_tx, _stopped_rx) = mpsc::channel(1);
        let stopped = router
            .register("stopped", stopped_tx, noop(), noop())
            .unwrap();
        stopped.held.stop_forms();
        let (mut ingress, work) = FormIngress::channel(Arc::clone(&router), None);
        let (entered, reclaiming) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        ingress.before_reclaim = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = wait.recv();
        }));
        let (client, mut peer) = Channel::duplex();
        let connection = Client
            .v1()
            .with_handler(ingress)
            .on_receive_notification(
                async move |update: RawSessionUpdate, _cx| {
                    router.route_update(&update.session_id, update.update).await;
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client, async move |cx| {
                let _work = work;
                cx.incoming_closed().await;
                Ok(())
            });
        let exchange = async move {
            let send = |message| {
                peer.tx
                    .unbounded_send(TransportFrame::Single(
                        serde_json::from_value(message).unwrap(),
                    ))
                    .unwrap();
            };
            send(serde_json::json!({
                "jsonrpc":"2.0", "method":"elicitation/create", "id":73,
                "params":{"sessionId":"blocked", "mode":"form", "message":"Question",
                "requestedSchema":{"type":"object", "properties":{}},
                "padding":vec![vec!["x".repeat(64); 256]; 256]}
            }));
            reclaiming.await.unwrap();
            send(serde_json::json!({
                "jsonrpc":"2.0", "method":"session/update",
                "params":{"sessionId":"ready", "update":update(1)}
            }));
            let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                panic!("expected a correlated refusal");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["id"], 73);
            assert_eq!(response["error"]["code"], -32000);
            assert!(matches!(ready_rx.recv().await, Some(Inbound::Update(_))));
            let form = |id, session| {
                serde_json::json!({
                    "jsonrpc":"2.0", "method":"elicitation/create", "id":id,
                    "params":{"sessionId":session, "mode":"form", "message":"Question",
                        "requestedSchema":{"type":"object", "properties":{"text":{"type":"string"}}}}
                })
            };
            for offset in 0..=FORM_INGRESS_SLOTS {
                let id = 100 + offset;
                send(form(id, "stopped"));
                let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                    panic!("expected an immediate cancellation");
                };
                let response = serde_json::to_value(response).unwrap();
                assert_eq!(response["id"], id);
                assert_eq!(response["result"]["action"], "cancel");
            }
            for offset in 0..=FORM_INGRESS_SLOTS {
                send(form(200 + offset, "ready"));
            }
            let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                panic!("expected the excess form to be refused");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["id"], 200 + FORM_INGRESS_SLOTS);
            assert_eq!(response["error"]["code"], -32000);
            send(serde_json::json!({
                "jsonrpc":"2.0", "method":"session/update",
                "params":{"sessionId":"ready", "update":update(2)}
            }));
            assert!(matches!(ready_rx.recv().await, Some(Inbound::Update(_))));
            release
                .send(())
                .expect("rejected-tree cleanup blocked the shared dispatcher");
            assert!(ready.held.stop_forms());
            for offset in 0..FORM_INGRESS_SLOTS {
                let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                    panic!("expected the held form to be cancelled");
                };
                let response = serde_json::to_value(response).unwrap();
                assert_eq!(response["id"], 200 + offset);
                assert_eq!(response["result"]["action"], "cancel");
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(connection, exchange)
        })
        .await
        .expect("the other session did not receive its update");
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn gate_3_releases_ingress_charge_before_refusal_is_visible() {
        use agent_client_protocol::{Channel, Client, TransportFrame};
        use futures::StreamExt as _;

        let (client, mut peer) = Channel::duplex();
        let connection = Client
            .v1()
            .on_receive_request(
                async move |_: TestFormRequest,
                            responder: V1Responder<CreateElicitationResponse>,
                            _cx| {
                    let budget = Arc::new(Semaphore::new(1));
                    let charge = Arc::clone(&budget).try_acquire_owned().unwrap();
                    let responder = responder.into_raw().wrap_params(move |_, result| {
                        assert_eq!(
                            budget.available_permits(),
                            1,
                            "a visible reply must free its ingress charge"
                        );
                        result
                    });
                    Router::route_form(
                        FormJob {
                            params: Value::Null,
                            responder: responder.into(),
                            route: None,
                            id_bytes: 2,
                            charge,
                        },
                        true,
                    );
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_with(client, async |cx| {
                cx.incoming_closed().await;
                Ok(())
            });
        let exchange = async move {
            let request = serde_json::json!({"jsonrpc":"2.0","method":"elicitation/create","id":73,"params":{}});
            peer.tx
                .unbounded_send(TransportFrame::Single(
                    serde_json::from_value(request).unwrap(),
                ))
                .unwrap();
            let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                panic!("expected a refusal for invalid params");
            };
            let response = serde_json::to_value(response).unwrap();
            assert_eq!(response["error"]["code"], -32602);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(connection, exchange)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[test]
    fn review_5_rejects_over_budget_patterns_before_compiling() {
        let router = router();
        let (tx, mut inbox) = mpsc::channel(8);
        router.register("session", tx, noop(), noop()).unwrap();
        let params = serde_json::json!({
            "mode":"form", "sessionId":"session", "message":"Question",
            "requestedSchema":{"type":"object","properties":{
                "first":{"type":"string","pattern":"["},
                "second":{"type":"string","pattern":"b"},
                "third":{"type":"string","pattern":"c"},
                "fourth":{"type":"string","pattern":"d"}
            }}
        });
        let route = router.lookup("session").unwrap();
        assert!(
            matches!(Router::prepare_form(params, 2, true, Some(route.clone())), Err(detail) if detail.contains("budget"))
        );
        assert_eq!(*route.form_bytes.lock(), 0);
        assert!(inbox.try_recv().is_err());
    }

    #[test]
    fn admission_does_not_compile_patterns() {
        let router = router();
        let (tx, _rx) = mpsc::channel(1);
        router.register("session", tx, noop(), noop()).unwrap();
        let params = serde_json::json!({
            "mode":"form", "sessionId":"session", "message":"Question",
            "requestedSchema":{"type":"object","properties":{
                "text":{"type":"string","pattern":"["}
            }}
        });
        assert!(matches!(
            Router::prepare_form(params, 2, true, router.lookup("session")),
            Ok(Some(_))
        ));
    }

    #[tokio::test]
    async fn review_5_cancels_form_sent_after_inbox_drain() {
        use agent_client_protocol::{Client, Lines};
        use futures::{SinkExt as _, StreamExt as _};
        use tokio_util::codec::{Framed, LinesCodec};

        let (client, peer) = tokio::io::duplex(2048);
        let (sink, stream) = Framed::new(client, LinesCodec::new()).split();
        let transport = Lines::new(
            sink.sink_map_err(std::io::Error::other),
            stream.map(|line| line.map_err(std::io::Error::other)),
        );
        let connection = Client
            .v1()
            .name("test")
            .on_receive_request(
                async |_: TestFormRequest, responder, _cx| {
                    let (tx, mut rx) = mpsc::channel(1);
                    let permit = tx.try_reserve().unwrap();
                    rx.close();
                    assert!(rx.try_recv().is_err());
                    let form = RoutedForm {
                        tool_call_id: None,
                        message: String::new(),
                        schema: serde_json::value::to_raw_value(&()).unwrap(),
                        charge: FormCharge::reserve(&Arc::default(), 1).unwrap(),
                        id_bytes: 1,
                        validator_bytes: 0,
                    };
                    permit.send(Inbound::Form(Box::new(form), responder.into_raw().into()));
                    drop(rx);
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_with(transport, async |cx| {
                cx.incoming_closed().await;
                Ok(())
            });
        let exchange = async move {
            let mut peer = Framed::new(peer, LinesCodec::new());
            peer.send(r#"{"jsonrpc":"2.0","method":"elicitation/create","id":73,"params":{}}"#)
                .await
                .unwrap();
            let response: serde_json::Value =
                serde_json::from_str(&peer.next().await.unwrap().unwrap()).unwrap();
            assert_eq!(
                response,
                serde_json::json!({"jsonrpc":"2.0","id":73,"result":{"action":"cancel"}})
            );
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(connection, exchange)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[test]
    fn form_budget_includes_an_in_limit_request_id() {
        let router = router();
        let (tx, _rx) = mpsc::channel(8);
        router.register("session", tx, noop(), noop()).unwrap();
        let route = router.lookup("session").unwrap();
        let mut params = serde_json::json!({
            "mode": "form", "sessionId": "session", "message": "Question",
            "requestedSchema": {"type":"object", "properties":{"text":{"type":"string"}}},
            "padding": ""
        });
        params["padding"] = "x"
            .repeat(1024 * 1024 - params.to_string().len() - 16)
            .into();
        let dispatch = |id| {
            Router::prepare_form(
                params.clone(),
                form_id_bytes(&id).unwrap(),
                true,
                Some(route.clone()),
            )
        };

        assert!(matches!(
            dispatch(serde_json::from_value(serde_json::json!("x".repeat(254))).unwrap()),
            Err(detail) if detail.contains("budget")
        ));
        assert_eq!(*route.form_bytes.lock(), 0);
        assert!(matches!(
            dispatch(serde_json::from_str("1").unwrap()),
            Ok(Some(_))
        ));
    }

    #[tokio::test]
    async fn stages_while_new_is_pending_and_delivers_in_order_at_cutover() {
        let router = router();
        let end = Instant::now() + Duration::from_secs(2);
        let (neighbor, mut existing) = mpsc::channel(8);
        router
            .register("existing", neighbor, noop(), noop())
            .unwrap();
        let guard = router.begin_new(end, None).await.unwrap();
        router.route_update("s1", update(1)).await;
        router.route_update("existing", update(8)).await;
        router.route_update("s1", update(2)).await;
        router.route_update("other", update(9)).await;
        let (tx, mut rx) = mpsc::channel(8);
        router.register("s1", tx, noop(), noop()).unwrap();
        assert!(rx.try_recv().is_err());
        assert!(existing.try_recv().is_err());
        guard.finish(end).await.unwrap();
        router.route_update("existing", update(10)).await;
        assert!(matches!(rx.try_recv(), Ok(Inbound::Update(value)) if value == update(1)));
        assert!(matches!(rx.try_recv(), Ok(Inbound::Update(value)) if value == update(2)));
        assert!(matches!(existing.try_recv(), Ok(Inbound::Update(value)) if value == update(8)));
        assert!(matches!(existing.try_recv(), Ok(Inbound::Update(value)) if value == update(10)));
        assert!(router.inner.lock().staged.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_backed_up_inbox_after_a_prompt_reply_keeps_the_stall_limit() {
        let stall = Duration::from_secs(10);
        let router = Arc::new(Router::new(stall));
        let end = Instant::now() + Duration::from_secs(120);
        let guard = router.begin_new(end, None).await.unwrap();
        router.route_update("new", update(1)).await;
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Inbound::Update(update(0))).unwrap();
        router.register("new", tx, noop(), noop()).unwrap();
        let mut finish = std::pin::pin!(guard.finish(end));
        assert!(futures::poll!(&mut finish).is_pending());
        tokio::time::advance(stall + Duration::from_secs(1)).await;
        rx.try_recv().unwrap();
        assert!(
            matches!(finish.await, Err(fleet_harness::HarnessError::Timeout(_))),
            "handoff refuses a permit that becomes ready after the stall cutoff"
        );
    }

    #[tokio::test]
    async fn provisional_request_routing_keeps_registered_peers() {
        let router = router();
        let end = Instant::now() + Duration::from_secs(2);
        let (peer, _peer_inbox) = mpsc::channel(1);
        let peer = router.register("peer", peer, noop(), noop()).unwrap();
        let stage = router.begin_new(end, None).await.unwrap();
        let (target, _target_inbox) = mpsc::channel(1);
        let target = router.register("target", target, noop(), noop()).unwrap();
        assert_eq!(
            router.ingress_route("peer").map(|route| route.token),
            Some(peer.token)
        );
        assert!(router.ingress_route("unregistered").is_none());
        assert!(router.ingress_route("target").is_none());
        stage.finish(end).await.unwrap();
        assert_eq!(
            router.ingress_route("target").map(|route| route.token),
            Some(target.token)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn provisional_cutover_cannot_succeed_after_the_window_expires() {
        let router = router();
        let end = Instant::now() + router.stall_timeout() * 2;
        let stage = router.begin_fork(end, None).await.unwrap();
        tokio::time::advance(router.stall_timeout()).await;
        assert!(matches!(
            stage.finish(end).await,
            Err(fleet_harness::HarnessError::Timeout(_))
        ));
    }

    #[tokio::test]
    async fn unknown_session_without_pending_new_is_dropped() {
        let router = router();
        router.route_update("ghost", update(1)).await;
        assert!(router.inner.lock().staged.is_none());
    }

    #[tokio::test]
    async fn an_aborted_provisional_window_preserves_staged_neighbor_updates() {
        let router = router();
        let end = Instant::now() + Duration::from_secs(2);
        let (neighbor, mut existing) = mpsc::channel(8);
        router
            .register("existing", neighbor, noop(), noop())
            .unwrap();
        let guard = router.begin_new(end, None).await.unwrap();
        router.route_update("existing", update(1)).await;
        for number in 0..STAGE_MAX_UPDATES {
            router.route_update("unpublished", update(number)).await;
        }
        assert!(guard.confirm_ingress().is_err());
        assert!(existing.try_recv().is_err());
        drop(guard);
        assert!(matches!(
            tokio::time::timeout_at(end, existing.recv()).await,
            Ok(Some(Inbound::Update(value))) if value == update(1)
        ));
    }

    #[tokio::test]
    async fn idle_neighbor_overflow_fails_the_provisional_window() {
        let router = router();
        let end = Instant::now() + Duration::from_secs(2);
        let (neighbor, mut existing) = mpsc::channel(8);
        router
            .register("existing", neighbor, noop(), noop())
            .unwrap();
        let lost = Arc::new(AtomicUsize::new(0));
        let called = Arc::clone(&lost);
        let guard = router
            .begin_new(
                end,
                Some(Arc::new(move || {
                    called.fetch_add(1, Ordering::Relaxed);
                })),
            )
            .await
            .unwrap();
        for number in 0..STAGE_MAX_UPDATES {
            router.route_update("new", update(number)).await;
        }
        router.route_update("existing", update(42)).await;
        assert!(existing.try_recv().is_err());
        assert!(guard.finish(end).await.is_err());
        assert_eq!(lost.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn registered_session_receives_directly() {
        let router = router();
        let (tx, mut rx) = mpsc::channel(8);
        let reg = router.register("s", tx, noop(), noop()).unwrap();
        router.route_update("s", update(1)).await;
        assert!(matches!(rx.recv().await, Some(Inbound::Update(u)) if u == update(1)));
        router.unregister("s", reg.token);
        router.route_update("s", update(2)).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_live_route_is_never_overwritten() {
        let router = Router::with_claims(Duration::from_secs(1), Arc::new(WireClaims::new()));
        let (tx1, mut rx1) = mpsc::channel(8);
        let first = router.register("s", tx1, noop(), noop()).unwrap();
        let (tx2, _rx2) = mpsc::channel(8);
        assert!(
            router.register("s", tx2, noop(), noop()).is_err(),
            "duplicate native ids are refused"
        );
        router.route_update("s", update(1)).await;
        assert!(matches!(rx1.recv().await, Some(Inbound::Update(_))));
        drop(rx1);
        router.unregister("s", first.token);
        let (tx3, _rx3) = mpsc::channel(8);
        assert!(router.register("s", tx3, noop(), noop()).is_err());
    }

    #[test]
    fn r4_retained_close_reservations_bound_registration_by_count_and_bytes() {
        for (count, width) in [(1024, 4), (2, 512 * 1024)] {
            let router = router();
            let hold = |id: &str| {
                let (tx, _rx) = mpsc::channel(1);
                let registration = router.register(id, tx, noop(), noop()).unwrap();
                router.reserve_close(id, registration.token).unwrap()
            };
            let id = |index: usize| {
                let suffix = index.to_string();
                "0".repeat(width - suffix.len()) + &suffix
            };
            let _reservations: Vec<_> = (0..count).map(|index| hold(&id(index))).collect();
            let (tx, _rx) = mpsc::channel(1);
            assert!(router.register("new", tx.clone(), noop(), noop()).is_err());
            assert!(router.register(&id(0), tx, noop(), noop()).is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn r4_close_reservation_releases_a_waiting_delivery() {
        let router = router();
        let (blocked, mut inbox) = mpsc::channel(1);
        let route = router.register("closing", blocked, noop(), noop()).unwrap();
        let (healthy, mut peer) = mpsc::channel(1);
        router.register("healthy", healthy, noop(), noop()).unwrap();
        router.route_update("closing", update(1)).await;
        let delivery = router.route_update("closing", update(2));
        tokio::pin!(delivery);
        assert!(futures::poll!(&mut delivery).is_pending());

        let _reservation = router.reserve_close("closing", route.token).unwrap();
        assert!(futures::poll!(&mut delivery).is_ready());
        assert!(
            futures::poll!(std::pin::pin!(router.route_update("closing", update(3)))).is_ready()
        );
        router.route_update("healthy", update(4)).await;
        assert!(matches!(peer.try_recv(), Ok(Inbound::Update(msg)) if msg == update(4)));
        assert!(matches!(inbox.try_recv(), Ok(Inbound::Update(msg)) if msg == update(1)));
        assert!(inbox.try_recv().is_err());
        assert_eq!(router.stalled_routes(), 0);
    }

    #[tokio::test]
    async fn a_stalled_route_is_dropped_after_the_timeout_without_blocking_others() {
        let router = Arc::new(Router::new(Duration::from_millis(100)));
        let fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let on_stall: LossAction = {
            let fired = Arc::clone(&fired);
            Arc::new(move || {
                fired.fetch_add(1, Ordering::SeqCst);
            })
        };
        let (stuck_tx, _stuck_rx) = mpsc::channel(1);
        router
            .register("stuck", stuck_tx, on_stall, noop())
            .unwrap();
        let (live_tx, mut live_rx) = mpsc::channel(8);
        router.register("live", live_tx, noop(), noop()).unwrap();

        let started = std::time::Instant::now();
        router.route_update("stuck", update(1)).await; // fills the inbox
        router.route_update("stuck", update(2)).await; // stalls, then drops the route
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(router.stalled_routes(), 1);
        assert_eq!(fired.load(Ordering::SeqCst), 1);

        // Later traffic for the dropped route is discarded instantly.
        let again = std::time::Instant::now();
        router.route_update("stuck", update(3)).await;
        assert!(again.elapsed() < Duration::from_millis(50));
        assert_eq!(fired.load(Ordering::SeqCst), 1, "fires once");

        router.route_update("live", update(9)).await;
        assert!(matches!(live_rx.recv().await, Some(Inbound::Update(_))));
    }
}
