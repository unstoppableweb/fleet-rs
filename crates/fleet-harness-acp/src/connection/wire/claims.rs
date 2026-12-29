use std::collections::{HashMap, hash_map::Entry as MapEntry};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use agent_client_protocol::v1::schema::{
    CreateElicitationResponse, ElicitationAction, RequestPermissionOutcome,
    RequestPermissionResponse, ToolCallId,
};
use agent_client_protocol::{
    Error, JsonRpcNotification, RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcNotification,
    RawJsonRpcParams, RawJsonRpcResponse, TransportFrame,
};
use fleet_harness::HarnessError;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{Notify, OwnedSemaphorePermit, mpsc};
use tokio::time::Instant;

use crate::pool::NativeClaim;
use crate::router::{MAX_BOUND_ID_BYTES, MAX_BOUND_IDS};

use super::{Entry, Frame, ReplayTruncated, RouteOverflow};

pub(super) const MAX_LIVE_CLAIMS: usize = 1024;
pub(super) const MAX_ID_BYTES: usize = super::super::MAX_LINE_BYTES;
pub(super) const REFUSAL_CLAIMS: usize = 16;
pub(super) const PERMISSION: &str = "session/request_permission";
const DISPATCH: &str = "_fleet/permission_dispatch";

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(super) struct Token(i64);

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "_fleet/permission_dispatch")]
pub(crate) struct PermissionDispatch {
    claim: i64,
    request: Option<Value>,
}

impl PermissionDispatch {
    fn frame(token: Token, request: Value) -> TransportFrame {
        TransportFrame::Single(RawJsonRpcMessage::Notification(RawJsonRpcNotification {
            method: DISPATCH.into(),
            params: Some(RawJsonRpcParams::Object(Map::from_iter([
                ("claim".into(), Value::from(token.0)),
                ("request".into(), request),
            ]))),
        }))
    }

    pub(crate) fn dispatch_with_notice(
        self,
        claims: &Arc<Claims>,
        interrupted: impl FnOnce(&Value, u64),
    ) -> Option<(Value, PermissionReply)> {
        let token = Token(self.claim);
        if let Some(request) = self.request {
            match claims.open_permission(token)? {
                DispatchedClaim::Pending(reply) => Some((request, reply)),
                DispatchedClaim::Interrupted(route) => {
                    interrupted(&request, route);
                    None
                }
            }
        } else {
            claims.cancel_permission(token);
            None
        }
    }

    #[cfg(test)]
    pub(super) fn dispatch(self, claims: &Arc<Claims>) -> Option<(Value, PermissionReply)> {
        self.dispatch_with_notice(claims, |_, _| {})
    }
}

enum DispatchedClaim {
    Pending(PermissionReply),
    Interrupted(u64),
}

pub(crate) struct PermissionReply {
    claims: Arc<Claims>,
    token: Option<Token>,
    pub(crate) withdrawn: Arc<AtomicBool>,
    pub(crate) route: Option<u64>,
    pub(crate) over_budget: bool,
}

type PermissionResult = Result<RequestPermissionResponse, Error>;

fn cancelled() -> RequestPermissionResponse {
    RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled)
}

impl PermissionReply {
    pub(crate) fn bind(&self, generation: Option<u64>, tool: &ToolCallId) {
        if let (Some(token), Some(route)) = (self.token, self.route) {
            self.claims.bind(token, route, generation, tool);
        }
    }

    pub(crate) fn hold(&self) -> bool {
        let mut live = self.claims.live.lock();
        let Some(claim) = self.token.and_then(|token| live.by_token.get_mut(&token)) else {
            return false;
        };
        if claim.owner != Owner::PermissionDispatched {
            return false;
        }
        claim.owner = Owner::PermissionHeld { cancelled: false };
        true
    }

    pub(crate) fn publish_batch(mut replies: impl Iterator<Item = (Self, PermissionResult)>) {
        let Some((mut first, result)) = replies.next() else {
            return;
        };
        let claims = Arc::clone(&first.claims);
        let first = first
            .token
            .take()
            .map(|token| PreparedReply::permission(token, result));
        let following = replies.filter_map(|(mut reply, result)| {
            debug_assert!(Arc::ptr_eq(&reply.claims, &claims));
            reply
                .token
                .take()
                .map(|token| PreparedReply::permission(token, result))
        });
        let _ = Claims::publish_batch(&mut claims.live.lock(), first.into_iter().chain(following));
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        !self
            .token
            .is_some_and(|token| self.claims.permission_pending(token))
    }

    pub(crate) fn respond(mut self, outcome: PermissionResult) -> Result<(), Error> {
        let token = self.token.take().ok_or_else(Error::request_cancelled)?;
        self.claims.publish(token, outcome)
    }

    pub(crate) fn respond_automatic(
        &mut self,
        outcome: RequestPermissionOutcome,
    ) -> Result<bool, Error> {
        let token = self.token.ok_or_else(Error::request_cancelled)?;
        let mut live = self.claims.live.lock();
        if live.lost {
            return Err(Error::internal_error());
        }
        let claim = live
            .by_token
            .get(&token)
            .filter(|claim| claim.owner == Owner::PermissionDispatched)
            .ok_or_else(Error::request_cancelled)?;
        if claim
            .key
            .as_ref()
            .filter(|key| key.generation.is_some())
            .and_then(|key| live.tools.get(key))
            .is_none_or(|tool| tool.revoked)
        {
            return Ok(false);
        }
        Claims::publish_one(
            &mut live,
            token,
            Ok(RequestPermissionResponse::new(outcome)),
        )?;
        self.token = None;
        Ok(true)
    }
}

impl Drop for PermissionReply {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            let _ = self.claims.publish(token, Ok(cancelled()));
        }
    }
}

pub(super) struct PreparedReply {
    token: Token,
    result: ReplyResult,
}

enum ReplyResult {
    Permission(PermissionResult),
    FormCancelled,
}

impl PreparedReply {
    fn permission(token: Token, result: PermissionResult) -> Self {
        Self {
            token,
            result: ReplyResult::Permission(result),
        }
    }

    pub(super) fn into_frame(self, id: RawJsonRpcId) -> TransportFrame {
        let result = match self.result {
            ReplyResult::Permission(result) => result
                .and_then(|reply| serde_json::to_value(reply).map_err(Error::into_internal_error)),
            ReplyResult::FormCancelled => {
                serde_json::to_value(CreateElicitationResponse::new(ElicitationAction::Cancel))
                    .map_err(Error::into_internal_error)
            }
        };
        TransportFrame::Single(RawJsonRpcMessage::response(id, result))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum WriteClaim {
    None,
    Release(Token),
}

#[derive(PartialEq, Eq)]
enum OutboundState {
    Queued,
    Writing,
    Responded,
    Suppressed,
}

struct OutboundRequest {
    state: OutboundState,
    route: Option<u64>,
    load_replay: Option<Arc<str>>,
}

pub(super) struct MatchedResponse {
    pub(super) route: Option<u64>,
    pub(super) truncation: Option<ReplayTruncated>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Owner {
    Sdk,
    SdkForm,
    SdkWriting,
    PermissionIngress,
    PermissionInterrupted,
    PermissionDispatched,
    PermissionHeld { cancelled: bool },
    PermissionPublished,
    ProvisionalCancellation,
    ProvisionalRefusal,
}

impl Owner {
    fn is_sdk(self) -> bool {
        matches!(self, Self::Sdk | Self::SdkForm)
    }

    fn pending_permission(self) -> bool {
        matches!(
            self,
            Self::PermissionIngress
                | Self::PermissionInterrupted
                | Self::PermissionDispatched
                | Self::PermissionHeld { .. }
        )
    }
}

struct Claim {
    id: Arc<RawJsonRpcId>,
    owner: Owner,
    route: Option<u64>,
    credit: Option<RouteScope>,
    key: Option<PermissionKey>,
    over_budget: bool,
    withdrawn: Option<Arc<AtomicBool>>,
}

#[derive(Clone)]
pub(super) struct RouteScope {
    pub(super) session: Arc<str>,
    pub(super) token: u64,
}

pub(super) enum RouteIngress {
    Deliver,
    Sealed,
    Replay,
    DiscardReplay,
}

enum Admission {
    Ignored,
    Claimed(Token, bool),
    Overflow(RouteScope),
    WaitForCancellation(Token),
}

pub(super) enum Ingress {
    Ignored,
    ForSdk(TransportFrame),
    WaitForCancellation(Token),
}

#[derive(Default)]
struct ClaimCredit {
    count: usize,
    bytes: usize,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct PermissionKey {
    route: u64,
    generation: Option<u64>,
    tool: ToolCallId,
}

#[derive(Default)]
struct ToolClaims {
    count: usize,
    revoked: bool,
}

#[derive(Clone, Copy)]
struct RouteAdmission {
    token: u64,
    state: RouteState,
    attached: bool,
    /// The agent sent a request since the last prompt, whatever Fleet answers to it.
    asked: bool,
    load_replay: LoadReplay,
}

#[derive(Clone, Copy)]
enum LoadReplay {
    Pending { discard: bool },
    Active { discard: bool, dropped: usize },
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteState {
    Open,
    Interrupted,
    Closed,
    Overloaded,
}

impl RouteState {
    fn is_strictly_sealed(self) -> bool {
        matches!(self, Self::Closed | Self::Overloaded)
    }
}

#[derive(Default)]
struct Live {
    sealed: bool,
    wait_for_peer_eof: bool,
    lost: bool,
    next: i64,
    by_wire: HashMap<Arc<RawJsonRpcId>, Token>,
    outbound_requests: HashMap<RawJsonRpcId, OutboundRequest>,
    by_token: HashMap<Token, Claim>,
    tools: HashMap<PermissionKey, ToolClaims>,
    routes: HashMap<Arc<str>, RouteAdmission>,
    native_owners: HashMap<u64, Arc<NativeClaim>>,
    bound_id_bytes: usize,
    binding_full: bool,
    outbound_full: bool,
    credit: HashMap<Option<u64>, ClaimCredit>,
    writer: Option<mpsc::UnboundedSender<Entry>>,
    provisional: Option<Provisional>,
}

struct Provisional {
    first_target_token: u64,
    replies: Option<Vec<PreparedReply>>,
}

impl Live {
    fn route(&mut self, session: &str, token: u64) -> Option<&mut RouteAdmission> {
        if self.sealed || self.lost {
            return None;
        }
        self.routes.get_mut(session).filter(|route| {
            route.token == token && route.attached && !route.state.is_strictly_sealed()
        })
    }
}

pub(crate) struct Claims {
    live: Mutex<Live>,
    placement_changed: Notify,
    overload_started: OnceLock<Instant>,
    overload_drain: Notify,
    pooled_slots: Option<usize>,
}

impl Claims {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::for_slots(1)
    }

    pub(crate) fn for_slots(slots: usize) -> Self {
        Self::with_slots((slots > 1).then_some(slots))
    }

    fn with_slots(pooled_slots: Option<usize>) -> Self {
        Self {
            live: Mutex::default(),
            placement_changed: Notify::new(),
            overload_started: OnceLock::new(),
            overload_drain: Notify::new(),
            pooled_slots,
        }
    }

    pub(super) fn pooled_slots(&self) -> Option<usize> {
        self.pooled_slots
    }

    pub(super) fn is_draining_overload(&self) -> bool {
        self.overload_started.get().is_some()
    }

    pub(crate) async fn overload_started(&self) -> Instant {
        loop {
            if let Some(started) = self.overload_started.get() {
                return *started;
            }
            self.overload_drain.notified().await;
        }
    }

    fn retire(&self, live: &mut Live, cause: &'static str) -> Error {
        self.overload_started.get_or_init(Instant::now);
        live.sealed = true;
        Self::flush_provisional(live, false);
        Self::fail_pending(live, None, cause);
        self.overload_drain.notify_one();
        Error::new(-32000, cause)
    }

    pub(super) fn attach_writer(&self, writer: mpsc::UnboundedSender<Entry>) {
        self.live.lock().writer = Some(writer);
    }

    pub(super) fn detach_writer(&self) {
        self.live.lock().writer.take();
    }

    pub(crate) fn seal(&self) {
        let mut live = self.live.lock();
        Self::seal_locked(&mut live);
    }

    pub(crate) fn begin_provisional(&self, first_target_token: u64) {
        let mut live = self.live.lock();
        if !live.sealed && !live.lost {
            live.provisional = Some(Provisional {
                first_target_token,
                replies: Some(Vec::new()),
            });
        }
    }

    pub(crate) fn provisional_faulted(&self) -> bool {
        self.live
            .lock()
            .provisional
            .as_ref()
            .is_some_and(|window| window.replies.is_none())
    }

    pub(crate) fn end_provisional(&self, committed: bool) -> bool {
        Self::flush_provisional(&mut self.live.lock(), committed)
    }

    pub(super) async fn wait_fault_refusal_written(&self, token: Token) {
        loop {
            let written = self.placement_changed.notified();
            if !self.live.lock().by_token.contains_key(&token) {
                return;
            }
            written.await;
        }
    }

    fn flush_provisional(live: &mut Live, committed: bool) -> bool {
        match live.provisional.take() {
            Some(Provisional { replies: None, .. }) => false,
            Some(Provisional {
                replies: Some(replies),
                ..
            }) => {
                let _ = Self::publish_provisional(live, replies, committed);
                true
            }
            None => true,
        }
    }

    fn publish_provisional(
        live: &mut Live,
        replies: impl IntoIterator<Item = PreparedReply>,
        committed: bool,
    ) -> Result<(), Error> {
        Self::publish_batch(
            live,
            replies.into_iter().map(|mut reply| {
                if !committed && matches!(&reply.result, ReplyResult::Permission(Err(_))) {
                    reply.result = ReplyResult::FormCancelled;
                }
                reply
            }),
        )
    }

    pub(crate) fn seal_for_stop(&self) {
        let mut live = self.live.lock();
        if !live.sealed && !live.lost {
            live.wait_for_peer_eof = true;
        }
        Self::seal_locked(&mut live);
    }

    pub(super) fn waits_for_peer_eof(&self) -> bool {
        self.live.lock().wait_for_peer_eof
    }

    fn seal_locked(live: &mut Live) {
        if live.sealed || live.lost {
            return;
        }
        live.sealed = true;
        Self::flush_provisional(live, false);
        Self::sweep(live, None);
    }

    pub(super) fn frame_route(
        &self,
        frame: &mut TransportFrame,
    ) -> Option<(RouteScope, RouteIngress)> {
        let params = match frame {
            TransportFrame::Single(RawJsonRpcMessage::Request(request)) => &request.params,
            TransportFrame::Single(RawJsonRpcMessage::Notification(notification)) => {
                if let Some(id) = cancellation_id(&notification.method, &mut notification.params)
                    && let Ok(id) = RawJsonRpcId::deserialize(&*id)
                {
                    let live = self.live.lock();
                    let claim = live.by_token.get(live.by_wire.get(&id)?)?;
                    let scope = claim.credit.as_ref()?;
                    let sealed = live.routes.get(&scope.session).is_some_and(|route| {
                        route.token == scope.token && route.state.is_strictly_sealed()
                    });
                    let disposition = if live.sealed || sealed {
                        RouteIngress::Sealed
                    } else {
                        RouteIngress::Deliver
                    };
                    return Some((scope.clone(), disposition));
                }
                &notification.params
            }
            _ => return None,
        };
        let name = session_id(params.as_ref())?;
        let live = self.live.lock();
        let (session, route) = live.routes.get_key_value(name)?;
        let disposition = if live.sealed || route.state.is_strictly_sealed() {
            RouteIngress::Sealed
        } else if let LoadReplay::Active { discard, .. } = route.load_replay
            && discardable_replay(frame)
        {
            if discard {
                RouteIngress::DiscardReplay
            } else {
                RouteIngress::Replay
            }
        } else {
            RouteIngress::Deliver
        };
        Some((
            RouteScope {
                session: Arc::clone(session),
                token: route.token,
            },
            disposition,
        ))
    }

    fn unattributed_refusal_credit_full(live: &Live, id: &RawJsonRpcId) -> bool {
        live.credit.get(&None).is_some_and(|credit| {
            credit.count >= MAX_LIVE_CLAIMS + REFUSAL_CLAIMS
                || credit.bytes + id_bytes(id) > 2 * MAX_ID_BYTES
        })
    }

    pub(super) fn refuse_unrouted(&self, frame: &TransportFrame) -> Result<(), Error> {
        let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame else {
            return Ok(());
        };
        let mut live = self.live.lock();
        if live.sealed || live.lost || live.by_wire.contains_key(&request.id) {
            return Ok(());
        }
        let owner = match request.method.as_ref() {
            "elicitation/create" => Owner::SdkForm,
            PERMISSION => Owner::PermissionIngress,
            _ => Owner::Sdk,
        };
        Self::publish_unattributed_refusal(&mut live, &request.id, owner)
    }

    pub(super) fn overflow_ingress(
        &self,
        scope: &RouteScope,
        frame: &TransportFrame,
    ) -> Result<bool, Error> {
        let id = match frame {
            TransportFrame::Single(RawJsonRpcMessage::Request(request)) => Some(&request.id),
            _ => None,
        };
        self.overflow_route(
            &mut self.live.lock(),
            scope,
            id,
            "ACP route ingress budget exhausted",
        )
    }

    pub(crate) fn placement_retired(&self) -> bool {
        let live = self.live.lock();
        live.binding_full || live.outbound_full
    }

    pub(crate) fn retire_bindings(&self) {
        self.live.lock().binding_full = true;
        self.placement_changed.notify_waiters();
    }

    pub(crate) async fn wait_placement_retired(&self) {
        let changed = self.placement_changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if !self.placement_retired() {
            changed.await;
        }
    }

    pub(crate) async fn drain_saturated_outbound(&self) {
        loop {
            let changed = self.placement_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let live = self.live.lock();
                if !live.outbound_full || live.outbound_requests.is_empty() {
                    return;
                }
            }
            changed.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn attached(&self, session: &str) -> bool {
        let live = self.live.lock();
        !live.lost && live.routes.get(session).is_some_and(|route| route.attached)
    }

    pub(crate) fn has_bound(&self, session: &str) -> bool {
        self.live.lock().routes.contains_key(session)
    }

    pub(crate) fn with_placement(
        &self,
        session: Option<&str>,
        reserve: impl FnOnce() -> bool,
    ) -> bool {
        let live = self.live.lock();
        !live.sealed
            && !live.lost
            && !live.binding_full
            && !live.outbound_full
            && session.is_none_or(|id| !live.routes.contains_key(id))
            && reserve()
    }

    #[cfg(test)]
    pub(crate) fn register_route(&self, session: Arc<str>, token: u64) -> Result<(), ()> {
        self.register_owned_route(session, token, None, false)
    }

    pub(crate) fn register_owned_route(
        &self,
        session: Arc<str>,
        token: u64,
        native: Option<Arc<NativeClaim>>,
        discard_load_replay: bool,
    ) -> Result<(), ()> {
        let mut live = self.live.lock();
        if live.sealed || live.lost || live.binding_full || live.routes.contains_key(&session) {
            return Err(());
        }
        let bytes = live.bound_id_bytes + session.len();
        if bytes > MAX_BOUND_ID_BYTES {
            live.binding_full = true;
            self.placement_changed.notify_waiters();
            return Err(());
        }
        live.routes.insert(
            session,
            RouteAdmission {
                token,
                state: RouteState::Open,
                attached: true,
                asked: false,
                load_replay: LoadReplay::Pending {
                    discard: discard_load_replay || self.pooled_slots.is_some(),
                },
            },
        );
        if let Some(native) = native {
            native.mark_bound();
            live.native_owners.insert(token, native);
        }
        live.bound_id_bytes = bytes;
        live.binding_full = bytes == MAX_BOUND_ID_BYTES || live.routes.len() == MAX_BOUND_IDS;
        if live.binding_full {
            self.placement_changed.notify_waiters();
        }
        Ok(())
    }

    pub(crate) fn with_live_route<T>(
        &self,
        session: &str,
        token: u64,
        run: impl FnOnce() -> T,
    ) -> Option<T> {
        self.live.lock().route(session, token).map(|_| run())
    }

    pub(crate) fn commit_prompt(
        &self,
        id: &RawJsonRpcId,
        session: &str,
        token: u64,
        original: Option<&RawJsonRpcId>,
        run: impl FnOnce() -> Result<(), HarnessError>,
    ) -> Result<(), HarnessError> {
        let mut live = self.live.lock();
        if !live.outbound_requests.get(id).is_some_and(|request| {
            request.state == OutboundState::Queued && request.route == Some(token)
        }) {
            return Err(HarnessError::Closed);
        }
        if let Some(original) = original
            && !live.outbound_requests.get(original).is_some_and(|request| {
                request.state == OutboundState::Writing && request.route == Some(token)
            })
        {
            return Err(HarnessError::Busy);
        }
        let route = live.route(session, token).ok_or(HarnessError::Closed)?;
        if original.is_some() && route.state != RouteState::Open {
            return Err(HarnessError::Busy);
        }
        run()?;
        if route.state == RouteState::Interrupted {
            route.state = RouteState::Open;
        }
        route.asked &= original.is_some();
        Ok(())
    }

    pub(crate) fn asked(&self, session: &str) -> bool {
        let live = self.live.lock();
        live.routes.get(session).is_some_and(|route| route.asked)
    }

    #[cfg(test)]
    pub(crate) fn open_route(&self, session: &str, token: u64) {
        if let Some(route) = self
            .live
            .lock()
            .routes
            .get_mut(session)
            .filter(|route| route.token == token && route.state == RouteState::Interrupted)
        {
            route.state = RouteState::Open;
        }
    }

    pub(crate) fn interrupt_route(&self, session: &str, token: u64) {
        self.set_route_seal(session, token, RouteState::Interrupted);
    }

    pub(crate) fn seal_route(&self, session: &str, token: u64) {
        self.set_route_seal(session, token, RouteState::Closed);
    }

    fn set_route_seal(&self, session: &str, token: u64, state: RouteState) {
        let mut live = self.live.lock();
        let Some(route) = live.routes.get_mut(session).filter(|route| {
            route.token == token && !route.state.is_strictly_sealed() && route.state != state
        }) else {
            return;
        };
        route.state = state;
        Self::sweep(&mut live, Some(token));
    }

    pub(crate) fn release_route(&self, session: &str, token: u64) {
        let mut live = self.live.lock();
        let lost = live.lost;
        if let Some(route) = live
            .routes
            .get_mut(session)
            .filter(|route| route.token == token && route.attached)
        {
            route.state = RouteState::Closed;
            route.attached = false;
            let native = if lost {
                None
            } else {
                live.native_owners.remove(&token)
            };
            Self::sweep(&mut live, Some(token));
            drop(live);
            drop(native);
        }
    }

    fn sweep(live: &mut Live, route: Option<u64>) {
        let mut replies: Vec<_> = live
            .by_token
            .iter()
            .filter(|(_, claim)| {
                (claim.owner.pending_permission() || claim.owner == Owner::SdkForm)
                    && (route.is_none() || claim.route == route)
            })
            .map(|(token, claim)| {
                if claim.owner == Owner::SdkForm {
                    PreparedReply {
                        token: *token,
                        result: ReplyResult::FormCancelled,
                    }
                } else {
                    PreparedReply::permission(*token, Ok(cancelled()))
                }
            })
            .collect();
        replies.sort_unstable_by_key(|reply| reply.token.0);
        let _ = Self::publish_batch(live, replies);
    }

    fn fail_pending(live: &mut Live, route: Option<u64>, cause: &'static str) {
        let mut tokens: Vec<_> = live
            .by_token
            .iter_mut()
            .filter_map(|(token, claim)| {
                if (route.is_none() || route == claim.route)
                    && (claim.owner.pending_permission() || claim.owner.is_sdk())
                {
                    claim.owner = Owner::PermissionIngress;
                    Some(*token)
                } else {
                    None
                }
            })
            .collect();
        tokens.sort_unstable_by_key(|token| token.0);
        let _ = Self::publish_batch(
            live,
            tokens
                .into_iter()
                .map(|token| PreparedReply::permission(token, Err(Error::new(-32000, cause)))),
        );
    }

    #[cfg(test)]
    pub(super) fn claim(&self, id: &RawJsonRpcId) -> Result<Option<Token>, Error> {
        Ok(match self.admit(id, Owner::Sdk, None, None)? {
            Admission::Claimed(token, _) => Some(token),
            _ => None,
        })
    }

    fn refuse_route_registered_after_classification(
        live: &mut Live,
        id: &RawJsonRpcId,
        owner: Owner,
    ) -> Result<Admission, Error> {
        Self::publish_unattributed_refusal(live, id, owner)?;
        Ok(Admission::Ignored)
    }

    fn publish_unattributed_refusal(
        live: &mut Live,
        id: &RawJsonRpcId,
        owner: Owner,
    ) -> Result<(), Error> {
        if Self::unattributed_refusal_credit_full(live, id) {
            // Exhausted unattributed reply credit drops the request without
            // changing a route or the connection.
            return Ok(());
        }

        let (claim_owner, result) = match owner {
            Owner::SdkForm => (Owner::SdkForm, ReplyResult::FormCancelled),
            Owner::PermissionIngress => (
                Owner::PermissionIngress,
                ReplyResult::Permission(Ok(cancelled())),
            ),
            Owner::Sdk => (
                Owner::PermissionIngress,
                ReplyResult::Permission(Err(Error::request_cancelled())),
            ),
            _ => return Ok(()),
        };
        let token = Self::insert_claim(live, id, claim_owner, None, None, true)?;
        Self::publish_batch(live, [PreparedReply { token, result }])?;
        Ok(())
    }

    fn admit(
        &self,
        id: &RawJsonRpcId,
        owner: Owner,
        session: Option<&str>,
        scope: Option<RouteScope>,
    ) -> Result<Admission, Error> {
        let bytes = id_bytes(id);
        let mut live = self.live.lock();
        if live.sealed || live.lost || live.by_wire.contains_key(id) {
            return Ok(Admission::Ignored);
        }
        if let Some(route) = session.and_then(|session| live.routes.get_mut(session)) {
            route.asked = true;
        }
        let registered_route = session.and_then(|session| live.routes.get(session).copied());
        // Keep unclassified requests unattributed; see ARCHITECTURE.md's Ingress accounting table.
        let (route, scope) = match (registered_route, scope) {
            (Some(route), Some(scope))
                if session == Some(scope.session.as_ref()) && route.token == scope.token =>
            {
                (Some(route), Some(scope))
            }
            (Some(_), None) => {
                return Self::refuse_route_registered_after_classification(&mut live, id, owner);
            }
            (None, None) => (None, None),
            _ => return Ok(Admission::Ignored),
        };
        if route.is_none()
            && scope.is_none()
            && matches!(owner, Owner::SdkForm | Owner::PermissionIngress)
        {
            Self::publish_unattributed_refusal(&mut live, id, owner)?;
            return Ok(Admission::Ignored);
        }
        let strictly_sealed = route.is_some_and(|route| route.state.is_strictly_sealed());
        if !strictly_sealed
            && matches!(owner, Owner::SdkForm | Owner::PermissionIngress)
            && live.provisional.as_ref().is_some_and(|provisional| {
                route.is_some_and(|route| route.token >= provisional.first_target_token)
            })
        {
            Self::publish_unattributed_refusal(&mut live, id, owner)?;
            return Ok(Admission::Ignored);
        }
        let scope = scope.filter(|_| !strictly_sealed || route.is_some_and(|route| route.attached));
        let (count, charged) = live
            .credit
            .get(&scope.as_ref().map(|scope| scope.token))
            .map_or((0, 0), |credit| (credit.count, credit.bytes));
        let limit = if scope.is_some() {
            super::route_limits(self.pooled_slots).1
        } else {
            MAX_ID_BYTES
        };
        let total_bytes = charged + bytes;
        if strictly_sealed
            && live.provisional.is_some()
            && matches!(owner, Owner::SdkForm | Owner::PermissionIngress)
        {
            let exhausted = count >= MAX_LIVE_CLAIMS + REFUSAL_CLAIMS || total_bytes > 2 * limit;
            let token = Self::insert_claim(
                &mut live,
                id,
                Owner::ProvisionalRefusal,
                route.map(|route| route.token),
                scope,
                true,
            )?;
            let result = if owner == Owner::SdkForm {
                Err(Error::request_cancelled())
            } else {
                Ok(cancelled())
            };
            let window = live
                .provisional
                .as_mut()
                .ok_or_else(Error::internal_error)?;
            if let Some(replies) = &mut window.replies {
                replies.push(PreparedReply::permission(token, result));
                if exhausted && let Some(replies) = window.replies.take() {
                    Self::publish_provisional(&mut live, replies, false)?;
                }
            } else {
                Self::publish_provisional(
                    &mut live,
                    [PreparedReply::permission(token, result)],
                    false,
                )?;
                if let Some(claim) = live.by_token.get_mut(&token) {
                    claim.owner = Owner::ProvisionalCancellation;
                }
                return Ok(Admission::WaitForCancellation(token));
            }
            return Ok(Admission::Ignored);
        }
        let interrupted_sdk =
            owner.is_sdk() && route.is_some_and(|route| route.state == RouteState::Interrupted);
        if strictly_sealed || interrupted_sdk {
            if (owner.is_sdk() || route.is_some_and(|route| route.attached))
                && count < MAX_LIVE_CLAIMS + REFUSAL_CLAIMS
                && total_bytes <= 2 * limit
            {
                let token = Self::insert_claim(
                    &mut live,
                    id,
                    Owner::PermissionIngress,
                    route.map(|route| route.token),
                    scope,
                    true,
                )?;
                let result = if owner.is_sdk() {
                    Err(Error::request_cancelled())
                } else {
                    Ok(cancelled())
                };
                Self::publish_one(&mut live, token, result)?;
            }
            return Ok(Admission::Ignored);
        }
        let over_budget = count >= MAX_LIVE_CLAIMS || total_bytes > limit;
        if count >= MAX_LIVE_CLAIMS + REFUSAL_CLAIMS || total_bytes > 2 * limit {
            if let Some(scope) = scope {
                return Ok(
                    if self.overflow_route(
                        &mut live,
                        &scope,
                        Some(id),
                        "ACP route request and refusal credits exhausted",
                    )? {
                        Admission::Overflow(scope)
                    } else {
                        Admission::Ignored
                    },
                );
            }
            return Ok(Admission::Ignored);
        }
        let reject = over_budget && (owner.is_sdk() || scope.is_none());
        let permission_route = (!owner.is_sdk()).then_some(route).flatten();
        let owner = if permission_route.is_some_and(|route| route.state == RouteState::Interrupted)
        {
            Owner::PermissionInterrupted
        } else if reject {
            Owner::PermissionIngress
        } else {
            owner
        };
        let token = Self::insert_claim(
            &mut live,
            id,
            owner,
            route.map(|route| route.token),
            scope,
            over_budget,
        )?;
        if reject {
            Self::publish_one(
                &mut live,
                token,
                Err(Error::new(-32000, "ACP inbound request budget is full")),
            )?;
            return Ok(Admission::Ignored);
        }
        Ok(Admission::Claimed(token, over_budget))
    }

    fn insert_claim(
        live: &mut Live,
        id: &RawJsonRpcId,
        owner: Owner,
        route: Option<u64>,
        scope: Option<RouteScope>,
        over_budget: bool,
    ) -> Result<Token, Error> {
        let token = Token(live.next);
        live.next = live.next.checked_add(1).ok_or_else(Error::internal_error)?;
        let credit = live
            .credit
            .entry(scope.as_ref().map(|scope| scope.token))
            .or_default();
        credit.count += 1;
        credit.bytes += id_bytes(id);
        let id = Arc::new(id.clone());
        live.by_wire.insert(Arc::clone(&id), token);
        live.by_token.insert(
            token,
            Claim {
                id,
                owner,
                route,
                credit: scope,
                key: None,
                over_budget,
                withdrawn: None,
            },
        );
        Ok(token)
    }

    fn overflow_route(
        &self,
        live: &mut Live,
        scope: &RouteScope,
        id: Option<&RawJsonRpcId>,
        cause: &'static str,
    ) -> Result<bool, Error> {
        if live.sealed
            || live.lost
            || id.is_some_and(|id| live.by_wire.contains_key(id))
            || live
                .routes
                .get(&scope.session)
                .is_none_or(|route| route.token != scope.token || route.state.is_strictly_sealed())
        {
            return Ok(false);
        }
        let trip = if let Some(id) = id {
            Some(Self::insert_claim(
                live,
                id,
                Owner::PermissionIngress,
                Some(scope.token),
                Some(scope.clone()),
                true,
            )?)
        } else {
            None
        };
        if self.pooled_slots.is_none() {
            return Err(self.retire(live, cause));
        }
        if let Some(route) = live.routes.get_mut(&scope.session) {
            route.state = RouteState::Overloaded;
        }
        if let Some(trip) = trip {
            Self::publish_one(live, trip, Err(Error::new(-32000, cause)))?;
        }
        Self::fail_pending(live, Some(scope.token), cause);
        Ok(true)
    }

    #[cfg(test)]
    pub(super) fn ingress(
        &self,
        mut frame: TransportFrame,
    ) -> Result<Option<TransportFrame>, Error> {
        let route = self.frame_route(&mut frame);
        self.ingress_scoped(frame, route.map(|(scope, _)| scope))
    }

    #[cfg(test)]
    fn ingress_scoped(
        &self,
        frame: TransportFrame,
        scope: Option<RouteScope>,
    ) -> Result<Option<TransportFrame>, Error> {
        Ok(match self.admit_frame(frame, scope)? {
            Ingress::ForSdk(frame) => Some(frame),
            Ingress::Ignored | Ingress::WaitForCancellation(_) => None,
        })
    }

    pub(super) fn admit_frame(
        &self,
        mut frame: TransportFrame,
        scope: Option<RouteScope>,
    ) -> Result<Ingress, Error> {
        match &mut frame {
            TransportFrame::Single(RawJsonRpcMessage::Request(request)) => {
                if private_method(&request.method, request.params.as_ref()) {
                    return Ok(Ingress::Ignored);
                }
                let permission = request.method.as_ref() == PERMISSION;
                let owner = match request.method.as_ref() {
                    PERMISSION => Owner::PermissionIngress,
                    "elicitation/create" => Owner::SdkForm,
                    _ => Owner::Sdk,
                };
                let session = session_id(request.params.as_ref());
                let (token, over_budget) = match self.admit(&request.id, owner, session, scope)? {
                    Admission::Ignored => return Ok(Ingress::Ignored),
                    Admission::Claimed(token, over_budget) => (token, over_budget),
                    Admission::Overflow(scope) => {
                        return Ok(Ingress::ForSdk(RouteOverflow::frame(
                            &scope.session,
                            scope.token,
                        )));
                    }
                    Admission::WaitForCancellation(token) => {
                        return Ok(Ingress::WaitForCancellation(token));
                    }
                };
                if permission {
                    let mut params = request
                        .params
                        .take()
                        .map_or_else(|| Value::Object(Map::new()), RawJsonRpcParams::into_value);
                    if over_budget && let Some(params) = params.as_object_mut() {
                        params.retain(|name, _| matches!(name.as_str(), "sessionId" | "toolCall"));
                        if let Some(tool) =
                            params.get_mut("toolCall").and_then(Value::as_object_mut)
                        {
                            tool.retain(|name, _| matches!(name.as_str(), "toolCallId" | "status"));
                        }
                    }
                    return Ok(Ingress::ForSdk(PermissionDispatch::frame(token, params)));
                }
                request.id = RawJsonRpcId::Number(token.0);
            }
            TransportFrame::Single(RawJsonRpcMessage::Notification(notification)) => {
                if private_method(&notification.method, notification.params.as_ref()) {
                    return Ok(Ingress::Ignored);
                }
                if let Some(id) = cancellation_id(&notification.method, &mut notification.params)
                    && let Ok(typed) = RawJsonRpcId::deserialize(&*id)
                {
                    let bound = {
                        let live = self.live.lock();
                        live.by_wire.get(&typed).copied().and_then(|token| {
                            live.by_token.get(&token).map(|claim| (token, claim.owner))
                        })
                    };
                    let Some((token, owner)) = bound else {
                        return Ok(Ingress::Ignored);
                    };
                    if !owner.is_sdk() {
                        return Ok(Ingress::ForSdk(PermissionDispatch::frame(
                            token,
                            Value::Null,
                        )));
                    }
                    *id = Value::from(token.0);
                }
            }
            _ => {}
        }
        Ok(Ingress::ForSdk(frame))
    }

    pub(crate) fn sdk_claim(
        &self,
        private: &RawJsonRpcId,
    ) -> Option<(Arc<RawJsonRpcId>, Option<u64>)> {
        let RawJsonRpcId::Number(private) = private else {
            return None;
        };
        self.live
            .lock()
            .by_token
            .get(&Token(*private))
            .filter(|claim| claim.owner.is_sdk())
            .map(|claim| (Arc::clone(&claim.id), claim.route))
    }

    #[cfg(test)]
    pub(super) fn original_id(&self, private: &RawJsonRpcId) -> Option<Arc<RawJsonRpcId>> {
        self.sdk_claim(private).map(|(id, _)| id)
    }

    fn open_permission(self: &Arc<Self>, token: Token) -> Option<DispatchedClaim> {
        let mut live = self.live.lock();
        let claim = live.by_token.get_mut(&token)?;
        match claim.owner {
            Owner::PermissionInterrupted => {
                let route = claim.route?;
                Self::publish_one(&mut live, token, Ok(cancelled())).ok()?;
                return Some(DispatchedClaim::Interrupted(route));
            }
            Owner::PermissionIngress => {}
            _ => return None,
        }
        claim.owner = Owner::PermissionDispatched;
        let withdrawn = Arc::new(AtomicBool::new(false));
        claim.withdrawn = Some(Arc::clone(&withdrawn));
        Some(DispatchedClaim::Pending(PermissionReply {
            claims: Arc::clone(self),
            token: Some(token),
            withdrawn,
            route: claim.route,
            over_budget: claim.over_budget,
        }))
    }

    fn permission_pending(&self, token: Token) -> bool {
        self.live
            .lock()
            .by_token
            .get(&token)
            .is_some_and(|claim| claim.owner.pending_permission())
    }

    fn publish(&self, token: Token, result: PermissionResult) -> Result<(), Error> {
        let mut live = self.live.lock();
        if live.lost {
            return Err(Error::internal_error());
        }
        Self::publish_one(&mut live, token, result)
    }

    fn bind(&self, token: Token, route: u64, generation: Option<u64>, tool: &ToolCallId) {
        let mut live = self.live.lock();
        let Live {
            by_token, tools, ..
        } = &mut *live;
        let Some(claim) = by_token.get_mut(&token).filter(|claim| {
            claim.owner == Owner::PermissionDispatched
                && claim.route == Some(route)
                && claim.key.is_none()
        }) else {
            return;
        };
        let key = PermissionKey {
            route,
            generation,
            tool: tool.clone(),
        };
        tools.entry(key.clone()).or_default().count += 1;
        claim.key = Some(key);
    }

    fn cancel_permission(&self, token: Token) {
        let mut live = self.live.lock();
        let Live {
            by_token, tools, ..
        } = &mut *live;
        let Some(claim) = by_token
            .get_mut(&token)
            .filter(|claim| claim.owner.pending_permission())
        else {
            return;
        };
        if let Some(withdrawn) = &claim.withdrawn {
            withdrawn.store(true, Ordering::Release);
        }
        if let Owner::PermissionHeld { cancelled } = &mut claim.owner {
            *cancelled = true;
            Self::revoke(tools, claim.key.as_ref());
            return;
        }
        let _ = Self::publish_one(&mut live, token, Ok(cancelled()));
    }

    fn revoke(tools: &mut HashMap<PermissionKey, ToolClaims>, key: Option<&PermissionKey>) {
        if let Some(tool) = key.and_then(|key| tools.get_mut(key)) {
            tool.revoked = true;
        }
    }

    fn prepare_reply(
        claim: &mut Claim,
        tools: &mut HashMap<PermissionKey, ToolClaims>,
        mut reply: PreparedReply,
    ) -> Frame {
        if claim.owner == (Owner::PermissionHeld { cancelled: true })
            && matches!(reply.result, ReplyResult::Permission(Ok(_)))
        {
            reply.result = ReplyResult::Permission(Ok(cancelled()));
        }
        if !matches!(&reply.result, ReplyResult::Permission(Ok(result)) if matches!(result.outcome, RequestPermissionOutcome::Selected(_)))
        {
            Self::revoke(tools, claim.key.as_ref());
        }
        claim.owner = Owner::PermissionPublished;
        Frame::Permission(reply)
    }

    fn publish_one(live: &mut Live, token: Token, result: PermissionResult) -> Result<(), Error> {
        let Live {
            by_token,
            tools,
            writer,
            ..
        } = live;
        let claim = by_token
            .get_mut(&token)
            .filter(|claim| claim.owner.pending_permission())
            .ok_or_else(Error::request_cancelled)?;
        let writer = writer.as_ref().ok_or_else(Error::internal_error)?;
        writer
            .send(Entry::single(
                Self::prepare_reply(claim, tools, PreparedReply::permission(token, result)),
                None,
            ))
            .map_err(|_| Error::internal_error())?;
        Ok(())
    }

    fn publish_batch(
        live: &mut Live,
        replies: impl IntoIterator<Item = PreparedReply>,
    ) -> Result<(), Error> {
        let mut frames = replies.into_iter().filter_map(|reply| {
            let claim = live.by_token.get_mut(&reply.token)?;
            if !claim.owner.pending_permission()
                && !matches!(claim.owner, Owner::SdkForm | Owner::ProvisionalRefusal)
            {
                return None;
            }
            Some(Self::prepare_reply(claim, &mut live.tools, reply))
        });
        let Some(first) = frames.next() else {
            return Ok(());
        };
        let entry = Entry {
            first,
            following: frames.collect(),
            _sdk_credit: None,
        };
        live.writer
            .as_ref()
            .ok_or_else(Error::internal_error)?
            .send(entry)
            .map_err(|_| Error::internal_error())
    }

    pub(super) fn enqueue_sdk(
        &self,
        mut frame: TransportFrame,
        credit: OwnedSemaphorePermit,
        writer: &mpsc::UnboundedSender<Entry>,
    ) -> Result<(), Error> {
        if let TransportFrame::Single(RawJsonRpcMessage::Response(response)) = &mut frame {
            let id = match response {
                RawJsonRpcResponse::Result { id, .. } | RawJsonRpcResponse::Error { id, .. } => id,
            };
            if let RawJsonRpcId::Number(private) = *id {
                let token = Token(private);
                let mut live = self.live.lock();
                if let Some(claim) = live
                    .by_token
                    .get_mut(&token)
                    .filter(|claim| claim.owner == Owner::SdkForm)
                {
                    *id = claim.id.as_ref().clone();
                    writer
                        .send(Entry::single(
                            Frame::SdkFormReply(frame, token),
                            Some(credit),
                        ))
                        .map_err(|_| Error::internal_error())?;
                    claim.owner = Owner::SdkWriting;
                    return Ok(());
                }
            }
        }
        writer
            .send(Entry::single(Frame::Sdk(frame), Some(credit)))
            .map_err(|_| Error::internal_error())
    }

    pub(super) fn request_started(&self, id: &RawJsonRpcId) {
        let mut live = self.live.lock();
        let Some(request) = live.outbound_requests.get_mut(id) else {
            return;
        };
        request.state = OutboundState::Writing;
        let (session, token) = (request.load_replay.clone(), request.route);
        if let Some(route) = session
            .as_ref()
            .and_then(|session| live.routes.get_mut(session))
            && Some(route.token) == token
            && let LoadReplay::Pending { discard } = route.load_replay
        {
            route.load_replay = LoadReplay::Active {
                discard,
                dropped: 0,
            };
        }
    }

    pub(super) fn record_replay_drop(&self, scope: &RouteScope) {
        let mut live = self.live.lock();
        if let Some(route) = live.routes.get_mut(&scope.session)
            && route.token == scope.token
            && let LoadReplay::Active {
                discard: false,
                dropped,
            } = &mut route.load_replay
        {
            *dropped = dropped.saturating_add(1);
        }
    }

    pub(super) fn suppress_outbound(&self, id: &RawJsonRpcId) -> bool {
        let mut live = self.live.lock();
        let Some(request) = live
            .outbound_requests
            .get_mut(id)
            .filter(|request| request.state == OutboundState::Queued)
        else {
            return false;
        };
        request.state = OutboundState::Suppressed;
        true
    }

    pub(super) fn settle_outbound(&self, id: &RawJsonRpcId) {
        let mut live = self.live.lock();
        if live.outbound_requests.get(id).is_some_and(|request| {
            matches!(
                request.state,
                OutboundState::Responded | OutboundState::Suppressed
            )
        }) {
            live.outbound_requests.remove(id);
            if live.outbound_full && live.outbound_requests.is_empty() {
                self.placement_changed.notify_waiters();
            }
        }
    }

    pub(super) fn claim_response(&self, id: &RawJsonRpcId) -> Option<MatchedResponse> {
        let mut live = self.live.lock();
        let request = live
            .outbound_requests
            .get_mut(id)
            .filter(|request| request.state == OutboundState::Writing)?;
        request.state = OutboundState::Responded;
        let token = request.route;
        let truncation = if let Some(session) = request.load_replay.take()
            && let Some(route) = live.routes.get_mut(&session)
            && Some(route.token) == token
            && let LoadReplay::Active { dropped, .. } =
                std::mem::replace(&mut route.load_replay, LoadReplay::Finished)
            && dropped > 0
        {
            Some(ReplayTruncated {
                session: session.to_string(),
                route: route.token,
                dropped,
            })
        } else {
            None
        };
        Some(MatchedResponse {
            route: token,
            truncation,
        })
    }

    #[cfg(test)]
    pub(crate) fn fill_outbound_for_test(&self) {
        for index in 0..super::MAX_OUTBOUND_REQUESTS {
            assert!(
                self.admit_outbound(
                    &RawJsonRpcId::Str(format!("test-outstanding-{index}")),
                    None,
                    false,
                )
                .unwrap()
            );
        }
    }

    pub(super) fn admit_outbound(
        &self,
        id: &RawJsonRpcId,
        params: Option<&RawJsonRpcParams>,
        load: bool,
    ) -> Result<bool, Error> {
        let mut live = self.live.lock();
        if live.lost || live.outbound_requests.contains_key(id) {
            return Ok(false);
        }
        if live.outbound_requests.len() >= super::MAX_OUTBOUND_REQUESTS {
            return Err(Error::new(-32000, "ACP outstanding request limit reached"));
        }
        let route = session_id(params).and_then(|id| live.routes.get_key_value(id));
        let token = route.map(|(_, route)| route.token);
        let load_replay = route
            .filter(|(_, route)| load && matches!(route.load_replay, LoadReplay::Pending { .. }))
            .map(|(session, _)| Arc::clone(session));
        live.outbound_requests.insert(
            id.clone(),
            OutboundRequest {
                state: OutboundState::Queued,
                route: token,
                load_replay,
            },
        );
        if !live.outbound_full && live.outbound_requests.len() == super::MAX_OUTBOUND_REQUESTS {
            live.outbound_full = true;
            self.placement_changed.notify_waiters();
        }
        Ok(true)
    }

    pub(super) fn prepare_sdk_write(&self, frame: &mut TransportFrame) -> Option<WriteClaim> {
        let TransportFrame::Single(RawJsonRpcMessage::Response(response)) = frame else {
            return Some(WriteClaim::None);
        };
        let id = match response {
            RawJsonRpcResponse::Result { id, .. } | RawJsonRpcResponse::Error { id, .. } => id,
        };
        match *id {
            RawJsonRpcId::Null => Some(WriteClaim::None),
            RawJsonRpcId::Number(private) => {
                let token = Token(private);
                let mut live = self.live.lock();
                let claim = live
                    .by_token
                    .get_mut(&token)
                    .filter(|claim| claim.owner.is_sdk())?;
                *id = claim.id.as_ref().clone();
                claim.owner = Owner::SdkWriting;
                Some(WriteClaim::Release(token))
            }
            RawJsonRpcId::Str(_) => None,
        }
    }

    pub(super) fn prepare_permission_write(
        &self,
        reply: PreparedReply,
    ) -> Option<(TransportFrame, Token)> {
        let token = reply.token;
        let id = {
            let live = self.live.lock();
            Arc::clone(
                &live
                    .by_token
                    .get(&token)
                    .filter(|claim| {
                        matches!(
                            claim.owner,
                            Owner::PermissionPublished | Owner::ProvisionalCancellation
                        )
                    })?
                    .id,
            )
        };
        Some((reply.into_frame(id.as_ref().clone()), token))
    }

    pub(super) fn written(&self, token: Token) {
        let mut live = self.live.lock();
        let Some(claim) = live.by_token.remove(&token) else {
            return;
        };
        if claim.owner == Owner::ProvisionalCancellation {
            self.placement_changed.notify_waiters();
        }
        live.by_wire.remove(claim.id.as_ref());
        if let MapEntry::Occupied(mut entry) = live
            .credit
            .entry(claim.credit.as_ref().map(|scope| scope.token))
        {
            let credit = entry.get_mut();
            credit.bytes -= id_bytes(&claim.id);
            credit.count -= 1;
            if credit.count == 0 {
                entry.remove();
            }
        }
        if let Some(key) = claim.key
            && let MapEntry::Occupied(mut entry) = live.tools.entry(key)
        {
            entry.get_mut().count -= 1;
            if entry.get().count == 0 {
                entry.remove();
            }
        }
    }

    pub(super) fn lose_all(&self) {
        Self::lose(&mut self.live.lock());
        self.placement_changed.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) fn lose_for_test(&self) {
        self.lose_all();
    }

    fn lose(live: &mut Live) {
        *live = Live {
            lost: true,
            next: live.next,
            routes: std::mem::take(&mut live.routes),
            native_owners: std::mem::take(&mut live.native_owners),
            ..Live::default()
        };
    }

    #[cfg(test)]
    pub(super) fn publication_for(&self, id: i64) -> Option<bool> {
        let live = self.live.lock();
        let token = live.by_wire.get(&RawJsonRpcId::Number(id))?;
        Some(live.by_token.get(token)?.owner == Owner::PermissionPublished)
    }

    #[cfg(test)]
    pub(crate) fn refusal_for_test(&self, frame: TransportFrame) -> Value {
        let (writer, mut reader) = mpsc::unbounded_channel();
        self.attach_writer(writer);
        assert!(self.ingress(frame).unwrap().is_none());
        self.detach_writer();
        tests::write_next(self, &mut reader)
    }
}

pub(super) fn private_method<'params>(
    mut method: &'params str,
    params: Option<&'params RawJsonRpcParams>,
) -> bool {
    let mut object = match params {
        Some(RawJsonRpcParams::Object(object)) => Some(object),
        _ => None,
    };
    loop {
        match method {
            DISPATCH | super::ROUTE_OVERFLOW | super::REPLAY_TRUNCATED => return true,
            "proxy/successor" => {
                let Some(params) = object else {
                    return false;
                };
                let Some(inner) = params.get("method").and_then(Value::as_str) else {
                    return false;
                };
                method = inner;
                object = params.get("params").and_then(Value::as_object);
            }
            _ => return false,
        }
    }
}

fn session_id(params: Option<&RawJsonRpcParams>) -> Option<&str> {
    let Some(RawJsonRpcParams::Object(params)) = params else {
        return None;
    };
    params.get("sessionId")?.as_str()
}

fn discardable_replay(frame: &TransportFrame) -> bool {
    let TransportFrame::Single(RawJsonRpcMessage::Notification(notification)) = frame else {
        return false;
    };
    if notification.method.as_ref() != "session/update" {
        return false;
    }
    let Some(RawJsonRpcParams::Object(params)) = notification.params.as_ref() else {
        return false;
    };
    matches!(
        params
            .get("update")
            .and_then(|update| update.get("sessionUpdate"))
            .and_then(Value::as_str),
        Some(
            "user_message_chunk"
                | "agent_message_chunk"
                | "agent_thought_chunk"
                | "tool_call"
                | "tool_call_update"
                | "plan"
                | "usage_update"
        )
    )
}

fn id_bytes(id: &RawJsonRpcId) -> usize {
    match id {
        RawJsonRpcId::Str(text) => text.len(),
        _ => 0,
    }
}

fn cancellation_id<'params>(
    method: &str,
    params: &'params mut Option<RawJsonRpcParams>,
) -> Option<&'params mut Value> {
    if !matches!(method, "$/cancel_request" | "proxy/successor") {
        return None;
    }
    let RawJsonRpcParams::Object(params) = params.as_mut()? else {
        return None;
    };
    if method == "$/cancel_request" {
        return params.get_mut("requestId");
    }
    let mut params = params;
    loop {
        let method = params.get("method")?.as_str()?;
        if method == "$/cancel_request" {
            return params.get_mut("params")?.get_mut("requestId");
        }
        if method != "proxy/successor" {
            return None;
        }
        params = params.get_mut("params")?.as_object_mut()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::ErrorCode;
    use agent_client_protocol::v1::schema::SelectedPermissionOutcome;
    use serde_json::json;

    fn request(claims: &Claims, wire_id: &Value) -> Option<RawJsonRpcId> {
        claims
            .ingress(TransportFrame::parse_json(
                &json!({"jsonrpc":"2.0","id":wire_id,"method":"synthetic/request"}).to_string(),
            ))
            .unwrap()
            .map(|frame| match frame {
                TransportFrame::Single(RawJsonRpcMessage::Request(request)) => request.id,
                _ => panic!("expected request"),
            })
    }

    fn sdk_reply(id: RawJsonRpcId) -> TransportFrame {
        TransportFrame::Single(RawJsonRpcMessage::response(id, Ok(json!({}))))
    }

    fn permission(claims: &Claims) -> PermissionDispatch {
        if !claims.live.lock().routes.contains_key("synthetic-session") {
            claims
                .register_route("synthetic-session".into(), 1)
                .unwrap();
        }
        marker(
            claims,
            &json!({"jsonrpc":"2.0", "id":"synthetic-permission", "method":PERMISSION,
            "params":{"sessionId":"synthetic-session"}}),
        )
    }

    fn cancel(claims: &Claims) -> PermissionDispatch {
        marker(
            claims,
            &json!({"jsonrpc":"2.0", "method":"$/cancel_request",
            "params":{"requestId":"synthetic-permission"}}),
        )
    }

    fn marker(claims: &Claims, message: &Value) -> PermissionDispatch {
        let Some(TransportFrame::Single(RawJsonRpcMessage::Notification(notification))) = claims
            .ingress(TransportFrame::parse_json(&message.to_string()))
            .unwrap()
        else {
            panic!("expected Fleet dispatch entry");
        };
        assert_eq!(notification.method.as_ref(), DISPATCH);
        let params = notification.params.unwrap().into_value();
        serde_json::from_value(params).unwrap()
    }

    #[tokio::test]
    async fn provisional_reply_credit_fault_cancels_each_request_once() {
        use crate::router::Router;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        for (credit, finish) in [
            (
                ClaimCredit {
                    count: MAX_LIVE_CLAIMS + REFUSAL_CLAIMS,
                    bytes: 2,
                },
                true,
            ),
            (
                ClaimCredit {
                    count: 2,
                    bytes: 2 * super::super::route_limits(None).1,
                },
                false,
            ),
        ] {
            let claims = Arc::new(Claims::new());
            let (writer, mut reader) = mpsc::unbounded_channel();
            claims.attach_writer(writer);
            let router = Arc::new(Router::with_claims(
                Duration::from_secs(5),
                Arc::clone(&claims),
            ));
            let deadline = Instant::now() + Duration::from_secs(5);
            let retired = Arc::new(AtomicBool::new(false));
            let signal = Arc::clone(&retired);
            let window = router
                .begin_new(
                    deadline,
                    Some(Arc::new(move || signal.store(true, Ordering::Relaxed))),
                )
                .await
                .unwrap();
            let session: Arc<str> = "sealed-fixture".into();
            let scope = RouteScope {
                session: Arc::clone(&session),
                token: 1,
            };
            claims.register_route(Arc::clone(&session), 1).unwrap();
            claims.seal_route(&session, 1);
            let admit = |id: &str, owner| {
                assert!(matches!(
                    claims
                        .admit(
                            &RawJsonRpcId::Str(id.into()),
                            owner,
                            Some(&session),
                            Some(scope.clone())
                        )
                        .unwrap(),
                    Admission::Ignored | Admission::WaitForCancellation(_)
                ));
            };
            admit("a", Owner::PermissionIngress);
            admit("b", Owner::SdkForm);
            assert!(reader.try_recv().is_err());
            claims.live.lock().credit.insert(Some(1), credit);
            admit(
                "c",
                if finish {
                    Owner::SdkForm
                } else {
                    Owner::PermissionIngress
                },
            );
            assert!(window.confirm_ingress().is_err());
            admit("d", Owner::PermissionIngress);
            if finish {
                assert!(window.finish(deadline).await.is_err());
            } else {
                drop(window);
            }

            let replies: Vec<Value> = std::iter::from_fn(|| reader.try_recv().ok())
                .flat_map(|entry| std::iter::once(entry.first).chain(entry.following))
                .map(|frame| {
                    let Frame::Permission(reply) = frame else {
                        panic!("expected a correlated reply")
                    };
                    let (frame, token) = claims.prepare_permission_write(reply).unwrap();
                    claims.written(token);
                    serde_json::from_str(&frame.to_json().unwrap()).unwrap()
                })
                .collect();
            assert_eq!(replies.len(), 4);
            for (reply, id) in replies.iter().zip(["a", "b", "c", "d"]) {
                assert_eq!(reply["id"], id);
                if id == "b" || id == "c" && finish {
                    assert_eq!(reply["result"]["action"], "cancel");
                } else {
                    assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
                }
            }
            assert!(reader.try_recv().is_err());
            assert!(!retired.load(Ordering::Relaxed));
        }
    }

    #[test]
    fn r4_permission_claim_does_not_adopt_a_registration_after_accounting() {
        let claims = Claims::new();
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let mut frame = TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"new-route"}}"#,
        );
        let route = claims.frame_route(&mut frame);
        assert!(route.is_none());
        claims.register_route("new-route".into(), 1).unwrap();
        assert!(
            claims
                .ingress_scoped(frame, route.map(|(scope, _)| scope))
                .unwrap()
                .is_none()
        );
        let response = write_next(&claims, &mut reader);
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"]["outcome"]["outcome"], "cancelled");
    }

    #[test]
    fn r4_form_is_cancelled_when_its_route_registers_after_accounting() {
        let claims = Claims::new();
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let mut frame = TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","id":2,"method":"elicitation/create","params":{"sessionId":"new-form-route"}}"#,
        );
        let route = claims.frame_route(&mut frame);
        assert!(route.is_none());
        claims.register_route("new-form-route".into(), 2).unwrap();
        assert!(
            claims
                .ingress_scoped(frame, route.map(|(scope, _)| scope))
                .unwrap()
                .is_none()
        );
        let response = write_next(&claims, &mut reader);
        assert_eq!(response["id"], 2);
        assert_eq!(response["result"]["action"], "cancel");
    }

    #[test]
    fn r4_large_late_form_uses_unattributed_credit_without_overloading_route() {
        const SESSION: &str = "large-form-route";
        let slots = MAX_LIVE_CLAIMS - 1;
        let route_limit = super::super::route_limits(Some(slots)).1;
        assert_eq!(route_limit, MAX_ID_BYTES / MAX_LIVE_CLAIMS);
        let id = "x".repeat(2 * route_limit + 1);
        assert!(id.len() < MAX_ID_BYTES);

        let claims = Claims::for_slots(slots);
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id.as_str(),
            "method": "elicitation/create",
            "params": {"sessionId": SESSION},
        })
        .to_string();
        assert!(payload.len() < MAX_ID_BYTES);
        let mut frame = TransportFrame::parse_json(&payload);
        let route = claims.frame_route(&mut frame);
        assert!(route.is_none());
        claims.register_route(SESSION.into(), 1).unwrap();

        let admitted = claims
            .ingress_scoped(frame, route.map(|(scope, _)| scope))
            .unwrap();
        {
            let live = claims.live.lock();
            let route = live.routes.get(SESSION).expect("route was registered");
            assert!(route.attached);
            assert!(matches!(route.state, RouteState::Open));
            let credit = live
                .credit
                .get(&None)
                .expect("late form uses unattributed refusal credit");
            assert_eq!(credit.count, 1);
            assert_eq!(credit.bytes, id.len());
            assert!(!live.credit.contains_key(&Some(1)));
        }
        assert!(admitted.is_none(), "late form must not reach the new route");

        let response = write_next(&claims, &mut reader);
        assert_eq!(response["id"], json!(id));
        assert_eq!(response["result"]["action"], "cancel");
        assert!(reader.try_recv().is_err());
    }

    #[test]
    fn r4_late_form_drops_when_unattributed_refusal_credit_is_exhausted() {
        const SESSION: &str = "late-form-route";
        const UNROUTED: &str = "still-unrouted";
        let claims = Claims::new();
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);

        for id in 0..(MAX_LIVE_CLAIMS + REFUSAL_CLAIMS) {
            let frame = TransportFrame::parse_json(
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": PERMISSION,
                    "params": {"sessionId": UNROUTED},
                })
                .to_string(),
            );
            claims.refuse_unrouted(&frame).unwrap();
        }
        while reader.try_recv().is_ok() {}

        let mut frame = TransportFrame::parse_json(
            &json!({
                "jsonrpc": "2.0",
                "id": "late-form",
                "method": "elicitation/create",
                "params": {"sessionId": SESSION},
            })
            .to_string(),
        );
        let route = claims.frame_route(&mut frame);
        assert!(route.is_none());
        claims.register_route(SESSION.into(), 1).unwrap();

        let admitted = claims
            .ingress_scoped(frame, route.map(|(scope, _)| scope))
            .unwrap();
        assert!(admitted.is_none());
        assert!(reader.try_recv().is_err());
        let live = claims.live.lock();
        let route = live.routes.get(SESSION).expect("route was registered");
        assert!(route.attached);
        assert!(matches!(route.state, RouteState::Open));
        assert_eq!(
            live.credit.get(&None).unwrap().count,
            MAX_LIVE_CLAIMS + REFUSAL_CLAIMS
        );
        assert!(!live.credit.contains_key(&Some(1)));
    }

    #[test]
    fn r4_admission_matrix_covers_all_reachable_rows() {
        const SESSION: &str = "matched-matrix-route";
        const UNROUTED: &str = "matched-matrix-credit-filler";
        let states = [
            ("no-route", None, false),
            ("open", Some(RouteState::Open), true),
            ("interrupted", Some(RouteState::Interrupted), true),
            ("closed-attached", Some(RouteState::Closed), true),
            ("overloaded-attached", Some(RouteState::Overloaded), true),
            ("closed-detached", Some(RouteState::Closed), false),
        ];

        for (state_name, expected_state, attached) in states {
            for matched in [false, true] {
                if matched && expected_state.is_none() {
                    continue;
                }
                for exhausted in [false, true] {
                    let scope_name = if matched { "matched" } else { "none" };
                    let claims = Claims::for_slots(2);
                    let (writer, mut reader) = mpsc::unbounded_channel();
                    claims.attach_writer(writer);
                    if matched {
                        claims.register_route(SESSION.into(), 1).unwrap();
                    }

                    let mut frame = TransportFrame::parse_json(
                        &json!({
                            "jsonrpc": "2.0",
                            "id": format!("matched-form-{state_name}-{exhausted}"),
                            "method": "elicitation/create",
                            "params": {"sessionId": SESSION},
                        })
                        .to_string(),
                    );
                    let scope = claims.frame_route(&mut frame).map(|(scope, _)| scope);
                    assert_eq!(scope.is_some(), matched, "classified scope: {state_name}");
                    if !matched && expected_state.is_some() {
                        claims.register_route(SESSION.into(), 1).unwrap();
                    }

                    match state_name {
                        "no-route" | "open" => {}
                        "interrupted" => claims.interrupt_route(SESSION, 1),
                        "closed-attached" => claims.seal_route(SESSION, 1),
                        "overloaded-attached" => assert!(
                            claims
                                .overflow_route(
                                    &mut claims.live.lock(),
                                    &RouteScope {
                                        session: SESSION.into(),
                                        token: 1,
                                    },
                                    None,
                                    "synthetic route overload",
                                )
                                .unwrap()
                        ),
                        "closed-detached" => {
                            claims.seal_route(SESSION, 1);
                            claims.release_route(SESSION, 1);
                        }
                        _ => unreachable!(),
                    }

                    if exhausted {
                        for id in 0..(MAX_LIVE_CLAIMS + REFUSAL_CLAIMS) {
                            let filler = TransportFrame::parse_json(
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "method": PERMISSION,
                                    "params": {"sessionId": UNROUTED},
                                })
                                .to_string(),
                            );
                            claims.refuse_unrouted(&filler).unwrap();
                        }
                        while reader.try_recv().is_ok() {}
                    }

                    let id = match &frame {
                        TransportFrame::Single(RawJsonRpcMessage::Request(request)) => {
                            request.id.clone()
                        }
                        _ => unreachable!(),
                    };
                    let dispatched = matched && state_name == "open";
                    assert_eq!(
                        claims.ingress_scoped(frame, scope).unwrap().is_some(),
                        dispatched,
                        "{scope_name} {state_name} dispatch (credit exhausted: {exhausted})"
                    );

                    let expected_reply = (!matched && !exhausted)
                        || (matched
                            && state_name != "open"
                            && (state_name != "closed-detached" || !exhausted));
                    {
                        let live = claims.live.lock();
                        if let Some(expected_state) = expected_state {
                            let route = live.routes.get(SESSION).expect("route remains registered");
                            assert!(
                                route.state == expected_state,
                                "route state changed: {state_name}"
                            );
                            assert_eq!(
                                route.attached, attached,
                                "route attachment changed: {state_name}"
                            );
                        } else {
                            assert!(!live.routes.contains_key(SESSION));
                        }

                        let route_credit_expected = matched && attached;
                        assert_eq!(
                            live.credit.get(&Some(1)).map(|credit| credit.count),
                            route_credit_expected.then_some(1),
                            "{scope_name} {state_name} route credit (credit exhausted: {exhausted})"
                        );
                        let unattributed_count = live.credit.get(&None).map(|credit| credit.count);
                        let unattributed_expected = if exhausted {
                            Some(MAX_LIVE_CLAIMS + REFUSAL_CLAIMS)
                        } else if !matched || state_name == "closed-detached" {
                            Some(1)
                        } else {
                            None
                        };
                        assert_eq!(
                            unattributed_count, unattributed_expected,
                            "{scope_name} {state_name} U credit (credit exhausted: {exhausted})"
                        );
                        if !exhausted && (!matched || state_name == "closed-detached") {
                            assert_eq!(
                                live.credit.get(&None).unwrap().bytes,
                                id_bytes(&id),
                                "matched {state_name} U credit bytes"
                            );
                        }
                    }

                    if expected_reply {
                        let response = write_next(&claims, &mut reader);
                        assert_eq!(response["id"], json!(id));
                        if matched {
                            assert_eq!(
                                response["error"]["code"],
                                json!(ErrorCode::REQUEST_CANCELLED),
                                "matched {state_name} form response"
                            );
                        } else {
                            assert_eq!(
                                response["result"]["action"], "cancel",
                                "late {state_name} form response"
                            );
                        }
                        assert!(reader.try_recv().is_err());
                    } else {
                        assert!(
                            reader.try_recv().is_err(),
                            "{scope_name} {state_name} replied"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn r4_late_sealed_requests_keep_owner_specific_replies() {
        const SESSION: &str = "sealed-late-route";
        const UNROUTED: &str = "sealed-late-credit-filler";
        for (method, response_kind) in [
            ("elicitation/create", "form"),
            (PERMISSION, "permission"),
            ("synthetic/request", "sdk"),
        ] {
            for exhausted in [false, true] {
                let claims = Claims::for_slots(2);
                let (writer, mut reader) = mpsc::unbounded_channel();
                claims.attach_writer(writer);
                let mut frame = TransportFrame::parse_json(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": format!("sealed-{response_kind}-{exhausted}"),
                        "method": method,
                        "params": {"sessionId": SESSION},
                    })
                    .to_string(),
                );
                let scope = claims.frame_route(&mut frame).map(|(scope, _)| scope);
                assert!(scope.is_none());
                claims.register_route(SESSION.into(), 1).unwrap();
                claims.seal_route(SESSION, 1);

                if exhausted {
                    for id in 0..(MAX_LIVE_CLAIMS + REFUSAL_CLAIMS) {
                        let filler = TransportFrame::parse_json(
                            &json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "method": PERMISSION,
                                "params": {"sessionId": UNROUTED},
                            })
                            .to_string(),
                        );
                        claims.refuse_unrouted(&filler).unwrap();
                    }
                    while reader.try_recv().is_ok() {}
                }

                let id = match &frame {
                    TransportFrame::Single(RawJsonRpcMessage::Request(request)) => {
                        request.id.clone()
                    }
                    _ => unreachable!(),
                };
                assert!(claims.ingress_scoped(frame, scope).unwrap().is_none());
                {
                    let live = claims.live.lock();
                    let route = live
                        .routes
                        .get(SESSION)
                        .expect("sealed route remains attached");
                    assert!(route.state == RouteState::Closed);
                    assert!(route.attached);
                    assert!(!live.credit.contains_key(&Some(1)));
                    assert_eq!(
                        live.credit.get(&None).map(|credit| credit.count),
                        Some(if exhausted {
                            MAX_LIVE_CLAIMS + REFUSAL_CLAIMS
                        } else {
                            1
                        })
                    );
                }

                if exhausted {
                    assert!(reader.try_recv().is_err());
                } else {
                    let response = write_next(&claims, &mut reader);
                    assert_eq!(response["id"], json!(id));
                    match response_kind {
                        "form" => assert_eq!(response["result"]["action"], "cancel"),
                        "permission" => {
                            assert_eq!(response["result"]["outcome"]["outcome"], "cancelled");
                        }
                        "sdk" => assert_eq!(
                            response["error"]["code"],
                            json!(ErrorCode::REQUEST_CANCELLED)
                        ),
                        _ => unreachable!(),
                    }
                    assert!(reader.try_recv().is_err());
                }
            }
        }
    }

    #[test]
    fn r5_missing_route_requests_use_only_unattributed_credit() {
        const SESSION: &str = "missing-admission-route";
        for slots in [1, 2] {
            for (method, response_kind) in [
                ("elicitation/create", "form"),
                (PERMISSION, "permission"),
                ("synthetic/request", "sdk"),
            ] {
                for exhausted in [false, true] {
                    let claims = Claims::for_slots(slots);
                    let (writer, mut reader) = mpsc::unbounded_channel();
                    claims.attach_writer(writer);
                    if exhausted {
                        claims.live.lock().credit.insert(
                            None,
                            ClaimCredit {
                                count: MAX_LIVE_CLAIMS + REFUSAL_CLAIMS,
                                bytes: 0,
                            },
                        );
                    }

                    let id = format!("missing-{response_kind}-{slots}-{exhausted}");
                    let mut frame = TransportFrame::parse_json(
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "method": method,
                            "params": {"sessionId": SESSION},
                        })
                        .to_string(),
                    );
                    let scope = claims.frame_route(&mut frame).map(|(scope, _)| scope);
                    assert!(scope.is_none(), "the route was absent at classification");

                    let admitted = claims.ingress_scoped(frame, scope).unwrap();
                    let should_dispatch = response_kind == "sdk" && !exhausted;
                    assert_eq!(
                        admitted.is_some(),
                        should_dispatch,
                        "{response_kind} request on {} connection with U exhausted: {exhausted}",
                        if slots == 1 { "dedicated" } else { "pooled" },
                    );
                    {
                        let live = claims.live.lock();
                        assert!(!live.sealed, "a missing route must not seal its connection");
                        assert!(live.routes.is_empty());
                        assert_eq!(
                            live.credit.get(&None).map(|credit| credit.count),
                            Some(if exhausted {
                                MAX_LIVE_CLAIMS + REFUSAL_CLAIMS
                            } else {
                                1
                            }),
                            "{response_kind} unattributed count on slots={slots}"
                        );
                        assert!(!live.credit.contains_key(&Some(1)));
                    }
                    assert!(
                        !claims.is_draining_overload(),
                        "a missing route must not retire its connection"
                    );

                    if should_dispatch {
                        let Some(TransportFrame::Single(RawJsonRpcMessage::Request(request))) =
                            admitted
                        else {
                            panic!("normal no-route SDK request must keep its dispatch path");
                        };
                        assert_eq!(request.method.as_ref(), "synthetic/request");
                        assert!(reader.try_recv().is_err());
                    } else if exhausted || response_kind == "sdk" {
                        assert!(reader.try_recv().is_err());
                    } else {
                        let response = write_next(&claims, &mut reader);
                        assert_eq!(response["id"], id);
                        match response_kind {
                            "form" => assert_eq!(response["result"]["action"], "cancel"),
                            "permission" => {
                                assert_eq!(response["result"]["outcome"]["outcome"], "cancelled");
                            }
                            _ => unreachable!(),
                        }
                        assert!(reader.try_recv().is_err());
                    }
                }
            }
        }
    }

    #[test]
    fn r5_unattributed_and_matched_route_byte_exhaustion_use_their_own_buckets() {
        const SESSION: &str = "matched-byte-route";
        for (method, response_kind) in [
            ("elicitation/create", "form"),
            (PERMISSION, "permission"),
            ("synthetic/request", "sdk"),
        ] {
            let claims = Claims::for_slots(1);
            let (writer, mut reader) = mpsc::unbounded_channel();
            claims.attach_writer(writer);
            claims.live.lock().credit.insert(
                None,
                ClaimCredit {
                    count: 0,
                    bytes: 2 * MAX_ID_BYTES,
                },
            );
            let id = format!("unrouted-{response_kind}-byte-exhaustion");
            let mut frame = TransportFrame::parse_json(
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": method,
                    "params": {"sessionId": SESSION},
                })
                .to_string(),
            );
            let scope = claims.frame_route(&mut frame).map(|(scope, _)| scope);
            assert!(scope.is_none());
            assert!(claims.ingress_scoped(frame, scope).unwrap().is_none());
            {
                let live = claims.live.lock();
                assert!(
                    !live.sealed,
                    "U byte exhaustion must not retire a dedicated stream"
                );
                assert_eq!(
                    live.credit.get(&None).map(|credit| credit.bytes),
                    Some(2 * MAX_ID_BYTES)
                );
                assert!(!live.credit.contains_key(&Some(1)));
            }
            assert!(!claims.is_draining_overload());
            assert!(reader.try_recv().is_err());
        }

        let claims = Claims::for_slots(2);
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        claims.register_route(SESSION.into(), 1).unwrap();
        claims.seal_route(SESSION, 1);
        let mut frame = TransportFrame::parse_json(
            &json!({
                "jsonrpc": "2.0",
                "id": "matched-byte-exhaustion",
                "method": "elicitation/create",
                "params": {"sessionId": SESSION},
            })
            .to_string(),
        );
        let scope = claims.frame_route(&mut frame).map(|(scope, _)| scope);
        assert!(scope.is_some(), "the attached matched route owns this row");
        let route_limit = super::super::route_limits(claims.pooled_slots()).1;
        claims.live.lock().credit.insert(
            Some(1),
            ClaimCredit {
                count: 0,
                bytes: 2 * route_limit,
            },
        );
        assert!(claims.ingress_scoped(frame, scope).unwrap().is_none());
        {
            let live = claims.live.lock();
            let route = live
                .routes
                .get(SESSION)
                .expect("matched route remains attached");
            assert!(route.attached);
            assert!(route.state == RouteState::Closed);
            assert_eq!(
                live.credit.get(&Some(1)).map(|credit| credit.bytes),
                Some(2 * route_limit)
            );
            assert!(!live.credit.contains_key(&None));
            assert!(!live.sealed);
        }
        assert!(reader.try_recv().is_err());
    }

    #[test]
    fn r5_reader_refusals_keep_request_kind_and_unattributed_accounting() {
        const SESSION: &str = "reader-late-route";
        for slots in [1, 2] {
            for (state_name, expected_state, attached) in [
                ("absent", None, false),
                ("open", Some(RouteState::Open), true),
                ("interrupted", Some(RouteState::Interrupted), true),
                ("closed-attached", Some(RouteState::Closed), true),
                ("overloaded-attached", Some(RouteState::Overloaded), true),
                ("closed-detached", Some(RouteState::Closed), false),
            ] {
                let late_route = expected_state.is_some();
                for (method, response_kind) in [
                    ("elicitation/create", "form"),
                    (PERMISSION, "permission"),
                    ("synthetic/request", "sdk"),
                ] {
                    for exhaustion in ["available", "count", "bytes"] {
                        let claims = Claims::for_slots(slots);
                        let (writer, mut reader) = mpsc::unbounded_channel();
                        claims.attach_writer(writer);
                        let id = format!("reader-{response_kind}-{state_name}-{exhaustion}");
                        let frame = TransportFrame::parse_json(
                            &json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "method": method,
                                "params": {"sessionId": SESSION},
                            })
                            .to_string(),
                        );
                        let mut classified = frame.clone();
                        assert!(
                            claims.frame_route(&mut classified).is_none(),
                            "the reader classified this request without a route"
                        );
                        if late_route {
                            claims.register_route(SESSION.into(), 1).unwrap();
                            match state_name {
                                "open" => {}
                                "interrupted" => claims.interrupt_route(SESSION, 1),
                                "closed-attached" => claims.seal_route(SESSION, 1),
                                "overloaded-attached" => {
                                    claims.live.lock().routes.get_mut(SESSION).unwrap().state =
                                        RouteState::Overloaded;
                                }
                                "closed-detached" => {
                                    claims.seal_route(SESSION, 1);
                                    claims.release_route(SESSION, 1);
                                }
                                _ => unreachable!(),
                            }
                        }
                        match exhaustion {
                            "available" => {}
                            "count" => {
                                claims.live.lock().credit.insert(
                                    None,
                                    ClaimCredit {
                                        count: MAX_LIVE_CLAIMS + REFUSAL_CLAIMS,
                                        bytes: 0,
                                    },
                                );
                            }
                            "bytes" => {
                                claims.live.lock().credit.insert(
                                    None,
                                    ClaimCredit {
                                        count: 0,
                                        bytes: 2 * MAX_ID_BYTES,
                                    },
                                );
                            }
                            _ => unreachable!(),
                        }

                        claims.refuse_unrouted(&frame).unwrap();
                        {
                            let live = claims.live.lock();
                            assert!(!live.sealed);
                            assert_eq!(
                                live.credit
                                    .get(&None)
                                    .map(|credit| (credit.count, credit.bytes)),
                                match exhaustion {
                                    "available" => Some((1, id.len())),
                                    "count" => Some((MAX_LIVE_CLAIMS + REFUSAL_CLAIMS, 0)),
                                    "bytes" => Some((0, 2 * MAX_ID_BYTES)),
                                    _ => unreachable!(),
                                },
                                "reader U credit for {response_kind}, late route={late_route}, exhaustion={exhaustion}"
                            );
                            if late_route {
                                let route = live
                                    .routes
                                    .get(SESSION)
                                    .expect("late route remains registered");
                                assert_eq!(
                                    route.attached, attached,
                                    "route attachment: {state_name}"
                                );
                                assert!(route.state == expected_state.unwrap());
                                assert!(!live.credit.contains_key(&Some(1)));
                            } else {
                                assert!(live.routes.is_empty());
                            }
                        }

                        if exhaustion != "available" {
                            assert!(reader.try_recv().is_err());
                            continue;
                        }
                        let response = write_next(&claims, &mut reader);
                        assert_eq!(response["id"], id);
                        match response_kind {
                            "form" => assert_eq!(response["result"]["action"], "cancel"),
                            "permission" => {
                                assert_eq!(response["result"]["outcome"]["outcome"], "cancelled");
                            }
                            "sdk" => assert_eq!(
                                response["error"]["code"],
                                json!(ErrorCode::REQUEST_CANCELLED),
                            ),
                            _ => unreachable!(),
                        }
                        assert!(reader.try_recv().is_err());
                    }
                }
            }
        }
    }

    fn allow() -> RequestPermissionResponse {
        RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new("synthetic-allow"),
        ))
    }

    pub(super) fn write_next(
        claims: &Claims,
        reader: &mut mpsc::UnboundedReceiver<Entry>,
    ) -> Value {
        let Frame::Permission(reply) = reader.try_recv().unwrap().first else {
            panic!("expected Fleet publication");
        };
        let (frame, token) = claims.prepare_permission_write(reply).unwrap();
        claims.written(token);
        serde_json::from_str(&frame.to_json().unwrap()).unwrap()
    }

    #[test]
    fn seal_publishes_queued_form_without_waiting_for_sdk_dispatch() {
        const FORM: &str = r#"{"jsonrpc":"2.0","method":"elicitation/create","id":"synthetic-form","params":{"sessionId":"synthetic-session"}}"#;
        for strict in [false, true] {
            let claims = Claims::new();
            let (writer, mut reader) = mpsc::unbounded_channel();
            claims.attach_writer(writer);
            claims
                .register_route("synthetic-session".into(), 1)
                .unwrap();
            assert!(
                claims
                    .ingress(TransportFrame::parse_json(FORM))
                    .unwrap()
                    .is_some()
            );
            if strict {
                claims.seal_route("synthetic-session", 1);
            } else {
                claims.interrupt_route("synthetic-session", 1);
            }
            let reply = write_next(&claims, &mut reader);
            assert_eq!(reply["id"], "synthetic-form");
            assert_eq!(reply["result"]["action"], "cancel");
            assert!(
                claims
                    .ingress(TransportFrame::parse_json(FORM))
                    .unwrap()
                    .is_none()
            );
            let reply = write_next(&claims, &mut reader);
            assert_eq!(reply["id"], "synthetic-form");
            assert_eq!(reply["error"]["code"], json!(ErrorCode::REQUEST_CANCELLED));
            if !strict {
                claims.open_route("synthetic-session", 1);
            }
            claims.seal();
            assert!(
                claims
                    .ingress(TransportFrame::parse_json(FORM))
                    .unwrap()
                    .is_none()
            );
            assert!(reader.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_cancel_races_publication_at_dispatch_not_arrival() {
        for cancel_first in [true, false] {
            let claims = Arc::new(Claims::new());
            let (writer, mut reader) = mpsc::unbounded_channel();
            claims.attach_writer(writer);
            let (params, reply) = permission(&claims).dispatch(&claims).unwrap();
            assert_eq!(params["sessionId"], "synthetic-session");
            let cancellation = cancel(&claims);
            assert!(!reply.is_cancelled());
            assert!(reader.try_recv().is_err());

            if cancel_first {
                assert!(cancellation.dispatch(&claims).is_none());
                assert!(reply.is_cancelled());
                assert!(reply.respond(Ok(allow())).is_err());
            } else {
                reply.respond(Ok(allow())).unwrap();
                assert!(cancellation.dispatch(&claims).is_none());
            }
            let reply = write_next(&claims, &mut reader);
            assert_eq!(reply["id"], "synthetic-permission");
            assert_eq!(
                reply["result"]["outcome"]["outcome"],
                if cancel_first {
                    "cancelled"
                } else {
                    "selected"
                }
            );
            assert!(reader.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_cancel_cannot_settle_a_reused_id() {
        let claims = Arc::new(Claims::new());
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let (_, original) = permission(&claims).dispatch(&claims).unwrap();
        let stale = cancel(&claims);
        original.respond(Ok(allow())).unwrap();
        assert_eq!(
            write_next(&claims, &mut reader)["result"]["outcome"]["outcome"],
            "selected"
        );

        let (_, replacement) = permission(&claims).dispatch(&claims).unwrap();
        assert!(stale.dispatch(&claims).is_none());
        assert!(!replacement.is_cancelled());
        assert!(reader.try_recv().is_err());
        assert!(cancel(&claims).dispatch(&claims).is_none());
        drop(replacement);
        assert_eq!(
            write_next(&claims, &mut reader)["result"]["outcome"]["outcome"],
            "cancelled"
        );
        assert!(reader.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn ingress_drops_private_dispatch_messages_from_the_peer() {
        let claims = Claims::new();
        for message in [
            json!({"jsonrpc":"2.0", "method":DISPATCH,"params":{"claim":0}}),
            json!({"jsonrpc":"2.0", "id":3, "method":DISPATCH,"params":{"claim":0}}),
            json!({"jsonrpc":"2.0", "method":"proxy/successor", "params":{"method":DISPATCH,"params":{"claim":0}}}),
        ] {
            assert!(
                claims
                    .ingress(TransportFrame::parse_json(&message.to_string()))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_after_seal_never_publishes() {
        let claims = Arc::new(Claims::new());
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let held = permission(&claims);

        claims.seal();
        assert!(held.dispatch(&claims).is_none());
        assert_eq!(
            write_next(&claims, &mut reader)["result"]["outcome"]["outcome"],
            "cancelled"
        );
        let late = json!({"jsonrpc":"2.0", "id":"synthetic-late", "method":PERMISSION,
            "params":{"sessionId":"synthetic-session"}});
        assert!(
            claims
                .ingress(TransportFrame::parse_json(&late.to_string()))
                .unwrap()
                .is_none()
        );
        assert!(reader.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_seal_sweeps_its_slots_without_settling_a_pooled_peer() {
        const SESSION: &str = "synthetic-session";
        const PEER: &str = "synthetic-peer";
        let claims = Arc::new(Claims::for_slots(2));
        claims.register_route(Arc::from(SESSION), 1).unwrap();
        claims.register_route(Arc::from(PEER), 2).unwrap();
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);

        let request = |id, session| json!({"jsonrpc":"2.0", "id":id, "method":PERMISSION, "params":{"sessionId":session}});
        let ingress = marker(&claims, &request(1, SESSION));
        let (_, dispatched) = marker(&claims, &request(2, SESSION))
            .dispatch(&claims)
            .unwrap();
        let (_, held) = marker(&claims, &request(3, SESSION))
            .dispatch(&claims)
            .unwrap();
        assert!(held.hold());
        let peer = marker(&claims, &request(4, PEER));

        claims.seal_route(SESSION, 1);
        let entry = reader
            .try_recv()
            .expect("the route has a cancellation entry");
        let mut frames = std::iter::once(entry.first).chain(entry.following);
        for id in 1..=3 {
            let Some(Frame::Permission(reply)) = frames.next() else {
                panic!("missing cancellation")
            };
            let (frame, token) = claims.prepare_permission_write(reply).unwrap();
            let value: Value = serde_json::from_str(&frame.to_json().unwrap()).unwrap();
            assert_eq!(value["id"], id);
            assert_eq!(value["result"]["outcome"]["outcome"], "cancelled");
            claims.written(token);
        }
        assert!(frames.next().is_none());
        assert!(ingress.dispatch(&claims).is_none());
        assert!(dispatched.respond(Ok(allow())).is_err());
        drop(held);
        assert!(reader.try_recv().is_err());
        let (_, peer) = peer.dispatch(&claims).unwrap();
        peer.respond(Ok(allow())).unwrap();
        assert_eq!(write_next(&claims, &mut reader)["id"], 4);

        let late = TransportFrame::parse_json(&request(5, SESSION).to_string());
        assert!(claims.ingress(late).unwrap().is_none());
        let duplicate = TransportFrame::parse_json(&request(5, SESSION).to_string());
        assert!(claims.ingress(duplicate).unwrap().is_none());
        let cancelled = write_next(&claims, &mut reader);
        assert_eq!(cancelled["id"], 5);
        assert_eq!(cancelled["result"]["outcome"]["outcome"], "cancelled");
        claims.open_route(SESSION, 1);
        let closed = TransportFrame::parse_json(&request(6, SESSION).to_string());
        assert!(claims.ingress(closed).unwrap().is_none());
        let cancelled = write_next(&claims, &mut reader);
        assert_eq!(cancelled["id"], 6);
        assert_eq!(cancelled["result"]["outcome"]["outcome"], "cancelled");
        claims.release_route(SESSION, 1);
        assert!(reader.try_recv().is_err());
    }

    #[test]
    fn a_reused_session_id_does_not_inherit_an_old_claim() {
        const SESSION: &str = "synthetic-session";
        let claims = Arc::new(Claims::new());
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        let request = |id| json!({"jsonrpc":"2.0", "id":id, "method":PERMISSION, "params":{"sessionId":SESSION}});
        claims.register_route(Arc::from(SESSION), 1).unwrap();
        assert!(claims.register_route(Arc::from(SESSION), 2).is_err());
        let old = marker(&claims, &request(1));
        claims.release_route(SESSION, 1);
        assert!(claims.register_route(Arc::from(SESSION), 2).is_err());
        let replacement = Arc::new(Claims::new());
        let (replacement_writer, mut replacement_reader) = mpsc::unbounded_channel();
        replacement.attach_writer(replacement_writer);
        replacement.register_route(Arc::from(SESSION), 2).unwrap();
        let frame = TransportFrame::parse_json(&request(2).to_string());
        assert!(claims.ingress(frame).unwrap().is_none());
        assert!(!claims.attached(SESSION));
        assert!(old.dispatch(&claims).is_none());
        assert_eq!(
            write_next(&claims, &mut reader)["result"]["outcome"]["outcome"],
            "cancelled"
        );

        let (_, reply) = marker(&replacement, &request(2))
            .dispatch(&replacement)
            .unwrap();
        assert_eq!(reply.route, Some(2));
        reply.respond(Ok(allow())).unwrap();
        assert_eq!(write_next(&replacement, &mut replacement_reader)["id"], 2);
        assert!(reader.try_recv().is_err());
    }

    #[test]
    fn binding_budget_does_not_discard_live_routes_or_replies() {
        const SESSION: &str = "synthetic-session";
        for by_bytes in [false, true] {
            let claims = Arc::new(Claims::new());
            let (writer, mut reader) = mpsc::unbounded_channel();
            claims.attach_writer(writer);
            claims.register_route(Arc::from(SESSION), 1).unwrap();
            let (_, held) = permission(&claims).dispatch(&claims).unwrap();
            assert!(held.hold());
            claims.register_route(Arc::from("peer"), 2).unwrap();
            if by_bytes {
                let id: Arc<str> = "v".repeat(1024 * 1024 - SESSION.len() - 4).into();
                claims.register_route(Arc::clone(&id), 3).unwrap();
                claims.release_route(&id, 3);
            } else {
                for token in 3..=1024 {
                    let id: Arc<str> = format!("synthetic-{token}").into();
                    claims.register_route(Arc::clone(&id), token).unwrap();
                    claims.release_route(&id, token);
                }
            }
            assert!(claims.register_route(Arc::from("later"), 1025).is_err());
            assert!(!claims.is_draining_overload());
            assert!(claims.attached("peer"));
            held.respond(Ok(allow())).unwrap();
            assert_eq!(
                write_next(&claims, &mut reader)["id"],
                "synthetic-permission"
            );
            assert!(reader.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_route_answers_only_cancelled_after_held_replies() {
        const SESSION: &str = "synthetic-session";
        let claims = Arc::new(Claims::new());
        let (writer, mut reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        claims.register_route(Arc::from(SESSION), 1).unwrap();
        let (_, held) = permission(&claims).dispatch(&claims).unwrap();
        assert!(held.hold());

        claims.interrupt_route(SESSION, 1);
        let late = marker(
            &claims,
            &json!({"jsonrpc":"2.0","id":"synthetic-late","method":PERMISSION,
            "params":{"sessionId":SESSION,"toolCall":{"toolCallId":"synthetic-tool"},
            "options":[{"optionId":"synthetic-allow","name":"Allow","kind":"allow_once"}]}}),
        );
        claims.open_route(SESSION, 1);
        let mut notified = None;
        assert!(
            late.dispatch_with_notice(&claims, |_, route| notified = Some(route))
                .is_none(),
            "late requests must never expose an approval responder"
        );
        assert_eq!(notified, Some(1));
        for id in ["synthetic-permission", "synthetic-late"] {
            let reply = write_next(&claims, &mut reader);
            assert_eq!(reply["id"], id);
            assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
        }
        assert!(reader.try_recv().is_err());
        drop(held);
        permission(&claims)
            .dispatch(&claims)
            .unwrap()
            .1
            .respond(Ok(allow()))
            .unwrap();
        assert_eq!(
            write_next(&claims, &mut reader)["result"]["outcome"]["outcome"],
            "selected"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reserved_claim_keeps_its_refusal_after_normal_credit_returns() {
        const SESSION: &str = "synthetic-session";
        let claims = Arc::new(Claims::new());
        let (writer, _reader) = mpsc::unbounded_channel();
        claims.attach_writer(writer);
        claims.register_route(Arc::from(SESSION), 1).unwrap();
        let mut first = None;
        for id in 0..i64::try_from(MAX_LIVE_CLAIMS).unwrap() {
            let Admission::Claimed(token, false) = claims
                .admit(
                    &RawJsonRpcId::Number(id),
                    Owner::PermissionIngress,
                    Some(SESSION),
                    Some(RouteScope {
                        session: SESSION.into(),
                        token: 1,
                    }),
                )
                .unwrap()
            else {
                panic!("the route still has normal claim credit");
            };
            first.get_or_insert(token);
        }
        let pending = permission(&claims);
        claims.written(first.unwrap());
        assert!(pending.dispatch(&claims).unwrap().1.over_budget);
    }

    #[tokio::test(start_paused = true)]
    async fn typed_ids_duplicates_and_null_errors_preserve_live_claims() {
        let claims = Claims::new();
        let numeric = request(&claims, &json!(3)).unwrap();
        let text = request(&claims, &json!("3")).unwrap();
        let null = request(&claims, &Value::Null).unwrap();
        assert_ne!(numeric, text);
        assert!(request(&claims, &json!(3)).is_none());
        let mut unrelated = TransportFrame::Single(RawJsonRpcMessage::response(
            RawJsonRpcId::Null,
            Err(Error::invalid_request()),
        ));
        assert_eq!(
            claims.prepare_sdk_write(&mut unrelated),
            Some(WriteClaim::None)
        );
        assert!(request(&claims, &Value::Null).is_none());
        assert_eq!(
            claims.original_id(&null).as_deref(),
            Some(&RawJsonRpcId::Null)
        );

        let mut reply = sdk_reply(text.clone());
        let Some(WriteClaim::Release(token)) = claims.prepare_sdk_write(&mut reply) else {
            panic!("expected live claim");
        };
        let sent: Value = serde_json::from_str(&reply.to_json().unwrap()).unwrap();
        assert_eq!(sent["id"], json!("3"));
        assert!(request(&claims, &json!("3")).is_none());
        claims.written(token);
        let replacement = request(&claims, &json!("3")).unwrap();
        assert_ne!(replacement, text);
        assert_eq!(claims.prepare_sdk_write(&mut sdk_reply(text)), None);
    }

    #[tokio::test(start_paused = true)]
    async fn sdk_cancel_keeps_its_ingress_token_across_id_reuse() {
        let claims = Claims::new();
        let original = request(&claims, &json!(9)).unwrap();
        let delayed = claims
            .ingress(TransportFrame::parse_json(
                r#"{"jsonrpc":"2.0","method":"proxy/successor","params":{"method":"$/cancel_request","params":{"requestId":9}}}"#,
            ))
            .unwrap()
            .unwrap();
        let Some(WriteClaim::Release(token)) =
            claims.prepare_sdk_write(&mut sdk_reply(original.clone()))
        else {
            panic!("expected live claim");
        };
        claims.written(token);
        let replacement = request(&claims, &json!(9)).unwrap();
        let dispatched: Value = serde_json::from_str(&delayed.to_json().unwrap()).unwrap();
        let target = &dispatched["params"]["params"]["requestId"];
        assert_eq!(target, &serde_json::to_value(original).unwrap());
        assert_ne!(target, &serde_json::to_value(replacement).unwrap());
    }
}
