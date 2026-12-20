//! The RPC peer: request, response, event and close (wire spec §7).

use std::{
    collections::{BTreeSet, HashMap},
    future::Future,
    sync::Arc,
    time::Duration,
};

use futures::{
    FutureExt, StreamExt,
    future::{AbortHandle, AbortRegistration, Abortable},
    stream::FuturesUnordered,
};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};

use crate::budget::Charge;
use crate::codec::Value;

/// Error codes used by Canopy's remote-control RPC protocol.
pub mod codes {
    /// The requested method is not served by the peer.
    pub const UNKNOWN_METHOD: &str = "remote_unknown_method";
    /// The requested channel is not available.
    pub const CHANNEL_UNAVAILABLE: &str = "remote_channel_unavailable";
    /// The peers cannot speak a compatible protocol version.
    pub const PROTOCOL_MISMATCH: &str = "remote_protocol_mismatch";
    /// The authenticated controller profile does not match the grant.
    pub const CONTROLLER_REFUSED: &str = "remote_controller_refused";
    /// A requested file exceeds the supported size.
    pub const FILE_TOO_LARGE: &str = "remote_file_too_large";
    /// The request queue is full.
    pub const QUEUE_FULL: &str = "queue_full";
    /// A request timed out.
    pub const TIMEOUT: &str = "timeout";
}

/// The RPC event used to keep an otherwise idle session alive.
pub const KEEPALIVE_EVENT: &str = "rpc.keepalive";

const MAX_SAFE_ID: u64 = 9_007_199_254_740_992;
const MAX_SAFE_ID_F64: f64 = 9_007_199_254_740_992.0;
const COMMAND_CAPACITY: usize = 1024;
/// The most requests this peer keeps waiting for an answer: one more is
/// refused here with `QUEUE_FULL` and never sent. The relay sizes each
/// session's inbound queue from it ([`crate::manager::INBOUND_CAPACITY`]).
pub const MAX_PENDING: usize = 1024;
const MAX_SERVED: usize = 64;
const LOCAL_QUEUE_FULL_MESSAGE: &str = "Too many requests are waiting for an answer.";
const SERVED_QUEUE_FULL_MESSAGE: &str = "Too many requests at once.";
const TIMEOUT_MESSAGE: &str = "The other computer took too long to answer.";

/// Why a session ended (wire spec §5.4). Sent as the abort message, except
/// [`CloseReason::PeerClosed`] and [`CloseReason::PeerOffline`], which send none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CloseReason {
    /// Closed on purpose by this side.
    Closed,
    /// The peer sent `close` or an abort.
    PeerClosed,
    /// The peer left the relay (`peer.offline`, `undeliverable`, relay closed).
    PeerOffline,
    /// A malformed frame, message or RPC shape.
    ProtocolError,
    /// A send failed.
    TransportError,
    /// No inbound message or fragment for longer than the idle timeout.
    Timeout,
    /// Authorization was withdrawn.
    Revoked,
    /// This process is stopping.
    Shutdown,
}

impl CloseReason {
    /// The reason's wire text (`closed`, `peer_closed`, …).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::PeerClosed => "peer_closed",
            Self::PeerOffline => "peer_offline",
            Self::ProtocolError => "protocol_error",
            Self::TransportError => "transport_error",
            Self::Timeout => "timeout",
            Self::Revoked => "revoked",
            Self::Shutdown => "shutdown",
        }
    }

    /// Whether closing for this reason sends an abort to the peer.
    pub const fn sends_abort(self) -> bool {
        !matches!(self, Self::PeerClosed | Self::PeerOffline)
    }
}

/// Why a message was not sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    /// The session has ended: nothing more can be sent on it.
    #[error("the session is closed")]
    Closed,
    /// The session is still delivering received messages and accepts no new requests.
    #[error("the session is closing")]
    Closing(CloseReason),
    /// This message cannot be encoded (over the peer's size cap, or a
    /// read-only value). Nothing was sent and the session is unaffected.
    #[error("the message cannot be encoded")]
    Unencodable,
    /// The relay's outbound queue has no room for this message now. Nothing
    /// was sent and the session is unaffected.
    #[error("the outbound queue is full")]
    Busy,
}

/// What the RPC peer needs from one secure session. The session manager
/// implements it; tests use an in-memory pair.
pub trait Transport: Send + Sync + 'static {
    /// Sends one message, all of its fragments back to back, in call order.
    /// [`SendError::Closed`] means the session has ended (the transport closed
    /// it with [`CloseReason::TransportError`], or it was already closed).
    fn send(&self, message: &Value) -> Result<(), SendError>;

    /// Start a request. Return its lease or a wait for admission.
    fn start_request(&self, _id: u64, message: Value) -> Result<Admission, SendError> {
        self.send(&message)
            .map(|()| Admission::Now(ReplyLease::none()))
    }

    /// Sends `message` only if `admit` still returns true at the moment the
    /// transport commits to it, after any encoding. `Ok(false)` means it was
    /// refused and nothing was sent. A caller whose access can end while a
    /// large message encodes uses this, so that the check and the queueing
    /// are one step. The default checks just before [`Transport::send`].
    fn send_if(&self, message: &Value, admit: &dyn Fn() -> bool) -> Result<bool, SendError> {
        if !admit() {
            return Ok(false);
        }
        self.send(message).map(|()| true)
    }

    /// Ends the session: the transport sends an abort when
    /// [`CloseReason::sends_abort`], frees it and delivers
    /// [`Inbound::Closed`]. Idempotent.
    fn close(&self, reason: CloseReason);
}

/// Return a reply lease or a wait for admission.
#[expect(missing_debug_implementations, reason = "opaque admission data")]
pub enum Admission {
    /// Return the lease after immediate admission.
    Now(ReplyLease),
    /// Wait for deferred admission.
    Later(DeferredRequest),
}

/// Wait for admission of a queued request.
#[expect(missing_debug_implementations, reason = "opaque receiver")]
pub struct DeferredRequest {
    pub abort: AbortHandle,
    pub registration: AbortRegistration,
    pub ack: oneshot::Receiver<Result<ReplyLease, SendError>>,
}

/// Release the reply slot when this value drops.
#[expect(missing_debug_implementations, reason = "opaque release callback")]
pub struct ReplyLease(Option<Box<dyn FnOnce() + Send>>);

impl ReplyLease {
    /// Make a lease that calls `release` once when the lease drops.
    pub fn new(release: impl FnOnce() + Send + 'static) -> Self {
        Self(Some(Box::new(release)))
    }

    /// Make a lease that does not release a slot.
    pub const fn none() -> Self {
        Self(None)
    }
}

impl Drop for ReplyLease {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            release();
        }
    }
}

/// What a session delivers to its RPC peer, in arrival order.
#[derive(Debug, PartialEq)]
pub enum Inbound {
    /// A complete, decoded message, with the memory charge it holds until
    /// the RPC peer is done with it (a request: until its handler finishes).
    Message(Value, Charge),
    /// An authenticated fragment arrived (it keeps the idle timer alive).
    Activity,
    /// The session ended; nothing follows.
    Closed(CloseReason),
}

/// An error answer: `{message, code?}` (wire spec §7.1, §7.3).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RemoteError {
    /// Human-readable text, shown by controllers.
    pub message: String,
    /// One of Canopy's codes (see the `codes` constants), or none.
    pub code: Option<String>,
}

impl RemoteError {
    /// Creates an error response with a Canopy error code.
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: Some(code.to_owned()),
        }
    }

    /// Creates Canopy's standard unknown-method error.
    pub fn unknown_method(method: &str) -> Self {
        Self::new(
            codes::UNKNOWN_METHOD,
            format!("Unknown remote method {method:.256}."),
        )
    }
}

/// RPC timing and concurrency limits for one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RpcOptions {
    /// Interval between keepalive events.
    pub keepalive_interval: Duration,
    /// Close after this much inbound inactivity, checked on keepalive ticks.
    pub idle_timeout: Duration,
    /// Default timeout for locally issued requests.
    pub request_timeout: Duration,
    /// Maximum peer requests served at once (capped at 64).
    pub max_served: usize,
    /// Maximum locally issued requests pending (capped at 1,024).
    pub max_pending: usize,
}

impl Default for RpcOptions {
    fn default() -> Self {
        Self {
            keepalive_interval: Duration::from_secs(15),
            idle_timeout: Duration::from_secs(45),
            request_timeout: Duration::from_secs(120),
            max_served: MAX_SERVED,
            max_pending: MAX_PENDING,
        }
    }
}

/// Timeout policy for one locally issued request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestTimeout {
    /// Use [`RpcOptions::request_timeout`].
    Default,
    /// Use this duration.
    After(Duration),
    /// Wait until a response or session close.
    Never,
}

/// Handles requests and events delivered by the remote peer.
pub trait Handler: Send + Sync + 'static {
    /// Serves a remote request.
    fn request(
        &self,
        method: String,
        params: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send;

    /// Requests an ordered close after this handler's result is written.
    /// The final write retries backpressure for at most two seconds.
    fn close_after_response(
        &self,
        _method: &str,
        _result: &Result<Value, RemoteError>,
    ) -> Option<CloseReason> {
        None
    }

    /// Receives a remote event. Keepalive events are consumed by the peer.
    fn event(&self, name: String, payload: Value);
}

/// A local RPC failure.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum RpcError {
    /// The remote side answered with an error, or this side timed out/filled its queue.
    #[error("{0}")]
    Remote(#[from] RemoteError),
    /// The session closed before the request completed.
    #[error("the RPC session closed: {0:?}")]
    Closed(CloseReason),
    /// The request or event could not be encoded.
    #[error("the RPC message cannot be encoded")]
    Unencodable,
    /// A caller supplied an empty method or event name.
    #[error("RPC method and event names must not be empty")]
    InvalidMessage,
    /// The peer exhausted JavaScript's exactly representable integer IDs.
    #[error("the RPC request id space is exhausted")]
    IdExhausted,
}

/// A cloneable handle for one session's RPC task.
#[derive(Debug, Clone)]
pub struct RpcHandle {
    commands: mpsc::Sender<Command>,
    close_request: watch::Sender<Option<CloseReason>>,
    closed_state: watch::Receiver<Option<CloseReason>>,
    cancelled: Arc<Notify>,
}

struct RequestWait<'peer> {
    result: oneshot::Receiver<Result<Value, RpcError>>,
    cancelled: Option<&'peer Notify>,
}

impl Drop for RequestWait<'_> {
    fn drop(&mut self) {
        if let Some(cancelled) = self.cancelled {
            self.result.close();
            cancelled.notify_one();
        }
    }
}

impl RpcHandle {
    /// Sends a request and waits for its response.
    pub async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: RequestTimeout,
    ) -> Result<Value, RpcError> {
        if method.is_empty() {
            return Err(RpcError::InvalidMessage);
        }
        if let Some(reason) = *self.closed_state.borrow() {
            return Err(RpcError::Closed(reason));
        }
        let (response, result) = oneshot::channel();
        let mut wait = RequestWait {
            result,
            cancelled: Some(&self.cancelled),
        };
        self.commands
            .send(Command::Request {
                method: method.to_owned(),
                params,
                timeout,
                response,
            })
            .await
            .map_err(|_| RpcError::Closed(self.current_close_reason()))?;
        let result = (&mut wait.result).await;
        wait.cancelled = None;
        result.unwrap_or_else(|_| Err(RpcError::Closed(self.current_close_reason())))
    }

    /// Sends a fire-and-forget event.
    pub fn event(&self, name: &str, payload: Value) -> Result<(), RpcError> {
        if name.is_empty() {
            return Err(RpcError::InvalidMessage);
        }
        if let Some(reason) = *self.closed_state.borrow() {
            return Err(RpcError::Closed(reason));
        }
        self.commands
            .try_send(Command::Event {
                name: name.to_owned(),
                payload,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => queue_full_error(),
                mpsc::error::TrySendError::Closed(_) => {
                    RpcError::Closed(self.current_close_reason())
                }
            })
    }

    /// Writes the final event, then closes. Queueing and backpressure are
    /// bounded by two seconds; an unwritable transport is closed on timeout.
    pub async fn close_after_event(&self, name: &str, payload: Value) -> Result<(), RpcError> {
        if name.is_empty() {
            return Err(RpcError::InvalidMessage);
        }
        let (reply, response) = oneshot::channel();
        let outcome = tokio::time::timeout(Duration::from_secs(2), async {
            self.commands
                .send(Command::CloseAfterEvent {
                    name: name.to_owned(),
                    payload,
                    reply,
                })
                .await
                .map_err(|_| RpcError::Closed(self.current_close_reason()))?;
            let result = response
                .await
                .unwrap_or_else(|_| Err(RpcError::Closed(self.current_close_reason())));
            self.closed().await;
            result
        })
        .await;
        if let Ok(result) = outcome {
            result
        } else {
            self.close(CloseReason::Closed);
            Err(RpcError::Remote(RemoteError::new(
                codes::TIMEOUT,
                TIMEOUT_MESSAGE,
            )))
        }
    }

    /// Closes the session, sending a best-effort close message first.
    pub fn close(&self, reason: CloseReason) {
        self.close_request.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(reason);
                true
            } else {
                false
            }
        });
    }

    /// Waits until the session closes and returns its reason.
    pub async fn closed(&self) -> CloseReason {
        let mut state = self.closed_state.clone();
        loop {
            if let Some(reason) = *state.borrow() {
                return reason;
            }
            if state.changed().await.is_err() {
                return CloseReason::Shutdown;
            }
        }
    }

    fn current_close_reason(&self) -> CloseReason {
        (*self.closed_state.borrow()).unwrap_or(CloseReason::TransportError)
    }
}

enum Command {
    CloseAfterEvent {
        name: String,
        payload: Value,
        reply: oneshot::Sender<Result<(), RpcError>>,
    },
    Request {
        method: String,
        params: Value,
        timeout: RequestTimeout,
        response: oneshot::Sender<Result<Value, RpcError>>,
    },
    Event {
        name: String,
        payload: Value,
    },
}

struct PendingRequest {
    response: oneshot::Sender<Result<Value, RpcError>>,
    deadline: Option<Instant>,
    admission: Option<RequestAdmission>,
}

enum RequestAdmission {
    Waiting(AbortHandle),
    Leased(ReplyLease),
}

impl PendingRequest {
    fn release(&mut self) {
        match self.admission.take() {
            Some(RequestAdmission::Waiting(abort)) => abort.abort(),
            Some(RequestAdmission::Leased(lease)) => drop(lease),
            None => {}
        }
    }
}

enum Message {
    Request {
        id: u64,
        method: String,
        params: Value,
    },
    Success {
        id: u64,
        value: Value,
    },
    Failure {
        id: u64,
        error: RemoteError,
    },
    Event {
        name: String,
        payload: Value,
    },
    Close,
}

/// Starts the session's single RPC task and returns its handle.
pub fn spawn<T: Transport, H: Handler>(
    transport: T,
    inbound: mpsc::Receiver<Inbound>,
    handler: H,
    options: RpcOptions,
) -> RpcHandle {
    let (commands_tx, commands_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (close_request_tx, close_request_rx) = watch::channel(None);
    let (closed_state_tx, closed_state_rx) = watch::channel(None);
    let cancelled = Arc::new(Notify::new());
    let handle = RpcHandle {
        commands: commands_tx,
        close_request: close_request_tx,
        closed_state: closed_state_rx,
        cancelled: Arc::clone(&cancelled),
    };
    tokio::spawn(run_peer(
        transport,
        inbound,
        ArcHandler(std::sync::Arc::new(handler)),
        commands_rx,
        close_request_rx,
        (closed_state_tx, cancelled),
        options,
    ));
    handle
}

struct ArcHandler<H>(std::sync::Arc<H>);

impl<H: Handler> Clone for ArcHandler<H> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

async fn run_peer<T: Transport, H: Handler>(
    transport: T,
    mut inbound: mpsc::Receiver<Inbound>,
    handler: ArcHandler<H>,
    mut commands: mpsc::Receiver<Command>,
    mut close_request: watch::Receiver<Option<CloseReason>>,
    (closed_state, cancelled): (watch::Sender<Option<CloseReason>>, Arc<Notify>),
    options: RpcOptions,
) {
    let keepalive_interval = options.keepalive_interval.max(Duration::from_millis(1));
    let mut keepalive =
        tokio::time::interval_at(Instant::now() + keepalive_interval, keepalive_interval);
    keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_inbound_at = Instant::now();
    let mut next_id = 1_u64;
    let mut pending = HashMap::<u64, PendingRequest>::new();
    let mut admissions = FuturesUnordered::new();
    let mut request_deadlines = BTreeSet::<(Instant, u64)>::new();
    let mut request_timeout = Box::pin(tokio::time::sleep_until(Instant::now()));
    // Each request's charge stays with its result until the answer is sent.
    let mut served =
        JoinSet::<(u64, Result<Value, RemoteError>, Charge, Option<CloseReason>)>::new();
    let max_pending = options.max_pending.min(MAX_PENDING);
    let max_served = options.max_served.min(MAX_SERVED);

    let (reason, send_close) = loop {
        tokio::select! {
            changed = close_request.changed() => {
                if changed.is_err() {
                    break (CloseReason::Shutdown, false);
                }
                if let Some(reason) = *close_request.borrow() {
                    break (reason, true);
                }
            }
            message = inbound.recv() => {
                match message {
                    Some(Inbound::Activity) => last_inbound_at = Instant::now(),
                    Some(Inbound::Closed(reason)) => break (reason, false),
                    Some(Inbound::Message(value, charge)) => {
                        last_inbound_at = Instant::now();
                        let Some(message) = parse_message(value) else {
                            break (CloseReason::ProtocolError, false);
                        };
                        match message {
                            Message::Request { id, method, params } => {
                                // Finished but unjoined results count too: `served`
                                // holds them until their response is sent.
                                if served.len() >= max_served {
                                    match send_error_response(&transport, id, &served_queue_full_error()) {
                                        Err(SendError::Closed) => break (CloseReason::TransportError, false),
                                        Ok(()) | Err(SendError::Unencodable | SendError::Busy | SendError::Closing(_)) => {}
                                    }
                                } else {
                                    let handler = handler.clone();
                                    served.spawn(async move {
                                        let result = handler.0.request(method.clone(), params).await;
                                        let close = handler.0.close_after_response(&method, &result);
                                        (id, result, charge, close)
                                    });
                                }
                            }
                            Message::Success { id, value } => {
                                if let Some(mut pending_request) = pending.remove(&id) {
                                    pending_request.release();
                                    if let Some(deadline) = pending_request.deadline {
                                        request_deadlines.remove(&(deadline, id));
                                        let next = request_deadlines
                                            .first()
                                            .map_or_else(Instant::now, |(deadline, _)| *deadline);
                                        request_timeout.as_mut().reset(next);
                                    }
                                    let _ = pending_request.response.send(Ok(value));
                                }
                            }
                            Message::Failure { id, error } => {
                                if let Some(mut pending_request) = pending.remove(&id) {
                                    pending_request.release();
                                    if let Some(deadline) = pending_request.deadline {
                                        request_deadlines.remove(&(deadline, id));
                                        let next = request_deadlines
                                            .first()
                                            .map_or_else(Instant::now, |(deadline, _)| *deadline);
                                        request_timeout.as_mut().reset(next);
                                    }
                                    let _ = pending_request.response.send(Err(RpcError::Remote(error)));
                                }
                            }
                            Message::Event { name, payload } => {
                                if name != KEEPALIVE_EVENT {
                                    handler.0.event(name, payload);
                                }
                            }
                            Message::Close => break (CloseReason::PeerClosed, false),
                        }
                    }
                    None => break (CloseReason::PeerOffline, false),
                }
            }
            command = commands.recv() => {
                match command {
                    Some(Command::CloseAfterEvent { name, payload, reply }) => {
                        let result = send_final(&transport, &event_message(&name, payload)).await;
                        let _ = reply.send(result.map_err(|error| match error {
                            SendError::Unencodable => RpcError::Unencodable,
                            SendError::Busy => queue_full_error(),
                            SendError::Closed => RpcError::Closed(CloseReason::TransportError),
                            SendError::Closing(reason) => RpcError::Closed(reason),
                        }));
                        break (CloseReason::Closed, true);
                    }
                    Some(Command::Request { method, params, timeout, response }) => {
                        if response.is_closed() {
                            continue;
                        }
                        if pending.len() >= max_pending {
                            let _ = response.send(Err(queue_full_error()));
                            continue;
                        }
                        if next_id > MAX_SAFE_ID {
                            let _ = response.send(Err(RpcError::IdExhausted));
                            continue;
                        }
                        let id = next_id;
                        next_id += 1;
                        let message = request_message(id, &method, params);
                        let error = match transport.start_request(id, message) {
                            Ok(admission) => {
                                let admission = match admission {
                                    Admission::Now(lease) => RequestAdmission::Leased(lease),
                                    Admission::Later(DeferredRequest { abort, registration, ack }) => {
                                        admissions.push(Abortable::new(ack, registration).map(move |result| {
                                            (id, result.ok().map(|ack| ack.unwrap_or(Err(SendError::Closed))))
                                        }));
                                        RequestAdmission::Waiting(abort)
                                    }
                                };
                                let deadline = match timeout {
                                    RequestTimeout::Default => Some(options.request_timeout),
                                    RequestTimeout::After(duration) => Some(duration),
                                    RequestTimeout::Never => None,
                                }.map(|duration| Instant::now() + duration);
                                if let Some(deadline) = deadline {
                                    if request_deadlines.first().is_none_or(|(first, _)| deadline < *first) {
                                        request_timeout.as_mut().reset(deadline);
                                    }
                                    request_deadlines.insert((deadline, id));
                                }
                                pending.insert(id, PendingRequest { response, deadline, admission: Some(admission) });
                                continue;
                            }
                            Err(SendError::Closed) => {
                                let _ = response.send(Err(RpcError::Closed(CloseReason::TransportError)));
                                break (CloseReason::TransportError, false);
                            }
                            Err(error) => request_send_error(error),
                        };
                        let _ = response.send(Err(error));
                    }
                    Some(Command::Event { name, payload }) => {
                        let message = event_message(&name, payload);
                        match transport.send(&message) {
                            // Fire-and-forget: an event the queue cannot take is dropped.
                            Ok(()) | Err(SendError::Unencodable | SendError::Busy | SendError::Closing(_)) => {}
                            Err(SendError::Closed) => break (CloseReason::TransportError, false),
                        }
                    }
                    None => break (CloseReason::Shutdown, false),
                }
            }
            Some((id, result)) = admissions.next(), if !admissions.is_empty() => {
                match (result, pending.get_mut(&id)) {
                    (Some(Ok(lease)), Some(request)) => request.admission = Some(RequestAdmission::Leased(lease)),
                    (Some(Err(error)), Some(_)) => {
                        let Some(request) = pending.remove(&id) else { continue };
                        if let Some(deadline) = request.deadline {
                            request_deadlines.remove(&(deadline, id));
                        }
                        let _ = request.response.send(Err(request_send_error(error)));
                        if error == SendError::Closed {
                            break (CloseReason::TransportError, false);
                        }
                    }
                    _ => {}
                }
            }
            () = cancelled.notified() => {
                pending.retain(|id, request| {
                    if !request.response.is_closed() {
                        return true;
                    }
                    request.release();
                    if let Some(deadline) = request.deadline {
                        request_deadlines.remove(&(deadline, *id));
                    }
                    false
                });
                if let Some(&(next_deadline, _)) = request_deadlines.first() {
                    request_timeout.as_mut().reset(next_deadline);
                }
            }
            () = request_timeout.as_mut(), if !request_deadlines.is_empty() => {
                let now = Instant::now();
                while let Some(&(deadline, id)) = request_deadlines.first() {
                    if deadline > now {
                        break;
                    }
                    request_deadlines.remove(&(deadline, id));
                    if let Some(mut pending_request) = pending.remove(&id) {
                        pending_request.release();
                        let timeout_error = RemoteError::new(codes::TIMEOUT, TIMEOUT_MESSAGE);
                        let _ = pending_request.response.send(Err(RpcError::Remote(timeout_error)));
                    }
                }
                if let Some(&(next_deadline, _)) = request_deadlines.first() {
                    request_timeout.as_mut().reset(next_deadline);
                }
            }
            Some(result) = served.join_next(), if !served.is_empty() => {
                if let Ok((id, result, _charge, close)) = result {
                    if let Some(reason) = close {
                        let message = match result {
                            Ok(value) => success_response(id, value),
                            Err(error) => error_response(id, &error),
                        };
                        let _ = send_final(&transport, &message).await;
                        break (reason, true);
                    }
                    let sent = match result {
                        Ok(value) => match transport.send(&success_response(id, value)) {
                            Err(SendError::Unencodable) => send_error_response(
                                &transport,
                                id,
                                &RemoteError::new("unsupported_value", "Remote response could not be serialized."),
                            ),
                            Err(SendError::Busy) => {
                                send_error_response(&transport, id, &served_queue_full_error())
                            }
                            other => other,
                        },
                        Err(error) => send_error_response(&transport, id, &error),
                    };
                    match sent {
                        // A reply the queue still cannot take is dropped; the
                        // peer's own request timeout answers it.
                        Ok(()) | Err(SendError::Unencodable | SendError::Busy | SendError::Closing(_)) => {}
                        Err(SendError::Closed) => break (CloseReason::TransportError, false),
                    }
                }
            }
            _ = keepalive.tick() => {
                if Instant::now().duration_since(last_inbound_at) > options.idle_timeout {
                    break (CloseReason::Timeout, false);
                }
                match transport.send(&keepalive_message()) {
                    // A full queue is itself traffic: skip this keepalive.
                    Ok(()) | Err(SendError::Unencodable | SendError::Busy | SendError::Closing(_)) => {}
                    Err(SendError::Closed) => break (CloseReason::TransportError, false),
                }
            }
        }
    };

    if send_close {
        let _ = send_final(&transport, &close_message(reason)).await;
    }
    transport.close(reason);
    served.abort_all();
    for mut pending_request in pending.into_values() {
        pending_request.release();
        let _ = pending_request.response.send(Err(RpcError::Closed(reason)));
    }
    closed_state.send_replace(Some(reason));
}

fn request_send_error(error: SendError) -> RpcError {
    match error {
        SendError::Unencodable => RpcError::Unencodable,
        SendError::Busy => queue_full_error(),
        SendError::Closing(reason) => RpcError::Closed(reason),
        SendError::Closed => RpcError::Closed(CloseReason::TransportError),
    }
}

// Retry only whole-message refusals: no bytes or counters advance on Busy.
async fn send_final<T: Transport>(transport: &T, message: &Value) -> Result<(), SendError> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match transport.send(message) {
                Err(SendError::Busy) => tokio::time::sleep(Duration::from_millis(10)).await,
                result => return result,
            }
        }
    })
    .await
    .unwrap_or(Err(SendError::Busy))
}

fn parse_message(mut value: Value) -> Option<Message> {
    Some(match message_shape(&value)? {
        MessageShape::Request(id, method) => {
            let method = method.to_owned();
            let params = take(&mut value, "params")?;
            Message::Request { id, method, params }
        }
        MessageShape::Success(id) => {
            let value = take(&mut value, "value").unwrap_or(Value::Undefined);
            Message::Success { id, value }
        }
        MessageShape::Failure(id, message, code) => {
            let (message, code) = (message.to_owned(), code.map(str::to_owned));
            let error = RemoteError { message, code };
            Message::Failure { id, error }
        }
        MessageShape::Event(name) => {
            let name = name.to_owned();
            let payload = take(&mut value, "payload")?;
            Message::Event { name, payload }
        }
        MessageShape::Close => Message::Close,
    })
}

/// The wire shape of a message that the RPC peer accepts (wire spec §7).
pub(crate) enum MessageShape<'value> {
    Request(u64, &'value str),
    Success(u64),
    Failure(u64, &'value str, Option<&'value str>),
    Event(&'value str),
    Close,
}

/// Reads the wire shape of a message, or `None` when the RPC peer rejects
/// it. The inbound queue uses the same check to classify each message.
pub(crate) fn message_shape(value: &Value) -> Option<MessageShape<'_>> {
    Some(match value.get("kind")?.as_str()? {
        "request" => {
            let id = parse_id(value.get("id")?)?;
            let method = nonempty_string(value.get("method")?)?;
            value.get("params")?;
            MessageShape::Request(id, method)
        }
        "response" => {
            let id = parse_id(value.get("id")?)?;
            if value.get("ok")?.as_bool()? {
                return Some(MessageShape::Success(id));
            }
            let error = value.get("error")?;
            let code = match error.get("code") {
                Some(Value::String(code)) => Some(code.as_str()),
                Some(Value::Undefined) | None => None,
                Some(_) => return None,
            };
            MessageShape::Failure(id, error.get("message")?.as_str()?, code)
        }
        "event" => {
            let name = nonempty_string(value.get("name")?)?;
            value.get("payload")?;
            MessageShape::Event(name)
        }
        "close" => {
            value.get("reason")?.as_str()?;
            MessageShape::Close
        }
        _ => return None,
    })
}

/// Moves a key's value out of an object (the first, as [`Value::get`] finds),
/// so a payload is never copied.
fn take(value: &mut Value, key: &str) -> Option<Value> {
    let Value::Object(entries) = value else {
        return None;
    };
    entries
        .iter_mut()
        .find(|(entry, _)| entry == key)
        .map(|(_, value)| std::mem::replace(value, Value::Undefined))
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the value is finite, nonnegative, integral, and within JavaScript's safe integer range"
)]
fn parse_id(value: &Value) -> Option<u64> {
    let number = value.as_f64()?;
    if (0.0..=MAX_SAFE_ID_F64).contains(&number) && number.fract() == 0.0 {
        Some(number as u64)
    } else {
        None
    }
}

fn nonempty_string(value: &Value) -> Option<&str> {
    let string = value.as_str()?;
    (!string.is_empty()).then_some(string)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "request IDs are capped at JavaScript's exactly representable integer limit"
)]
pub(super) fn request_message(id: u64, method: &str, params: Value) -> Value {
    Value::object([
        ("kind", Value::String("request".to_owned())),
        ("id", Value::Number(id as f64)),
        ("method", Value::String(method.to_owned())),
        ("params", params),
    ])
}

#[expect(
    clippy::cast_precision_loss,
    reason = "request IDs are capped at JavaScript's exactly representable integer limit"
)]
fn success_response(id: u64, value: Value) -> Value {
    Value::object([
        ("kind", Value::String("response".to_owned())),
        ("id", Value::Number(id as f64)),
        ("ok", Value::Bool(true)),
        ("value", value),
    ])
}

#[expect(
    clippy::cast_precision_loss,
    reason = "request IDs are capped at JavaScript's exactly representable integer limit"
)]
fn error_response(id: u64, error: &RemoteError) -> Value {
    let error = match &error.code {
        Some(code) => Value::object([
            ("message", Value::String(error.message.clone())),
            ("code", Value::String(code.clone())),
        ]),
        None => Value::object([("message", Value::String(error.message.clone()))]),
    };
    Value::object([
        ("kind", Value::String("response".to_owned())),
        ("id", Value::Number(id as f64)),
        ("ok", Value::Bool(false)),
        ("error", error),
    ])
}

fn send_error_response<T: Transport>(
    transport: &T,
    id: u64,
    error: &RemoteError,
) -> Result<(), SendError> {
    transport.send(&error_response(id, error))
}

fn event_message(name: &str, payload: Value) -> Value {
    Value::object([
        ("kind", Value::String("event".to_owned())),
        ("name", Value::String(name.to_owned())),
        ("payload", payload),
    ])
}

fn keepalive_message() -> Value {
    event_message(KEEPALIVE_EVENT, Value::Null)
}

fn close_message(reason: CloseReason) -> Value {
    Value::object([
        ("kind", Value::String("close".to_owned())),
        ("reason", Value::String(reason.as_str().to_owned())),
    ])
}

fn queue_full_error() -> RpcError {
    RpcError::Remote(RemoteError::new(
        codes::QUEUE_FULL,
        LOCAL_QUEUE_FULL_MESSAGE,
    ))
}

fn served_queue_full_error() -> RemoteError {
    RemoteError::new(codes::QUEUE_FULL, SERVED_QUEUE_FULL_MESSAGE)
}

#[cfg(test)]
mod tests {
    fn inbound_message(value: Value) -> Inbound {
        Inbound::Message(value, Charge::none())
    }

    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone)]
    struct TestTransport {
        outbound: mpsc::Sender<Value>,
        close_reason: Arc<Mutex<Option<CloseReason>>>,
        /// Each reservation and release, with its request id.
        calls: Arc<Mutex<Vec<(&'static str, u64)>>>,
    }

    impl Transport for TestTransport {
        fn send(&self, message: &Value) -> Result<(), SendError> {
            self.outbound
                .try_send(message.clone())
                .map_err(|_| SendError::Closed)
        }

        fn start_request(&self, id: u64, message: Value) -> Result<Admission, SendError> {
            self.send(&message)?;
            self.calls.lock().expect("test lock").push(("reserve", id));
            let calls = Arc::clone(&self.calls);
            Ok(Admission::Now(ReplyLease::new(move || {
                calls.lock().expect("test lock").push(("release", id));
            })))
        }

        fn close(&self, reason: CloseReason) {
            *self.close_reason.lock().expect("test lock") = Some(reason);
        }
    }

    struct NoopHandler;

    impl Handler for NoopHandler {
        async fn request(&self, _method: String, _params: Value) -> Result<Value, RemoteError> {
            tokio::task::yield_now().await;
            Ok(Value::Undefined)
        }

        fn event(&self, _name: String, _payload: Value) {}
    }

    struct WaitingHandler;

    impl Handler for WaitingHandler {
        async fn request(&self, _method: String, _params: Value) -> Result<Value, RemoteError> {
            std::future::pending().await
        }

        fn event(&self, _name: String, _payload: Value) {}
    }

    type TestPeer = (
        RpcHandle,
        mpsc::Sender<Inbound>,
        mpsc::Receiver<Value>,
        Arc<Mutex<Option<CloseReason>>>,
    );

    fn test_peer<H: Handler>(handler: H, options: RpcOptions) -> TestPeer {
        let (inbound_tx, inbound_rx) = mpsc::channel(128);
        let (outbound_tx, outbound_rx) = mpsc::channel(2048);
        let close_reason = Arc::new(Mutex::new(None));
        let transport = TestTransport {
            outbound: outbound_tx,
            close_reason: close_reason.clone(),
            calls: Arc::default(),
        };
        (
            spawn(transport, inbound_rx, handler, options),
            inbound_tx,
            outbound_rx,
            close_reason,
        )
    }

    fn keys(value: &Value) -> Vec<&str> {
        match value {
            Value::Object(entries) => entries.iter().map(|(key, _)| key.as_str()).collect(),
            _ => Vec::new(),
        }
    }

    #[tokio::test]
    async fn writes_request_event_response_and_close_in_wire_key_order() {
        let (handle, inbound, mut outbound, _) = test_peer(NoopHandler, RpcOptions::default());
        let request_handle = handle.clone();
        let request = tokio::spawn(async move {
            request_handle
                .request("ask", Value::Null, RequestTimeout::Never)
                .await
        });
        let request_message = outbound.recv().await.expect("request message");
        assert_eq!(keys(&request_message), ["kind", "id", "method", "params"]);
        assert_eq!(request_message.get("id"), Some(&Value::Number(1.0)));
        inbound
            .send(inbound_message(Value::object([
                ("kind", Value::String("response".to_owned())),
                ("id", Value::Number(1.0)),
                ("ok", Value::Bool(true)),
            ])))
            .await
            .expect("inbound response");
        assert_eq!(request.await.expect("request task"), Ok(Value::Undefined));

        handle.event("notice", Value::Null).expect("event send");
        let event = outbound.recv().await.expect("event message");
        assert_eq!(keys(&event), ["kind", "name", "payload"]);

        inbound
            .send(inbound_message(Value::object([
                ("kind", Value::String("request".to_owned())),
                ("id", Value::Number(9.0)),
                ("method", Value::String("answer".to_owned())),
                ("params", Value::Null),
            ])))
            .await
            .expect("inbound request");
        let response = outbound.recv().await.expect("response message");
        assert_eq!(keys(&response), ["kind", "id", "ok", "value"]);
        assert_eq!(response.get("id"), Some(&Value::Number(9.0)));

        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
        let close = outbound.recv().await.expect("close message");
        assert_eq!(keys(&close), ["kind", "reason"]);
        assert_eq!(
            close.get("reason"),
            Some(&Value::String("closed".to_owned()))
        );
    }

    #[tokio::test]
    async fn ordered_event_is_written_before_close() {
        let (handle, _inbound, mut outbound, _) = test_peer(NoopHandler, RpcOptions::default());
        handle
            .close_after_event("session.ended", Value::Null)
            .await
            .unwrap();
        let event = outbound.recv().await.unwrap();
        assert_eq!(
            event.get("name").and_then(Value::as_str),
            Some("session.ended")
        );
        assert_eq!(
            outbound
                .recv()
                .await
                .unwrap()
                .get("kind")
                .and_then(Value::as_str),
            Some("close")
        );
        assert_eq!(handle.closed().await, CloseReason::Closed);
    }

    struct FinalResponse;

    impl Handler for FinalResponse {
        fn request(
            &self,
            _method: String,
            _params: Value,
        ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
            std::future::ready(Ok(Value::object([("revoked", Value::Bool(true))])))
        }

        fn close_after_response(
            &self,
            _method: &str,
            result: &Result<Value, RemoteError>,
        ) -> Option<CloseReason> {
            result.as_ref().ok().map(|_| CloseReason::Revoked)
        }

        fn event(&self, _name: String, _payload: Value) {}
    }

    #[tokio::test]
    async fn ordered_response_is_written_before_close() {
        let (handle, inbound, mut outbound, _) = test_peer(FinalResponse, RpcOptions::default());
        inbound
            .send(inbound_message(request_message(
                1,
                "pair.revoke",
                Value::Null,
            )))
            .await
            .unwrap();
        let response = outbound.recv().await.unwrap();
        assert_eq!(
            response.get("kind").and_then(Value::as_str),
            Some("response")
        );
        assert_eq!(
            response.get("value").unwrap().get("revoked"),
            Some(&Value::Bool(true))
        );
        assert_eq!(
            outbound
                .recv()
                .await
                .unwrap()
                .get("kind")
                .and_then(Value::as_str),
            Some("close")
        );
        assert_eq!(handle.closed().await, CloseReason::Revoked);
    }

    struct BusyTransport;

    impl Transport for BusyTransport {
        fn send(&self, _message: &Value) -> Result<(), SendError> {
            Err(SendError::Busy)
        }
        fn close(&self, _reason: CloseReason) {}
    }

    #[tokio::test(start_paused = true)]
    async fn ordered_close_is_bounded_when_the_transport_stays_busy() {
        let (_inbound, inbound) = mpsc::channel(1);
        let rpc = spawn(BusyTransport, inbound, NoopHandler, RpcOptions::default());
        assert!(
            rpc.close_after_event("session.ended", Value::Null)
                .await
                .is_err()
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rpc.closed())
                .await
                .unwrap(),
            CloseReason::Closed
        );
    }

    #[tokio::test]
    async fn malformed_message_closes_with_protocol_error() {
        let invalid_messages = [
            Value::object([
                ("kind", Value::String("request".to_owned())),
                ("id", Value::Number(-1.0)),
                ("method", Value::String("method".to_owned())),
                ("params", Value::Null),
            ]),
            Value::object([
                ("kind", Value::String("event".to_owned())),
                ("name", Value::String(String::new())),
                ("payload", Value::Null),
            ]),
            Value::object([
                ("kind", Value::String("response".to_owned())),
                ("id", Value::Number(0.5)),
                ("ok", Value::Bool(true)),
            ]),
        ];
        for invalid in invalid_messages {
            let (handle, inbound, _outbound, close_reason) =
                test_peer(NoopHandler, RpcOptions::default());
            inbound
                .send(inbound_message(invalid))
                .await
                .expect("invalid message");
            assert_eq!(handle.closed().await, CloseReason::ProtocolError);
            assert_eq!(
                *close_reason.lock().expect("test lock"),
                Some(CloseReason::ProtocolError)
            );
        }
    }

    #[tokio::test]
    async fn served_queue_full_and_unknown_method_errors_match_canopy() {
        let options = RpcOptions {
            max_served: 1,
            ..RpcOptions::default()
        };
        let (handle, inbound, mut outbound, _) = test_peer(WaitingHandler, options);
        for id in [1.0, 2.0] {
            inbound
                .send(inbound_message(Value::object([
                    ("kind", Value::String("request".to_owned())),
                    ("id", Value::Number(id)),
                    ("method", Value::String("waiting".to_owned())),
                    ("params", Value::Null),
                ])))
                .await
                .expect("inbound request");
        }
        let refusal = outbound.recv().await.expect("queue-full response");
        assert_eq!(refusal.get("ok"), Some(&Value::Bool(false)));
        let error = refusal.get("error").expect("error object");
        assert_eq!(
            error.get("code"),
            Some(&Value::String(codes::QUEUE_FULL.to_owned()))
        );
        assert_eq!(
            error.get("message"),
            Some(&Value::String("Too many requests at once.".to_owned()))
        );
        assert_eq!(
            RemoteError::unknown_method("missing"),
            RemoteError::new(codes::UNKNOWN_METHOD, "Unknown remote method missing.")
        );
        let limit = RemoteError::unknown_method(&"x".repeat(256));
        assert_eq!(limit, RemoteError::unknown_method(&"x".repeat(257)));
        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
    }

    /// Finishes a "gate" request when `gate` is notified; "instant" at once.
    struct GateHandler {
        gate: Arc<tokio::sync::Notify>,
        started: mpsc::Sender<()>,
    }

    impl Handler for GateHandler {
        async fn request(&self, method: String, _params: Value) -> Result<Value, RemoteError> {
            if method == "gate" {
                let _ = self.started.send(()).await;
                self.gate.notified().await;
            }
            Ok(Value::Null)
        }

        fn event(&self, _name: String, _payload: Value) {}
    }

    #[tokio::test]
    async fn finished_but_unjoined_results_count_toward_the_serve_limit() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let (started, mut started_rx) = mpsc::channel(1);
        let handler = GateHandler {
            gate: Arc::clone(&gate),
            started,
        };
        let options = RpcOptions {
            max_served: 1,
            ..RpcOptions::default()
        };
        let (handle, inbound, mut outbound, _) = test_peer(handler, options);
        let request = |id: f64, method: &str| {
            inbound_message(Value::object([
                ("kind", Value::String("request".to_owned())),
                ("id", Value::Number(id)),
                ("method", Value::String(method.to_owned())),
                ("params", Value::Null),
            ]))
        };
        // Each round finishes the held request in the same instant the next
        // arrives. The peer's loop then sees both ready and picks either: when
        // it reads the request first, the finished result is still in its set
        // and must count. (The old guard counted only running handlers, so it
        // never refused here.)
        let mut refused = 0;
        for round in 0..64_u32 {
            let held = f64::from(round * 2 + 1);
            inbound
                .send(request(held, "gate"))
                .await
                .expect("held request");
            started_rx.recv().await.expect("handler started");
            gate.notify_one();
            inbound
                .send(request(held + 1.0, "instant"))
                .await
                .expect("second request");
            for _ in 0..2 {
                let response = outbound.recv().await.expect("response");
                if response.get("id") == Some(&Value::Number(held + 1.0))
                    && response.get("ok") == Some(&Value::Bool(false))
                {
                    refused += 1;
                }
            }
        }
        assert!(refused > 0, "a finished, unjoined result was not counted");
        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
    }

    /// Records what a session budget holds at the moment each message is sent.
    struct BudgetWitness {
        budget: Arc<crate::budget::MemoryBudget>,
        held: mpsc::Sender<usize>,
    }

    impl Transport for BudgetWitness {
        fn send(&self, _message: &Value) -> Result<(), SendError> {
            let _ = self.held.try_send(self.budget.used());
            Ok(())
        }

        fn close(&self, _reason: CloseReason) {}
    }

    #[tokio::test]
    async fn a_request_holds_its_charge_until_its_answer_is_sent() {
        let session = crate::budget::MemoryBudget::new(1024);
        let manager = crate::budget::MemoryBudget::new(1024);
        let (held, mut held_at_send) = mpsc::channel(8);
        let (inbound, inbound_rx) = mpsc::channel(8);
        let handle = spawn(
            BudgetWitness {
                budget: Arc::clone(&session),
                held,
            },
            inbound_rx,
            NoopHandler,
            RpcOptions::default(),
        );
        let mut charge = Charge::new(&session, &manager);
        assert!(charge.resize(100));
        inbound
            .send(Inbound::Message(
                Value::object([
                    ("kind", Value::String("request".to_owned())),
                    ("id", Value::Number(1.0)),
                    ("method", Value::String("any".to_owned())),
                    ("params", Value::Null),
                ]),
                charge,
            ))
            .await
            .expect("request");
        // The answer goes out while the request's payload is still counted.
        assert_eq!(held_at_send.recv().await, Some(100));
        while session.used() != 0 {
            tokio::task::yield_now().await;
        }
        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn default_timeout_has_canopy_error_shape() {
        let options = RpcOptions {
            keepalive_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(300),
            ..RpcOptions::default()
        };
        let (handle, _inbound, mut outbound, _) = test_peer(WaitingHandler, options);
        let request_handle = handle.clone();
        let request = tokio::spawn(async move {
            request_handle
                .request("wait", Value::Null, RequestTimeout::Default)
                .await
        });
        let _ = outbound.recv().await.expect("request message");
        tokio::time::advance(Duration::from_secs(120)).await;
        assert_eq!(
            request.await.expect("request task"),
            Err(RpcError::Remote(RemoteError::new(
                codes::TIMEOUT,
                "The other computer took too long to answer."
            )))
        );
        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reservation_is_released_on_completion_and_on_timeout() {
        let (inbound, inbound_rx) = mpsc::channel(8);
        let (outbound, mut sent) = mpsc::channel(8);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let transport = TestTransport {
            outbound,
            close_reason: Arc::default(),
            calls: calls.clone(),
        };
        let handle = spawn(transport, inbound_rx, NoopHandler, RpcOptions::default());
        let mut requests = Vec::new();
        let after = RequestTimeout::After(Duration::from_secs(1));
        for timeout in [RequestTimeout::Never, after, RequestTimeout::Never] {
            let handle = handle.clone();
            requests.push(tokio::spawn(async move {
                handle.request("ask", Value::Null, timeout).await
            }));
            let _ = sent.recv().await.expect("request message");
        }
        let response = inbound_message(Value::object([
            ("kind", Value::String("response".to_owned())),
            ("id", Value::Number(1.0)),
            ("ok", Value::Bool(true)),
        ]));
        inbound.send(response).await.expect("response");
        assert!(requests.remove(0).await.expect("request 1").is_ok());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(requests.remove(0).await.expect("request 2").is_err());
        // Request 3 is released when the session closes.
        handle.close(CloseReason::Closed);
        assert_eq!(handle.closed().await, CloseReason::Closed);
        let reserved = [1, 2, 3].map(|id| ("reserve", id));
        let released = [1, 2, 3].map(|id| ("release", id));
        assert_eq!(
            calls.lock().expect("test lock")[..],
            [reserved, released].concat()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_request_releases_its_pending_entry_and_reply_slot() {
        let (_inbound, inbound_rx) = mpsc::channel(8);
        let (outbound, mut sent) = mpsc::channel(8);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let transport = TestTransport {
            outbound,
            close_reason: Arc::default(),
            calls: calls.clone(),
        };
        let options = RpcOptions {
            max_pending: 1,
            ..RpcOptions::default()
        };
        let rpc = spawn(transport, inbound_rx, NoopHandler, options);
        let first_rpc = rpc.clone();
        let first = tokio::spawn(async move {
            first_rpc
                .request("ask", Value::Null, RequestTimeout::Never)
                .await
        });
        assert_eq!(
            sent.recv().await.unwrap(),
            request_message(1, "ask", Value::Null)
        );
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(*calls.lock().unwrap(), [("reserve", 1), ("release", 1)]);

        let next =
            tokio::spawn(
                async move { rpc.request("ask", Value::Null, RequestTimeout::Never).await },
            );
        let request = tokio::time::timeout(Duration::from_secs(1), sent.recv()).await;
        assert_eq!(
            request.unwrap().unwrap(),
            request_message(2, "ask", Value::Null)
        );
        next.abort();
    }
}
