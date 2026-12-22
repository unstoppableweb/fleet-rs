//! A host-wide bounded writer. Answers reserve space before handlers run.
//! Use one budget for requests, answers, pushes, keepalives and RPC refusals.
//!
//! The RPC task calls [`Transport::send`] and reads the session's inbound
//! queue. A slow send stops those reads, and a full inbound queue closes the
//! session. So a large answer is priced once per snapshot generation and
//! copied on a blocking thread ([`Answer::ready_prepared`]): the RPC task only
//! moves it into the queue. The writer encodes it on a blocking thread too, so
//! the async workers stay free to read the relay.
//!
//! **Revocation order (a named limit).** The relay admits a
//! snapshot or a push only if the session still has access at that moment
//! (`Transport::send_if`, checked under the relay session lock, after the
//! encode). That check is the order point. The daemon's revocation does not
//! take the relay lock, so:
//! - once a revocation is in the daemon's memory (before the revoke reply),
//!   every later admission check fails, so no new snapshot is admitted for
//!   that device;
//! - what can still go out is only what was admitted before the revocation:
//!   the frames already in the relay's outbound queue (at most
//!   `fleet_relay::relay::MAX_QUEUED_BYTES`, 64 MiB, shared by every
//!   session), plus at most one message whose admission is in progress (the
//!   host has one writer, which sends one message at a time).

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use fleet_relay::{
    codec::Value,
    message,
    rpc::{Admission, CloseReason, DeferredRequest, ReplyLease, SendError, Transport},
};
use futures::future::AbortHandle;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::env::SlackAccess;
use crate::mirror::{StaleView, lock};

const QUEUED_MESSAGES: usize = 128;
// At most four served answers may be built or await transmission host-wide.
// Each is still capped by fleet-relay's per-message limit. Pushes are tiny.
const ANSWERS: usize = 4;
const BYTES_PER_SECOND: f64 = 8.0 * 1024.0 * 1024.0;
const FRAMES_PER_SECOND: f64 = 2000.0;

#[derive(Clone)]
pub(crate) struct Outbound {
    queue: mpsc::Sender<Write>,
    answers: Arc<Semaphore>,
    pressure: watch::Receiver<Duration>,
}

pub(crate) struct Writer {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Writer {
    pub(crate) async fn stop(self) {
        self.stop.send_replace(true);
        let _ = self.task.await;
    }
}

/// A check that a reply may still go out, read at relay admission.
pub(crate) type Gate = Arc<dyn Fn() -> bool + Send + Sync>;

struct Write {
    session: Arc<Session>,
    message: Value,
    cost: Cost,
    push: bool,
    stale_view: Option<StaleView>,
    // A prepared answer: the transport encodes it off the async workers.
    large: bool,
    slack: Option<SlackAccess>,
    _answer: Option<OwnedSemaphorePermit>,
    request: Option<RequestWrite>,
}

struct RequestWrite {
    id: u64,
    abort: AbortHandle,
    ack: oneshot::Sender<Result<ReplyLease, SendError>>,
}

struct Reservation {
    slot: mpsc::OwnedPermit<Write>,
    answer: OwnedSemaphorePermit,
}

pub(crate) struct Answer {
    reservation: Option<Reservation>,
    session: Arc<Session>,
}

impl Answer {
    // RPC will call Transport::send with this result next. Reserving here
    // keeps its synchronous send from losing an answer to outbound pressure.
    pub(crate) fn ready(mut self) {
        if let Some(reservation) = self.reservation.take() {
            lock(&self.session.state).answers.push_back(reservation);
        }
    }

    /// Hands a prepared answer to the RPC peer. The peer sends the stand-in
    /// that this returns, and [`QueuedTransport::send`] puts the answer back.
    /// The copy runs off the async workers, which also read the relay.
    pub(crate) async fn ready_prepared(self, prepared: Arc<Prepared>) -> Option<Value> {
        let reply = tokio::task::spawn_blocking(move || Arc::unwrap_or_clone(prepared))
            .await
            .ok()?;
        let token = {
            let mut state = lock(&self.session.state);
            state.next_token += 1;
            let token = state.next_token;
            state.prepared.insert(token, reply);
            token
        };
        self.ready();
        Some(Value::String(format!("{STAND_IN}{token}")))
    }
}

// A stand-in never leaves the host: send() replaces it, or refuses it.
const STAND_IN: &str = "\u{0}fleet-remote prepared answer ";

/// An answer value with its price, computed once and shared by every
/// controller that reads the same snapshot generation and parameters.
#[derive(Clone)]
pub(crate) struct Prepared {
    value: Value,
    cost: Result<Cost, SendError>,
    retained: usize,
    slack: Option<SlackAccess>,
}

impl Prepared {
    pub(crate) fn slack((value, access): crate::env::SlackReply) -> Arc<Self> {
        let mut reply = Self::new(value);
        reply.slack = Some(access);
        Arc::new(reply)
    }

    /// The memory this answer keeps while it is cached, in bytes, or `None`
    /// when it cannot be sent (such an answer is never cached).
    pub(crate) fn retained(&self) -> Option<usize> {
        self.cost.as_ref().ok().map(|_| self.retained)
    }

    /// Prices the value as a response with the longest request id, so the
    /// real response is never larger.
    pub(crate) fn new(value: Value) -> Self {
        let message = Value::object([
            ("kind", Value::from("response")),
            ("id", Value::Number(9_007_199_254_740_991.0)),
            ("ok", Value::Bool(true)),
            ("value", value),
        ]);
        let cost = cost(&message);
        let Value::Object(mut fields) = message else {
            unreachable!("built as an object above")
        };
        let value = fields.pop().map_or(Value::Undefined, |(_, value)| value);
        let retained = retained_bytes(&value);
        Self {
            value,
            cost,
            retained,
            slack: None,
        }
    }
}

struct State {
    pending: usize,
    closing: Option<CloseReason>,
    answers: VecDeque<Reservation>,
    prepared: HashMap<u64, Prepared>,
    next_token: u64,
    stale_pending: bool,
    last_push: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct HostInput {
    pub(crate) closed: Mutex<bool>,
    pub(crate) revoked: AtomicBool,
}

impl HostInput {
    pub(crate) fn can_reply(&self) -> bool {
        !self.revoked.load(Ordering::Acquire)
    }
}

struct Session {
    closing: Arc<HostInput>,
    transport: Arc<dyn Transport>,
    authorized: Box<dyn Fn() -> bool + Send + Sync>,
    // Whether a successful reply may still go out. Every successful reply
    // except the revoke reply passes it at relay admission. It is per session,
    // not per reply, because replies leave in completion order.
    replies: Box<dyn Fn() -> bool + Send + Sync>,
    state: Mutex<State>,
    done: watch::Sender<bool>,
    refused: watch::Sender<bool>,
}

#[derive(Clone)]
pub(crate) struct QueuedTransport {
    outbound: Outbound,
    session: Arc<Session>,
}

impl Outbound {
    pub(crate) fn start() -> (Self, Writer) {
        let (queue, mut receiver) = mpsc::channel::<Write>(QUEUED_MESSAGES);
        let (stop, mut stopped) = watch::channel(false);
        let (pressure, pressure_rx) = watch::channel(Duration::from_millis(500));
        let task = tokio::spawn(async move {
            let mut budget = Bucket::new();
            #[cfg(feature = "perf")]
            if let Some((bytes, frames)) = perf::budget() {
                budget = Bucket::with(bytes, frames);
            }
            let mut draining = false;
            let mut constrained_until = Instant::now();
            loop {
                let write = tokio::select! {
                    biased;
                    _ = stopped.changed(), if !draining => { draining = true; receiver.close(); receiver.recv().await },
                    write = receiver.recv() => write,
                };
                let Some(mut write) = write else {
                    break;
                };
                // Charge the encoded fragments, including crypto, envelope
                // and relay headers. All sessions share this one bucket.
                let mut sent_push = false;
                let request = write.request.take();
                if request.as_ref().is_none_or(|item| !item.abort.is_aborted()) {
                    let last_push = lock(&write.session.state).last_push;
                    if write.push
                        && let Some(last) = last_push
                    {
                        tokio::time::sleep_until(last + Duration::from_millis(500)).await;
                    }
                    let now = Instant::now();
                    let delay = budget.reserve(write.cost, now);
                    if !delay.is_zero() {
                        constrained_until = now + delay + Duration::from_secs(1);
                    }
                    // Keep pressure through small intervening frames, so a
                    // saturated bucket slows the rereads stale pushes cause.
                    let interval = if now < constrained_until {
                        Duration::from_secs(1).max(delay)
                    } else {
                        Duration::from_millis(500)
                    };
                    pressure.send_replace(interval.min(Duration::from_secs(5)));
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    if let Some(request) = request {
                        let closing = lock(&write.session.state).closing;
                        if !request.abort.is_aborted() {
                            let transport = &write.session.transport;
                            let result = match closing {
                                Some(reason) => Err(SendError::Closing(reason)),
                                None => transport
                                    .start_request(request.id, write.message)
                                    .and_then(|admission| match admission {
                                        Admission::Now(lease) => Ok(lease),
                                        Admission::Later(wait) => {
                                            // An inner transport admits at once.
                                            wait.abort.abort();
                                            Err(SendError::Closed)
                                        }
                                    }),
                            };
                            #[cfg(feature = "perf")]
                            if result.is_ok() {
                                perf::sent(write.cost.bytes, write.cost.frames);
                            }
                            let _ = request.ack.send(result);
                        }
                    } else if !write.push || (write.session.authorized)() {
                        // A relay queue can briefly fill from handshakes too.
                        // Keep this answer in its bounded slot until it fits.
                        let deadline = Instant::now() + Duration::from_secs(2);
                        loop {
                            if write.push && !(write.session.authorized)() {
                                break;
                            }
                            // Access can end during the budget wait or a
                            // Busy retry: check before every attempt.
                            refuse_lost_reply(&mut write);
                            // Snapshots, pushes and gated replies check access
                            // again when the relay admits them, after the
                            // encode.
                            let check = admission(&write);
                            let sent = if let Some(view) = &write.stale_view {
                                view.send_if_current(|| {
                                    send_gated(&write.session, &write.message, check.as_ref())
                                })
                            } else if write.large {
                                send_blocking(&write.session, &mut write.message, check).await
                            } else {
                                send_gated(&write.session, &write.message, check.as_ref())
                            };
                            match sent {
                                // Drop a push that lost its view or access.
                                // A snapshot that lost access becomes a refusal.
                                Ok(false) if write.push => break,
                                Ok(false) => {}
                                Ok(true) => {
                                    #[cfg(feature = "perf")]
                                    perf::sent(write.cost.bytes, write.cost.frames);
                                    sent_push = write.push;
                                    break;
                                }
                                Err(SendError::Busy) if Instant::now() >= deadline => {
                                    write.session.transport.close(CloseReason::TransportError);
                                    break;
                                }
                                Err(SendError::Busy) => {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                                _ => break,
                            }
                        }
                    }
                }
                let mut state = lock(&write.session.state);
                state.pending = state.pending.saturating_sub(1);
                if write.push {
                    state.stale_pending = false;
                }
                if sent_push {
                    state.last_push = Some(Instant::now());
                }
                if state.pending == 0
                    && let Some(reason) = state.closing
                {
                    write.session.transport.close(reason);
                    write.session.done.send_replace(true);
                }
            }
        });
        (
            Self {
                queue,
                answers: Arc::new(Semaphore::new(ANSWERS)),
                pressure: pressure_rx,
            },
            Writer { stop, task },
        )
    }

    #[cfg(test)]
    pub(crate) fn session<T: Transport>(
        &self,
        transport: T,
        authorized: impl Fn() -> bool + Send + Sync + 'static,
    ) -> QueuedTransport {
        self.session_with_replies(transport, authorized, || true, Arc::default())
    }

    /// A session whose successful replies (except the revoke reply) go out
    /// only while `replies` holds at relay admission.
    pub(crate) fn session_with_replies<T: Transport>(
        &self,
        transport: T,
        authorized: impl Fn() -> bool + Send + Sync + 'static,
        replies: impl Fn() -> bool + Send + Sync + 'static,
        closing: Arc<HostInput>,
    ) -> QueuedTransport {
        QueuedTransport {
            outbound: self.clone(),
            session: Arc::new(Session {
                closing,
                transport: Arc::new(transport),
                authorized: Box::new(authorized),
                replies: Box::new(replies),
                state: Mutex::new(State {
                    pending: 0,
                    closing: None,
                    answers: VecDeque::new(),
                    prepared: HashMap::new(),
                    next_token: 0,
                    stale_pending: false,
                    last_push: None,
                }),
                done: watch::channel(false).0,
                refused: watch::channel(false).0,
            }),
        }
    }

    pub(crate) fn push_interval(&self) -> Duration {
        *self.pressure.borrow()
    }
}

impl QueuedTransport {
    pub(crate) async fn closed(&self) {
        let mut done = self.session.done.subscribe();
        while !*done.borrow_and_update() {
            if done.changed().await.is_err() {
                break;
            }
        }
    }

    /// Waits until this session has queued a `remote_controller_refused`
    /// answer. The host then ends the session after that answer.
    pub(crate) async fn refused(&self) {
        let mut refused = self.session.refused.subscribe();
        let _ = refused.wait_for(|refused| *refused).await;
    }

    pub(crate) async fn answer(&self) -> Result<Answer, SendError> {
        let answer = Arc::clone(&self.outbound.answers)
            .acquire_owned()
            .await
            .map_err(|_| SendError::Closed)?;
        #[cfg(feature = "perf")]
        perf::answers(ANSWERS - self.outbound.answers.available_permits());
        let slot = self
            .outbound
            .queue
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| SendError::Closed)?;
        Ok(Answer {
            reservation: Some(Reservation { slot, answer }),
            session: Arc::clone(&self.session),
        })
    }

    pub(crate) fn send_stale(&self, message: &Value, view: StaleView) -> Result<(), SendError> {
        self.enqueue(message, Some(view))
    }

    fn enqueue(&self, message: &Value, stale_view: Option<StaleView>) -> Result<(), SendError> {
        let mut state = lock(&self.session.state);
        if state.closing.is_some() {
            return Err(SendError::Closed);
        }
        let push = message.get("name").and_then(Value::as_str) == Some("ipc.push");
        if push && state.stale_pending {
            return Err(SendError::Busy);
        }
        let response = message.get("kind").and_then(Value::as_str) == Some("response");
        let code = message
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_str);
        // The RPC peer emits queue_full itself, without calling the handler.
        let automatic = code == Some(fleet_relay::rpc::codes::QUEUE_FULL);
        let refused = response && code == Some(fleet_relay::rpc::codes::CONTROLLER_REFUSED);
        let stand_in = message
            .get("value")
            .and_then(Value::as_str)
            .and_then(|value| value.strip_prefix(STAND_IN));
        let prepared = match stand_in {
            Some(token) if response => Some(
                token
                    .parse()
                    .ok()
                    .and_then(|token| state.prepared.remove(&token))
                    .ok_or(SendError::Unencodable)?,
            ),
            _ => None,
        };
        let reservation = if response && !automatic {
            state.answers.pop_front()
        } else {
            None
        };
        let slot =
            match reservation {
                Some(reservation) => (reservation.slot, Some(reservation.answer)),
                None => (
                    self.outbound.queue.clone().try_reserve_owned().map_err(
                        |error| match error {
                            mpsc::error::TrySendError::Closed(_) => SendError::Closed,
                            mpsc::error::TrySendError::Full(_) => SendError::Busy,
                        },
                    )?,
                    None,
                ),
            };
        // Validate and price the message before queuing. A prepared answer
        // was priced once already, and moves in without a copy.
        let large = prepared.is_some();
        let slack = prepared.as_ref().and_then(|row| row.slack.clone());
        let (message, cost) = match prepared {
            Some(row) => (with_value(message, row.value), row.cost?),
            None => (message.clone(), cost(message)?),
        };
        state.pending += 1;
        if push {
            state.stale_pending = true;
        }
        slot.0.send(Write {
            session: Arc::clone(&self.session),
            message,
            cost,
            push,
            stale_view,
            large,
            slack,
            _answer: slot.1,
            request: None,
        });
        #[cfg(feature = "perf")]
        perf::queued(QUEUED_MESSAGES - self.outbound.queue.capacity());
        drop(state);
        if refused {
            self.session.refused.send_replace(true);
        }
        Ok(())
    }
}

impl Transport for QueuedTransport {
    fn send(&self, message: &Value) -> Result<(), SendError> {
        self.enqueue(message, None)
    }

    fn start_request(&self, id: u64, message: Value) -> Result<Admission, SendError> {
        let cost = cost(&message)?;
        let mut state = lock(&self.session.state);
        if let Some(reason) = state.closing {
            return Err(SendError::Closing(reason));
        }
        let slot = self.outbound.queue.clone().try_reserve_owned();
        let slot = slot.map_err(|error| match error {
            mpsc::error::TrySendError::Closed(_) => SendError::Closed,
            mpsc::error::TrySendError::Full(_) => SendError::Busy,
        })?;
        let (abort, registration) = AbortHandle::new_pair();
        let (ack, receiver) = oneshot::channel();
        let wait = DeferredRequest {
            abort: abort.clone(),
            registration,
            ack: receiver,
        };
        state.pending += 1;
        slot.send(Write {
            session: Arc::clone(&self.session),
            message,
            cost,
            push: false,
            stale_view: None,
            large: false,
            slack: None,
            _answer: None,
            request: Some(RequestWrite { id, abort, ack }),
        });
        #[cfg(feature = "perf")]
        perf::queued(QUEUED_MESSAGES - self.outbound.queue.capacity());
        Ok(Admission::Later(wait))
    }

    fn close(&self, reason: CloseReason) {
        *lock(&self.session.closing.closed) = true;
        let mut state = lock(&self.session.state);
        if state.closing.is_none() {
            state.closing = Some(reason);
        }
        state.answers.clear();
        state.prepared.clear();
        if state.pending == 0 {
            self.session.transport.close(reason);
            self.session.done.send_replace(true);
        }
    }
}

/// The memory a value keeps: its own size plus every owned allocation, by
/// capacity, with each container slot at its full size.
fn retained_bytes(value: &Value) -> usize {
    std::mem::size_of::<Value>() + heap_bytes(value)
}

// The heap a value owns, not counting the value itself.
fn heap_bytes(value: &Value) -> usize {
    use std::mem::size_of;
    match value {
        Value::String(text) | Value::StringObject(text) => text.capacity(),
        Value::Bytes(bytes)
        | Value::ArrayBuffer { bytes, .. }
        | Value::TypedArray { bytes, .. } => bytes.capacity(),
        Value::Array(items) | Value::Set(items) => {
            items.capacity() * size_of::<Value>() + items.iter().map(heap_bytes).sum::<usize>()
        }
        Value::Object(fields) => {
            fields.capacity() * size_of::<(String, Value)>()
                + fields
                    .iter()
                    .map(|(key, item)| key.capacity() + heap_bytes(item))
                    .sum::<usize>()
        }
        Value::Map(entries) => {
            entries.capacity() * size_of::<(Value, Value)>()
                + entries
                    .iter()
                    .map(|(key, item)| heap_bytes(key) + heap_bytes(item))
                    .sum::<usize>()
        }
        _ => 0,
    }
}

/// Replaces a snapshot answer with a refusal when its session lost access.
/// The host ends the session after this refusal, as after one refused at
/// request time.
fn refuse_lost_reply(write: &mut Write) {
    let lost = (is_snapshot(&write.message) && !(write.session.authorized)())
        || (checked_reply(&write.message) && !(write.session.replies)());
    if !lost {
        if write.slack.as_ref().is_some_and(|access| !access()) {
            let id = write.message.get("id").map(Value::to_json);
            write.message = serde_json::json!({"kind":"response","ok":false,"id":id,"error":{
                "code":fleet_relay::rpc::codes::CHANNEL_UNAVAILABLE,
                "message":"This computer isn't listening for Slack mentions yet."}})
            .into();
        }
        return;
    }
    let id = write.message.get("id").cloned().unwrap_or(Value::Null);
    write.message = Value::object([
        ("kind", Value::from("response")),
        ("id", id),
        ("ok", Value::Bool(false)),
        (
            "error",
            Value::object([
                (
                    "code",
                    Value::from(fleet_relay::rpc::codes::CONTROLLER_REFUSED),
                ),
                (
                    "message",
                    Value::from("This computer has not allowed that device."),
                ),
            ]),
        ),
    ]);
    write.large = false;
    write.session.refused.send_replace(true);
}

/// The access check a write passes at relay admission, if any: the push
/// check for snapshots and pushes, and the reply check for every successful
/// reply except the revoke reply.
fn admission(write: &Write) -> Option<Gate> {
    let push = write.push || is_snapshot(&write.message);
    let reply = checked_reply(&write.message);
    if !push && !reply {
        return None;
    }
    let session = Arc::clone(&write.session);
    let slack = write.slack.clone();
    Some(Arc::new(move || {
        (!push || (session.authorized)())
            && (!reply || (session.replies)())
            && slack.as_ref().is_none_or(|access| access())
    }))
}

/// A successful reply other than the revoke reply. The revoke reply is the
/// only reply whose value is `{revoked: true}`, and it goes out after the
/// revocation by design.
fn checked_reply(message: &Value) -> bool {
    let revoke = matches!(
        message.get("value"),
        Some(Value::Object(fields)) if matches!(fields.as_slice(), [(key, Value::Bool(true))] if key == "revoked")
    );
    is_success(message) && !revoke
}

fn is_success(message: &Value) -> bool {
    message.get("kind").and_then(Value::as_str) == Some("response")
        && matches!(message.get("ok"), Some(Value::Bool(true)))
}

/// Sends on a blocking thread: the transport encodes and compresses there.
async fn send_blocking(
    session: &Arc<Session>,
    message: &mut Value,
    check: Option<Gate>,
) -> Result<bool, SendError> {
    let session = Arc::clone(session);
    let owned = std::mem::replace(message, Value::Undefined);
    let (sent, owned) =
        tokio::task::spawn_blocking(move || (send_gated(&session, &owned, check.as_ref()), owned))
            .await
            .map_err(|_| SendError::Closed)?;
    *message = owned;
    sent
}

/// Sends one write. A checked write goes only while its check holds at
/// relay admission.
fn send_gated(session: &Session, message: &Value, check: Option<&Gate>) -> Result<bool, SendError> {
    match check {
        Some(check) => session.transport.send_if(message, &|| check()),
        None => session.transport.send(message).map(|()| true),
    }
}

fn is_snapshot(message: &Value) -> bool {
    message
        .get("value")
        .and_then(|value| value.get("workspaces"))
        .is_some()
}

/// Copies the small response fields and moves the prepared value in.
fn with_value(message: &Value, value: Value) -> Value {
    let Value::Object(fields) = message else {
        return value;
    };
    let mut value = Some(value);
    Value::Object(
        fields
            .iter()
            .map(|(key, field)| {
                let field = match key.as_str() {
                    "value" => value.take().unwrap_or_else(|| field.clone()),
                    _ => field.clone(),
                };
                (key.clone(), field)
            })
            .collect(),
    )
}

#[derive(Clone, Copy)]
struct Cost {
    bytes: usize,
    frames: usize,
}

fn cost(message: &Value) -> Result<Cost, SendError> {
    let fragments = message::encode(message, fleet_relay::manager::MAX_SESSION_WRITE_BYTES)
        .map_err(|_| SendError::Unencodable)?;
    let frames = fragments.len();
    let overhead = fleet_relay::channel::OVERHEAD_BYTES
        + fleet_relay::envelope::HEADER_BYTES
        + fleet_relay::relay::FRAME_HEADER_BYTES;
    let bytes = fragments
        .iter()
        .map(|fragment| fragment.len() + overhead)
        .sum();
    // Transport::send writes one message's fragments atomically. A message
    // larger than the bucket cannot be paced at this API boundary.
    if bytes > 8 * 1024 * 1024 {
        return Err(SendError::Unencodable);
    }
    Ok(Cost { bytes, frames })
}

struct Bucket {
    at: Instant,
    bytes: f64,
    frames: f64,
    bytes_per_second: f64,
    frames_per_second: f64,
}

impl Bucket {
    fn new() -> Self {
        Self::with(BYTES_PER_SECOND, FRAMES_PER_SECOND)
    }

    fn with(bytes_per_second: f64, frames_per_second: f64) -> Self {
        Self {
            at: Instant::now(),
            bytes: bytes_per_second,
            frames: frames_per_second,
            bytes_per_second,
            frames_per_second,
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "message costs are capped at 8 MiB and fit exactly in f64"
    )]
    fn reserve(&mut self, cost: Cost, now: Instant) -> Duration {
        let (bytes_rate, frames_rate) = (self.bytes_per_second, self.frames_per_second);
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.bytes = (self.bytes + elapsed * bytes_rate).min(bytes_rate);
        self.frames = (self.frames + elapsed * frames_rate).min(frames_rate);
        let delay = ((cost.bytes as f64 - self.bytes) / bytes_rate)
            .max((cost.frames as f64 - self.frames) / frames_rate)
            .max(0.0);
        let wait = Duration::from_secs_f64(delay);
        self.bytes = (self.bytes + delay * bytes_rate - cost.bytes as f64).max(0.0);
        self.frames = (self.frames + delay * frames_rate - cost.frames as f64).max(0.0);
        self.at = now + wait;
        wait
    }
}

/// Measurement hooks for the opt-in scale test (`--features perf`). They are
/// process-wide, so only one host may run while a test reads them.
#[cfg(feature = "perf")]
pub mod perf {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Instant;

    use crate::mirror::lock;

    static BUDGET: Mutex<Option<(f64, f64)>> = Mutex::new(None);
    static QUEUE_PEAK: AtomicUsize = AtomicUsize::new(0);
    static ANSWER_PEAK: AtomicUsize = AtomicUsize::new(0);
    static SENDS: Mutex<Vec<Sent>> = Mutex::new(Vec::new());

    /// One message the writer handed to a session.
    #[derive(Debug, Clone, Copy)]
    pub struct Sent {
        /// When the writer sent it.
        pub at: Instant,
        /// Its charged bytes, with crypto, envelope and relay headers.
        pub bytes: usize,
        /// Its charged frames.
        pub frames: usize,
    }

    /// What the writer did since the last [`take`].
    #[derive(Debug, Default)]
    pub struct Stats {
        /// The most host queue slots in use (queued or reserved) at once.
        pub queue_peak: usize,
        /// The most served answers built or waiting at once.
        pub answer_peak: usize,
        /// Every send, in order.
        pub sends: Vec<Sent>,
    }

    /// Sets the byte and frame rates for hosts started after this call.
    pub fn set_budget(bytes_per_second: f64, frames_per_second: f64) {
        *lock(&BUDGET) = Some((bytes_per_second, frames_per_second));
    }

    /// Returns the measurements and starts new ones.
    pub fn take() -> Stats {
        Stats {
            queue_peak: QUEUE_PEAK.swap(0, Ordering::Relaxed),
            answer_peak: ANSWER_PEAK.swap(0, Ordering::Relaxed),
            sends: std::mem::take(&mut *lock(&SENDS)),
        }
    }

    pub(super) fn budget() -> Option<(f64, f64)> {
        *lock(&BUDGET)
    }

    pub(super) fn queued(used: usize) {
        QUEUE_PEAK.fetch_max(used, Ordering::Relaxed);
    }

    pub(super) fn answers(used: usize) {
        ANSWER_PEAK.fetch_max(used, Ordering::Relaxed);
    }

    pub(super) fn sent(bytes: usize, frames: usize) {
        lock(&SENDS).push(Sent {
            at: Instant::now(),
            bytes,
            frames,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_relay::rpc::{self, Handler, RemoteError, RequestTimeout, RpcOptions};

    #[test]
    fn one_bucket_caps_both_rates_across_a_burst() {
        for cost in [
            Cost {
                bytes: 1024 * 1024,
                frames: 20,
            },
            Cost {
                bytes: 100,
                frames: 1000,
            },
        ] {
            let mut bucket = Bucket::new();
            let started = Instant::now();
            let mut now = started;
            for _ in 0..64 {
                now += bucket.reserve(cost, now);
            }
            // Independent bound: a full initial second of credit, then the
            // aggregate cost divided by the host's rate, across 64 answers.
            let bytes = u32::try_from(cost.bytes * 64).unwrap();
            let frames = u32::try_from(cost.frames * 64).unwrap();
            let lower = (f64::from(bytes) / BYTES_PER_SECOND - 1.0)
                .max(f64::from(frames) / FRAMES_PER_SECOND - 1.0)
                .max(0.0);
            assert!(now.duration_since(started).as_secs_f64() + 0.000_001 >= lower);
        }
    }

    struct Sink {
        sent: Arc<Mutex<Vec<Value>>>,
        closed: Arc<AtomicBool>,
    }
    impl Transport for Sink {
        fn send(&self, message: &Value) -> Result<(), SendError> {
            lock(&self.sent).push(message.clone());
            Ok(())
        }
        fn close(&self, _: CloseReason) {
            self.closed.store(true, Ordering::Relaxed);
        }
    }

    /// Record markers, request IDs and reply slot releases.
    struct Requests(Arc<Mutex<Vec<(&'static str, u64)>>>);
    impl Transport for Requests {
        fn send(&self, _: &Value) -> Result<(), SendError> {
            lock(&self.0).push(("marker", 0));
            Ok(())
        }
        fn start_request(&self, id: u64, _: Value) -> Result<Admission, SendError> {
            lock(&self.0).push(("request", id));
            if id == 2 {
                return Err(SendError::Busy);
            }
            let calls = Arc::clone(&self.0);
            let lease = ReplyLease::new(move || lock(&calls).push(("finish", id)));
            Ok(Admission::Now(lease))
        }
        fn close(&self, _: CloseReason) {}
    }

    #[tokio::test]
    async fn a_late_request_success_releases_its_reply_slot_without_a_receiver() {
        let (outbound, writer) = Outbound::start();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let transport = outbound.session(Requests(Arc::clone(&calls)), || true);
        let start = |id| {
            let Admission::Later(wait) = transport.start_request(id, Value::Null).unwrap() else {
                panic!("Return a wait for admission.");
            };
            wait
        };
        drop(start(1).ack);
        let refused = start(2);
        assert!(matches!(refused.ack.await.unwrap(), Err(SendError::Busy)));
        // A late success with no receiver releases its slot; a Busy admission releases nothing.
        assert_eq!(
            *lock(&calls),
            [("request", 1), ("finish", 1), ("request", 2)]
        );
        writer.stop().await;
    }

    impl Handler for Requests {
        fn request(&self, _: String, _: Value) -> impl Future<Output = Result<Value, RemoteError>> {
            std::future::ready(Ok(Value::Null))
        }
        fn event(&self, _: String, _: Value) {}
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_request_uses_the_shared_writer() {
        use fleet_relay::budget::Charge;
        let (outbound, writer) = Outbound::start();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let other = outbound.session(Requests(Arc::clone(&calls)), || true);
        lock(&other.session.state).pending = 1;
        let preload = Write {
            session: other.session,
            message: Value::Null,
            cost: Cost {
                bytes: 0,
                frames: 2000,
            },
            push: false,
            stale_view: None,
            large: false,
            slack: None,
            _answer: None,
            request: None,
        };
        assert!(outbound.queue.try_send(preload).is_ok());
        let (inbound, incoming) = mpsc::channel(1);
        let queued = outbound.session(Requests(Arc::clone(&calls)), || true);
        let handler = Requests(Arc::clone(&calls));
        let rpc = rpc::spawn(queued.clone(), incoming, handler, RpcOptions::default());
        let mut waiting = std::pin::pin!(rpc.request("probe", Value::Null, RequestTimeout::Never));
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_secs_f64(0.5 / FRAMES_PER_SECOND)).await;
        assert_eq!(
            *lock(&calls),
            [("marker", 0)],
            "inner request ran before the shared frame refill"
        );
        let mut cancelled = Box::pin(rpc.request("cancel", Value::Null, RequestTimeout::Never));
        assert!(futures::poll!(&mut cancelled).is_pending());
        tokio::task::yield_now().await;
        assert_eq!(lock(&queued.session.state).pending, 2);
        drop(cancelled);
        rpc.event("marker", Value::Null).unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let value = Value::from("probe reply");
        let message = rpc::Inbound::Message(reply(1.0, value.clone()), Charge::none());
        inbound.try_send(message).unwrap();
        assert_eq!(waiting.await.unwrap(), value);
        let oversize = Value::Bytes(vec![0; fleet_relay::manager::MAX_SESSION_WRITE_BYTES]);
        let oversized = rpc.request("oversize", oversize, RequestTimeout::Default);
        assert_eq!(oversized.await, Err(rpc::RpcError::Unencodable));
        assert_eq!(
            *lock(&calls),
            [("marker", 0), ("request", 1), ("marker", 0), ("finish", 1)]
        );
        writer.stop().await;
    }

    #[tokio::test]
    async fn answers_wait_in_bounded_slots_and_close_drains_the_final_event() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let closing = Arc::new(HostInput::default());
        let access = closing.clone();
        let transport = outbound.session_with_replies(
            Sink {
                sent: Arc::clone(&sent),
                closed: Arc::clone(&closed),
            },
            || true,
            move || access.can_reply(),
            Arc::clone(&closing),
        );
        let mut held = Vec::new();
        for _ in 0..ANSWERS {
            held.push(transport.answer().await.unwrap());
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(10), transport.answer())
                .await
                .is_err()
        );
        assert_eq!(outbound.queue.capacity(), QUEUED_MESSAGES - ANSWERS);
        for answer in held {
            answer.ready();
            transport
                .send(&Value::object([
                    ("kind", Value::from("response")),
                    ("ok", Value::Bool(true)),
                    ("value", Value::Null),
                ]))
                .unwrap();
        }
        transport
            .send(&Value::object([
                ("kind", Value::from("event")),
                ("name", Value::from("session.ended")),
            ]))
            .unwrap();
        assert!(!*lock(&closing.closed));
        transport.close(CloseReason::Closed);
        assert!(*lock(&closing.closed), "Input after close");
        assert!(!closed.load(Ordering::Acquire));
        transport.closed().await;
        assert!(closed.load(Ordering::Relaxed));
        assert_eq!(lock(&sent).len(), ANSWERS + 1);
        assert!(is_success(&lock(&sent)[0]), "Queued reply");
        assert_eq!(
            lock(&sent)
                .last()
                .unwrap()
                .get("name")
                .and_then(Value::as_str),
            Some("session.ended")
        );
        writer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn queued_pushes_are_bounded_and_authorization_is_checked_at_send_time() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(true));
        let access = Arc::clone(&allowed);
        let transport = outbound.session(
            Sink {
                sent: Arc::clone(&sent),
                closed: Arc::new(AtomicBool::new(false)),
            },
            move || access.load(Ordering::Relaxed),
        );
        let stale = Value::object([
            ("kind", Value::from("event")),
            ("name", Value::from("ipc.push")),
            (
                "payload",
                Value::object([
                    ("channel", Value::from(crate::channels::STALE)),
                    ("args", Value::Array(Vec::new())),
                ]),
            ),
        ]);
        transport.send(&stale).unwrap();
        assert_eq!(transport.send(&stale), Err(SendError::Busy));
        allowed.store(false, Ordering::Relaxed);
        transport.close(CloseReason::Revoked);
        transport.closed().await;
        assert!(lock(&sent).is_empty(), "an unauthorized stale push escaped");
        writer.stop().await;
    }

    // Busy on the first attempt, and access ends during that wait.
    struct BusyOnce {
        sent: Arc<Mutex<Vec<Value>>>,
        allowed: Arc<AtomicBool>,
        busy: AtomicBool,
    }
    impl Transport for BusyOnce {
        fn send(&self, message: &Value) -> Result<(), SendError> {
            if !self.busy.swap(true, Ordering::Relaxed) {
                self.allowed.store(false, Ordering::Relaxed);
                return Err(SendError::Busy);
            }
            lock(&self.sent).push(message.clone());
            Ok(())
        }
        fn close(&self, _: CloseReason) {}
    }

    #[tokio::test(start_paused = true)]
    async fn access_lost_during_a_busy_retry_refuses_the_snapshot() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(true));
        let access = Arc::clone(&allowed);
        let transport = outbound.session(
            BusyOnce {
                sent: Arc::clone(&sent),
                allowed,
                busy: AtomicBool::new(false),
            },
            move || access.load(Ordering::Relaxed),
        );
        transport.answer().await.unwrap().ready();
        transport
            .send(&Value::object([
                ("kind", Value::from("response")),
                ("id", Value::Number(1.0)),
                ("ok", Value::Bool(true)),
                (
                    "value",
                    Value::object([("workspaces", Value::Array(Vec::new()))]),
                ),
            ]))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), transport.refused())
            .await
            .expect("the lost session is refused");
        transport.close(CloseReason::Revoked);
        transport.closed().await;
        let sent = lock(&sent).clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].get("value").is_none(), "the snapshot escaped");
        assert_eq!(
            sent[0]
                .get("error")
                .and_then(|error| error.get("code"))
                .and_then(Value::as_str),
            Some(fleet_relay::rpc::codes::CONTROLLER_REFUSED)
        );
        writer.stop().await;
    }

    // Access ends while the relay encodes the message: after any check made
    // before the send, and before the relay admits it to its queue.
    struct RevokedDuringEncode {
        sent: Arc<Mutex<Vec<Value>>>,
        allowed: Arc<AtomicBool>,
    }
    impl Transport for RevokedDuringEncode {
        fn send(&self, message: &Value) -> Result<(), SendError> {
            if message
                .get("value")
                .and_then(|value| value.get("workspaces"))
                .is_some()
            {
                self.allowed.store(false, Ordering::Relaxed);
            }
            lock(&self.sent).push(message.clone());
            Ok(())
        }
        fn send_if(&self, message: &Value, admit: &dyn Fn() -> bool) -> Result<bool, SendError> {
            self.allowed.store(false, Ordering::Relaxed);
            if !admit() {
                return Ok(false);
            }
            self.send(message).map(|()| true)
        }
        fn close(&self, _: CloseReason) {}
    }

    fn reply(id: f64, value: Value) -> Value {
        Value::object([
            ("kind", Value::from("response")),
            ("id", Value::Number(id)),
            ("ok", Value::Bool(true)),
            ("value", value),
        ])
    }

    #[tokio::test(start_paused = true)]
    async fn slack_reply_order() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let log = sent.clone();
        let allowed = Arc::new(AtomicBool::new(true));
        let access = allowed.clone();
        let queue = outbound.session(RevokedDuringEncode { sent, allowed }, || true);
        let valid = move || access.load(Ordering::Acquire);
        let status = Value::object([("state", Value::from("completed"))]);
        let read = Prepared::slack((status, Arc::new(valid)));
        queue.answer().await.unwrap().ready();
        let second = queue.answer().await.unwrap();
        let token = second.ready_prepared(read).await.unwrap();
        queue.send(&reply(2.0, token)).unwrap();
        queue.send(&reply(1.0, Value::from("hello"))).unwrap();
        queue.send(&reply(3.0, Value::from("command"))).unwrap();
        queue.close(CloseReason::Closed);
        queue.closed().await;
        writer.stop().await;
        let rows = lock(&log);
        assert_eq!(rows.len(), 3, "Slack reply count");
        assert!(rows[0].get("value").is_none(), "Slack admission");
        assert_eq!(rows[1].get("value"), Some(&Value::from("hello")), "Hello");
        assert_eq!(
            rows[2].get("value"),
            Some(&Value::from("command")),
            "Command"
        );
        assert!(!*queue.session.refused.borrow());
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_is_refused_when_access_ends_during_the_encode() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(true));
        let access = Arc::clone(&allowed);
        // The push check stays true: only the reply check sees the
        // revocation, as for an install id reply.
        let transport = outbound.session_with_replies(
            RevokedDuringEncode {
                sent: Arc::clone(&sent),
                allowed,
            },
            || true,
            move || access.load(Ordering::Relaxed),
            Arc::default(),
        );
        transport.answer().await.unwrap().ready();
        transport
            .send(&reply(
                1.0,
                Value::object([("installId", Value::from("install-1"))]),
            ))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), transport.refused())
            .await
            .expect("the lost session is refused");
        transport.close(CloseReason::Revoked);
        transport.closed().await;
        let sent = lock(&sent).clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].get("value").is_none(), "the install id escaped");
        writer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_normal_reply_cannot_take_the_revoke_replys_exemption() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(false));
        let access = Arc::clone(&allowed);
        // Access has ended: the revoke reply must go out, a normal reply not.
        let transport = outbound.session_with_replies(
            Sink {
                sent: Arc::clone(&sent),
                closed: Arc::new(AtomicBool::new(false)),
            },
            || true,
            move || access.load(Ordering::Relaxed),
            Arc::default(),
        );
        // Two answers are reserved in one order, and their replies leave in
        // the other order, as the RPC peer sends them in completion order.
        transport.answer().await.unwrap().ready();
        transport.answer().await.unwrap().ready();
        transport
            .send(&reply(2.0, Value::object([("revoked", Value::Bool(true))])))
            .unwrap();
        transport
            .send(&reply(
                1.0,
                Value::object([("installId", Value::from("install-1"))]),
            ))
            .unwrap();
        transport.close(CloseReason::Revoked);
        transport.closed().await;
        let sent = lock(&sent).clone();
        assert!(
            sent.iter().any(|message| message.get("value")
                == Some(&Value::object([("revoked", Value::Bool(true))]))),
            "the revoke reply goes out after the revocation: {sent:?}"
        );
        assert!(
            !sent.iter().any(|message| message
                .get("value")
                .and_then(|value| value.get("installId"))
                .is_some()),
            "a normal reply took the revoke reply's exemption: {sent:?}"
        );
        writer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn access_lost_during_the_encode_refuses_the_snapshot() {
        let (outbound, writer) = Outbound::start();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(true));
        let access = Arc::clone(&allowed);
        let transport = outbound.session(
            RevokedDuringEncode {
                sent: Arc::clone(&sent),
                allowed,
            },
            move || access.load(Ordering::Relaxed),
        );
        transport.answer().await.unwrap().ready();
        transport
            .send(&Value::object([
                ("kind", Value::from("response")),
                ("id", Value::Number(1.0)),
                ("ok", Value::Bool(true)),
                (
                    "value",
                    Value::object([("workspaces", Value::Array(Vec::new()))]),
                ),
            ]))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), transport.refused())
            .await
            .expect("the lost session is refused");
        transport.close(CloseReason::Revoked);
        transport.closed().await;
        let sent = lock(&sent).clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].get("value").is_none(), "the snapshot escaped");
        writer.stop().await;
    }

    struct AuditSink(Arc<Mutex<Vec<(Instant, usize, usize)>>>);
    impl Transport for AuditSink {
        fn send(&self, message: &Value) -> Result<(), SendError> {
            let fragments =
                message::encode(message, fleet_relay::manager::MAX_SESSION_WRITE_BYTES).unwrap();
            let bytes = fragments
                .iter()
                .map(|frame| {
                    frame.len()
                        + fleet_relay::channel::OVERHEAD_BYTES
                        + fleet_relay::envelope::HEADER_BYTES
                        + fleet_relay::relay::FRAME_HEADER_BYTES
                })
                .sum();
            lock(&self.0).push((Instant::now(), bytes, fragments.len()));
            Ok(())
        }
        fn close(&self, _: CloseReason) {}
    }

    #[tokio::test(start_paused = true)]
    async fn the_writer_paces_real_frames_from_four_controllers_under_a_burst() {
        let mut seed = 7_u32;
        let random: Vec<u8> = (0..65_000)
            .map(|_| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                seed.to_be_bytes()[0]
            })
            .collect();
        for (payload, count) in [(Value::Bytes(random), 192), (Value::Null, 4096)] {
            let (outbound, writer) = Outbound::start();
            let records = Arc::new(Mutex::new(Vec::new()));
            let controllers: Vec<_> = (0..4)
                .map(|_| outbound.session(AuditSink(Arc::clone(&records)), || true))
                .collect();
            let started = Instant::now();
            for index in 0..count {
                let transport = &controllers[index % 4];
                transport.answer().await.unwrap().ready();
                transport
                    .send(&Value::object([
                        ("kind", Value::from("response")),
                        ("value", payload.clone()),
                    ]))
                    .unwrap();
            }
            for transport in &controllers {
                transport.close(CloseReason::Shutdown);
            }
            for transport in &controllers {
                transport.closed().await;
            }
            {
                let records = lock(&records);
                assert_eq!(records.len(), count);
                let mut bytes = 0_u32;
                let mut frames = 0_u32;
                for (at, sent_bytes, sent_frames) in records.iter() {
                    bytes += u32::try_from(*sent_bytes).unwrap();
                    frames += u32::try_from(*sent_frames).unwrap();
                    let elapsed = at.duration_since(started).as_secs_f64();
                    assert!(
                        f64::from(bytes) <= BYTES_PER_SECOND * (elapsed + 1.0) + 1.0,
                        "byte bucket was bypassed"
                    );
                    assert!(
                        f64::from(frames) <= FRAMES_PER_SECOND * (elapsed + 1.0) + 1.0,
                        "frame bucket was bypassed"
                    );
                }
            }
            assert!(
                outbound.push_interval() > Duration::from_millis(500),
                "budget pressure must slow the stale rereads it causes"
            );
            writer.stop().await;
        }
    }
}
