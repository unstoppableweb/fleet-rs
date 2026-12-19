//! The connection engine: shared state plus the reader and writer tasks.
//!
//! One connection = two tasks and one [`Shared`]:
//!
//! - the **writer** owns the write half. Callers encode their message and
//!   push the frame bytes onto a bounded queue; the writer coalesces whatever
//!   is queued into one `write_all`, and renews the lease whenever it has been
//!   quiet for a lease interval. When every sender is gone it says `Goodbye`.
//! - the **reader** owns the read half and demultiplexes: `Response`s go to
//!   the oneshot registered under their request id, `Event`/`Deltas` to the
//!   bounded queue of their subscription, and `Goodbye`/EOF/errors close the
//!   connection, failing every waiter.
//!
//! The pending-request table and the subscription routes live behind one
//! mutex so that "register a subscription route" and "connection closed" are
//! atomic: a route can never be added to a dead connection and leave its
//! consumer waiting forever. The lock is never held across an `await`.
//!
//! The reader must never block on a slow consumer (it would stall every
//! response). A subscription queue that fills up is therefore torn down and
//! its consumer told to re-list ([`SnapshotReason::Lagged`]); delta batches
//! (lossy by contract) are dropped earlier, once the queue is half full, so
//! they can never push out durable events.

use std::collections::HashMap;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use fleet_protocol::{
    ClientCodec, ClientMessage, Codec, CreateSubscriptionReady, Cursor, DeltaBatch, EventBody,
    EventEnvelope, MAX_FRAME_LEN, Request, RequestBody, Response, ResponseBody, Salvage,
    ServerMessage, SnapshotReason, SubscriptionId, encode_message_into,
};
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::codec::FramedRead;
use tokio_util::sync::CancellationToken;

use crate::error::{ClientError, DisconnectReason, Result};

/// Undecodable messages tolerated in a row before the connection is closed.
const MAX_CONSECUTIVE_DECODE_FAILURES: u32 = 32;
/// Most queued frames coalesced into one socket write.
const WRITE_BATCH: usize = 64;
/// How long the final `Goodbye` may take to write.
const GOODBYE_WRITE: Duration = Duration::from_secs(1);

/// The outcome of one request, as delivered to its waiter.
pub(crate) type Reply = Result<ResponseBody>;

/// What the reader hands to a subscription's queue.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "events are the common case; boxing would cost an allocation per event"
)]
pub(crate) enum Raw {
    Event(EventEnvelope),
    Deltas(DeltaBatch),
    /// The consumer must re-list. `cursor` is the journal position of the
    /// notice, when it came with one.
    Snapshot {
        reason: SnapshotReason,
        cursor: Option<Cursor>,
    },
}

/// State shared between a subscription handle and the reader.
#[derive(Debug, Default)]
pub(crate) struct SubState {
    /// Set by the reader when it tore the route down because the consumer
    /// fell behind; the consumer reports `SnapshotRequired(Lagged)` once it
    /// has drained the queue.
    pub(crate) lagged: AtomicBool,
    /// Delta batches dropped for lack of queue space.
    pub(crate) dropped_deltas: AtomicU64,
}

/// Where a subscription's items go.
#[derive(Debug)]
pub(crate) struct Route {
    pub(crate) tx: mpsc::Sender<Raw>,
    pub(crate) state: Arc<SubState>,
}

/// A registered request awaiting its response.
#[derive(Debug)]
pub(crate) enum Slot {
    Reply(oneshot::Sender<Reply>),
    /// A `subscribe`: when the `Subscribed` response arrives, the reader
    /// installs `route` *before* handing over the reply, so no event for the
    /// new subscription can be missed.
    Subscribe {
        reply: oneshot::Sender<Reply>,
        route: Route,
    },
    CreateSubscribe {
        reply: oneshot::Sender<Reply>,
        startup: Option<(oneshot::Sender<CreateSubscriptionReady>, Route)>,
    },
}

#[derive(Debug)]
enum Table {
    Open {
        pending: HashMap<u64, Slot>,
        subs: HashMap<SubscriptionId, Route>,
    },
    Closed(DisconnectReason),
}

/// Connection state shared by handles, subscriptions and both tasks.
#[derive(Debug)]
pub(crate) struct Shared {
    codec: Codec,
    next_id: AtomicU64,
    table: Mutex<Table>,
    /// Weak so that the writer shuts down when the last client handle drops.
    out: mpsc::WeakSender<Bytes>,
    closed: watch::Sender<Option<DisconnectReason>>,
    /// Cancelled when the connection is closed, for either task.
    cancel: CancellationToken,
    #[cfg(windows)]
    pub(crate) pipe: Mutex<Option<std::os::windows::io::OwnedHandle>>,
}

impl Shared {
    pub(crate) fn new(codec: Codec, out: mpsc::WeakSender<Bytes>) -> Arc<Self> {
        Arc::new(Self {
            codec,
            next_id: AtomicU64::new(1),
            table: Mutex::new(Table::Open {
                pending: HashMap::new(),
                subs: HashMap::new(),
            }),
            out,
            closed: watch::channel(None).0,
            cancel: CancellationToken::new(),
            #[cfg(windows)]
            pipe: Mutex::new(None),
        })
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Encodes one client message as a complete frame.
    pub(crate) fn encode(&self, msg: &ClientMessage) -> Result<Bytes> {
        let mut buf = BytesMut::with_capacity(256);
        encode_message_into(&mut buf, self.codec, msg, MAX_FRAME_LEN)
            .map_err(|e| ClientError::Protocol(format!("cannot encode message: {e}")))?;
        Ok(buf.freeze())
    }

    /// Registers `slot` under `id`, or fails if the connection is closed.
    pub(crate) fn register(&self, id: u64, slot: Slot) -> Result<()> {
        match &mut *self.table.lock() {
            Table::Open { pending, .. } => {
                pending.insert(id, slot);
                Ok(())
            }
            Table::Closed(reason) => Err(ClientError::Disconnected(reason.clone())),
        }
    }

    /// Forgets a plain request whose caller went away. Subscribe slots stay:
    /// the reader must still see the response to clean up the subscription.
    pub(crate) fn forget(&self, id: u64) {
        if let Table::Open { pending, .. } = &mut *self.table.lock()
            && matches!(
                pending.get(&id),
                Some(Slot::Reply(_) | Slot::CreateSubscribe { startup: None, .. })
            )
        {
            pending.remove(&id);
        }
    }

    pub(crate) fn disconnected(&self) -> ClientError {
        ClientError::Disconnected(self.reason().unwrap_or(DisconnectReason::Eof))
    }

    pub(crate) fn reason(&self) -> Option<DisconnectReason> {
        self.closed.borrow().clone()
    }

    pub(crate) fn watch_closed(&self) -> watch::Receiver<Option<DisconnectReason>> {
        self.closed.subscribe()
    }

    /// Closes the connection: fails every waiter, ends every subscription
    /// and stops both tasks. The first reason wins.
    pub(crate) fn close(&self, reason: DisconnectReason) {
        let (pending, subs) = {
            let mut table = self.table.lock();
            match mem::replace(&mut *table, Table::Closed(reason.clone())) {
                Table::Open { pending, subs } => (pending, subs),
                Table::Closed(first) => {
                    *table = Table::Closed(first);
                    return;
                }
            }
        };
        tracing::debug!(%reason, "connection closed");
        for slot in pending.into_values() {
            let reply = match slot {
                Slot::Reply(reply)
                | Slot::Subscribe { reply, .. }
                | Slot::CreateSubscribe { reply, .. } => reply,
            };
            let _ = reply.send(Err(ClientError::Disconnected(reason.clone())));
        }
        drop(subs); // closes every subscription queue
        #[cfg(windows)]
        drop(self.pipe.lock().take());
        self.closed.send_replace(Some(reason));
        self.cancel.cancel();
    }

    /// Delivers a response to its waiter.
    fn complete(&self, response: Response) {
        let Response { id, result } = response;
        let (reply, value) = {
            let mut table = self.table.lock();
            let Table::Open { pending, subs } = &mut *table else {
                return;
            };
            match pending.remove(&id) {
                None => {
                    tracing::trace!(id, "response for an unknown or abandoned request");
                    return;
                }
                Some(Slot::Reply(reply) | Slot::CreateSubscribe { reply, .. }) => {
                    (reply, result.map_err(ClientError::Daemon))
                }
                Some(Slot::Subscribe { reply, route }) => match result {
                    Ok(body @ ResponseBody::Subscribed { sub, .. }) => {
                        subs.insert(sub, route);
                        (reply, Ok(body))
                    }
                    // `open_session` also starts a subscription.
                    Ok(ResponseBody::SessionOpened(opened)) => {
                        subs.insert(opened.sub, route);
                        (reply, Ok(ResponseBody::SessionOpened(opened)))
                    }
                    Ok(other) => (reply, Err(ClientError::unexpected("subscribe", &other))),
                    Err(error) => (reply, Err(ClientError::Daemon(error))),
                },
            }
        };
        // The subscribing caller gave up (timeout, cancellation): do not
        // leave a live subscription nobody reads.
        match reply.send(value) {
            Err(Ok(
                ResponseBody::Subscribed { sub, .. }
                | ResponseBody::SessionCreatedAndSubscribed { sub, .. },
            )) => self.detach(sub),
            Err(Ok(ResponseBody::SessionOpened(opened))) => self.detach(opened.sub),
            _ => {}
        }
    }

    fn start_create_subscription(&self, ready: CreateSubscriptionReady) {
        let abandoned = {
            let mut table = self.table.lock();
            let Table::Open { pending, subs } = &mut *table else {
                return;
            };
            let Some(Slot::CreateSubscribe { startup, .. }) = pending.get_mut(&ready.request)
            else {
                return;
            };
            let Some((started, route)) = startup.take() else {
                return;
            };
            subs.insert(ready.sub, route);
            let abandoned = started.send(ready).is_err();
            if abandoned {
                pending.remove(&ready.request);
            }
            abandoned
        };
        if abandoned {
            self.detach(ready.sub);
        }
    }

    /// Fails one pending request (its response could not be decoded).
    fn fail(&self, id: u64, error: ClientError) {
        let slot = match &mut *self.table.lock() {
            Table::Open { pending, .. } => pending.remove(&id),
            Table::Closed(_) => None,
        };
        if let Some(
            Slot::Reply(reply)
            | Slot::Subscribe { reply, .. }
            | Slot::CreateSubscribe { reply, .. },
        ) = slot
        {
            let _ = reply.send(Err(error));
        }
    }

    /// Routes a durable event to its subscription.
    fn route_event(&self, envelope: EventEnvelope) {
        let sub = envelope.sub;
        let (raw, terminal) = match envelope.body {
            EventBody::SnapshotRequired { reason } => (
                Raw::Snapshot {
                    reason,
                    cursor: Some(envelope.cursor),
                },
                // The daemon ends a lagged subscription (and may also use
                // this reason for a substituted event); either way the
                // consumer must resubscribe.
                reason == SnapshotReason::Lagged,
            ),
            _ => (Raw::Event(envelope), false),
        };
        let unsubscribe = {
            let mut table = self.table.lock();
            let Table::Open { subs, .. } = &mut *table else {
                return;
            };
            let Some(route) = subs.get(&sub) else {
                return;
            };
            match route.tx.try_send(raw) {
                Ok(()) if terminal => {
                    subs.remove(&sub);
                    true
                }
                Ok(()) => false,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    route.state.lagged.store(true, Ordering::Release);
                    subs.remove(&sub);
                    tracing::warn!(sub = sub.0, "subscriber fell behind; requiring a snapshot");
                    true
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    subs.remove(&sub);
                    true
                }
            }
        };
        if unsubscribe {
            self.queue_unsubscribe(sub);
        }
    }

    /// Routes a delta batch; lossy, so it yields to durable events.
    fn route_deltas(&self, batch: DeltaBatch) {
        let table = self.table.lock();
        let Table::Open { subs, .. } = &*table else {
            return;
        };
        let Some(route) = subs.get(&batch.sub) else {
            return;
        };
        let roomy = route.tx.capacity() * 2 > route.tx.max_capacity();
        if !roomy || route.tx.try_send(Raw::Deltas(batch)).is_err() {
            route.state.dropped_deltas.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// An event or delta batch for `sub` could not be decoded: the consumer
    /// has missed something and must re-list. The subscription goes on.
    fn route_lost(&self, sub: SubscriptionId) {
        if let Table::Open { subs, .. } = &*self.table.lock()
            && let Some(route) = subs.get(&sub)
            && route
                .tx
                .try_send(Raw::Snapshot {
                    reason: SnapshotReason::Lagged,
                    cursor: None,
                })
                .is_err()
        {
            // Full: the consumer is about to be told anyway.
            route.state.lagged.store(true, Ordering::Release);
        }
    }

    /// Stops routing to `sub`; `false` if the connection is closed.
    pub(crate) fn remove_route(&self, sub: SubscriptionId) -> bool {
        match &mut *self.table.lock() {
            Table::Open { subs, .. } => {
                subs.remove(&sub);
                true
            }
            Table::Closed(_) => false,
        }
    }

    /// Stops routing to `sub` and tells the daemon (fire and forget).
    pub(crate) fn detach(&self, sub: SubscriptionId) {
        if self.remove_route(sub) {
            self.queue_unsubscribe(sub);
        }
    }

    fn queue_unsubscribe(&self, sub: SubscriptionId) {
        let request = Request::new(self.next_id(), RequestBody::Unsubscribe { sub });
        let Ok(bytes) = self.encode(&ClientMessage::Request(request)) else {
            return;
        };
        let Some(out) = self.out.upgrade() else {
            return;
        };
        match out.try_send(bytes) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(bytes)) => {
                // Too important to drop (the daemon caps subscriptions per
                // connection), too small to block a destructor for.
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    runtime.spawn(async move {
                        let _ = out.send(bytes).await;
                    });
                }
            }
        }
    }
}

/// Reads server messages until the connection ends, then closes it.
pub(crate) async fn read_loop<R: AsyncRead + Unpin>(
    mut frames: FramedRead<R, ClientCodec>,
    shared: Arc<Shared>,
) {
    let mut failures = 0u32;
    let reason = loop {
        let item = tokio::select! {
            biased;
            () = shared.cancel.cancelled() => return,
            item = frames.next() => item,
        };
        match item {
            None => break DisconnectReason::Eof,
            Some(Err(error)) => {
                break match ClientError::from(error) {
                    ClientError::Io { source, .. } => DisconnectReason::Io(source.to_string()),
                    other => DisconnectReason::Protocol(other.to_string()),
                };
            }
            Some(Ok(Err(failure))) => {
                failures += 1;
                tracing::warn!(error = %failure, salvage = ?failure.salvage, "undecodable message from the daemon");
                match failure.salvage {
                    Salvage::Response { id } => shared.fail(
                        id,
                        ClientError::Protocol(format!("undecodable response: {}", failure.detail)),
                    ),
                    Salvage::Subscription { sub } => shared.route_lost(sub),
                    Salvage::Request { .. } | Salvage::Nothing => {}
                }
                if failures >= MAX_CONSECUTIVE_DECODE_FAILURES {
                    break DisconnectReason::Protocol(
                        "too many undecodable messages in a row".into(),
                    );
                }
            }
            Some(Ok(Ok(message))) => {
                failures = 0;
                match message {
                    ServerMessage::Response(response) => shared.complete(response),
                    ServerMessage::CreateSubscriptionReady(ready) => {
                        shared.start_create_subscription(ready);
                    }
                    ServerMessage::Event(envelope) => shared.route_event(envelope),
                    ServerMessage::Deltas(batch) => shared.route_deltas(batch),
                    ServerMessage::Goodbye { reason } => break DisconnectReason::Goodbye(reason),
                    ServerMessage::Challenge(_) | ServerMessage::Welcome(_) => {
                        break DisconnectReason::Protocol("handshake message after Welcome".into());
                    }
                }
            }
        }
    };
    shared.close(reason);
}

/// Writes queued frames, renews the lease when idle, and says goodbye when
/// the last sender is gone.
pub(crate) async fn write_loop<W: AsyncWrite + Unpin>(
    mut sink: W,
    mut queue: mpsc::Receiver<Bytes>,
    lease_interval: Duration,
    shared: Arc<Shared>,
) {
    let mut ticker = tokio::time::interval_at(Instant::now() + lease_interval, lease_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut chunks: Vec<Bytes> = Vec::with_capacity(WRITE_BATCH);
    let mut batch = BytesMut::with_capacity(16 * 1024);

    loop {
        batch.clear();
        tokio::select! {
            biased;
            () = shared.cancel.cancelled() => return,
            n = queue.recv_many(&mut chunks, WRITE_BATCH) => {
                if n == 0 {
                    break;
                }
                for chunk in chunks.drain(..) {
                    batch.extend_from_slice(&chunk);
                }
            }
            _ = ticker.tick() => {
                let renew = encode_message_into(&mut batch, shared.codec, &ClientMessage::LeaseRenew, MAX_FRAME_LEN);
                if renew.is_err() {
                    continue;
                }
            }
        }
        let written = tokio::select! {
            biased;
            () = shared.cancel.cancelled() => return,
            written = sink.write_all(&batch) => written,
        };
        if let Err(error) = written {
            shared.close(DisconnectReason::Io(error.to_string()));
            return;
        }
        // Any frame renews the lease, so a busy connection sends no extras.
        ticker.reset();
    }

    // Every handle is gone: leave politely.
    batch.clear();
    if encode_message_into(
        &mut batch,
        shared.codec,
        &ClientMessage::Goodbye,
        MAX_FRAME_LEN,
    )
    .is_ok()
    {
        let _ = tokio::time::timeout(GOODBYE_WRITE, async {
            sink.write_all(&batch).await?;
            sink.shutdown().await
        })
        .await;
    }
    shared.close(DisconnectReason::ClientClosed);
}
