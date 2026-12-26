//! One `codex app-server` connection: LF-delimited JSON-RPC-lite over any
//! `AsyncRead + AsyncWrite` pair.
//!
//! # Tasks and data flow
//!
//! ```text
//!  callers ──request()──▶ writer queue ──▶ [writer task] ──▶ child stdin
//!     ▲                                                         
//!     │ oneshot (id → Pending)                                   
//!  [reader task] ◀── child stdout ── bounded LF framing ─────────┘
//!     │ routes by `threadId`
//!     ▼
//!  per-thread bounded inbox ──▶ session actor
//! ```
//!
//! * **One writer task** owns the write half; callers serialize on their own
//!   thread and enqueue finished lines (batched into single writes).
//! * **One reader task** owns the read half, does the minimum parsing
//!   (envelope + thread-id peek) and forwards raw params to the thread's
//!   inbox; typed decoding happens in the session actors, in parallel.
//! * **Routing is a security boundary**: a frame is delivered only to the
//!   inbox registered for its thread id. Frames for unknown threads are logged
//!   at debug and dropped; server *requests* for unknown threads (e.g. an
//!   approval from a native sub-agent thread we did not open) are answered
//!   fail-closed immediately so Codex never blocks on us.
//! * **Backpressure policy** (per-thread inbox, `thread_inbox_capacity`):
//!   delta frames (`ItemDelta`-class, lossy by design: the completed item
//!   carries the full content) are dropped when the inbox is full; every other
//!   frame waits up to `stall_timeout` and then the thread's route is dropped
//!   (that session fails) so one stuck consumer cannot wedge the process.
//! * On EOF / read error / explicit close, every pending request fails with
//!   [`CodexError::Closed`] and every route is dropped, which the sessions
//!   observe as end of stream.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::error::CodexError;
use crate::framing::{LineReader, Next};
use crate::protocol::envelope::{
    Frame, OutError, OutNotification, OutRequest, OutResponse, RequestId, RpcError, parse_frame,
    to_line,
};
use crate::protocol::methods::{
    NotificationClass, classify_notification, client, content_free_notification, notification,
};
use crate::protocol::requests::{
    ClientInfo, InitializeCapabilities, InitializeParams, InitializeResponse, ThreadIdParams,
    ThreadOpenResponse, TurnStartParams, TurnStartResponse,
};
use crate::protocol::server_requests::fail_closed_reply;

/// Close reason used for an orderly shutdown (pool shutdown, idle reaping).
pub const SHUTDOWN_REASON: &str = "shutdown";
const MAX_LATE_TURN_REPLIES: usize = 1024;

#[cfg(test)]
thread_local! {
    /// How many times a connection on this thread waited in
    /// [`Connection::reserve`] for room on a full writer queue.
    pub(crate) static WRITER_WAITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static LAST_NOWAIT: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

/// Tunables of a [`Connection`].
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Longest accepted line; longer lines are discarded (counted, logged).
    pub max_line_bytes: usize,
    /// Capacity of the writer queue (lines).
    pub writer_queue: usize,
    /// Default timeout of [`Connection::request`] callers that pass none.
    pub request_timeout: Duration,
    /// Timeout of the `initialize` handshake.
    pub initialize_timeout: Duration,
    /// Capacity of each thread's inbox (frames).
    pub thread_inbox_capacity: usize,
    /// How long a non-delta frame may wait for room in a full inbox before the
    /// thread's route is dropped.
    pub stall_timeout: Duration,
    /// `clientInfo` sent in `initialize`.
    pub client_info: ClientInfo,
    /// Request experimental API access (dynamic tools).
    pub experimental_api: bool,
    /// Notification methods the server should not send at all.
    pub opt_out_notification_methods: Vec<String>,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            max_line_bytes: 16 * 1024 * 1024,
            writer_queue: 1024,
            request_timeout: Duration::from_secs(60),
            initialize_timeout: Duration::from_secs(30),
            thread_inbox_capacity: 1024,
            stall_timeout: Duration::from_secs(30),
            client_info: ClientInfo {
                name: "fleet".to_owned(),
                title: Some("fleet".to_owned()),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            },
            experimental_api: true,
            // We derive diffs from git; the per-turn aggregate diff is large
            // and redundant.
            opt_out_notification_methods: vec!["turn/diff/updated".to_owned()],
        }
    }
}

/// A frame delivered to a thread's inbox.
#[derive(Debug)]
pub enum Inbound {
    /// A successful prompt reply, delivered in the same order as notifications.
    TurnAccepted {
        /// Fleet's reserved turn.
        fleet: fleet_core::TurnId,
        /// The native turn from the matching response.
        native: String,
    },
    /// A notification for the thread.
    Notification {
        /// Method name.
        method: CompactString,
        /// Raw params (decoded by the session).
        params: Option<Box<RawValue>>,
    },
    /// A server request for the thread; the session must answer it via
    /// [`Connection::respond`] / [`Connection::respond_error`].
    Request {
        /// Id to echo.
        id: RequestId,
        /// Method name.
        method: CompactString,
        /// Raw params.
        params: Option<Box<RawValue>>,
    },
}

/// Counters, for metrics and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConnectionStats {
    /// Lines parsed.
    pub frames_in: u64,
    /// Delta frames dropped because a thread inbox was full.
    pub deltas_dropped: u64,
    /// Thread-scoped frames dropped because no session owns the thread.
    pub unknown_thread_frames: u64,
    /// Known-and-ignored notifications filtered in the reader.
    pub ignored_notifications: u64,
    /// Notifications without a thread id (connection level).
    pub connection_level_notifications: u64,
    /// Lines over `max_line_bytes`.
    pub oversized_lines: u64,
    /// Lines that were not valid frames.
    pub invalid_frames: u64,
    /// Routes dropped because the consumer stalled.
    pub stalled_routes: u64,
}

#[derive(Debug, Default)]
struct Counters {
    frames_in: AtomicU64,
    deltas_dropped: AtomicU64,
    unknown_thread_frames: AtomicU64,
    ignored_notifications: AtomicU64,
    connection_level_notifications: AtomicU64,
    oversized_lines: AtomicU64,
    invalid_frames: AtomicU64,
    stalled_routes: AtomicU64,
}

/// Describes how the process behind a connection ended, for the close reason.
#[async_trait]
pub trait ExitProbe: Send + Sync {
    /// The OS pid of the process this connection serves, if known.
    fn pid(&self) -> Option<u32> {
        None
    }

    /// A short human description (exit status, stderr tail). May wait briefly
    /// for the process to be reaped.
    async fn describe(&self) -> String;
}

enum CallError {
    Rpc(RpcError),
    Closed(Arc<str>),
    Oversized,
    /// Another live session already owns the thread the server returned.
    Busy(String),
}

type CallResult = Result<Box<RawValue>, CallError>;

#[derive(Clone)]
pub(crate) struct ForkOpen {
    pub(crate) source: String,
    pub(crate) sink: fleet_harness::EventSink,
    pub(crate) extra: serde_json::Value,
}

enum Pending {
    Plain(oneshot::Sender<CallResult>),
    ThreadRead {
        reply: oneshot::Sender<CallResult>,
        thread: String,
        lease: i64,
    },
    TurnStart {
        reply: Option<oneshot::Sender<CallResult>>,
        thread: String,
        fleet: fleet_core::TurnId,
        lease: i64,
    },
    /// `thread/start|resume|fork`: the reader registers the thread's route
    /// from the response *before* any later frame is read, so no event of the
    /// new thread can be missed.
    ThreadOpen {
        reply: oneshot::Sender<CallResult>,
        inbox: mpsc::Sender<Inbound>,
        history: Arc<HistoryBoundary>,
        gap: u64,
        thread_gaps: HashSet<String>,
        fork: Option<Box<ForkOpen>>,
    },
}

struct Route {
    inbox: mpsc::Sender<Inbound>,
    history: Arc<HistoryBoundary>,
    eligible: bool,
    gap: u64,
    thread_gap: u64,
    lease: i64,
    revision: u64,
    active_native: Option<String>,
    observations: Vec<oneshot::Sender<Instant>>,
    compactions: HashSet<(String, String)>,
    first_load: bool,
}

#[derive(Debug, Default)]
pub(crate) struct HistoryBoundary {
    closed: AtomicBool,
    eof: AtomicBool,
    observed_loss: AtomicBool,
    unscoped_at_open: AtomicU64,
    marker_held: AtomicBool,
    notification_gap: AtomicBool,
    gap_ready: tokio::sync::Notify,
}

impl HistoryBoundary {
    pub(crate) fn set_marker_held(&self, held: bool) {
        self.marker_held.store(held, Ordering::Release);
    }

    pub(crate) fn marker_held(&self) -> bool {
        self.marker_held.load(Ordering::Acquire)
    }

    pub(crate) fn record_omission(&self) {
        if self.marker_held() && !self.notification_gap.swap(true, Ordering::AcqRel) {
            self.gap_ready.notify_waiters();
        }
    }

    pub(crate) fn notification_gap(&self) -> bool {
        self.notification_gap.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_for_gap(&self) {
        let ready = self.gap_ready.notified();
        if !self.notification_gap() {
            ready.await;
        }
    }
}

type OpenInbox = (
    mpsc::Sender<Inbound>,
    Arc<HistoryBoundary>,
    Option<Box<ForkOpen>>,
);

pub(crate) struct CompactionReceipt {
    pub request: Submitted,
    pub observation: oneshot::Receiver<Instant>,
    pub enqueued: Instant,
}

struct Inner {
    writer_tx: mpsc::Sender<Vec<u8>>,
    next_id: AtomicI64,
    pending: Mutex<HashMap<i64, Pending>>,
    routes: Mutex<HashMap<String, Route>>,
    previous_loads: Mutex<HashSet<String>>,
    unscoped_gap: AtomicU64,
    closed: OnceLock<Arc<str>>,
    cancel: CancellationToken,
    cfg: ConnectionConfig,
    counters: Counters,
    server: OnceLock<InitializeResponse>,
    probe: Option<Arc<dyn ExitProbe>>,
    /// Bumped on every `skills/changed` (see [`Connection::skills_changes`]).
    skills: watch::Sender<u64>,
    /// The `skills/changed` generation the server was last told to reload its
    /// skill cache for (see [`Connection::skills_reload`]).
    skills_reloaded: tokio::sync::Mutex<u64>,
    account_updated: Mutex<Option<fleet_harness::ListChanged>>,
    /// The account's rate-limit windows (`account/rateLimits/updated`).
    rate_limits: Arc<crate::rate_limits::RateWindows>,
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inner")
            .field("closed", &self.closed.get())
            .field("threads", &self.routes.lock().len())
            .finish_non_exhaustive()
    }
}

impl Inner {
    /// Marks the connection closed (first reason wins), fails every pending
    /// request and drops every route.
    fn fail(&self, reason: &str) {
        let reason: Arc<str> = {
            let mut pending = self.pending.lock();
            let reason = Arc::clone(self.closed.get_or_init(|| Arc::from(reason)));
            for (_, entry) in pending.drain() {
                let reply = match entry {
                    Pending::Plain(tx)
                    | Pending::ThreadOpen { reply: tx, .. }
                    | Pending::ThreadRead { reply: tx, .. } => Some(tx),
                    Pending::TurnStart { reply, .. } => reply,
                };
                if let Some(reply) = reply {
                    let _ = reply.send(Err(CallError::Closed(Arc::clone(&reason))));
                }
            }
            reason
        };
        // Dropping the senders ends every inbox once its queue is drained.
        let routes = std::mem::take(&mut *self.routes.lock());
        debug!(threads = routes.len(), %reason, "codex connection closed");
        drop(routes);
        self.cancel.cancel();
    }

    fn closed_error(&self) -> Option<CodexError> {
        self.closed.get().map(|r| CodexError::Closed(Arc::clone(r)))
    }

    /// Queues a finished line without waiting; falls back to a task when the
    /// queue is full. For the reader task, which must never block.
    fn send_line_nowait(self: &Arc<Self>, line: Vec<u8>) {
        match self.writer_tx.try_send(line) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(line)) => {
                let tx = self.writer_tx.clone();
                tokio::spawn(async move {
                    let _ = tx.send(line).await;
                });
            }
        }
    }
}

/// A live connection. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Connection {
    inner: Arc<Inner>,
}

/// Receiving end of one thread's frames. Dropping it unregisters the route.
#[derive(Debug)]
pub struct ThreadInbox {
    rx: mpsc::Receiver<Inbound>,
    tx: mpsc::WeakSender<Inbound>,
    history: Arc<HistoryBoundary>,
    thread_id: String,
    conn: Connection,
}

impl ThreadInbox {
    /// The thread this inbox serves.
    #[must_use]
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    /// The connection the thread lives on.
    #[must_use]
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Next frame, or `None` when the connection closed or the route was
    /// dropped (stalled consumer). Cancel-safe.
    pub async fn recv(&mut self) -> Option<Inbound> {
        self.rx.recv().await
    }

    /// A frame that is already queued, without waiting.
    pub fn try_recv(&mut self) -> Option<Inbound> {
        self.rx.try_recv().ok()
    }

    pub(crate) fn queued(&self) -> usize {
        self.rx.len()
    }

    pub(crate) fn confirms_close(&self) -> bool {
        self.history.closed.load(Ordering::Acquire)
    }

    pub(crate) fn drained_to_eof(&self) -> bool {
        self.history.eof.load(Ordering::Acquire) && self.rx.is_empty()
    }

    pub(crate) fn observed_history_loss(&self) -> bool {
        self.observed_thread_history_loss()
            || self.history.unscoped_at_open.load(Ordering::Acquire)
                != self.conn.inner.unscoped_gap.load(Ordering::Relaxed)
    }

    pub(crate) fn observed_thread_history_loss(&self) -> bool {
        self.history.observed_loss.load(Ordering::Acquire)
    }

    pub(crate) fn history(&self) -> &Arc<HistoryBoundary> {
        &self.history
    }
}

impl Drop for ThreadInbox {
    fn drop(&mut self) {
        let mut routes = self.conn.inner.routes.lock();
        // Only remove our own registration (a re-open may have replaced it
        // with a sender to the same channel; `same_channel` covers both).
        if let Some(existing) = routes.get(&self.thread_id) {
            let ours = self
                .tx
                .upgrade()
                .is_some_and(|tx| tx.same_channel(&existing.inbox));
            if ours || existing.inbox.is_closed() {
                let lease = existing.lease;
                routes.remove(&self.thread_id);
                drop(routes);
                self.conn.inner.pending.lock().retain(|_, entry| {
                    !matches!(entry, Pending::TurnStart { lease: route_lease, reply: None, .. } if *route_lease == lease)
                });
            }
        }
    }
}

impl Connection {
    #[cfg(test)]
    pub(crate) fn pending_unlocked(&self) -> bool {
        self.inner.pending.try_lock().is_some()
    }

    #[cfg(test)]
    pub(crate) fn request_pending(&self, id: i64) -> bool {
        self.inner.pending.lock().contains_key(&id)
    }

    /// Starts the reader and writer tasks over `read` / `write` and performs
    /// the `initialize` → `initialized` handshake.
    pub async fn connect<R, W>(
        read: R,
        write: W,
        cfg: ConnectionConfig,
        probe: Option<Arc<dyn ExitProbe>>,
    ) -> Result<Self, CodexError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (writer_tx, writer_rx) = mpsc::channel(cfg.writer_queue.max(1));
        let init_timeout = cfg.initialize_timeout;
        let initialize = InitializeParams {
            client_info: cfg.client_info.clone(),
            capabilities: InitializeCapabilities {
                experimental_api: cfg.experimental_api,
                opt_out_notification_methods: cfg.opt_out_notification_methods.clone(),
            },
        };
        let inner = Arc::new(Inner {
            writer_tx,
            next_id: AtomicI64::new(1),
            pending: Mutex::new(HashMap::new()),
            routes: Mutex::new(HashMap::new()),
            previous_loads: Mutex::new(HashSet::new()),
            unscoped_gap: AtomicU64::new(0),
            closed: OnceLock::new(),
            cancel: CancellationToken::new(),
            cfg,
            counters: Counters::default(),
            server: OnceLock::new(),
            probe,
            skills: watch::channel(0).0,
            skills_reloaded: tokio::sync::Mutex::new(0),
            account_updated: Mutex::new(None),
            rate_limits: Arc::default(),
        });
        tokio::spawn(write_loop(Arc::clone(&inner), write, writer_rx));
        tokio::spawn(read_loop(Arc::clone(&inner), read));
        let conn = Self { inner };

        let handshake = async {
            let response: InitializeResponse = conn
                .request(client::INITIALIZE, &initialize, init_timeout)
                .await?;
            conn.notify::<()>(client::INITIALIZED, None).await?;
            Ok::<_, CodexError>(response)
        };
        match handshake.await {
            Ok(response) => {
                let _ = conn.inner.server.set(response);
                Ok(conn)
            }
            Err(err) => {
                conn.close(&format!("handshake failed: {err}"));
                Err(err)
            }
        }
    }

    /// The server's `initialize` result.
    #[must_use]
    pub fn server_info(&self) -> Option<&InitializeResponse> {
        self.inner.server.get()
    }

    /// The OS pid of the app-server process, if this connection has one.
    pub(crate) fn os_pid(&self) -> Option<u32> {
        self.inner.probe.as_ref().and_then(|probe| probe.pid())
    }

    /// The account's rate-limit windows, as the app-server last reported
    /// them, shared by every thread on this connection.
    #[must_use]
    pub fn rate_limits(&self) -> Arc<crate::rate_limits::RateWindows> {
        Arc::clone(&self.inner.rate_limits)
    }

    /// A receiver whose value changes whenever the server reports
    /// `skills/changed` (watched skill files moved). The current value counts
    /// as seen, so `changed()` resolves for later changes only. One value per
    /// connection, however many threads listen: a session that never awaits it
    /// costs nothing when skills change.
    #[must_use]
    pub fn skills_changes(&self) -> watch::Receiver<u64> {
        self.inner.skills.subscribe()
    }

    /// Invalidates account-specific model and tier facts on a sign-in change.
    pub(crate) fn on_account_updated(&self, callback: fleet_harness::ListChanged) {
        *self.inner.account_updated.lock() = Some(callback);
    }

    /// The `skills/changed` generation the server's skill cache was last
    /// force-reloaded for. The server's cache is per process, so after a
    /// change one `skills/list` with `forceReload: true` refreshes it for
    /// every thread; the rest read it with `forceReload: false`. A session
    /// holds the lock across its forced read, so a thread that asks while it
    /// runs waits and then reads the refreshed cache.
    pub(crate) async fn skills_reload(&self) -> tokio::sync::MutexGuard<'_, u64> {
        self.inner.skills_reloaded.lock().await
    }

    /// Whether the connection is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.get().is_some()
    }

    /// Why the connection closed, once it has.
    #[must_use]
    pub fn closed_reason(&self) -> Option<Arc<str>> {
        self.inner.closed.get().cloned()
    }

    /// Resolves when the connection is closed.
    pub async fn closed(&self) {
        self.inner.cancel.cancelled().await;
    }

    /// Whether the connection was closed on purpose (see [`SHUTDOWN_REASON`])
    /// rather than lost.
    #[must_use]
    pub fn closed_by_shutdown(&self) -> bool {
        self.inner
            .closed
            .get()
            .is_some_and(|r| &**r == SHUTDOWN_REASON)
    }

    /// Closes the connection: pending requests fail, routes are dropped, the
    /// write half is shut down (which is the first rung of the process
    /// shutdown ladder).
    pub fn close(&self, reason: &str) {
        self.inner.fail(reason);
    }

    /// Drops the route of `thread_id`, as a stalled consumer does (see the
    /// module docs): its inbox ends while the connection stays open. For
    /// tests of that path; production code never calls it.
    #[doc(hidden)]
    pub fn drop_route(&self, thread_id: &str) {
        self.inner.routes.lock().remove(thread_id);
    }

    /// Number of registered thread routes.
    #[must_use]
    pub fn thread_count(&self) -> usize {
        self.inner.routes.lock().len()
    }

    /// Counter snapshot.
    #[must_use]
    pub fn stats(&self) -> ConnectionStats {
        let c = &self.inner.counters;
        ConnectionStats {
            frames_in: c.frames_in.load(Ordering::Relaxed),
            deltas_dropped: c.deltas_dropped.load(Ordering::Relaxed),
            unknown_thread_frames: c.unknown_thread_frames.load(Ordering::Relaxed),
            ignored_notifications: c.ignored_notifications.load(Ordering::Relaxed),
            connection_level_notifications: c
                .connection_level_notifications
                .load(Ordering::Relaxed),
            oversized_lines: c.oversized_lines.load(Ordering::Relaxed),
            invalid_frames: c.invalid_frames.load(Ordering::Relaxed),
            stalled_routes: c.stalled_routes.load(Ordering::Relaxed),
        }
    }

    /// The connection's configuration.
    #[must_use]
    pub fn config(&self) -> &ConnectionConfig {
        &self.inner.cfg
    }

    /// Sends a request and decodes its result.
    pub async fn request<P, R>(
        &self,
        method: &'static str,
        params: &P,
        timeout: Duration,
    ) -> Result<R, CodexError>
    where
        P: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        let raw = self.call(method, params, None, timeout, None).await?;
        serde_json::from_str(raw.get())
            .map_err(|e| CodexError::Protocol(format!("`{method}` result: {e}")))
    }

    /// `thread/start`, `thread/resume` or `thread/fork`: sends the request and
    /// registers a route for the returned thread before any later frame is
    /// read.
    pub async fn open_thread<P: Serialize + ?Sized>(
        &self,
        method: &'static str,
        params: &P,
        timeout: Duration,
    ) -> Result<(ThreadOpenResponse, ThreadInbox), CodexError> {
        self.open_thread_with(method, params, timeout, None, None)
            .await
    }

    pub(crate) async fn open_fork_thread<P: Serialize + ?Sized>(
        &self,
        method: &'static str,
        params: &P,
        timeout: Duration,
        fork: ForkOpen,
    ) -> Result<(ThreadOpenResponse, ThreadInbox), CodexError> {
        self.open_thread_with(method, params, timeout, Some(fork), None)
            .await
    }

    /// Re-attaches an existing inbox to a (re)opened thread, e.g. after the
    /// server unloaded it (`thread/closed`). The returned response carries the
    /// thread id; the inbox keeps receiving on the same channel.
    pub async fn reopen_thread<P: Serialize + ?Sized>(
        &self,
        method: &'static str,
        params: &P,
        timeout: Duration,
        inbox: &ThreadInbox,
    ) -> Result<ThreadOpenResponse, CodexError> {
        let Some(tx) = inbox.tx.upgrade() else {
            return Err(CodexError::Protocol("inbox channel is gone".to_owned()));
        };
        inbox.history.closed.store(false, Ordering::Release);
        inbox.history.eof.store(false, Ordering::Release);
        let raw = self
            .call(
                method,
                params,
                Some((tx, Arc::clone(&inbox.history), None)),
                timeout,
                None,
            )
            .await?;
        serde_json::from_str(raw.get())
            .map_err(|e| CodexError::Protocol(format!("`{method}` result: {e}")))
    }

    pub(crate) async fn open_thread_with<P: Serialize + ?Sized>(
        &self,
        method: &'static str,
        params: &P,
        timeout: Duration,
        fork: Option<ForkOpen>,
        slot: Option<WriterSlot>,
    ) -> Result<(ThreadOpenResponse, ThreadInbox), CodexError> {
        let (tx, rx) = mpsc::channel(self.inner.cfg.thread_inbox_capacity.max(1));
        let weak = tx.downgrade();
        let history = Arc::new(HistoryBoundary::default());
        let raw = self
            .call(
                method,
                params,
                Some((tx, Arc::clone(&history), fork.map(Box::new))),
                timeout,
                slot,
            )
            .await?;
        let response: ThreadOpenResponse = serde_json::from_str(raw.get())
            .map_err(|e| CodexError::Protocol(format!("`{method}` result: {e}")))?;
        let inbox = ThreadInbox {
            rx,
            tx: weak,
            history,
            thread_id: response.thread.id.clone(),
            conn: self.clone(),
        };
        Ok((response, inbox))
    }

    async fn call<P: Serialize + ?Sized>(
        &self,
        method: &'static str,
        params: &P,
        inbox: Option<OpenInbox>,
        timeout: Duration,
        slot: Option<WriterSlot>,
    ) -> Result<Box<RawValue>, CodexError> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let line = to_line(&OutRequest {
            id,
            method,
            params: Some(params),
        })
        .map_err(|e| CodexError::Protocol(format!("serializing `{method}`: {e}")))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        let is_open = inbox.is_some();
        {
            let mut pending = self.inner.pending.lock();
            if let Some(err) = self.inner.closed_error() {
                return Err(err);
            }
            let entry = match inbox {
                Some((inbox, history, fork)) => {
                    let gap = self.inner.unscoped_gap.load(Ordering::Relaxed);
                    history.unscoped_at_open.store(gap, Ordering::Release);
                    Pending::ThreadOpen {
                        reply: reply_tx,
                        inbox,
                        history,
                        gap,
                        thread_gaps: HashSet::new(),
                        fork,
                    }
                }
                None => Pending::Plain(reply_tx),
            };
            pending.insert(id, entry);
        }
        // A plain request abandoned (timeout / cancellation) is forgotten; an
        // abandoned thread-open stays registered so the reader can undo the
        // server-side effect when the response finally arrives.
        let guard = PendingGuard {
            inner: &self.inner,
            id,
            forget_on_drop: !is_open,
        };

        let wait = async {
            if let Some(WriterSlot(permit)) = slot {
                permit.send(line);
            } else {
                self.inner.writer_tx.send(line).await.map_err(|_| {
                    self.inner
                        .closed_error()
                        .unwrap_or_else(|| CodexError::Closed(Arc::from("writer task ended")))
                })?;
            }
            match reply_rx.await {
                Ok(Ok(raw)) => Ok(raw),
                Ok(Err(CallError::Rpc(error))) => Err(CodexError::Rpc { method, error }),
                Ok(Err(CallError::Closed(reason))) => Err(CodexError::Closed(reason)),
                Ok(Err(CallError::Oversized)) => Err(oversized_response(method)),
                Ok(Err(CallError::Busy(thread))) => Err(CodexError::Busy(thread)),
                Err(_) => Err(self
                    .inner
                    .closed_error()
                    .unwrap_or_else(|| CodexError::Closed(Arc::from("reply channel dropped")))),
            }
        };
        let result = match tokio::time::timeout(timeout, wait).await {
            Ok(result) => result,
            Err(_) => Err(CodexError::Timeout { method }),
        };
        drop(guard);
        result
    }

    /// Room for one line on the writer queue, for a request that is checked
    /// and sent with no await in between ([`Connection::submit`]).
    pub(crate) async fn reserve(&self) -> Result<WriterSlot, CodexError> {
        self.reserve_for("write", self.inner.cfg.request_timeout)
            .await
    }

    pub(crate) async fn reserve_for(
        &self,
        method: &'static str,
        timeout: Duration,
    ) -> Result<WriterSlot, CodexError> {
        if let Some(err) = self.inner.closed_error() {
            return Err(err);
        }
        #[cfg(test)]
        if self.inner.writer_tx.capacity() == 0 {
            WRITER_WAITS.set(WRITER_WAITS.get() + 1);
        }
        let reserve = self.inner.writer_tx.clone().reserve_owned();
        match tokio::time::timeout(timeout, reserve).await {
            Ok(Ok(permit)) => Ok(WriterSlot(permit)),
            Ok(Err(_)) => Err(self
                .inner
                .closed_error()
                .unwrap_or_else(|| CodexError::Closed(Arc::from("writer task ended")))),
            Err(_) => Err(CodexError::Timeout { method }),
        }
    }

    /// Sends request `method` through `slot`, with no await: a caller that
    /// checks the input's authority right before it sends exactly what was
    /// checked. The response comes through the returned value.
    pub(crate) fn submit<P: Serialize + ?Sized>(
        &self,
        slot: WriterSlot,
        method: &'static str,
        params: &P,
    ) -> Result<Submitted, CodexError> {
        self.submit_with(slot, method, params, Pending::Plain, |send| {
            send();
            Ok(())
        })
    }

    pub(crate) fn submit_turn_start(
        &self,
        slot: WriterSlot,
        params: &TurnStartParams,
        fleet: fleet_core::TurnId,
        epoch: Option<&fleet_harness::AuthorityEpoch>,
    ) -> Result<Submitted, fleet_harness::HarnessError> {
        let lease = self
            .inner
            .routes
            .lock()
            .get(&params.thread_id)
            .map(|route| route.lease)
            .ok_or_else(|| CodexError::Closed(Arc::from("thread route is closed")))?;
        self.submit_with(
            slot,
            client::TURN_START,
            params,
            |reply| Pending::TurnStart {
                reply: Some(reply),
                thread: params.thread_id.clone(),
                fleet,
                lease,
            },
            |send| fleet_harness::AuthorityEpoch::commit(epoch, send),
        )
    }

    pub(crate) async fn read_thread_for_compaction(
        &self,
        thread: &str,
        timeout: Duration,
    ) -> Result<Value, CodexError> {
        tokio::time::timeout(timeout, async {
            let slot = self.reserve().await?;
            let lease = self
                .inner
                .routes
                .lock()
                .get(thread)
                .map(|route| route.lease)
                .ok_or_else(|| CodexError::Closed(Arc::from("thread route is closed")))?;
            self.submit_with(
                slot,
                client::THREAD_READ,
                &serde_json::json!({"threadId": thread, "includeTurns": true}),
                |reply| Pending::ThreadRead {
                    reply,
                    thread: thread.to_owned(),
                    lease,
                },
                |send| {
                    send();
                    Ok::<(), CodexError>(())
                },
            )?
            .response::<Value>(timeout)
            .await
        })
        .await
        .unwrap_or(Err(CodexError::Timeout {
            method: client::THREAD_READ,
        }))
    }

    fn submit_with<P: Serialize + ?Sized, Error: From<CodexError>>(
        &self,
        slot: WriterSlot,
        method: &'static str,
        params: &P,
        entry: impl FnOnce(oneshot::Sender<CallResult>) -> Pending,
        authorize: impl FnOnce(&mut dyn FnMut()) -> Result<(), Error>,
    ) -> Result<Submitted, Error> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let line = to_line(&OutRequest {
            id,
            method,
            params: Some(params),
        })
        .map_err(|e| CodexError::Protocol(format!("serializing `{method}`: {e}")))?;
        let (reply_tx, reply) = oneshot::channel();
        let request = entry(reply_tx);
        {
            let mut pending = self.inner.pending.lock();
            if let Some(err) = self.inner.closed_error() {
                return Err(err.into());
            }
            let mut outbound = Some((request, slot, line));
            authorize(&mut || {
                if let Some((request, slot, line)) = outbound.take() {
                    pending.insert(id, request);
                    slot.0.send(line);
                }
            })?;
        }
        Ok(Submitted {
            conn: self.clone(),
            id,
            method,
            reply: Some(reply),
        })
    }

    pub(crate) fn compaction_revision(&self, thread: &str) -> Option<u64> {
        let routes = self.inner.routes.lock();
        let route = routes.get(thread).filter(|route| {
            route.eligible
                && route.thread_gap == 0
                && route.gap == self.inner.unscoped_gap.load(Ordering::Relaxed)
        })?;
        Some(route.revision)
    }

    pub(crate) fn other_active_turns(&self, thread: &str) -> usize {
        let routes = self.inner.routes.lock();
        routes
            .iter()
            .filter(|(id, route)| id.as_str() != thread && route.active_native.is_some())
            .count()
    }

    pub(crate) fn native_start_still_active(&self, thread: &str, native: &str) -> bool {
        self.inner
            .routes
            .lock()
            .get(thread)
            .is_some_and(|route| route.eligible && route.active_native.as_deref() == Some(native))
    }

    #[cfg(test)]
    pub(crate) fn confirmed_thread_close(&self, thread: &str) -> bool {
        self.inner
            .routes
            .lock()
            .get(thread)
            .is_some_and(|route| route.history.closed.load(Ordering::Acquire))
    }

    pub(crate) fn has_hosted_thread(&self, thread: &str) -> bool {
        self.inner.previous_loads.lock().contains(thread)
    }

    pub(crate) fn submit_compaction(
        &self,
        slot: WriterSlot,
        thread: &str,
        revision: u64,
    ) -> Result<CompactionReceipt, fleet_harness::HarnessError> {
        let mut routes = self.inner.routes.lock();
        let route = routes
            .get_mut(thread)
            .filter(|route| {
                route.eligible
                    && route.thread_gap == 0
                    && route.gap == self.inner.unscoped_gap.load(Ordering::Relaxed)
                    && route.revision == revision
            })
            .ok_or(fleet_harness::HarnessError::Busy)?;
        let enqueued = Instant::now();
        let request = self.submit(
            slot,
            client::THREAD_COMPACT_START,
            &ThreadIdParams {
                thread_id: thread.to_owned(),
            },
        )?;
        route.history.set_marker_held(true);
        let (watcher, observation) = oneshot::channel();
        route.observations.retain(|watcher| !watcher.is_closed());
        route.observations.push(watcher);
        Ok(CompactionReceipt {
            request,
            observation,
            enqueued,
        })
    }

    /// Queues a request without waiting for it (or its response, which is
    /// dropped on arrival). For best-effort cleanup when the caller can no
    /// longer wait or no longer receives frames, e.g. interrupting and
    /// unsubscribing a thread whose route was dropped. Never blocks.
    pub fn send_nowait<P: Serialize + ?Sized>(&self, method: &'static str, params: &P) {
        if self.is_closed() {
            return;
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        if let Ok(line) = to_line(&OutRequest {
            id,
            method,
            params: Some(params),
        }) {
            #[cfg(test)]
            LAST_NOWAIT.set(line.clone());
            self.inner.send_line_nowait(line);
        }
    }

    /// Sends a notification (no response).
    pub async fn notify<P: Serialize>(
        &self,
        method: &str,
        params: Option<&P>,
    ) -> Result<(), CodexError> {
        let line = to_line(&OutNotification { method, params })
            .map_err(|e| CodexError::Protocol(format!("serializing `{method}`: {e}")))?;
        self.send_line(line).await
    }

    /// Answers a server request successfully.
    pub async fn respond(&self, id: &RequestId, result: &Value) -> Result<(), CodexError> {
        let line = to_line(&OutResponse { id, result })
            .map_err(|e| CodexError::Protocol(format!("serializing response: {e}")))?;
        self.send_line(line).await
    }

    /// Answers a server request with a JSON-RPC error.
    pub async fn respond_error(&self, id: &RequestId, error: &RpcError) -> Result<(), CodexError> {
        let line = to_line(&OutError { id, error })
            .map_err(|e| CodexError::Protocol(format!("serializing error: {e}")))?;
        self.send_line(line).await
    }

    pub(crate) fn respond_nowait(&self, id: &RequestId, result: Result<Value, RpcError>) -> bool {
        let line = match result {
            Ok(result) => to_line(&OutResponse {
                id,
                result: &result,
            }),
            Err(error) => to_line(&OutError { id, error: &error }),
        };
        line.is_ok_and(|line| self.inner.writer_tx.try_send(line).is_ok())
    }

    async fn send_line(&self, line: Vec<u8>) -> Result<(), CodexError> {
        if let Some(err) = self.inner.closed_error() {
            return Err(err);
        }
        let send = self.inner.writer_tx.send(line);
        match tokio::time::timeout(self.inner.cfg.request_timeout, send).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(self
                .inner
                .closed_error()
                .unwrap_or_else(|| CodexError::Closed(Arc::from("writer task ended")))),
            Err(_) => Err(CodexError::Timeout { method: "write" }),
        }
    }
}

/// Room for one line on the writer queue (see [`Connection::reserve`]).
#[derive(Debug)]
pub(crate) struct WriterSlot(mpsc::OwnedPermit<Vec<u8>>);

/// A request that was sent, waiting for its response (see
/// [`Connection::submit`]). A dropped prompt wait keeps its wire correlation.
pub(crate) struct Submitted {
    conn: Connection,
    id: i64,
    method: &'static str,
    reply: Option<oneshot::Receiver<CallResult>>,
}

impl fmt::Debug for Submitted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Submitted")
            .field("id", &self.id)
            .field("method", &self.method)
            .finish_non_exhaustive()
    }
}

impl Submitted {
    pub(crate) fn expire(self) {
        self.conn.inner.pending.lock().remove(&self.id);
    }

    /// Waits up to `timeout` for the response and decodes it.
    pub(crate) async fn response<R: DeserializeOwned>(
        mut self,
        timeout: Duration,
    ) -> Result<R, CodexError> {
        let method = self.method;
        tokio::time::timeout(timeout, self.receive())
            .await
            .unwrap_or(Err(CodexError::Timeout { method }))
    }

    /// Receives the response without consuming the request if the wait is cancelled.
    pub(crate) async fn receive<R: DeserializeOwned>(&mut self) -> Result<R, CodexError> {
        let method = self.method;
        let Some(reply) = self.reply.as_mut() else {
            return Err(CodexError::Protocol(format!(
                "`{method}` was already answered"
            )));
        };
        let answered = reply.await;
        // Answered (or failed with the connection): the reader already took
        // the pending entry.
        self.reply = None;
        let raw =
            match answered {
                Ok(Ok(raw)) => raw,
                Ok(Err(CallError::Rpc(error))) => return Err(CodexError::Rpc { method, error }),
                Ok(Err(CallError::Closed(reason))) => return Err(CodexError::Closed(reason)),
                Ok(Err(CallError::Oversized)) => return Err(oversized_response(method)),
                Ok(Err(CallError::Busy(thread))) => return Err(CodexError::Busy(thread)),
                Err(_) => {
                    return Err(self.conn.inner.closed_error().unwrap_or_else(|| {
                        CodexError::Closed(Arc::from("reply channel dropped"))
                    }));
                }
            };
        serde_json::from_str(raw.get())
            .map_err(|e| CodexError::Protocol(format!("`{method}` result: {e}")))
    }
}

impl Drop for Submitted {
    fn drop(&mut self) {
        if self.reply.is_some() {
            let mut pending = self.conn.inner.pending.lock();
            if let Some(Pending::TurnStart { reply, .. }) = pending.get_mut(&self.id) {
                reply.take();
                let late = pending.iter().filter_map(|(id, entry)| {
                    matches!(entry, Pending::TurnStart { reply: None, .. }).then_some(*id)
                });
                let (count, oldest) = late.fold((0, i64::MAX), |(count, oldest), id| {
                    (count + 1, oldest.min(id))
                });
                if count > MAX_LATE_TURN_REPLIES {
                    pending.remove(&oldest);
                }
            } else {
                pending.remove(&self.id);
            }
        }
    }
}

struct PendingGuard<'a> {
    inner: &'a Inner,
    id: i64,
    forget_on_drop: bool,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.forget_on_drop {
            self.inner.pending.lock().remove(&self.id);
        }
    }
}

fn send_unsubscribe(inner: &Arc<Inner>, thread_id: &str) {
    send_thread_cleanup(inner, client::THREAD_UNSUBSCRIBE, thread_id);
}

fn send_thread_cleanup(inner: &Arc<Inner>, method: &str, thread_id: &str) {
    let id = inner.next_id.fetch_add(1, Ordering::Relaxed);
    let params = ThreadIdParams {
        thread_id: thread_id.to_owned(),
    };
    if let Ok(line) = to_line(&OutRequest {
        id,
        method,
        params: Some(&params),
    }) {
        // The response arrives with an id nobody waits for and is dropped.
        inner.send_line_nowait(line);
    }
}

async fn write_loop<W>(inner: Arc<Inner>, mut write: W, mut rx: mpsc::Receiver<Vec<u8>>)
where
    W: AsyncWrite + Unpin,
{
    const BATCH_LIMIT: usize = 64 * 1024;
    let mut batch: Vec<u8> = Vec::new();
    loop {
        let first = tokio::select! {
            biased;
            () = inner.cancel.cancelled() => break,
            first = rx.recv() => match first {
                Some(line) => line,
                None => break,
            },
        };
        // Coalesce whatever is already queued into one write.
        let result = if rx.is_empty() {
            write.write_all(&first).await
        } else {
            batch.clear();
            batch.extend_from_slice(&first);
            while batch.len() < BATCH_LIMIT {
                match rx.try_recv() {
                    Ok(line) => batch.extend_from_slice(&line),
                    Err(_) => break,
                }
            }
            write.write_all(&batch).await
        };
        if let Err(err) = result {
            inner.fail(&format!("write to app-server failed: {err}"));
            break;
        }
        if let Err(err) = write.flush().await {
            inner.fail(&format!("flush to app-server failed: {err}"));
            break;
        }
    }
    // Closing the write half is the polite "please exit" for a stdio child.
    let _ = write.shutdown().await;
}

async fn read_loop<R>(inner: Arc<Inner>, read: R)
where
    R: AsyncRead + Unpin,
{
    let mut lines = LineReader::new(read, inner.cfg.max_line_bytes);
    let reason: String = loop {
        let next = tokio::select! {
            biased;
            () = inner.cancel.cancelled() => return,
            next = lines.next() => next,
        };
        match next {
            Err(err) => break format!("read from app-server failed: {err}"),
            Ok(Next::Eof) => {
                let routes = inner.routes.lock();
                let gap = inner.unscoped_gap.load(Ordering::Relaxed);
                for route in routes
                    .values()
                    .filter(|route| route.eligible && route.thread_gap == 0 && route.gap == gap)
                {
                    route.history.eof.store(true, Ordering::Release);
                }
                break "app-server closed its output".to_owned();
            }
            Ok(Next::Oversized { prefix }) => {
                record_oversized_frame(&inner, prefix);
                inner
                    .counters
                    .oversized_lines
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    limit = inner.cfg.max_line_bytes,
                    "dropping oversized app-server line"
                );
                // A dropped *request* would leave the server waiting for an
                // answer forever (and a sandboxed action blocked): decline it.
                if let Some((id, method)) = sniff_server_request(prefix) {
                    debug!(%id, method, "answering an oversized server request fail-closed");
                    answer_fail_closed(&inner, &id, &method);
                }
            }
            Ok(Next::Line(line)) => {
                if line.is_empty() {
                    continue;
                }
                handle_line(&inner, line).await;
            }
        }
    };
    let detail = match &inner.probe {
        Some(probe) => probe.describe().await,
        None => String::new(),
    };
    if detail.is_empty() {
        inner.fail(&reason);
    } else {
        inner.fail(&format!("{reason}: {detail}"));
    }
}

#[derive(Deserialize)]
struct ThreadPeek<'a> {
    #[serde(default, borrow, rename = "threadId")]
    thread_id: Option<Cow<'a, str>>,
    #[serde(default, borrow, rename = "conversationId")]
    conversation_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct OpenPeek<'a> {
    #[serde(borrow)]
    thread: OpenThreadPeek<'a>,
}

#[derive(Deserialize)]
struct OpenThreadPeek<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
}

fn peek_thread_id(params: Option<&RawValue>) -> Option<String> {
    let raw = params?;
    let peek: ThreadPeek<'_> = serde_json::from_str(raw.get()).ok()?;
    peek.thread_id.or(peek.conversation_id).map(Cow::into_owned)
}

/// Whether a notification is lossy (safe to drop under backpressure because
/// the completed item carries the full content).
fn is_delta(method: &str) -> bool {
    matches!(
        method,
        notification::AGENT_MESSAGE_DELTA
            | notification::REASONING_SUMMARY_DELTA
            | notification::REASONING_TEXT_DELTA
            | notification::COMMAND_OUTPUT_DELTA
            | notification::FILE_CHANGE_OUTPUT_DELTA
            | notification::MCP_TOOL_PROGRESS
    )
}

async fn handle_line(inner: &Arc<Inner>, line: &[u8]) {
    inner.counters.frames_in.fetch_add(1, Ordering::Relaxed);
    let frame = match parse_frame(line) {
        Ok(frame) => frame,
        Err(err) => {
            inner.unscoped_gap.fetch_add(1, Ordering::Relaxed);
            inner
                .counters
                .invalid_frames
                .fetch_add(1, Ordering::Relaxed);
            warn!(%err, bytes = line.len(), "dropping undecodable app-server line");
            return;
        }
    };
    match frame {
        Frame::Response { id, outcome } => handle_response(inner, &id, outcome).await,
        Frame::Notification { method, params } => {
            handle_notification(inner, &method, params).await;
        }
        Frame::Request { id, method, params } => {
            handle_server_request(inner, id, &method, params).await;
        }
    }
}

fn oversized_response(method: &str) -> CodexError {
    CodexError::Protocol(format!("`{method}` result exceeded the frame limit"))
}

fn record_oversized_frame(inner: &Inner, prefix: &[u8]) {
    let mut id = None;
    let mut is_reply = false;
    let mut thread = None;
    let mut conversation = None;
    oversized_fields(prefix, |key, value| match key {
        "id" => id = serde_json::from_slice::<i64>(value).ok(),
        "result" | "error" => is_reply = true,
        "params" => oversized_fields(value, |key, value| match key {
            "threadId" => thread = serde_json::from_slice::<String>(value).ok(),
            "conversationId" => conversation = serde_json::from_slice::<String>(value).ok(),
            _ => {}
        }),
        _ => {}
    });
    if is_reply {
        let entry = id.and_then(|id| {
            let mut pending = inner.pending.lock();
            if matches!(pending.get(&id), Some(Pending::ThreadRead { .. })) {
                pending.remove(&id)
            } else {
                None
            }
        });
        if let Some(Pending::ThreadRead {
            reply,
            thread,
            lease,
        }) = entry
        {
            if let Some(route) = inner.routes.lock().get_mut(&thread)
                && route.lease == lease
            {
                route.thread_gap = route.thread_gap.saturating_add(1);
            }
            let _ = reply.send(Err(CallError::Oversized));
        }
    } else if let Some(thread) = thread.or(conversation) {
        mark_thread_gap(inner, &thread);
    } else {
        inner.unscoped_gap.fetch_add(1, Ordering::Relaxed);
    }
}

fn oversized_fields(mut input: &[u8], mut field: impl FnMut(&str, &[u8])) {
    let Some(rest) = input.trim_ascii_start().strip_prefix(b"{") else {
        return;
    };
    input = rest;
    loop {
        let mut keys = serde_json::Deserializer::from_slice(input).into_iter::<String>();
        let Some(Ok(key)) = keys.next() else { return };
        let Some(value) = input[keys.byte_offset()..]
            .trim_ascii_start()
            .strip_prefix(b":")
        else {
            return;
        };
        let mut values = serde_json::Deserializer::from_slice(value).into_iter::<Box<RawValue>>();
        let next = values.next();
        let end = values.byte_offset();
        field(
            &key,
            if matches!(next, Some(Ok(_))) {
                &value[..end]
            } else {
                value
            },
        );
        let Some(rest) = value[end..]
            .trim_ascii_start()
            .strip_prefix(b",")
            .filter(|_| matches!(next, Some(Ok(_))))
        else {
            return;
        };
        input = rest;
    }
}

fn mark_thread_gap(inner: &Inner, thread: &str) {
    let mut routes = inner.routes.lock();
    if let Some(route) = routes.get_mut(thread) {
        route.thread_gap = route.thread_gap.saturating_add(1);
        route.history.observed_loss.store(true, Ordering::Release);
    } else {
        drop(routes);
        for entry in inner.pending.lock().values_mut() {
            if let Pending::ThreadOpen { thread_gaps, .. } = entry {
                thread_gaps.insert(thread.to_owned());
            }
        }
    }
}

async fn handle_response(inner: &Arc<Inner>, id: &RequestId, outcome: Result<&RawValue, RpcError>) {
    let RequestId::Int(id) = id else {
        debug!(%id, "response with a non-integer id; dropped");
        return;
    };
    let Some(entry) = inner.pending.lock().remove(id) else {
        debug!(id, "response for an unknown or timed-out request; dropped");
        return;
    };
    match entry {
        Pending::Plain(reply) | Pending::ThreadRead { reply, .. } => {
            let _ = reply.send(outcome.map(RawValue::to_owned).map_err(CallError::Rpc));
        }
        Pending::TurnStart {
            reply,
            thread,
            fleet,
            lease,
        } => {
            if let Ok(raw) = &outcome
                && let Ok(response) = serde_json::from_str::<TurnStartResponse>(raw.get())
                && inner
                    .routes
                    .lock()
                    .get(&thread)
                    .is_some_and(|route| route.lease == lease)
            {
                deliver(
                    inner,
                    &thread,
                    Inbound::TurnAccepted {
                        fleet,
                        native: response.turn.id,
                    },
                    false,
                )
                .await;
            }
            if let Some(reply) = reply {
                let _ = reply.send(outcome.map(RawValue::to_owned).map_err(CallError::Rpc));
            }
        }
        Pending::ThreadOpen {
            reply,
            inbox,
            history,
            gap,
            thread_gaps,
            fork,
        } => match outcome {
            Err(err) => {
                let _ = reply.send(Err(CallError::Rpc(err)));
            }
            Ok(raw) => {
                let thread_id = serde_json::from_str::<OpenPeek<'_>>(raw.get())
                    .ok()
                    .map(|p| p.thread.id.into_owned());
                match thread_id {
                    Some(thread_id)
                        if fork.as_ref().is_some_and(|fork| fork.source == thread_id) =>
                    {
                        let _ = reply.send(Err(CallError::Rpc(RpcError::internal(
                            "fork response returned the source thread id",
                        ))));
                    }
                    Some(thread_id) => {
                        let mut routes = inner.routes.lock();
                        let first_load = inner.previous_loads.lock().insert(thread_id.clone());
                        let owned_elsewhere = routes.get(&thread_id).is_some_and(|existing| {
                            !existing.inbox.is_closed() && !existing.inbox.same_channel(&inbox)
                        });
                        if owned_elsewhere {
                            // Never replace a live route: the other session
                            // would silently stop receiving its events. The
                            // server-side thread stays with its owner.
                            drop(routes);
                            warn!(%thread_id, "thread is already owned by another session");
                            let _ = reply.send(Err(CallError::Busy(thread_id)));
                        } else {
                            history
                                .observed_loss
                                .store(thread_gaps.contains(&thread_id), Ordering::Release);
                            routes.insert(
                                thread_id.clone(),
                                Route {
                                    inbox: inbox.clone(),
                                    history,
                                    eligible: gap == inner.unscoped_gap.load(Ordering::Relaxed)
                                        && !thread_gaps.contains(&thread_id),
                                    gap,
                                    thread_gap: u64::from(thread_gaps.contains(&thread_id)),
                                    lease: *id,
                                    revision: 0,
                                    active_native: None,
                                    observations: Vec::new(),
                                    compactions: HashSet::new(),
                                    first_load,
                                },
                            );
                            if let Some(fork) = fork {
                                drop(routes);
                                let conn = Connection {
                                    inner: Arc::clone(inner),
                                };
                                let raw = raw.to_owned();
                                tokio::spawn(async move {
                                    conn.finish_fork_reply(*fork, thread_id, inbox, reply, raw)
                                        .await;
                                });
                            } else if reply.send(Ok(raw.to_owned())).is_err() {
                                routes.remove(&thread_id);
                                drop(routes);
                                debug!(%thread_id, "late thread-open response; unsubscribing");
                                send_unsubscribe(inner, &thread_id);
                            }
                        }
                    }
                    None => {
                        let _ = reply.send(Err(CallError::Rpc(RpcError::internal(
                            "thread-open response has no thread id",
                        ))));
                    }
                }
            }
        },
    }
}

/// Logs one `thread/archive` when it ends, also when its task is aborted.
struct ArchiveLog(ThreadIdParams, Instant, bool);

impl Drop for ArchiveLog {
    fn drop(&mut self) {
        let Self(ThreadIdParams { thread_id: thread }, started, confirmed) = &*self;
        tracing::info!(thread, took = ?started.elapsed(), confirmed, "codex thread archive");
    }
}

impl Connection {
    pub(crate) async fn archive_thread(
        &self,
        thread_id: String,
        timeout: Duration,
    ) -> Result<Value, CodexError> {
        let mut log = ArchiveLog(ThreadIdParams { thread_id }, Instant::now(), false);
        let reply = self
            .request::<_, Value>(client::THREAD_ARCHIVE, &log.0, timeout)
            .await;
        log.2 = reply.is_ok();
        reply
    }

    pub(crate) async fn discard_fork(
        &self,
        thread_id: String,
        timeout: Duration,
    ) -> Result<(), CodexError> {
        match self.archive_thread(thread_id, timeout).await {
            Ok(_) => Ok(()),
            Err(CodexError::Rpc { ref error, .. })
                if [
                    "already archived",
                    "thread already archived",
                    "thread is already archived",
                ]
                .iter()
                .any(|text| error.message.trim().eq_ignore_ascii_case(text)) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn finish_fork_reply(
        &self,
        fork: ForkOpen,
        thread_id: String,
        inbox: mpsc::Sender<Inbound>,
        reply: oneshot::Sender<CallResult>,
        raw: Box<RawValue>,
    ) {
        let native = fleet_core::model::NativeRef {
            id: Some(thread_id.clone()),
            extra: fork.extra,
        };
        let recorded = fork.sink.record_fork_native(native.clone()).await;
        let result = recorded.map(|()| raw).map_err(|_| {
            CallError::Rpc(RpcError::internal(
                "fork child identity could not be recorded",
            ))
        });
        let failed = result.is_err();
        if reply.send(result).is_ok() && !failed {
            return;
        }
        let owned = {
            let mut routes = self.inner.routes.lock();
            if routes
                .get(&thread_id)
                .is_some_and(|route| route.inbox.same_channel(&inbox))
            {
                routes.remove(&thread_id);
                true
            } else {
                false
            }
        };
        if owned {
            if self
                .discard_fork(thread_id.clone(), Duration::from_secs(30))
                .await
                .is_ok()
            {
                let _ = fork.sink.confirm_fork_discard(native).await;
            }
            send_unsubscribe(&self.inner, &thread_id);
        }
    }
}

/// What to do with a thread-scoped frame.
async fn deliver(inner: &Arc<Inner>, thread_id: &str, frame: Inbound, lossy: bool) -> Delivery {
    let Some((tx, history)) = inner.routes.lock().get(thread_id).map(|route| {
        (
            route.inbox.clone(),
            lossy.then(|| Arc::clone(&route.history)),
        )
    }) else {
        return Delivery::NoRoute;
    };
    if lossy {
        match tx.try_send(frame) {
            Ok(()) => Delivery::Delivered,
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Some(history) = history {
                    history.record_omission();
                }
                inner
                    .counters
                    .deltas_dropped
                    .fetch_add(1, Ordering::Relaxed);
                Delivery::Delivered
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                remove_route_if_closed(inner, thread_id);
                Delivery::ReceiverGone
            }
        }
    } else {
        match tokio::time::timeout(inner.cfg.stall_timeout, tx.send(frame)).await {
            Ok(Ok(())) => Delivery::Delivered,
            Ok(Err(mpsc::error::SendError(_))) => {
                remove_route_if_closed(inner, thread_id);
                Delivery::ReceiverGone
            }
            Err(_) => {
                inner
                    .counters
                    .stalled_routes
                    .fetch_add(1, Ordering::Relaxed);
                warn!(thread_id, "thread inbox stalled; dropping its route");
                if let Some(route) = inner.routes.lock().remove(thread_id) {
                    route.history.observed_loss.store(true, Ordering::Release);
                }
                Delivery::Stalled
            }
        }
    }
}

enum Delivery {
    Delivered,
    NoRoute,
    ReceiverGone,
    Stalled,
}

fn remove_route_if_closed(inner: &Inner, thread_id: &str) {
    let mut routes = inner.routes.lock();
    if routes
        .get(thread_id)
        .is_some_and(|route| route.inbox.is_closed())
    {
        routes.remove(thread_id);
    }
}

async fn handle_notification(inner: &Arc<Inner>, method: &str, params: Option<&RawValue>) {
    let thread_id = peek_thread_id(params).or_else(|| {
        if method == "thread/started" {
            let peek: OpenPeek<'_> = serde_json::from_str(params?.get()).ok()?;
            Some(peek.thread.id.into_owned())
        } else {
            None
        }
    });
    track_thread_evidence(inner, method, params, thread_id.as_deref());
    let class = classify_notification(method);
    if (thread_id.is_none() || class == NotificationClass::Ignored)
        && !content_free_notification(method)
    {
        let routes = inner.routes.lock();
        if let Some(thread_id) = &thread_id {
            if let Some(route) = routes.get(thread_id) {
                route.history.record_omission();
            }
        } else {
            for route in routes.values() {
                route.history.record_omission();
            }
        }
    }
    if method == "account/updated" {
        // The windows were the previous sign-in's.
        inner.rate_limits.clear();
        let callback = inner.account_updated.lock().clone();
        if let Some(callback) = callback {
            callback();
        }
        return;
    }
    if method == "account/rateLimits/updated" {
        // Account-level: every thread on this process shares the windows.
        if let Some(params) =
            params.and_then(|p| serde_json::from_str::<serde_json::Value>(p.get()).ok())
        {
            inner.rate_limits.merge(&params);
        }
        inner
            .counters
            .connection_level_notifications
            .fetch_add(1, Ordering::Relaxed);
        return;
    }
    if method == notification::SKILLS_CHANGED {
        // Not thread-scoped: every thread on this process may see other
        // skills. Bump the generation; the sessions that care re-list.
        inner.skills.send_modify(|generation| *generation += 1);
        inner
            .counters
            .connection_level_notifications
            .fetch_add(1, Ordering::Relaxed);
        return;
    }
    if class == NotificationClass::Ignored {
        inner
            .counters
            .ignored_notifications
            .fetch_add(1, Ordering::Relaxed);
        return;
    }
    let Some(thread_id) = thread_id else {
        inner
            .counters
            .connection_level_notifications
            .fetch_add(1, Ordering::Relaxed);
        debug!(method, "connection-level notification dropped");
        return;
    };
    let frame = Inbound::Notification {
        method: CompactString::new(method),
        params: params.map(RawValue::to_owned),
    };
    match deliver(inner, &thread_id, frame, is_delta(method)).await {
        Delivery::Delivered | Delivery::Stalled => {}
        Delivery::NoRoute | Delivery::ReceiverGone => {
            inner
                .counters
                .unknown_thread_frames
                .fetch_add(1, Ordering::Relaxed);
            debug!(
                method,
                thread_id, "notification for a thread nobody owns; dropped"
            );
        }
    }
}

fn track_thread_evidence(
    inner: &Inner,
    method: &str,
    params: Option<&RawValue>,
    thread: Option<&str>,
) {
    let activity = matches!(
        method,
        notification::TURN_STARTED
            | notification::TURN_COMPLETED
            | notification::THREAD_CLOSED
            | "thread/status/changed"
            | "thread/goal/updated"
            | "thread/goal/cleared"
            | "thread/queue/changed"
    );
    let item = if matches!(
        method,
        notification::ITEM_STARTED | notification::ITEM_COMPLETED
    ) {
        Some(crate::protocol::decode_notification(method, params))
    } else {
        None
    };
    let invalid_item = item.as_ref().is_some_and(Result::is_err);
    let compaction = match item {
        Some(Ok(crate::protocol::notifications::Notification::CompactionItem {
            turn_id,
            item_id,
            ..
        })) => Some((turn_id, item_id)),
        _ => None,
    };
    if !activity && compaction.is_none() && !invalid_item {
        return;
    }
    let mut routes = inner.routes.lock();
    let Some(thread) = thread else {
        if activity {
            inner.unscoped_gap.fetch_add(1, Ordering::Relaxed);
        }
        return;
    };
    let Some(route) = routes.get_mut(thread) else {
        drop(routes);
        for entry in inner.pending.lock().values_mut() {
            if let Pending::ThreadOpen { thread_gaps, .. } = entry {
                thread_gaps.insert(thread.to_owned());
            }
        }
        return;
    };
    if activity {
        route.revision += 1;
    }
    route.thread_gap = route.thread_gap.saturating_add(u64::from(invalid_item));
    route.eligible &= !invalid_item;
    if invalid_item {
        route.history.observed_loss.store(true, Ordering::Release);
    }
    if matches!(
        method,
        notification::TURN_STARTED | notification::TURN_COMPLETED
    ) {
        use crate::protocol::notifications::Notification;
        use crate::protocol::requests::TurnStatus;

        match crate::protocol::decode_notification(method, params) {
            Ok(Notification::TurnStarted(info)) if info.status == TurnStatus::InProgress => {
                route.active_native = Some(info.id);
            }
            Ok(Notification::TurnCompleted(info))
                if route.active_native.as_deref() == Some(&info.id) =>
            {
                route.active_native = None;
            }
            _ => {}
        }
    }
    if method == notification::THREAD_CLOSED {
        if route.first_load
            && route.eligible
            && route.thread_gap == 0
            && route.gap == inner.unscoped_gap.load(Ordering::Relaxed)
        {
            route.history.closed.store(true, Ordering::Release);
        }
        route.eligible = false;
    }
    if let Some(key) = compaction
        && route.compactions.insert(key)
    {
        let received = Instant::now();
        for observer in route.observations.drain(..) {
            let _ = observer.send(received);
        }
    }
}

async fn handle_server_request(
    inner: &Arc<Inner>,
    id: RequestId,
    method: &str,
    params: Option<&RawValue>,
) {
    let thread_id = peek_thread_id(params);
    let frame = Inbound::Request {
        id: id.clone(),
        method: CompactString::new(method),
        params: params.map(RawValue::to_owned),
    };
    let undelivered = match &thread_id {
        Some(thread_id) => match deliver(inner, thread_id, frame, false).await {
            Delivery::Delivered => return,
            Delivery::Stalled => true,
            Delivery::NoRoute | Delivery::ReceiverGone => {
                inner
                    .counters
                    .unknown_thread_frames
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        },
        None => false,
    };
    // Nobody can answer: fail closed so the server does not wait forever.
    debug!(
        method,
        ?thread_id,
        undelivered,
        "answering server request fail-closed"
    );
    answer_fail_closed(inner, &id, method);
}

/// Answers a server request with the reply that grants nothing.
fn answer_fail_closed(inner: &Arc<Inner>, id: &RequestId, method: &str) {
    let line = match fail_closed_reply(method) {
        Ok(result) => to_line(&OutResponse {
            id,
            result: &result,
        }),
        Err(error) => to_line(&OutError { id, error: &error }),
    };
    if let Ok(line) = line {
        inner.send_line_nowait(line);
    }
}

/// Recovers `(id, method)` from the first bytes of an oversized line when it
/// is a server request (`id` and `method` both present before `params`).
/// Notifications and responses yield `None`.
fn sniff_server_request(prefix: &[u8]) -> Option<(RequestId, String)> {
    let text = match std::str::from_utf8(prefix) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(&prefix[..e.valid_up_to()]).ok()?,
    };
    // Only the envelope: `params` may hold nested `id` / `method` keys.
    let head = text.find("\"params\"").map_or(text, |i| &text[..i]);
    let value_of = |key: &str| -> Option<&str> {
        let rest = head[head.find(key)? + key.len()..].trim_start();
        Some(rest.strip_prefix(':')?.trim_start())
    };
    let method = {
        let rest = value_of("\"method\"")?.strip_prefix('"')?;
        let end = rest.find('"')?;
        let name = &rest[..end];
        if name.contains('\\') {
            return None;
        }
        name.to_owned()
    };
    let id = {
        let rest = value_of("\"id\"")?;
        if let Some(quoted) = rest.strip_prefix('"') {
            let end = quoted.find('"')?;
            RequestId::Str(quoted[..end].to_owned())
        } else {
            let digits = rest
                .char_indices()
                .take_while(|&(i, c)| c.is_ascii_digit() || (i == 0 && c == '-'))
                .count();
            RequestId::Int(rest[..digits].parse().ok()?)
        }
    };
    Some((id, method))
}

#[cfg(test)]
pub(crate) mod tests;
