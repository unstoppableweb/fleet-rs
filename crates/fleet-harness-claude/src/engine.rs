//! The protocol engine: one actor task per session that owns the stdout
//! reader and the normalizer, plus a writer task that is the only owner of
//! stdin.
//!
//! The engine is generic over `AsyncRead + AsyncWrite`, so tests drive it over
//! `tokio::io::duplex` with a scripted CLI and no process.
//!
//! Concurrency layout:
//!
//! - **actor**: reads lines, normalizes content, emits events, tracks pending
//!   SDK-originated control requests, owns every approval's lifecycle
//!   (request, answer, withdrawal; so `ApprovalResolved` is always emitted
//!   from one place, in order), applies handle commands. Awaiting the bounded
//!   [`EventSink`] here is the backpressure path to the child's pipe.
//! - **writer**: serializes every outbound line through one bounded channel.
//! - **handler tasks**: one per `mcp_message` (tools can run long), so the
//!   reader keeps draining while they wait. They emit no events.
//!
//! Handle commands are enqueued (the handle reserves a queue slot first, so a
//! dropped handle future leaves nothing behind) and decided by the actor; the
//! turn state is written only here.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::background::{self, BackgroundTask};
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, Decision, DecisionEffect, EventKind, Item,
    ItemBody, Notice, Provenance, Role, Severity, TurnInput, TurnOutcome,
};
use fleet_core::model::PermissionMode;
use fleet_core::question::QuestionDelivery;
use fleet_core::source::clean_label_with_limit;
use fleet_core::{ItemId, RequestId, TurnId};
use fleet_harness::managed_mcp::{
    MANAGED_STDIO_UNAVAILABLE, MAX_MANAGED_MCP_LINE, ManagedMcp, ManagedMcpNotification,
    ManagedMcpRequest,
};
use fleet_harness::spi::{OpenCheck, check_admission};
use fleet_harness::tools::FLEET_MCP_SERVER_NAME;
use fleet_harness::{
    AuthorityEpoch, CloseMode, CompactionStep, EventSink, HarnessError, HarnessEvent, ToolCallCtx,
    ToolHost,
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::ask;
use crate::catalog::ModelCache;
use crate::commands::CommandTracker;
use crate::framing::{FrameError, LineReader};
use crate::launch::{permission_mode_arg, permission_mode_from_arg};
use crate::mcp;
use crate::normalize::{self, Class, Normalizer, SystemKind, classify_tool, notice, title_for};
use crate::shared::{MAX_DENIED, MAX_PENDING_APPROVALS, OfferedOption, PendingApproval, Shared};
use crate::wire::{
    BackgroundTasksMsg, CanUseTool, CommandsChangedMsg, CompactBoundaryMsg, CompactMetadata,
    ControlRequestPeek, ControlResponseBody, FlagSettings, Frame, InitMsg, LifecycleMsg,
    LocalPlugin, McpMessageReq, OutRequest, PermissionResult, ResultMsg, SessionStateMsg,
    StatusMsg, error_line, request_line, slash_commands, success_line,
};

/// Capacity of the stdin writer queue.
const OUT_CAPACITY: usize = 256;

#[cfg(test)]
thread_local! {
    /// A smaller writer queue for the engines a test spawns on this thread
    /// (to fill it on purpose).
    pub(crate) static OUT_CAPACITY_FOR_TEST: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// How many times an engine on this thread waited for room on a full
    /// writer queue.
    pub(crate) static WRITER_WAITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
/// Capacity of the handle-to-actor command queue.
const CMD_CAPACITY: usize = 64;
/// Tool calls answered concurrently per session.
const MAX_CONCURRENT_TOOL_CALLS: usize = 16;
/// How long finishing waits for handler tasks.
const TASK_DRAIN: Duration = Duration::from_secs(2);
/// Extra time past the stop ladder before the actor gives up on EOF.
const CLOSE_SLACK: Duration = Duration::from_secs(2);
/// Most distinct unknown message kinds reported per session.
const MAX_UNKNOWN_KINDS: usize = 32;
/// Steering messages the CLI may hold, not yet folded into the turn, at once.
const MAX_STEERS: usize = 8;

/// Most inputs awaiting the CLI's proof that it took them.
const MAX_UNPROVEN: usize = 64;
/// Most unparseable lines reported per session.
const MAX_INVALID_NOTICES: u32 = 8;
/// How long a requested compaction may go without its `result` once the CLI
/// has reported how it went (`status` `compact_result`).
pub(crate) const COMPACT_GRACE: Duration = Duration::from_secs(15);

/// Who ends a turn: the CLI (its `result`, `idle`), or the adapter itself
/// (the interrupt watchdog, the compaction's defensive end, a close, an
/// exit). Only the CLI's own end confirms that a compaction is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndBy {
    Native(Option<u16>),
    Fleet,
    Reaped,
}

/// The [`Compaction`](fleet_core::event::Compaction) a `compact_boundary`
/// reports. Without a trigger, a boundary inside a requested compaction is
/// manual and any other is automatic.
fn compaction_of(
    metadata: Option<&CompactMetadata>,
    requested: bool,
) -> fleet_core::event::Compaction {
    use fleet_core::event::{CompactTrigger, Compaction};
    let trigger = match metadata.and_then(|m| m.trigger.as_deref()) {
        Some("manual") => CompactTrigger::Manual,
        Some("auto") => CompactTrigger::Auto,
        Some(_) => CompactTrigger::Unknown,
        None if requested => CompactTrigger::Manual,
        None => CompactTrigger::Auto,
    };
    Compaction {
        trigger,
        tokens_before: metadata.and_then(|m| m.pre_tokens),
        tokens_after: metadata.and_then(|m| m.post_tokens),
    }
}

/// An item on the stdin queue.
enum Out {
    /// One complete NDJSON line, `\n` included.
    Line(Vec<u8>),
    Managed(Vec<u8>, CancellationToken, Option<ManagedMcpLine>),
    /// Close stdin and stop writing.
    Close,
}

struct ManagedMcpLine {
    id: String,
    shared: Arc<Shared>,
    _slot: OwnedSemaphorePermit,
}

impl Drop for ManagedMcpLine {
    fn drop(&mut self) {
        self.shared.inflight.lock().remove(&self.id);
    }
}

/// Commands from the session handle to the actor.
pub(crate) enum Cmd {
    Initialize {
        append: Option<String>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    },
    StartTurn {
        turn: TurnId,
        input: TurnInput,
        /// Pre-serialized user message line.
        line: Vec<u8>,
        /// Image blocks that could not be forwarded.
        dropped_images: usize,
        /// The authority the input was checked under: checked
        /// again where the turn is accepted.
        epoch: Option<AuthorityEpoch>,
        /// The turn is a requested compaction (`/compact`,
        /// `HarnessSession::compact`).
        compact: bool,
        /// Whether the turn was accepted. A reply whose receiver is gone
        /// (the caller timed out or was dropped) means "do not start it".
        reply: oneshot::Sender<Result<(), HarnessError>>,
    },
    /// A message for the turn that is running (`HarnessSession::steer`).
    Steer {
        input: TurnInput,
        /// Pre-serialized user message line, stamped with `uuid`.
        line: Vec<u8>,
        /// The client id the CLI reports the message under.
        uuid: String,
        /// Image blocks that could not be forwarded.
        dropped_images: usize,
        /// As for `StartTurn`.
        epoch: Option<AuthorityEpoch>,
        /// Whether the message was sent; a reply whose receiver is gone
        /// means "do not send it".
        reply: oneshot::Sender<Result<(), HarnessError>>,
    },
    Interrupt,
    /// An answer the handle already resolved against the offered options.
    Respond {
        request: RequestId,
        decision: Decision,
    },
    SetMode {
        mode: PermissionMode,
    },
    SetModel {
        model: String,
    },
    /// `None` = the model's default effort.
    SetEffort {
        effort: Option<String>,
    },
    /// Re-read the plugin directories, loading `add` as well; answers the
    /// number of plugin errors the CLI reported.
    ReloadPlugins {
        add: Vec<String>,
        reply: oneshot::Sender<Result<u64, HarnessError>>,
    },
    Close(CloseMode),
}

/// Operating limits.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) max_line_bytes: usize,
    pub(crate) startup_timeout: Duration,
    pub(crate) control_timeout: Duration,
    pub(crate) interrupt_timeout: Duration,
    /// Longest the stop ladder can take.
    pub(crate) shutdown_budget: Duration,
}

/// What the engine needs from the process it talks to.
#[async_trait]
pub(crate) trait ProcessControl: Send + Sync + std::fmt::Debug {
    /// The OS pid of the process this engine controls, if it has one.
    fn pid(&self) -> Option<u32> {
        None
    }

    /// Starts the graceful stop ladder in the background (stdin is closed by
    /// the engine itself). Idempotent.
    fn begin_shutdown(&self);
    /// Kills the whole process tree now.
    fn kill(&self);
    fn reap_confirmed(&self) -> bool;
    async fn wait_for_reap(&self) -> bool {
        self.reap_confirmed()
    }
    /// Waits (bounded) for the process to be reaped and describes how it
    /// ended, including a stderr tail (empty when nothing is known), and
    /// whether its exit was confirmed.
    async fn reaped(&self) -> Reaped;
}

/// How a process ended (see [`ProcessControl::reaped`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reaped {
    /// How it ended, with a stderr tail.
    pub(crate) detail: String,
    /// Its exit was confirmed. When not, it may still write to the
    /// conversation: an abandoned compaction stays unresolved, and the
    /// close is reported as failed.
    pub(crate) exited: bool,
}

/// A [`ProcessControl`] for engines driven without a process.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct NoProcess;

#[cfg(test)]
#[async_trait]
impl ProcessControl for NoProcess {
    fn begin_shutdown(&self) {}
    fn kill(&self) {}
    fn reap_confirmed(&self) -> bool {
        true
    }
    async fn reaped(&self) -> Reaped {
        Reaped {
            detail: String::new(),
            exited: true,
        }
    }
}

/// Everything [`spawn`] needs besides the I/O halves.
pub(crate) struct Params {
    pub(crate) build_check: Option<OpenCheck>,
    pub(crate) delegate: bool,
    pub(crate) shared: Arc<Shared>,
    pub(crate) sink: EventSink,
    pub(crate) tools: Option<Arc<dyn ToolHost>>,
    pub(crate) managed: Option<Arc<ManagedMcp>>,
    pub(crate) proc: Arc<dyn ProcessControl>,
    pub(crate) limits: Limits,
    /// `total_cost_usd` starts at zero (new session).
    pub(crate) fresh: bool,
    /// Called once when the actor ends.
    pub(crate) on_exit: Box<dyn FnOnce() + Send>,
    /// Where the models in the `initialize` answer are kept for pickers.
    pub(crate) models: ModelCache,
}

/// The handle side of a running engine.
#[derive(Debug)]
pub(crate) struct Link {
    pub(crate) shared: Arc<Shared>,
    pub(crate) cmd_tx: mpsc::Sender<Cmd>,
    finished: watch::Receiver<bool>,
    actor: JoinHandle<()>,
    sink: EventSink,
    pub(crate) proc: Arc<dyn ProcessControl>,
}

/// Calls its closure on drop.
struct ExitGuard(Option<Box<dyn FnOnce() + Send>>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

impl Link {
    /// Sends `initialize` and waits for the CLI's answer.
    pub(crate) async fn initialize(&self, append: Option<String>) -> Result<(), HarnessError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Cmd::Initialize { append, reply })
            .await
            .map_err(|_| HarnessError::Closed)?;
        rx.await.map_err(|_| HarnessError::Closed)?
    }

    /// Waits until the actor has emitted `Exited` and stopped.
    pub(crate) async fn wait_finished(&self) {
        let mut rx = self.finished.clone();
        let _ = rx.wait_for(|done| *done).await;
    }

    /// Stops the actor immediately and waits for its task and exit guard to
    /// drop without emitting anything further.
    pub(crate) async fn abort_and_wait(self) {
        self.actor.abort();
        let _ = self.actor.await;
    }

    #[cfg(windows)]
    pub(crate) fn abort_handle(&self) -> tokio::task::AbortHandle {
        self.actor.abort_handle()
    }

    /// Spawns a watchdog that kills the process and the actor when a close
    /// has not finished within `patience` (for example the daemon stopped
    /// draining events and the actor is stuck on a full sink), then reports
    /// the process exit evidence itself.
    pub(crate) fn watch_close(&self, patience: Duration) {
        let mut finished = self.finished.clone();
        let proc = Arc::clone(&self.proc);
        let abort = self.actor.abort_handle();
        let shared = Arc::clone(&self.shared);
        let sink = self.sink.clone();
        tokio::spawn(async move {
            if tokio::time::timeout(patience, finished.wait_for(|done| *done))
                .await
                .is_ok()
            {
                return;
            }
            tracing::warn!(session = %shared.session, "close timed out; killing");
            proc.kill();
            abort.abort();
            if shared.claim_exit() {
                let error = Some("claude did not stop in time".to_owned());
                let exit = if proc.reap_confirmed() {
                    HarnessEvent::Exited { error }
                } else {
                    HarnessEvent::UnconfirmedExit { error }
                };
                let _ = sink.send(exit).await;
            }
        });
    }
}

/// Starts the engine over `reader` (CLI stdout) and `writer` (CLI stdin).
pub(crate) fn spawn<R, W>(reader: R, writer: W, params: Params) -> Link
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let Params {
        build_check,
        delegate,
        shared,
        sink,
        tools,
        managed,
        proc,
        limits,
        fresh,
        on_exit,
        models,
    } = params;
    let proc_for_link = Arc::clone(&proc);
    #[cfg(not(test))]
    let capacity = OUT_CAPACITY;
    #[cfg(test)]
    let capacity = OUT_CAPACITY_FOR_TEST.get().unwrap_or(OUT_CAPACITY);
    let (out_tx, out_rx) = mpsc::channel(capacity);
    let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CAPACITY);
    let (finished_tx, finished) = watch::channel(false);
    let writer_task = tokio::spawn(writer_loop(writer, out_rx, Arc::clone(&shared)));
    let ctx = Arc::new(TaskCtx {
        out: out_tx.clone(),
        shared: Arc::clone(&shared),
        tools,
        tool_slots: Semaphore::new(MAX_CONCURRENT_TOOL_CALLS),
    });
    let link_sink = sink.clone();
    let guard_managed = managed
        .as_ref()
        .map(|managed| managed.cancel.clone().drop_guard());
    let actor = Actor {
        build_check,
        delegate,
        finishing_plan: None,
        reader: LineReader::new(reader, limits.max_line_bytes),
        shared: Arc::clone(&shared),
        sink,
        out_tx,
        cmd_rx,
        cmd_open: true,
        tracker: TaskTracker::new(),
        managed,
        managed_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_TOOL_CALLS + 1)),
        managed_notifications: None,
        token: CancellationToken::new(),
        ctx,
        proc,
        norm: Normalizer::default(),
        fork_point: None,
        commands: CommandTracker::default(),
        background: Vec::new(),
        background_truncated: false,
        limits,
        pending: HashMap::new(),
        next_ctl: 0,
        usage: crate::usage::Tracker::new(fresh, &shared.native.lock().extra),
        cost_baseline: fresh.then_some(0.0),
        limit_rejected: false,
        interrupt_deadline: None,
        plan_finish_deadline: None,
        compact_turn: None,
        compact_deadline: None,
        compact_failed: None,
        compact_seen: false,
        steers: Vec::new(),
        unproven: Vec::new(),
        stale: false,
        cli_active: false,
        closing: None,
        init_seen: false,
        unknown_seen: HashSet::new(),
        invalid_lines: 0,
        fatal: None,
        writer_task,
        models,
    };
    let guard = ExitGuard(Some(on_exit));
    let task = tokio::spawn(async move {
        // Runs `on_exit` even when the task is aborted, and before waiters see
        // `finished` on a normal exit.
        let _managed = guard_managed;
        actor.run().await;
        drop(guard);
        let _ = finished_tx.send(true);
    });
    Link {
        shared,
        cmd_tx,
        finished,
        actor: task,
        sink: link_sink,
        proc: proc_for_link,
    }
}

async fn writer_loop<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut rx: mpsc::Receiver<Out>,
    shared: Arc<Shared>,
) {
    while let Some(msg) = rx.recv().await {
        let (bytes, _managed) = match msg {
            Out::Managed(bytes, cancel, guard) => {
                if cancel.is_cancelled() {
                    continue;
                }
                (bytes, guard)
            }
            Out::Line(bytes) => (bytes, None),
            Out::Close => break,
        };
        let res = async {
            writer.write_all(&bytes).await?;
            writer.flush().await
        }
        .await;
        if res.is_err() {
            tracing::debug!(session = %shared.session, "stdin write failed");
            shared.writer_failed.notify_one();
            break;
        }
    }
    let _ = writer.shutdown().await;
    // Dropping `writer` closes the pipe.
}

// ---------------------------------------------------------------------------
// Actor
// ---------------------------------------------------------------------------

/// Why the actor's read loop ended.
#[derive(Debug)]
enum EndReason {
    /// stdout reached EOF (the process exited or closed the pipe).
    Eof,
    /// The stream broke protocol (oversize line).
    Protocol(String),
    /// Reading stdout failed.
    Io(String),
    /// Writing stdin failed.
    WriterFailed,
    /// Closing took longer than the stop ladder allows.
    CloseTimeout,
    /// The daemon dropped its event stream.
    SinkClosed,
}

/// An SDK-originated control request awaiting its answer.
enum PendingKind {
    Init(oneshot::Sender<Result<(), HarnessError>>),
    ManagedMcpAck,
    Interrupt,
    Mode(PermissionMode),
    Model(String),
    /// `None` = back to the model's default.
    Effort(Option<String>),
    Reload(oneshot::Sender<Result<u64, HarnessError>>),
}

struct PendingCtl {
    kind: PendingKind,
    deadline: Instant,
}

/// A steering message the CLI has not reported consuming yet.
struct Steer {
    /// The client uuid the message was sent under.
    uuid: String,
    /// Its transcript item, kept to move it to the turn that takes it when
    /// the CLI runs it as a turn of its own.
    item: Item,
}

/// An input the CLI has not yet proven it took.
struct Unproven {
    uuid: String,
    echo: ItemId,
    /// It went under a uuid of its own; a prompt goes under its echo.
    steer: bool,
    /// Its sender's first words, from the daemon.
    words: CompactString,
    /// The notice of its loss. The daemon knows the sender of a start under the ID of its turn.
    lost: ItemId,
    /// The last `command_lifecycle` state the CLI reported for it. `output`: none, but it worked.
    state: String,
}

/// What handler tasks need.
struct TaskCtx {
    out: mpsc::Sender<Out>,
    shared: Arc<Shared>,
    tools: Option<Arc<dyn ToolHost>>,
    tool_slots: Semaphore,
}

struct Actor<R> {
    build_check: Option<OpenCheck>,
    delegate: bool,
    finishing_plan: Option<String>,
    reader: LineReader<R>,
    shared: Arc<Shared>,
    sink: EventSink,
    out_tx: mpsc::Sender<Out>,
    cmd_rx: mpsc::Receiver<Cmd>,
    cmd_open: bool,
    tracker: TaskTracker,
    managed: Option<Arc<ManagedMcp>>,
    managed_slots: Arc<Semaphore>,
    managed_notifications: Option<mpsc::Receiver<ManagedMcpNotification>>,
    token: CancellationToken,
    ctx: Arc<TaskCtx>,
    proc: Arc<dyn ProcessControl>,
    norm: Normalizer,
    fork_point: Option<(TurnId, String)>,
    /// What was reported as the session's skills and commands.
    commands: CommandTracker,
    /// The background tasks last reported to the daemon.
    background: Vec<BackgroundTask>,
    /// That report dropped tasks past the cap.
    background_truncated: bool,
    limits: Limits,
    pending: HashMap<String, PendingCtl>,
    next_ctl: u64,
    /// Last cumulative `total_cost_usd`; `None` while unknown (resumed).
    cost_baseline: Option<f64>,
    usage: crate::usage::Tracker,
    /// The running turn got a rejected `rate_limit_event` (a limit notice at
    /// 100 percent), so its failed `result` adds no second one.
    limit_rejected: bool,
    interrupt_deadline: Option<Instant>,
    plan_finish_deadline: Option<Instant>,
    /// The running turn is a requested compaction.
    compact_turn: Option<TurnId>,
    /// The CLI reported the compaction's result (`status`) but no `result`
    /// yet: the turn ends here without one (see [`COMPACT_GRACE`]).
    compact_deadline: Option<Instant>,
    /// The compaction failed, with the CLI's reason (`compact_error`).
    compact_failed: Option<String>,
    /// The CLI reported the requested compaction (its `compact_boundary` or
    /// its `compact_result`). A compaction turn that ends without either
    /// did not compact, so it does not end `Completed`.
    compact_seen: bool,
    /// Steering messages sent into the running turn that the CLI has not
    /// reported consuming (folded in at a tool boundary, or run as the next
    /// turn). A turn's `result` settles the ones it consumed
    /// ([`Actor::settle_steers`]); what is left goes when the CLI says it is
    /// idle, or when a turn of ours starts.
    steers: Vec<Steer>,
    /// Inputs the daemon gave an echo id that the CLI has not yet proven it
    /// took: the uuid each went under, and the echo id. The only proof is
    /// its listing in a `result`'s `user_message_uuids` (the agent consumed
    /// it); it may come in a later turn, so this outlives the turn. Bounded,
    /// oldest dropped first.
    unproven: Vec<Unproven>,
    /// The adapter ended an interrupted turn on its own, so the CLI's tail for
    /// it (partial frames, a late `result`) is still to come. Lasts until the
    /// CLI says it is idle or starts its next turn (`init`); everything until
    /// then belongs to the abandoned turn and is dropped.
    stale: bool,
    /// The CLI has shown it is working on the current turn (`running`, or any
    /// content). Only then does `idle` end it: an `idle` that was already in
    /// flight when the turn began belongs to the previous one.
    cli_active: bool,
    /// Set once a close began: the deadline for EOF.
    closing: Option<Instant>,
    init_seen: bool,
    unknown_seen: HashSet<String>,
    invalid_lines: u32,
    /// A helper hit a fatal condition; the loop ends with it.
    fatal: Option<EndReason>,
    writer_task: JoinHandle<()>,
    /// Where the models in the `initialize` answer go.
    models: ModelCache,
}

impl<R: AsyncRead + Unpin + Send> Actor<R> {
    async fn run(mut self) {
        let reason = self.main_loop().await;
        self.finish(reason).await;
    }

    async fn main_loop(&mut self) -> EndReason {
        loop {
            if let Some(reason) = self.fatal.take() {
                return reason;
            }
            let deadline = self.next_deadline();
            tokio::select! {
                biased;
                () = self.shared.writer_failed.notified() => {
                    if self.closing.is_none() {
                        return EndReason::WriterFailed;
                    }
                }
                cmd = self.cmd_rx.recv(), if self.cmd_open => {
                    if let Some(cmd) = cmd {
                        self.on_cmd(cmd).await;
                    } else {
                        // Every handle was dropped: wind the session down.
                        self.cmd_open = false;
                        self.begin_close(CloseMode::Park).await;
                    }
                }
                () = sleep_until_opt(deadline) => {
                    if let Some(reason) = self.on_timer().await {
                        return reason;
                    }
                }
                line = self.reader.next_line() => match line {
                    Ok(Some(line)) => {
                        self.on_line(&line).await;
                        self.reader.recycle(line);
                        // Tests wait for this, not for time, to know the line
                        // was handled.
                        #[cfg(test)]
                        {
                            self.shared
                                .lines_handled
                                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                            self.shared.line_handled.notify_waiters();
                        }
                    }
                    Ok(None) => return EndReason::Eof,
                    Err(FrameError::TooLong { limit }) => {
                        return EndReason::Protocol(format!(
                            "stdout line exceeded {limit} bytes"
                        ));
                    }
                    Err(FrameError::Io(e)) => return EndReason::Io(e.to_string()),
                },
                message = async {
                    match &mut self.managed_notifications {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some((name, message)) = message {
                        if self.closing.is_none() && self.pending.len() < MAX_CONCURRENT_TOOL_CALLS {
                            self.send_ctl(
                                OutRequest::McpMessage { server_name: &name, message: &message },
                                PendingKind::ManagedMcpAck,
                                self.limits.control_timeout,
                            ).await;
                        }
                    } else {
                        self.managed_notifications = None;
                    }
                }
            }
        }
    }

    // ----- emitting and writing ------------------------------------------

    async fn emit(&mut self, kind: EventKind) {
        if self.sink.emit(kind).await.is_err() {
            self.fatal.get_or_insert(EndReason::SinkClosed);
        }
    }

    async fn emit_all(&mut self, events: &mut Vec<EventKind>) {
        for kind in events.drain(..) {
            self.emit(kind).await;
        }
    }

    /// Reports the skills and commands in `commands` (a `SlashCommand` list)
    /// unless they are what was reported last. A value that is not a list
    /// reports nothing.
    async fn report_commands(&mut self, commands: Option<Value>) {
        let Some(entries) = commands.and_then(slash_commands) else {
            return;
        };
        if let Some(report) = self.commands.listed(entries) {
            self.send_event(HarnessEvent::Commands(report)).await;
        }
    }

    async fn send_event(&mut self, event: HarnessEvent) {
        if self.sink.send(event).await.is_err() {
            self.fatal.get_or_insert(EndReason::SinkClosed);
        }
    }

    async fn write(&mut self, line: Vec<u8>) {
        self.queue(Out::Line(line)).await;
    }

    async fn queue(&mut self, out: Out) {
        if self.out_tx.send(out).await.is_err() && self.closing.is_none() {
            self.fatal.get_or_insert(EndReason::WriterFailed);
        }
    }

    fn turn_now(&self) -> Option<TurnId> {
        self.shared.turn.lock().current
    }

    /// The running turn, starting a spontaneous one (CLI-initiated, for
    /// example after a background task finished) when none is running.
    async fn ensure_turn(&mut self) -> TurnId {
        let started = {
            let mut t = self.shared.turn.lock();
            if let Some(turn) = t.current {
                Err(turn)
            } else {
                let turn = TurnId::new();
                t.current = Some(turn);
                t.interrupting = false;
                Ok(turn)
            }
        };
        // The CLI is driving this turn.
        self.cli_active = true;
        match started {
            Ok(turn) => {
                self.emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::System,
                })
                .await;
                turn
            }
            Err(turn) => turn,
        }
    }

    /// Ends the running turn exactly once.
    async fn end_turn(
        &mut self,
        by: EndBy,
        outcome: TurnOutcome,
        usage: Option<fleet_core::event::Usage>,
    ) {
        let (turn, interrupted) = {
            let mut t = self.shared.turn.lock();
            (t.current.take(), std::mem::take(&mut t.interrupting))
        };
        let Some(turn) = turn else {
            return;
        };
        let native = matches!(by, EndBy::Native(_));
        self.interrupt_deadline = None;
        self.plan_finish_deadline = None;
        let compaction = self.compact_turn.take() == Some(turn);
        let unreported = compaction && !self.compact_seen;
        if compaction {
            // Fleet ended it (the watchdog, a close, an exit) before the CLI
            // reported the compaction: the CLI may still compact, until the
            // process is reaped.
            let step = if native || !unreported {
                CompactionStep::Confirmed
            } else {
                CompactionStep::Abandoned
            };
            self.shared.compaction_step(step);
        }
        if !native {
            // Its native tail is still to come, and nothing in the CLI's
            // stream says which turn a later frame belongs to: this process
            // takes no compaction and gives no fork any more (review
            // re-check 5).
            self.shared.tail_pending.store(true, Ordering::Release);
        }
        self.compact_deadline = None;
        // A compaction the CLI reported as failed ends `Failed` whichever
        // path ends its turn (its `result`, `idle`, or the defensive end),
        // and so does one the CLI never reported at all.
        let outcome = match (self.compact_failed.take(), outcome) {
            (Some(message), TurnOutcome::Completed) => TurnOutcome::Failed {
                message,
                retryable: false,
            },
            (None, TurnOutcome::Completed) if unreported => TurnOutcome::Failed {
                message: "claude ended the compaction turn without reporting a compaction"
                    .to_owned(),
                retryable: false,
            },
            (_, outcome) => outcome,
        };
        self.cli_active = false;
        self.limit_rejected = false;
        self.norm.end_turn();
        // Anything still waiting belongs to a turn that no longer exists. The
        // CLI may still be blocked on it, so it is answered (a denial that
        // also stops the CLI) and resolved before the turn is announced over.
        self.cancel_approvals(true).await;
        self.shared.denied.lock().clear();
        let outcome = match (self.finishing_plan.take(), outcome) {
            (Some(_), _) if native && interrupted => TurnOutcome::Interrupted,
            (Some(plan), TurnOutcome::Completed | TurnOutcome::Interrupted) if native => {
                self.emit(normalize::proposed_plan(turn, plan)).await;
                self.emit(notice(
                    Severity::Info,
                    "plan_reported",
                    "The plan is the delegate's answer to its parent",
                ))
                .await;
                TurnOutcome::Completed
            }
            (_, outcome) => outcome,
        };
        let fork_point = self.fork_point.take().filter(|(ended, _)| *ended == turn);
        if native {
            *self.shared.history_fork_point.lock() = fork_point;
            *self.shared.history_closed_turn.lock() = Some(turn);
        }
        if let EndBy::Native(Some(status)) = by {
            self.send_event(HarnessEvent::RetryHint { status }).await;
        }
        if self
            .sink
            .emit_turn_end(turn, outcome, usage, by == EndBy::Fleet)
            .await
            .is_err()
        {
            self.fatal.get_or_insert(EndReason::SinkClosed);
        }
    }

    // ----- control requests we send --------------------------------------

    fn next_request_id(&mut self) -> String {
        self.next_ctl += 1;
        format!("req_{}_fleet", self.next_ctl)
    }

    async fn send_ctl(&mut self, request: OutRequest<'_>, kind: PendingKind, timeout: Duration) {
        let id = self.next_request_id();
        let line = request_line(&id, request);
        let out = match (&kind, &self.managed) {
            (PendingKind::ManagedMcpAck, Some(managed)) => {
                Out::Managed(line, managed.cancel.clone(), None)
            }
            _ => Out::Line(line),
        };
        self.pending.insert(
            id,
            PendingCtl {
                kind,
                deadline: Instant::now() + timeout,
            },
        );
        self.queue(out).await;
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|p| p.deadline)
            .chain(self.interrupt_deadline)
            .chain(self.plan_finish_deadline)
            .chain(self.compact_deadline)
            .chain(self.closing)
            .min()
    }

    async fn on_timer(&mut self) -> Option<EndReason> {
        let now = Instant::now();
        let expired: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(p) = self.pending.remove(&id) {
                match p.kind {
                    PendingKind::Init(reply) => {
                        let _ = reply.send(Err(HarnessError::Timeout("initialize")));
                    }
                    PendingKind::Mode(_) => {
                        self.emit(notice(
                            Severity::Warning,
                            "set_permission_mode_failed",
                            "claude did not acknowledge the permission mode change in time",
                        ))
                        .await;
                        self.reassert_mode().await;
                    }
                    PendingKind::Model(_) => {
                        self.emit(notice(
                            Severity::Warning,
                            "set_model_failed",
                            "claude did not acknowledge the model change in time",
                        ))
                        .await;
                    }
                    PendingKind::Effort(_) => {
                        self.emit(notice(
                            Severity::Warning,
                            "set_effort_failed",
                            "claude did not acknowledge the reasoning effort change in time",
                        ))
                        .await;
                    }
                    PendingKind::Interrupt => {
                        tracing::warn!(session = %self.shared.session, "interrupt not acknowledged");
                    }
                    PendingKind::Reload(reply) => {
                        let _ = reply.send(Err(HarnessError::Timeout("reload_plugins")));
                    }
                    PendingKind::ManagedMcpAck => {}
                }
            }
        }
        if self.plan_finish_deadline.is_some_and(|due| due <= now) {
            return Some(EndReason::Protocol(
                "claude did not end the delegate's plan turn in time".to_owned(),
            ));
        }
        if self.interrupt_deadline.is_some_and(|d| d <= now) {
            self.interrupt_deadline = None;
            if self.turn_now().is_some() {
                // The CLI never produced the aborted turn's result. End the
                // turn ourselves and drop the rest of that turn if it shows
                // up late (until the CLI is idle or starts its next turn).
                self.stale = true;
                self.emit(notice(
                    Severity::Warning,
                    "interrupt_timeout",
                    "claude did not finish the interrupted turn in time",
                ))
                .await;
                self.end_turn(EndBy::Fleet, TurnOutcome::Interrupted, None)
                    .await;
            }
        }
        if self.compact_deadline.is_some_and(|d| d <= now) {
            self.compact_deadline = None;
            if self.turn_now().is_some() && self.turn_now() == self.compact_turn {
                // The CLI said how the compaction went but never sent its
                // `result`. End the turn ourselves; a late `result` (until the
                // CLI is idle or starts its next turn) is dropped.
                self.stale = true;
                self.emit(notice(
                    Severity::Info,
                    "compact_ended_without_result",
                    "claude reported the compaction but no turn result; fleet ended the turn",
                ))
                .await;
                let outcome = match self.compact_failed.take() {
                    Some(message) => TurnOutcome::Failed {
                        message,
                        retryable: false,
                    },
                    None => TurnOutcome::Completed,
                };
                self.end_turn(EndBy::Fleet, outcome, None).await;
            }
        }
        if self.closing.is_some_and(|d| d <= now) {
            return Some(EndReason::CloseTimeout);
        }
        None
    }

    // ----- commands from the handle --------------------------------------

    async fn on_cmd(&mut self, cmd: Cmd) {
        if self.closing.is_some() {
            match cmd {
                Cmd::Initialize { reply, .. } | Cmd::StartTurn { reply, .. } => {
                    let _ = reply.send(Err(HarnessError::Closed));
                }
                Cmd::Steer { reply, .. } => {
                    let _ = reply.send(Err(HarnessError::Closed.not_dispatched()));
                }
                Cmd::ReloadPlugins { reply, .. } => {
                    let _ = reply.send(Err(HarnessError::Closed));
                }
                Cmd::Interrupt
                | Cmd::Respond { .. }
                | Cmd::SetMode { .. }
                | Cmd::SetModel { .. }
                | Cmd::SetEffort { .. }
                | Cmd::Close(_) => {}
            }
            return;
        }
        match cmd {
            Cmd::Initialize { append, reply } => {
                let managed = self.managed.clone();
                let mut servers = Vec::new();
                if self.ctx.tools.is_some() {
                    servers.push(FLEET_MCP_SERVER_NAME);
                }
                if let Some(managed) = &managed {
                    servers.extend(managed.servers.iter().map(|(name, _)| name.as_str()));
                    self.managed_notifications = managed.notifications.lock().take();
                }
                let request = OutRequest::Initialize {
                    hooks: None,
                    sdk_mcp_servers: (!servers.is_empty()).then_some(&servers),
                    append_system_prompt: append.as_deref(),
                };
                let timeout = self.limits.startup_timeout;
                self.send_ctl(request, PendingKind::Init(reply), timeout)
                    .await;
            }
            Cmd::StartTurn {
                turn,
                input,
                line,
                dropped_images,
                epoch,
                compact,
                reply,
            } => {
                self.start_turn(
                    turn,
                    input,
                    line,
                    (dropped_images, compact),
                    epoch.as_ref(),
                    reply,
                )
                .await;
            }
            Cmd::Steer {
                input,
                line,
                uuid,
                dropped_images,
                epoch,
                reply,
            } => {
                self.steer(input, line, uuid, dropped_images, epoch.as_ref(), reply)
                    .await;
            }
            Cmd::Interrupt => self.interrupt().await,
            Cmd::Respond { request, decision } => self.respond(request, decision).await,
            Cmd::SetMode { mode } => {
                let timeout = self.limits.control_timeout;
                let request = OutRequest::SetPermissionMode {
                    mode: permission_mode_arg(mode),
                };
                self.send_ctl(request, PendingKind::Mode(mode), timeout)
                    .await;
            }
            Cmd::SetModel { model } => {
                let timeout = self.limits.control_timeout;
                let request = OutRequest::SetModel {
                    model: Some(model.as_str()),
                };
                self.send_ctl(request, PendingKind::Model(model.clone()), timeout)
                    .await;
            }
            Cmd::SetEffort { effort } => {
                let timeout = self.limits.control_timeout;
                let request = OutRequest::ApplyFlagSettings {
                    settings: FlagSettings {
                        effort_level: effort.as_deref(),
                    },
                };
                self.send_ctl(request, PendingKind::Effort(effort.clone()), timeout)
                    .await;
            }
            Cmd::ReloadPlugins { add, reply } => {
                let dirs: Vec<LocalPlugin<'_>> = add
                    .iter()
                    .map(|path| LocalPlugin {
                        ty: "local",
                        path: path.as_str(),
                    })
                    .collect();
                let timeout = self.limits.control_timeout;
                self.send_ctl(
                    OutRequest::ReloadPlugins { add_plugins: &dirs },
                    PendingKind::Reload(reply),
                    timeout,
                )
                .await;
            }
            Cmd::Close(mode) => self.begin_close(mode).await,
        }
    }

    /// Accepts a turn if none is running, its authority did not change since
    /// its last check (`epoch`), and the caller still waits for
    /// the answer. Room on the writer queue is reserved first; then the
    /// checks, the turn state change, the answer and the queued line are one
    /// synchronous step, so a caller that gave up can never leave a turn
    /// behind, nothing is written after a refusal, and no await lets the
    /// authority change between its check and the line's submission.
    async fn start_turn(
        &mut self,
        turn: TurnId,
        input: TurnInput,
        line: Vec<u8>,
        (dropped_images, compact): (usize, bool),
        epoch: Option<&AuthorityEpoch>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    ) {
        if reply.is_closed() {
            return;
        }
        let Some(permit) = self.reserve_line().await else {
            let _ = reply.send(Err(HarnessError::Closed));
            return;
        };
        if reply.is_closed() {
            // The caller gave up while room was awaited.
            return;
        }
        // No await from here to the queued line.
        // A compaction starts only on a process where fleet ended no turn
        // itself (`tail_pending`) and no compaction may still run, so no older
        // turn's frame can end it. The daemon restarts the session first
        // (`needs_fresh_process`); this is the last guard.
        let unsettled = compact
            && (self.shared.tail_pending.load(Ordering::Acquire)
                || self.shared.compaction.lock().may_still_run());
        let mut reply = Some(reply);
        let enqueued = self.sink.enqueue_turn(turn, || {
            let mut t = self.shared.turn.lock();
            if t.current.is_some() {
                return Err(HarnessError::Busy);
            } else if unsettled {
                return Err(HarnessError::Unavailable(
                    "claude has not confirmed the end of an earlier turn or compaction; nothing \
                     was sent: compact once the session is idle"
                        .to_owned(),
                ));
            }
            check_admission(self.build_check.as_ref())?;
            AuthorityEpoch::check(epoch)?;
            let answer = reply.take().ok_or(HarnessError::Closed)?;
            if answer.send(Ok(())).is_err() {
                return Err(HarnessError::Closed);
            }
            t.current = Some(turn);
            t.interrupting = false;
            permit.send(Out::Line(line));
            Ok(())
        });
        if let Err(refused) = enqueued {
            if let Some(reply) = reply {
                let _ = reply.send(Err(refused));
            }
            return;
        }
        // A fresh turn: an `idle` still in flight is the previous turn's, and
        // so are the messages still waiting from it.
        self.cli_active = false;
        self.steers.clear();
        self.limit_rejected = false;
        self.compact_turn = compact.then_some(turn);
        self.compact_deadline = None;
        self.compact_failed = None;
        self.compact_seen = false;
        if compact {
            self.shared.compaction_step(CompactionStep::Sent);
        }
        // Provenance is not part of the SPI: every turn we start is Human.
        self.emit(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        })
        .await;
        if dropped_images > 0 {
            self.emit(notice(
                Severity::Warning,
                "image_unsupported",
                format!("{dropped_images} image block(s) were not forwarded to claude"),
            ))
            .await;
        }
        // The id the daemon chose for this input's user item (its echo); the
        // prompt went under it as its uuid.
        if let Some(echo) = input.meta.echo() {
            self.await_proof(echo.as_uuid().to_string(), echo, &input);
        }
        let echo = input.echo_id();
        self.emit(EventKind::ItemUpserted {
            item: Item {
                id: echo,
                turn: Some(turn),
                native_id: None,
                parent: None,
                body: ItemBody::Message {
                    role: Role::User,
                    content: input.content,
                },
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        })
        .await;
    }

    /// Room for one line on the writer queue, or `None` once the writer is
    /// gone (then the session is failing, as for a failed write).
    async fn reserve_line(&mut self) -> Option<mpsc::OwnedPermit<Out>> {
        #[cfg(test)]
        if self.out_tx.capacity() == 0 {
            WRITER_WAITS.set(WRITER_WAITS.get() + 1);
        }
        let reserved = self.out_tx.clone().reserve_owned().await;
        if reserved.is_err() && self.closing.is_none() {
            self.fatal.get_or_insert(EndReason::WriterFailed);
        }
        reserved.ok()
    }

    /// How a requested compaction went (`status` `compact_result`). Its turn
    /// ends on the CLI's `result`; if none follows within [`COMPACT_GRACE`],
    /// the turn is ended here (the CLI's framing may change between versions).
    async fn on_compact_result(&mut self, result: &str, error: Option<String>) {
        if self.turn_now().is_none() || self.turn_now() != self.compact_turn {
            // Not the running compaction's: nothing says whose it is.
            return;
        }
        self.compact_seen = true;
        if result == "failed" {
            let message = error
                .filter(|e| !e.trim().is_empty())
                .unwrap_or_else(|| "compaction failed".to_owned());
            self.emit(notice(Severity::Warning, "compact_failed", message.clone()))
                .await;
            self.compact_failed = Some(message);
        }
        self.compact_deadline = Some(Instant::now() + COMPACT_GRACE);
    }

    /// Sends a message into the running turn. The CLI holds it and folds it
    /// into the turn at the next tool boundary (the way a message queued in
    /// the interactive CLI is); a turn with no boundary left runs it as the
    /// next turn, which [`Actor::on_result`] accounts for. The message is
    /// recorded now, in the running turn.
    async fn steer(
        &mut self,
        input: TurnInput,
        line: Vec<u8>,
        uuid: String,
        dropped_images: usize,
        epoch: Option<&AuthorityEpoch>,
        reply: oneshot::Sender<Result<(), HarnessError>>,
    ) {
        if reply.is_closed() {
            return;
        }
        // As for `start_turn`: room on the writer queue first, then the
        // checks and the queued line with no await between them.
        let Some(permit) = self.reserve_line().await else {
            let _ = reply.send(Err(HarnessError::Closed.not_dispatched()));
            return;
        };
        if reply.is_closed() {
            return;
        }
        let (turn, interrupting) = {
            let t = self.shared.turn.lock();
            (t.current, t.interrupting)
        };
        let turn = match turn {
            None => Err("no running turn to steer"),
            // The CLI is abandoning the turn: a message sent now is not
            // part of it, and `cancel_queued` would drop it anyway.
            Some(_) if interrupting || self.finishing_plan.is_some() => {
                Err("the turn is being interrupted")
            }
            Some(_) if self.steers.len() >= MAX_STEERS => {
                let full = "not sent; too many messages wait for this turn; send it again later";
                let full = HarnessError::Unavailable(full.to_owned());
                let _ = reply.send(Err(full.not_dispatched()));
                return;
            }
            Some(turn) => Ok(turn),
        };
        let turn = match turn {
            Ok(turn) => turn,
            Err(why) => {
                let _ = reply.send(Err(HarnessError::Protocol(why.to_owned()).not_dispatched()));
                return;
            }
        };
        if let Err(changed) =
            check_admission(self.build_check.as_ref()).and_then(|()| AuthorityEpoch::check(epoch))
        {
            let _ = reply.send(Err(changed));
            return;
        }
        if reply.send(Ok(())).is_err() {
            // The caller gave up between the check and the answer.
            return;
        }
        let id = input.echo_id();
        self.await_proof(uuid.clone(), id, &input);
        let item = Item {
            id,
            turn: Some(turn),
            native_id: None,
            parent: None,
            body: ItemBody::Message {
                role: Role::User,
                content: input.content,
            },
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        self.steers.push(Steer {
            uuid,
            item: item.clone(),
        });
        permit.send(Out::Line(line));
        if dropped_images > 0 {
            self.emit(notice(
                Severity::Warning,
                "image_unsupported",
                format!("{dropped_images} image block(s) were not forwarded to claude"),
            ))
            .await;
        }
        self.emit(EventKind::ItemUpserted { item }).await;
    }

    async fn interrupt(&mut self) {
        {
            let mut t = self.shared.turn.lock();
            if t.current.is_none() {
                return;
            }
            t.interrupting = true;
        }
        // Revoke pending approvals before asking the CLI to stop, so a late
        // "allow" can never run a tool after the interrupt. Every interrupt
        // does this: the handle revokes what is pending when it is called,
        // and an approval that arrived since must be withdrawn too.
        self.cancel_approvals(true).await;
        if self.interrupt_deadline.is_some() {
            return;
        }
        self.plan_finish_deadline = None;
        self.interrupt_deadline = Some(Instant::now() + self.limits.interrupt_timeout);
        let timeout = self.limits.control_timeout;
        // Messages still queued in the CLI would start a turn of their own
        // after the abort: the person who interrupts wants it to stop. With
        // none, do not ask: the flag also drops the CLI's own task notices.
        let mut open = self.unproven.iter();
        let cancel_queued = open.any(|input| input.steer && input.state != "completed");
        self.send_ctl(
            OutRequest::Interrupt { cancel_queued },
            PendingKind::Interrupt,
            timeout,
        )
        .await;
    }

    /// Starts shutting the session down: the running turn ends as
    /// interrupted, stdin closes, the stop ladder starts, and the loop keeps
    /// draining stdout until EOF so the child never blocks on a full pipe.
    async fn begin_close(&mut self, mode: CloseMode) {
        if self.closing.is_some() {
            return;
        }
        self.shared.closed.store(true, Ordering::Release);
        if let Some(managed) = &self.managed {
            managed.cancel.cancel();
        }
        self.cancel_approvals(true).await;
        let running = self.turn_now().is_some();
        if running {
            self.end_turn(EndBy::Fleet, TurnOutcome::Interrupted, None)
                .await;
        }
        // Best effort: make the CLI abandon the turn instead of finishing it
        // after EOF, and drop what waits there, also with no turn running (at
        // a Stop always: the CLI's own task notices can start a turn, too).
        if running || mode == CloseMode::Stop || !self.unproven.is_empty() {
            let id = self.next_request_id();
            self.write(request_line(
                &id,
                OutRequest::Interrupt {
                    cancel_queued: true,
                },
            ))
            .await;
        }
        let _ = self.out_tx.send(Out::Close).await;
        self.proc.begin_shutdown();
        self.closing = Some(Instant::now() + self.limits.shutdown_budget + CLOSE_SLACK);
    }

    // ----- stdout lines ---------------------------------------------------

    async fn on_line(&mut self, line: &[u8]) {
        let start = line
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .unwrap_or(line.len());
        let line = &line[start..];
        if line.is_empty() {
            return;
        }
        if line[0] != b'{' {
            // Non-JSON noise (for example sandbox debug output).
            tracing::debug!(session = %self.shared.session, "skipping non-JSON stdout line");
            return;
        }
        let Ok(text) = std::str::from_utf8(line) else {
            self.invalid_line("line is not valid UTF-8").await;
            return;
        };
        let frame: Frame<'_> = match serde_json::from_str(text) {
            Ok(f) => f,
            Err(e) => {
                self.invalid_line(&format!("line is not a message: {e}"))
                    .await;
                return;
            }
        };
        let class = normalize::classify(&frame);
        // An older CLI reports no state and lists no input: its output shows that the prompt began,
        // also while it closes. An error shows nothing, as text or as a result.
        let ran = matches!(class, Class::Content | Class::Result) && frame.is_error != Some(true);
        let own = !self.stale && frame.error.is_none() && frame.parent_tool_use_id.is_none();
        for input in &mut self.unproven {
            if ran && own && input.state.is_empty() {
                input.state.push_str("output");
            }
        }
        // Of a closing CLI, only what became of a message still counts.
        if self.closing.is_some() && !matches!(class, Class::Result | Class::Lifecycle) {
            return;
        }
        match class {
            Class::Content => self.on_content(&frame).await,
            Class::Result => self.on_result(text).await,
            Class::System(kind) => self.on_system(kind, &frame, text).await,
            Class::ControlRequest => self.on_control_request(&frame).await,
            Class::ControlResponse => self.on_control_response(&frame).await,
            Class::ControlCancel => self.on_control_cancel(&frame).await,
            Class::RateLimit => self.on_rate_limit(text).await,
            Class::AuthStatus => self.on_auth_status(text).await,
            Class::Lifecycle => self.on_lifecycle(text).await,
            Class::ConversationReset => {
                self.usage.reset();
                self.cost_baseline = Some(0.0);
                self.persist_usage_baseline().await;
            }
            Class::Ignored => {}
            Class::Unknown => {
                let name = frame.ty.clone().into_owned();
                self.unknown(&name).await;
            }
        }
    }

    async fn invalid_line(&mut self, why: &str) {
        self.invalid_lines += 1;
        if self.closing.is_none() && self.invalid_lines <= MAX_INVALID_NOTICES {
            self.emit(notice(Severity::Debug, "invalid_message", why))
                .await;
        }
    }

    async fn unknown(&mut self, name: &str) {
        if self.unknown_seen.len() < MAX_UNKNOWN_KINDS && self.unknown_seen.insert(name.to_owned())
        {
            self.emit(notice(
                Severity::Debug,
                "unknown_message",
                format!("unknown claude message `{name}` ignored"),
            ))
            .await;
        }
    }

    async fn on_content(&mut self, frame: &Frame<'_>) {
        if let Some(parent) = frame.parent_tool_use_id.as_deref() {
            self.on_sidechain(frame, parent).await;
            return;
        }
        let turn = if matches!(frame.ty.as_ref(), "stream_event" | "assistant") {
            if self.stale {
                // The tail of a turn the adapter already ended.
                return;
            }
            Some(self.ensure_turn().await)
        } else {
            let turn = self.turn_now();
            if turn.is_some() {
                self.cli_active = true;
            }
            turn
        };
        let mut out = Vec::new();
        let shared = &self.shared;
        let res = self.norm.on_frame(
            frame,
            turn,
            &mut |id| shared.denied.lock().remove(id),
            &mut out,
        );
        if let Err(e) = res {
            self.invalid_line(&format!("malformed {} frame: {e}", frame.ty))
                .await;
            self.fork_point = None;
        } else if frame.ty == "assistant" {
            self.fork_point = turn.zip(
                frame
                    .uuid
                    .as_deref()
                    .filter(|value| uuid::Uuid::parse_str(value).is_ok())
                    .map(str::to_owned),
            );
        } else if frame.ty == "user" {
            self.fork_point = None;
        }
        self.emit_all(&mut out).await;
        if frame.ty.as_ref() == "assistant"
            && let Some(err) = frame
                .error
                .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
        {
            self.emit(notice(
                Severity::Warning,
                "assistant_error",
                format!("API error: {err}"),
            ))
            .await;
        }
    }

    /// Native subagent traffic: complete frames become items nested under the
    /// spawning tool call; partial streams are not surfaced. Never starts a
    /// turn (a background subagent can outlive the one that spawned it).
    async fn on_sidechain(&mut self, frame: &Frame<'_>, parent: &str) {
        if self.stale || !matches!(frame.ty.as_ref(), "assistant" | "user") {
            return;
        }
        let turn = self.turn_now();
        let mut out = Vec::new();
        let shared = &self.shared;
        let res = self.norm.on_sidechain(
            frame,
            parent,
            turn,
            &mut |id| shared.denied.lock().remove(id),
            &mut out,
        );
        if let Err(e) = res {
            self.invalid_line(&format!("malformed subagent {} frame: {e}", frame.ty))
                .await;
        }
        self.emit_all(&mut out).await;
    }

    async fn on_result(&mut self, text: &str) {
        let parsed: ResultMsg = serde_json::from_str(text).unwrap_or_else(|e| ResultMsg {
            is_error: true,
            result: Some(format!("unreadable result message: {e}")),
            ..ResultMsg::default()
        });
        // Proof before any early return (a repeated result, an abandoned
        // turn's, one after an interrupt timed out): the agent consumed the
        // inputs it lists.
        for uuid in &parsed.user_message_uuids {
            self.proven(uuid, true).await;
        }
        if self.closing.is_some() || !self.usage.accepts(parsed.result_index) {
            return;
        }
        let tokens = self.usage.report(&parsed);
        // Every accepted snapshot changes continuity, including abandoned turns.
        // Save it before any early return so resume cannot reuse an older baseline.
        self.persist_usage_baseline().await;
        let cost = match (parsed.total_cost_usd, self.cost_baseline) {
            (Some(total), Some(base)) => Some((total - base).max(0.0)),
            _ => None,
        };
        if let Some(total) = parsed.total_cost_usd {
            self.cost_baseline = Some(total);
        }
        if self.stale {
            // The abandoned turn's result; `idle` or the next `init` ends the
            // reconciliation.
            return;
        }
        // A result while `initialize` is still pending is a startup failure
        // (for example an unknown resume id).
        if let Some(id) = self
            .pending
            .iter()
            .find(|(_, p)| matches!(p.kind, PendingKind::Init(_)))
            .map(|(id, _)| id.clone())
            && let Some(PendingCtl {
                kind: PendingKind::Init(reply),
                ..
            }) = self.pending.remove(&id)
        {
            let message = match normalize::outcome_of(&parsed, false) {
                TurnOutcome::Failed { message, .. } => message,
                other => format!("claude ended before initialize: {other:?}"),
            };
            let _ = reply.send(Err(HarnessError::Launch {
                program: "claude".into(),
                message,
            }));
            return;
        }
        let Some(turn) = self.turn_now() else {
            if parsed.is_error {
                let TurnOutcome::Failed { message, .. } = normalize::outcome_of(&parsed, false)
                else {
                    return;
                };
                self.emit(notice(Severity::Error, "result_without_turn", message))
                    .await;
            }
            return;
        };
        let interrupted = self.shared.turn.lock().interrupting;
        let outcome = normalize::outcome_of(&parsed, interrupted);
        if matches!(outcome, TurnOutcome::Failed { .. }) {
            let code = match parsed.api_error_status.as_ref().and_then(Value::as_u64) {
                Some(400) => "claude_http_400",
                Some(401) => "claude_http_401",
                Some(403) => "claude_http_403",
                Some(429) => "claude_http_429",
                Some(500..=599) => "claude_http_5xx",
                _ => match parsed.terminal_reason.as_deref() {
                    Some("api_error") => "claude_api_error",
                    Some("model_error") => "claude_model_error",
                    _ => "claude_result_failed",
                },
            };
            self.emit(notice(Severity::Debug, code, "Claude turn failed."))
                .await;
        }
        // A turn a usage or rate limit stopped says so the way a rejected
        // `rate_limit_event` does, once, before it ends.
        if matches!(outcome, TurnOutcome::Failed { .. })
            && !self.limit_rejected
            && let Some((message, limit)) = crate::rate_limit::from_result(&parsed, unix_now())
        {
            self.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Error,
                    code: "rate_limited".into(),
                    message,
                    limit: Some(limit),
                    compaction: None,
                },
            })
            .await;
        }
        let retry_status = match &outcome {
            TurnOutcome::Failed { message, retryable } if *retryable => parsed
                .api_error_status
                .as_ref()
                .and_then(Value::as_u64)
                .and_then(|status| u16::try_from(status).ok())
                .filter(|&status| status != 429 || !crate::rate_limit::is_auth_failure(message)),
            _ => None,
        };
        let mut usage = normalize::usage_of(&parsed, cost);
        usage.tokens = tokens;
        self.settle_steers(&parsed.user_message_uuids, turn).await;
        self.end_turn(EndBy::Native(retry_status), outcome, Some(usage))
            .await;
    }

    /// Accounts for the steering messages a finished turn consumed. The CLI
    /// lists them in the `result`, whether it folded them in between tool
    /// rounds or ran them as the turn's prompt. A message the CLI ran as a
    /// turn of its own (nothing was left to fold it at) is moved into that
    /// turn's transcript, so it sits where the answer to it is. The ones
    /// not listed stay queued for a later turn.
    async fn settle_steers(&mut self, consumed: &[String], turn: TurnId) {
        let mut moved = Vec::new();
        self.steers.retain_mut(|steer| {
            if !consumed.contains(&steer.uuid) {
                return true;
            }
            if steer.item.turn != Some(turn) {
                steer.item.turn = Some(turn);
                moved.push(steer.item.clone());
            }
            false
        });
        for item in moved {
            self.emit(EventKind::ItemUpserted { item }).await;
        }
        for uuid in consumed {
            self.proven(uuid, true).await;
        }
    }

    /// Waits for the CLI's proof that it took the input sent under `uuid`.
    fn await_proof(&mut self, uuid: String, echo: ItemId, input: &TurnInput) {
        if self.unproven.len() == MAX_UNPROVEN {
            self.unproven.remove(0);
        }
        let words = Some(input.meta.quote()).filter(|words| !words.trim().is_empty());
        self.unproven.push(Unproven {
            steer: uuid != echo.as_uuid().to_string(),
            uuid,
            echo,
            words: clean_label_with_limit(words.unwrap_or("(no text to show)"), 80),
            state: String::new(),
            lost: self
                .turn_now()
                .map_or_else(ItemId::new, |turn| ItemId::from_uuid(turn.as_uuid())),
        });
    }

    /// The CLI reported what became of the input sent under `uuid`: taken (a
    /// `result` listing it) or cancelled before delivery. Nothing else
    /// (queueing, lifecycle receipts, the order of events) settles one.
    async fn proven(&mut self, uuid: &str, taken: bool) -> Option<(ItemId, CompactString)> {
        let at = self.unproven.iter().position(|input| input.uuid == uuid)?;
        let input = self.unproven.remove(at);
        let echo = input.echo;
        self.send_event(HarnessEvent::InputSettled {
            echo,
            item: taken.then_some(echo),
        })
        .await;
        // The daemon tells the loss of a steer.
        (!input.steer).then_some((input.lost, input.words))
    }

    /// Says what became of a message, as an item: a live notice is not stored.
    async fn note_message(&mut self, id: ItemId, code: &str, message: String) {
        self.emit(EventKind::ItemUpserted {
            item: Item {
                id,
                turn: None,
                native_id: None,
                parent: None,
                body: ItemBody::Notice(Notice {
                    severity: Severity::Warning,
                    code: code.into(),
                    message,
                    limit: None,
                    compaction: None,
                }),
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        })
        .await;
    }

    /// `command_lifecycle`: the CLI reporting what became of a message that
    /// carried a client uuid (`queued`, `started`, `completed`, `cancelled`).
    /// Only a steering message is of interest.
    async fn on_lifecycle(&mut self, text: &str) {
        let Ok(frame) = serde_json::from_str::<LifecycleMsg>(text) else {
            return;
        };
        let mut open = self.unproven.iter_mut();
        if let Some(input) = open.find(|input| input.uuid == frame.command_uuid) {
            input.state.clone_from(&frame.state);
        }
        // `started` and `completed` do not prove the agent consumed the input
        // (the CLI reports them also for a prompt its fold path dropped); only
        // a `result` listing the uuid does. `cancelled` settles it as not
        // taken, whether it is still a queued steer here or not.
        if frame.state == "cancelled"
            && let Some((lost, words)) = self.proven(&frame.command_uuid, false).await
        {
            let said = format!("Not delivered, cancelled before the agent took it: {words}");
            self.note_message(lost, "steer_dropped", said).await;
        }
        let Some(at) = self
            .steers
            .iter()
            .position(|s| s.uuid == frame.command_uuid)
        else {
            return;
        };
        match frame.state.as_str() {
            // The CLI begins the message as a turn of its own: it ran past
            // its last tool round before the message could be folded in, and
            // this is the turn that follows. Start it now, so the session is
            // not shown idle (and open to a message that would queue behind
            // it) until the first frame of the turn arrives.
            "started" if self.turn_now().is_none() && !self.stale && self.closing.is_none() => {
                self.ensure_turn().await;
            }
            "completed" | "cancelled" => {
                self.steers.remove(at);
            }
            _ => {}
        }
    }

    async fn on_system(&mut self, kind: SystemKind, frame: &Frame<'_>, text: &str) {
        match kind {
            SystemKind::Init => {
                if let Ok(init) = serde_json::from_str::<InitMsg>(text) {
                    self.on_init(init).await;
                }
            }
            SystemKind::CommandsChanged => {
                if let Ok(msg) = serde_json::from_str::<CommandsChangedMsg>(text) {
                    self.report_commands(msg.commands).await;
                }
            }
            SystemKind::SessionState => {
                if let Ok(state) = serde_json::from_str::<SessionStateMsg>(text) {
                    self.on_session_state(state.state.as_str()).await;
                }
            }
            SystemKind::Status => {
                if let Ok(status) = serde_json::from_str::<StatusMsg>(text) {
                    if let Some(result) = status.compact_result.as_deref() {
                        self.on_compact_result(result, status.compact_error).await;
                    }
                    if let Some(mode) = status.permission_mode {
                        self.on_cli_mode(mode.as_str()).await;
                    }
                }
            }
            SystemKind::BackgroundTasks => {
                if let Ok(msg) = serde_json::from_str::<BackgroundTasksMsg>(text) {
                    self.set_background(msg.tasks).await;
                }
            }
            SystemKind::ApiRetry => {
                let v: Value = serde_json::from_str(text).unwrap_or_default();
                let attempt = v.get("attempt").and_then(Value::as_u64).unwrap_or(0);
                let max = v.get("max_retries").and_then(Value::as_u64).unwrap_or(0);
                self.emit(notice(
                    Severity::Warning,
                    "api_retry",
                    format!("API request failed; retry {attempt}/{max}"),
                ))
                .await;
            }
            SystemKind::CompactBoundary => {
                let msg: CompactBoundaryMsg = serde_json::from_str(text).unwrap_or_default();
                let current = self.turn_now().is_some() && self.turn_now() == self.compact_turn;
                self.compact_seen |= current;
                let requested = current;
                let compaction = compaction_of(msg.compact_metadata.as_ref(), requested);
                self.emit(EventKind::Notice {
                    notice: Notice {
                        severity: Severity::Info,
                        code: "compact_boundary".into(),
                        message: "conversation history was compacted".into(),
                        limit: None,
                        compaction: Some(compaction),
                    },
                })
                .await;
            }
            SystemKind::Info => {
                let v: Value = serde_json::from_str(text).unwrap_or_default();
                let msg = ["message", "content", "text"]
                    .iter()
                    .find_map(|k| v.get(*k).and_then(Value::as_str))
                    .unwrap_or("")
                    .to_owned();
                if !msg.is_empty() {
                    self.emit(notice(Severity::Info, "claude_info", msg)).await;
                }
            }
            SystemKind::Ignored => {}
            SystemKind::Unknown => {
                let name = format!("system/{}", frame.subtype.as_deref().unwrap_or(""));
                self.unknown(&name).await;
            }
        }
    }

    /// `session_state_changed`: `idle` is the authoritative end of a turn
    /// (it follows the held-back `result` and any background agents), so it
    /// ends a turn whose `result` never came.
    async fn on_session_state(&mut self, state: &str) {
        match state {
            "running" => {
                if self.stale {
                    return;
                }
                if self.turn_now().is_none() {
                    self.ensure_turn().await;
                }
                self.cli_active = true;
            }
            "idle" => {
                // Nothing is queued in the CLI any more, and no later `result`
                // lists a steer it already ended. Without such a receipt, the
                // CLI may not have read it yet: it can still run.
                self.steers.clear();
                let ended = |input: &mut Unproven| {
                    input.steer && matches!(input.state.as_str(), "started" | "completed")
                };
                let ended: Vec<_> = self.unproven.extract_if(.., ended).collect();
                for Unproven { echo, .. } in ended {
                    let cancelled = false;
                    self.send_event(HarnessEvent::InputDeliveryUnknown { echo, cancelled })
                        .await;
                }
                if self.stale {
                    // The abandoned turn's tail is over.
                    self.stale = false;
                    return;
                }
                if self.turn_now().is_some() && self.cli_active {
                    let interrupted = self.shared.turn.lock().interrupting;
                    let outcome = if interrupted {
                        TurnOutcome::Interrupted
                    } else {
                        TurnOutcome::Completed
                    };
                    self.end_turn(EndBy::Native(None), outcome, None).await;
                }
            }
            _ => {}
        }
    }

    /// The CLI reports its permission mode (`init`, `status`, or the
    /// acknowledgement of our own change). A change the daemon does not know
    /// of (for example `ExitPlanMode`) is announced.
    async fn on_cli_mode(&mut self, arg: &str) {
        let Some(mode) = permission_mode_from_arg(arg) else {
            tracing::debug!(session = %self.shared.session, mode = arg, "claude is in a permission mode fleet has no equivalent for");
            return;
        };
        self.apply_mode(mode).await;
    }

    /// A mode change failed: tell the daemon the mode the CLI is still in,
    /// so the session row (already showing the requested one) goes back to
    /// the truth instead of claiming a mode that is not enforced.
    async fn reassert_mode(&mut self) {
        let mode = *self.shared.mode.lock();
        self.send_event(HarnessEvent::PermissionMode(mode)).await;
    }

    async fn apply_mode(&mut self, mode: PermissionMode) {
        let changed = {
            let mut current = self.shared.mode.lock();
            let changed = *current != mode;
            *current = mode;
            changed
        };
        if !changed {
            return;
        }
        if mode == PermissionMode::FullAccess && !self.shared.allow_full_access {
            tracing::warn!(session = %self.shared.session, "claude entered bypass mode without being launched for it");
        }
        self.send_event(HarnessEvent::PermissionMode(mode)).await;
    }

    /// The CLI replaced its set of background tasks: report it when the work
    /// changed (always, when a task has no `run_id`). Tasks that were already running keep their start time (the
    /// CLI reports a task's existence, not its age).
    async fn set_background(&mut self, reported: Vec<crate::wire::BackgroundTask>) {
        let (mut tasks, truncated) = background::bound(
            reported
                .into_iter()
                .filter(|t| !t.ambient)
                .map(crate::wire::BackgroundTask::into_task)
                .collect(),
        );
        background::carry_started(&mut tasks, &self.background);
        // A task without a `run_id` cannot be told from one the CLI cleared
        // and started again under the same id: such a report always goes
        // up, so the daemon issues it a new identity.
        // A cut id cannot be told from another raw id cut the same way:
        // such a report always goes up, and the daemon decides.
        if tasks == self.background
            && truncated == self.background_truncated
            && tasks.iter().all(|t| t.run.is_some() && !t.cut)
        {
            return;
        }
        self.background_truncated = truncated;
        self.shared
            .background
            .store(!tasks.is_empty(), Ordering::Release);
        self.background.clone_from(&tasks);
        self.send_event(HarnessEvent::BackgroundWork { tasks, truncated })
            .await;
    }

    async fn persist_usage_baseline(&mut self) {
        let native = {
            let mut native = self.shared.native.lock();
            let extra = self.usage.extra();
            if native.extra == extra {
                return;
            }
            native.extra = extra;
            native.clone()
        };
        self.send_event(HarnessEvent::NativeRef(native)).await;
    }

    fn record_prompt_version(&self, version: Option<&str>) {
        if let Some(version) = version {
            *self.shared.supports_composed.lock() = Some(crate::version::supported(version));
        }
    }

    async fn on_init(&mut self, init: InitMsg) {
        let unanswered = init
            .capabilities
            .as_deref()
            .is_some_and(|caps| caps.iter().any(|c| c == ask::UNANSWERED_CAPABILITY));
        self.shared
            .ask_unanswered
            .store(unanswered, Ordering::Release);
        if let Some(id) = init.session_id.as_deref() {
            let changed = {
                let mut native = self.shared.native.lock();
                if native.id.as_deref() == Some(id) {
                    None
                } else {
                    native.id = Some(id.to_owned());
                    native.extra = self.usage.extra();
                    Some(native.clone())
                }
            };
            if let Some(native) = changed {
                self.send_event(HarnessEvent::NativeRef(native)).await;
            }
        }
        // `init` opens every turn: whatever tail an abandoned turn had is over.
        // It is no proof that an abandoned compaction is over: the delayed
        // `init` of that compaction looks the same.
        self.stale = false;
        if let Some(mode) = init.permission_mode.as_deref() {
            self.on_cli_mode(mode).await;
        }
        // Every turn's `init` lists the skills again; only a change is news.
        if let Some(report) = self
            .commands
            .init(init.slash_commands.as_deref(), init.skills.as_deref())
        {
            self.send_event(HarnessEvent::Commands(report)).await;
        }
        if self.init_seen {
            return;
        }
        self.init_seen = true;
        self.emit(notice(
            Severity::Debug,
            "claude_init",
            format!(
                "claude {} model={} permission_mode={}",
                init.claude_code_version.as_deref().unwrap_or("?"),
                init.model.as_deref().unwrap_or("?"),
                init.permission_mode.as_deref().unwrap_or("?"),
            ),
        ))
        .await;
        for server in &init.mcp_servers {
            if server.name.as_str() == FLEET_MCP_SERVER_NAME
                && server.status.as_str() != "connected"
            {
                self.emit(notice(
                    Severity::Warning,
                    "fleet_tools_unavailable",
                    format!("fleet tool server is {}", server.status),
                ))
                .await;
            }
        }
        for err in init.plugin_errors.iter().take(8) {
            self.emit(notice(
                Severity::Warning,
                "plugin_error",
                normalize::one_line(&err.to_string(), 300),
            ))
            .await;
        }
    }

    async fn on_rate_limit(&mut self, text: &str) {
        let v: Value = serde_json::from_str(text).unwrap_or_default();
        let info = &v["rate_limit_info"];
        let Some(limit) = crate::rate_limit::limit(info) else {
            return;
        };
        let now = unix_now();
        // An allowed event has no banner. It still goes to the daemon, at debug
        // severity, because only the daemon can see that a window has reset.
        let (severity, message) = match crate::rate_limit::describe(info, now) {
            Some(copy) => (copy.severity, copy.text),
            None => (Severity::Debug, String::new()),
        };
        // Only the running turn's own rejection counts: a late one from a
        // turn the watchdog gave up on must not hide the next turn's notice.
        if severity == Severity::Error
            && limit.percent == Some(100)
            && !self.stale
            && self.turn_now().is_some()
        {
            self.limit_rejected = true;
        }
        self.emit(EventKind::Notice {
            notice: Notice {
                severity,
                code: "rate_limited".into(),
                message,
                limit: Some(limit),
                compaction: None,
            },
        })
        .await;
    }

    async fn on_auth_status(&mut self, text: &str) {
        let v: Value = serde_json::from_str(text).unwrap_or_default();
        if let Some(err) = v.get("error").and_then(Value::as_str) {
            self.emit(notice(Severity::Error, "auth_status", err)).await;
        }
    }

    // ----- control_response / control_cancel_request ----------------------

    async fn on_control_response(&mut self, frame: &Frame<'_>) {
        let Some(raw) = frame.response else {
            return;
        };
        let Ok(body) = serde_json::from_str::<ControlResponseBody<'_>>(raw.get()) else {
            return;
        };
        let Some(pending) = self.pending.remove(body.request_id.as_ref()) else {
            tracing::debug!(session = %self.shared.session, "control_response without a pending request");
            return;
        };
        let result = if body.subtype.as_ref() == "success" {
            Ok(())
        } else {
            Err(body.error.unwrap_or_else(|| "request failed".to_owned()))
        };
        let mut payload = body.response;
        match pending.kind {
            PendingKind::ManagedMcpAck => {}
            PendingKind::Init(reply) => {
                if result.is_ok() {
                    self.record_prompt_version(
                        payload
                            .as_ref()
                            .and_then(|info| info.get("claude_code_version"))
                            .and_then(Value::as_str),
                    );
                    if let Some(models) = payload.as_ref().and_then(|p| p.get("models")) {
                        self.models.learn(models);
                        *self.shared.resolved.lock() = crate::catalog::resolved(models).collect();
                    }
                    // Before the open completes: a session has its list
                    // before its first turn. The rest of the answer (account
                    // details) is dropped unread.
                    let commands = payload.as_mut().and_then(|p| p.get_mut("commands"));
                    self.report_commands(commands.map(Value::take)).await;
                }
                let _ = reply.send(result.map_err(HarnessError::Protocol));
            }
            PendingKind::Effort(effort) => match result {
                Ok(()) => {
                    self.emit(notice(
                        Severity::Info,
                        "effort_changed",
                        effort.map_or_else(
                            || "reasoning effort set to the model's default".to_owned(),
                            |e| format!("reasoning effort set to `{e}`"),
                        ),
                    ))
                    .await;
                }
                Err(error) => {
                    self.emit(notice(
                        Severity::Warning,
                        "set_effort_failed",
                        format!("claude refused the reasoning effort change: {error}"),
                    ))
                    .await;
                }
            },
            PendingKind::Interrupt => {
                if let Err(error) = result {
                    tracing::warn!(session = %self.shared.session, %error, "interrupt rejected");
                }
            }
            PendingKind::Mode(mode) => match result {
                Ok(()) => self.apply_mode(mode).await,
                Err(error) => {
                    self.emit(notice(
                        Severity::Warning,
                        "set_permission_mode_failed",
                        format!("claude refused the permission mode change: {error}"),
                    ))
                    .await;
                    self.reassert_mode().await;
                }
            },
            PendingKind::Reload(reply) => {
                let outcome = match result {
                    Ok(()) => {
                        let errors = payload
                            .as_ref()
                            .and_then(|p| p.get("error_count"))
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        // The list after the switch, without waiting for a
                        // turn to show it.
                        let commands = payload.as_mut().and_then(|p| p.get_mut("commands"));
                        self.report_commands(commands.map(Value::take)).await;
                        if errors > 0 {
                            self.emit(notice(
                                Severity::Warning,
                                "plugin_error",
                                format!("claude reported {errors} plugin error(s) while reloading"),
                            ))
                            .await;
                        }
                        Ok(errors)
                    }
                    Err(error) => Err(HarnessError::Protocol(format!(
                        "reload_plugins refused: {error}"
                    ))),
                };
                let _ = reply.send(outcome);
            }
            PendingKind::Model(model) => match result {
                Ok(()) => {
                    self.emit(notice(
                        Severity::Info,
                        "model_changed",
                        format!("model set to `{model}`"),
                    ))
                    .await;
                }
                Err(error) => {
                    self.emit(notice(
                        Severity::Warning,
                        "set_model_failed",
                        format!("claude refused the model change: {error}"),
                    ))
                    .await;
                }
            },
        }
    }

    async fn on_control_cancel(&mut self, frame: &Frame<'_>) {
        let Some(id) = frame.request_id.as_deref() else {
            return;
        };
        let approval = {
            let mut approvals = self.shared.approvals.lock();
            let key = approvals
                .iter()
                .find(|(_, p)| p.cli_id == id)
                .map(|(request, _)| *request);
            key.and_then(|request| approvals.remove(&request).map(|p| (request, p)))
        };
        if let Some((request, pending)) = approval {
            // The CLI withdrew it and expects no answer.
            self.resolve_approval(request, pending, Decision::Cancelled, false)
                .await;
            return;
        }
        let task = self.shared.inflight.lock().get(id).cloned();
        if let Some(token) = task {
            token.cancel();
        }
    }

    // ----- approvals --------------------------------------------------------

    /// Answers an approval the handle resolved. Nothing happens when it was
    /// withdrawn or revoked in the meantime (the daemon then sees the
    /// cancellation, not this answer).
    async fn respond(&mut self, request: RequestId, decision: Decision) {
        let pending = self.shared.approvals.lock().remove(&request);
        if let Some(pending) = pending {
            let decision = if self.shared.turn.lock().interrupting
                || self.shared.closed.load(Ordering::Acquire)
            {
                Decision::Cancelled
            } else {
                decision
            };
            self.resolve_approval(request, pending, decision, true)
                .await;
        }
    }

    /// Withdraws every pending approval. With `reply` the CLI is answered
    /// with a denial that also stops it; without, nothing is written (the CLI
    /// cancelled them itself, or the process is gone).
    async fn cancel_approvals(&mut self, reply: bool) {
        let pending: Vec<(RequestId, PendingApproval)> =
            self.shared.approvals.lock().drain().collect();
        for (request, approval) in pending {
            self.resolve_approval(request, approval, Decision::Cancelled, reply)
                .await;
        }
    }

    /// Announces the outcome of an approval, then (if `reply`) tells the CLI.
    /// The only place `ApprovalResolved` is emitted, so it always precedes
    /// what the answer causes, and the turn's end.
    async fn resolve_approval(
        &mut self,
        request: RequestId,
        approval: PendingApproval,
        decision: Decision,
        reply: bool,
    ) {
        let unanswered = self.shared.ask_unanswered.load(Ordering::Acquire);
        let result = permission_result(&decision, &approval, unanswered);
        if matches!(result, PermissionResult::Deny { .. }) {
            self.record_denial(approval.tool_use_id.as_deref());
        }
        self.emit(EventKind::ApprovalResolved { request, decision })
            .await;
        if reply {
            let payload = serde_json::to_value(&result).ok();
            self.write(success_line(&approval.cli_id, payload)).await;
        }
    }

    fn record_denial(&self, tool_use_id: Option<&str>) {
        if let Some(id) = tool_use_id {
            let mut denied = self.shared.denied.lock();
            if denied.len() < MAX_DENIED {
                denied.insert(id.to_owned());
            }
        }
    }

    // ----- control requests from the CLI ----------------------------------

    async fn on_control_request(&mut self, frame: &Frame<'_>) {
        let Some(id) = frame.request_id.as_deref().map(str::to_owned) else {
            return;
        };
        let Some(raw) = frame.request else {
            self.write(error_line(&id, "control_request without a request"))
                .await;
            return;
        };
        let peek: ControlRequestPeek<'_> = match serde_json::from_str(raw.get()) {
            Ok(p) => p,
            Err(e) => {
                self.write(error_line(&id, format!("malformed control request: {e}")))
                    .await;
                return;
            }
        };
        match peek.subtype.as_ref() {
            "can_use_tool" => {
                self.on_can_use_tool(id, raw.get(), frame.parent_tool_use_id.is_some())
                    .await;
            }
            "mcp_message" => self.on_mcp_message(id, raw.get()).await,
            // `hook_callback` and anything newer: we registered no hooks and
            // opted into no dialogs, so answer instead of leaving the CLI
            // waiting.
            other => {
                self.write(error_line(
                    &id,
                    format!("Unsupported control request subtype: {other}"),
                ))
                .await;
            }
        }
    }

    async fn on_can_use_tool(&mut self, cli_id: String, raw: &str, sidechain: bool) {
        let mut req: CanUseTool = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                self.write(error_line(&cli_id, format!("malformed can_use_tool: {e}")))
                    .await;
                return;
            }
        };
        // Cancellation wins over permission mode, and must not create a new
        // System turn from a timed-out turn's late permission request.
        if self.stale
            || self.finishing_plan.is_some()
            || self.shared.turn.lock().interrupting
            || self.shared.closed.load(Ordering::Acquire)
            || self.closing.is_some()
        {
            let result = PermissionResult::Deny {
                message: "The turn was interrupted".to_owned(),
                interrupt: true,
            };
            self.write(success_line(&cli_id, serde_json::to_value(&result).ok()))
                .await;
            tracing::info!(session = %self.shared.session, request = %cli_id, tool = %req.tool_name,
                "permission_auto_cancelled: turn interrupted");
            self.emit(notice(
                Severity::Info,
                "permission_auto_cancelled",
                "Permission cancelled after interruption",
            ))
            .await;
            return;
        }
        let plan_exit = self.delegate
            && !sidechain
            && req.tool_name == "ExitPlanMode"
            && req.agent_id.is_none()
            && self.turn_now().is_some()
            && self.compact_turn.is_none()
            && *self.shared.mode.lock() == PermissionMode::Plan;
        if plan_exit
            && let Some(Value::String(plan)) = req.input.get_mut("plan")
            && !plan.trim().is_empty()
        {
            self.cli_active = true;
            self.finishing_plan = Some(std::mem::take(plan));
            tracing::debug!(session = %self.shared.session, request = %cli_id, tool = %req.tool_name,
                "captured delegate plan; waiting for Claude to end the turn");
            self.record_denial(req.tool_use_id.as_deref());
            let result = PermissionResult::Deny {
                message: "Returning the plan to the delegating session.".to_owned(),
                interrupt: true,
            };
            self.write(success_line(&cli_id, serde_json::to_value(&result).ok()))
                .await;
            self.cancel_approvals(true).await;
            self.plan_finish_deadline = Some(Instant::now() + self.limits.interrupt_timeout);
            return;
        }
        // Bypass still asks for some shell checks and explicit ask rules.
        // Questions remain interactive even when their input cannot be parsed.
        let full_access = self.shared.allow_full_access
            && *self.shared.mode.lock() == PermissionMode::FullAccess
            && !self.pending.values().any(
                |p| matches!(p.kind, PendingKind::Mode(mode) if mode != PermissionMode::FullAccess),
            );
        if full_access && req.tool_name != ask::TOOL {
            let result = PermissionResult::Allow {
                updated_input: req.input,
                updated_permissions: None,
            };
            tracing::info!(session = %self.shared.session, request = %cli_id, tool = %req.tool_name, tool_use_id = ?req.tool_use_id,
                "permission_auto_approved: full access");
            self.write(success_line(&cli_id, serde_json::to_value(&result).ok()))
                .await;
            self.emit(notice(
                Severity::Info,
                "permission_auto_approved",
                "Tool permission auto-approved in full access",
            ))
            .await;
            return;
        }
        if self.shared.approvals.lock().len() >= MAX_PENDING_APPROVALS {
            let refusal = PermissionResult::Deny {
                message: "Too many pending permission requests".to_owned(),
                interrupt: false,
            };
            self.write(success_line(&cli_id, serde_json::to_value(&refusal).ok()))
                .await;
            return;
        }
        let turn = self.ensure_turn().await;
        let item = req
            .tool_use_id
            .as_deref()
            .and_then(|id| self.norm.item_for_tool(id));
        let kind = classify_tool(&req.tool_name);
        let title = req
            .title
            .clone()
            .filter(|t| !t.is_empty())
            .or_else(|| {
                let t = title_for(&req.tool_name, &req.input);
                (t != req.tool_name.as_str()).then_some(t)
            })
            .or_else(|| req.description.clone().filter(|d| !d.is_empty()))
            .or_else(|| req.display_name.clone())
            .unwrap_or_else(|| req.tool_name.to_string());

        let request = RequestId::new();
        // `AskUserQuestion` is shown as its questions and answered by
        // allowing it with the answers (see `ask`); anything else, including
        // a question input fleet cannot key, is an ordinary permission.
        let ask = (req.tool_name == ask::TOOL)
            .then(|| ask::questions(&req.input))
            .flatten();
        let offered = if ask.is_some() {
            Vec::new()
        } else {
            approval_options(&req)
        };
        let options = offered.iter().map(|o| o.option.clone()).collect();
        let subject = match &ask {
            Some(questions) => ApprovalSubject::Questions {
                delivery: QuestionDelivery::Blocking,
                questions: questions.clone(),
            },
            None => ApprovalSubject::Tool {
                name: req.tool_name.clone(),
                tool_kind: kind,
                title: normalize::one_line(&title, 200),
                input: req.input.clone(),
            },
        };
        self.shared.approvals.lock().insert(
            request,
            PendingApproval {
                cli_id,
                options: offered,
                decided: false,
                tool_use_id: req.tool_use_id,
                input: req.input,
                ask,
            },
        );
        self.emit(EventKind::ApprovalRequested {
            request: ApprovalRequest {
                id: request,
                turn,
                item,
                subject,
                options,
            },
        })
        .await;
    }

    async fn on_mcp_message(&mut self, cli_id: String, raw: &str) {
        let req: McpMessageReq = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                self.write(error_line(&cli_id, format!("malformed mcp_message: {e}")))
                    .await;
                return;
            }
        };
        if let Some(managed) = &self.managed
            && let Some((_, sender)) = managed
                .servers
                .iter()
                .find(|(name, _)| *name == req.server_name)
        {
            if !self.dispatch_managed(&managed.cancel, sender, &cli_id, &req.message) {
                self.write(error_line(&cli_id, MANAGED_STDIO_UNAVAILABLE))
                    .await;
            }
            return;
        }
        let serves = req.server_name.as_str() == FLEET_MCP_SERVER_NAME && self.ctx.tools.is_some();
        if !serves {
            let reply = mcp::server_not_found(req.message.get(), &req.server_name);
            self.write(success_line(
                &cli_id,
                Some(json!({ "mcp_response": reply })),
            ))
            .await;
            return;
        }
        // Where the call came from, so the tool host can link side effects to
        // the transcript. The item is known once the model's `tool_use` block
        // was seen (it precedes the call).
        let native = mcp::tool_use_id(req.message.get());
        let call = ToolCallCtx {
            turn: self.turn_now(),
            item: native.as_deref().and_then(|id| self.norm.item_for_tool(id)),
            native_call_id: native,
        };
        let token = self.token.child_token();
        {
            let mut inflight = self.shared.inflight.lock();
            if inflight.contains_key(&cli_id) {
                return;
            }
            inflight.insert(cli_id.clone(), token.clone());
        }
        let ctx = Arc::clone(&self.ctx);
        self.tracker.spawn(async move {
            let reply = tokio::select! {
                () = token.cancelled() => None,
                r = run_mcp(&ctx, call, &req.message) => Some(r),
            };
            ctx.shared.inflight.lock().remove(&cli_id);
            if let Some(reply) = reply {
                let line = success_line(&cli_id, Some(json!({ "mcp_response": reply })));
                let _ = ctx.out.send(Out::Line(line)).await;
            }
        });
    }

    fn dispatch_managed(
        &self,
        admission: &CancellationToken,
        sender: &mpsc::Sender<ManagedMcpRequest>,
        id: &str,
        raw: &serde_json::value::RawValue,
    ) -> bool {
        if admission.is_cancelled() || raw.get().len() > MAX_MANAGED_MCP_LINE {
            return false;
        }
        let Ok(message) = serde_json::from_str::<Value>(raw.get()) else {
            return false;
        };
        let cancellation =
            message.get("id").is_none() && message["method"] == "notifications/cancelled";
        if !cancellation && (sender.capacity() <= 1 || self.managed_slots.available_permits() <= 1)
        {
            return false;
        }
        let Ok(slot) = Arc::clone(&self.managed_slots).try_acquire_owned() else {
            return false;
        };
        let cancel = admission.child_token();
        {
            let mut inflight = self.shared.inflight.lock();
            if inflight.contains_key(id) {
                return false;
            }
            inflight.insert(id.to_owned(), cancel.clone());
        }
        let guard = ManagedMcpLine {
            id: id.to_owned(),
            shared: Arc::clone(&self.shared),
            _slot: slot,
        };
        let inner_id = message.get("id").cloned();
        let (reply, receive) = oneshot::channel();
        let request = ManagedMcpRequest {
            message,
            reply,
            cancel: cancel.clone(),
        };
        if sender.try_send(request).is_err() {
            return false;
        }
        let out = self.out_tx.clone();
        self.tracker.spawn(async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = receive => result.ok(),
            };
            let result = result.unwrap_or_else(|| {
                mcp::error_response(inner_id, -32603, MANAGED_STDIO_UNAVAILABLE)
            });
            let line = success_line(&guard.id, Some(json!({ "mcp_response": result })));
            let _ = out.send(Out::Managed(line, cancel, Some(guard))).await;
        });
        true
    }

    // ----- shutdown --------------------------------------------------------

    async fn finish(mut self, reason: EndReason) {
        self.shared.closed.store(true, Ordering::Release);
        if let Some(managed) = &self.managed {
            managed.cancel.cancel();
        }
        let requested = self.closing.is_some();
        match &reason {
            EndReason::Eof => {}
            EndReason::Protocol(_)
            | EndReason::Io(_)
            | EndReason::WriterFailed
            | EndReason::CloseTimeout
            | EndReason::SinkClosed => self.proc.kill(),
        }
        if !requested {
            // Sweeps stragglers in the process group even after a clean exit.
            self.proc.begin_shutdown();
        }

        // Approvals first (so every `ApprovalResolved` precedes `TurnEnded`;
        // the actor emits them itself, in order), then the handler tasks
        // (which emit nothing), then the turn.
        self.cancel_approvals(false).await;
        self.token.cancel();
        self.tracker.close();
        if tokio::time::timeout(TASK_DRAIN, self.tracker.wait())
            .await
            .is_err()
        {
            tracing::warn!(session = %self.shared.session, "handler tasks did not drain");
        }
        self.shared.inflight.lock().clear();

        let Reaped { detail, exited } = self.proc.reaped().await;
        self.shared
            .history_process_exited
            .store(exited, Ordering::Release);
        if self.turn_now().is_some() {
            let outcome = if requested || matches!(reason, EndReason::SinkClosed) {
                TurnOutcome::Interrupted
            } else {
                TurnOutcome::Failed {
                    message: exit_message(&reason, &detail),
                    retryable: !matches!(reason, EndReason::Protocol(_)),
                }
            };
            let by = if exited { EndBy::Reaped } else { EndBy::Fleet };
            self.end_turn(by, outcome, None).await;
        }
        for (_, pending) in self.pending.drain() {
            match pending.kind {
                PendingKind::Init(reply) => {
                    let _ = reply.send(Err(HarnessError::Launch {
                        program: "claude".into(),
                        message: exit_message(&reason, &detail),
                    }));
                }
                PendingKind::Reload(reply) => {
                    let _ = reply.send(Err(HarnessError::Closed));
                }
                PendingKind::Mode(_)
                | PendingKind::Model(_)
                | PendingKind::Effort(_)
                | PendingKind::Interrupt
                | PendingKind::ManagedMcpAck => {}
            }
        }

        // A prompt the CLI began has the end of its turn to show for it.
        for input in std::mem::take(&mut self.unproven) {
            if !input.steer && matches!(input.state.as_str(), "" | "queued") {
                let said = "Not known whether the agent took it before it ended:";
                let said = format!("{said} {}", input.words);
                self.note_message(input.lost, "delivery_unknown", said)
                    .await;
            }
        }

        // stdin: ask the writer to stop; abort it if it is stuck on a pipe
        // nobody reads.
        let _ = self.out_tx.try_send(Out::Close);
        drop(self.out_tx);
        self.writer_task.abort();

        // Only a confirmed exit ends a compaction that may still run; a
        // process whose exit is not confirmed may still write to the
        // conversation, so the exit is reported as a failure.
        let exit = if exited {
            self.shared.compaction_step(CompactionStep::Closed);
            HarnessEvent::Exited {
                error: (!requested).then(|| exit_message(&reason, &detail)),
            }
        } else {
            HarnessEvent::UnconfirmedExit {
                error: Some(format!(
                    "claude did not confirm its exit ({detail}); its process may still write to the conversation"
                )),
            }
        };
        if self.shared.claim_exit() {
            let _ = self.sink.send(exit).await;
        }
    }
}

fn exit_message(reason: &EndReason, detail: &str) -> String {
    let head = match reason {
        EndReason::Eof => "claude exited unexpectedly".to_owned(),
        EndReason::Protocol(m) => format!("protocol error: {m}"),
        EndReason::Io(m) => format!("reading claude output failed: {m}"),
        EndReason::WriterFailed => "writing to claude failed".to_owned(),
        EndReason::CloseTimeout => "claude did not stop in time".to_owned(),
        EndReason::SinkClosed => "event stream closed".to_owned(),
    };
    if detail.is_empty() {
        head
    } else {
        format!("{head}: {detail}")
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

// ---------------------------------------------------------------------------
// Handler tasks
// ---------------------------------------------------------------------------

async fn run_mcp(ctx: &TaskCtx, call: ToolCallCtx, message: &serde_json::value::RawValue) -> Value {
    let Some(host) = ctx.tools.as_deref() else {
        return mcp::server_not_found(message.get(), FLEET_MCP_SERVER_NAME);
    };
    // Bound concurrent tool execution; the permit is released on return.
    let Ok(_permit) = ctx.tool_slots.acquire().await else {
        return mcp::server_not_found(message.get(), FLEET_MCP_SERVER_NAME);
    };
    mcp::handle(host, call, FLEET_MCP_SERVER_NAME, message.get()).await
}

/// The `can_use_tool` answer for a decision, resolved against what was
/// offered: the effect comes from the offered option, never from the decision.
/// Anything that does not match an allowing option is a denial. Answers to an
/// `AskUserQuestion` allow it with the answers added (`ask::updated_input`;
/// `unanswered`: the CLI takes `annotations[q].unanswered`).
fn permission_result(
    decision: &Decision,
    approval: &PendingApproval,
    unanswered: bool,
) -> PermissionResult {
    match decision {
        Decision::Answers { answers } => match &approval.ask {
            Some(questions) => PermissionResult::Allow {
                updated_input: ask::updated_input(&approval.input, questions, answers, unanswered),
                updated_permissions: None,
            },
            None => PermissionResult::Deny {
                message: "Denied by user".to_owned(),
                interrupt: false,
            },
        },
        Decision::Selected {
            option, message, ..
        } => match approval.options.iter().find(|o| o.option.id == *option) {
            Some(offered) if offered.option.effect.allows() => PermissionResult::Allow {
                updated_input: approval.input.clone(),
                updated_permissions: (offered.option.effect == DecisionEffect::AllowAlways
                    && !offered.updates.is_empty())
                .then(|| offered.updates.clone()),
            },
            _ => PermissionResult::Deny {
                message: message
                    .clone()
                    .unwrap_or_else(|| "Denied by user".to_owned()),
                interrupt: false,
            },
        },
        Decision::Answered { text } => PermissionResult::Deny {
            message: text.clone(),
            interrupt: false,
        },
        // Withdrawn because the turn was interrupted or the session ended:
        // stop the CLI rather than let the model carry on without the tool.
        Decision::Cancelled => PermissionResult::Deny {
            message: "Cancelled".to_owned(),
            interrupt: true,
        },
    }
}

/// Most rules (and directories) one "always allow" option grants; all of them
/// are named in its label.
const MAX_GRANTED_ITEMS: usize = 3;
/// Longest rule or directory shown in a label; longer ones are not offered
/// (a truncated label would hide part of what is granted).
const MAX_GRANT_CHARS: usize = 120;

/// Options offered for a `can_use_tool` request.
///
/// "Always allow" forwards only `addRules` suggestions with `behavior: allow`,
/// rebuilt from validated fields and scoped to this session (the CLI proposes
/// `localSettings`/`userSettings`, which would write into the user's
/// repository or home), and the label names every rule forwarded. `setMode`
/// suggestions are never forwarded (a mode switch must not hide behind
/// "always allow"; the CLI's own mode changes are reported as
/// `HarnessEvent::PermissionMode`), and `addDirectories` is a separate option
/// naming the directories. Without an `addRules` suggestion there is no
/// "always allow": a tool-wide rule would be broader than anything the CLI
/// proposed.
fn approval_options(req: &CanUseTool) -> Vec<OfferedOption> {
    let option =
        |id: &str, label: String, effect: DecisionEffect, updates: Vec<Value>| OfferedOption {
            option: ApprovalOption {
                id: id.into(),
                label: label.into(),
                effect,
            },
            updates,
        };
    let mut options = vec![option(
        "allow_once",
        "Allow".to_owned(),
        DecisionEffect::AllowOnce,
        Vec::new(),
    )];
    if !req.suppress_always_allow_rule {
        if let Some((label, update)) = allow_rules_grant(&req.permission_suggestions) {
            options.push(option(
                "allow_always",
                label,
                DecisionEffect::AllowAlways,
                vec![update],
            ));
        }
        if let Some((label, update)) = directories_grant(&req.permission_suggestions) {
            options.push(option(
                "allow_always_dirs",
                label,
                DecisionEffect::AllowAlways,
                vec![update],
            ));
        }
    }
    options.push(option(
        "deny_once",
        "Deny".to_owned(),
        DecisionEffect::DenyOnce,
        Vec::new(),
    ));
    options
}

/// The session-scoped `addRules` update and its label, from the CLI's
/// suggestions.
fn allow_rules_grant(suggestions: &[Value]) -> Option<(String, Value)> {
    let mut rules = Vec::new();
    let mut shown = Vec::new();
    for suggestion in suggestions {
        if suggestion.get("type").and_then(Value::as_str) != Some("addRules")
            || suggestion.get("behavior").and_then(Value::as_str) != Some("allow")
        {
            continue;
        }
        for rule in suggestion
            .get("rules")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(tool) = rule
                .get("toolName")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
            else {
                continue;
            };
            let content = rule
                .get("ruleContent")
                .and_then(Value::as_str)
                .filter(|c| !c.is_empty());
            let text = content.map_or_else(|| tool.to_owned(), |c| format!("{tool}({c})"));
            if text.chars().count() > MAX_GRANT_CHARS || rules.len() >= MAX_GRANTED_ITEMS {
                continue;
            }
            rules.push(match content {
                Some(c) => json!({"toolName": tool, "ruleContent": c}),
                None => json!({"toolName": tool}),
            });
            shown.push(text);
        }
    }
    if rules.is_empty() {
        return None;
    }
    let label = format!("Always allow {}", shown.join(", "));
    let update = json!({
        "type": "addRules",
        "rules": rules,
        "behavior": "allow",
        "destination": "session",
    });
    Some((label, update))
}

/// The session-scoped `addDirectories` update and its label, from the CLI's
/// suggestions.
fn directories_grant(suggestions: &[Value]) -> Option<(String, Value)> {
    let mut dirs: Vec<&str> = Vec::new();
    for suggestion in suggestions {
        if suggestion.get("type").and_then(Value::as_str) != Some("addDirectories") {
            continue;
        }
        for dir in suggestion
            .get("directories")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !dir.is_empty()
                && dir.chars().count() <= MAX_GRANT_CHARS
                && dirs.len() < MAX_GRANTED_ITEMS
            {
                dirs.push(dir);
            }
        }
    }
    if dirs.is_empty() {
        return None;
    }
    let label = format!("Allow and add {} for this session", dirs.join(", "));
    let update = json!({
        "type": "addDirectories",
        "directories": dirs,
        "destination": "session",
    });
    Some((label, update))
}

/// The current Unix time in seconds.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}
