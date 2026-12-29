//! The channel adapters use to report progress to the daemon.
//!
//! Separate durable and coalesced lanes, so one slow consumer cannot wedge a multiplexed reader for
//! long and memory stays bounded:
//!
//! - **Durable** events (state, items, approvals, turn ends) go through a
//!   bounded queue. [`EventSink::emit`] waits when it is full, which stops the
//!   adapter reading the child's stdout and pauses the child on a full pipe —
//!   backpressure reaches the agent instead of growing memory. The daemon's
//!   session actor drains this queue without blocking on anything slow, so in
//!   practice the wait is short even when one process hosts many sessions.
//! - **Deltas** ([`EventKind::ItemDelta`]) never wait: they are merged per
//!   `(item, stream)` into a pending slot, bounded in bytes, and dropped (and
//!   counted) past the cap. Deltas are lossy by contract; the final
//!   `ItemUpserted` carries the full content and supersedes pending deltas of
//!   that item.
//! - **Approval display** upserts never reserve a durable slot and coalesce by
//!   item. A raw upsert of the same item supersedes any pending display update.
//!
//! Ordering: a delta is never delivered before a durable event that was
//! emitted before it, so a consumer always sees an item's creation before its
//! first delta.
//!
//! The sink also enforces the tool-output preview cap
//! ([`MAX_TOOL_OUTPUT_PREVIEW`]) so oversized outputs cannot bloat the
//! journal, the store, or subscribers.

use std::collections::{BTreeMap, HashMap};
use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Poll;

use fleet_core::background::BackgroundTask;
use fleet_core::commands::CommandReport;
use fleet_core::event::{Delta, Item, ItemBody, Notice, Severity, ToolStatus, TurnOutcome, Usage};
use fleet_core::model::NativeRef;
use fleet_core::session_credential::cut_end;
use fleet_core::{Capabilities, EventKind, ItemId, TurnId};
use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc};

use crate::HarnessError;

/// How an adapter obtained a model report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelReportOrigin {
    /// The one snapshot from open, also available through the handle.
    Open,
    /// A successful live choice, recorded by the daemon through its return value.
    Choice,
    /// Any other model observation.
    Observed,
}

/// Shared position of one approval-projected tool item. Raw upserts
/// refresh the position; retained live snapshots share it without pinning
/// the daemon's general item-order cache.
#[derive(Debug, Clone)]
pub struct ApprovalItemOrder(Arc<AtomicU64>);

impl Default for ApprovalItemOrder {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(Self::UNASSIGNED)))
    }
}

impl ApprovalItemOrder {
    const UNASSIGNED: u64 = u64::MAX;

    pub fn remember(&self, order: u64) {
        self.0.store(order, Ordering::Relaxed);
    }

    #[must_use]
    pub fn get(&self) -> Option<u64> {
        let order = self.0.load(Ordering::Relaxed);
        (order != Self::UNASSIGNED).then_some(order)
    }
}

impl PartialEq for ApprovalItemOrder {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// A live-only tool update and its optional daemon-assigned position.
#[derive(Debug, Clone, PartialEq)]
pub struct ApprovalDisplayUpdate {
    pub item: Item,
    pub order: Option<ApprovalItemOrder>,
}

impl From<Item> for ApprovalDisplayUpdate {
    fn from(item: Item) -> Self {
        Self { item, order: None }
    }
}

/// Something an adapter reports about its session.
#[derive(Debug, Clone, PartialEq)]
pub enum HarnessEvent {
    /// A normalized event (the daemon assigns `seq`/`at`).
    Event(EventKind),
    /// Exact provider closure of a turn the adapter already ended locally.
    HistoryTurnClosed(TurnId),
    /// The provider echoed a broker steer in its addressed turn.
    SteerEcho {
        turn: TurnId,
        steer: fleet_core::RequestId,
    },
    /// A raw tool upsert with a projected status or a retained position.
    ToolWithApprovalDisplay {
        /// The raw tool call, used for routing.
        item: Item,
        /// The status to publish in the transcript.
        display: ToolStatus,
        /// Position shared with any later live-only updates of this item.
        order: Option<ApprovalItemOrder>,
    },
    /// A transcript-only tool upsert, not a raw tool update.
    ToolApprovalDisplay(ApprovalDisplayUpdate),
    /// A transcript end that does not confirm that the provider turn stopped.
    LocalTurnEnd {
        turn: TurnId,
        outcome: TurnOutcome,
        usage: Option<Usage>,
    },
    /// The resume handle changed (e.g. provider session id assigned).
    NativeRef(NativeRef),
    /// Capabilities learned after opening (e.g. from an ACP `initialize` or
    /// Claude `initialize` response). Replaces the driver's static estimate.
    Capabilities(Capabilities),
    /// The harness changed its own permission mode (e.g. Claude `ExitPlanMode`,
    /// an ACP `current_mode_update`).
    PermissionMode(fleet_core::model::PermissionMode),
    /// The skills and commands the harness offers, as it knows them now (the
    /// full list, not a delta; build it with [`CommandReport::new`]). Send it
    /// when the list is first learned and whenever it changes: Claude's
    /// `initialize` answer and `commands_changed`, Codex's `skills/list`, an
    /// ACP `available_commands_update`. It is not a transcript event and is
    /// never persisted; the daemon lays the session's plugin selection over it
    /// and pushes it to clients that asked.
    Commands(CommandReport),
    /// The live background work (shell jobs, native subagents, workflows), as
    /// the harness knows it now: the full set, replacing the last one, empty
    /// when nothing runs. Send it when the set changes (not when it is merely
    /// repeated). The daemon keeps it on the session row for clients; while it
    /// is not empty the session must not be parked.
    BackgroundWork {
        /// The live tasks, ambient housekeeping left out, at most
        /// [`MAX_BACKGROUND_TASKS`](fleet_core::background::MAX_BACKGROUND_TASKS)
        /// (the daemon bounds it again).
        tasks: Vec<BackgroundTask>,
        /// The harness dropped tasks past that cap: more work runs than
        /// `tasks` lists. A forced handoff is then refused, since its park
        /// would stop work nobody was shown.
        truncated: bool,
    },
    /// A harness that answers permission requests itself
    /// (`HarnessSession::answers_automatically`) withdrew its automatic
    /// authority for this connection (a downgrade, a mode report below full
    /// access, an unmapped mode, a mode switch that failed). Sent once. The
    /// daemon then treats full access as deferred to a restart.
    AutomaticWithdrawn {
        /// It happened while the session opened: a restart would meet the
        /// same cause, so the daemon does not restart for it by itself.
        at_open: bool,
    },
    /// A model fault started (`standing`) or ended. While it stands the
    /// harness refuses every prompt, because the agent does not run the model
    /// the session names, and only a person's explicit choice
    /// ([`HarnessSession::choose_settings`](crate::HarnessSession::choose_settings))
    /// can end it. The daemon then shows `running` (the model the agent runs,
    /// if known, and `running_effort`) on the session row.
    ModelFault {
        /// Identifies reports that also have a synchronous delivery path.
        origin: ModelReportOrigin,
        /// The model edit revision at which the harness made the observation.
        revision: u64,
        /// The fault stands (`false`: it ended).
        standing: bool,
        /// The model the agent runs.
        running: Option<compact_str::CompactString>,
        /// The reasoning effort the agent runs.
        running_effort: Option<compact_str::CompactString>,
        /// Why the fault stands (`standing` only).
        reason: Option<String>,
    },
    /// What became of an input the daemon sent with an echo id
    /// (`TurnInput::meta`), sent only on the harness protocol's own proof:
    /// it took exactly that input (`item`: its own user item for it), or
    /// said it did not (`None`: refused, cancelled before delivery, or an
    /// error answer with no output before it). Order, queueing or timing are
    /// never proof. Only a proven, taken input enters fleet's send record,
    /// the user side a harness handoff replays.
    InputSettled {
        /// The echo id the daemon gave the input.
        echo: fleet_core::ItemId,
        /// The harness's user item for it, when taken.
        item: Option<fleet_core::ItemId>,
    },
    /// The input ended without proof of whether the provider took it: also an
    /// ACP error after output, because no ACP output names its prompt.
    InputDeliveryUnknown {
        echo: fleet_core::ItemId,
        /// The provider answered with cancellation, rather than the transport closing.
        cancelled: bool,
    },
    /// Provider HTTP status for a retryable turn failure.
    RetryHint { status: u16 },
    /// The Codex provider reports that the model is at capacity for the turn.
    CapacityHint { turn: TurnId },
    /// The adapter ended with confirmation that its provider turn cannot continue.
    Exited {
        /// `None` for a requested close, otherwise the failure cause.
        error: Option<String>,
    },
    /// The adapter ended without confirming that its provider turn cannot continue.
    UnconfirmedExit {
        /// A failure reported by the adapter, if any.
        error: Option<String>,
    },
}

/// Default per-session durable queue capacity.
pub const DEFAULT_SINK_CAPACITY: usize = 1024;

/// Default cap on pending (undelivered) delta bytes per session.
pub const DEFAULT_DELTA_BYTES: usize = 1 << 20;

const MAX_APPROVAL_DISPLAYS: usize = 4096;

/// Tool output longer than this is truncated in the item preview.
pub const MAX_TOOL_OUTPUT_PREVIEW: usize = 16 * 1024;

/// Sending half handed to a harness session. Cheap to clone.
///
/// The queue carries `Box<HarnessEvent>`, not the event: tokio's channel
/// allocates its slots in blocks of 32 and keeps a spare, and a
/// `HarnessEvent` is 232 bytes, so a queue of events cost every session
/// 7.5 KiB at creation and 15 KiB once it had streamed (a block is a fixed
/// 32 slots whatever the capacity); a queue of boxes costs 288 bytes a block
/// and one 232-byte allocation per durable event, which the actor frees as it
/// takes the event out.
#[derive(Debug, Clone)]
pub struct EventSink {
    tx: mpsc::Sender<Box<HarnessEvent>>,
    shared: Arc<Shared>,
    fork_native: Option<ForkNativeRecorder>,
    fork_discard: Option<ForkNativeRecorder>,
}

type RecordNative = dyn Fn(NativeRef) -> Pin<Box<dyn Future<Output = Result<(), HarnessError>> + Send>>
    + Send
    + Sync;

#[derive(Clone)]
struct ForkNativeRecorder(Arc<RecordNative>);

impl std::fmt::Debug for ForkNativeRecorder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ForkNativeRecorder")
            .finish_non_exhaustive()
    }
}

/// Enqueue synchronization for a handle that must not keep the stream open.
#[derive(Debug, Clone)]
pub struct TurnEnqueueFence(Arc<Shared>);

impl TurnEnqueueFence {
    /// Runs a synchronous enqueue only when no unmatched start is outstanding.
    pub fn commit<R>(
        &self,
        turn: TurnId,
        enqueue: impl FnOnce() -> Result<R, crate::HarnessError>,
    ) -> Result<R, crate::HarnessError> {
        self.0.enqueue_turn(turn, enqueue)
    }
}

/// An adapter's check for a model setting request that has not settled.
#[derive(Clone)]
pub struct ModelChoiceFence(Arc<dyn Fn() -> bool + Send + Sync>);

impl ModelChoiceFence {
    /// Creates a check that stays true until a reply or confirmed process exit.
    pub fn new(check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }

    /// Whether the request still owns its attempt.
    #[must_use]
    pub fn unsettled(&self) -> bool {
        (self.0)()
    }
}

impl std::fmt::Debug for ModelChoiceFence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ModelChoiceFence")
            .finish_non_exhaustive()
    }
}

/// Receiving half held by the daemon's session actor.
#[derive(Debug)]
pub struct EventStream {
    rx: mpsc::Receiver<Box<HarnessEvent>>,
    shared: Arc<Shared>,
    /// Durable events received so far.
    received: u64,
    /// Coalesced deltas taken from the slot but not yet returned.
    ready: std::collections::VecDeque<(ItemId, Delta)>,
}

#[derive(Debug)]
struct Shared {
    /// Durable events successfully queued.
    sent: AtomicU64,
    deltas: Mutex<DeltaSlots>,
    approval_displays: Mutex<BTreeMap<(bool, ItemId), ApprovalDisplayUpdate>>,
    notify: Notify,
    delta_cap: usize,
    dropped_bytes: AtomicU64,
    /// `PermissionMode` reports handed to the sink: moved before the report
    /// is queued (see [`EventStream::mode_reports`]).
    mode_reports: Arc<AtomicU64>,
    model_revision: AtomicU64,
    open_model_choice_fence: OnceLock<ModelChoiceFence>,
    turn_enqueue: OnceLock<Mutex<TurnEnqueue>>,
    /// Serializes a conditional commit with stream drop and the coalesced
    /// gap advisory with polling the durable queue.
    stream: Mutex<StreamState>,
}

#[derive(Debug)]
struct StreamState {
    open: bool,
    /// The last event of an ended stream (see [`EventSink::end`]).
    end: Option<Box<HarnessEvent>>,
    transcript_gap_after: Option<NonZeroU64>,
}

impl StreamState {
    fn take_gap(&mut self, received: u64) -> bool {
        if self
            .transcript_gap_after
            .is_some_and(|after| after.get() - 1 <= received)
        {
            self.transcript_gap_after = None;
            return true;
        }
        false
    }
}

#[derive(Debug, Default)]
struct TurnEnqueue {
    local: Option<TurnId>,
    observed: Vec<TurnId>,
}

#[derive(Debug, Default)]
struct DeltaSlots {
    pending: HashMap<(ItemId, StreamKind), Pending>,
    next_order: u64,
    bytes: usize,
}

#[derive(Debug)]
struct Pending {
    /// Durable events that must be delivered before this delta.
    after: u64,
    order: u64,
    delta: Delta,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StreamKind {
    Text,
    ToolOutput,
}

fn stream_of(delta: &Delta) -> (StreamKind, usize) {
    match delta {
        Delta::Text { text } => (StreamKind::Text, text.len()),
        Delta::ToolOutput { text } => (StreamKind::ToolOutput, text.len()),
    }
}

/// Creates a sink/stream pair with the default delta byte cap.
#[must_use]
pub fn channel(capacity: usize) -> (EventSink, EventStream) {
    channel_with_delta_cap(capacity, DEFAULT_DELTA_BYTES)
}

/// Creates a sink/stream pair with an explicit pending-delta byte cap.
#[must_use]
pub fn channel_with_delta_cap(capacity: usize, delta_cap: usize) -> (EventSink, EventStream) {
    let (tx, rx) = mpsc::channel(capacity);
    let shared = Arc::new(Shared {
        sent: AtomicU64::new(0),
        deltas: Mutex::new(DeltaSlots::default()),
        approval_displays: Mutex::default(),
        notify: Notify::new(),
        delta_cap,
        dropped_bytes: AtomicU64::new(0),
        mode_reports: Arc::default(),
        model_revision: AtomicU64::new(0),
        open_model_choice_fence: OnceLock::new(),
        turn_enqueue: OnceLock::new(),
        stream: Mutex::new(StreamState {
            open: true,
            end: None,
            transcript_gap_after: None,
        }),
    });
    (
        EventSink {
            tx,
            shared: Arc::clone(&shared),
            fork_native: None,
            fork_discard: None,
        },
        EventStream {
            rx,
            shared,
            received: 0,
            ready: std::collections::VecDeque::new(),
        },
    )
}

impl Drop for EventStream {
    fn drop(&mut self) {
        // Waits for a running `EventSink::while_open` commit; refuses later
        // ones. The queue itself closes when `rx` drops, after this.
        self.shared.stream.lock().open = false;
    }
}

/// The receiving side was dropped: the daemon no longer wants this session's
/// events and the adapter should wind down.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("event sink closed")]
pub struct SinkClosed;

impl Shared {
    fn enqueue_turn<R>(
        &self,
        turn: TurnId,
        commit: impl FnOnce() -> Result<R, crate::HarnessError>,
    ) -> Result<R, crate::HarnessError> {
        let Some(fence) = self.turn_enqueue.get() else {
            return commit();
        };
        let mut fence = fence.lock();
        if !fence.observed.is_empty() {
            return Err(crate::HarnessError::Busy);
        }
        let result = commit()?;
        fence.local = Some(turn);
        Ok(result)
    }
}

impl EventSink {
    /// Shares the enqueue fence without cloning the event sender.
    pub fn turn_enqueue_fence(&self) -> TurnEnqueueFence {
        TurnEnqueueFence(Arc::clone(&self.shared))
    }

    /// Serializes the actual adapter enqueue with provider start observations.
    /// The callback must not wait, emit an event or enqueue on error.
    pub fn enqueue_turn<R>(
        &self,
        turn: TurnId,
        commit: impl FnOnce() -> Result<R, crate::HarnessError>,
    ) -> Result<R, crate::HarnessError> {
        self.shared.enqueue_turn(turn, commit)
    }

    fn observe_turn_start(&self, event: &HarnessEvent) {
        if let HarnessEvent::Event(EventKind::TurnStarted { turn, .. }) = event
            && let Some(fence) = self.shared.turn_enqueue.get()
        {
            let mut fence = fence.lock();
            if fence.local != Some(*turn) && !fence.observed.contains(turn) {
                fence.observed.push(*turn);
            }
        }
    }

    /// Sets the durable recorder for a provisional fork child.
    pub fn set_fork_native_recorder<Fut>(
        &mut self,
        record: impl Fn(NativeRef) -> Fut + Send + Sync + 'static,
    ) where
        Fut: Future<Output = Result<(), HarnessError>> + Send + 'static,
    {
        self.fork_native = Some(ForkNativeRecorder(Arc::new(move |native| {
            Box::pin(record(native))
        })));
    }

    /// Records a child id as soon as the adapter learns it. Call before any
    /// further open work, and discard the child if the recorder refuses it.
    pub async fn record_fork_native(&self, native: NativeRef) -> Result<(), HarnessError> {
        if let Some(record) = &self.fork_native {
            (record.0)(native).await?;
        }
        Ok(())
    }

    /// Registers the durable confirmation for an unpublished child's discard.
    pub fn set_fork_discard_recorder<Fut>(
        &mut self,
        record: impl Fn(NativeRef) -> Fut + Send + Sync + 'static,
    ) where
        Fut: Future<Output = Result<(), HarnessError>> + Send + 'static,
    {
        self.fork_discard = Some(ForkNativeRecorder(Arc::new(move |native| {
            Box::pin(record(native))
        })));
    }

    /// Records that native discard or dedicated process reap was confirmed.
    pub async fn confirm_fork_discard(&self, native: NativeRef) -> Result<(), HarnessError> {
        if let Some(record) = &self.fork_discard {
            (record.0)(native).await?;
        }
        Ok(())
    }

    /// Makes a setting request observable if the caller stops waiting for open.
    pub fn watch_open_model_choice(&self, fence: ModelChoiceFence) {
        let _ = self.shared.open_model_choice_fence.set(fence);
    }

    /// The live row's model edit revision. Capture this when making an
    /// observation, not when a queued report is sent.
    #[must_use]
    pub fn model_revision(&self) -> u64 {
        self.shared.model_revision.load(Ordering::Acquire)
    }

    /// Emits a normalized event. Durable events wait for capacity; deltas
    /// are coalesced and never wait.
    pub async fn emit(&self, kind: EventKind) -> Result<(), SinkClosed> {
        self.send(HarnessEvent::Event(kind)).await
    }

    /// Reports a turn outcome and whether it is local to the transcript.
    pub async fn emit_turn_end(
        &self,
        turn: TurnId,
        outcome: TurnOutcome,
        usage: Option<Usage>,
        local: bool,
    ) -> Result<(), SinkClosed> {
        if local {
            self.send(HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            })
            .await
        } else {
            self.emit(EventKind::TurnEnded {
                turn,
                outcome,
                usage,
            })
            .await
        }
    }

    /// Emits any harness event (see [`EventSink::emit`]).
    pub async fn send(&self, event: HarnessEvent) -> Result<(), SinkClosed> {
        self.note_mode_report(&event);
        self.observe_turn_start(&event);
        let Some(event) = self.prepare(event) else {
            return if self.tx.is_closed() {
                Err(SinkClosed)
            } else {
                Ok(())
            };
        };
        self.tx
            .send(Box::new(event))
            .await
            .map_err(|_| SinkClosed)?;
        self.shared.sent.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Emits a durable event taken from caller-owned state only after a slot is
    /// available. Cancelling the wait leaves that state untouched. Send deltas
    /// with [`Self::emit`] so they do not wait for a durable slot.
    pub async fn send_durable_with(
        &self,
        take: impl FnOnce() -> Option<HarnessEvent>,
    ) -> Result<(), SinkClosed> {
        let permit = self.tx.reserve().await.map_err(|_| SinkClosed)?;
        if let Some(event) = take().and_then(|event| self.prepare(event)) {
            self.observe_turn_start(&event);
            permit.send(Box::new(event));
            self.shared.sent.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    /// Emits without waiting; for contexts that cannot await (drop paths).
    /// Returns false when the durable queue is full or closed.
    pub fn try_send(&self, event: HarnessEvent) -> bool {
        let mode = self.note_mode_report(&event);
        let Some(event) = self.prepare(event) else {
            return !self.tx.is_closed();
        };
        if let Ok(permit) = self.tx.try_reserve() {
            self.observe_turn_start(&event);
            permit.send(Box::new(event));
            self.shared.sent.fetch_add(1, Ordering::Release);
            true
        } else {
            if mode {
                // Not queued, so not a report the daemon will ever handle.
                self.shared.mode_reports.fetch_sub(1, Ordering::SeqCst);
            }
            false
        }
    }

    /// Moves the authority epoch for a mode report before it is queued, so
    /// an automatic allow committed from now on is refused.
    fn note_mode_report(&self, event: &HarnessEvent) -> bool {
        let mode = matches!(event, HarnessEvent::PermissionMode(_));
        if mode {
            self.shared.mode_reports.fetch_add(1, Ordering::SeqCst);
        }
        mode
    }

    /// Whether the daemon side is gone.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed() || !self.shared.stream.lock().open
    }

    /// Runs `commit` only while the daemon side still receives events, with
    /// the close held off meanwhile: dropping the [`EventStream`] waits for a
    /// running `commit`, and every `commit` after the drop is refused
    /// (`None`). For a write the daemon must be there to see, such as an
    /// automatic permission allow. `commit` must not wait on anything.
    pub fn while_open<R>(&self, commit: impl FnOnce() -> R) -> Option<R> {
        let stream = self.shared.stream.lock();
        (stream.open && !self.tx.is_closed()).then(commit)
    }

    /// Coalesces a Codex transcript advisory behind the events already queued,
    /// without reserving a durable slot.
    pub fn record_codex_transcript_gap(&self) {
        self.shared
            .stream
            .lock()
            .transcript_gap_after
            .get_or_insert(
                NonZeroU64::new(self.shared.sent.load(Ordering::Acquire).saturating_add(1))
                    .unwrap_or(NonZeroU64::MIN),
            );
        self.shared.notify.notify_one();
    }

    /// Ends the stream behind the events already queued: the reader gets
    /// `last`, then `None`, also while a handle still keeps a sink. It takes
    /// no slot, so it never waits. A stream has one end: later calls do nothing.
    pub fn end(&self, last: Option<HarnessEvent>) {
        let mut stream = self.shared.stream.lock();
        if std::mem::replace(&mut stream.open, false) {
            stream.end = last.map(Box::new);
        }
        drop(stream);
        self.shared.notify.notify_one();
    }

    /// Waits until the daemon no longer receives events, even if no send is pending.
    pub async fn closed(&self) {
        self.tx.closed().await;
    }

    /// How many durable events wait for the daemon side to take them.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    /// Coalesces a display-only update for an item already emitted on the
    /// durable lane. Final statuses can displace previews in the same bounded
    /// live mailbox. None of these updates take a durable slot.
    pub fn project_tool_approval(&self, update: impl Into<ApprovalDisplayUpdate>) {
        if self.tx.is_closed() {
            return;
        }
        let mut update = update.into();
        let item = &mut update.item;
        cap_tool_output(item);
        let mut pending = self.shared.approval_displays.lock();
        let is_preview =
            !matches!(&item.body, ItemBody::ToolCall(call) if call.status.is_terminal());
        let key = (is_preview, item.id);
        if is_preview {
            if pending.contains_key(&(false, item.id)) {
                return;
            }
        } else {
            pending.remove(&(true, item.id));
        }
        let mut dropped_final = false;
        if pending.len() == MAX_APPROVAL_DISPLAYS && !pending.contains_key(&key) {
            if is_preview {
                return;
            }
            if let Some(preview) = pending.last_entry().filter(|entry| entry.key().0) {
                preview.remove();
            } else {
                pending.pop_first();
                dropped_final = true;
            }
        }
        pending.insert(key, update);
        drop(pending);
        self.shared.notify.notify_one();
        if dropped_final {
            tracing::warn!("live approval display reached its final update limit");
        }
    }

    /// Delta bytes dropped because the pending cap was exceeded.
    #[must_use]
    pub fn dropped_delta_bytes(&self) -> u64 {
        self.shared.dropped_bytes.load(Ordering::Relaxed)
    }

    /// Routes deltas into the coalescing slot (returns `None`) and applies
    /// caps/supersession to durable events (returns the event to queue).
    fn prepare(&self, event: HarnessEvent) -> Option<HarnessEvent> {
        match event {
            HarnessEvent::Event(EventKind::ItemDelta { item, delta }) => {
                self.push_delta(item, delta);
                None
            }
            HarnessEvent::Event(EventKind::ItemUpserted { mut item }) => {
                cap_tool_output(&mut item);
                self.supersede(item.id);
                if matches!(item.body, ItemBody::ToolCall(_)) {
                    self.supersede_approval_display(item.id);
                }
                Some(HarnessEvent::Event(EventKind::ItemUpserted { item }))
            }
            HarnessEvent::ToolWithApprovalDisplay {
                mut item,
                display,
                order,
            } => {
                cap_tool_output(&mut item);
                self.supersede(item.id);
                self.supersede_approval_display(item.id);
                Some(HarnessEvent::ToolWithApprovalDisplay {
                    item,
                    display,
                    order,
                })
            }
            other => Some(other),
        }
    }

    fn supersede_approval_display(&self, id: ItemId) {
        let mut pending = self.shared.approval_displays.lock();
        if pending.remove(&(false, id)).is_none() {
            pending.remove(&(true, id));
        }
    }

    fn push_delta(&self, item: ItemId, delta: Delta) {
        if self.tx.is_closed() {
            return;
        }
        let (kind, len) = stream_of(&delta);
        let shared = &*self.shared;
        let mut slots = shared.deltas.lock();
        if slots.bytes + len > shared.delta_cap {
            drop(slots);
            shared
                .dropped_bytes
                .fetch_add(len as u64, Ordering::Relaxed);
            return;
        }
        let after = shared.sent.load(Ordering::Acquire);
        let was_empty = slots.pending.is_empty();
        slots.bytes += len;
        let order = slots.next_order;
        if let Some(pending) = slots.pending.get_mut(&(item, kind)) {
            // Same stream: concatenation always succeeds.
            if let Err(unmerged) = pending.delta.try_merge(delta) {
                pending.delta = unmerged;
            }
            pending.after = after;
        } else {
            slots.next_order += 1;
            slots.pending.insert(
                (item, kind),
                Pending {
                    after,
                    order,
                    delta,
                },
            );
        }
        drop(slots);
        if was_empty {
            shared.notify.notify_one();
        }
    }

    fn supersede(&self, item: ItemId) {
        let mut slots = self.shared.deltas.lock();
        if slots.pending.is_empty() {
            return;
        }
        for kind in [StreamKind::Text, StreamKind::ToolOutput] {
            if let Some(p) = slots.pending.remove(&(item, kind)) {
                slots.bytes -= stream_of(&p.delta).1;
            }
        }
    }
}

/// Truncates oversized tool output previews in place (on a char boundary).
fn cap_tool_output(item: &mut Item) {
    if let ItemBody::ToolCall(call) = &mut item.body
        && let Some(output) = &mut call.output
        && output.len() > MAX_TOOL_OUTPUT_PREVIEW
    {
        let total = output.len();
        let cut = cut_end(output, MAX_TOOL_OUTPUT_PREVIEW);
        output.truncate(cut);
        let _ = std::fmt::Write::write_fmt(
            output,
            format_args!("\n… [truncated {} bytes]", total - cut),
        );
    }
}

impl EventStream {
    /// Enables the enqueue fence before the adapter opens.
    pub fn fence_turn_enqueues(&self) {
        self.shared.turn_enqueue.get_or_init(Mutex::default);
    }

    /// Releases exactly the observed start the daemon has reconciled.
    pub fn resolve_observed_start(&self, turn: TurnId) {
        if let Some(fence) = self.shared.turn_enqueue.get() {
            let mut fence = fence.lock();
            if let Some(index) = fence.observed.iter().position(|observed| *observed == turn) {
                fence.observed.swap_remove(index);
                if fence.observed.is_empty() {
                    fence.observed = Vec::new();
                }
            }
        }
    }

    /// The adapter's settlement check, if it entered the guarded open path.
    #[must_use]
    pub fn open_model_choice_fence(&self) -> Option<&ModelChoiceFence> {
        self.shared.open_model_choice_fence.get()
    }

    /// Advances the revision when the daemon accepts a model or effort edit.
    pub fn advance_model_revision(&mut self) {
        self.shared.model_revision.fetch_add(1, Ordering::Release);
    }

    /// Whether a model report still describes the row's current edit.
    #[must_use]
    pub fn current_model_revision(&self, revision: u64) -> bool {
        self.shared.model_revision.load(Ordering::Acquire) == revision
    }

    /// The count of `PermissionMode` reports handed to the sink, moved before
    /// each is queued: an authority epoch (`AuthorityEpoch::at(counter,
    /// handled)`) is current while every report sent has been handled.
    #[must_use]
    pub fn mode_reports(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.shared.mode_reports)
    }

    /// Next event, or `None` once every sink clone is dropped and nothing is
    /// pending. Durable events come first; coalesced deltas are returned as
    /// `Event(ItemDelta)` once every durable event emitted before them has
    /// been returned.
    pub async fn recv(&mut self) -> Option<HarnessEvent> {
        loop {
            // Read before the queue: all that was sent before the end is then in it.
            let open = self.shared.stream.lock().open;
            match self.try_recv_durable() {
                Ok(event) => return Some(event),
                Err(mpsc::error::TryRecvError::Empty) if open => {}
                Err(_) => {
                    return self
                        .next_delta(true)
                        .map(delta_event)
                        .or_else(|| self.next_approval_display(true))
                        .or_else(|| self.take_end());
                }
            }
            if let Some(d) = self.next_delta(false) {
                return Some(delta_event(d));
            }
            if let Some(display) = self.next_approval_display(false) {
                return Some(display);
            }
            tokio::select! {
                biased;
                event = Self::recv_durable(&mut self.rx, &mut self.received, &self.shared) => {
                    if let Some(event) = event {
                        return Some(event);
                    }
                }
                () = self.shared.notify.notified() => {}
            }
        }
    }

    /// Receives up to `limit` immediately available events into `out`
    /// without waiting; returns how many were added. Lets the actor batch.
    pub fn drain_into(&mut self, out: &mut Vec<HarnessEvent>, limit: usize) -> usize {
        for count in 0..limit {
            let Some(event) = self.try_recv() else {
                return count;
            };
            out.push(event);
        }
        limit
    }

    /// Receives one immediately available event without waiting. A tool display
    /// stays in its mailbox: behind an exit in the same batch it would be lost.
    #[must_use]
    pub fn try_recv(&mut self) -> Option<HarnessEvent> {
        // As in `recv`: the end counts only when nothing is left before it.
        let open = self.shared.stream.lock().open;
        self.try_recv_durable()
            .ok()
            .or_else(|| self.next_delta(false).map(delta_event))
            .or_else(|| if open { None } else { self.take_end() })
    }

    fn take_end(&self) -> Option<HarnessEvent> {
        self.shared.stream.lock().end.take().map(|event| *event)
    }

    fn try_recv_durable(&mut self) -> Result<HarnessEvent, mpsc::error::TryRecvError> {
        let mut state = self.shared.stream.lock();
        if state.take_gap(self.received) {
            return Ok(transcript_gap_event());
        }
        let event = self.rx.try_recv()?;
        self.received += 1;
        Ok(*event)
    }

    async fn recv_durable(
        rx: &mut mpsc::Receiver<Box<HarnessEvent>>,
        received: &mut u64,
        shared: &Shared,
    ) -> Option<HarnessEvent> {
        poll_fn(|context| {
            let mut state = shared.stream.lock();
            if state.take_gap(*received) {
                return Poll::Ready(Some(transcript_gap_event()));
            }
            let event = std::task::ready!(rx.poll_recv(context));
            Poll::Ready(event.map(|event| {
                *received += 1;
                *event
            }))
        })
        .await
    }

    fn next_approval_display(&self, force: bool) -> Option<HarnessEvent> {
        let mut pending = self.shared.approval_displays.lock();
        if !force && self.received < self.shared.sent.load(Ordering::Acquire) {
            return None;
        }
        pending
            .pop_first()
            .map(|(_, item)| HarnessEvent::ToolApprovalDisplay(item))
    }

    /// Takes any remaining projections after the last durable event, before
    /// the consumer closes the session and its transcript.
    pub fn take_tool_approval_displays(
        &mut self,
    ) -> impl Iterator<Item = ApprovalDisplayUpdate> + use<> {
        std::mem::take(&mut *self.shared.approval_displays.lock()).into_values()
    }

    /// Pops one ready delta, refilling from the slot when every delta in it
    /// is ordered after durable events already received (or `force`).
    fn next_delta(&mut self, force: bool) -> Option<(ItemId, Delta)> {
        if let Some(d) = self.ready.pop_front() {
            return Some(d);
        }
        let mut slots = self.shared.deltas.lock();
        if slots.pending.is_empty() {
            return None;
        }
        let max_after = slots.pending.values().map(|p| p.after).max().unwrap_or(0);
        if !force && max_after > self.received {
            // A durable event emitted before one of these deltas is still in
            // the queue; deliver it first.
            return None;
        }
        let mut batch: Vec<((ItemId, StreamKind), Pending)> = slots.pending.drain().collect();
        slots.bytes = 0;
        drop(slots);
        batch.sort_unstable_by_key(|(_, p)| p.order);
        self.ready
            .extend(batch.into_iter().map(|((item, _), p)| (item, p.delta)));
        self.ready.pop_front()
    }
}

fn transcript_gap_event() -> HarnessEvent {
    HarnessEvent::Event(EventKind::Notice {
        notice: Notice {
            severity: Severity::Warning,
            code: crate::compaction::CODEX_TRANSCRIPT_GAP.into(),
            message: "Codex transcript evidence was lost; some earlier items may be missing."
                .into(),
            limit: None,
            compaction: None,
        },
    })
}

fn delta_event((item, delta): (ItemId, Delta)) -> HarnessEvent {
    HarnessEvent::Event(EventKind::ItemDelta { item, delta })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::event::{Role, ToolCall, ToolKind, ToolStatus};

    fn text(item: ItemId, s: &str) -> EventKind {
        EventKind::ItemDelta {
            item,
            delta: Delta::Text { text: s.into() },
        }
    }

    fn upsert(item: ItemId) -> EventKind {
        EventKind::ItemUpserted {
            item: Item {
                id: item,
                turn: None,
                native_id: None,
                parent: None,
                body: ItemBody::Message {
                    role: Role::Assistant,
                    content: vec![],
                },
                order: None,
                created_at: None,
                source: None,
                hosted_message_id: None,
            },
        }
    }

    #[tokio::test]
    async fn deltas_coalesce_and_follow_preceding_durable_events() {
        let (sink, mut stream) = channel(8);
        let item = ItemId::new();
        sink.emit(upsert(item)).await.unwrap();
        sink.emit(text(item, "a")).await.unwrap();
        sink.emit(text(item, "b")).await.unwrap();
        assert_eq!(stream.recv().await, Some(HarnessEvent::Event(upsert(item))));
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::Event(text(item, "ab")))
        );
    }

    #[tokio::test]
    async fn upsert_supersedes_pending_deltas() {
        let (sink, mut stream) = channel(8);
        let item = ItemId::new();
        sink.emit(text(item, "stale")).await.unwrap();
        sink.emit(upsert(item)).await.unwrap();
        assert_eq!(stream.recv().await, Some(HarnessEvent::Event(upsert(item))));
        drop(sink);
        assert_eq!(stream.recv().await, None);
    }

    fn approval_tool(status: ToolStatus) -> Item {
        Item {
            created_at: None,
            source: None,
            id: ItemId::new(),
            turn: None,
            native_id: None,
            parent: None,
            body: ItemBody::ToolCall(ToolCall {
                name: "synthetic-tool".into(),
                kind: ToolKind::Other,
                title: "Synthetic tool".into(),
                input: serde_json::Value::Null,
                status,
                output: None,
                output_blob: None,
            }),
            order: None,
            hosted_message_id: None,
        }
    }

    #[tokio::test]
    async fn approval_display_does_not_take_a_durable_slot_and_new_raw_upserts_win() {
        let (sink, mut stream) = channel(1);
        let item = approval_tool(ToolStatus::Running);
        let marker = HarnessEvent::Event(upsert(ItemId::new()));
        assert!(sink.try_send(marker.clone()));
        sink.project_tool_approval(item.clone());
        assert_eq!(sink.queued(), 1);
        assert_eq!(stream.recv().await, Some(marker));
        let mut completed = item;
        if let ItemBody::ToolCall(call) = &mut completed.body {
            call.status = ToolStatus::Completed;
        }
        let done = HarnessEvent::Event(EventKind::ItemUpserted { item: completed });
        assert!(sink.try_send(done.clone()));
        drop(sink);
        assert_eq!(stream.recv().await, Some(done));
        assert_eq!(stream.recv().await, None);
    }

    #[tokio::test]
    async fn approval_display_with_full_mailbox_releases_ready_raw_slots_first() {
        for batch in [false, true] {
            let (sink, mut stream) = channel(1);
            let marker = HarnessEvent::Event(upsert(ItemId::new()));
            for _ in 0..MAX_APPROVAL_DISPLAYS {
                sink.project_tool_approval(approval_tool(ToolStatus::Failed));
            }
            assert!(sink.try_send(marker.clone()));
            let mut waiting = std::pin::pin!(sink.send_durable_with(|| Some(marker.clone())));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());

            let first = if batch {
                let mut events = Vec::new();
                assert_eq!(stream.drain_into(&mut events, 1), 1);
                events.pop()
            } else {
                stream.recv().await
            };
            assert_eq!(first, Some(marker.clone()), "batch={batch}");
            assert!(matches!(
                waiting.as_mut().poll(&mut cx),
                std::task::Poll::Ready(Ok(()))
            ));
            assert_eq!(stream.recv().await, Some(marker.clone()));
            assert!(matches!(
                stream.recv().await,
                Some(HarnessEvent::ToolApprovalDisplay(_))
            ));
        }
    }

    #[tokio::test]
    async fn approval_final_displaces_a_preview_in_full_live_mailbox() {
        let (sink, mut stream) = channel(1);
        for _ in 0..MAX_APPROVAL_DISPLAYS {
            sink.project_tool_approval(approval_tool(ToolStatus::Running));
        }
        let final_item = approval_tool(ToolStatus::Failed);
        sink.project_tool_approval(final_item.clone());
        let mut preview = final_item.clone();
        if let ItemBody::ToolCall(call) = &mut preview.body {
            call.status = ToolStatus::Running;
        }
        sink.project_tool_approval(preview);
        let pending: Vec<_> = stream.take_tool_approval_displays().collect();
        assert_eq!(pending.len(), MAX_APPROVAL_DISPLAYS);
        assert!(pending.contains(&final_item.into()));
    }

    #[tokio::test]
    async fn deltas_never_block_and_respect_byte_cap() {
        let (sink, mut stream) = channel_with_delta_cap(1, 8);
        let item = ItemId::new();
        for _ in 0..100 {
            sink.emit(text(item, "xx")).await.unwrap();
        }
        assert_eq!(sink.dropped_delta_bytes(), 200 - 8);
        assert_eq!(
            stream.recv().await,
            Some(HarnessEvent::Event(text(item, "xxxxxxxx")))
        );
    }

    #[tokio::test]
    async fn oversized_tool_output_is_truncated() {
        let (sink, mut stream) = channel(8);
        let call = ToolCall {
            name: "Bash".into(),
            kind: ToolKind::Execute,
            title: "x".into(),
            input: serde_json::Value::Null,
            status: ToolStatus::Completed,
            output: Some("é".repeat(MAX_TOOL_OUTPUT_PREVIEW)),
            output_blob: None,
        };
        let item = Item {
            id: ItemId::new(),
            turn: None,
            native_id: None,
            parent: None,
            body: ItemBody::ToolCall(call),
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        sink.emit(EventKind::ItemUpserted { item }).await.unwrap();
        let Some(HarnessEvent::Event(EventKind::ItemUpserted { item })) = stream.recv().await
        else {
            panic!("expected upsert");
        };
        let ItemBody::ToolCall(call) = item.body else {
            panic!("expected tool call")
        };
        let out = call.output.unwrap();
        assert!(out.len() < MAX_TOOL_OUTPUT_PREVIEW + 64);
        assert!(out.ends_with(&format!("[truncated {MAX_TOOL_OUTPUT_PREVIEW} bytes]")));
    }

    #[tokio::test]
    async fn drain_into_batches_durable_then_deltas() {
        let (sink, mut stream) = channel(8);
        let (a, b) = (ItemId::new(), ItemId::new());
        sink.emit(upsert(a)).await.unwrap();
        sink.emit(text(a, "1")).await.unwrap();
        sink.emit(text(b, "2")).await.unwrap();
        let mut out = Vec::new();
        assert_eq!(stream.drain_into(&mut out, 10), 3);
        assert_eq!(out[1], HarnessEvent::Event(text(a, "1")));
        assert_eq!(out[2], HarnessEvent::Event(text(b, "2")));
    }

    /// The end takes no slot, comes behind all that was sent, and is the only one,
    /// for each way to read. Only `recv` gives a waiting tool display too.
    #[tokio::test]
    async fn the_end_of_a_full_stream_comes_last_and_once() {
        let exited = |error: Option<&str>| HarnessEvent::Exited {
            error: error.map(Into::into),
        };
        for way in ["recv", "try_recv", "drain_into"] {
            let (sink, mut stream) = channel(1);
            let item = ItemId::new();
            sink.emit(upsert(item)).await.unwrap();
            sink.emit(text(item, "a")).await.unwrap();
            sink.project_tool_approval(approval_tool(ToolStatus::Running));
            sink.end(Some(exited(None)));
            sink.end(Some(exited(Some("again"))));
            let mut seen = Vec::new();
            match way {
                "recv" => {
                    while let Some(event) = stream.recv().await {
                        seen.push(event);
                    }
                }
                "try_recv" => {
                    while let Some(event) = stream.try_recv() {
                        seen.push(event);
                    }
                }
                _ => {
                    stream.drain_into(&mut seen, 10);
                }
            }
            if way == "recv" {
                let display = seen.remove(2);
                assert!(matches!(display, HarnessEvent::ToolApprovalDisplay(_)));
            }
            let sent = [upsert(item), text(item, "a")].map(HarnessEvent::Event);
            assert_eq!(seen.pop(), Some(exited(None)), "{way}");
            assert_eq!(seen, sent, "{way}");
            let left = stream.take_tool_approval_displays().count();
            assert_eq!(left, usize::from(way != "recv"), "{way}");
            assert_eq!(stream.recv().await, None, "{way}");
        }
    }

    /// An event and the end arrive after `try_recv` looked at the queue: the end
    /// never comes first. The held lock stops the read behind that look.
    #[test]
    fn the_end_never_overtakes_an_event() {
        let exited = |error: Option<&str>| HarnessEvent::Exited {
            error: error.map(Into::into),
        };
        let (sink, mut stream) = channel(1);
        let deltas = sink.shared.deltas.lock();
        let reader = std::thread::spawn(move || [(); 3].map(|()| stream.try_recv()));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(sink.try_send(exited(Some("before"))));
        sink.end(Some(exited(None)));
        drop(deltas);
        let seen: Vec<_> = reader.join().unwrap().into_iter().flatten().collect();
        assert_eq!(seen, [exited(Some("before")), exited(None)]);
    }

    /// A commit under `while_open` and the stream's close never overlap: the
    /// close waits for a running commit, and no commit runs after it (an
    /// automatic permission allow is never written once the daemon stopped
    /// receiving).
    #[test]
    fn a_commit_holds_off_the_close_and_none_runs_after_it() {
        use std::sync::atomic::AtomicBool;
        let (sink, stream) = channel(4);
        let (entered, wait_entered) = std::sync::mpsc::channel();
        let (release, wait_release) = std::sync::mpsc::channel::<()>();
        let committer = std::thread::spawn({
            let sink = sink.clone();
            move || {
                sink.while_open(|| {
                    entered.send(()).unwrap();
                    wait_release.recv().unwrap();
                    "written"
                })
            }
        });
        wait_entered.recv().unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let dropper = std::thread::spawn({
            let dropped = Arc::clone(&dropped);
            move || {
                drop(stream);
                dropped.store(true, Ordering::SeqCst);
            }
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !dropped.load(Ordering::SeqCst),
            "the close waits for the commit"
        );
        release.send(()).unwrap();
        assert_eq!(committer.join().unwrap(), Some("written"));
        dropper.join().unwrap();
        assert_eq!(sink.while_open(|| ()), None);
        assert!(sink.is_closed());
    }
}
