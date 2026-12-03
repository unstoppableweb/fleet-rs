//! Durable, account-bound Canopy telemetry ingest.

mod batch;
mod mapping;

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use fleet_canopy::CanopyError;
use fleet_core::{Timestamp, canopy::CanopyAccountState};
use fleet_oauth::Secret;
use fleet_store::canopy_outbox::{CanopyOutboxRow, MAX_ROWS_PER_ORIGIN};
use fleet_store::{Store, StoreError, WriteCmd};
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{CanopyService, Inner};
use crate::sessions::{EndedTurn, IngestTap};

const CAPACITY: usize = 1_024;
const MAX_PENDING_GENERATIONS: usize = 16;
const MAX_PENDING_CLOSES: usize = 1_024;
const RETRY_LADDER: [u64; 5] = [60, 120, 240, 480, 900];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_WAKE_WINDOW_SECONDS: u64 = 30 * 24 * 60 * 60;

const RETIRE_ACTIVE: u8 = 0;
const RETIRE_DISCARD: u8 = 1;
const RETIRE_REPLAY: u8 = 2;

pub(super) struct Ingest {
    state: Mutex<Gate>,
    changes: watch::Sender<Option<Arc<Generation>>>,
    sent: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
    /// Worker passes that ended by scheduling the outbox's next retry.
    #[cfg(feature = "test-support")]
    outbox_sleeps: AtomicU64,
}

struct Gate {
    tap: Option<IngestTap>,
    active: Option<Arc<Generation>>,
    // A bounded lifecycle queue preserves generations even if watch updates coalesce.
    pending: VecDeque<Arc<Generation>>,
    retired: Vec<watch::Receiver<bool>>,
}

struct Generation {
    account_epoch: u64,
    account_id: String,
    key: Secret,
    cancel: CancellationToken,
    retirement: std::sync::atomic::AtomicU8,
    stopped: watch::Sender<bool>,
    receiver: tokio::sync::Mutex<mpsc::Receiver<EndedTurn>>,
}

/// Process-local ingest counters, counted in turns.
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestCounters {
    /// Turns accepted by Canopy and removed from the outbox.
    pub sent: u64,
    /// Turns discarded by bounded queues, invalidation, or a full outbox.
    pub dropped: u64,
    /// Turns permanently refused or abandoned.
    pub failed: u64,
}

impl Ingest {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(Gate {
                tap: None,
                active: None,
                pending: VecDeque::new(),
                retired: Vec::new(),
            }),
            changes: watch::channel(None).0,
            sent: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            #[cfg(feature = "test-support")]
            outbox_sleeps: AtomicU64::new(0),
        }
    }

    pub(super) fn attach(&self, tap: IngestTap) {
        let mut state = self.state.lock();
        if let Some(old) = state.tap.replace(tap) {
            old.install(None);
        }
        self.disable(&mut state, false);
    }

    fn disable(&self, state: &mut Gate, shutdown: bool) {
        if let Some(active) = state.active.take() {
            // Before the cancel: the task reads this as soon as it wakes.
            active.retirement.store(
                if shutdown {
                    RETIRE_REPLAY
                } else {
                    RETIRE_DISCARD
                },
                Ordering::Release,
            );
            active.cancel.cancel();
            state.retired.push(active.stopped.subscribe());
            if let Some(tap) = &state.tap {
                tap.install(None);
            }
            self.changes.send_replace(None);
        }
    }

    /// Closes the tap if `generation` is still the open one; afterwards no turn
    /// can reach its channel (the tap's write lock waits for in-flight records).
    fn close_gate(&self, generation: &Arc<Generation>) {
        let mut state = self.state.lock();
        if state
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, generation))
        {
            self.disable(&mut state, true);
        }
    }

    pub(super) fn sync(&self, inner: &Inner, shutdown: bool) {
        let Some((account_id, signed_in)) = (match &inner.account {
            CanopyAccountState::SignedIn(account) => Some((account.account.id.as_str(), account)),
            _ => None,
        }) else {
            let mut state = self.state.lock();
            self.disable(&mut state, shutdown);
            return;
        };
        let eligible = !shutdown
            && !inner.ingest_blocked
            && !inner.ingest_clear_pending
            && !signed_in.expired
            && signed_in.telemetry.ingest == Some(true)
            && !signed_in.telemetry.ingest_prohibited();
        let mut state = self.state.lock();
        state.retired.retain(|stopped| !*stopped.borrow());
        let Some(key) = inner.key.as_ref().filter(|_| eligible) else {
            self.disable(&mut state, shutdown);
            return;
        };
        if state.active.as_ref().is_some_and(|active| {
            active.account_epoch == inner.generation
                && active.account_id == account_id
                && active.key == *key
        }) {
            return;
        }
        self.disable(&mut state, shutdown);
        if state.tap.is_none() {
            return;
        }
        let (sender, receiver) = mpsc::channel(CAPACITY);
        let (stopped, _) = watch::channel(false);
        let active = Arc::new(Generation {
            account_epoch: inner.generation,
            account_id: account_id.to_owned(),
            key: key.clone(),
            cancel: CancellationToken::new(),
            retirement: std::sync::atomic::AtomicU8::new(RETIRE_ACTIVE),
            stopped,
            receiver: tokio::sync::Mutex::new(receiver),
        });
        if state.pending.len() >= MAX_PENDING_GENERATIONS
            && let Some(retired) = state.pending.pop_front()
        {
            self.discard_queued(&retired);
        }
        state.pending.push_back(Arc::clone(&active));
        if let Some(tap) = &state.tap {
            tap.install(Some(sender));
        }
        self.changes.send_replace(Some(Arc::clone(&active)));
        state.active = Some(active);
    }

    pub(super) async fn wait_disabled(&self) {
        let mut retired = {
            let mut state = self.state.lock();
            std::mem::take(&mut state.retired)
        };
        for stopped in &mut retired {
            while !*stopped.borrow_and_update() {
                if stopped.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    pub(super) fn counters(&self) -> IngestCounters {
        let state = self.state.lock();
        IngestCounters {
            sent: self.sent.load(Ordering::Relaxed),
            dropped: self
                .dropped
                .load(Ordering::Relaxed)
                .saturating_add(state.tap.as_ref().map_or(0, IngestTap::dropped)),
            failed: self.failed.load(Ordering::Relaxed),
        }
    }

    fn current(&self, generation: &Arc<Generation>) -> bool {
        !generation.cancel.is_cancelled()
            && self
                .state
                .lock()
                .active
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(active, generation))
    }

    fn next_pending(&self) -> Option<Arc<Generation>> {
        let mut state = self.state.lock();
        let generation = state.pending.pop_front()?;
        Some(generation)
    }

    fn discard_queued(&self, generation: &Generation) {
        generation.cancel.cancel();
        generation
            .retirement
            .store(RETIRE_DISCARD, Ordering::Release);
        let mut dropped = 0_u64;
        if let Ok(mut receiver) = generation.receiver.try_lock() {
            while let Ok(turn) = receiver.try_recv() {
                if turn.provider.is_some() {
                    dropped = dropped.saturating_add(1);
                }
            }
        }
        self.dropped.fetch_add(dropped, Ordering::Relaxed);
        generation.stopped.send_replace(true);
    }

    pub(super) fn start(owner: &Arc<CanopyService>) {
        let mut changes = owner.ingest.changes.subscribe();
        let weak = Arc::downgrade(owner);
        let shutdown = owner.shutdown.clone();
        owner.tasks.spawn(async move {
            let mut delivery = DeliveryState::default();
            loop {
                let _ = changes.borrow_and_update();
                let Some(owner) = weak.upgrade() else {
                    return;
                };
                if shutdown.is_cancelled() {
                    let inner = owner.inner.lock();
                    owner.ingest.sync(&inner, true);
                }
                let active = owner.ingest.next_pending();
                drop(owner);
                if let Some(active) = active {
                    if active.retirement.load(Ordering::Acquire) == RETIRE_DISCARD {
                        discard_generation(&weak, active).await;
                    } else {
                        run_generation(&weak, &shutdown, active, &mut delivery).await;
                    }
                    continue;
                }
                if shutdown.is_cancelled() {
                    return;
                }
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => {},
                    result = changes.changed() => if result.is_err() { return; },
                }
            }
        });
    }
}

impl CanopyService {
    /// Connects the shared session tap to the signed-in ingest policy.
    pub fn attach_ingest_tap(&self, tap: IngestTap) {
        let inner = self.inner.lock();
        self.ingest.attach(tap);
        self.ingest.sync(&inner, self.shutdown.is_cancelled());
    }

    /// Ingest counters since this daemon started, counted in turns.
    pub fn ingest_counters(&self) -> IngestCounters {
        self.ingest.counters()
    }

    /// How many worker passes have ended by scheduling the outbox's next
    /// retry. A test that waits for this knows the worker has read the
    /// schedule and reads the outbox again only once something wakes it.
    #[cfg(feature = "test-support")]
    pub fn ingest_outbox_sleeps(&self) -> u64 {
        self.ingest.outbox_sleeps.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct DeliveryState {
    account: Option<String>,
    offline_streak: u32,
    global_streak: u32,
    global_pause: Option<Instant>,
    global_pause_unrepresentable: bool,
    // The schema persists consecutive 5xx rejections only. Other HTTP
    // deferrals stay process-local so they never contribute to the 5xx limit;
    // after restart they safely begin again at the first ladder interval.
    other_deferrals: HashMap<[u8; 16], u32>,
}

type CloseFuture = Pin<Box<dyn Future<Output = (u64, Result<CanopyOutboxRow, ()>)> + Send>>;
type PostResult = Result<Result<(), CanopyError>, tokio::time::error::Elapsed>;
type PostFuture = Pin<Box<dyn Future<Output = (CanopyOutboxRow, Option<PostResult>)> + Send>>;

async fn run_generation(
    weak: &Weak<CanopyService>,
    shutdown: &CancellationToken,
    active: Arc<Generation>,
    delivery: &mut DeliveryState,
) {
    if delivery.account.as_deref() != Some(&active.account_id) {
        *delivery = DeliveryState::default();
        delivery.account = Some(active.account_id.clone());
    }
    let Some(owner) = weak.upgrade() else {
        active.stopped.send_replace(true);
        return;
    };
    let mut clear_ready = false;
    loop {
        let cleared = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            () = active.cancel.cancelled() => break,
            result = owner.store.write(WriteCmd::ClearCanopyOutbox {
                origin: owner.origin.key().to_owned(),
                keep_account: Some(active.account_id.clone()),
            }) => result,
        };
        if cleared.is_ok() {
            let flushed = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = active.cancel.cancelled() => break,
                result = owner.store.flush() => result,
            };
            if flushed.is_ok() {
                clear_ready = true;
                break;
            }
            tracing::warn!("Canopy ingest outbox barrier failed at generation start");
        } else {
            tracing::warn!("Canopy ingest could not clear rows for other accounts");
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            () = active.cancel.cancelled() => break,
            () = tokio::time::sleep(Duration::from_secs(60)) => {},
        }
    }

    let mut receiver = active.receiver.lock().await;
    let mut batches = batch::Batcher::default();
    let mut pending_closes = VecDeque::<Vec<EndedTurn>>::new();
    let mut close_future: Option<CloseFuture> = None;
    let mut closing_turns = 0_u64;
    let mut post_future: Option<PostFuture> = None;
    let mut store_wake = None;
    let mut flush_required = false;
    let mut drain_requested = true;

    if clear_ready {
        'delivery: loop {
            if close_future.is_none()
                && let Some(turns) = pending_closes.pop_front()
            {
                closing_turns = turn_count(&turns);
                close_future = Some(prepare_batch(
                    owner.store.clone(),
                    owner.origin.key().to_owned(),
                    active.account_id.clone(),
                    turns,
                ));
            }

            let now = Instant::now();
            if !delivery.global_pause_unrepresentable
                && delivery.global_pause.is_some_and(|until| until <= now)
            {
                delivery.global_pause = None;
                drain_requested = true;
            }
            if post_future.is_none() && drain_requested {
                if flush_required {
                    let flushed = tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break,
                        () = active.cancel.cancelled() => break,
                        result = owner.store.flush() => result,
                    };
                    flush_required = false;
                    if flushed.is_err() {
                        tracing::warn!("Canopy ingest outbox barrier failed");
                        schedule_global_pause(delivery, Duration::from_secs(60));
                        store_wake = None;
                    }
                }
                if !delivery.global_pause_unrepresentable
                    && delivery
                        .global_pause
                        .is_none_or(|until| until <= Instant::now())
                {
                    let queried_at = Timestamp::now();
                    let origin = owner.origin.key().to_owned();
                    let account = active.account_id.clone();
                    let due = tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break,
                        () = active.cancel.cancelled() => break,
                        result = owner.store.read(move |conn| {
                            fleet_store::canopy_outbox::next_due(conn, &origin, &account, queried_at)
                        }) => result,
                    };
                    match due {
                        Ok(Some(row)) => {
                            store_wake = None;
                            drain_requested = false;
                            let invalid_scope = row.origin != owner.origin.key()
                                || row.account != active.account_id;
                            if invalid_scope {
                                if owner
                                    .store
                                    .write(WriteCmd::DeleteCanopyOutbox { id: row.id })
                                    .await
                                    .is_ok()
                                {
                                    owner
                                        .ingest
                                        .failed
                                        .fetch_add(u64::from(row.turns), Ordering::Relaxed);
                                    delivery.other_deferrals.remove(&row.id);
                                }
                                flush_required = true;
                                drain_requested = true;
                            } else if owner.ingest.current(&active) {
                                post_future = Some(post_row(
                                    Arc::clone(&owner),
                                    Arc::clone(&active),
                                    row,
                                    shutdown.clone(),
                                ));
                            } else {
                                break;
                            }
                        }
                        Ok(None) => {
                            let origin = owner.origin.key().to_owned();
                            let account = active.account_id.clone();
                            let wake = tokio::select! {
                                biased;
                                () = shutdown.cancelled() => break,
                                () = active.cancel.cancelled() => break,
                                result = owner.store.read(move |conn| {
                                    fleet_store::canopy_outbox::next_wake(conn, &origin, &account)
                                }) => result,
                            };
                            store_wake = match wake {
                                Ok(Some(at)) => {
                                    #[cfg(feature = "test-support")]
                                    owner.ingest.outbox_sleeps.fetch_add(1, Ordering::Relaxed);
                                    Some(wake_instant(at))
                                }
                                Ok(None) => None,
                                Err(_) => {
                                    tracing::warn!(
                                        "Canopy ingest could not read the outbox schedule"
                                    );
                                    Some(Instant::now() + Duration::from_secs(60))
                                }
                            };
                            drain_requested = false;
                        }
                        Err(_) => {
                            tracing::warn!("Canopy ingest could not read the outbox");
                            schedule_global_pause(delivery, Duration::from_secs(60));
                            drain_requested = false;
                        }
                    }
                } else {
                    drain_requested = false;
                }
            }

            let batch_deadline = (pending_closes.len() < MAX_PENDING_CLOSES)
                .then(|| batches.next_deadline())
                .flatten();
            let pause_deadline = (!delivery.global_pause_unrepresentable)
                .then_some(delivery.global_pause)
                .flatten();
            let deadline = [batch_deadline, pause_deadline, store_wake]
                .into_iter()
                .flatten()
                .min();

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = active.cancel.cancelled() => break,
                result = async {
                    match post_future.as_mut() {
                        Some(future) => future.as_mut().await,
                        None => std::future::pending().await,
                    }
                }, if post_future.is_some() => {
                    post_future = None;
                    store_wake = None;
                    handle_post(&owner, &active, result, delivery).await;
                    flush_required = true;
                    drain_requested = true;
                }
                result = async {
                    match close_future.as_mut() {
                        Some(future) => future.as_mut().await,
                        None => std::future::pending().await,
                    }
                }, if close_future.is_some() => {
                    close_future = None;
                    if let Some((turns, row)) = close_result(result) {
                        match owner.store.try_write_nowait(WriteCmd::PutCanopyOutbox(Box::new(row))) {
                            Ok(()) => flush_required = true,
                            Err(StoreError::Full) => {
                                owner.ingest.dropped.fetch_add(turns, Ordering::Relaxed);
                            }
                            Err(_) => {
                                owner.ingest.failed.fetch_add(turns, Ordering::Relaxed);
                                tracing::warn!("Canopy ingest batch could not be queued in the outbox");
                            }
                        }
                    } else {
                        owner.ingest.failed.fetch_add(closing_turns, Ordering::Relaxed);
                        tracing::warn!("Canopy ingest batch could not be prepared");
                    }
                    closing_turns = 0;
                    drain_requested = true;
                }
                () = async {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    store_wake = None;
                    let available = MAX_PENDING_CLOSES.saturating_sub(pending_closes.len());
                    let due = batches.take_due_up_to(Instant::now(), available);
                    pending_closes.extend(due);
                    flush_required = true;
                    drain_requested = true;
                }
                turn = receiver.recv(), if pending_closes.len() < MAX_PENDING_CLOSES => {
                    let Some(turn) = turn else { break 'delivery };
                    if let Some(closed) = batches.push(turn, Instant::now()) {
                        pending_closes.push_back(closed);
                    }
                }
            }
        }
    }

    // Replay when this generation was retired for shutdown, or when the shared
    // shutdown token (cancelled first by the kernel) ended it before retirement.
    let retirement = active.retirement.load(Ordering::Acquire);
    if retirement == RETIRE_REPLAY || (shutdown.is_cancelled() && retirement != RETIRE_DISCARD) {
        // The kernel cancels the token before it shuts Canopy down, so sessions
        // still run here and the tap may still be open. Save what was captured,
        // then close the gate (it waits for an in-flight record, which may be
        // held by a caller already closing it) and save what arrived meanwhile.
        for closing_gate in [false, true] {
            if closing_gate {
                owner.ingest.close_gate(&active);
            }
            while let Ok(turn) = receiver.try_recv() {
                if let Some(closed) = batches.push(turn, Instant::now()) {
                    pending_closes.push_back(closed);
                }
            }
            pending_closes.extend(batches.drain());
            if let Some(future) = close_future.take() {
                persist_close(&owner, future.await);
            }
            while let Some(turns) = pending_closes.pop_front() {
                let future = prepare_batch(
                    owner.store.clone(),
                    owner.origin.key().to_owned(),
                    active.account_id.clone(),
                    turns,
                );
                persist_close(&owner, future.await);
            }
        }
        if owner.store.flush().await.is_err() {
            tracing::warn!("Canopy ingest shutdown outbox barrier failed");
        }
    } else {
        let mut dropped = 0_u64;
        while let Ok(turn) = receiver.try_recv() {
            if turn.provider.is_some() {
                dropped = dropped.saturating_add(1);
            }
        }
        let drained = batches.drain();
        dropped = dropped.saturating_add(turns_in(drained.iter()));
        dropped = dropped.saturating_add(turns_in(pending_closes.iter()));
        dropped = dropped.saturating_add(closing_turns);
        owner.ingest.dropped.fetch_add(dropped, Ordering::Relaxed);
    }
    active.stopped.send_replace(true);
}

async fn discard_generation(weak: &Weak<CanopyService>, generation: Arc<Generation>) {
    let mut dropped = 0_u64;
    let mut receiver = generation.receiver.lock().await;
    while let Ok(turn) = receiver.try_recv() {
        if turn.provider.is_some() {
            dropped = dropped.saturating_add(1);
        }
    }
    if let Some(owner) = weak.upgrade() {
        owner.ingest.dropped.fetch_add(dropped, Ordering::Relaxed);
    }
    generation.stopped.send_replace(true);
}

fn prepare_batch(
    store: Store,
    origin: String,
    account: String,
    turns: Vec<EndedTurn>,
) -> CloseFuture {
    Box::pin(async move {
        let count = turn_count(&turns);
        let project_id = turns.iter().find_map(|turn| turn.project);
        let project_name = if let Some(project_id) = project_id {
            match store
                .read(move |conn| fleet_store::projects::get(conn, project_id))
                .await
            {
                Ok(Some(project)) => project.name.to_string(),
                Ok(None) => String::new(),
                Err(_) => return (count, Err(())),
            }
        } else {
            String::new()
        };
        let Ok(body) = mapping::body(&turns, &project_name) else {
            return (count, Err(()));
        };
        let now = Timestamp::now();
        let row = CanopyOutboxRow {
            id: uuid::Uuid::now_v7().into_bytes(),
            origin,
            account,
            turns: u32::try_from(turns.len()).unwrap_or(u32::MAX),
            rejections: 0,
            not_before: now,
            created_at: now,
            body,
        };
        (count, Ok(row))
    })
}

fn close_result(result: (u64, Result<CanopyOutboxRow, ()>)) -> Option<(u64, CanopyOutboxRow)> {
    let (turns, row) = result;
    row.ok().map(|row| (turns, row))
}

fn persist_close(owner: &CanopyService, result: (u64, Result<CanopyOutboxRow, ()>)) {
    let (turns, row) = result;
    match row {
        Ok(row) => match owner
            .store
            .try_write_nowait(WriteCmd::PutCanopyOutbox(Box::new(row)))
        {
            Ok(()) => {}
            Err(StoreError::Full) => {
                owner.ingest.dropped.fetch_add(turns, Ordering::Relaxed);
            }
            Err(_) => {
                owner.ingest.failed.fetch_add(turns, Ordering::Relaxed);
            }
        },
        Err(()) => {
            owner
                .ingest
                .failed
                .fetch_add(turns.max(1), Ordering::Relaxed);
        }
    }
}

fn post_row(
    owner: Arc<CanopyService>,
    active: Arc<Generation>,
    row: CanopyOutboxRow,
    shutdown: CancellationToken,
) -> PostFuture {
    Box::pin(async move {
        // Recheck generation immediately before creating the POST future.
        let result = if owner.ingest.current(&active) {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => None,
                () = active.cancel.cancelled() => None,
                result = tokio::time::timeout(
                    REQUEST_TIMEOUT,
                    owner.client.post_telemetry_ingest(&active.key, Bytes::from(row.body.clone())),
                ) => Some(result),
            }
        } else {
            None
        };
        (row, result)
    })
}

async fn handle_post(
    owner: &Arc<CanopyService>,
    active: &Arc<Generation>,
    result: (CanopyOutboxRow, Option<PostResult>),
    delivery: &mut DeliveryState,
) {
    let (row, result) = result;
    let Some(result) = result else {
        return;
    };
    if !owner.ingest.current(active) || owner.shutdown.is_cancelled() {
        return;
    }
    match result {
        Ok(Ok(())) => {
            delivery.offline_streak = 0;
            delivery.global_streak = 0;
            delivery.global_pause = None;
            delivery.global_pause_unrepresentable = false;
            delivery.other_deferrals.remove(&row.id);
            if owner
                .store
                .write(WriteCmd::DeleteCanopyOutbox { id: row.id })
                .await
                .is_err()
            {
                // Canopy accepted the batch but its durable delete did not
                // stick. Keep it for the idempotent upsert retry, paced so a
                // failing writer cannot cause a hot repost loop.
                schedule_global_pause(delivery, Duration::from_secs(60));
                tracing::warn!("Canopy accepted an ingest batch but its outbox row remains");
            } else {
                // Counted once its row is gone, like `failed`: the gauge never
                // runs ahead of the outbox, and a re-sent row counts once.
                owner
                    .ingest
                    .sent
                    .fetch_add(u64::from(row.turns), Ordering::Relaxed);
            }
        }
        Ok(Err(CanopyError::Unauthorized)) => {
            if owner
                .observe_rejection(active.account_epoch, &active.key)
                .is_some()
            {
                let expiry_owner = Arc::clone(owner);
                let epoch = active.account_epoch;
                let key = active.key.clone();
                owner.tasks.spawn(async move {
                    expiry_owner.expire_rejected_key(epoch, &key).await;
                });
            }
        }
        Err(_) | Ok(Err(CanopyError::Network { .. })) => {
            delivery.offline_streak = delivery.offline_streak.saturating_add(1);
            delivery.global_streak = delivery.global_streak.saturating_add(1);
            schedule_global_pause(delivery, retry_delay(delivery.offline_streak));
        }
        Ok(Err(CanopyError::Http {
            status: 429,
            retry_after,
            ..
        })) => {
            delivery.global_streak = delivery.global_streak.saturating_add(1);
            let ladder = retry_delay(delivery.global_streak);
            let advertised = retry_after.map_or(Duration::ZERO, Duration::from_secs);
            schedule_global_pause(delivery, ladder.max(advertised));
        }
        Ok(Err(CanopyError::Http {
            status: 403,
            code: Some(code),
            ..
        })) if code == "telemetry_scope_prohibited" => {
            let refresh = mark_scope_prohibited(owner, active);
            if delete_row(owner, row.id).await {
                delivery.other_deferrals.remove(&row.id);
                owner
                    .ingest
                    .failed
                    .fetch_add(u64::from(row.turns), Ordering::Relaxed);
            } else {
                schedule_global_pause(delivery, Duration::from_secs(60));
            }
            if refresh {
                let refresh_owner = Arc::clone(owner);
                let refresh_epoch = active.account_epoch;
                let refresh_key = active.key.clone();
                owner.tasks.spawn(async move {
                    let _ = refresh_owner
                        .refresh_rejected_ingest(refresh_epoch, refresh_key.clone())
                        .await;
                    refresh_finished(&refresh_owner, refresh_epoch, &refresh_key);
                });
            }
        }
        Ok(Err(CanopyError::Http { status, code, .. }))
            if matches!(status, 400 | 409 | 413 | 422) =>
        {
            tracing::warn!(
                status,
                code = code.as_deref().unwrap_or("none"),
                "Canopy refused an ingest batch permanently"
            );
            if delete_row(owner, row.id).await {
                delivery.other_deferrals.remove(&row.id);
                owner
                    .ingest
                    .failed
                    .fetch_add(u64::from(row.turns), Ordering::Relaxed);
            } else {
                schedule_global_pause(delivery, Duration::from_secs(60));
            }
            delivery.other_deferrals.remove(&row.id);
        }
        Ok(Err(CanopyError::Http {
            status: 500..=599, ..
        })) => {
            record_server_error(owner, &row, delivery).await;
        }
        Ok(Err(CanopyError::Http { status, .. })) => {
            defer_row(owner, &row, delivery).await;
            tracing::debug!(status, "Canopy deferred an ingest batch");
        }
        Ok(Err(_)) => defer_row(owner, &row, delivery).await,
    }
}

async fn delete_row(owner: &CanopyService, id: [u8; 16]) -> bool {
    owner
        .store
        .write(WriteCmd::DeleteCanopyOutbox { id })
        .await
        .is_ok()
}

async fn defer_row(owner: &CanopyService, row: &CanopyOutboxRow, delivery: &mut DeliveryState) {
    if !delivery.other_deferrals.contains_key(&row.id)
        && delivery.other_deferrals.len() >= MAX_ROWS_PER_ORIGIN as usize
    {
        // The store trims the oldest rows at this same per-origin bound. If a
        // hint map is full, discard all process-local hints rather than grow it.
        delivery.other_deferrals.clear();
    }
    let attempts = {
        let attempts = delivery.other_deferrals.entry(row.id).or_default();
        *attempts = attempts.saturating_add(1);
        *attempts
    };
    let delay = retry_delay(attempts);
    let not_before = timestamp_after(delay);
    if owner
        .store
        .write(WriteCmd::RetryCanopyOutbox {
            id: row.id,
            rejections: row.rejections,
            not_before,
        })
        .await
        .is_err()
    {
        // The process-local counter still supplies the bounded retry delay if
        // the writer cannot persist this row's not_before timestamp.
        schedule_global_pause(delivery, delay);
        tracing::warn!("Canopy could not schedule an ingest retry");
    }
}

async fn record_server_error(
    owner: &CanopyService,
    row: &CanopyOutboxRow,
    delivery: &mut DeliveryState,
) {
    let rejections = row.rejections.saturating_add(1);
    if rejections >= 10 {
        if delete_row(owner, row.id).await {
            delivery.other_deferrals.remove(&row.id);
            owner
                .ingest
                .failed
                .fetch_add(u64::from(row.turns), Ordering::Relaxed);
            tracing::warn!("Canopy abandoned an ingest batch after repeated server errors");
        } else {
            schedule_global_pause(delivery, retry_delay(rejections));
            tracing::warn!("Canopy could not remove an exhausted ingest batch");
        }
        return;
    }
    if owner
        .store
        .write(WriteCmd::RetryCanopyOutbox {
            id: row.id,
            rejections,
            not_before: timestamp_after(retry_delay(rejections)),
        })
        .await
        .is_err()
    {
        schedule_global_pause(delivery, retry_delay(rejections));
        tracing::warn!("Canopy could not schedule an ingest retry");
    }
}

fn mark_scope_prohibited(owner: &CanopyService, active: &Arc<Generation>) -> bool {
    let mut inner = owner.inner.lock();
    if inner.generation != active.account_epoch
        || inner.key.as_ref() != Some(&active.key)
        || owner.shutdown.is_cancelled()
    {
        return false;
    }
    inner.ingest_blocked = true;
    inner.signal_revision = inner.signal_revision.wrapping_add(1);
    let should_refresh = !inner.ingest_refresh_running;
    inner.ingest_refresh_running = true;
    owner.sync_streams(&inner, owner.shutdown.is_cancelled());
    should_refresh
}

fn refresh_finished(owner: &CanopyService, epoch: u64, key: &Secret) {
    let mut inner = owner.inner.lock();
    if inner.generation == epoch && inner.key.as_ref() == Some(key) {
        inner.ingest_refresh_running = false;
    }
}

fn turn_count(turns: &[EndedTurn]) -> u64 {
    u64::try_from(turns.iter().filter(|turn| turn.provider.is_some()).count()).unwrap_or(u64::MAX)
}

fn turns_in<'a>(batches: impl IntoIterator<Item = &'a Vec<EndedTurn>>) -> u64 {
    batches.into_iter().fold(0_u64, |total, batch| {
        total.saturating_add(turn_count(batch))
    })
}

fn retry_delay(attempt: u32) -> Duration {
    let index = usize::try_from(attempt.saturating_sub(1)).unwrap_or(RETRY_LADDER.len() - 1);
    Duration::from_secs(RETRY_LADDER[index.min(RETRY_LADDER.len() - 1)])
}

fn schedule_global_pause(delivery: &mut DeliveryState, delay: Duration) {
    if let Some(until) = Instant::now().checked_add(delay) {
        delivery.global_pause = Some(until);
        delivery.global_pause_unrepresentable = false;
    } else {
        // Never retry earlier than an advertised delay this monotonic clock
        // cannot represent. Durable rows remain available after a restart.
        delivery.global_pause = None;
        delivery.global_pause_unrepresentable = true;
        tracing::warn!("Canopy ingest pause exceeds the monotonic clock range");
    }
}

fn timestamp_after(delay: Duration) -> Timestamp {
    let delay = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    Timestamp(Timestamp::now().as_millis().saturating_add(delay))
}

fn wake_instant(timestamp: Timestamp) -> Instant {
    let remaining = timestamp
        .as_millis()
        .saturating_sub(Timestamp::now().as_millis());
    let millis = if remaining > 0 {
        u64::try_from(remaining)
            .unwrap_or(MAX_WAKE_WINDOW_SECONDS * 1_000)
            .min(MAX_WAKE_WINDOW_SECONDS * 1_000)
    } else {
        1_000
    };
    Instant::now() + Duration::from_millis(millis)
}

#[cfg(test)]
mod tests {
    mod mapping {
        use compact_str::CompactString;
        use fleet_core::event::{Usage, UsageScope};
        use fleet_core::{ProjectId, Timestamp, TurnId, WorktreeId};
        use uuid::Uuid;

        use crate::canopy::ingest::mapping::body;
        use crate::sessions::{EndedTurn, IngestProvider, IngestStatus};

        fn ended_turn() -> EndedTurn {
            EndedTurn {
                turn: TurnId::from_uuid(Uuid::from_u128(0)),
                project: Some(ProjectId::from_uuid(Uuid::from_u128(0))),
                worktree: Some(WorktreeId::from_uuid(Uuid::from_u128(0))),
                provider: Some(IngestProvider::Claude),
                model: Some(CompactString::from("sonnet")),
                started_at: Timestamp(1_700_000_000_000),
                ended_at: Timestamp(1_700_000_001_000),
                status: IngestStatus::Success,
                usage: Some(Usage {
                    tokens: None,
                    scope: UsageScope::Turn,
                    input_tokens: 10,
                    output_tokens: 20,
                    cache_read_tokens: 30,
                    cache_write_tokens: 40,
                    cost_usd: Some(0.25),
                    context_tokens: None,
                }),
                delegations: 2,
            }
        }

        #[test]
        fn compact_body_has_exact_order_and_no_private_content() {
            let body = body(&[ended_turn()], "Repo").expect("body serializes");
            assert_eq!(
                body,
                r#"{"shareScope":"private","workspace":{"clientLocalId":"prj_00000000000000000000000000","name":"Repo","workspaceType":"single-repo","worktrees":[{"clientLocalId":"wt_00000000000000000000000000","branchName":"","turns":[{"clientTurnId":"turn_00000000000000000000000000","eventType":"worktree_chat","status":"success","provider":"claude","label":"Code Chat","model":"sonnet","startedAt":"2023-11-14T22:13:20.000Z","completedAt":"2023-11-14T22:13:21.000Z","durationMs":1000,"tokens":{"input":10,"output":20,"cacheReadInput":30,"cacheCreationInput":40},"totalCostUsd":0.25,"subAgentCount":2}]}]}}"#
            );
            assert!(!body.contains("prompt"));
            assert!(!body.contains("error"));
            assert!(!body.contains("path"));
        }

        #[test]
        fn project_cwd_uses_the_cowork_label_exactly() {
            let mut turn = ended_turn();
            turn.worktree = None;
            turn.usage = None;
            turn.delegations = 0;

            let body = body(&[turn], "Repo").expect("body serializes");
            assert_eq!(
                body,
                r#"{"shareScope":"private","workspace":{"clientLocalId":"prj_00000000000000000000000000","name":"Repo","workspaceType":"single-repo","worktrees":[{"clientLocalId":"cwd","branchName":"","turns":[{"clientTurnId":"turn_00000000000000000000000000","eventType":"standalone_chat","status":"success","provider":"claude","label":"Cowork Chat","model":"sonnet","startedAt":"2023-11-14T22:13:20.000Z","completedAt":"2023-11-14T22:13:21.000Z","durationMs":1000}]}]}}"#
            );
        }

        #[test]
        fn native_and_acp_harnesses_map_providers_and_all_statuses_exactly() {
            use compact_str::CompactString;
            use fleet_core::model::{HarnessKind, HarnessRef};

            let claude = HarnessRef::new(HarnessKind::Claude);
            let codex = HarnessRef::new(HarnessKind::Codex);
            let claude_acp = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some(CompactString::from("claude-acp")),
            };
            let codex_acp = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some(CompactString::from("codex-acp")),
            };
            let harnesses = [
                (&claude, "claude"),
                (&codex, "codex"),
                (&claude_acp, "claude"),
                (&codex_acp, "codex"),
            ];
            let statuses = [
                (IngestStatus::Success, "success"),
                (IngestStatus::Failure, "failure"),
                (IngestStatus::Interrupted, "interrupted"),
                (IngestStatus::Cancelled, "cancelled"),
            ];

            for (harness, expected_provider) in harnesses {
                let provider = IngestProvider::for_harness(harness).expect("known harness");
                for (status, expected_status) in statuses {
                    let mut turn = ended_turn();
                    turn.provider = Some(provider);
                    turn.status = status;
                    let body = body(&[turn], "Repo").expect("body serializes");
                    let value: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
                    let wire_turn = &value["workspace"]["worktrees"][0]["turns"][0];
                    assert_eq!(wire_turn["provider"], expected_provider);
                    assert_eq!(wire_turn["status"], expected_status);
                }
            }
        }

        #[test]
        fn cwd_workspace_omits_missing_usage_and_invalid_metadata() {
            let mut turn = ended_turn();
            turn.project = None;
            turn.worktree = None;
            turn.provider = Some(IngestProvider::Claude);
            turn.model = None;
            turn.started_at = Timestamp(2_000_000);
            turn.ended_at = Timestamp(2_000_000 - 1);
            turn.usage = Some(Usage {
                tokens: None,
                scope: UsageScope::Cumulative,
                input_tokens: 1,
                output_tokens: 2,
                cache_read_tokens: 3,
                cache_write_tokens: 4,
                cost_usd: Some(10.0),
                context_tokens: None,
            });
            turn.delegations = 0;

            let body = body(&[turn], "must not leak").expect("body serializes");
            assert!(body.contains("\"clientLocalId\":\"fleet-cwd\""));
            assert!(body.contains("\"name\":\"\""));
            assert!(body.contains("\"workspaceType\":\"cowork\""));
            assert!(body.contains("\"clientLocalId\":\"cwd\""));
            assert!(body.contains("\"eventType\":\"standalone_chat\""));
            assert!(body.contains("\"label\":\"Cowork Chat\""));
            assert!(body.contains("\"completedAt\":\"1970-01-01T00:33:19.999Z\""));
            assert!(!body.contains("must not leak"));
            assert!(!body.contains("\"model\""));
            assert!(!body.contains("\"durationMs\""));
            assert!(!body.contains("\"tokens\""));
            assert!(!body.contains("\"totalCostUsd\""));
            assert!(!body.contains("\"subAgentCount\""));
        }

        /// The wire format of a turn's times (RFC 3339, UTC, milliseconds,
        /// years 0 to 9999) did not change when fleet moved from chrono to
        /// jiff. The expected strings come from Python's
        /// `datetime`, not from either library.
        #[test]
        fn turn_times_keep_their_wire_format() {
            for (millis, wire) in [
                (0_i64, "1970-01-01T00:00:00.000Z"),
                (-1, "1969-12-31T23:59:59.999Z"),
                (1_700_000_000_123, "2023-11-14T22:13:20.123Z"),
                (-59_027_052_554_322, "0099-07-04T12:30:45.678Z"),
                (-62_167_219_200_000, "0000-01-01T00:00:00.000Z"),
                (253_402_300_799_999, "9999-12-31T23:59:59.999Z"),
            ] {
                let mut turn = ended_turn();
                turn.started_at = Timestamp(millis);
                turn.ended_at = Timestamp(millis);
                let body = body(&[turn], "Repo").expect("body serializes");
                let value: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
                let wire_turn = &value["workspace"]["worktrees"][0]["turns"][0];
                assert_eq!(wire_turn["startedAt"], wire, "{millis}");
                assert_eq!(wire_turn["completedAt"], wire, "{millis}");
            }
            for millis in [-62_167_219_200_001, 253_402_300_800_000, i64::MIN, i64::MAX] {
                let mut turn = ended_turn();
                turn.started_at = Timestamp(millis);
                turn.ended_at = Timestamp(millis);
                assert!(body(&[turn], "Repo").is_err(), "{millis} is out of range");
            }
        }

        #[test]
        fn duration_is_sent_only_within_the_inclusive_week_window() {
            for (duration, expected) in [
                (0_i64, Some(0_u64)),
                (604_800_000_i64, Some(604_800_000_u64)),
                (-1, None),
                (604_800_001_i64, None),
            ] {
                let mut turn = ended_turn();
                turn.started_at = Timestamp(1_700_000_000_000);
                turn.ended_at = Timestamp(1_700_000_000_000 + duration);
                let body = body(&[turn], "Repo").expect("body serializes");
                let value: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
                assert_eq!(
                    value["workspace"]["worktrees"][0]["turns"][0]["durationMs"].as_u64(),
                    expected,
                    "duration: {duration}"
                );
            }
        }

        #[test]
        fn clips_model_and_project_name_by_characters() {
            let mut turn = ended_turn();
            turn.model = Some(CompactString::from(format!("{}z", "é".repeat(256))));
            let body = body(&[turn], &"界".repeat(257)).expect("body serializes");
            let value: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
            let workspace = &value["workspace"];
            let name = workspace["name"].as_str().expect("workspace name present");
            assert_eq!(name.chars().count(), 256);
            let model = workspace["worktrees"][0]["turns"][0]["model"]
                .as_str()
                .expect("model present");
            assert_eq!(model.chars().count(), 256);
            assert!(model.chars().all(|ch| ch == 'é'));
        }

        #[test]
        fn unsupported_provider_is_filtered_and_cost_must_be_finite_nonnegative() {
            let mut unsupported = ended_turn();
            unsupported.provider = None;
            let mut invalid_cost = ended_turn();
            invalid_cost.turn = TurnId::from_uuid(Uuid::from_u128(1));
            invalid_cost.usage.as_mut().expect("usage present").cost_usd = Some(f64::INFINITY);
            let body = body(&[unsupported, invalid_cost], "Repo").expect("body serializes");
            let value: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
            assert_eq!(
                value["workspace"]["worktrees"][0]["turns"][0]["provider"],
                "claude"
            );
            assert!(!body.contains("totalCostUsd"));
            assert!(body.contains("\"turns\":[{"));

            let mut negative_cost = ended_turn();
            negative_cost
                .usage
                .as_mut()
                .expect("usage present")
                .cost_usd = Some(-0.01);
            let body = crate::canopy::ingest::mapping::body(&[negative_cost], "Repo")
                .expect("body serializes");
            assert!(!body.contains("totalCostUsd"));
        }
    }

    mod batch {
        use std::time::Duration;

        use compact_str::CompactString;
        use fleet_core::{ProjectId, Timestamp, TurnId, WorktreeId};
        use tokio::time::Instant;
        use uuid::Uuid;

        use crate::canopy::ingest::batch::Batcher;
        use crate::sessions::{EndedTurn, IngestProvider, IngestStatus};

        fn ended_turn(project: u128, worktree: u128, turn: u128) -> EndedTurn {
            EndedTurn {
                turn: TurnId::from_uuid(Uuid::from_u128(turn)),
                project: Some(ProjectId::from_uuid(Uuid::from_u128(project))),
                worktree: Some(WorktreeId::from_uuid(Uuid::from_u128(worktree))),
                provider: Some(IngestProvider::Claude),
                model: Some(CompactString::from("model")),
                started_at: Timestamp(1),
                ended_at: Timestamp(2),
                status: IngestStatus::Success,
                usage: None,
                delegations: 0,
            }
        }

        #[test]
        fn batches_partition_by_project_and_worktree_and_skip_unknown_provider() {
            let start = Instant::now();
            let mut batcher = Batcher::default();
            batcher.push(ended_turn(1, 1, 1), start);
            batcher.push(ended_turn(1, 2, 2), start);
            batcher.push(ended_turn(2, 1, 3), start);
            let mut unsupported = ended_turn(3, 3, 4);
            unsupported.provider = None;
            assert!(batcher.push(unsupported, start).is_none());

            assert_eq!(
                batcher.next_deadline(),
                Some(start + Duration::from_secs(60))
            );
            let batches = batcher.drain();
            assert_eq!(batches.len(), 3);
            assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), 3);
            assert_eq!(batcher.next_deadline(), None);
        }

        #[test]
        fn deadline_is_leading_and_push_after_expiry_starts_a_fresh_batch() {
            let start = Instant::now();
            let mut batcher = Batcher::default();
            batcher.push(ended_turn(1, 1, 1), start);
            batcher.push(ended_turn(1, 1, 2), start + Duration::from_secs(59));

            assert_eq!(batcher.take_due(start + Duration::from_secs(59)).len(), 0);
            assert_eq!(
                batcher
                    .take_due(start + Duration::from_secs(60))
                    .pop()
                    .map(|batch| batch.len()),
                Some(2)
            );
            assert_eq!(batcher.next_deadline(), None);

            batcher.push(ended_turn(1, 1, 3), start + Duration::from_secs(60));
            let closed = batcher.push(ended_turn(1, 1, 4), start + Duration::from_secs(121));
            assert_eq!(closed.map(|batch| batch.len()), Some(1));
            assert_eq!(batcher.drain().iter().map(Vec::len).sum::<usize>(), 1);
        }

        #[test]
        fn cap_closes_exactly_one_hundred_turns() {
            let start = Instant::now();
            let mut batcher = Batcher::default();
            for turn_id in 0..99 {
                assert!(batcher.push(ended_turn(1, 1, turn_id), start).is_none());
            }
            assert_eq!(
                batcher
                    .push(ended_turn(1, 1, 99), start)
                    .map(|batch| batch.len()),
                Some(100)
            );
            assert_eq!(batcher.next_deadline(), None);
        }

        #[test]
        fn bounded_close_preserves_due_batches_for_the_next_available_slot() {
            let start = Instant::now();
            let mut batcher = Batcher::default();
            batcher.push(ended_turn(1, 1, 1), start);
            batcher.push(ended_turn(1, 2, 2), start);
            let due = start + Duration::from_secs(60);
            assert_eq!(batcher.take_due_up_to(due, 0).len(), 0);
            assert_eq!(batcher.take_due_up_to(due, 1).len(), 1);
            assert_eq!(batcher.next_deadline(), Some(due));
            assert_eq!(batcher.take_due_up_to(due, 1).len(), 1);
            assert_eq!(batcher.next_deadline(), None);
        }
    }
}
