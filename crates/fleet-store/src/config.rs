//! Store tuning knobs and runtime counters.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Configuration for [`Store::open`](crate::Store::open).
#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// Capacity of the bounded write queue. Producers see backpressure
    /// ([`StoreError::Full`](crate::StoreError::Full) or an awaiting send)
    /// once it is full.
    pub queue_capacity: usize,
    /// Most commands folded into a single group-commit transaction.
    pub max_batch_ops: usize,
    /// Longest the writer keeps draining the queue into one batch. The writer
    /// never *waits* to fill a batch: it commits as soon as the queue is empty,
    /// so latency is one commit under light load and batches grow naturally
    /// under heavy load.
    pub max_batch_time: Duration,
    /// Number of read-only connections.
    pub read_pool_size: usize,
    /// SQLite busy timeout for every connection.
    pub busy_timeout: Duration,
    /// Page cache of the write connection, in KiB (default 16 MiB; the daemon
    /// targets < 100 MB RSS).
    pub writer_cache_kib: u32,
    /// Page cache of each read connection, in KiB (default 4 MiB each).
    pub reader_cache_kib: u32,
    /// Memory-map window per connection, in bytes (0 disables mmap).
    pub mmap_bytes: u64,
    /// How often the background checkpointer runs
    /// `PRAGMA wal_checkpoint(PASSIVE)` while the last pass left frames to
    /// move. The writer connection never checkpoints
    /// (`wal_autocheckpoint=0`): a checkpoint fsyncs, and running it inside
    /// the writer's `COMMIT` would stall group commit.
    pub wal_checkpoint_interval: Duration,
    /// How often it wakes once a pass found nothing left to move (an idle
    /// daemon).
    pub wal_checkpoint_idle_interval: Duration,
    /// WAL size, in frames, above which a pass is followed by
    /// `wal_checkpoint(RESTART)` so the log starts over. Under continuous
    /// writes a PASSIVE pass never lets it, and a log that grows to
    /// hundreds of MB makes every `pwrite` of the writer slower (see
    /// `docs/perf/scale.md`).
    pub wal_restart_pages: u32,
    /// How long that `RESTART` may wait for readers while it holds the write
    /// lock, counted from the start of the call. The writer is blocked
    /// meanwhile, and for a little longer: its own busy handler retries on
    /// SQLite's schedule (after 1, 3, 8, 18, 33, 53, 78 ms...) and notices the
    /// release late. Measured with a reader pinned for 8 s: a 50 ms wait
    /// stalled the writer 62-76 ms, a 20 ms wait 22-27 ms. A `RESTART` that
    /// readers block is followed by a back-off of 0, 1, 3, 7, 15, then 16
    /// passes with no `RESTART`.
    pub wal_restart_wait: Duration,
    /// After this many consecutive `RESTART`s that readers blocked, the next
    /// one waits `wal_restart_long_wait` instead, if the log has also grown to
    /// four times `wal_restart_pages`. That bounds the log's growth against
    /// readers that keep overlapping, at the cost of a longer writer stall. A
    /// `RESTART` that was blocked because the *writer* held the lock (SQLite
    /// downgrades it to `PASSIVE` and reports busy) does not count.
    pub wal_restart_after_intervals: u32,
    /// The long `RESTART` wait. Never more than half of `busy_timeout`
    /// (whatever is configured): the writer's own `BEGIN IMMEDIATE` must not
    /// give up because of the checkpointer, whose wait starts before the
    /// writer's does. A long wait that readers outlast is followed by the same
    /// back-off, so a reader that holds a snapshot for minutes costs the writer
    /// one long wait per seventeen passes at most.
    pub wal_restart_long_wait: Duration,
    /// Size the WAL file is extended to when the store opens (a sparse
    /// `set_len`). It allocates no blocks up front: a write into a hole still
    /// allocates, so the first pass over the log pays for that as before, and
    /// only overwriting blocks the log has used already avoids it. What it
    /// takes off the append path is the file *growing* (size updates, extent
    /// allocation of a file that is being extended): in a plain `pwrite` loop at
    /// the writer's rate, commits of 20 ms or more per 10 s fell from 4-17 to
    /// 2-4, but a benefit inside the daemon was not shown
    /// (`docs/perf/scale.md`, "Store writer"). On a filesystem without sparse
    /// files (HFS+, exFAT) the whole size is really allocated at every open,
    /// and fails if the volume cannot hold it (best effort: logged at debug,
    /// the store opens without it; the full-disk drill's 8 MB HFS+ image is
    /// such a volume, so it never runs with a pre-sized log). `0` leaves the
    /// file alone. Should cover what the checkpointer lets the log reach
    /// (`wal_restart_pages` frames, plus the writes of a pass) and not exceed
    /// `wal_size_limit_bytes`, which truncates a restarted log back to it.
    pub wal_presize_bytes: u64,
    /// `journal_size_limit`: after a WAL restart the file is truncated to at
    /// most this many bytes.
    pub wal_size_limit_bytes: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 4096,
            max_batch_ops: 1024,
            max_batch_time: Duration::from_millis(5),
            read_pool_size: 4,
            busy_timeout: Duration::from_secs(5),
            writer_cache_kib: 16 * 1024,
            reader_cache_kib: 4 * 1024,
            mmap_bytes: 256 * 1024 * 1024,
            wal_checkpoint_interval: Duration::from_millis(250),
            wal_checkpoint_idle_interval: Duration::from_secs(1),
            wal_restart_pages: 4096,
            wal_restart_wait: Duration::from_millis(20),
            wal_restart_after_intervals: 3,
            wal_restart_long_wait: Duration::from_secs(1),
            wal_presize_bytes: 32 * 1024 * 1024,
            wal_size_limit_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Point-in-time copy of the store counters; see [`Store::stats`](crate::Store::stats).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreStats {
    /// Group-commit transactions committed.
    pub batches: u64,
    /// Commands applied (including failed ones).
    pub ops: u64,
    /// Commands that failed individually.
    pub failed_ops: u64,
    /// Number of commands in the most recent batch.
    pub last_batch_size: u64,
    /// Total time the writer spent applying and committing batches, in
    /// microseconds (compare with wall time for writer utilization).
    pub busy_micros: u64,
    /// Largest batch so far.
    pub max_batch_size: u64,
    /// Wall time of the most recent batch (apply + commit), in microseconds.
    pub last_batch_micros: u64,
    /// Wall time of the slowest batch so far, in microseconds.
    pub max_batch_micros: u64,
    /// Batches that took 20 ms or more (checkpoint or disk stalls).
    pub slow_batches: u64,
    /// Part of `busy_micros` spent opening the transaction (`BEGIN IMMEDIATE`,
    /// including any wait for a checkpoint holding the write lock).
    pub begin_micros: u64,
    /// Part of `busy_micros` spent running the commands.
    pub apply_micros: u64,
    /// Part of `busy_micros` spent in `COMMIT` (writing the WAL frames).
    pub commit_micros: u64,
    /// CPU time (user + system) of the writer thread, in microseconds; the
    /// gap to `busy_micros` is time the thread was descheduled or blocked.
    pub cpu_micros: u64,
    /// Background `RESTART` checkpoints that completed. Each one lets the WAL
    /// start over at its next write; one blocked by a reader does not count.
    pub wal_restarts: u64,
    /// Commands currently waiting in the queue.
    pub queue_depth: usize,
    /// Capacity of the queue.
    pub queue_capacity: usize,
}

/// Shared atomic counters. Relaxed ordering throughout: these are independent
/// monotonic statistics, nothing synchronizes through them.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    batches: AtomicU64,
    ops: AtomicU64,
    failed_ops: AtomicU64,
    last_batch_size: AtomicU64,
    max_batch_size: AtomicU64,
    last_batch_micros: AtomicU64,
    busy_micros: AtomicU64,
    max_batch_micros: AtomicU64,
    slow_batches: AtomicU64,
    begin_micros: AtomicU64,
    apply_micros: AtomicU64,
    commit_micros: AtomicU64,
    cpu_micros: AtomicU64,
    wal_restarts: AtomicU64,
    /// Locked while a copy of the database runs.
    pub(crate) copying: parking_lot::Mutex<()>,
}

/// A batch at least this slow counts in [`StoreStats::slow_batches`].
const SLOW_BATCH_MICROS: u64 = 20_000;

/// Where the time of one batch went.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Phases {
    pub(crate) begin: u64,
    pub(crate) apply: u64,
    pub(crate) commit: u64,
}

impl Counters {
    pub(crate) fn record_batch(
        &self,
        size: u64,
        failed: u64,
        micros: u64,
        phases: Phases,
        cpu: u64,
    ) {
        self.batches.fetch_add(1, Ordering::Relaxed);
        self.ops.fetch_add(size, Ordering::Relaxed);
        self.failed_ops.fetch_add(failed, Ordering::Relaxed);
        self.last_batch_size.store(size, Ordering::Relaxed);
        self.max_batch_size.fetch_max(size, Ordering::Relaxed);
        self.last_batch_micros.store(micros, Ordering::Relaxed);
        self.busy_micros.fetch_add(micros, Ordering::Relaxed);
        self.max_batch_micros.fetch_max(micros, Ordering::Relaxed);
        if micros >= SLOW_BATCH_MICROS {
            self.slow_batches.fetch_add(1, Ordering::Relaxed);
        }
        self.begin_micros.fetch_add(phases.begin, Ordering::Relaxed);
        self.apply_micros.fetch_add(phases.apply, Ordering::Relaxed);
        self.commit_micros
            .fetch_add(phases.commit, Ordering::Relaxed);
        self.cpu_micros.fetch_add(cpu, Ordering::Relaxed);
    }

    pub(crate) fn record_wal_restart(&self) {
        self.wal_restarts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, queue_depth: usize, queue_capacity: usize) -> StoreStats {
        StoreStats {
            batches: self.batches.load(Ordering::Relaxed),
            ops: self.ops.load(Ordering::Relaxed),
            failed_ops: self.failed_ops.load(Ordering::Relaxed),
            last_batch_size: self.last_batch_size.load(Ordering::Relaxed),
            max_batch_size: self.max_batch_size.load(Ordering::Relaxed),
            last_batch_micros: self.last_batch_micros.load(Ordering::Relaxed),
            busy_micros: self.busy_micros.load(Ordering::Relaxed),
            max_batch_micros: self.max_batch_micros.load(Ordering::Relaxed),
            slow_batches: self.slow_batches.load(Ordering::Relaxed),
            begin_micros: self.begin_micros.load(Ordering::Relaxed),
            apply_micros: self.apply_micros.load(Ordering::Relaxed),
            commit_micros: self.commit_micros.load(Ordering::Relaxed),
            cpu_micros: self.cpu_micros.load(Ordering::Relaxed),
            wal_restarts: self.wal_restarts.load(Ordering::Relaxed),
            queue_depth,
            queue_capacity,
        }
    }
}
