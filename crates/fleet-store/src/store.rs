//! [`Store`]: open/migrate, the write front door, the read pool, shutdown.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;

use fleet_core::{SessionId, Timestamp, TurnId};
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::checkpoint::{Checkpointer, Policy, WriteTxn};
use crate::config::{Counters, StoreConfig, StoreStats};
use crate::error::{Result, StoreError};
use crate::forks::{CommitFence, ForkAuthority};
use crate::load::{LoadGauge, Utilization};
use crate::migrate;
use crate::ops::{GuardedOp, ItemSeqs, Op, WriteCmd, WriteOutcome};
use crate::readpool::ReadPool;
use crate::slot_reservation::{ReservationAuthority, ReservationIssuer};
use crate::writer::{ForkOutcome, Msg, Writer};

/// Handle to the database. Cheap to clone; every clone shares one writer thread
/// and one read pool.
///
/// Dropping the last clone drains queued writes, commits, checkpoints the WAL
/// and joins the writer thread (so do that off async worker threads, or use
/// [`Store::close`]).
#[derive(Debug, Clone)]
pub struct Store {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// `None` only while dropping.
    tx: Option<mpsc::Sender<Msg>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    readers: Arc<ReadPool>,
    fork_preparation: Arc<Semaphore>,
    counters: Arc<Counters>,
    gauge: Arc<LoadGauge>,
    path: PathBuf,
}

impl Inner {
    fn sender(&self) -> Result<&mpsc::Sender<Msg>> {
        self.tx.as_ref().ok_or(StoreError::Closed)
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Closing the channel lets the writer drain what is queued and exit.
        self.tx.take();
        join_writer(&self.writer);
    }
}

fn join_writer(writer: &Mutex<Option<JoinHandle<()>>>) {
    let handle = writer.lock().take();
    if handle.is_some_and(|h| h.join().is_err()) {
        tracing::error!("store writer thread panicked");
    }
}

fn apply_pragmas(conn: &Connection, cfg: &StoreConfig, cache_kib: u32) -> Result<()> {
    conn.busy_timeout(cfg.busy_timeout)?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.pragma_update(None, "cache_size", -i64::from(cache_kib))?;
    conn.pragma_update(
        None,
        "mmap_size",
        i64::try_from(cfg.mmap_bytes).unwrap_or(i64::MAX),
    )?;
    Ok(())
}

fn normalize_database_path(path: &Path, create_parent: bool) -> io::Result<(PathBuf, bool)> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("database path {} must name a file", path.display()),
        )
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if create_parent {
        std::fs::create_dir_all(parent)?;
    }
    // Resolve directory aliases without following a database-leaf symlink.
    let path = std::fs::canonicalize(parent)?.join(name);
    let exists = reject_database_alias(&path)?;
    Ok((path, exists))
}

fn reject_database_alias(path: &Path) -> io::Result<bool> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let refuse = |reason: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing database {}: {reason}; stop all owners and use a regular database file with a single link at one store location",
                path.display()
            ),
        )
    };
    if metadata.file_type().is_symlink() {
        return Err(refuse("the database leaf is a symbolic link"));
    }
    if !metadata.is_file() {
        return Err(refuse("the database leaf is not a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if metadata.nlink() != 1 {
            return Err(refuse("the database must have exactly one hard link"));
        }
    }
    Ok(true)
}

impl Store {
    /// Opens (creating if needed) the database at `path`, migrates it to the
    /// current schema, and starts the writer thread.
    ///
    /// Blocking: call from `spawn_blocking` inside async code.
    ///
    /// Parent-directory aliases are resolved. Nonregular database leaves, symlinks
    /// and Unix hardlink aliases are refused. Stop all owners before restoring or
    /// relocating a database.
    ///
    /// # Errors
    /// [`StoreError::SchemaTooNew`] if the file was written by a newer build;
    /// migration, SQLite and I/O errors otherwise.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "owned config is the conventional entry point"
    )]
    pub fn open(path: impl AsRef<Path>, config: StoreConfig) -> Result<Self> {
        Self::open_with_steps(path.as_ref(), &config, migrate::STEPS)
    }

    /// Opens an existing database for reads. Returns `None` if it does not exist.
    /// Uses the same path checks as [`Self::open`]. Does not create or migrate the database.
    ///
    /// Blocking: call from `spawn_blocking` inside async code.
    ///
    /// # Errors
    /// Refuses older and newer schemas. Callers can use limited operation until
    /// [`Self::open`] migrates an older schema. Also returns SQLite and I/O errors.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Option<Connection>> {
        let path = match normalize_database_path(path.as_ref(), false) {
            Ok((path, true)) => path,
            Ok((_, false)) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        );
        if !reject_database_alias(&path)? {
            return Ok(None);
        }
        let conn = conn?;
        if migrate::check_version(&conn, migrate::STEPS)? < migrate::SCHEMA_VERSION {
            return Err(StoreError::SchemaTooOld);
        }
        Ok(Some(conn))
    }

    /// Opens a store writer and returns the database's exclusive grant issuer.
    /// The broker's writer and issuer keep the issuer lock. Ordinary store opens
    /// do not take this lock.
    ///
    /// Blocking: call from `spawn_blocking` inside async code.
    ///
    /// # Errors
    /// [`StoreError::Refused`] if another broker holds the issuer lock;
    /// otherwise returns the same errors as [`Self::open`].
    pub fn open_with_broker_reservations(
        path: impl AsRef<Path>,
        config: &StoreConfig,
    ) -> Result<(Self, ReservationIssuer)> {
        let (path, _) = normalize_database_path(path.as_ref(), true)?;
        let issuer_lock = Arc::new(DatabaseLock::acquire(&path, LockPurpose::Issuer)?);
        let authority = ReservationAuthority::default();
        let store = Self::open_writer(
            &path,
            config,
            migrate::STEPS,
            Some((authority.clone(), Arc::clone(&issuer_lock))),
        )?;
        Ok((store, ReservationIssuer::new(authority, issuer_lock)))
    }

    pub(crate) fn open_with_steps(
        path: &Path,
        config: &StoreConfig,
        steps: &[migrate::Step],
    ) -> Result<Self> {
        let (path, _) = normalize_database_path(path, true)?;
        Self::open_writer(&path, config, steps, None)
    }

    fn open_writer(
        path: &Path,
        config: &StoreConfig,
        steps: &[migrate::Step],
        reservations: Option<(ReservationAuthority, Arc<DatabaseLock>)>,
    ) -> Result<Self> {
        // Serialize "configure + migrate" across processes: switching to WAL
        // and the first migration steps take locks SQLite's busy handler does
        // not wait on, so concurrent first opens could fail with SQLITE_BUSY.
        // Released at the end of this function.
        let _open_lock = DatabaseLock::acquire(path, LockPurpose::Configure)?;
        // Recheck after waiting for a cooperative opener, before SQLite touches it.
        reject_database_alias(path)?;
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        reject_database_alias(path)?;
        conn.busy_timeout(config.busy_timeout)?;
        // Refuse a too-new file before changing anything about it.
        migrate::check_version(&conn, steps)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(
            None,
            "journal_size_limit",
            i64::try_from(config.wal_size_limit_bytes).unwrap_or(i64::MAX),
        )?;
        apply_pragmas(&conn, config, config.writer_cache_kib)?;
        // Checkpoints run on a background thread, never inside the writer's COMMIT.
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;
        conn.set_prepared_statement_cache_capacity(128);
        migrate::run(&mut conn, path, steps)?;
        presize_wal(&mut conn, path, config.wal_presize_bytes);

        // Its busy handler is installed by `Checkpointer::spawn`.
        let ckpt_conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        ckpt_conn.pragma_update(None, "wal_autocheckpoint", 0)?;
        ckpt_conn.pragma_update(None, "cache_size", -64)?;
        let write_txn = Arc::new(WriteTxn::default());
        let counters = Arc::new(Counters::default());
        let checkpointer = Checkpointer::spawn(
            ckpt_conn,
            Policy {
                interval: config.wal_checkpoint_interval,
                idle_interval: config.wal_checkpoint_idle_interval,
                restart_pages: config.wal_restart_pages,
                restart_wait: config.wal_restart_wait,
                restart_after: config.wal_restart_after_intervals,
                long_wait: config.wal_restart_long_wait,
                busy_timeout: config.busy_timeout,
            },
            Arc::clone(&write_txn),
            Arc::clone(&counters),
        )?;

        let reader_count = config.read_pool_size.max(1);
        let mut readers = Vec::with_capacity(reader_count);
        for _ in 0..reader_count {
            let reader = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            apply_pragmas(&reader, config, config.reader_cache_kib)?;
            reader.pragma_update(None, "query_only", "ON")?;
            reader.set_prepared_statement_cache_capacity(64);
            readers.push(reader);
        }

        let gauge = Arc::new(LoadGauge::new());
        let (tx, rx) = mpsc::channel(config.queue_capacity.max(1));
        let (reservation_authority, issuer_lock) = reservations.unzip();
        let writer = Writer {
            conn,
            rx,
            counters: Arc::clone(&counters),
            seqs: ItemSeqs::default(),
            max_batch_ops: config.max_batch_ops.max(1),
            max_batch_time: config.max_batch_time,
            gauge: Arc::clone(&gauge),
            utilization: Utilization::new(std::time::Instant::now()),
            write_txn,
            checkpointer,
            reservation_authority,
            _issuer_lock: issuer_lock,
        };
        let handle = std::thread::Builder::new()
            .name("fleet-store-writer".into())
            .spawn(move || writer.run())?;

        Ok(Self {
            inner: Arc::new(Inner {
                tx: Some(tx),
                writer: Mutex::new(Some(handle)),
                readers: ReadPool::new(readers),
                fork_preparation: Arc::new(Semaphore::new(1)),
                counters,
                gauge,
                path: path.to_path_buf(),
            }),
        })
    }

    // ---- writes ----------------------------------------------------------

    /// Submits `cmd` and waits until it is committed (durable per
    /// `synchronous=NORMAL`: survives a process crash; an OS crash may lose
    /// the most recent commits but never corrupts the file).
    ///
    /// Awaits queue space when the queue is full. If the returned future is
    /// dropped after the command was queued, the command is still applied.
    ///
    /// # Errors
    /// The command's own failure (e.g. [`StoreError::Constraint`]) without
    /// affecting other commands in its batch; [`StoreError::Closed`] after shutdown.
    pub async fn write(&self, cmd: WriteCmd) -> Result<WriteOutcome> {
        self.submit(cmd.prepare(Timestamp::now())?).await
    }

    /// Like [`Self::write`], but checks a precondition on the writer thread
    /// immediately before applying the command. The check must not block.
    ///
    /// # Errors
    /// [`StoreError::GuardRefused`] if the check returns false, or any error
    /// from [`Self::write`].
    pub async fn write_if(
        &self,
        cmd: WriteCmd,
        check: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<WriteOutcome> {
        self.submit(Op::Guarded(Box::new(GuardedOp {
            op: cmd.prepare(Timestamp::now())?,
            check: Box::new(check),
        })))
        .await
    }

    /// Reads the copy boundary and label item IDs before the writer is queued.
    /// `through` is inclusive. `None` includes the current ended turns.
    /// The caller must keep source history stable through the write or fence
    /// the commit against concurrent changes to that history. A provided
    /// fence also stops the read when the fork aborts.
    /// Preparations wait for the shared slot before taking a read connection.
    ///
    /// # Errors
    /// A read or decode failure, an unavailable turn boundary, or cancellation.
    pub async fn prepare_transcript_copy(
        &self,
        from: SessionId,
        to: SessionId,
        through: Option<TurnId>,
        fence: Option<Arc<CommitFence>>,
    ) -> Result<WriteCmd> {
        let slot = Arc::clone(&self.inner.fork_preparation)
            .acquire_owned()
            .await
            .map_err(|_| StoreError::Closed)?;
        self.read(move |conn| {
            // Keep the slot with the blocking scan if the caller stops waiting.
            let _slot = slot;
            crate::ops::prepare_transcript_copy(conn, from, to, through, fence.as_deref())
        })
        .await
    }

    /// Applies a private fork copy in isolation and claims its commit immediately
    /// before committing. The authority check must not block.
    ///
    /// # Errors
    /// Returns a refusal if the owner aborted the copy or the authority changed,
    /// or the store error that prevented the copy from committing.
    pub async fn write_fork(
        &self,
        cmd: WriteCmd,
        fence: Arc<CommitFence>,
        authority: Option<ForkAuthority>,
    ) -> Result<WriteOutcome> {
        Ok(self
            .write_guarded_commit(cmd, fence, authority)
            .await?
            .write)
    }

    /// Retires the exact checkpoint and returns the committed session and receipt.
    ///
    /// # Errors
    /// Returns a refusal if the claim or revision is no longer current, or a store error.
    pub async fn write_dispatch_repair(
        &self,
        revision: crate::dispatch_repair::Revision,
        attempt: fleet_core::RequestId,
        uid: u32,
        may_park: bool,
        fence: Arc<CommitFence>,
        authority: ForkAuthority,
    ) -> Result<Box<crate::dispatch_repair::Commit>> {
        self.write_guarded_commit(
            WriteCmd::RepairDispatch(revision, attempt, uid, may_park),
            fence,
            Some(authority),
        )
        .await?
        .repair
        .ok_or(StoreError::GuardRefused)
    }

    async fn write_guarded_commit(
        &self,
        cmd: WriteCmd,
        fence: Arc<CommitFence>,
        authority: Option<ForkAuthority>,
    ) -> Result<ForkOutcome> {
        let (ack, done) = oneshot::channel();
        self.inner
            .sender()?
            .send(Msg::Fork {
                op: cmd.prepare(Timestamp::now())?,
                authority,
                fence,
                ack,
            })
            .await
            .map_err(|_| StoreError::Closed)?;
        done.await.map_err(|_| StoreError::Closed)?
    }

    async fn submit(&self, op: Op) -> Result<WriteOutcome> {
        let (ack, done) = oneshot::channel();
        self.inner
            .sender()?
            .send(Msg::Write { op, ack: Some(ack) })
            .await
            .map_err(|_| StoreError::Closed)?;
        done.await.map_err(|_| StoreError::Closed)?
    }

    #[cfg(test)]
    pub(crate) async fn submit_prepared_for_test(&self, op: Op) -> Result<WriteOutcome> {
        self.submit(op).await
    }

    /// Queues `cmd` without waiting for the commit, awaiting queue space
    /// (backpressure). Failures of the command itself are only logged.
    ///
    /// # Errors
    /// Encoding errors, or [`StoreError::Closed`].
    pub async fn write_nowait(&self, cmd: WriteCmd) -> Result<()> {
        let op = cmd.prepare(Timestamp::now())?;
        self.inner
            .sender()?
            .send(Msg::Write { op, ack: None })
            .await
            .map_err(|_| StoreError::Closed)
    }

    /// Non-blocking [`write_nowait`](Self::write_nowait): never waits.
    ///
    /// # Errors
    /// [`StoreError::Full`] when the queue is at capacity (the command is
    /// dropped; clone it first if you need to retry), [`StoreError::Closed`]
    /// after shutdown, or an encoding error.
    pub fn try_write_nowait(&self, cmd: WriteCmd) -> Result<()> {
        let op = cmd.prepare(Timestamp::now())?;
        self.inner
            .sender()?
            .try_send(Msg::Write { op, ack: None })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => StoreError::Full,
                mpsc::error::TrySendError::Closed(_) => StoreError::Closed,
            })
    }

    /// Whether the write queue currently has at least `min_free` free slots.
    ///
    /// A hint for callers that can do something better than wait when the
    /// writer is behind (the session actors defer a streaming item's write
    /// instead of stalling their event loop): the answer can change before
    /// the caller sends. `false` after shutdown.
    #[must_use]
    pub fn has_room(&self, min_free: usize) -> bool {
        self.inner
            .tx
            .as_ref()
            .is_some_and(|tx| tx.capacity() >= min_free)
    }

    /// How busy the writer thread has been lately, in thousandths: time spent
    /// applying and committing over wall time, smoothed over about a second
    /// (0 once it has been idle for a moment). A batch still in flight counts
    /// as busy time, so a writer stuck in one (waiting for a lock, a stalled
    /// disk) reads as busy, not as idle.
    ///
    /// For callers that can write less when the writer is behind, such as
    /// the session actors stretching their write-behind interval; the answer
    /// can change before the caller acts on it.
    #[must_use]
    pub fn writer_load_permille(&self) -> u32 {
        self.inner.gauge.read()
    }

    /// Resolves once everything queued before this call is committed
    /// (a barrier for fire-and-forget writes).
    ///
    /// # Errors
    /// [`StoreError::Closed`] after shutdown.
    pub async fn flush(&self) -> Result<()> {
        self.write(WriteCmd::Batch(Vec::new())).await.map(|_| ())
    }

    // ---- reads -----------------------------------------------------------

    /// Runs `f` on a pooled read-only connection via `spawn_blocking`.
    ///
    /// Reads see the last committed state (WAL snapshot); a write acked before
    /// this call started is always visible.
    ///
    /// # Errors
    /// Whatever `f` returns, or [`StoreError::ReadTask`] if it panicked.
    pub async fn read<R, F>(&self, f: F) -> Result<R>
    where
        R: Send + 'static,
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
    {
        let lease = self.inner.readers.acquire().await?;
        tokio::task::spawn_blocking(move || f(lease.conn()?))
            .await
            .map_err(|e| StoreError::ReadTask(e.to_string()))?
    }

    /// Synchronous [`read`](Self::read) for non-async callers and tests. Blocks
    /// while all pooled connections are busy; do not call on a runtime worker.
    ///
    /// # Errors
    /// Whatever `f` returns.
    pub fn read_blocking<R>(&self, f: impl FnOnce(&Connection) -> Result<R>) -> Result<R> {
        let lease = self.inner.readers.acquire_blocking()?;
        f(lease.conn()?)
    }

    /// Reads a fork receipt without relying on the writer or pooled connections.
    ///
    /// # Errors
    /// Propagates connection and query errors.
    pub async fn fork_committed(&self, child: fleet_core::SessionId) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let conn = Connection::open_with_flags(
                &inner.path,
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            conn.busy_timeout(std::time::Duration::from_secs(1))?;
            crate::forks::committed(&conn, child)
        })
        .await
        .map_err(|error| StoreError::ReadTask(error.to_string()))?
    }

    // ---- lifecycle & observability -----------------------------------------

    /// Counters and queue depth.
    #[must_use]
    pub fn stats(&self) -> StoreStats {
        let (depth, cap) = self.inner.tx.as_ref().map_or((0, 0), |tx| {
            let cap = tx.max_capacity();
            (cap - tx.capacity(), cap)
        });
        self.inner.counters.snapshot(depth, cap)
    }

    /// Drains pending writes, commits, checkpoints the WAL and joins the
    /// writer thread. Other clones of this store start returning
    /// [`StoreError::Closed`] for writes; reads keep working.
    ///
    /// # Errors
    /// [`StoreError::Closed`] if the store was already closed.
    pub async fn close(self) -> Result<()> {
        let (done, wait) = oneshot::channel();
        self.inner
            .sender()?
            .send(Msg::Shutdown { done })
            .await
            .map_err(|_| StoreError::Closed)?;
        wait.await.map_err(|_| StoreError::Closed)?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            join_writer(&inner.writer);
        })
        .await
        .map_err(|e| StoreError::ReadTask(e.to_string()))
    }
}

/// Extends the WAL file to `bytes` (sparse), never shrinking it.
///
/// Best effort: a failure only costs what the pre-size avoids (file growth on
/// the append path; see `StoreConfig::wal_presize_bytes` for what it does and
/// does not save). Safe with SQLite: the log's validity comes from its header,
/// checksums and salts, never from the file's length, so bytes past the last
/// valid frame are ignored by recovery and overwritten by the writer (the same
/// state `journal_size_limit` leaves a restarted log in). Called once the
/// database is migrated, i.e. after any recovery of a log left by a crash.
///
/// **Why `set_len` cannot cut off committed frames.** It would if the file were
/// longer than `bytes` when it runs: it sets the length rather than raising it.
/// The check ("shorter than `bytes`") and the resize are two steps, so they run
/// under SQLite's write lock (an empty `BEGIN IMMEDIATE`, rolled back after).
/// Appending frames, restarting the log and truncating it all need that lock,
/// in this process and in any other that has the database open, so the length
/// the check saw is the length `set_len` replaces.
fn presize_wal(conn: &mut Connection, db: &Path, bytes: u64) {
    if bytes == 0 {
        return;
    }
    let mut name = db.as_os_str().to_owned();
    name.push("-wal");
    let wal = std::path::PathBuf::from(name);
    let guard = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(guard) => guard,
        Err(err) => {
            tracing::debug!(%err, "could not take the write lock to pre-size the WAL");
            return;
        }
    };
    let grown = (|| -> io::Result<()> {
        reject_database_alias(&wal)?;
        #[cfg(unix)]
        let file = std::fs::File::from(rustix::fs::open(
            &wal,
            rustix::fs::OFlags::WRONLY
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
        )?);
        #[cfg(not(unix))]
        let file = std::fs::OpenOptions::new().write(true).open(&wal)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::other("WAL must be a regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            if metadata.nlink() != 1 {
                return Err(io::Error::other("WAL must have exactly one hard link"));
            }
        }
        if metadata.len() < bytes {
            file.set_len(bytes)?;
        }
        Ok(())
    })();
    if let Err(err) = grown {
        tracing::debug!(%err, wal = %wal.display(), "could not pre-size the WAL");
    }
    // Nothing was written; dropping the guard rolls back and releases the lock.
    drop(guard);
}

#[derive(Debug)]
pub(crate) struct DatabaseLock {
    file: std::fs::File,
}

impl Drop for DatabaseLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

#[derive(Clone, Copy)]
enum LockPurpose {
    Configure,
    Issuer,
}

impl LockPurpose {
    fn lock(self, file: &std::fs::File) -> io::Result<()> {
        use std::fs::TryLockError;

        let result = match self {
            Self::Configure => return file.lock(),
            Self::Issuer => file.try_lock(),
        };
        result.map_err(|error| match error {
            TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
            TryLockError::Error(error) => error,
        })
    }
}

impl DatabaseLock {
    fn acquire(path: &Path, purpose: LockPurpose) -> Result<Self> {
        let mut name = path.as_os_str().to_owned();
        name.push(match purpose {
            LockPurpose::Configure => ".open-lock",
            LockPurpose::Issuer => ".writer-lock",
        });
        let name = PathBuf::from(name);
        Self::acquire_file(&name, purpose).map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock {
                return StoreError::Refused("another broker holds the slot grant issuer".into());
            }
            StoreError::Io(io::Error::new(
                error.kind(),
                format!(
                    "cannot acquire store lock {}: {error}; stop all owners, preserve the existing lock and use a regular single-link lock owned by the current user",
                    name.display()
                ),
            ))
        })
    }

    fn acquire_file(name: &Path, purpose: LockPurpose) -> io::Result<Self> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, Mode, OFlags};

            let owned_regular = |metadata: &rustix::fs::Stat| {
                FileType::from_raw_mode(metadata.st_mode) == FileType::RegularFile
                    && metadata.st_uid == rustix::process::geteuid().as_raw()
                    && metadata.st_nlink == 1
            };
            // Do not open a known hardlink: closing it could drop SQLite locks.
            let before = match rustix::fs::statat(rustix::fs::CWD, name, AtFlags::SYMLINK_NOFOLLOW)
            {
                Ok(metadata) if owned_regular(&metadata) => Some(metadata),
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "lock must be a regular file owned by the current user with exactly one link",
                    ));
                }
                Err(error) if error == rustix::io::Errno::NOENT => None,
                Err(error) => return Err(error.into()),
            };
            let file = std::fs::File::from(rustix::fs::open(
                name,
                OFlags::RDWR
                    | OFlags::CREATE
                    | OFlags::CLOEXEC
                    | OFlags::NOFOLLOW
                    | OFlags::NONBLOCK,
                Mode::RUSR | Mode::WUSR,
            )?);
            let opened = rustix::fs::fstat(&file)?;
            if !owned_regular(&opened)
                || before.is_some_and(|before| {
                    before.st_dev != opened.st_dev || before.st_ino != opened.st_ino
                })
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lock path or ownership changed before opening",
                ));
            }
            purpose.lock(&file)?;
            // A waiter may have acquired a displaced shared-root lock inode.
            let locked = rustix::fs::fstat(&file)?;
            let named = rustix::fs::statat(rustix::fs::CWD, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if !owned_regular(&locked)
                || !owned_regular(&named)
                || locked.st_dev != named.st_dev
                || locked.st_ino != named.st_ino
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lock path or ownership changed during acquisition",
                ));
            }
            Ok(Self { file })
        }
        #[cfg(not(unix))]
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(name)?;
            purpose.lock(&file)?;
            Ok(Self { file })
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, reason = "test assertions")]

    use std::sync::Arc;
    use std::time::Duration;

    use fleet_core::SessionId;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use tokio::sync::oneshot;
    use tokio::time::{Instant, timeout};

    use crate::forks::CommitFence;
    use crate::readpool::ReadPool;
    use crate::{Page, SessionFilter, Store, StoreConfig, sessions};

    #[tokio::test]
    async fn transcript_preparations_leave_a_reader_for_session_lists() {
        let wait = Duration::from_secs(5);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet.db");
        let mut store = Store::open(&path, StoreConfig::default()).unwrap();
        let paused_reader = || {
            let mut conn = Store::open_read_only(&path).unwrap().unwrap();
            let (entered, preparing) = oneshot::channel();
            let (resume, paused) = std::sync::mpsc::channel();
            let mut entered = Some(entered);
            conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                if matches!(
                    ctx.action,
                    AuthAction::Read {
                        table_name: "items",
                        ..
                    }
                ) && let Some(entered) = entered.take()
                {
                    let _ = entered.send(());
                    let _ = paused.recv();
                }
                Authorization::Allow
            }))
            .unwrap();
            (conn, preparing, resume)
        };
        let (first_reader, first_entered, first_resume) = paused_reader();
        let (second_reader, _second_entered, second_resume) = paused_reader();
        Arc::get_mut(&mut store.inner).unwrap().readers =
            ReadPool::new(vec![second_reader, first_reader]);
        let other_store = store.clone();
        let list =
            || store.read(|conn| sessions::list(conn, &SessionFilter::default(), &Page::default()));
        let fence = Arc::new(CommitFence::new(Instant::now() + wait));
        let mut first = Box::pin(store.prepare_transcript_copy(
            SessionId::new(),
            SessionId::new(),
            None,
            Some(Arc::clone(&fence)),
        ));
        assert!(futures::poll!(&mut first).is_pending());
        timeout(wait, first_entered).await.unwrap().unwrap();

        let mut second = Box::pin(other_store.prepare_transcript_copy(
            SessionId::new(),
            SessionId::new(),
            None,
            None,
        ));
        assert!(futures::poll!(&mut second).is_pending());
        timeout(wait, list())
            .await
            .expect("a queued preparation must leave a reader for the list")
            .unwrap();

        assert!(fence.abort());
        drop(first);
        assert!(futures::poll!(&mut second).is_pending());
        timeout(wait, list())
            .await
            .expect("a cancelled preparation still in SQLite must retain the slot")
            .unwrap();

        first_resume.send(()).unwrap();
        second_resume.send(()).unwrap();
        timeout(wait, second)
            .await
            .expect("the cancelled preparation must release the slot")
            .unwrap();
    }
}
