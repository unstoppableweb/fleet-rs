//! [`Store`]: open/migrate, the write front door, the read pool, shutdown.

use std::io;
use std::panic::Location;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Instant;

use fleet_core::{SessionId, Timestamp, TurnId};
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::checkpoint::{Checkpointer, Policy, WriteTxn};
use crate::config::{Counters, StoreConfig, StoreStats};
use crate::copy::Copier;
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
    copier: Copier,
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

#[cfg(windows)]
const FILE_GENERIC_WRITE: u32 = 0x0012_0116;

#[cfg(windows)]
fn is_reparse_error(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::PermissionDenied
        && error.raw_os_error().is_none()
        && error
            .get_ref()
            .is_some_and(|source| source.to_string() == "reparse point")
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
    if exists || create_parent {
        reject_database_sidecar_aliases(&path)?;
    }
    Ok((path, exists))
}

#[cfg(windows)]
const SIDECAR_RETRY_BUDGET: std::time::Duration = fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;

#[cfg(windows)]
fn is_transient_sidecar_error(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(5 | 32))
}

#[cfg(windows)]
fn check_sidecar_with_retry(
    budget: std::time::Duration,
    mut pause: impl FnMut(std::time::Duration),
    mut check: impl FnMut() -> io::Result<bool>,
) -> io::Result<()> {
    let deadline = std::time::Instant::now() + budget;
    let mut delay_ms = 0u64;
    loop {
        match check() {
            Ok(_) => return Ok(()),
            Err(error) if is_transient_sidecar_error(&error) => {
                let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now())
                else {
                    return Err(error);
                };
                if remaining.is_zero() {
                    return Err(error);
                }
                if delay_ms == 0 {
                    std::thread::yield_now();
                    delay_ms = 1;
                } else {
                    let step = std::time::Duration::from_millis(delay_ms).min(remaining);
                    pause(step);
                    delay_ms = (delay_ms * 2).min(25);
                }
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(unix)]
const UNIX_SIDECAR_ZERO_LINK_RETRIES: usize = 8;

fn refuse_database_alias(path: &Path, reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "refusing database {}: {reason}; stop all owners and use a regular database file with a single link at one store location",
            path.display()
        ),
    )
}

#[cfg(unix)]
enum UnixAliasOutcome {
    Valid,
    Unlinked,
}

#[cfg(unix)]
fn inspect_unix_path(path: &Path) -> io::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
fn check_unix_alias_metadata(
    path: &Path,
    metadata: &std::fs::Metadata,
) -> io::Result<UnixAliasOutcome> {
    use std::os::unix::fs::MetadataExt as _;

    if metadata.file_type().is_symlink() {
        return Err(refuse_database_alias(
            path,
            "the database leaf is a symbolic link",
        ));
    }
    if !metadata.is_file() {
        return Err(refuse_database_alias(
            path,
            "the database leaf is not a regular file",
        ));
    }
    match metadata.nlink() {
        1 => Ok(UnixAliasOutcome::Valid),
        0 => Ok(UnixAliasOutcome::Unlinked),
        _ => Err(refuse_database_alias(
            path,
            "the database must have exactly one hard link",
        )),
    }
}

#[cfg(unix)]
fn check_unix_sidecar_with_retry(
    path: &Path,
    max_attempts: usize,
    mut inspect: impl FnMut(&Path) -> io::Result<Option<std::fs::Metadata>>,
) -> io::Result<()> {
    for _ in 0..max_attempts {
        let Some(metadata) = inspect(path)? else {
            return Ok(());
        };
        match check_unix_alias_metadata(path, &metadata)? {
            UnixAliasOutcome::Valid => return Ok(()),
            UnixAliasOutcome::Unlinked => {}
        }
    }
    Err(refuse_database_alias(
        path,
        "the database must have exactly one hard link",
    ))
}

#[cfg(unix)]
fn reject_unix_sidecar_alias(path: &Path) -> io::Result<()> {
    check_unix_sidecar_with_retry(path, UNIX_SIDECAR_ZERO_LINK_RETRIES, inspect_unix_path)
}

fn reject_database_sidecar_aliases(path: &Path) -> io::Result<()> {
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        let sidecar_path = Path::new(&sidecar);
        #[cfg(windows)]
        check_sidecar_with_retry(SIDECAR_RETRY_BUDGET, std::thread::sleep, || {
            reject_database_alias(sidecar_path)
        })?;
        #[cfg(unix)]
        reject_unix_sidecar_alias(sidecar_path)?;
        #[cfg(not(any(unix, windows)))]
        {
            let _ = reject_database_alias(sidecar_path)?;
        }
    }
    Ok(())
}

#[cfg(all(test, windows))]
thread_local! {
    static FORCE_FOREIGN_OWNER: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(windows)]
fn verify_database_file_owner(file: &std::fs::File, path: &Path) -> io::Result<()> {
    #[cfg(test)]
    let forced = FORCE_FOREIGN_OWNER.with(|slot| slot.borrow().as_deref() == Some(path));
    #[cfg(not(test))]
    let forced = false;
    let res = if forced {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "owned by another principal",
        ))
    } else {
        fleet_core::win_ipc_acl::verify_handle_owner_current_user(file)
    };
    res.map_err(|err| {
        let remedy = if err.kind() == io::ErrorKind::PermissionDenied {
            "; the person must stop Fleet and take ownership of fleet.db and -wal/-shm as the current user, or move the data folder to a user-owned directory"
        } else {
            ""
        };
        io::Error::new(
            err.kind(),
            format!("refusing database path {}: {err}{remedy}", path.display()),
        )
    })
}

fn reject_database_alias(path: &Path) -> io::Result<bool> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let refuse = |reason: &str| refuse_database_alias(path, reason);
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
    #[cfg(windows)]
    {
        use fleet_core::win_fs;

        let file = match win_fs::retry_sharing_with(
            || {
                win_fs::open_file_walk_no_follow(
                    path,
                    win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE,
                    win_fs::SHARE_ALL,
                )
            },
            |_| {},
        ) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::IsADirectory => {
                return Err(refuse("the database leaf is not a regular file"));
            }
            Err(error) if is_reparse_error(&error) => {
                return Err(refuse("the database path crosses a reparse point"));
            }
            Err(error) => return Err(error),
        };
        let identity = win_fs::file_identity(&file)?;
        if identity.is_reparse_point() {
            return Err(refuse("the database leaf is a reparse point"));
        }
        if identity.is_dir() {
            return Err(refuse("the database leaf is not a regular file"));
        }
        if identity.links != 1 {
            return Err(refuse("the database must have exactly one hard link"));
        }
        verify_database_file_owner(&file, path)?;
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
    /// and hardlink aliases are refused. Stop all owners before restoring or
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
        reject_database_sidecar_aliases(&path)?;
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
        // Under the issuer lock: no other daemon makes a copy now.
        let _ = store.inner.copier.clean();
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
        reject_database_sidecar_aliases(path)?;
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        reject_database_alias(path)?;
        reject_database_sidecar_aliases(path)?;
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
        crate::plugins::register_selection_check(&conn)?;
        if steps.len() >= migrate::PERSON_WAKE_VERSION {
            crate::broker_delivery::prune_person_wakes(&conn, None)?;
        }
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

        let readers = ReadPool::new(readers).watch();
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
                readers,
                fork_preparation: Arc::new(Semaphore::new(1)),
                copier: Copier {
                    db: path.to_path_buf(),
                    counters: Arc::clone(&counters),
                    ..Copier::default()
                },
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

    pub async fn update_project_selection(
        &self,
        project: fleet_core::ProjectId,
        record: &fleet_core::plugins::SelectionRecord,
    ) -> Result<Vec<SessionId>> {
        let affected = Arc::new(Mutex::new(Vec::new()));
        self.submit(Op::UpdatePluginSelection {
            scope: crate::SelectionScope::Project(project),
            data: serde_json::to_string(record)?,
            updated_at: Timestamp::now().as_millis(),
            required: true,
            affected: Some(Arc::clone(&affected)),
        })
        .await?;
        Ok(std::mem::take(&mut *affected.lock()))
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
    #[track_caller]
    pub fn read<R, F>(&self, f: F) -> impl Future<Output = Result<R>> + Send
    where
        R: Send + 'static,
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
    {
        let ask = (Instant::now(), Location::caller());
        async move {
            let lease = self.inner.readers.acquire(ask).await?;
            tokio::task::spawn_blocking(move || f(lease.conn()?))
                .await
                .map_err(|e| StoreError::ReadTask(e.to_string()))?
        }
    }

    /// Synchronous [`read`](Self::read) for non-async callers and tests. Blocks
    /// while all pooled connections are busy; do not call on a runtime worker.
    ///
    /// # Errors
    /// Whatever `f` returns.
    #[track_caller]
    pub fn read_blocking<R>(&self, f: impl FnOnce(&Connection) -> Result<R>) -> Result<R> {
        let ask = (Instant::now(), Location::caller());
        let lease = self.inner.readers.acquire_blocking(ask)?;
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

    /// The copy of the database. [`Self::close`] ends one that runs.
    pub fn copier(&self) -> &Copier {
        &self.inner.copier
    }

    /// Drains pending writes, commits, checkpoints the WAL and joins the
    /// writer thread. Other clones of this store start returning
    /// [`StoreError::Closed`] for writes; reads keep working.
    ///
    /// # Errors
    /// [`StoreError::Closed`] if the store was already closed.
    pub async fn close(self) -> Result<()> {
        // First: the view of a copy would block the final checkpoint.
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.copier().end())
            .await
            .map_err(|e| StoreError::ReadTask(e.to_string()))?;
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
fn open_wal_for_presize(wal: &Path) -> io::Result<std::fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;

        let file = std::fs::File::from(rustix::fs::open(
            wal,
            rustix::fs::OFlags::WRONLY
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::other("WAL must be a regular file"));
        }
        if metadata.nlink() != 1 {
            return Err(io::Error::other("WAL must have exactly one hard link"));
        }
        Ok(file)
    }
    #[cfg(windows)]
    {
        use fleet_core::win_fs;

        let file = win_fs::open_file_walk_no_follow(
            wal,
            FILE_GENERIC_WRITE | win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
            win_fs::SHARE_ALL,
        )?;
        let identity = win_fs::file_identity(&file)?;
        if identity.is_reparse_point() || identity.is_dir() {
            return Err(io::Error::other("WAL must be a regular file"));
        }
        if identity.links != 1 {
            return Err(io::Error::other("WAL must have exactly one hard link"));
        }
        Ok(file)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let file = std::fs::OpenOptions::new().write(true).open(wal)?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("WAL must be a regular file"));
        }
        Ok(file)
    }
}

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
        let file = open_wal_for_presize(&wal)?;
        if file.metadata()?.len() < bytes {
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

#[cfg(windows)]
fn verify_private_lock_handle(
    file: &std::fs::File,
) -> io::Result<fleet_core::win_fs::StableFileId> {
    fleet_core::win_ipc_acl::verify_private_handle(file, false)?;
    let identity = fleet_core::win_fs::file_identity(file)?;
    if identity.links != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "lock must be a regular file owned by the current user with exactly one link",
        ));
    }
    identity.stable_id()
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
        #[cfg(windows)]
        {
            use fleet_core::{win_fs, win_ipc_acl};

            let probe_access =
                win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
            // Verify any existing lock file without write-data access and apply
            // the protected owner-only DACL in place when its DACL is inherited.
            let before = win_ipc_acl::ensure_private_existing_file(name)?;
            let file = win_ipc_acl::open_private_file(name, true)?;
            let opened_id = verify_private_lock_handle(&file)?;
            if before.is_some_and(|before| before != opened_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lock path or ownership changed before opening",
                ));
            }
            purpose.lock(&file)?;
            let guard = Self { file };
            let locked_id = verify_private_lock_handle(&guard.file)?;
            let named = win_fs::retry_sharing_with(
                || win_fs::open_file_walk_no_follow(name, probe_access, win_fs::SHARE_ALL),
                |_| {},
            )?;
            let named_id = verify_private_lock_handle(&named)?;
            if locked_id != named_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lock path or ownership changed during acquisition",
                ));
            }
            Ok(guard)
        }
        #[cfg(not(any(unix, windows)))]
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

    #[tokio::test]
    async fn a_full_read_pool_is_logged_once_and_once_when_it_ends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet.db");
        let mut store = Store::open(&path, StoreConfig::default()).unwrap();
        // This pool has no watch thread: only the test looks, at made times.
        let reader = Store::open_read_only(&path).unwrap().unwrap();
        Arc::get_mut(&mut store.inner).unwrap().readers = ReadPool::new(vec![reader]);
        let gate = Arc::new(std::sync::Barrier::new(2));
        let held = Arc::clone(&gate);
        let mut logged = None;
        let (now, hour) = (std::time::Instant::now(), Duration::from_secs(3600));
        let mut look = |after| store.inner.readers.look(now + after, &mut logged);
        let place = format!("store.rs:{}:", line!() + 1);
        let mut holder = Box::pin(store.read(move |_| Ok((held.wait(), held.wait()))));
        assert!(futures::poll!(&mut holder).is_pending());
        gate.wait();
        let alone = look(hour);
        let mut waiter = Box::pin(store.read(|_| Ok(())));
        assert!(futures::poll!(&mut waiter).is_pending());
        let seen = [look(Duration::ZERO), look(hour), look(hour)];
        gate.wait(); // Before any assertion: the closure blocks a thread.
        holder.await.unwrap();
        waiter.await.unwrap();
        assert_eq!(alone, None, "no caller waits");
        let [None, Some(line), None] = &seen else {
            panic!("one line, after the limit: {seen:?}")
        };
        assert!(line.starts_with("read pool full: 1 wait;"), "{line}");
        assert!(line.contains(&place), "{line} {place}");
        let end = look(hour).unwrap();
        assert!(end.starts_with("read pool was full for "), "{end}");
        assert_eq!(look(hour), None);
    }
}

#[cfg(all(test, windows))]
#[allow(clippy::unwrap_used, reason = "Windows store path and lock tests")]
mod win_tests {
    use fleet_core::{win_fs, win_ipc_acl};

    use super::{
        DatabaseLock, LockPurpose, check_sidecar_with_retry, open_wal_for_presize,
        reject_database_alias, reject_database_sidecar_aliases,
    };

    fn allow_priv(res: std::io::Result<()>) -> bool {
        match res {
            Ok(()) => true,
            Err(error) if error.raw_os_error() == Some(1314) => false,
            Err(error) => panic!("symlink failed: {error}"),
        }
    }

    #[test]
    fn alias_and_wal_presize_reject_hardlinks_and_reparse_ancestors() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fleet.db");
        assert!(!reject_database_alias(&db).unwrap());
        std::fs::write(&db, b"db").unwrap();
        assert!(reject_database_alias(&db).unwrap());

        let db_hl = dir.path().join("alias.db");
        std::fs::hard_link(&db, &db_hl).unwrap();
        assert_eq!(
            reject_database_alias(&db_hl).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        std::fs::remove_file(&db_hl).unwrap();

        let wal = dir.path().join("fleet.db-wal");
        std::fs::write(&wal, b"wal").unwrap();
        open_wal_for_presize(&wal).unwrap().set_len(8192).unwrap();
        assert_eq!(std::fs::metadata(&wal).unwrap().len(), 8192);
        let wal_hl = dir.path().join("wal.hl");
        std::fs::hard_link(&wal, &wal_hl).unwrap();
        assert!(open_wal_for_presize(&wal).is_err());
        std::fs::remove_file(&wal_hl).unwrap();

        let wal_sym = dir.path().join("wal.sym");
        if allow_priv(std::os::windows::fs::symlink_file(&wal, &wal_sym)) {
            assert!(open_wal_for_presize(&wal_sym).is_err());
        }
        let real_dir = dir.path().join("real");
        std::fs::create_dir(&real_dir).unwrap();
        std::fs::write(real_dir.join("inner.db"), b"db").unwrap();
        std::fs::write(real_dir.join("inner.db-wal"), b"wal").unwrap();
        let dir_link = dir.path().join("dir-link");
        if allow_priv(std::os::windows::fs::symlink_dir(&real_dir, &dir_link)) {
            assert_eq!(
                reject_database_alias(&dir_link.join("inner.db"))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::InvalidInput
            );
            assert!(open_wal_for_presize(&dir_link.join("inner.db-wal")).is_err());
        }
    }

    #[test]
    fn database_lock_enforces_private_single_link_without_altering_parent_dacl() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("plain-store");
        std::fs::create_dir(&store_dir).unwrap();
        let check_dir = || {
            win_ipc_acl::verify_private_handle(
                &win_fs::open_dir_walk_no_follow(&store_dir).unwrap(),
                true,
            )
        };
        assert!(check_dir().is_err());

        let lock_path = store_dir.join("fleet.db.open-lock");
        let lock = DatabaseLock::acquire_file(&lock_path, LockPurpose::Issuer).unwrap();
        win_ipc_acl::verify_private_handle(&lock.file, false).unwrap();
        assert_eq!(
            DatabaseLock::acquire_file(&lock_path, LockPurpose::Issuer)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::WouldBlock
        );
        drop(lock);
        assert!(check_dir().is_err());
        drop(DatabaseLock::acquire_file(&lock_path, LockPurpose::Configure).unwrap());

        let alias = store_dir.join("lock-alias");
        std::fs::hard_link(&lock_path, &alias).unwrap();
        assert!(DatabaseLock::acquire_file(&lock_path, LockPurpose::Configure).is_err());
        std::fs::remove_file(&alias).unwrap();
        drop(DatabaseLock::acquire_file(&lock_path, LockPurpose::Configure).unwrap());

        let parent_link = dir.path().join("lock-parent-link");
        if allow_priv(std::os::windows::fs::symlink_dir(&store_dir, &parent_link)) {
            assert!(
                DatabaseLock::acquire_file(
                    &parent_link.join("fleet.db.open-lock"),
                    LockPurpose::Configure
                )
                .is_err()
            );
        }

        // Pre-existing inherited lock file inside a trusted store dir is updated in place.
        let inherited_lock = store_dir.join("inherited.writer-lock");
        std::fs::write(&inherited_lock, b"").unwrap();
        let acquired = DatabaseLock::acquire_file(&inherited_lock, LockPurpose::Issuer).unwrap();
        win_ipc_acl::verify_private_handle(&acquired.file, false).unwrap();
        drop(acquired);
        assert!(check_dir().is_err());
    }

    #[test]
    fn sidecar_retry_recovers_delete_pending_revalidates_and_rejects_persistent_denied() {
        use std::io;
        use std::time::Duration;

        // Deterministic seam: transient 5/32 retries until gone, valid, or alias error.
        let mut seq = [
            Err(io::Error::from_raw_os_error(5)),
            Err(io::Error::from_raw_os_error(32)),
            Ok(false),
        ]
        .into_iter();
        check_sidecar_with_retry(Duration::from_millis(50), |_| {}, || seq.next().unwrap())
            .unwrap();

        let mut alias_after_pending = [
            Err(io::Error::from_raw_os_error(5)),
            Err(io::Error::new(io::ErrorKind::InvalidInput, "hardlink")),
        ]
        .into_iter();
        let err = check_sidecar_with_retry(
            Duration::from_millis(50),
            |_| {},
            || alias_after_pending.next().unwrap(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // Non-transient alias error is not retried.
        let mut calls = 0usize;
        let err = check_sidecar_with_retry(
            Duration::from_millis(50),
            |_| {},
            || {
                calls += 1;
                Err(io::Error::new(io::ErrorKind::InvalidInput, "reparse"))
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(calls, 1);

        // Persistent os error 5 (unreadable ACL) fails once the retry budget elapses.
        let err = check_sidecar_with_retry(Duration::from_millis(5), std::thread::sleep, || {
            Err(io::Error::from_raw_os_error(5))
        })
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(5));

        // Real NTFS delete-pending sidecar through the production entry point.
        {
            use std::os::windows::fs::OpenOptionsExt as _;

            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("fleet.db");
            let wal = dir.path().join("fleet.db-wal");
            std::fs::write(&wal, b"old-wal").unwrap();
            let hold = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(win_fs::SHARE_ALL)
                .open(&wal)
                .unwrap();
            drop(
                std::fs::OpenOptions::new()
                    .access_mode(win_fs::DELETE)
                    .share_mode(win_fs::SHARE_ALL)
                    .custom_flags(0x0400_0000)
                    .open(&wal)
                    .unwrap(),
            );
            assert_eq!(
                reject_database_alias(&wal).unwrap_err().raw_os_error(),
                Some(5)
            );
            let releaser = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(15));
                drop(hold);
            });
            reject_database_sidecar_aliases(&db).unwrap();
            releaser.join().unwrap();
            assert!(!wal.exists());
        }

        // Real NTFS delete-pending followed synchronously by regular vs hardlink replacement.
        for outcome in ["regular", "hardlink"] {
            use std::os::windows::fs::OpenOptionsExt as _;

            let dir = tempfile::tempdir().unwrap();
            let wal = dir.path().join("fleet.db-wal");
            let foreign = dir.path().join("foreign-wal");
            std::fs::write(&wal, b"old-wal").unwrap();
            std::fs::write(&foreign, b"foreign").unwrap();
            let mut hold = Some(
                std::fs::OpenOptions::new()
                    .read(true)
                    .share_mode(win_fs::SHARE_ALL)
                    .open(&wal)
                    .unwrap(),
            );
            drop(
                std::fs::OpenOptions::new()
                    .access_mode(win_fs::DELETE)
                    .share_mode(win_fs::SHARE_ALL)
                    .custom_flags(0x0400_0000)
                    .open(&wal)
                    .unwrap(),
            );
            assert_eq!(
                reject_database_alias(&wal).unwrap_err().raw_os_error(),
                Some(5)
            );

            let res = check_sidecar_with_retry(
                Duration::from_millis(100),
                |_| {
                    if let Some(h) = hold.take() {
                        drop(h);
                        match outcome {
                            "regular" => std::fs::write(&wal, b"new-wal").unwrap(),
                            "hardlink" => std::fs::hard_link(&foreign, &wal).unwrap(),
                            _ => unreachable!("unknown replacement kind"),
                        }
                    }
                },
                || reject_database_alias(&wal),
            );
            assert!(hold.is_none());
            match outcome {
                "regular" => res.unwrap(),
                "hardlink" => assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput),
                _ => unreachable!("unknown replacement kind"),
            }
        }
    }

    #[test]
    fn database_and_wal_owner_mismatch_is_refused() {
        struct OwnerGuard;
        impl Drop for OwnerGuard {
            fn drop(&mut self) {
                super::FORCE_FOREIGN_OWNER.with(|slot| *slot.borrow_mut() = None);
            }
        }
        let set_foreign = |target: &std::path::Path| {
            super::FORCE_FOREIGN_OWNER.with(|slot| *slot.borrow_mut() = Some(target.to_path_buf()));
            OwnerGuard
        };

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fleet.db");
        let store = crate::Store::open(&db, crate::StoreConfig::default()).unwrap();
        drop(store);
        assert!(crate::Store::open_read_only(&db).unwrap().is_some());

        let canon_db = std::fs::canonicalize(dir.path()).unwrap().join("fleet.db");
        let canon_wal = canon_db.with_file_name("fleet.db-wal");
        let canon_shm = canon_db.with_file_name("fleet.db-shm");
        std::fs::write(&canon_wal, b"wal-data").unwrap();
        std::fs::write(&canon_shm, b"shm-data").unwrap();
        assert!(reject_database_alias(&canon_db).unwrap());
        reject_database_sidecar_aliases(&canon_db).unwrap();

        for target in [&canon_db, &canon_wal, &canon_shm] {
            let _g = set_foreign(target);
            for err in [
                crate::Store::open(&db, crate::StoreConfig::default()).unwrap_err(),
                crate::Store::open_read_only(&db).unwrap_err(),
            ] {
                assert!(
                    matches!(&err, crate::StoreError::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied),
                    "expected PermissionDenied for {}: {err:?}",
                    target.display()
                );
                let text = err.to_string();
                assert!(text.contains(&target.display().to_string()));
                assert!(
                    text.contains("take ownership") && text.contains("user-owned directory"),
                    "missing owner remedy in: {text}"
                );
            }
        }
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used, reason = "Unix store sidecar alias tests")]
mod unix_tests {
    use std::io;
    use std::os::unix::fs::{MetadataExt as _, symlink};

    use super::{
        UNIX_SIDECAR_ZERO_LINK_RETRIES, check_unix_sidecar_with_retry, inspect_unix_path,
        reject_database_sidecar_aliases,
    };

    #[test]
    fn sidecar_zero_link_recheck_handles_removal_replacement_and_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fleet.db");
        let wal = dir.path().join("fleet.db-wal");
        let foreign = dir.path().join("foreign-wal");
        std::fs::write(&db, b"db").unwrap();
        std::fs::write(&foreign, b"foreign").unwrap();

        // Keep an unlinked sidecar descriptor open so its metadata reports zero links.
        std::fs::write(&wal, b"old-wal").unwrap();
        let unlinked = std::fs::File::open(&wal).unwrap();
        std::fs::remove_file(&wal).unwrap();
        assert_eq!(unlinked.metadata().unwrap().nlink(), 0);

        let run_after_zero_link = |sidecar: &std::path::Path| {
            let mut first = true;
            check_unix_sidecar_with_retry(sidecar, UNIX_SIDECAR_ZERO_LINK_RETRIES, |p| {
                if first {
                    first = false;
                    Ok(Some(unlinked.metadata()?))
                } else {
                    inspect_unix_path(p)
                }
            })
        };

        // Zero-link observation followed by absence succeeds.
        run_after_zero_link(&wal).unwrap();

        // Zero-link observation followed by a regular replacement file succeeds.
        std::fs::write(&wal, b"new-wal").unwrap();
        run_after_zero_link(&wal).unwrap();
        reject_database_sidecar_aliases(&db).unwrap();

        // Zero-link observation followed by a hardlink replacement is refused.
        std::fs::remove_file(&wal).unwrap();
        std::fs::hard_link(&foreign, &wal).unwrap();
        assert_eq!(
            run_after_zero_link(&wal).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        // Direct sidecar check on a multi-link regular file is also refused.
        assert_eq!(
            reject_database_sidecar_aliases(&db).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        // Zero-link observation followed by a symlink replacement is refused.
        std::fs::remove_file(&wal).unwrap();
        symlink(&foreign, &wal).unwrap();
        assert_eq!(
            run_after_zero_link(&wal).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        std::fs::remove_file(&wal).unwrap();

        // Repeated zero-link observations past the retry limit fail closed.
        let mut attempts = 0usize;
        let err = check_unix_sidecar_with_retry(&wal, 3, |_| {
            attempts += 1;
            Ok(Some(unlinked.metadata()?))
        })
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(attempts, 3);
    }
}
