//! The dedicated writer thread: drains the bounded command queue, groups
//! compatible writes into transactions, and acks callers after commit.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, debug_span, field, warn};

use crate::acp_lifecycle;
use crate::broker_delivery::DeliveryTransaction;
use crate::checkpoint::{Checkpointer, WriteTxn};
use crate::config::{Counters, Phases};
use crate::error::{Result, StoreError};
use crate::forks::{CommitFence, ForkAuthority};
use crate::load::{LoadGauge, Utilization};
use crate::ops::{ItemSeqs, Op, WriteOutcome};
use crate::slot_reservation::ReservationAuthority;
use crate::store::DatabaseLock;

/// Completion channel of an acked write.
pub(crate) type Ack = oneshot::Sender<Result<WriteOutcome>>;

#[derive(Debug)]
pub(crate) struct ForkOutcome {
    pub(crate) write: WriteOutcome,
    pub(crate) repair: Option<Box<crate::dispatch_repair::Commit>>,
}

/// What travels over the queue.
#[derive(Debug)]
pub(crate) enum Msg {
    /// Apply `op`; `ack` is `None` for fire-and-forget submissions.
    Write { op: Op, ack: Option<Ack> },
    Fork {
        op: Op,
        authority: Option<ForkAuthority>,
        fence: Arc<CommitFence>,
        ack: oneshot::Sender<Result<ForkOutcome>>,
    },
    /// Commit everything before this message, checkpoint the WAL and stop.
    Shutdown { done: oneshot::Sender<()> },
}

pub(crate) struct Writer {
    pub(crate) conn: Connection,
    pub(crate) rx: mpsc::Receiver<Msg>,
    pub(crate) counters: Arc<Counters>,
    pub(crate) seqs: ItemSeqs,
    pub(crate) max_batch_ops: usize,
    pub(crate) max_batch_time: Duration,
    pub(crate) gauge: Arc<LoadGauge>,
    pub(crate) utilization: Utilization,
    /// Set while a write transaction is open (see [`WriteTxn`]).
    pub(crate) write_txn: Arc<WriteTxn>,
    /// Joined before the final checkpoint on every shutdown path.
    pub(crate) checkpointer: Checkpointer,
    pub(crate) reservation_authority: Option<ReservationAuthority>,
    pub(crate) _issuer_lock: Option<Arc<DatabaseLock>>,
}

type Entry = (Op, Option<Ack>);

/// How often (in drained messages) the clock is consulted while filling a batch.
const CLOCK_CHECK_EVERY: usize = 64;

/// Times `BEGIN IMMEDIATE` is tried again after the write lock stayed busy for a
/// whole busy timeout, before the batch is failed. Each try waits the busy
/// timeout again, so a lock held by someone else is waited for three timeouts
/// in all (15 s at the default) before the batch's commands are lost.
const BEGIN_RETRIES: u32 = 2;

impl Writer {
    /// Thread body. Returns when every sender is gone or after `Shutdown`.
    pub(crate) fn run(mut self) {
        #[cfg(test)]
        tests::install_fork_crash_hook(&mut self.conn);
        let mut batch: Vec<Entry> = Vec::with_capacity(self.max_batch_ops.min(4096));
        let mut shutdown: Option<oneshot::Sender<()>> = None;
        let mut next = None;

        loop {
            batch.clear();
            let Some(first) = next.take().or_else(|| self.rx.blocking_recv()) else {
                break;
            };
            match first {
                Msg::Write { op, ack } => batch.push((op, ack)),
                Msg::Fork {
                    op,
                    authority,
                    fence,
                    ack,
                } => {
                    let result = self.commit_fork(&op, authority.as_ref(), &fence);
                    fence.finish();
                    #[cfg(feature = "test-support")]
                    if fence.pause_at(crate::forks::CommitStage::LoseAcknowledgement) {
                        continue;
                    }
                    let _ = ack.send(result);
                    continue;
                }
                Msg::Shutdown { done } => shutdown = Some(done),
            }
            next = self.fill(&mut batch, &mut shutdown);

            self.commit_groups(&mut batch);
            if shutdown.is_some() {
                break;
            }
        }

        // A stop signal alone cannot interrupt a pass already holding SQLite's
        // checkpoint lock. TRUNCATE returns busy immediately against that lock,
        // so let the background connection leave before the final checkpoint.
        self.checkpointer.join();
        self.finish();
        if let Some(done) = shutdown {
            // The closer may have given up waiting; nothing to do about that.
            let _ = done.send(());
        }
    }

    /// Moves what is queued right now into `batch` (up to the batch limits).
    fn fill(
        &mut self,
        batch: &mut Vec<Entry>,
        shutdown: &mut Option<oneshot::Sender<()>>,
    ) -> Option<Msg> {
        let started = Instant::now();
        while shutdown.is_none() && batch.len() < self.max_batch_ops {
            match self.rx.try_recv() {
                Ok(Msg::Write { op, ack }) => batch.push((op, ack)),
                Ok(Msg::Shutdown { done }) => *shutdown = Some(done),
                Ok(fork @ Msg::Fork { .. }) => return Some(fork),
                Err(_) => break,
            }
            if batch.len().is_multiple_of(CLOCK_CHECK_EVERY)
                && started.elapsed() >= self.max_batch_time
            {
                break;
            }
        }
        None
    }

    fn commit_fork(
        &mut self,
        op: &Op,
        authority: Option<&ForkAuthority>,
        fence: &Arc<CommitFence>,
    ) -> Result<ForkOutcome> {
        let conn = &self.conn;
        if fence.aborted() {
            return Err(StoreError::Refused("fork copy was cancelled".into()));
        }
        begin_immediate(conn)?;
        let _txn = self.write_txn.open();
        let result = (|| {
            if authority.is_some_and(|authority| !authority.is_current()) {
                return Err(StoreError::GuardRefused);
            }
            let mut close_deadline = acp_lifecycle::CommitDeadline::default();
            let mut delivery = DeliveryTransaction::new(self.reservation_authority.as_ref());
            let write =
                apply_isolated(conn, &mut self.seqs, op, &mut close_deadline, &mut delivery)?;
            let repair = match op {
                Op::RepairDispatch(revision, attempt, uid, _) => {
                    Some(crate::dispatch_repair::commit_snapshot(
                        conn,
                        *revision,
                        *attempt,
                        *uid,
                        write.rows > 1,
                    )?)
                }
                _ => None,
            };
            #[cfg(feature = "test-support")]
            fence.pause_at(crate::forks::CommitStage::BeforeFinalAuthorityCheck);
            #[cfg(feature = "test-support")]
            fence.pause_at(crate::forks::CommitStage::BeforeClaim);
            ForkAuthority::claim(authority, fence)?;
            #[cfg(feature = "test-support")]
            fence.pause_at(crate::forks::CommitStage::AfterClaim);
            commit(conn, &close_deadline, &mut delivery)?;
            Ok(ForkOutcome { write, repair })
        })();
        if result.is_err() && !conn.is_autocommit() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        result
    }

    /// A command that can be refused at commit gets its own transaction,
    /// including any explicit caller batch it belongs to.
    fn commit_groups(&mut self, mut batch: &mut [Entry]) {
        while let Some(index) = batch.iter().position(|(op, _)| op.needs_commit_check()) {
            let (preceding, remaining) = batch.split_at_mut(index);
            self.commit_batch(preceding);
            let (checked, remaining) = remaining.split_at_mut(1);
            self.commit_batch(checked);
            batch = remaining;
        }
        self.commit_batch(batch);
    }

    /// Applies the batch in a single transaction and acks every command.
    fn commit_batch(&mut self, batch: &mut [Entry]) {
        if batch.is_empty() {
            return;
        }
        let started = Instant::now();
        let cpu_started = thread_cpu_micros();
        let size = batch.len();
        let span = debug_span!("store.batch", size, micros = field::Empty).entered();

        self.gauge.batch_started();
        let (results, phases) = self.apply_all(batch);
        self.gauge.batch_finished();
        let failed = results.iter().filter(|r| r.is_err()).count();

        let micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        if let Some(permille) = self
            .utilization
            .record(Instant::now(), Duration::from_micros(micros))
        {
            self.gauge.publish(permille);
        }
        let cpu = thread_cpu_micros().saturating_sub(cpu_started);
        self.counters
            .record_batch(size as u64, failed as u64, micros, phases, cpu);
        span.record("micros", micros);
        debug!(size, failed, micros, "committed batch");
        drop(span);

        for ((_, ack), result) in batch.iter_mut().zip(results) {
            match ack.take() {
                // A dropped receiver means the caller stopped waiting; the
                // write is durable regardless.
                Some(ack) => {
                    let _ = ack.send(result);
                }
                None => {
                    if let Err(err) = result {
                        warn!(%err, "unacked store write failed");
                    }
                }
            }
        }
    }

    /// Runs `BEGIN`, every command, `COMMIT`; returns one result per command.
    fn apply_all(&mut self, batch: &[Entry]) -> (Vec<Result<WriteOutcome>>, Phases) {
        let conn = &self.conn;
        let seqs = &mut self.seqs;
        let mut phases = Phases::default();
        let t0 = Instant::now();
        if let Err(err) = begin_immediate(conn) {
            return (fail_all(batch.len(), &StoreError::from(err)), phases);
        }
        // Open until this function returns: past `COMMIT` or `ROLLBACK`, however
        // it gets there.
        let _txn = self.write_txn.open();
        let t1 = Instant::now();
        phases.begin = micros_between(t0, t1);

        let mut results = Vec::with_capacity(batch.len());
        let mut txn_lost = None;
        let mut close_deadline = acp_lifecycle::CommitDeadline::default();
        let mut delivery = DeliveryTransaction::new(self.reservation_authority.as_ref());
        for (op, _) in batch {
            let mut command_deadline = acp_lifecycle::CommitDeadline::default();
            let result = apply_isolated(conn, seqs, op, &mut command_deadline, &mut delivery);
            if result.is_ok() && command_deadline.is_set() {
                debug_assert_eq!(batch.len(), 1);
                close_deadline = command_deadline;
            }
            if result.is_err() && conn.is_autocommit() {
                // SQLite rolled the whole transaction back (disk full, I/O
                // error...). Later statements would autocommit outside our
                // control, so stop and fail the batch.
                txn_lost = result.err();
                break;
            }
            results.push(result);
        }
        if let Some(cause) = txn_lost {
            return (fail_all(batch.len(), &cause), phases);
        }

        let t2 = Instant::now();
        phases.apply = micros_between(t1, t2);
        if let Err(err) = commit(conn, &close_deadline, &mut delivery) {
            // Best effort: leave no transaction open for the next batch.
            let _ = conn.execute_batch("ROLLBACK");
            if matches!(err, StoreError::Refused(_)) {
                debug_assert_eq!(batch.len(), 1);
                return (vec![Err(err)], phases);
            }
            return (fail_all(batch.len(), &err), phases);
        }
        phases.commit = micros_between(t2, Instant::now());
        (results, phases)
    }

    /// Final WAL checkpoint so the main file is self-contained after shutdown.
    ///
    /// Deliberately no `PRAGMA optimize`/`ANALYZE`: statistics make SQLite
    /// re-prepare statements on every bind, which the hot paths cannot afford.
    fn finish(&self) {
        let checkpoint: Result<(), rusqlite::Error> =
            self.conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        if let Err(err) = checkpoint {
            warn!(%err, "final WAL checkpoint failed");
        }
    }
}

/// Fails every command of a batch that could not be committed, keeping the
/// cause's class: a full disk stays [`StoreError::DiskFull`] (so callers can
/// tell it from a broken database); anything else is a failed commit.
fn fail_all(n: usize, cause: &StoreError) -> Vec<Result<WriteOutcome>> {
    let message = match cause {
        StoreError::DiskFull(m) | StoreError::CommitFailed(m) => m.clone(),
        other => other.to_string(),
    };
    let disk_full = cause.is_disk_full();
    (0..n)
        .map(|_| {
            Err(if disk_full {
                StoreError::DiskFull(message.clone())
            } else {
                StoreError::CommitFailed(message.clone())
            })
        })
        .collect()
}

fn micros_between(from: Instant, to: Instant) -> u64 {
    u64::try_from(to.saturating_duration_since(from).as_micros()).unwrap_or(u64::MAX)
}

/// CPU time (user + system) consumed so far by the calling thread, in
/// microseconds; 0 where the platform offers no per-thread CPU clock.
fn thread_cpu_micros() -> u64 {
    #[cfg(unix)]
    {
        let ts = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
        u64::try_from(ts.tv_sec)
            .unwrap_or(0)
            .saturating_mul(1_000_000)
            .saturating_add(u64::try_from(ts.tv_nsec).unwrap_or(0) / 1_000)
    }
    #[cfg(not(unix))]
    {
        0
    }
}

/// `BEGIN IMMEDIATE`, tried again (up to [`BEGIN_RETRIES`] times) when the write
/// lock stays busy past the busy timeout.
///
/// Failing here fails the whole batch, including the commands nobody waits for
/// (fire-and-forget item writes, a tool call's final version among them), which
/// are only logged. Nothing of the batch has been applied yet, so trying again
/// is free of side effects; the queue keeps filling meanwhile (backpressure,
/// as for any slow writer).
fn begin_immediate(conn: &Connection) -> rusqlite::Result<()> {
    let mut retries = 0;
    loop {
        match exec(conn, "BEGIN IMMEDIATE") {
            Err(err)
                if retries < BEGIN_RETRIES
                    && err.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) =>
            {
                retries += 1;
                warn!(%err, retries, "the store's write lock stayed busy; trying again");
            }
            done => return done,
        }
    }
}

fn exec(conn: &Connection, sql: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(sql)?.execute([]).map(|_| ())
}

/// Check deadlines and grants at entry to SQLite's COMMIT, after preparing it.
fn commit(
    conn: &Connection,
    close_deadline: &acp_lifecycle::CommitDeadline,
    delivery: &mut DeliveryTransaction<'_>,
) -> Result<()> {
    let mut statement = conn.prepare_cached("COMMIT")?;
    let input_deadline = delivery.input_deadline;
    let _reservations = delivery.lock_reservations()?;
    if close_deadline.is_set() {
        let result = close_deadline
            .wall
            .map_or(Ok(()), acp_lifecycle::check_close_deadline)
            .and_then(|()| {
                let now = Instant::now();
                #[cfg(test)]
                let now = tests::live_commit_clock(now);
                if close_deadline.live.is_some_and(|deadline| now >= deadline) {
                    return Err(acp_lifecycle::close_deadline_expired());
                }
                Ok(())
            });
        #[cfg(test)]
        tests::observe_commit_deadline(&result);
        result?;
    }
    crate::broker_delivery::check_input_deadline(input_deadline)?;
    statement.execute([])?;
    Ok(())
}

/// Applies one command so that its failure leaves no trace in the batch.
///
/// A single SQL statement is already atomic inside a transaction (SQLite
/// rolls back just that statement on a constraint error), so only
/// multi-statement commands need a savepoint.
fn apply_isolated(
    conn: &Connection,
    seqs: &mut ItemSeqs,
    op: &Op,
    close_deadline: &mut acp_lifecycle::CommitDeadline,
    delivery: &mut DeliveryTransaction<'_>,
) -> Result<WriteOutcome> {
    if !op.is_multi_statement() {
        return op
            .apply(conn, seqs, close_deadline, delivery)
            .map(|rows| WriteOutcome { rows });
    }
    exec(conn, "SAVEPOINT cmd")?;
    let mark = delivery.mark();
    match op.apply(conn, seqs, close_deadline, delivery) {
        Ok(rows) => {
            exec(conn, "RELEASE cmd")?;
            Ok(WriteOutcome { rows })
        }
        Err(err) => {
            // If the transaction itself is gone these fail too; the caller
            // detects that through `is_autocommit`.
            if exec(conn, "ROLLBACK TO cmd").is_ok() {
                delivery.rollback_to(mark);
            }
            let _ = exec(conn, "RELEASE cmd");
            Err(err)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "writer contract tests")]
mod tests {
    use std::cell::RefCell;
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};

    use fleet_core::model::{
        HarnessKind, HarnessRef, NativeRef, PermissionMode, Session, SessionState,
    };
    use fleet_core::{OperationId, SessionId, SessionSpeed, Timestamp};
    use rusqlite::hooks::{Action, AuthAction, AuthContext, Authorization};
    use uuid::Uuid;

    use super::{Arc, Connection, Duration, Instant};
    use crate::acp_lifecycle::{
        self, IdentityLookup, Namespace, NativeKey, NativeStore, OperationChange, OperationKind,
        OperationState,
    };
    use crate::ops::{GuardedOp, Op};
    use crate::{Store, StoreConfig, StoreError, WriteCmd, sessions};

    const CHILD_DB: &str = "FLEET_STORE_FORK_CRASH_TEST_DB";
    const EXIT_AFTER_INSERT: i32 = 73;

    thread_local! {
        static COMMIT_EXPIRY_WITNESS: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
        static LIVE_COMMIT_CLOCK: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    }

    pub(super) fn observe_commit_deadline(result: &crate::Result<()>) {
        COMMIT_EXPIRY_WITNESS.with(|slot| {
            if let Some(witness) = slot.take() {
                witness.store(result.is_err(), Ordering::Relaxed);
            }
        });
    }

    pub(super) fn live_commit_clock(now: Instant) -> Instant {
        LIVE_COMMIT_CLOCK.take().unwrap_or(now)
    }

    fn key(native_id: &str) -> NativeKey {
        NativeKey {
            namespace: Namespace {
                agent: "custom".into(),
                store: NativeStore::Primary,
            },
            native_id: native_id.into(),
        }
    }

    fn row(id: SessionId, key: &NativeKey) -> Session {
        let now = Timestamp::now();
        Session {
            pinned: false,
            open_questions: 0,
            focus: false,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: ".".into(),
            harness: HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some(key.namespace.agent.as_str().into()),
            },
            model: None,
            reasoning_effort: None,
            speed: SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "Synthetic fork session".into(),
            state: SessionState::Idle,
            native: NativeRef {
                id: Some(key.native_id.clone()),
                extra: serde_json::Value::Null,
            },
            created_at: now,
            last_active_at: now,
            tab_order: 0,
            hidden: false,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            last_turn: None,
            interrupted: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            native_sign_in: None,
            disable_native_subagents: None,
            checkout: None,
        }
    }

    pub(super) fn install_fork_crash_hook(conn: &mut Connection) {
        let Some(path) = std::env::var_os(CHILD_DB) else {
            return;
        };
        if conn.path().map(Path::new) != Some(Path::new(&path)) {
            return;
        }
        let inserted = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&inserted);
        conn.update_hook(Some(move |action, _: &str, table: &str, _| {
            if action == Action::SQLITE_INSERT && table == "sessions" {
                observed.store(true, Ordering::Relaxed);
            }
        }))
        .unwrap();
        conn.authorizer(Some(move |context: AuthContext<'_>| {
            if context.action
                == (AuthAction::Delete {
                    table_name: "acp_session_operations",
                })
                && inserted.load(Ordering::Relaxed)
            {
                std::process::exit(EXIT_AFTER_INSERT);
            }
            Authorization::Allow
        }))
        .unwrap();
    }

    #[tokio::test]
    async fn explicit_batch_cannot_commit_a_close_that_expires_after_apply() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let native_key = key("synthetic-batch-close");
        let owner = row(SessionId::new(), &native_key);
        let trailing = row(SessionId::new(), &key("synthetic-batch-trailing"));
        let attempt = OperationId::new();
        store
            .write(WriteCmd::UpsertSession(owner.clone()))
            .await
            .unwrap();
        let now = Timestamp::now();
        let deadline = Timestamp(now.as_millis() + 2_000);
        store
            .write(WriteCmd::ChangeAcpOperation {
                key: native_key.clone(),
                change: OperationChange::Begin {
                    session: owner.id,
                    generation: None,
                    attempt,
                    kind: OperationKind::Close,
                    reply_deadline: Some(deadline),
                },
            })
            .await
            .unwrap();
        let mut stopped = owner.clone();
        stopped.state = SessionState::Stopped;
        let finish = WriteCmd::FinishAcpClose {
            key: native_key.clone(),
            attempt,
            row: stopped,
            outcome: Ok(()),
        }
        .prepare(now)
        .unwrap();
        let commit_saw_expiry = Arc::new(AtomicBool::new(false));
        let witness = Arc::clone(&commit_saw_expiry);
        let trailing_write = Op::Guarded(Box::new(GuardedOp {
            op: WriteCmd::UpsertSession(trailing.clone())
                .prepare(now)
                .unwrap(),
            check: Box::new(move || {
                assert!(
                    Timestamp::now() < deadline,
                    "the close applied before expiry"
                );
                let bound = Instant::now() + Duration::from_secs(5);
                while Timestamp::now() < deadline {
                    assert!(Instant::now() < bound, "the reply deadline did not expire");
                    std::thread::sleep(Duration::from_millis(5));
                }
                COMMIT_EXPIRY_WITNESS.with(|slot| *slot.borrow_mut() = Some(Arc::clone(&witness)));
                true
            }),
        }));
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            store.submit_prepared_for_test(Op::Batch(vec![finish, trailing_write])),
        )
        .await
        .unwrap();
        assert!(
            commit_saw_expiry.load(Ordering::Relaxed),
            "the close must apply before expiry and be refused at commit: {result:?}"
        );
        assert!(
            matches!(&result, Err(StoreError::Refused(reason)) if reason == "ACP close reply deadline expired"),
            "the expired batch must not commit: {result:?}"
        );
        store
            .read_blocking(|conn| {
                assert_eq!(sessions::get(conn, owner.id)?.as_ref(), Some(&owner));
                assert_eq!(sessions::get(conn, trailing.id)?, None);
                let intent = acp_lifecycle::operation(conn, &native_key)?.unwrap();
                assert_eq!(intent.attempt, attempt);
                assert_eq!(intent.state, OperationState::Pending);
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn live_close_cutoff_is_checked_at_commit_entry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let native_key = key("synthetic-live-close");
        let owner = row(SessionId::new(), &native_key);
        let attempt = OperationId::new();
        let now = Timestamp::now();
        store
            .write(WriteCmd::UpsertSession(owner.clone()))
            .await
            .unwrap();
        store
            .write(WriteCmd::ChangeAcpOperation {
                key: native_key.clone(),
                change: OperationChange::Begin {
                    session: owner.id,
                    generation: None,
                    attempt,
                    kind: OperationKind::Close,
                    reply_deadline: Some(Timestamp(i64::MAX)),
                },
            })
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut stopped = owner.clone();
        stopped.state = SessionState::Stopped;
        let finish = WriteCmd::AcpCloseCommitBefore {
            close: Box::new(WriteCmd::FinishAcpClose {
                key: native_key.clone(),
                attempt,
                row: stopped,
                outcome: Ok(()),
            }),
            deadline,
        }
        .prepare(now)
        .unwrap();
        let entered = Arc::new(AtomicBool::new(false));
        let receipt = Arc::clone(&entered);
        let trailing = Op::Guarded(Box::new(GuardedOp {
            op: Op::Batch(Vec::new()),
            check: Box::new(move || {
                LIVE_COMMIT_CLOCK.set(Some(deadline));
                COMMIT_EXPIRY_WITNESS.with(|slot| *slot.borrow_mut() = Some(Arc::clone(&receipt)));
                true
            }),
        }));
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            store.submit_prepared_for_test(Op::Batch(vec![finish, trailing])),
        )
        .await
        .unwrap();
        assert!(
            entered.load(Ordering::Relaxed),
            "writer must refuse success at commit: {result:?}"
        );
        assert!(matches!(result, Err(StoreError::Refused(_))));
        store
            .read_blocking(|conn| {
                assert_eq!(sessions::get(conn, owner.id)?.as_ref(), Some(&owner));
                assert_eq!(
                    acp_lifecycle::operation(conn, &native_key)?.unwrap().state,
                    OperationState::Pending
                );
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn fork_publication_recovers_after_process_exit() {
        let source = key("synthetic-source");
        let target = key("synthetic-target");
        let source_session = SessionId::from_uuid(Uuid::from_u128(1));
        let target_session = SessionId::from_uuid(Uuid::from_u128(2));
        let attempt = OperationId::from_uuid(Uuid::from_u128(3));
        if let Some(path) = std::env::var_os(CHILD_DB) {
            let store = Store::open(path, StoreConfig::default()).unwrap();
            let fork = WriteCmd::CommitAcpFork {
                source,
                attempt,
                target: row(target_session, &target),
            };
            tokio::time::timeout(Duration::from_secs(15), store.write(fork))
                .await
                .unwrap()
                .unwrap();
            panic!("the fork operation did not reach the crash boundary");
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("fleet.db");
        let store = Store::open(&path, StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::UpsertSession(row(source_session, &source)))
            .await
            .unwrap();
        store
            .write(WriteCmd::ChangeAcpOperation {
                key: source.clone(),
                change: OperationChange::Begin {
                    session: source_session,
                    generation: None,
                    attempt,
                    kind: OperationKind::Fork,
                    reply_deadline: None,
                },
            })
            .await
            .unwrap();
        store.close().await.unwrap();

        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "writer::tests::fork_publication_recovers_after_process_exit",
            ])
            .env(CHILD_DB, &path)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "fork test child did not exit");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(status.code(), Some(EXIT_AFTER_INSERT));

        let conn = Connection::open(&path).unwrap();
        let intent = acp_lifecycle::operation(&conn, &source).unwrap().unwrap();
        assert_eq!(intent.attempt, attempt);
        assert_eq!(intent.state, OperationState::Pending);
        assert_eq!(
            acp_lifecycle::identity(&conn, &target).unwrap(),
            IdentityLookup::Missing
        );
        let target_rows: i64 = conn
            .query_row(
                "SELECT count(*) FROM sessions WHERE id = ?1",
                [target_session.as_bytes()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(target_rows, 0);
    }
}
