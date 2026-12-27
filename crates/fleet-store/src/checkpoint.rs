//! Background WAL checkpointer.
//!
//! The writer connection runs with `wal_autocheckpoint=0` so its `COMMIT`
//! never pays for a checkpoint fsync. This thread owns a separate read-write
//! connection and runs `PRAGMA wal_checkpoint(PASSIVE)` (never blocks the
//! writer or readers) every [`Policy::interval`] while there is WAL to move,
//! and every [`Policy::idle_interval`] once a pass found nothing left to do
//! (an idle daemon wakes this thread once a second and does no I/O).
//!
//! **Keeping the WAL small keeps the writer's `pwrite`s cheap.** A PASSIVE pass
//! copies the frames to the database but cannot let the log start over while
//! the writer keeps appending, so under sustained writes the WAL only grows
//! (130-140 MB in 10 s of `writer_load` at 5,000 sessions' rate), and a file
//! that has to grow stalls the appends now and then (a plain `pwrite` loop at
//! the same rate: 4-17 commits of 20 ms or more per 10 s while extending, 0-3
//! while overwriting a file of the same size). So when a pass leaves more than
//! [`Policy::restart_pages`] frames in the log, a `RESTART` pass follows at
//! once: the `PASSIVE` pass just before it already moved nearly everything,
//! so the write lock the `RESTART` takes (it blocks the writer) is held only
//! for the few frames written meanwhile, and the next write transaction
//! starts the log over from its beginning, reusing the file's blocks.
//!
//! **What a `RESTART` costs the writer.** It takes SQLite's write lock first
//! and then waits for readers (a read transaction pins the log) *while holding
//! it*, so the writer is blocked for the whole wait, and a little longer: the
//! writer's own busy handler retries on SQLite's fixed schedule (after 0, 1, 3,
//! 8, 18, 33, 53, 78 ms...), so it notices a lock released after 50 ms only at
//! its next retry. Measured with a reader pinned for 8 s and the writer
//! committing every 0.3 ms: a 50 ms wait stalled the writer 62-76 ms (63-105 ms
//! when the checkpoint connection used SQLite's default busy handler too), a
//! 20 ms wait 22-27 ms (9-50 ms with the default handler). That is why the wait
//! is short ([`Policy::restart_wait`], 20 ms), and why it is bounded in three
//! more ways:
//!
//! - It is a wall-clock deadline from the start of the call, kept by this
//!   connection's own busy handler, which looks at the lock every millisecond
//!   instead of on SQLite's schedule (the 22-27 ms against the 9-50 ms
//!   above). The time the `RESTART` spends copying frames and syncing counts
//!   against it, which SQLite's own timeout, a sum of sleeps, does not.
//! - A `RESTART` that readers blocked is followed by a back-off: no `RESTART`
//!   for 0, 1, 3, 7, 15 and then [`MAX_BACKOFF_PASSES`] passes (the `PASSIVE`
//!   pass still runs). A reader that holds a snapshot for seconds costs the
//!   writer one short wait every few passes rather than one at every pass, and
//!   the cost is that the log goes on growing for up to that many passes after
//!   the last reader lets go. A completed `RESTART` resets it.
//! - Only after [`Policy::restart_after`] blocked `RESTART`s in a row, and
//!   only for a log more than [`LONG_WAIT_LOG_FACTOR`] times over target, does
//!   the next wait for [`Policy::long_wait`]: it lets a chain of overlapping
//!   readers drain, which bounds the log's growth. That wait is at most half
//!   the writer's busy timeout ([`Policy::long_wait`]), so the writer's own
//!   `BEGIN IMMEDIATE` cannot give up because of this thread. (It used to be
//!   the whole busy timeout, started before the writer's own, so a reader held
//!   for longer than that made the writer fail a batch: Gate 6, SHOULD-FIX 1.)
//!   A long wait that is blocked as well continues the back-off where it was:
//!   a stuck reader costs the writer one long wait per
//!   `1 + `[`MAX_BACKOFF_PASSES`] passes at most.
//!
//! A `RESTART` can also come back busy because the *writer* held the lock: SQLite
//! then downgrades it to `PASSIVE` and reports busy all the same. That is not
//! the readers' doing. The busy handler records whether the writer was inside a
//! transaction when it gave up ([`WriteTxn`]), and such a pass neither counts
//! towards the escalation nor resets it.
//!
//! Two other escalation rules were tried in the daemon bench (a back-off after
//! every blocked `RESTART` and a long wait only for a log four times over
//! target) and measured the same as the rule that first shipped when no reader
//! is in the way (`docs/perf/scale.md`, "Store writer"); this one combines them
//! for the case that bench did not cover, a reader that holds its snapshot for
//! seconds. The writer thread still does a `TRUNCATE` checkpoint at shutdown.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rusqlite::Connection;
use tracing::{debug, warn};

use crate::config::Counters;
use crate::error::Result;

/// A log with more than this many times [`Policy::restart_pages`] frames is far
/// enough over target for a long `RESTART` wait (the writer is blocked while it
/// lasts, so it is kept for a log that has really grown). At the default that
/// is 16,384 frames, about 64 MiB: the `journal_size_limit`.
const LONG_WAIT_LOG_FACTOR: i64 = 4;

/// Most passes in a row the checkpointer leaves a log alone after readers
/// blocked its `RESTART`s (four seconds at the default interval: a stuck reader
/// costs the writer one long wait in 1 + 16 x 0.25 s at most). It bounds how
/// long after the last reader let go the log goes without starting over, and so
/// how far it can grow meanwhile.
const MAX_BACKOFF_PASSES: u32 = 16;

/// How often the checkpoint connection looks again at a lock it waits for.
const POLL: Duration = Duration::from_millis(1);

#[derive(Debug, Clone, Copy)]
pub(crate) struct Policy {
    /// Between passes while the last one left WAL to move.
    pub(crate) interval: Duration,
    /// Between passes once the last one found nothing left to move.
    pub(crate) idle_interval: Duration,
    /// Frames in the log above which a pass is followed by `RESTART`.
    pub(crate) restart_pages: u32,
    /// How long a `RESTART` may hold the write lock waiting for readers (the
    /// writer is blocked meanwhile), counted from the start of the call.
    pub(crate) restart_wait: Duration,
    /// Consecutive `RESTART`s blocked by readers after which one may wait
    /// [`Policy::long_wait`] (if the log is far over target).
    pub(crate) restart_after: u32,
    /// The long wait; see [`Policy::long_wait`].
    pub(crate) long_wait: Duration,
    /// The writer's busy timeout: how long its `BEGIN IMMEDIATE` waits for the
    /// write lock before it gives up.
    pub(crate) busy_timeout: Duration,
}

impl Policy {
    /// The long `RESTART` wait, never more than half the writer's busy timeout:
    /// the writer's wait for the lock starts when the `RESTART` takes it, but
    /// the `RESTART` copies and syncs frames before it starts waiting for
    /// readers, and the writer then retries on a schedule of its own, so the
    /// other half is the margin that keeps the writer's `BEGIN IMMEDIATE` from
    /// timing out because of this thread.
    fn long_wait(&self) -> Duration {
        self.long_wait.min(self.busy_timeout / 2)
    }
}

/// Whether the writer thread is inside a write transaction, that is, holds
/// SQLite's WAL write lock.
///
/// A hint for the checkpointer, which cannot ask SQLite who holds the lock it
/// waits for. `Relaxed` is enough: nothing is published through the flag, and
/// a reading that is a few microseconds stale (the flag is set just after
/// `BEGIN` returns and cleared just after `COMMIT` returns) only misfiles one
/// pass.
#[derive(Debug, Default)]
pub(crate) struct WriteTxn(AtomicBool);

impl WriteTxn {
    /// Marks a write transaction open until the returned guard is dropped.
    pub(crate) fn open(&self) -> OpenTxn<'_> {
        self.0.store(true, Ordering::Relaxed);
        OpenTxn(self)
    }

    fn is_open(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Clears [`WriteTxn`] when dropped, so every way out of the transaction does.
#[derive(Debug)]
pub(crate) struct OpenTxn<'a>(&'a WriteTxn);

impl Drop for OpenTxn<'_> {
    fn drop(&mut self) {
        self.0.0.store(false, Ordering::Relaxed);
    }
}

/// What the checkpoint connection's busy handler is waiting for, shared between
/// the handler (called by SQLite, on this thread) and the code that arms it.
#[derive(Debug, Default)]
struct Wait {
    /// When the handler stops waiting; `None` between `RESTART`s.
    deadline: Option<Instant>,
    /// Whether the handler gave up while the writer was inside a transaction.
    gave_up_on_writer: bool,
}

/// Installs the busy handler of the checkpoint connection: poll every
/// [`POLL`] until the armed deadline, then give up.
fn install_busy_handler(
    conn: &mut Connection,
    writer: Arc<WriteTxn>,
) -> rusqlite::Result<Arc<Mutex<Wait>>> {
    let wait = Arc::new(Mutex::new(Wait::default()));
    let shared = Arc::clone(&wait);
    conn.busy_handler(Some(move |_tries: i32| {
        let left = {
            let mut wait = shared.lock();
            let left = wait.deadline.map_or(Duration::ZERO, |d| {
                d.saturating_duration_since(Instant::now())
            });
            if left.is_zero() {
                // Whoever holds the lock now is who made this call give up.
                wait.gave_up_on_writer = writer.is_open();
                return false;
            }
            left
        };
        std::thread::sleep(left.min(POLL));
        true
    }))?;
    Ok(wait)
}

/// Handle to the checkpointer thread; dropping the stop sender ends it.
#[derive(Debug)]
pub(crate) struct Checkpointer {
    stop: Option<mpsc::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl Checkpointer {
    pub(crate) fn spawn(
        mut conn: Connection,
        policy: Policy,
        writer: Arc<WriteTxn>,
        counters: Arc<Counters>,
    ) -> Result<Self> {
        let wait = install_busy_handler(&mut conn, writer)?;
        let (stop, rx) = mpsc::channel();
        let handle = std::thread::Builder::new()
            .name("fleet-store-checkpoint".into())
            .spawn(move || run(&conn, policy, &wait, &rx, &counters))?;
        Ok(Self {
            stop: Some(stop),
            handle: Some(handle),
        })
    }

    /// Asks the thread to exit; does not wait.
    pub(crate) fn signal_stop(&mut self) {
        self.stop.take();
    }

    /// Stops the thread and waits for it.
    pub(crate) fn join(&mut self) {
        self.signal_stop();
        if self.handle.take().is_some_and(|h| h.join().is_err()) {
            warn!("store checkpoint thread panicked");
        }
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        self.join();
    }
}

/// Mode of one checkpoint pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Passive,
    Restart,
}

/// What `PRAGMA wal_checkpoint` reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Outcome {
    /// The pass was blocked from completing (by a reader, or by the writer
    /// holding the lock a `RESTART` needed).
    busy: bool,
    /// Frames in the log.
    log: i64,
    /// Frames of the log now in the database file.
    checkpointed: i64,
}

impl Outcome {
    /// Nothing was written since `previous` and nothing is left to move: the
    /// writer was quiet. (`log` is the length of the log the pass saw, so it
    /// is equal to the previous pass's only if no frame was appended, and a
    /// restarted log keeps its length until the next write.)
    fn quiet_since(self, previous: Option<Self>) -> bool {
        !self.busy && self.log == self.checkpointed && previous.is_some_and(|p| p.log == self.log)
    }
}

/// Who a `RESTART` that came back busy was waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Blocker {
    /// A reader still pinning the log: what the escalation is about.
    Readers,
    /// The writer held the write lock (the `RESTART` was downgraded to
    /// `PASSIVE`), or another connection was checkpointing: not the readers'
    /// doing, and no longer or shorter wait of ours would change it.
    Elsewhere,
}

impl Blocker {
    fn of(outcome: Outcome, gave_up_on_writer: bool) -> Self {
        // A negative log length: the checkpoint did not run at all (another
        // connection held the checkpoint lock, for which no busy handler runs).
        if gave_up_on_writer || outcome.log < 0 {
            Self::Elsewhere
        } else {
            Self::Readers
        }
    }
}

/// What a pass does about a log that is over target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    /// Leave it alone: readers blocked the last `RESTART`s (back-off).
    Skip,
    /// Run `RESTART`, giving up after this long.
    Restart(Duration),
}

/// Decides whether a pass is followed by `RESTART`, and how long that waits.
#[derive(Debug, Default)]
struct Escalation {
    /// Consecutive `RESTART`s that readers blocked.
    blocked: u32,
    /// Passes still to leave alone before the next `RESTART`.
    skip: u32,
}

/// Passes to leave the log alone after `blocked` consecutive `RESTART`s that
/// readers blocked: 0, 1, 3, 7, 15, then [`MAX_BACKOFF_PASSES`].
fn backoff_passes(blocked: u32) -> u32 {
    let doubled = 1_u32
        .checked_shl(blocked.saturating_sub(1))
        .unwrap_or(u32::MAX);
    doubled.saturating_sub(1).min(MAX_BACKOFF_PASSES)
}

impl Escalation {
    /// Whether the log is big enough to start over.
    fn wants_restart(after_passive: Outcome, restart_pages: u32) -> bool {
        after_passive.log > i64::from(restart_pages)
    }

    /// What to do about the log this pass: wait briefly for readers, or, once
    /// they have blocked `restart_after` `RESTART`s in a row and the log is far
    /// over target, for [`Policy::long_wait`]; nothing while backing off.
    fn plan(&mut self, after_passive: Outcome, policy: &Policy) -> Plan {
        if self.skip > 0 {
            self.skip -= 1;
            return Plan::Skip;
        }
        let long = policy.long_wait();
        let far_over = after_passive.log
            > i64::from(policy.restart_pages).saturating_mul(LONG_WAIT_LOG_FACTOR);
        Plan::Restart(if self.blocked >= policy.restart_after.max(1) && far_over {
            long
        } else {
            policy.restart_wait.min(long)
        })
    }

    fn observe_restart(&mut self, outcome: Outcome, blocker: Blocker) {
        if !outcome.busy {
            *self = Self::default();
        } else if blocker == Blocker::Readers {
            self.blocked = self.blocked.saturating_add(1);
            self.skip = backoff_passes(self.blocked);
        }
    }
}

fn checkpoint(conn: &Connection, mode: Mode) -> rusqlite::Result<Outcome> {
    let sql = match mode {
        Mode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
        Mode::Restart => "PRAGMA wal_checkpoint(RESTART)",
    };
    // Columns: busy, frames in the WAL, frames checkpointed.
    conn.query_row(sql, [], |row| {
        Ok(Outcome {
            busy: row.get::<_, i64>(0)? != 0,
            log: row.get(1)?,
            checkpointed: row.get(2)?,
        })
    })
}

/// Runs a `RESTART` that waits at most `patience` (from now) for the locks it
/// needs, and says who blocked it if it came back busy.
fn restart(
    conn: &Connection,
    wait: &Mutex<Wait>,
    patience: Duration,
) -> rusqlite::Result<(Outcome, Blocker)> {
    *wait.lock() = Wait {
        deadline: Some(Instant::now() + patience),
        gave_up_on_writer: false,
    };
    let outcome = checkpoint(conn, Mode::Restart);
    let gave_up_on_writer = {
        let mut wait = wait.lock();
        wait.deadline = None;
        wait.gave_up_on_writer
    };
    outcome.map(|outcome| (outcome, Blocker::of(outcome, gave_up_on_writer)))
}

fn run(
    conn: &Connection,
    policy: Policy,
    wait: &Mutex<Wait>,
    stop: &mpsc::Receiver<()>,
    counters: &Counters,
) {
    let mut esc = Escalation::default();
    let mut interval = policy.interval;
    let mut previous: Option<Outcome> = None;
    // The only message ever "sent" is the disconnect.
    while let Err(RecvTimeoutError::Timeout) = stop.recv_timeout(interval) {
        let passive = match checkpoint(conn, Mode::Passive) {
            Ok(outcome) => outcome,
            Err(err) => {
                warn!(%err, "background WAL checkpoint failed");
                continue;
            }
        };
        debug!(?passive, "wal checkpoint");
        let mut last = passive;
        // A copy holds its view for minutes: a `RESTART` would only stop the writer.
        if !counters.copying.is_locked() && Escalation::wants_restart(passive, policy.restart_pages)
        {
            match esc.plan(passive, &policy) {
                Plan::Skip => debug!(skip = esc.skip, "wal restart backing off"),
                Plan::Restart(patience) => match restart(conn, wait, patience) {
                    Ok((outcome, blocker)) => {
                        debug!(?outcome, ?blocker, ?patience, "wal restart");
                        esc.observe_restart(outcome, blocker);
                        if !outcome.busy {
                            counters.record_wal_restart();
                        }
                        last = outcome;
                    }
                    Err(err) => warn!(%err, "background WAL restart failed"),
                },
            }
        }
        interval = if last.quiet_since(previous) {
            policy.idle_interval
        } else {
            policy.interval
        };
        previous = Some(last);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Policy {
        Policy {
            interval: Duration::from_millis(250),
            idle_interval: Duration::from_secs(1),
            restart_pages: 4096,
            restart_wait: Duration::from_millis(20),
            restart_after: 3,
            long_wait: Duration::from_secs(1),
            busy_timeout: Duration::from_secs(5),
        }
    }

    fn outcome(busy: bool, log: i64, checkpointed: i64) -> Outcome {
        Outcome {
            busy,
            log,
            checkpointed,
        }
    }

    /// A log far enough over target for the long wait.
    const HUGE: i64 = 4096 * LONG_WAIT_LOG_FACTOR + 1;

    /// Plans a pass for a log of `log` frames, runs `RESTART` as `outcome` with
    /// `blocker` and returns what the planned wait was.
    fn pass(esc: &mut Escalation, p: &Policy, log: i64, busy: bool, blocker: Blocker) -> Plan {
        let plan = esc.plan(outcome(false, log, log - 10), p);
        if matches!(plan, Plan::Restart(_)) {
            esc.observe_restart(outcome(busy, log, log - 10), blocker);
        }
        plan
    }

    #[test]
    fn a_small_log_is_left_alone_and_a_big_one_restarts() {
        assert!(!Escalation::wants_restart(outcome(false, 4096, 4000), 4096));
        assert!(Escalation::wants_restart(outcome(false, 4097, 4000), 4096));
    }

    #[test]
    fn readers_that_block_the_restart_make_the_checkpointer_back_off() {
        let p = policy();
        let mut esc = Escalation::default();
        let short = Plan::Restart(p.restart_wait);
        // 0, 1, 3, 7, 15 passes with no RESTART between the blocked ones, then 16.
        for skipped in [0, 1, 3, 7, 15, 16, 16] {
            assert_eq!(pass(&mut esc, &p, 5000, true, Blocker::Readers), short);
            for _ in 0..skipped {
                assert_eq!(pass(&mut esc, &p, 5000, true, Blocker::Readers), Plan::Skip);
            }
        }
        // A completed RESTART forgets all of it.
        assert_eq!(pass(&mut esc, &p, 5000, false, Blocker::Readers), short);
        assert_eq!(pass(&mut esc, &p, 5000, true, Blocker::Readers), short);
        assert_eq!(pass(&mut esc, &p, 5000, true, Blocker::Readers), short);
    }

    #[test]
    fn a_long_wait_needs_repeated_blocking_and_a_log_far_over_target() {
        let p = policy();
        let (short, long) = (Plan::Restart(p.restart_wait), Plan::Restart(p.long_wait));
        let far = outcome(false, HUGE, HUGE - 10);
        let over = outcome(false, 5000, 4990);
        let after = |blocked| Escalation { blocked, skip: 0 };
        assert_eq!(after(0).plan(far, &p), short, "readers have not blocked it");
        assert_eq!(
            after(p.restart_after - 1).plan(far, &p),
            short,
            "not often enough yet"
        );
        assert_eq!(
            after(p.restart_after).plan(over, &p),
            short,
            "blocked often, but the log is only a little over target"
        );
        assert_eq!(after(p.restart_after).plan(far, &p), long);
        assert_eq!(after(u32::MAX).plan(far, &p), long);
    }

    #[test]
    fn a_long_wait_that_is_blocked_backs_off_instead_of_repeating() {
        let p = policy();
        let mut esc = Escalation {
            blocked: p.restart_after,
            skip: 0,
        };
        let long = Plan::Restart(p.long_wait);
        // Every long wait readers outlast is followed by a back-off that grows
        // to its cap, so the writer is blocked for one long wait in nine passes
        // at most, not at every pass.
        for skipped in [7, 15, 16, 16] {
            assert_eq!(pass(&mut esc, &p, HUGE, true, Blocker::Readers), long);
            for _ in 0..skipped {
                assert_eq!(pass(&mut esc, &p, HUGE, true, Blocker::Readers), Plan::Skip);
            }
        }
        // The readers let go: the next RESTART completes and the policy is back
        // to short waits.
        assert_eq!(pass(&mut esc, &p, HUGE, false, Blocker::Readers), long);
        assert_eq!(
            pass(&mut esc, &p, HUGE, true, Blocker::Readers),
            Plan::Restart(p.restart_wait)
        );
    }

    #[test]
    fn a_restart_the_writer_blocked_counts_for_nothing() {
        let p = policy();
        let mut esc = Escalation::default();
        for _ in 0..10 {
            assert_eq!(
                pass(&mut esc, &p, HUGE, true, Blocker::Elsewhere),
                Plan::Restart(p.restart_wait),
                "no back-off, no escalation"
            );
        }
        // Nor does it undo what the readers did.
        let mut esc = Escalation {
            blocked: 2,
            skip: 0,
        };
        esc.observe_restart(outcome(true, 5000, 4990), Blocker::Elsewhere);
        assert_eq!((esc.blocked, esc.skip), (2, 0));
    }

    #[test]
    fn the_blocker_is_the_writer_when_the_busy_handler_gave_up_on_it() {
        let busy = outcome(true, 100, 100);
        assert_eq!(Blocker::of(busy, false), Blocker::Readers);
        assert_eq!(Blocker::of(busy, true), Blocker::Elsewhere);
        assert_eq!(
            Blocker::of(outcome(true, -1, -1), false),
            Blocker::Elsewhere,
            "the checkpoint did not run: another connection held its lock"
        );
    }

    #[test]
    fn no_wait_can_reach_the_writers_busy_timeout() {
        for busy_ms in [0, 1, 20, 500, 5_000, 60_000] {
            let p = Policy {
                busy_timeout: Duration::from_millis(busy_ms),
                long_wait: Duration::from_secs(3600),
                restart_wait: Duration::from_secs(3600),
                ..policy()
            };
            let mut esc = Escalation {
                blocked: p.restart_after,
                skip: 0,
            };
            let Plan::Restart(long) = esc.plan(outcome(false, HUGE, 0), &p) else {
                unreachable!("no back-off yet");
            };
            assert!(long <= p.busy_timeout / 2, "{busy_ms} ms: {long:?}");
            let Plan::Restart(short) = Escalation::default().plan(outcome(false, 5000, 0), &p)
            else {
                unreachable!("no back-off yet");
            };
            assert!(short <= long, "{busy_ms} ms: {short:?}");
        }
    }

    #[test]
    fn only_a_pass_that_saw_no_new_frames_slows_the_cadence() {
        let seen = Some(outcome(false, 10, 10));
        assert!(outcome(false, 10, 10).quiet_since(seen));
        assert!(!outcome(false, 10, 10).quiet_since(None), "first pass");
        assert!(
            !outcome(false, 25, 25).quiet_since(seen),
            "frames were appended"
        );
        assert!(
            !outcome(false, 4, 4).quiet_since(seen),
            "the log started over"
        );
        assert!(
            !outcome(false, 10, 7).quiet_since(seen),
            "frames left to move"
        );
        assert!(
            !outcome(true, 10, 10).quiet_since(seen),
            "blocked by a reader"
        );
    }

    // ---- against a real database ---------------------------------------

    /// A WAL database with `rows` committed rows in as many transactions, whose
    /// log nothing has checkpointed.
    fn database(dir: &tempfile::TempDir, rows: u32) -> std::path::PathBuf {
        let path = dir.path().join("t.db");
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch("CREATE TABLE t(k INTEGER PRIMARY KEY, v BLOB)")
            .unwrap();
        for k in 0..rows {
            conn.execute("INSERT INTO t VALUES (?1, zeroblob(100))", [k])
                .unwrap();
        }
        // Leaving the last connection would checkpoint and delete the log.
        std::mem::forget(conn);
        path
    }

    fn checkpoint_connection(
        path: &std::path::Path,
    ) -> (Connection, Arc<Mutex<Wait>>, Arc<WriteTxn>) {
        let mut conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        let writer = Arc::new(WriteTxn::default());
        let wait = install_busy_handler(&mut conn, Arc::clone(&writer)).unwrap();
        (conn, wait, writer)
    }

    #[test]
    fn a_restart_the_writer_is_in_the_way_of_is_blamed_on_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = database(&dir, 20);
        let (conn, wait, writer) = checkpoint_connection(&path);
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        let _open = writer.open();

        let patience = Duration::from_millis(40);
        let started = Instant::now();
        let (outcome, blocker) = restart(&conn, &wait, patience).unwrap();
        assert!(outcome.busy, "downgraded to PASSIVE: reported busy");
        assert_eq!(blocker, Blocker::Elsewhere);
        assert!(started.elapsed() >= patience, "{:?}", started.elapsed());
        assert!(started.elapsed() < patience + Duration::from_secs(2));
    }

    #[test]
    fn a_restart_a_reader_is_in_the_way_of_is_blamed_on_the_readers_and_then_completes() {
        let dir = tempfile::tempdir().unwrap();
        let path = database(&dir, 20);
        let (conn, wait, writer) = checkpoint_connection(&path);
        // A snapshot of the log as it is, then more frames after it.
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        reader
            .query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))
            .unwrap();
        let more = Connection::open(&path).unwrap();
        more.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        more.execute("INSERT INTO t VALUES (1000, zeroblob(100))", [])
            .unwrap();

        let patience = Duration::from_millis(40);
        let started = Instant::now();
        let (outcome, blocker) = restart(&conn, &wait, patience).unwrap();
        assert!(outcome.busy);
        assert_eq!(
            blocker,
            Blocker::Readers,
            "the writer was not in a transaction"
        );
        assert!(started.elapsed() >= patience, "{:?}", started.elapsed());
        assert!(!writer.is_open());

        reader.execute_batch("COMMIT").unwrap();
        let (outcome, _) = restart(&conn, &wait, patience).unwrap();
        assert!(!outcome.busy, "{outcome:?}");
        assert_eq!(outcome.log, outcome.checkpointed);
    }

    /// A `RESTART` that waits for the reader asks the busy handler, which notes
    /// that the writer's mark is set. So the note says if one was tried.
    #[test]
    fn no_restart_is_tried_while_a_copy_runs() {
        for copying in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = database(&dir, 20);
            let (conn, wait, writer) = checkpoint_connection(&path);
            let reader = Connection::open(&path).unwrap();
            let view = "BEGIN; SELECT count(*) FROM t;";
            reader.execute_batch(view).unwrap();
            let _open = writer.open();
            let counters = Counters::default();
            let _copy = copying.then(|| counters.copying.lock());
            let mut policy = policy();
            (policy.interval, policy.restart_pages) = (POLL, 1);
            let size = || std::fs::metadata(&path).unwrap().len();
            let (before, (stop, rx)) = (size(), mpsc::channel());
            std::thread::scope(|scope| {
                let (wait, counters) = (&*wait, &counters);
                scope.spawn(move || run(&conn, policy, wait, &rx, counters));
                // The first pass writes to the file; its RESTART comes next.
                while size() == before {
                    std::thread::yield_now();
                }
                drop(stop);
            });
            assert_eq!(wait.lock().gave_up_on_writer, !copying);
        }
    }

    #[test]
    fn the_wait_is_counted_from_the_start_of_the_call_not_from_when_it_began_to_wait() {
        let dir = tempfile::tempdir().unwrap();
        let path = database(&dir, 20);
        let (conn, wait, _writer) = checkpoint_connection(&path);
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        // The deadline was armed long ago: the handler gives up at once.
        *wait.lock() = Wait {
            deadline: Some(Instant::now()),
            gave_up_on_writer: false,
        };
        let started = Instant::now();
        let outcome = checkpoint(&conn, Mode::Restart).unwrap();
        assert!(outcome.busy);
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
