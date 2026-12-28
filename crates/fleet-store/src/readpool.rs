//! A fixed pool of read-only SQLite connections.
//!
//! A semaphore with one permit per connection gates checkout, so async
//! callers wait on the semaphore (cheap) instead of parking blocking-pool
//! threads, and a permit always implies a connection is available.

use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rusqlite::Connection;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{Result, StoreError};

/// A wait for a connection of this length or more is logged.
const LIMIT: Duration = Duration::from_secs(2);

/// When a read was asked for, and by which code.
pub(crate) type Ask = (Instant, &'static Location<'static>);
/// A connection, and the microseconds from the permit to the closure's start.
type Conn = (Connection, Arc<AtomicU64>);
/// A read in progress: the time of its permit, and the start as in [`Conn`].
type Read = (Ask, Instant, Arc<AtomicU64>);

pub(crate) struct ReadPool {
    permits: Arc<Semaphore>,
    conns: Mutex<(Vec<Conn>, Vec<Read>)>,
    /// When each waiting caller asked; dead once its wait ends or is cancelled.
    waits: Mutex<Vec<Weak<Instant>>>,
}

impl std::fmt::Debug for ReadPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadPool")
            .field("idle", &self.conns.lock().0.len())
            .field("permits", &self.permits.available_permits())
            .finish_non_exhaustive()
    }
}

/// A checked-out connection; returned to the pool on drop (also on unwind).
pub(crate) struct Lease {
    pool: Arc<ReadPool>,
    conn: Option<Conn>,
    got: Instant,
    _permit: OwnedSemaphorePermit,
}

impl ReadPool {
    pub(crate) fn new(conns: Vec<Connection>) -> Arc<Self> {
        let conns: Vec<_> = conns.into_iter().map(|c| (c, Arc::default())).collect();
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(conns.len())),
            conns: Mutex::new((conns, Vec::new())),
            waits: Mutex::default(),
        })
    }

    /// Waits for a free connection without blocking a runtime thread.
    pub(crate) async fn acquire(self: &Arc<Self>, ask: Ask) -> Result<Lease> {
        let asked = Arc::new(ask.0);
        {
            let mut waits = self.waits.lock();
            waits.retain(|wait| wait.strong_count() > 0);
            waits.push(Arc::downgrade(&asked));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| StoreError::Closed)?;
        self.lease(permit, ask)
    }

    /// Blocks the calling thread until a connection is free. Not for use on
    /// async worker threads.
    pub(crate) fn acquire_blocking(self: &Arc<Self>, ask: Ask) -> Result<Lease> {
        futures::executor::block_on(self.acquire(ask))
    }

    /// Logs from an OS thread, because the async runtime can be what stands.
    /// The store works without it, so a refused thread is only logged.
    pub(crate) fn watch(self: Arc<Self>) -> Arc<Self> {
        let pool = Arc::downgrade(&self);
        let watch = std::thread::Builder::new().name("fleet-store-watch".into());
        let look = move || {
            let mut logged = None;
            while let Some(line) = pool.upgrade().map(|p| p.look(Instant::now(), &mut logged)) {
                if let Some(line) = line {
                    tracing::warn!("{line}");
                }
                std::thread::sleep(LIMIT / 8);
            }
        };
        if let Err(error) = watch.spawn(look) {
            tracing::warn!(%error, "the read pool is not watched");
        }
        self
    }

    /// One line when all connections are in use and a caller has waited for
    /// [`LIMIT`] at `now`, and one line when that ends. Waits for no lock.
    pub(crate) fn look(&self, now: Instant, logged: &mut Option<Instant>) -> Option<String> {
        let waits = self.waits.try_lock()?;
        let asked: Vec<_> = waits.iter().filter_map(Weak::upgrade).collect();
        drop(waits);
        let full = self.permits.available_permits() == 0;
        let (waiting, oldest) = (asked.len(), asked.iter().map(|asked| **asked).min());
        let oldest = oldest.filter(|asked| full && now.duration_since(*asked) >= LIMIT);
        if oldest.is_some() == logged.is_some() {
            return None;
        }
        if let Some(time) = logged.take().map(|since| now.duration_since(since)) {
            return Some(format!("read pool was full for {time:.1?}"));
        }
        let times = |((asked, at), got, start): &Read| {
            let (permit, held) = (got.duration_since(*asked), now.duration_since(*got));
            let start = held.min(Duration::from_micros(start.load(Ordering::Relaxed)));
            (permit, start, held.saturating_sub(start), *at)
        };
        let reads: Vec<_> = self.conns.try_lock()?.1.iter().map(times).collect();
        *logged = oldest;
        // Both locks are free here: a read never waits for this text.
        let text = |(p, s, r, at): (_, _, _, &Location<'_>)| (p, s, r, at.to_string());
        let reads: Vec<_> = reads.into_iter().map(text).collect();
        let line = format!("read pool full: {waiting} wait; (permit, start, run, at) {reads:.1?}");
        Some(line)
    }

    fn lease(self: &Arc<Self>, permit: OwnedSemaphorePermit, ask: Ask) -> Result<Lease> {
        let mut conns = self.conns.lock();
        let conn = conns
            .0
            .pop()
            .ok_or_else(|| StoreError::Corrupt("read pool permit without connection".into()))?;
        let got = Instant::now();
        conn.1.store(u64::MAX, Ordering::Relaxed);
        conns.1.push((ask, got, Arc::clone(&conn.1)));
        Ok(Lease {
            pool: Arc::clone(self),
            conn: Some(conn),
            got,
            _permit: permit,
        })
    }
}

impl Lease {
    pub(crate) fn conn(&self) -> Result<&Connection> {
        let (conn, start) = self.conn.as_ref().ok_or(StoreError::Closed)?;
        let micros = u64::try_from(self.got.elapsed().as_micros()).unwrap_or(u64::MAX);
        start.store(micros, Ordering::Relaxed);
        Ok(conn)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut conns = self.pool.conns.lock();
            conns.1.retain(|read| !Arc::ptr_eq(&read.2, &conn.1));
            conns.0.push(conn);
        }
        // `_permit` is released after this body, once the connection is back.
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "test setup and assertions")]

    use super::*;
    use crate::forks::CommitFence;
    use fleet_core::SessionId;
    use std::time::Duration;
    use tokio::time::{Instant, timeout};

    fn ask() -> Ask {
        (std::time::Instant::now(), Location::caller())
    }

    #[tokio::test]
    async fn a_lease_without_a_blocking_thread_shows_as_not_started() {
        let conns = [(); 2].map(|()| Connection::open_in_memory().unwrap());
        let (pool, mut logged) = (ReadPool::new(conns.into()), None);
        let _queued = pool.acquire(ask()).await.unwrap();
        let running = pool.acquire(ask()).await.unwrap();
        running.conn().unwrap();
        let mut waiter = Box::pin(pool.acquire(ask()));
        assert!(futures::poll!(&mut waiter).is_pending());
        let line = pool.look(ask().0 + LIMIT, &mut logged).unwrap();
        assert_eq!(line.matches("readpool.rs:").count(), 2, "{line}");
        assert_eq!(line.matches(", 0.0ns, \"").count(), 1, "{line}");
    }

    #[tokio::test]
    async fn only_a_long_wait_is_logged_not_a_short_one_behind_a_long_read() {
        let (start, at) = ask();
        let after = |secs| start + Duration::from_secs(secs);
        let conns = [(); 2].map(|()| Connection::open_in_memory().unwrap());
        let (pool, mut logged) = (ReadPool::new(conns.into()), None);
        let mut look = |secs| pool.look(after(secs), &mut logged);
        let first = pool.acquire((start, at)).await.unwrap();
        let second = pool.acquire((start, at)).await.unwrap();
        assert_eq!(look(60), None, "nobody waits");
        let mut short = Box::pin(pool.acquire((after(60), at)));
        assert!(futures::poll!(&mut short).is_pending());
        assert_eq!(look(61), None, "a short wait behind long reads");
        drop(short);
        assert_eq!(look(62), None, "a cancelled wait does not count");
        let mut long = Box::pin(pool.acquire((after(61), at)));
        assert!(futures::poll!(&mut long).is_pending());
        assert_eq!(pool.waits.lock().len(), 1, "ended waits are removed");
        assert_eq!(look(62), None, "a second short wait in a row");
        let line = look(63).unwrap();
        assert!(line.starts_with("read pool full: 1 wait;"), "{line}");
        drop((first, second));
        // The wait began at 61.
        assert_eq!(look(64).unwrap(), "read pool was full for 3.0s");
    }

    #[tokio::test]
    async fn cancelled_transcript_scan_releases_the_read_connection() {
        let wait = Duration::from_secs(5);
        let mut conn = Connection::open_in_memory().unwrap();
        for sql in [
            include_str!("migrations/0001_init.sql"),
            include_str!("migrations/0026_native_turn_end.sql"),
        ] {
            conn.execute_batch(sql).unwrap();
        }
        let from = SessionId::new();
        conn.execute(
            "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<1024) \
             INSERT INTO items(session_id, item_id, seq, data, updated_at) \
             SELECT ?1, CAST(printf('%016d', n) AS BLOB), n, \
                    CASE WHEN n=1024 THEN X'02' ELSE X'01' END, 0 FROM seq",
            [from.as_bytes()],
        )
        .unwrap();

        let (entered, scanning) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let mut entered = Some(entered);
        conn.progress_handler(
            64,
            Some(move || {
                if let Some(entered) = entered.take() {
                    let _ = entered.send(());
                    let _ = paused.recv_timeout(wait);
                }
                false
            }),
        )
        .unwrap();
        let pool = ReadPool::new(vec![conn]);
        let fence = Arc::new(CommitFence::new(Instant::now() + wait));
        let lease = pool.acquire(ask()).await.unwrap();
        let scan_fence = Arc::clone(&fence);
        let scan = tokio::task::spawn_blocking(move || {
            crate::ops::prepare_transcript_copy(
                lease.conn()?,
                from,
                SessionId::new(),
                None,
                Some(&scan_fence),
            )
        });

        timeout(wait, scanning).await.unwrap().unwrap();
        assert!(fence.abort());
        resume.send(()).unwrap();
        let result = timeout(wait, scan).await.unwrap().unwrap();
        let lease = timeout(wait, pool.acquire(ask())).await.unwrap().unwrap();
        assert!(lease.conn().unwrap().is_autocommit());
        assert!(
            matches!(result, Err(StoreError::Refused(ref reason)) if reason == "fork copy was cancelled"),
            "expected cancellation before decoding the last row, got {result:?}"
        );
    }
}
