//! A fixed pool of read-only SQLite connections.
//!
//! A semaphore with one permit per connection gates checkout, so async
//! callers wait on the semaphore (cheap) instead of parking blocking-pool
//! threads, and a permit always implies a connection is available.

use std::sync::Arc;

use parking_lot::Mutex;
use rusqlite::Connection;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{Result, StoreError};

pub(crate) struct ReadPool {
    permits: Arc<Semaphore>,
    conns: Mutex<Vec<Connection>>,
}

impl std::fmt::Debug for ReadPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadPool")
            .field("idle", &self.conns.lock().len())
            .field("permits", &self.permits.available_permits())
            .finish()
    }
}

/// A checked-out connection; returned to the pool on drop (also on unwind).
pub(crate) struct Lease {
    pool: Arc<ReadPool>,
    conn: Option<Connection>,
    _permit: OwnedSemaphorePermit,
}

impl ReadPool {
    pub(crate) fn new(conns: Vec<Connection>) -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(conns.len())),
            conns: Mutex::new(conns),
        })
    }

    /// Waits for a free connection without blocking a runtime thread.
    pub(crate) async fn acquire(self: &Arc<Self>) -> Result<Lease> {
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| StoreError::Closed)?;
        self.lease(permit)
    }

    /// Blocks the calling thread until a connection is free. Not for use on
    /// async worker threads.
    pub(crate) fn acquire_blocking(self: &Arc<Self>) -> Result<Lease> {
        let permit = futures::executor::block_on(Arc::clone(&self.permits).acquire_owned())
            .map_err(|_| StoreError::Closed)?;
        self.lease(permit)
    }

    fn lease(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Result<Lease> {
        let conn = self
            .conns
            .lock()
            .pop()
            .ok_or_else(|| StoreError::Corrupt("read pool permit without connection".into()))?;
        Ok(Lease {
            pool: Arc::clone(self),
            conn: Some(conn),
            _permit: permit,
        })
    }
}

impl Lease {
    pub(crate) fn conn(&self) -> Result<&Connection> {
        self.conn.as_ref().ok_or(StoreError::Closed)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.conns.lock().push(conn);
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
        let lease = pool.acquire().await.unwrap();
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
        let lease = timeout(wait, pool.acquire()).await.unwrap().unwrap();
        assert!(lease.conn().unwrap().is_autocommit());
        assert!(
            matches!(result, Err(StoreError::Refused(ref reason)) if reason == "fork copy was cancelled"),
            "expected cancellation before decoding the last row, got {result:?}"
        );
    }
}
