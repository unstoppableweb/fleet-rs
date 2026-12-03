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
