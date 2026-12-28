//! Idempotency plumbing shared by the project and worktree services.
//!
//! A retried mutating request carries the same `idempotency_key`. The
//! operations ledger (unique on that key) remembers what the first attempt
//! produced; a per-key async lock serialises concurrent attempts so two
//! in-flight duplicates cannot both do the work.

use std::collections::HashMap;
use std::sync::Arc;

use fleet_core::{OperationId, Timestamp};
use fleet_store::{Operation, OperationState, Store, operations};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::ctx::RequestCtx;
use crate::error::ServiceResult;

type LockMap = Mutex<HashMap<String, Arc<AsyncMutex<()>>>>;

/// Async locks keyed by string; entries vanish when nobody holds or awaits
/// them, so the map stays bounded by in-flight keyed requests.
#[derive(Debug, Default)]
pub(crate) struct KeyedLocks {
    map: Arc<LockMap>,
}

/// Held while a keyed request runs.
#[derive(Debug)]
pub(crate) struct KeyGuard {
    map: Arc<LockMap>,
    key: String,
    lock: Arc<AsyncMutex<()>>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl KeyedLocks {
    pub(crate) fn try_lock(&self, key: String) -> Option<KeyGuard> {
        let mut map = self.map.lock();
        let lock = Arc::clone(map.entry(key.clone()).or_default());
        let guard = Arc::clone(&lock).try_lock_owned().ok()?;
        Some(KeyGuard {
            map: Arc::clone(&self.map),
            key,
            lock,
            guard: Some(guard),
        })
    }

    /// Whether a task waits for the lock of `key`, besides the one that holds it.
    #[cfg(feature = "test-support")]
    pub(crate) fn contended(&self, key: &str) -> bool {
        // Map entry, the holder's handle and its guard.
        let map = self.map.lock();
        map.get(key).is_some_and(|lock| Arc::strong_count(lock) > 3)
    }

    /// Waits for exclusive ownership of `key`.
    pub(crate) async fn lock(&self, key: String) -> KeyGuard {
        let lock = {
            let mut map = self.map.lock();
            Arc::clone(map.entry(key.clone()).or_default())
        };
        let guard = Arc::clone(&lock).lock_owned().await;
        KeyGuard {
            map: Arc::clone(&self.map),
            key,
            lock,
            guard: Some(guard),
        }
    }
}

#[cfg(feature = "test-support")]
impl KeyGuard {
    /// Tells whether a task waits for this lock.
    pub(crate) fn contended(&self) -> impl Fn() -> bool + use<> {
        let lock = Arc::downgrade(&self.lock);
        // Map entry, our handle and our guard.
        move || lock.strong_count() > 3
    }
}

impl Drop for KeyGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        let mut map = self.map.lock();
        // Map entry + our handle: nobody else holds or awaits the lock.
        if Arc::strong_count(&self.lock) == 2 {
            map.remove(&self.key);
        }
    }
}

/// Ledger key for this request: `<kind>:<client key>`, namespaced so the same
/// raw key used for different methods never collides.
pub(crate) fn ledger_key(kind: &str, ctx: &RequestCtx) -> Option<String> {
    ctx.meta
        .idempotency_key
        .as_deref()
        .filter(|k| !k.is_empty())
        .map(|k| format!("{kind}:{k}"))
}

/// Runs `fut` as its own task and awaits it, so the work finishes (and
/// persists) even when the requesting connection goes away mid-flight.
pub(crate) async fn detached<T, F>(fut: F) -> ServiceResult<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = ServiceResult<T>> + Send + 'static,
{
    tokio::spawn(fut)
        .await
        .map_err(|e| crate::error::ServiceError::internal(format!("request task failed: {e}")))?
}

/// The operation recorded for `key`, if any.
pub(crate) async fn lookup(store: &Store, key: &str) -> ServiceResult<Option<Operation>> {
    let key = key.to_owned();
    Ok(store
        .read(move |conn| operations::by_idempotency_key(conn, &key))
        .await?)
}

/// Builds a ledger row.
pub(crate) fn operation(
    id: OperationId,
    kind: &str,
    key: Option<&str>,
    state: OperationState,
    data: serde_json::Value,
    created_at: Timestamp,
) -> Operation {
    Operation {
        id,
        kind: kind.to_owned(),
        idempotency_key: key.map(str::to_owned),
        state,
        data,
        created_at,
        updated_at: Timestamp::now(),
    }
}

/// Reads the entity id the first attempt recorded under `field`.
pub(crate) fn recorded_id<T: DeserializeOwned>(op: &Operation, field: &str) -> Option<T> {
    serde_json::from_value(op.data.get(field)?.clone()).ok()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn keyed_lock_serialises_and_cleans_up() {
        let locks = Arc::new(KeyedLocks::default());
        let first = locks.lock("k".into()).await;
        let waiter = {
            let locks = Arc::clone(&locks);
            tokio::spawn(async move {
                let _g = locks.lock("k".into()).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "second holder must wait");
        drop(first);
        waiter.await.unwrap_or_default();
        assert!(locks.map.lock().is_empty(), "entries must not leak");
    }
}
