//! The lazily-connected, self-healing daemon connections behind the tools.
//!
//! One server (stdio, or HTTP shared by every MCP client) talks to the daemon
//! through a small **pool** of connections, because a waiting tool
//! (`fleet_session_wait`, `send`/`approve` with `wait`) holds a daemon
//! subscription for up to ten minutes and the daemon caps subscriptions per
//! connection. Ordinary calls use the first connection; waits are spread over
//! the pool by load, and a semaphore queues waits beyond the pool's capacity
//! instead of failing them.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use fleet_client::{Client, ClientError};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

use crate::error::ToolError;
use crate::options::{Limits, McpOptions, PoolOptions};

/// One pooled connection, connected on first use and again when it drops.
#[derive(Debug)]
struct Slot {
    client: Mutex<Option<Client>>,
    /// Waits currently holding a subscription on this connection.
    waiting: Arc<AtomicUsize>,
}

/// Shared by every MCP session of one server.
#[derive(Debug)]
pub(crate) struct Backend {
    options: McpOptions,
    slots: Vec<Slot>,
    /// One permit per concurrent wait the pool can carry.
    waits: Arc<Semaphore>,
}

/// A connection reserved for one waiting tool: dereferences to the
/// [`Client`], and gives the wait slot back when dropped.
#[derive(Debug)]
pub(crate) struct WaitLease {
    client: Client,
    _permit: OwnedSemaphorePermit,
    _load: LoadGuard,
}

impl WaitLease {
    pub(crate) fn client(&self) -> &Client {
        &self.client
    }
}

#[derive(Debug)]
struct LoadGuard(Arc<AtomicUsize>);

impl Drop for LoadGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Backend {
    pub(crate) fn new(mut options: McpOptions) -> Self {
        let PoolOptions {
            connections,
            waits_per_connection,
        } = options.pool;
        let connections = connections.max(1);
        let waits_per_connection = waits_per_connection.max(1);
        let first = options.client.take();
        let slots = (0..connections)
            .map(|i| Slot {
                client: Mutex::new(if i == 0 { first.clone() } else { None }),
                waiting: Arc::new(AtomicUsize::new(0)),
            })
            .collect();
        Self {
            options,
            slots,
            waits: Arc::new(Semaphore::new(connections * waits_per_connection)),
        }
    }

    pub(crate) fn limits(&self) -> &Limits {
        &self.options.limits
    }

    /// A connected client for an ordinary (non-waiting) call, connecting (and
    /// starting `fleetd`, if allowed) when there is none or the previous
    /// connection is gone.
    pub(crate) async fn client(&self) -> Result<Client, ClientError> {
        self.connected(&self.slots[0]).await
    }

    /// A connection for a tool that will hold a subscription for a while.
    ///
    /// Queues (up to `queue`) while the pool is at capacity; the least-loaded
    /// connection is used, so an idle server stays on one connection.
    pub(crate) async fn waiter(&self, queue: Duration) -> Result<WaitLease, ToolError> {
        let permit = tokio::time::timeout(queue, Arc::clone(&self.waits).acquire_owned())
            .await
            .map_err(|_| {
                ToolError::failed(format!(
                    "too many tools are waiting on fleetd at once (limit {}); \
                     retry shortly or wait with a shorter timeout_s",
                    self.options.pool.connections.max(1)
                        * self.options.pool.waits_per_connection.max(1)
                ))
            })?
            .map_err(|_| ToolError::failed("the MCP server is shutting down"))?;
        let slot = self
            .slots
            .iter()
            .min_by_key(|s| s.waiting.load(Ordering::Relaxed))
            .unwrap_or(&self.slots[0]);
        slot.waiting.fetch_add(1, Ordering::Relaxed);
        let load = LoadGuard(Arc::clone(&slot.waiting));
        let client = self.connected(slot).await?;
        Ok(WaitLease {
            client,
            _permit: permit,
            _load: load,
        })
    }

    async fn connected(&self, slot: &Slot) -> Result<Client, ClientError> {
        // Held across the connect on purpose: concurrent tool calls wait for
        // one connection attempt instead of racing several.
        let mut guard = slot.client.lock().await;
        if let Some(client) = guard.as_ref().filter(|c| c.is_connected()) {
            return Ok(client.clone());
        }
        let client = match &self.options.spawn {
            Some(spawn) => {
                Client::connect_or_spawn_with(&self.options.paths, &self.options.connect, spawn)
                    .await?
            }
            None => Client::connect_with(&self.options.paths, &self.options.connect).await?,
        };
        *guard = Some(client.clone());
        Ok(client)
    }
}

#[cfg(test)]
mod tests {
    use fleet_client::Paths;

    use super::*;

    fn backend(connections: usize, per: usize) -> Backend {
        #[cfg(windows)]
        let missing = std::env::temp_dir().join("fleet-mcp-nonexistent-home");
        #[cfg(not(windows))]
        let missing = "/nonexistent";
        Backend::new(McpOptions::stdio(Paths::new(missing)).pool(PoolOptions {
            connections,
            waits_per_connection: per,
        }))
    }

    #[tokio::test]
    async fn waits_beyond_the_pool_queue_and_then_time_out_with_a_clear_message() {
        let b = backend(1, 1);
        // Hold the only wait slot (a lease needs a daemon, so take the permit
        // directly, as `waiter` would).
        let held = Arc::clone(&b.waits).acquire_owned().await.unwrap();
        let err = b.waiter(Duration::from_millis(50)).await.unwrap_err();
        assert!(
            err.message().contains("too many tools are waiting"),
            "{}",
            err.message()
        );
        // Releasing a slot lets the next waiter through to the (failing)
        // connect, which is a different error: it got past the queue.
        drop(held);
        let err = b.waiter(Duration::from_secs(5)).await.unwrap_err();
        assert!(
            !err.message().contains("too many tools"),
            "{}",
            err.message()
        );
        assert_eq!(
            b.waits.available_permits(),
            1,
            "a failed connect returns its slot"
        );
        assert_eq!(b.slots[0].waiting.load(Ordering::Relaxed), 0);
    }
}
