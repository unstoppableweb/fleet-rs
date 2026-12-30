//! All limits of the extension worker, for the worker and for the daemon.

use std::time::Duration;

pub const MAX_FRAME: usize = 1024 * 1024;
pub const MAX_STATE: usize = 1024 * 1024;
pub const STATE_CHUNK: usize = 128 * 1024;
pub const MAX_COMPONENT: usize = 16 * 1024 * 1024;
pub const MAX_STORES: usize = 4;
pub const MAX_MEMORY: usize = 64 * 1024 * 1024;
pub const MAX_MEMORIES: usize = 1;
pub const MAX_TABLES: usize = 4;
pub const MAX_TABLE_ELEMENTS: usize = 10_000;
pub const MAX_CORE_INSTANCES: usize = 16;
pub const MAX_COMPONENT_INSTANCES: usize = 16;
pub const MAX_COMPONENT_DEPTH: usize = 64;
pub const MAX_LIFT: usize = 256 * 1024;
pub const FUEL: u64 = 10_000_000;
pub const TICK_MS: u64 = 10;
pub const DEADLINE_MS: u64 = 2_000;
pub const PARENT_CHECK_MS: u64 = 20;
// The daemon enforces these from outside the worker.
pub const MAX_WORKERS: usize = 2;
pub const MAX_COMPILES: usize = 1;
pub const MAX_WAITING_PER_EXTENSION: usize = 16;
pub const MAX_WAITING: usize = 32;
pub const MAX_CALL_BYTES: usize = 128 * 1024 * 1024;
pub const QUEUE_LIMIT: Duration = Duration::from_secs(30);
pub const MAX_PROCESS_MEMORY: u64 = 1024 * 1024 * 1024;
pub const START_LIMIT: Duration = Duration::from_secs(10);
/// Longer than `DEADLINE_MS`, so that a guest loop ends one store and not the worker.
pub const EXCHANGE_LIMIT: Duration = Duration::from_secs(3);
pub const IDLE_LIMIT: Duration = Duration::from_secs(60);
pub const DRAIN_LIMIT: Duration = Duration::from_secs(1);
pub const WATCH_INTERVAL: Duration = Duration::from_millis(20);
/// The longest pause between two attempts to kill a worker.
pub const KILL_PAUSE: Duration = Duration::from_secs(1);
/// Elapsed time before the first and only report of a worker that has not exited.
pub const KILL_REPORT: Duration = Duration::from_secs(30);
/// Each `error` code of a reply.
pub const ERRORS: &str = "protocol size digest engine compile import contract instantiate capacity \
                          scope trap output state_size state_invalid";
/// The longest time without a good check of the limits during an exchange.
pub const CHECK_LIMIT: Duration = Duration::from_secs(2);
