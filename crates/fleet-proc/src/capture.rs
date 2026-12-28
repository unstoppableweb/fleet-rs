//! Bounded stderr capture shared by the drain and the child handle.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;

use crate::ring::Ring;
use crate::spec::EnvPolicy;

/// `tracing` target for the final child stderr tail.
pub(crate) const STDERR_TARGET: &str = "fleet_proc::stderr";

/// Shared view of a child's captured stderr.
pub(crate) struct StderrBuf {
    pub(crate) ring: Mutex<Ring>,
    truncated: AtomicBool,
    pub(crate) private: bool,
}

impl std::fmt::Debug for StderrBuf {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("StderrBuf").finish_non_exhaustive()
    }
}

impl StderrBuf {
    pub(crate) fn new(capacity: usize, private: bool) -> Arc<Self> {
        Arc::new(Self {
            ring: Mutex::new(Ring::new(capacity)),
            truncated: false.into(),
            private,
        })
    }

    pub(crate) fn push(&self, chunk: &[u8], policy: Option<EnvPolicy>) {
        let mut ring = self.ring.lock();
        if let Some(policy) = policy {
            ring.values = Some(policy.stderr_values());
        }
        ring.push(chunk);
    }

    pub(crate) fn finish(&self) -> String {
        let mut ring = self.ring.lock();
        let (tail, trimmed) = ring.tail();
        if trimmed {
            self.mark_truncated();
        }
        ring.replace(&tail);
        tail
    }

    pub(crate) fn tail(&self) -> String {
        self.ring.lock().tail().0
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.ring.lock().dropped()
    }

    pub(crate) fn mark_truncated(&self) {
        self.truncated.store(true, Ordering::Relaxed);
    }

    pub(crate) fn truncated(&self) -> bool {
        self.truncated.load(Ordering::Relaxed) || self.dropped() > 0
    }
}
