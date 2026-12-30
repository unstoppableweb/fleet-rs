//! Runs of one job per key that fold into at most one more.
//!
//! A request that arrives while a run for its key is going does not start a
//! second one; it asks the running one to go round once more. The entry a run
//! leaves behind is the only thing that stops later requests from running, so
//! a run that is *dropped* (its future cancelled: a client disconnected, a task
//! was aborted) must remove it, or that key would never run again.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;

use parking_lot::Mutex;

/// The runs in progress, by key.
pub(super) struct Coalescer<K> {
    /// Key -> whether another pass was asked for while its run was going.
    running: Mutex<HashMap<K, bool>>,
    #[cfg(feature = "test-support")]
    released: tokio::sync::Notify,
}

impl<K> fmt::Debug for Coalescer<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Coalescer").finish_non_exhaustive()
    }
}

impl<K: Hash + Eq + Clone> Coalescer<K> {
    pub(super) fn new() -> Self {
        Self {
            running: Mutex::new(HashMap::new()),
            #[cfg(feature = "test-support")]
            released: tokio::sync::Notify::new(),
        }
    }

    #[cfg(feature = "test-support")]
    pub(super) async fn wait_idle(&self, key: &K) {
        loop {
            let released = self.released.notified();
            if !self.running.lock().contains_key(key) {
                return;
            }
            released.await;
        }
    }

    /// Starts the run for `key`, or, if one is going, asks it for one more pass
    /// and returns `None`.
    pub(super) fn enter(&self, key: K) -> Option<Run<'_, K>> {
        let mut running = self.running.lock();
        if let Some(again) = running.get_mut(&key) {
            *again = true;
            return None;
        }
        running.insert(key.clone(), false);
        Some(Run {
            owner: self,
            key,
            finished: false,
        })
    }
}

/// A run in progress. Dropping it, finished or not, frees its key.
pub(super) struct Run<'a, K: Hash + Eq + Clone> {
    owner: &'a Coalescer<K>,
    key: K,
    finished: bool,
}

impl<K: Hash + Eq + Clone> Run<'_, K> {
    /// Whether to go round again. `false` ends the run, in the same critical
    /// section that looked for a request, so one cannot slip in between.
    pub(super) fn again(&mut self) -> bool {
        let mut running = self.owner.running.lock();
        if running.get_mut(&self.key).is_some_and(std::mem::take) {
            return true;
        }
        running.remove(&self.key);
        self.finished = true;
        #[cfg(feature = "test-support")]
        self.owner.released.notify_waiters();
        false
    }
}

impl<K: Hash + Eq + Clone> Drop for Run<'_, K> {
    fn drop(&mut self) {
        // Not finished: cancelled mid-run. (A finished run's key may already
        // belong to a newer run, which this must not touch.)
        if !self.finished {
            self.owner.running.lock().remove(&self.key);
            #[cfg(feature = "test-support")]
            self.owner.released.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_request_during_a_run_folds_into_one_more_pass() {
        let c = Coalescer::new();
        let mut run = c.enter("k").expect("first starts");
        assert!(c.enter("k").is_none());
        assert!(c.enter("k").is_none());
        assert!(run.again(), "one more pass for both");
        assert!(!run.again());
        assert!(c.enter("k").is_some(), "free again");
    }

    #[test]
    fn keys_do_not_fold_into_each_other() {
        let c = Coalescer::new();
        let _a = c.enter("a").unwrap();
        assert!(c.enter("b").is_some());
    }

    /// The bug: a run whose future is dropped mid-loop left its entry, and the
    /// key never ran again.
    #[tokio::test]
    async fn a_run_dropped_mid_loop_does_not_block_later_ones() {
        let c = Arc::new(Coalescer::new());
        let job = {
            let c = Arc::clone(&c);
            tokio::spawn(async move {
                let mut run = c.enter("repo").expect("first starts");
                loop {
                    // The body of a pass: awaits, and is cancelled here.
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    if !run.again() {
                        break;
                    }
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(c.enter("repo").is_none(), "folded while the run is going");
        job.abort();
        let _ = job.await;
        assert!(
            c.enter("repo").is_some(),
            "a later catch-up runs after the cancelled one"
        );
    }
}
