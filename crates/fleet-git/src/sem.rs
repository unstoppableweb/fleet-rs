//! A small counting semaphore whose waiters are served by priority class,
//! FIFO within a class, and which is safe against cancelled waiters.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::oneshot;

/// Scheduling class of a git invocation. Lower discriminant wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Priority {
    /// A user is waiting on the result right now.
    Interactive = 0,
    /// Feeds something currently on screen.
    Visible = 1,
    /// Housekeeping; may be starved by the classes above.
    Background = 2,
}

impl Priority {
    /// Every class, highest priority first.
    pub const ALL: [Self; 3] = [Self::Interactive, Self::Visible, Self::Background];

    /// Dense index (`0..3`) for per-class arrays.
    #[must_use]
    pub const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

#[derive(Debug)]
struct State {
    available: usize,
    next_id: u64,
    queues: [VecDeque<Waiter>; 3],
}

impl State {
    /// Hands one permit to the best live waiter, or returns it to the pool.
    fn release(&mut self) {
        for queue in &mut self.queues {
            while let Some(w) = queue.pop_front() {
                if w.tx.send(()).is_ok() {
                    return;
                }
            }
        }
        self.available += 1;
    }
}

/// Priority-ordered semaphore. Invariant: `available > 0` implies no waiters.
#[derive(Debug)]
pub(crate) struct PrioritySemaphore {
    state: Mutex<State>,
}

/// A held permit; returns to the semaphore on drop.
#[derive(Debug)]
pub(crate) struct Permit {
    sem: Arc<PrioritySemaphore>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.sem.state.lock().release();
    }
}

/// Cleanup for a waiter whose future was dropped before completing.
struct WaitGuard<'a> {
    sem: &'a Arc<PrioritySemaphore>,
    rx: oneshot::Receiver<()>,
    id: u64,
    class: usize,
    done: bool,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut st = self.sem.state.lock();
        // Sends happen under this same lock, so after `close` no permit can
        // be handed to us; one already sent sits in the channel and must be
        // passed on rather than leaked.
        self.rx.close();
        if self.rx.try_recv().is_ok() {
            st.release();
        }
        st.queues[self.class].retain(|w| w.id != self.id);
    }
}

impl PrioritySemaphore {
    pub(crate) fn new(permits: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                available: permits.max(1),
                next_id: 0,
                queues: Default::default(),
            }),
        })
    }

    /// Waiters currently queued per class.
    pub(crate) fn queued(&self) -> [usize; 3] {
        let st = self.state.lock();
        [st.queues[0].len(), st.queues[1].len(), st.queues[2].len()]
    }

    /// Waits for a permit. Cancel-safe: dropping the future never leaks one.
    pub(crate) async fn acquire(self: &Arc<Self>, priority: Priority) -> Permit {
        let (rx, id) = {
            let mut st = self.state.lock();
            if st.available > 0 {
                st.available -= 1;
                return Permit {
                    sem: Arc::clone(self),
                };
            }
            let (tx, rx) = oneshot::channel();
            let id = st.next_id;
            st.next_id += 1;
            st.queues[priority.index()].push_back(Waiter { id, tx });
            (rx, id)
        };
        let mut guard = WaitGuard {
            sem: self,
            rx,
            id,
            class: priority.index(),
            done: false,
        };
        let granted = poll_fn(|cx| std::future::Future::poll(Pin::new(&mut guard.rx), cx)).await;
        guard.done = true;
        if granted.is_err() {
            // Only reachable if the waiter was discarded without a grant,
            // which the invariants above rule out; take the slow path
            // rather than fabricate a permit.
            return Box::pin(self.acquire(priority)).await;
        }
        Permit {
            sem: Arc::clone(self),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn serves_highest_priority_then_fifo() {
        let sem = PrioritySemaphore::new(1);
        let held = sem.acquire(Priority::Background).await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for (name, p) in [
            ("bg1", Priority::Background),
            ("bg2", Priority::Background),
            ("vis", Priority::Visible),
            ("int1", Priority::Interactive),
            ("int2", Priority::Interactive),
        ] {
            let (task_sem, order) = (Arc::clone(&sem), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let _p = task_sem.acquire(p).await;
                order.lock().push(name);
            }));
            // Make queue order deterministic.
            while sem.queued().iter().sum::<usize>() < tasks.len() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock(), ["int1", "int2", "vis", "bg1", "bg2"]);
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_leak() {
        let sem = PrioritySemaphore::new(1);
        let held = sem.acquire(Priority::Visible).await;
        let waiter = {
            let sem = Arc::clone(&sem);
            tokio::spawn(async move { drop(sem.acquire(Priority::Visible).await) })
        };
        while sem.queued()[1] == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        waiter.abort();
        let _ = waiter.await;
        assert_eq!(sem.queued(), [0, 0, 0]);
        drop(held);
        let got =
            tokio::time::timeout(Duration::from_secs(1), sem.acquire(Priority::Background)).await;
        assert!(got.is_ok(), "permit leaked by cancelled waiter");
    }

    #[tokio::test]
    async fn grant_racing_cancellation_is_forwarded() {
        // Stress: many waiters cancelled at random moments around releases.
        let sem = PrioritySemaphore::new(2);
        let live = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for i in 0..200u64 {
            let (sem, live) = (Arc::clone(&sem), Arc::clone(&live));
            tasks.push(tokio::spawn(async move {
                let p = sem.acquire(Priority::ALL[(i % 3) as usize]).await;
                let n = live.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(n <= 2);
                tokio::task::yield_now().await;
                live.fetch_sub(1, Ordering::SeqCst);
                drop(p);
            }));
        }
        for (i, t) in tasks.iter().enumerate() {
            if i % 3 == 0 {
                t.abort();
            }
        }
        for t in tasks {
            let _ = t.await;
        }
        // All permits must be back.
        let a = sem.acquire(Priority::Background).await;
        let b = tokio::time::timeout(Duration::from_secs(1), sem.acquire(Priority::Background))
            .await
            .expect("second permit available");
        drop((a, b));
    }
}
