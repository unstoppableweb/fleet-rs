//! Decoded-memory budgets: what a peer's messages may hold in this process,
//! per session and across a manager.
//!
//! A [`Charge`] counts bytes against a session's budget and the manager's at
//! once, and releases both when dropped. The session manager charges
//! reassembly and each decoded message; the message's charge travels with it
//! through the session's queue into the RPC peer, which holds it until the
//! request's handler finishes.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The largest total a control session can have after an increase that uses the guard.
const CONTROL_FLOOR_BYTES: usize = 16 << 20;
/// The size of the shared guard at the end of the manager budget.
const MANAGER_GUARD_BYTES: usize = 48 << 20;
/// The minimum manager limit that enables the guard.
const MANAGER_GUARD_MIN_TOTAL_BYTES: usize = 192 << 20;

/// A byte budget shared by every [`Charge`] against it.
#[derive(Debug)]
pub struct MemoryBudget {
    used: AtomicUsize,
    limit: usize,
    floor_lock: Option<Mutex<()>>,
    guard: usize,
}

impl Default for MemoryBudget {
    /// An unlimited budget.
    fn default() -> Self {
        Self::with_limits(usize::MAX, None, 0)
    }
}

impl MemoryBudget {
    /// A budget of `limit` bytes, none used.
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self::with_limits(limit, None, 0))
    }

    /// A manager budget with a shared guard if its limit is at least 192 MiB.
    pub(crate) fn guarded(limit: usize) -> Arc<Self> {
        let guard = usize::from(limit >= MANAGER_GUARD_MIN_TOTAL_BYTES) * MANAGER_GUARD_BYTES;
        Arc::new(Self::with_limits(limit, None, guard))
    }

    /// A session budget with a floor for access to the guard.
    pub(crate) fn with_floor(limit: usize) -> Arc<Self> {
        Arc::new(Self::with_limits(limit, Some(Mutex::default()), 0))
    }

    fn with_limits(limit: usize, floor_lock: Option<Mutex<()>>, guard: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit,
            floor_lock,
            guard,
        }
    }

    /// Bytes currently charged.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    /// Bytes still free.
    pub fn available(&self) -> usize {
        self.limit.saturating_sub(self.used())
    }

    fn try_add(&self, bytes: usize, limit: usize) -> Result<usize, usize> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= limit)
            })
    }

    fn sub(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Bytes charged against a session budget and its manager's budget; dropping
/// it releases them.
#[derive(Debug, Default)]
pub struct Charge {
    budgets: Option<(Arc<MemoryBudget>, Arc<MemoryBudget>)>,
    bytes: usize,
}

impl Charge {
    /// A charge against nothing (for values that are not counted).
    pub fn none() -> Self {
        Self::default()
    }

    /// An empty charge against `session` and `manager`, to grow later.
    pub fn new(session: &Arc<MemoryBudget>, manager: &Arc<MemoryBudget>) -> Self {
        Self {
            budgets: Some((Arc::clone(session), Arc::clone(manager))),
            bytes: 0,
        }
    }

    /// Bytes this charge holds.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Changes the charge to `bytes`; `false` (and no change) when either
    /// budget cannot cover the growth.
    pub fn resize(&mut self, bytes: usize) -> bool {
        let Some((session, manager)) = &self.budgets else {
            self.bytes = bytes;
            return true;
        };
        let _reservation;
        if bytes <= self.bytes {
            session.sub(self.bytes - bytes);
            manager.sub(self.bytes - bytes);
        } else {
            let more = bytes - self.bytes;
            let lock = session.floor_lock.as_ref().filter(|_| manager.guard != 0);
            // Take the session state mutex first if needed. This section takes no other lock.
            // The manager budget has no mutex. Never hold this mutex across an await.
            _reservation = lock.map(|lock| lock.lock().unwrap_or_else(PoisonError::into_inner));
            let Ok(session_before) = session.try_add(more, session.limit) else {
                return false;
            };
            let within_floor = lock.is_some() && session_before + more <= CONTROL_FLOOR_BYTES;
            let guard = usize::from(!within_floor) * manager.guard;
            #[cfg(test)]
            if let Some(barrier) = tests::PAUSE_ADMISSION.take() {
                barrier.wait();
                barrier.wait();
            }
            if manager.try_add(more, manager.limit - guard).is_err() {
                session.sub(more);
                return false;
            }
        }
        self.bytes = bytes;
        true
    }

    /// Moves this charge's bytes into a new charge, leaving this one empty.
    #[must_use]
    pub fn split(&mut self) -> Self {
        Self {
            budgets: self.budgets.clone(),
            bytes: std::mem::take(&mut self.bytes),
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.resize(0);
    }
}

impl PartialEq for Charge {
    /// Charges never affect equality, so queued messages compare by content.
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Barrier;

    use super::*;

    std::thread_local! {
        pub(super) static PAUSE_ADMISSION: Cell<Option<Arc<Barrier>>> = const { Cell::new(None) };
    }

    #[test]
    fn charges_respect_both_budgets_and_release_on_drop() {
        let session = MemoryBudget::new(100);
        let manager = MemoryBudget::new(150);
        let mut first = Charge::new(&session, &manager);
        assert!(first.resize(80));
        assert!(!first.resize(101), "over the session budget");
        let other_session = MemoryBudget::new(100);
        let mut second = Charge::new(&other_session, &manager);
        assert!(!second.resize(71), "over the manager budget");
        assert_eq!((other_session.used(), manager.used()), (0, 80));
        assert!(second.resize(70));
        let moved = first.split();
        assert_eq!((first.bytes(), moved.bytes()), (0, 80));
        drop(moved);
        drop(second);
        assert_eq!(
            (session.used(), other_session.used(), manager.used()),
            (0, 0, 0)
        );
    }

    const MIB: usize = 1 << 20;
    const GUARD: &str = "Growth above the session floor cannot use the guard.";
    const LIMIT: &str = "Growth must stay within the hard limit.";
    fn hold(manager: &Arc<MemoryBudget>, bytes: usize) -> Charge {
        let mut charge = Charge::new(&MemoryBudget::with_floor(256 * MIB), manager);
        assert!(charge.resize(bytes));
        charge
    }
    #[test]
    fn a_session_at_its_floor_can_use_the_guard() {
        let manager = MemoryBudget::guarded(512 * MIB);
        let [mut first, mut second] = [(); 2].map(|()| {
            let mut charge = hold(&manager, 0);
            while charge.resize(charge.bytes() + MIB) {}
            charge
        });
        let mut floor = hold(&manager, 0);
        assert!(
            floor.resize(16 * MIB),
            "Growth within the session floor fits when the manager has room."
        );
        assert!(!floor.resize(16 * MIB + 1), "{GUARD}");
        let _floors = [(); 2].map(|()| hold(&manager, 16 * MIB));
        assert!(!hold(&manager, 0).resize(1), "{LIMIT}");
        assert!(first.resize(240 * MIB));
        assert!(!second.resize(second.bytes() + 1), "{GUARD}");
    }
    #[test]
    fn concurrent_growth_respects_the_guard_and_hard_limits() {
        // Check the guard and both hard limits when concurrent requests grow one session.
        let near_limit = [144 * MIB, 16 * MIB, 16 * MIB, 1];
        for (limit, pads, held, pair, admitted) in [
            (192 * MIB - 1, [0; 4], 144 * MIB - 1, false, 2),
            (192 * MIB, [0; 4], 144 * MIB - 1, false, 1),
            (512 * MIB, [232 * MIB, 0, 0, 0], 232 * MIB - 1, false, 1),
            (512 * MIB, [232 * MIB, 232 * MIB - 1, 0, 0], 0, true, 1),
            (192 * MIB, near_limit, 16 * MIB - 2, false, 1),
            (192 * MIB, [128 * MIB, 0, 0, 0], 16 * MIB - 1, false, 1),
            (512 * MIB, [0; 4], 256 * MIB - 1, false, 1),
            (512 * MIB, [0; 4], MIB - 1, true, 1),
        ] {
            let manager = MemoryBudget::guarded(limit);
            let background = pads.map(|bytes| hold(&manager, bytes));
            let session = if pair {
                MemoryBudget::new(MIB)
            } else {
                MemoryBudget::with_floor(256 * MIB)
            };
            let [mut first, mut second] = [(); 2].map(|()| Charge::new(&session, &manager));
            assert!(first.resize(held));
            std::thread::scope(|scope| {
                let barrier = (pads[0] == 128 * MIB).then(|| Arc::new(Barrier::new(2)));
                let pause = barrier.clone();
                let first = &mut first;
                scope.spawn(move || {
                    PAUSE_ADMISSION.set(pause);
                    first.resize(held + 1)
                });
                if let Some(barrier) = barrier {
                    barrier.wait();
                    if session.floor_lock.as_ref().unwrap().try_lock().is_ok() {
                        second.resize(1);
                    }
                    barrier.wait();
                }
                second.resize(1);
            });
            let sum = first.bytes() + second.bytes();
            assert_eq!(manager.used(), pads.iter().sum::<usize>() + sum);
            assert_eq!(session.used(), sum);
            drop((first, second, background));
            assert_eq!((session.used(), manager.used()), (0, 0));
            assert_eq!(sum, held + admitted, "{GUARD} {LIMIT}");
        }
    }
}
