//! Decoded-memory budgets: what a peer's messages may hold in this process,
//! per session and across a manager.
//!
//! A [`Charge`] counts bytes against a session's budget and the manager's at
//! once, and releases both when dropped. The session manager charges
//! reassembly and each decoded message; the message's charge travels with it
//! through the session's queue into the RPC peer, which holds it until the
//! request's handler finishes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A byte budget shared by every [`Charge`] against it.
#[derive(Debug)]
pub struct MemoryBudget {
    used: AtomicUsize,
    limit: usize,
}

impl Default for MemoryBudget {
    /// An unlimited budget.
    fn default() -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit: usize::MAX,
        }
    }
}

impl MemoryBudget {
    /// A budget of `limit` bytes, none used.
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicUsize::new(0),
            limit,
        })
    }

    /// Bytes currently charged.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    /// Bytes still free.
    pub fn available(&self) -> usize {
        self.limit.saturating_sub(self.used())
    }

    fn try_add(&self, bytes: usize) -> bool {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .is_ok()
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
        if bytes <= self.bytes {
            session.sub(self.bytes - bytes);
            manager.sub(self.bytes - bytes);
        } else {
            let more = bytes - self.bytes;
            if !session.try_add(more) {
                return false;
            }
            if !manager.try_add(more) {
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
    use super::*;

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
}
