//! The "Idle Agents" partition of a session's delegates.
//!
//! A delegate whose whole subtree is idle (the delegate and everything below
//! it is idle, parked, stopped or failed, with no background work) is filed
//! under the parent's "Idle Agents" row; a delegate with anything busy in or
//! below it stays in the normal list. [`Load`] is the per-subtree tally that
//! tells the two apart in O(1) and counts the failed sessions the row flags;
//! [`Kids`] keeps each parent's delegates already split, so flattening reads
//! exactly the rows it shows.

use std::mem;

use fleet_core::SessionId;

use super::session::{OrderKey, SessionRow};

/// What a subtree holds that the sidebar needs to know, as counts of sessions.
///
/// `busy` drives both the auto-collapse of a fully idle tree and the "Idle
/// Agents" group: a failed session is idle for both. `failed` is what the
/// group's row flags, so a failure folded away is still seen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Load {
    /// Starting, running, awaiting approval, or holding background work.
    pub(super) busy: u32,
    /// Failed (whether or not it also holds background work).
    pub(super) failed: u32,
    /// Sessions blocked on an approval.
    pub(super) needs: u32,
    /// Delegates that show no sign of work.
    pub(super) silent: u32,
}

impl Load {
    /// The contribution of one session.
    pub(super) fn of(row: &SessionRow) -> Self {
        Self {
            busy: u32::from(row.is_busy()),
            failed: u32::from(row.is_failed()),
            needs: u32::from(row.kind() == super::StateKind::AwaitingApproval),
            silent: u32::from(row.silent),
        }
    }

    /// What the session adds to its ancestors' tallies: its own load while
    /// it is shown, nothing while it is closed (a closed session's subtree is
    /// out of the tree, so it leaves its ancestors' tallies).
    pub(super) fn shown(row: &SessionRow) -> Self {
        if row.hidden {
            Self::default()
        } else {
            Self::of(row)
        }
    }

    pub(super) const fn is_zero(self) -> bool {
        self.busy == 0 && self.failed == 0 && self.needs == 0 && self.silent == 0
    }

    /// This load with `delta` applied (never below zero).
    pub(super) const fn apply(self, delta: Delta) -> Self {
        Self {
            busy: self.busy.saturating_add_signed(delta.busy),
            failed: self.failed.saturating_add_signed(delta.failed),
            needs: self.needs.saturating_add_signed(delta.needs),
            silent: self.silent.saturating_add_signed(delta.silent),
        }
    }

    /// The sum of two loads.
    pub(super) const fn plus(self, other: Self) -> Self {
        Self {
            busy: self.busy.saturating_add(other.busy),
            failed: self.failed.saturating_add(other.failed),
            needs: self.needs.saturating_add(other.needs),
            silent: self.silent.saturating_add(other.silent),
        }
    }
}

/// A signed change of a [`Load`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Delta {
    busy: i32,
    failed: i32,
    needs: i32,
    silent: i32,
}

impl Delta {
    /// A subtree with `load` joins.
    pub(super) fn enter(load: Load) -> Self {
        Self::between(Load::default(), load)
    }

    /// A subtree with `load` leaves.
    pub(super) fn leave(load: Load) -> Self {
        Self::between(load, Load::default())
    }

    /// From `old` to `new`.
    pub(super) fn between(old: Load, new: Load) -> Self {
        let signed = |n: u32| i32::try_from(n).unwrap_or(i32::MAX);
        Self {
            busy: signed(new.busy) - signed(old.busy),
            failed: signed(new.failed) - signed(old.failed),
            needs: signed(new.needs) - signed(old.needs),
            silent: signed(new.silent) - signed(old.silent),
        }
    }
}

/// The delegates of one session, split by whether their whole subtree is idle.
/// Each list is sorted by [`OrderKey`], so a partition keeps tab/creation
/// order.
#[derive(Debug, Default)]
pub(super) struct Kids {
    /// Direct delegates only, for the session glyph and work drawer.
    pub(super) work: Load,
    /// Delegates with something busy in or below them.
    pub(super) active: Vec<OrderKey>,
    /// Delegates whose whole subtree is idle: the "Idle Agents" row's members.
    pub(super) idle: Vec<OrderKey>,
    /// Failed sessions inside the members of `idle` (the members and
    /// everything below them), kept by the model as members change.
    pub(super) idle_failed: u32,
    /// Closed (hidden) delegates: in neither list, never shown or counted,
    /// kept so removing the parent's tree still finds them.
    pub(super) closed: Vec<OrderKey>,
    /// Delegates listed under their own worktree, project or directory
    /// instead of here (they work somewhere else, or arrived before this
    /// session), shown or closed. Logical children only: in no visual list,
    /// count or idle group of this session.
    pub(super) away: Vec<OrderKey>,
}

impl Kids {
    /// All delegates listed under this session (not `closed`, not `away`).
    pub(super) fn len(&self) -> usize {
        self.active.len() + self.idle.len()
    }

    /// Every delegate listed under this session in order, the two lists
    /// merged.
    pub(super) fn iter(&self) -> impl Iterator<Item = OrderKey> + '_ {
        merged(self.active.iter().copied(), self.idle.iter().copied())
    }

    /// [`Self::iter`] with the `away` delegates merged in: every logical
    /// child (closed away ones included; the caller filters).
    pub(super) fn iter_with_away(&self) -> impl Iterator<Item = OrderKey> + '_ {
        merged(self.iter(), self.away.iter().copied())
    }

    /// Files `key` in the list for `idle`.
    pub(super) fn insert(&mut self, key: OrderKey, idle: bool) {
        super::insert_sorted(self.list_mut(idle), key);
    }

    /// Drops `key` from whichever list holds it.
    pub(super) fn remove(&mut self, key: OrderKey) {
        super::remove_sorted(&mut self.active, key);
        super::remove_sorted(&mut self.idle, key);
        super::remove_sorted(&mut self.closed, key);
        super::remove_sorted(&mut self.away, key);
    }

    /// Every delegate, shown, closed or away, in no particular order.
    pub(super) fn all(&self) -> impl Iterator<Item = OrderKey> + '_ {
        self.active
            .iter()
            .chain(&self.idle)
            .chain(&self.closed)
            .chain(&self.away)
            .copied()
    }

    /// Every delegate nested under this session, shown or closed (not
    /// `away`), in no particular order.
    pub(super) fn nested(&self) -> impl Iterator<Item = OrderKey> + '_ {
        self.active
            .iter()
            .chain(&self.idle)
            .chain(&self.closed)
            .copied()
    }

    /// Moves `key` to the list for `idle`. Returns whether it moved (it was in
    /// the other list).
    pub(super) fn settle(&mut self, key: OrderKey, idle: bool) -> bool {
        let from = self.list_mut(!idle);
        let Ok(at) = from.binary_search(&key) else {
            return false;
        };
        from.remove(at);
        super::insert_sorted(self.list_mut(idle), key);
        true
    }

    /// Splits a list that holds every delegate in `active` (a fresh listing)
    /// by `is_idle`, keeping the order.
    pub(super) fn partition(&mut self, is_idle: impl Fn(SessionId) -> bool) {
        let all = mem::take(&mut self.active);
        let (idle, active) = all.into_iter().partition(|&(_, id)| is_idle(id));
        self.idle = idle;
        self.active = active;
    }

    const fn list_mut(&mut self, idle: bool) -> &mut Vec<OrderKey> {
        if idle {
            &mut self.idle
        } else {
            &mut self.active
        }
    }
}

/// Two sorted streams merged into one sorted stream.
fn merged<T: Ord + Copy>(
    a: impl Iterator<Item = T>,
    b: impl Iterator<Item = T>,
) -> impl Iterator<Item = T> {
    let (mut a, mut b) = (a.peekable(), b.peekable());
    std::iter::from_fn(move || match (a.peek(), b.peek()) {
        (Some(x), Some(y)) if x <= y => a.next(),
        (Some(_), None) => a.next(),
        _ => b.next(),
    })
}
