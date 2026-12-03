//! The user's order of sibling projects, worktrees and sessions
//! (ARCHITECTURE section 3, "Order").
//!
//! Every orderable row has a sort key: `Project::rank` / `Worktree::rank`
//! when set, else its creation time in milliseconds; a session's
//! `tab_order`, which starts out as its creation time too. Siblings sort by
//! `(key, id)`. A row nobody has moved therefore keeps its creation order,
//! and a new row (created now) sorts after every existing one.
//!
//! Moving a row picks a key between its new neighbours ([`plan_move`]), so a
//! move writes one row. Keys stay at or below the current time (the
//! `ceiling`), which keeps the "new rows go last" rule true. Only when two
//! neighbours have no integer left between them are the siblings spread out
//! again (a rebalance, O(siblings), rare).

use serde::{Deserialize, Serialize};

/// Where a moved row lands relative to its anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    /// Immediately before the anchor.
    Before,
    /// Immediately after the anchor.
    After,
}

/// Gap left before the first sibling when a row moves to the front:
/// about 50 days of milliseconds, room for 32 halvings before a rebalance.
pub const FRONT_GAP: i64 = 1 << 32;

/// Why a move was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MoveError {
    /// The moved row is not among the siblings.
    #[error("the moved item is not in this list")]
    NotFound,
    /// The anchor is not a sibling of the moved row.
    #[error("the anchor is not a sibling of the moved item")]
    NotSibling,
    /// The moved row and the anchor are the same.
    #[error("an item cannot be moved relative to itself")]
    SelfAnchor,
}

/// The key writes that put `moving` immediately `place` `anchor`.
///
/// `siblings` is every sibling (the moved row and the anchor included) with
/// its current key, sorted by `(key, id)`. `ceiling` is the current time in
/// milliseconds: no key is placed above it, so rows created later still sort
/// last. The answer is empty when the row is already there, one write in
/// the common case, and the changed rows of a rebalance when the neighbours
/// leave no room. (A ceiling within `siblings.len()` of `i64::MIN` cannot
/// hold every key below it; the rebalance then steps past it. A real clock
/// is never there.)
///
/// # Errors
/// [`MoveError`] when `moving` or `anchor` is not in `siblings`, or when
/// they are the same row.
pub fn plan_move<I: Copy + Eq>(
    siblings: &[(I, i64)],
    moving: I,
    anchor: I,
    place: Place,
    ceiling: i64,
) -> Result<Vec<(I, i64)>, MoveError> {
    if moving == anchor {
        return Err(MoveError::SelfAnchor);
    }
    let from = siblings
        .iter()
        .position(|&(id, _)| id == moving)
        .ok_or(MoveError::NotFound)?;
    let rest: Vec<(I, i64)> = siblings
        .iter()
        .copied()
        .filter(|&(id, _)| id != moving)
        .collect();
    let at = rest
        .iter()
        .position(|&(id, _)| id == anchor)
        .ok_or(MoveError::NotSibling)?;
    let slot = match place {
        Place::Before => at,
        Place::After => at + 1,
    };
    if slot == from {
        return Ok(Vec::new());
    }
    let lo = slot.checked_sub(1).map(|i| i128::from(rest[i].1));
    let hi = rest.get(slot).map(|&(_, key)| i128::from(key));
    let ceiling = i128::from(ceiling);
    // i128: keys span all of i64 (`tab_order` is unrestricted on the wire).
    let key = match (lo, hi) {
        (Some(lo), Some(hi)) => (hi - lo >= 2).then(|| lo + (hi - lo) / 2),
        // At or past the ceiling there is no room left below it: rebalance.
        (Some(lo), None) => (ceiling > lo).then(|| lo + (ceiling - lo + 1) / 2),
        (None, Some(hi)) => [i128::from(FRONT_GAP), 1]
            .into_iter()
            .map(|gap| hi - gap)
            .find(|&key| key >= i128::from(i64::MIN)),
        (None, None) => None,
    };
    if let Some(key) = key.and_then(|key| i64::try_from(key).ok()) {
        return Ok(vec![(moving, key)]);
    }
    let mut order = rest;
    order.insert(slot, siblings[from]);
    Ok(rebalance(&order, ceiling))
}

/// Spreads `order` evenly between its lowest key and `ceiling`, keeping the
/// sequence, and answers the rows whose key changed. Keys above `ceiling`
/// (a clock that went back) are pulled down to it, so rows created later
/// sort last again.
fn rebalance<I: Copy + Eq>(order: &[(I, i64)], ceiling: i128) -> Vec<(I, i64)> {
    let n = i128::try_from(order.len()).unwrap_or(i128::MAX).max(1);
    let lowest = order
        .iter()
        .map(|&(_, key)| i128::from(key))
        .min()
        .unwrap_or(0);
    let start = lowest.min(ceiling - n).max(i128::from(i64::MIN));
    let step = ((ceiling - start) / n).max(1);
    let mut writes = Vec::new();
    for (&(id, old), key) in order.iter().zip((0..).map(|i: i128| start + i * step)) {
        let key = i64::try_from(key).unwrap_or(i64::MAX);
        if old != key {
            writes.push((id, key));
        }
    }
    writes
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000;

    fn apply(siblings: &[(u32, i64)], writes: &[(u32, i64)]) -> Vec<u32> {
        let mut all: Vec<(i64, u32)> = siblings
            .iter()
            .map(|&(id, key)| {
                let key = writes
                    .iter()
                    .find(|&&(w, _)| w == id)
                    .map_or(key, |&(_, k)| k);
                (key, id)
            })
            .collect();
        all.sort_unstable();
        all.into_iter().map(|(_, id)| id).collect()
    }

    fn check(siblings: &[(u32, i64)], moving: u32, anchor: u32, place: Place, want: &[u32]) {
        let writes = plan_move(siblings, moving, anchor, place, NOW).unwrap();
        assert!(writes.iter().all(|&(_, k)| k <= NOW), "{writes:?}");
        assert_eq!(apply(siblings, &writes), want);
    }

    #[test]
    fn middle_move_writes_one_row() {
        let s = [(1, 100), (2, 200), (3, 300), (4, 400)];
        let w = plan_move(&s, 4, 2, Place::Before, NOW).unwrap();
        assert_eq!(w, vec![(4, 150)]);
        check(&s, 1, 3, Place::After, &[2, 3, 1, 4]);
    }

    #[test]
    fn first_and_last() {
        let s = [(1, 100), (2, 200), (3, 300)];
        check(&s, 3, 1, Place::Before, &[3, 1, 2]);
        let w = plan_move(&s, 1, 3, Place::After, NOW).unwrap();
        assert_eq!(w.len(), 1);
        assert!(w[0].1 > 300 && w[0].1 <= NOW);
        check(&s, 1, 3, Place::After, &[2, 3, 1]);
    }

    #[test]
    fn a_later_row_still_sorts_after_a_moved_last_row() {
        let s = [(1, 100), (2, 200)];
        let w = plan_move(&s, 1, 2, Place::After, NOW).unwrap();
        assert!(
            w[0].1 < NOW + 1,
            "a row created after the move must sort last"
        );
    }

    #[test]
    fn no_op_when_already_in_place() {
        let s = [(1, 100), (2, 200), (3, 300)];
        assert_eq!(plan_move(&s, 2, 1, Place::After, NOW), Ok(vec![]));
        assert_eq!(plan_move(&s, 2, 3, Place::Before, NOW), Ok(vec![]));
    }

    #[test]
    fn dense_gap_rebalances_only_siblings_and_keeps_order() {
        let s = [(1, 100), (2, 101), (3, 102), (4, 103)];
        let w = plan_move(&s, 4, 2, Place::Before, NOW).unwrap();
        assert!(w.len() > 1, "a dense gap forces a rebalance: {w:?}");
        check(&s, 4, 2, Place::Before, &[1, 4, 2, 3]);
    }

    #[test]
    fn equal_keys_rebalance() {
        let s = [(1, 100), (2, 100), (3, 100)];
        check(&s, 3, 2, Place::Before, &[1, 3, 2]);
    }

    #[test]
    fn repeated_front_moves_then_rebalance() {
        let mut s: Vec<(u32, i64)> = vec![(1, 100), (2, 200), (3, 300)];
        for round in 0..80 {
            let (last, first) = (s[s.len() - 1].0, s[0].0);
            let w = plan_move(&s, last, first, Place::Before, NOW).unwrap();
            let order = apply(&s, &w);
            assert_eq!(order[0], last, "round {round}");
            s = order
                .iter()
                .map(|&id| {
                    let key = w
                        .iter()
                        .find(|&&(x, _)| x == id)
                        .map_or_else(|| s.iter().find(|&&(x, _)| x == id).unwrap().1, |&(_, k)| k);
                    (id, key)
                })
                .collect();
        }
    }

    #[test]
    fn clock_behind_last_key_still_moves_last() {
        let s = [(1, NOW + 10), (2, NOW + 20)];
        let w = plan_move(&s, 1, 2, Place::After, NOW).unwrap();
        assert_eq!(apply(&s, &w), [2, 1]);
    }

    #[test]
    fn rebalance_keeps_the_moved_row_even_when_its_new_key_is_its_old_one() {
        let s = [(1, -100), (2, -99), (3, 100), (4, 200)];
        let w = plan_move(&s, 4, 2, Place::Before, 300).unwrap();
        assert_eq!(apply(&s, &w), [1, 4, 2, 3]);
    }

    #[test]
    fn tail_moves_within_one_millisecond_stay_at_or_below_now() {
        let mut s = vec![(1, 100), (2, NOW)];
        for (moving, anchor) in [(1, 2), (2, 1), (1, 2), (2, 1)] {
            let w = plan_move(&s, moving, anchor, Place::After, NOW).unwrap();
            assert!(w.iter().all(|&(_, k)| k <= NOW), "{w:?}");
            for (id, key) in w {
                s.iter_mut().find(|(x, _)| *x == id).unwrap().1 = key;
            }
            s.sort_unstable_by_key(|&(id, key)| (key, id));
            assert_eq!(s.last().unwrap().0, moving);
        }
        // A row created now still sorts after both.
        assert!(s.iter().all(|&(_, k)| (k, 0) < (NOW, 9)));
    }

    #[test]
    fn extreme_keys_do_not_overflow() {
        let s = [(1, i64::MIN), (2, i64::MAX), (3, i64::MAX)];
        let w = plan_move(&s, 3, 2, Place::Before, NOW).unwrap();
        assert_eq!(apply(&s, &w), [1, 3, 2]);
        let s = [(1, i64::MIN), (2, i64::MIN + 1)];
        let w = plan_move(&s, 2, 1, Place::Before, NOW).unwrap();
        assert_eq!(apply(&s, &w), [2, 1]);
        let s = [(1, i64::MAX - 1), (2, i64::MAX)];
        let w = plan_move(&s, 1, 2, Place::After, NOW).unwrap();
        assert_eq!(apply(&s, &w), [2, 1]);
    }

    #[test]
    fn refusals() {
        let s = [(1, 100), (2, 200)];
        assert_eq!(
            plan_move(&s, 1, 1, Place::After, NOW),
            Err(MoveError::SelfAnchor)
        );
        assert_eq!(
            plan_move(&s, 9, 1, Place::After, NOW),
            Err(MoveError::NotFound)
        );
        assert_eq!(
            plan_move(&s, 1, 9, Place::After, NOW),
            Err(MoveError::NotSibling)
        );
    }
}
