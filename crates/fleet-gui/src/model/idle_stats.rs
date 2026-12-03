//! What the "Idle Agents" page says about one group: the sessions folded under
//! a parent's `Idle Agents` row (its idle delegates and everything below
//! them), counted by state, harness and model, with their last-active range
//! and the rows of its list.
//!
//! [`idle_stats`] walks the whole folded subtree, so the page keeps the result
//! in an [`IdleStatsCache`] and recomputes only when the model changed.

use compact_str::CompactString;
use fleet_core::model::HarnessRef;
use fleet_core::{SessionId, Timestamp};

use super::{Model, SessionRow, StateKind};

/// The breakdown of one "Idle Agents" group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdleStats {
    /// The group's members: the parent's delegates whose whole subtree is idle
    /// (the sidebar row's count).
    pub members: u32,
    /// Sessions below the members (their delegates, and theirs).
    pub nested: u32,
    /// Idle, not after a failed turn.
    pub idle: u32,
    /// Parked.
    pub parked: u32,
    /// Stopped.
    pub stopped: u32,
    /// Failed, or idle after a failed turn ([`SessionRow::is_failed`]).
    pub failed: u32,
    /// Sessions per harness, most first (ties by first seen).
    pub by_harness: Vec<(HarnessRef, u32)>,
    /// Sessions per model (`None`: the harness default), most first.
    pub by_model: Vec<(Option<CompactString>, u32)>,
    /// The most recent and the oldest last activity in the group.
    pub newest: Option<Timestamp>,
    /// See [`Self::newest`].
    pub oldest: Option<Timestamp>,
    /// Every counted session in tree order, with its depth below the members
    /// (0 = a member): the page's list.
    pub rows: Vec<(SessionId, u8)>,
}

impl IdleStats {
    /// Every session counted: the members and those nested below them.
    #[must_use]
    pub const fn total(&self) -> u32 {
        self.members + self.nested
    }

    fn count(&mut self, row: &SessionRow, depth: u8) {
        if depth == 0 {
            self.members += 1;
        } else {
            self.nested += 1;
        }
        match row.kind() {
            _ if row.is_failed() => self.failed += 1,
            StateKind::Parked => self.parked += 1,
            StateKind::Stopped => self.stopped += 1,
            // Idle (a busy session is never folded into the group).
            _ => self.idle += 1,
        }
        tally(&mut self.by_harness, &row.harness);
        tally(&mut self.by_model, &row.model);
        let at = row.last_active_at;
        self.newest = Some(self.newest.map_or(at, |t| t.max(at)));
        self.oldest = Some(self.oldest.map_or(at, |t| t.min(at)));
        self.rows.push((row.id, depth));
    }
}

/// Adds one to `key`'s count. Linear: a group has a handful of distinct
/// harnesses and models.
fn tally<K: PartialEq + Clone>(counts: &mut Vec<(K, u32)>, key: &K) {
    match counts.iter_mut().find(|(k, _)| k == key) {
        Some((_, n)) => *n += 1,
        None => counts.push((key.clone(), 1)),
    }
}

/// The breakdown of `parent`'s "Idle Agents" group: its members
/// ([`Model::idle_members`]) and every shown session below them. Closed
/// (hidden) sessions are not counted. O(sessions in the group).
#[must_use]
pub fn idle_stats(model: &Model, parent: SessionId) -> IdleStats {
    let mut stats = IdleStats::default();
    // Depth-first in tree order: the stack holds what is left, last first.
    let mut stack: Vec<(&SessionRow, u8)> = model.idle_members(parent).map(|r| (r, 0)).collect();
    stack.reverse();
    while let Some((row, depth)) = stack.pop() {
        stats.count(row, depth);
        let at = stack.len();
        stack.extend(
            model
                .nested_children(row.id)
                .map(|r| (r, depth.saturating_add(1))),
        );
        stack[at..].reverse();
    }
    // Stable: equal counts keep the order they were first seen in.
    stats.by_harness.sort_by_key(|&(_, n)| std::cmp::Reverse(n));
    stats.by_model.sort_by_key(|&(_, n)| std::cmp::Reverse(n));
    stats
}

/// [`idle_stats`] kept between frames: recomputed only when the group, the
/// model's generation, or the model itself (`epoch`, bumped when a re-list
/// replaces the model, whose generation may then repeat) changed.
#[derive(Debug, Default)]
pub struct IdleStatsCache {
    key: Option<(SessionId, u64, u64)>,
    stats: IdleStats,
}

impl IdleStatsCache {
    /// The stats of `parent`'s group in `model`, the model being the
    /// `epoch`-th one the app holds.
    pub fn get(&mut self, model: &Model, parent: SessionId, epoch: u64) -> &IdleStats {
        let key = (parent, model.generation(), epoch);
        if self.key != Some(key) {
            self.stats = idle_stats(model, parent);
            self.key = Some(key);
        }
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::{HarnessKind, HarnessRef, Session, SessionState};
    use fleet_protocol::EventBody;

    use super::super::tests::{child_of, project, running, session, worktree};
    use super::super::{Model, NodeKey};
    use super::{IdleStatsCache, idle_stats};
    use fleet_core::Timestamp;

    fn failed() -> SessionState {
        SessionState::Failed {
            reason: "boom".into(),
        }
    }

    /// A model holding one top-level session with a mixed idle group under
    /// it, and the events that built it.
    struct Group {
        m: Model,
        events: Vec<EventBody>,
        root: Session,
        /// root > a (idle, codex, gpt) > a1 (failed) > a11 (stopped)
        a: Session,
        /// root > b (parked, claude, opus)
        b: Session,
        /// root > c (hidden, idle): closed, not counted
        c: Session,
        /// root > busy (running): not a member
        busy: Session,
    }

    fn push(m: &mut Model, s: &Session) {
        m.apply(EventBody::SessionUpserted(s.clone()));
        m.flush();
    }

    fn model_of(events: &[EventBody]) -> Model {
        let mut m = Model::default();
        m.apply_all(events.iter().cloned());
        m
    }

    fn group() -> Group {
        let proj = project("p");
        let wt = worktree(&proj);
        let root = session(Some(&proj), Some(&wt), SessionState::Idle);
        let kid = |parent: &Session, state, order, active| {
            let mut s = child_of(parent, state);
            s.tab_order = order;
            s.last_active_at = Timestamp(active);
            s
        };
        let mut a = kid(&root, SessionState::Idle, 1, 500);
        a.harness = HarnessRef::new(HarnessKind::Codex);
        a.model = Some("gpt".into());
        let a1 = kid(&a, failed(), 1, 300);
        let a11 = kid(&a1, SessionState::Stopped, 1, 100);
        let mut b = kid(&root, SessionState::Parked, 2, 900);
        b.harness = HarnessRef::new(HarnessKind::Claude);
        b.model = Some("opus".into());
        let mut c = kid(&root, SessionState::Idle, 3, 5_000);
        c.hidden = true;
        let busy = kid(&root, running(), 4, 7_000);
        let mut events = vec![
            EventBody::ProjectUpserted(proj),
            EventBody::WorktreeUpserted(wt),
        ];
        events.extend(
            [&root, &a, &a1, &a11, &b, &c, &busy].map(|s| EventBody::SessionUpserted(s.clone())),
        );
        Group {
            m: model_of(&events),
            events,
            root,
            a,
            b,
            c,
            busy,
        }
    }

    #[test]
    fn a_mixed_group_counts_every_folded_session_by_state_harness_and_model() {
        let g = group();
        let s = idle_stats(&g.m, g.root.id);
        assert_eq!((s.members, s.nested, s.total()), (2, 2, 4));
        assert_eq!(
            (s.idle, s.parked, s.stopped, s.failed),
            (1, 1, 1, 1),
            "a idle, b parked, a11 stopped, a1 failed"
        );
        let fake = HarnessRef::new(HarnessKind::Fake);
        assert_eq!(
            s.by_harness,
            vec![
                (fake, 2),
                (HarnessRef::new(HarnessKind::Codex), 1),
                (HarnessRef::new(HarnessKind::Claude), 1),
            ]
        );
        assert_eq!(
            s.by_model,
            vec![(None, 2), (Some("gpt".into()), 1), (Some("opus".into()), 1)]
        );
        assert_eq!(
            (s.newest, s.oldest),
            (Some(Timestamp(900)), Some(Timestamp(100)))
        );
        let a1 = g.m.children(g.a.id).map(|r| r.id).collect::<Vec<_>>();
        let a11 = g.m.children(a1[0]).map(|r| r.id).collect::<Vec<_>>();
        assert_eq!(
            s.rows,
            vec![(g.a.id, 0), (a1[0], 1), (a11[0], 2), (g.b.id, 0)],
            "tree order, depth below the members"
        );
    }

    #[test]
    fn hidden_and_busy_delegates_are_not_counted() {
        let g = group();
        let s = idle_stats(&g.m, g.root.id);
        assert!(
            !s.rows
                .iter()
                .any(|&(id, _)| id == g.c.id || id == g.busy.id)
        );
        assert_eq!(g.m.idle_members(g.root.id).count(), 2);
        assert_eq!(
            g.m.child_count(NodeKey::IdleGroup(g.root.id)),
            2,
            "the page and the sidebar row count the same members"
        );
    }

    #[test]
    fn the_cache_follows_membership_events() {
        let mut g = group();
        let mut cache = IdleStatsCache::default();
        assert_eq!(cache.get(&g.m, g.root.id, 0).members, 2);
        // The busy delegate settles: it joins the group.
        g.busy.state = SessionState::Idle;
        push(&mut g.m, &g.busy);
        assert_eq!(cache.get(&g.m, g.root.id, 0).members, 3);
        // A member starts a turn: it leaves.
        g.b.state = running();
        push(&mut g.m, &g.b);
        let s = cache.get(&g.m, g.root.id, 0);
        assert_eq!((s.members, s.parked), (2, 0));
    }

    #[test]
    fn the_cache_is_dropped_when_the_model_is_replaced_with_the_same_generation() {
        let g = group();
        let mut cache = IdleStatsCache::default();
        assert_eq!(cache.get(&g.m, g.root.id, 0).members, 2);
        // A re-list of the same sessions where b is running: as many changes
        // applied, so the same generation, but one member fewer.
        let mut b = g.b.clone();
        b.state = running();
        let events: Vec<EventBody> = g
            .events
            .iter()
            .map(|e| match e {
                EventBody::SessionUpserted(s) if s.id == b.id => {
                    EventBody::SessionUpserted(b.clone())
                }
                e => e.clone(),
            })
            .collect();
        let relisted = model_of(&events);
        assert_eq!(relisted.generation(), g.m.generation());
        // Keyed by generation alone the stale stats would stay.
        assert_eq!(cache.get(&relisted, g.root.id, 0).members, 2);
        assert_eq!(cache.get(&relisted, g.root.id, 1).members, 1);
    }
}
