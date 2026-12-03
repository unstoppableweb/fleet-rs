//! The sessions a daemon interrupted (`Session.interrupted`), as the
//! Interrupted Sessions page lists them, and the page's selection. Pure Rust:
//! no GPUI.
//!
//! Every interrupted session has its own record, delegates included. The page
//! lists *top-level rows*: an interrupted session whose root is itself, or
//! whose root is not interrupted. A root's row counts its interrupted
//! delegates, since resuming the root brings them back with it.
//!
//! The model keeps the set per event ([`Interrupted::insert`],
//! [`Interrupted::remove`]) with the number of rows as a counter, so the
//! sidebar's count is O(1) per frame and nothing scans all sessions.

use fleet_core::SessionId;
use fleet_core::model::InterruptionCause;

use super::ids::{IdMap, IdSet};

/// The interrupted sessions and the page's selection of them.
#[derive(Debug, Default)]
pub struct Interrupted {
    /// Each interrupted session, with its root.
    members: IdMap<SessionId, SessionId>,
    /// The cause recorded on each interrupted member.
    causes: IdMap<SessionId, InterruptionCause>,
    /// Usage-limit members, for constant-time sidebar visibility.
    usage_limited: usize,
    /// Per root, its interrupted delegates (the root itself not counted).
    delegates: IdMap<SessionId, u32>,
    /// Interrupted delegates whose root is interrupted too: listed under it,
    /// not as rows of their own.
    covered: usize,
    /// The rows the person ticked on the page. Only top-level rows.
    picked: IdSet<SessionId>,
    /// The active cause filter, used to keep picks on visible rows as records change.
    filter: InterruptedFilter,
    /// Bumped whenever the rows or a record change, so the page re-sorts
    /// and re-measures only then.
    version: u64,
}

impl Interrupted {
    /// Adds an interrupted member with the default shutdown cause.
    ///
    /// This keeps the model's grouping helpers useful without a full session
    /// record. Production listings use [`Self::insert_with_cause`].
    pub fn insert(&mut self, id: SessionId, root: SessionId) {
        self.insert_with_cause(id, root, InterruptionCause::Shutdown);
    }

    /// Records that `id` (whose root is `root`) is interrupted, or that its
    /// record changed (a failed resume adds its reason).
    pub(super) fn insert_with_cause(
        &mut self,
        id: SessionId,
        root: SessionId,
        cause: InterruptionCause,
    ) {
        self.version += 1;
        let previous_cause = self.causes.insert(id, cause);
        let cause_changed = previous_cause != Some(cause);
        match previous_cause {
            Some(InterruptionCause::UsageLimit) if cause != InterruptionCause::UsageLimit => {
                self.usage_limited -= 1;
            }
            Some(previous)
                if previous != InterruptionCause::UsageLimit
                    && cause == InterruptionCause::UsageLimit =>
            {
                self.usage_limited += 1;
            }
            None if cause == InterruptionCause::UsageLimit => self.usage_limited += 1,
            _ => {}
        }
        if self.members.insert(id, root).is_some() {
            if cause_changed {
                self.retain_visible_picks();
            }
            return;
        }
        if id == root {
            // Its delegates become part of its row.
            self.covered += self.delegates.get(&id).copied().unwrap_or(0) as usize;
            self.retain_visible_picks();
        } else {
            *self.delegates.entry(root).or_default() += 1;
            if self.members.contains_key(&root) {
                self.covered += 1;
            }
        }
    }

    /// Records that `id` is no longer interrupted (resumed, dismissed,
    /// removed). A no-op when it was not.
    pub fn remove(&mut self, id: SessionId) {
        let Some(root) = self.members.remove(&id) else {
            return;
        };
        self.version += 1;
        if self.causes.remove(&id) == Some(InterruptionCause::UsageLimit) {
            self.usage_limited -= 1;
        }
        self.picked.remove(&id);
        if id == root {
            self.covered -= self.delegates.get(&id).copied().unwrap_or(0) as usize;
        } else {
            if let Some(n) = self.delegates.get_mut(&root) {
                *n -= 1;
                if *n == 0 {
                    self.delegates.remove(&root);
                }
            }
            if self.members.contains_key(&root) {
                self.covered -= 1;
            }
        }
    }

    /// The number of top-level rows. O(1).
    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len() - self.covered
    }

    /// Whether nothing is interrupted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Whether any member stopped on a usage limit. O(1).
    #[must_use]
    pub(crate) const fn has_usage_limited(&self) -> bool {
        self.usage_limited > 0
    }

    /// Whether any member's own record has `cause`.
    #[must_use]
    pub(crate) fn has_cause(&self, cause: InterruptionCause) -> bool {
        self.causes.values().any(|&c| c == cause)
    }

    /// Bumped whenever the rows or a record change.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// Whether `id` is a top-level row.
    #[must_use]
    pub fn is_row(&self, id: SessionId) -> bool {
        self.members
            .get(&id)
            .is_some_and(|&root| root == id || !self.members.contains_key(&root))
    }

    /// The top-level rows, in no order. O(interrupted sessions).
    pub fn rows(&self) -> impl Iterator<Item = SessionId> + '_ {
        self.members.keys().copied().filter(|&id| self.is_row(id))
    }

    /// Top-level rows whose own interruption cause matches `filter`.
    ///
    /// Unlike [`Self::rows`], this groups only members that match the filter.
    /// A matching delegate is a row when its root is absent from the filtered
    /// set, even if that root is interrupted for another cause.
    pub(crate) fn rows_for(
        &self,
        filter: InterruptedFilter,
    ) -> impl Iterator<Item = SessionId> + '_ {
        self.members
            .keys()
            .copied()
            .filter(move |&id| self.is_row_for(id, filter))
    }

    /// Whether `id` is a top-level row under `filter`.
    #[must_use]
    fn is_row_for(&self, id: SessionId, filter: InterruptedFilter) -> bool {
        let Some(&root) = self.members.get(&id) else {
            return false;
        };
        if filter == InterruptedFilter::All {
            return root == id || !self.members.contains_key(&root);
        }
        if !self.cause_matches(id, filter) {
            return false;
        }
        root == id || !self.cause_matches(root, filter)
    }

    fn cause_matches(&self, id: SessionId, filter: InterruptedFilter) -> bool {
        matches!(
            (filter, self.causes.get(&id)),
            (
                InterruptedFilter::UsageLimit,
                Some(InterruptionCause::UsageLimit)
            ) | (
                InterruptedFilter::Restart,
                Some(InterruptionCause::Shutdown | InterruptionCause::Crash),
            ) | (InterruptedFilter::All, Some(_))
        )
    }

    /// Keeps ticks only on rows that remain visible under the current filter.
    fn retain_visible_picks(&mut self) {
        let mut picked = std::mem::take(&mut self.picked);
        picked.retain(|&id| self.is_row_for(id, self.filter));
        self.picked = picked;
    }

    /// Sets the active page filter for later event and relist updates.
    pub(crate) fn set_filter(&mut self, filter: InterruptedFilter) {
        if self.filter != filter {
            self.filter = filter;
            self.version += 1;
        }
    }

    /// The interrupted delegates a row brings back with it (0 for a delegate
    /// row).
    #[must_use]
    pub fn delegates_of(&self, id: SessionId) -> u32 {
        if self.members.get(&id) == Some(&id) {
            self.delegates.get(&id).copied().unwrap_or(0)
        } else {
            0
        }
    }

    /// The interrupted delegates a row brings back under `filter`: only
    /// those whose own record matches it (the daemon leaves the others out
    /// of a request that names a cause).
    // shortcut: walks the members once per row; cache per filter if the
    // page ever lists thousands of interrupted delegates.
    #[must_use]
    pub(crate) fn delegates_of_for(&self, id: SessionId, filter: InterruptedFilter) -> u32 {
        if filter == InterruptedFilter::All {
            return self.delegates_of(id);
        }
        if self.members.get(&id) != Some(&id) {
            return 0;
        }
        let count = self
            .members
            .iter()
            .filter(|&(&member, &root)| {
                root == id && member != id && self.cause_matches(member, filter)
            })
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    /// Interrupted delegates of a row that match `filter`, with each
    /// delegate's own cause for cause-specific requests.
    pub(crate) fn delegates_for(
        &self,
        id: SessionId,
        filter: InterruptedFilter,
    ) -> impl Iterator<Item = (SessionId, InterruptionCause)> + '_ {
        self.members.iter().filter_map(move |(&member, &root)| {
            if root == id && member != id && self.cause_matches(member, filter) {
                self.causes
                    .get(&member)
                    .copied()
                    .map(|cause| (member, cause))
            } else {
                None
            }
        })
    }

    /// The cause recorded on an interrupted member.
    #[must_use]
    pub(crate) fn cause_of(&self, id: SessionId) -> Option<InterruptionCause> {
        self.causes.get(&id).copied()
    }

    /// Ticks or unticks a row. A session that is not a row is ignored.
    pub fn toggle(&mut self, id: SessionId) {
        if !self.picked.remove(&id) && self.is_row(id) {
            self.picked.insert(id);
        }
    }

    /// Ticks or unticks a row visible under `filter`.
    pub(crate) fn toggle_for(&mut self, id: SessionId, filter: InterruptedFilter) {
        if !self.picked.remove(&id) && self.is_row_for(id, filter) {
            self.picked.insert(id);
        }
    }

    /// Whether the row is ticked.
    #[must_use]
    pub fn is_picked(&self, id: SessionId) -> bool {
        self.picked.contains(&id)
    }

    /// How many rows are ticked.
    #[must_use]
    pub fn picked_len(&self) -> usize {
        self.picked.len()
    }

    /// The number of ticked rows still visible under `filter`.
    #[must_use]
    pub(crate) fn picked_len_for(&self, filter: InterruptedFilter) -> usize {
        self.picked
            .iter()
            .filter(|&&id| self.is_row_for(id, filter))
            .count()
    }

    /// The ticked rows to act on, or `None` when nothing is ticked: an empty
    /// selection disables the actions, it never means "all".
    #[must_use]
    pub fn picked(&self) -> Option<Vec<SessionId>> {
        (!self.picked.is_empty()).then(|| self.picked.iter().copied().collect())
    }

    /// Ticked rows visible under `filter`, or `None` when none remain.
    #[must_use]
    pub(crate) fn picked_for(&self, filter: InterruptedFilter) -> Option<Vec<SessionId>> {
        let picked: Vec<_> = self
            .picked
            .iter()
            .copied()
            .filter(|&id| self.is_row_for(id, filter))
            .collect();
        (!picked.is_empty()).then_some(picked)
    }

    /// Unticks everything.
    pub fn clear_picks(&mut self) {
        self.picked.clear();
    }

    /// Keeps the ticks of `old` (the model a relist replaces) on the rows
    /// this one still has, and moves the version past `old`'s, so a view that
    /// cached `old`'s rows by version rebuilds them.
    pub fn inherit_picks(&mut self, old: &mut Self) {
        self.version += old.version + 1;
        self.filter = old.filter;
        let picked = std::mem::take(&mut old.picked);
        self.picked = picked
            .into_iter()
            .filter(|&id| self.is_row_for(id, self.filter))
            .collect();
    }
}

/// Which interruption causes the page shows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum InterruptedFilter {
    /// Every interrupted session.
    #[default]
    All,
    /// Sessions whose own record names a usage limit.
    UsageLimit,
    /// Sessions whose own record names a daemon shutdown or crash.
    Restart,
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{Interruption, InterruptionCause, Session, SessionState};
    use fleet_protocol::EventBody;

    use super::super::tests::{project, session, worktree};
    use super::super::{ExpandDefaults, Model, Snapshot};
    use super::*;

    fn interrupted(mut s: Session) -> Session {
        s.interrupted = Some(Box::new(Interruption {
            at: Timestamp(1_000),
            cause: InterruptionCause::Shutdown,
            mid_turn: true,
            cancelled_approvals: 0,
            continued: false,
            resume_error: None,
            limit: None,
        }));
        s
    }

    fn delegate_of(root: &Session, state: SessionState) -> Session {
        let mut d = session(None, None, state);
        d.parent = Some(root.id);
        d.root = root.id;
        d.depth = 1;
        d.project_id = root.project_id;
        d.worktree_id = root.worktree_id;
        d
    }

    #[test]
    fn the_count_follows_session_events_and_counts_delegates_under_their_root() {
        let p = project("p");
        let w = worktree(&p);
        let mut m = Model::new(ExpandDefaults::default());
        m.apply(EventBody::ProjectUpserted(p.clone()));
        m.apply(EventBody::WorktreeUpserted(w.clone()));
        let root = interrupted(session(Some(&p), Some(&w), SessionState::Parked));
        let other = interrupted(session(Some(&p), Some(&w), SessionState::Parked));
        let delegate = interrupted(delegate_of(&root, SessionState::Parked));
        // The delegate first: until its root arrives it is a row of its own.
        m.apply(EventBody::SessionUpserted(delegate.clone()));
        assert_eq!(m.interrupted().len(), 1);
        m.apply(EventBody::SessionUpserted(root.clone()));
        m.apply(EventBody::SessionUpserted(other.clone()));
        assert_eq!(m.interrupted().len(), 2, "the delegate is under its root");
        assert_eq!(m.interrupted().delegates_of(root.id), 1);
        // The root resumes: its record clears, the delegate's has not yet.
        let mut resumed = root.clone();
        resumed.interrupted = None;
        resumed.state = SessionState::Idle;
        m.apply(EventBody::SessionUpserted(resumed));
        assert_eq!(m.interrupted().len(), 2);
        assert!(m.interrupted().is_row(delegate.id));
        let mut back = delegate;
        back.interrupted = None;
        m.apply(EventBody::SessionUpserted(back));
        assert_eq!(m.interrupted().len(), 1);
        // The worktree goes, with its sessions.
        m.apply(EventBody::WorktreeRemoved {
            id: w.id,
            project: p.id,
        });
        assert_eq!(m.interrupted().len(), 0);
        assert!(m.interrupted().is_empty());
    }

    #[test]
    fn a_listing_builds_the_set_and_a_relist_keeps_the_ticks() {
        let root = interrupted(session(None, None, SessionState::Parked));
        let delegate = interrupted(delegate_of(&root, SessionState::Parked));
        let plain = session(None, None, SessionState::Idle);
        let snapshot = |sessions: Vec<Session>| Snapshot {
            projects: Vec::new(),
            worktrees: Vec::new(),
            sessions: sessions.into_iter().map(Into::into).collect(),
        };
        let mut old = Model::from_snapshot(
            snapshot(vec![delegate.clone(), root.clone(), plain.clone()]),
            ExpandDefaults::default(),
        );
        assert_eq!(old.interrupted().len(), 1);
        assert_eq!(old.interrupted().delegates_of(root.id), 1);
        old.interrupted_mut().toggle(root.id);
        let mut new = Model::from_snapshot(
            snapshot(vec![root.clone(), delegate, plain]),
            ExpandDefaults::default(),
        );
        new.inherit_view_state(&mut old);
        assert_eq!(new.interrupted().picked(), Some(vec![root.id]));
    }

    #[test]
    fn a_root_row_counts_its_delegates_and_a_delegate_alone_is_its_own_row() {
        let (root, a, b) = (SessionId::new(), SessionId::new(), SessionId::new());
        let mut set = Interrupted::default();
        // Delegates first: their root is not interrupted, so each is a row.
        set.insert(a, root);
        set.insert(b, root);
        assert_eq!(set.len(), 2);
        assert!(set.is_row(a));
        assert_eq!(set.delegates_of(a), 0);
        // The root arrives: one row carrying both.
        set.insert(root, root);
        assert_eq!(set.len(), 1);
        assert!(!set.is_row(a));
        assert_eq!(set.delegates_of(root), 2);
        assert_eq!(set.rows().collect::<Vec<_>>(), vec![root]);
        // The root resumes before its delegates' records clear.
        set.remove(root);
        assert_eq!(set.len(), 2);
        set.remove(a);
        set.remove(b);
        assert_eq!(set.len(), 0);
        assert!(set.is_empty());
        // Removing what is not there changes nothing.
        set.remove(a);
        assert_eq!(set.len(), 0);
    }

    #[test]
    fn inserting_twice_counts_once() {
        let (root, a) = (SessionId::new(), SessionId::new());
        let mut set = Interrupted::default();
        set.insert(root, root);
        set.insert(a, root);
        let version = set.version();
        set.insert(a, root);
        set.insert(root, root);
        assert_eq!(set.len(), 1);
        assert_eq!(set.delegates_of(root), 1);
        assert!(set.version() > version, "a changed record re-measures");
    }

    #[test]
    fn the_selection_drops_rows_that_go_and_empty_means_no_action() {
        let (x, y, root, d) = (
            SessionId::new(),
            SessionId::new(),
            SessionId::new(),
            SessionId::new(),
        );
        let mut set = Interrupted::default();
        set.insert(x, x);
        set.insert(y, y);
        set.insert(d, root);
        assert_eq!(set.picked(), None);
        set.toggle(x);
        set.toggle(d);
        assert_eq!(set.picked_len(), 2);
        // Its root arrives: the delegate is no longer a row of its own.
        set.insert(root, root);
        assert!(!set.is_picked(d));
        assert_eq!(set.picked(), Some(vec![x]));
        // A delegate under a row cannot be ticked.
        set.toggle(d);
        assert!(!set.is_picked(d));
        // The ticked row resumes: nothing is left to act on, never "all".
        set.remove(x);
        assert_eq!(set.picked(), None);
        set.toggle(y);
        set.toggle(y);
        assert_eq!(set.picked(), None);
    }

    #[test]
    fn a_relist_keeps_the_ticks_of_rows_it_still_has() {
        let (x, y) = (SessionId::new(), SessionId::new());
        let mut old = Interrupted::default();
        old.insert(x, x);
        old.insert(y, y);
        old.toggle(x);
        old.toggle(y);
        let mut new = Interrupted::default();
        new.insert(x, x);
        let cached = old.version();
        new.inherit_picks(&mut old);
        assert_eq!(new.picked(), Some(vec![x]));
        // A fresh set counts from zero; a view keyed on the version must
        // still see the replacement as a change.
        assert!(new.version() > cached, "a relist invalidates cached rows");
    }
}
