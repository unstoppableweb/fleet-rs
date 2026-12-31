//! Delegations waiting for admission (`Delegation::waiting_on`): a slot of
//! their tree, or a live session of the daemon.
//!
//! The model keeps every waiting delegation (`Model::queued`, from
//! `delegation_upserted` events and the `list_queued_delegations` read on
//! connect), and, per parent, the ones that have no session row yet
//! (`Model::pending`, sorted by child id, which is creation order). A waiting
//! delegate with a session row is shown on that row (the `Queued` glyph);
//! one without is a row of its own under its parent
//! ([`NodeKey::Queued`]), until its session row arrives or it stops waiting.
//!
//! A row of its own counts as a busy delegate of its parent: it is in the
//! parent's delegate count and in the busy tally below it (`Model::below`),
//! so a tree with queued work neither auto-collapses nor folds its parent
//! into an "Idle Agents" row. Each change is O(log k) in the parent's waiting
//! delegates plus the usual O(depth) ancestor walk; nothing scans the fleet.

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::model::{Delegation, DelegationWait};

use super::idle::{Delta, Load};
use super::{Applied, Model, NodeKey, insert_sorted, remove_sorted};

/// What one waiting delegate without a session adds to the load below its
/// parent: one busy delegate.
const WAITING: Load = Load {
    busy: 1,
    failed: 0,
    needs: 0,
    silent: 0,
};

/// A delegation waiting for admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedDelegate {
    /// The delegate (its session id, allocated when it was accepted).
    pub child: SessionId,
    /// The session that delegated it.
    pub parent: SessionId,
    /// The task's short description, as the parent gave it.
    pub title: CompactString,
    /// The limit it waits on.
    pub wait: DelegationWait,
}

/// What a waiting delegate's glyph says (its tooltip and accessible label).
#[must_use]
pub const fn queued_label(wait: DelegationWait) -> &'static str {
    match wait {
        DelegationWait::LiveSessions => "Queued \u{b7} waiting for a live session",
        DelegationWait::TreeConcurrency => "Queued \u{b7} waiting for a delegate slot",
        DelegationWait::Other => "Queued",
    }
}

impl Model {
    /// What delegate `id` waits on, while it waits for admission.
    #[must_use]
    pub fn waiting_on(&self, id: SessionId) -> Option<DelegationWait> {
        self.queued.get(&id).map(|q| q.wait)
    }

    /// The waiting delegation `id`, if it waits.
    #[must_use]
    pub fn queued_delegate(&self, id: SessionId) -> Option<&QueuedDelegate> {
        self.queued.get(&id)
    }

    /// The waiting delegates of `parent` that have no session row yet, in
    /// creation order.
    pub(super) fn pending_of(&self, parent: SessionId) -> &[SessionId] {
        self.pending.get(&parent).map_or(&[], Vec::as_slice)
    }

    /// Applies a delegation record (`delegation_upserted`): it waits while
    /// its `waiting_on` is set and it has not settled, and its session has the
    /// mark while it is `silent`.
    pub fn upsert_delegation(&mut self, d: &Delegation) -> Applied {
        let marked = self.set_silent(d.child, d.silent);
        match self.upsert_wait(d) {
            Applied::Ignored if marked => Applied::Content,
            applied => applied,
        }
    }

    /// Marks session `id` as silent, or not. Whether that changed. O(depth).
    fn set_silent(&mut self, id: SessionId, silent: bool) -> bool {
        let row = self.sessions.get_mut(&id);
        let Some(row) = row.filter(|row| row.silent != silent) else {
            return false;
        };
        let (old, parent) = (Load::shown(row), row.parent);
        row.silent = silent;
        let delta = Delta::between(old, Load::shown(row));
        self.shift_direct_work(parent, delta);
        self.shift_load_above(parent, delta, false);
        true
    }

    /// Whether row `key` has the mark "no sign of work": its own, or that of a
    /// delegate inside while it is closed. Two lookups for a row without one.
    #[must_use]
    pub fn shows_silence(&self, key: NodeKey) -> bool {
        let own = |id| self.sessions.get(&id).is_some_and(|row| row.silent);
        let below = |id| self.below_of(id).silent > 0;
        let closed = || self.child_count(key) > 0 && !self.is_expanded(key);
        match key.unpinned() {
            NodeKey::Session(id) => own(id) || (below(id) && closed()),
            NodeKey::IdleGroup(id) if below(id) && closed() => {
                let kids = self.session_children.get(&id);
                kids.is_some_and(|kids| kids.idle.iter().any(|&(_, id)| own(id) || below(id)))
            }
            _ => false,
        }
    }

    fn upsert_wait(&mut self, d: &Delegation) -> Applied {
        let wait = d.waiting_on.filter(|_| !d.status.is_terminal());
        let Some(wait) = wait else {
            let Some(old) = self.queued.remove(&d.child) else {
                return Applied::Ignored;
            };
            return if self.unpend(d.child, old.parent, true) {
                Applied::Structure
            } else {
                Applied::Content
            };
        };
        let entry = QueuedDelegate {
            child: d.child,
            parent: d.parent,
            title: d.description.clone(),
            wait,
        };
        let old = self.queued.insert(d.child, entry);
        match old {
            Some(old) if old.parent == d.parent => {
                // Already listed where it is; a changed limit or title is
                // content.
                if self.queued.get(&d.child) == Some(&old) {
                    Applied::Ignored
                } else {
                    Applied::Content
                }
            }
            old => {
                // New (or, never in practice, moved to another parent).
                let mut visible = false;
                if let Some(old) = old {
                    visible |= self.unpend(d.child, old.parent, false);
                }
                if !self.sessions.contains_key(&d.child) {
                    visible |= self.pend(d.child, d.parent);
                }
                if visible {
                    Applied::Structure
                } else {
                    Applied::Content
                }
            }
        }
    }

    /// Replaces every waiting delegation with `list` (the
    /// `list_queued_delegations` read). O(list + held), on connect.
    pub fn set_queued(&mut self, list: &[Delegation]) {
        let held: Vec<(SessionId, SessionId)> = self
            .queued
            .drain()
            .map(|(child, q)| (child, q.parent))
            .collect();
        for (child, parent) in held {
            self.unpend(child, parent, false);
        }
        for d in list {
            self.upsert_delegation(d);
        }
        self.bump_structure();
        self.flush();
    }

    /// Lists `child` under `parent` as a waiting delegate without a session,
    /// a busy delegate of the parent. Whether rows changed.
    fn pend(&mut self, child: SessionId, parent: SessionId) -> bool {
        let list = self.pending.entry(parent).or_default();
        if list.binary_search(&child).is_ok() {
            return false;
        }
        insert_sorted(list, child);
        let shift = self.shift_load_above(Some(parent), Delta::enter(WAITING), true);
        let visible = shift.moved || self.container_open(NodeKey::Session(parent));
        self.rows_dirty |= visible;
        visible
    }

    /// Takes `child` off `parent`'s waiting delegates without a session (its
    /// session row arrived, or it stopped waiting). With `collapse`, the end
    /// of its wait is an activity transition: a tree it leaves fully idle
    /// closes. Whether rows changed.
    pub(super) fn unpend(&mut self, child: SessionId, parent: SessionId, collapse: bool) -> bool {
        let Some(list) = self.pending.get_mut(&parent) else {
            return false;
        };
        if list.binary_search(&child).is_err() {
            return false;
        }
        remove_sorted(list, child);
        if list.is_empty() {
            self.pending.remove(&parent);
        }
        let shift = self.shift_load_above(Some(parent), Delta::leave(WAITING), true);
        let mut visible = shift.moved || self.container_open(NodeKey::Session(parent));
        if collapse {
            visible |= self.collapse_roots_from(parent);
        }
        self.rows_dirty |= visible;
        visible
    }

    /// A session row is arriving: if it is a waiting delegate's, its row of
    /// its own goes (the session row shows the wait). Whether rows changed.
    pub(super) fn session_arrives(&mut self, id: SessionId) -> bool {
        if self.sessions.contains_key(&id) {
            return false;
        }
        match self.queued.get(&id).map(|q| q.parent) {
            Some(parent) => self.unpend(id, parent, false),
            None => false,
        }
    }

    /// `sid`'s session row is being removed with its tree: forget its wait
    /// and the waiting delegates listed under it (their load leaves with the
    /// tree's).
    pub(super) fn forget_queued_under(&mut self, sid: SessionId) {
        self.queued.remove(&sid);
        if let Some(children) = self.pending.remove(&sid) {
            for child in children {
                self.queued.remove(&child);
            }
        }
    }
}
