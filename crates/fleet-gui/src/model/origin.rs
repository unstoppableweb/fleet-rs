//! Side-worktree grouping: a worktree a session created is listed under the
//! top-level worktree its creation chain starts from.
//!
//! Worktree `W` created by a session follows the worktree that session worked
//! in (`created_by.worktree`, recorded at creation; for older rows, the
//! creating session's worktree when its row is loaded), that worktree's
//! creator, and so on, until a worktree no session created: `W`'s origin
//! `R`. Recorded links need no session row, so a closed (unlisted) creator
//! does not break the chain. A broken chain (an unknown worktree, an older
//! row whose creator is not loaded or has no worktree, another project, a
//! cycle, or more than [`MAX_NESTING`] links) leaves `W` at the top level.
//! The preference picks how the resolved worktrees are listed: `Flat`, every
//! one directly under `R`; `Nested`, each under the worktree its creator
//! worked in (its first link, itself resolved to `R`); `Off`, none. Either
//! way a group is in worktree order.
//!
//! The roots are kept whether or not the preference is on, so turning it on
//! only re-flattens. Each link `W -> S's worktree` is indexed backwards (by
//! creator session and by target worktree, resolved or not), so a change
//! recomputes only the worktrees whose chain passes through what changed: a
//! bounded closure, each member re-walked in O(depth). Nothing here runs for
//! a state flip, a title edit or a status update.

use fleet_core::{ProjectId, SessionId, WorktreeId};

use super::{IdMap, IdSet, MAX_NESTING, SessionRow, WorktreeNode, insert_sorted, remove_sorted};
use crate::prefs::SideWorktrees;

type Worktrees = IdMap<WorktreeId, WorktreeNode>;
type Sessions = IdMap<SessionId, SessionRow>;

/// The grouping state (see the module docs).
#[derive(Debug, Default)]
pub(super) struct Origins {
    /// The `side_worktrees` preference.
    pub(super) mode: SideWorktrees,
    /// Grouped worktree -> its top-level origin, the project it is counted
    /// in, and the worktree its creator worked in (its parent when nested).
    root: IdMap<WorktreeId, Placed>,
    /// Origin -> its grouped worktrees, in worktree order (flat).
    members: IdMap<WorktreeId, Vec<(i64, WorktreeId)>>,
    /// Parent -> the grouped worktrees whose creator worked in it, in
    /// worktree order (nested).
    kids: IdMap<WorktreeId, Vec<(i64, WorktreeId)>>,
    /// Grouped worktrees per project (not its top-level children then).
    grouped: IdMap<ProjectId, usize>,
    /// Creator session -> the worktrees it created (known worktrees only).
    by_creator: IdMap<SessionId, Vec<WorktreeId>>,
    /// Worktree `T` -> the worktrees whose creator works in `T` (whether or
    /// not `T` is known).
    by_target: IdMap<WorktreeId, Vec<WorktreeId>>,
    /// Worktree -> the target it is filed under in `by_target`.
    link: IdMap<WorktreeId, WorktreeId>,
}

/// A resolved worktree's top-level origin, project and parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Placed {
    root: WorktreeId,
    project: ProjectId,
    parent: WorktreeId,
}

fn creator(node: &WorktreeNode) -> Option<SessionId> {
    node.worktree.created_by.as_ref()?.session
}

/// Whether a session created `node` (it is not a chain's top). A worktree
/// in an explicit group tops its chain: the group wins over the nesting.
fn session_made(node: &WorktreeNode) -> bool {
    node.worktree.group.is_none()
        && node
            .worktree
            .created_by
            .as_ref()
            .is_some_and(|c| c.session.is_some() || c.worktree.is_some())
}

/// The worktree `node`'s creator worked in: the recorded one, else the
/// creating session's current worktree when its row is loaded.
fn target(node: &WorktreeNode, sessions: &Sessions) -> Option<WorktreeId> {
    let c = node.worktree.created_by.as_ref()?;
    c.worktree.or_else(|| sessions.get(&c.session?)?.worktree)
}

fn push_unique<T: PartialEq>(list: &mut Vec<T>, item: T) {
    if !list.contains(&item) {
        list.push(item);
    }
}

fn drop_from<K: std::hash::Hash + Eq, T>(
    map: &mut IdMap<K, Vec<T>>,
    key: &K,
    gone: impl Fn(&T) -> bool,
) {
    if let Some(list) = map.get_mut(key) {
        list.retain(|x| !gone(x));
        if list.is_empty() {
            map.remove(key);
        }
    }
}

impl Origins {
    /// Whether a mode other than `Off` is in force.
    pub(super) fn on(&self) -> bool {
        self.mode != SideWorktrees::Off
    }

    /// The worktree `w` is listed under right now: its origin (flat) or its
    /// creator's worktree (nested); `None` when off or not grouped.
    pub(super) fn group_parent(&self, w: WorktreeId) -> Option<WorktreeId> {
        let placed = self.root.get(&w)?;
        match self.mode {
            SideWorktrees::Off => None,
            SideWorktrees::Flat => Some(placed.root),
            SideWorktrees::Nested => Some(placed.parent),
        }
    }

    /// Whether `w` is listed under another worktree right now.
    pub(super) fn is_grouped(&self, w: WorktreeId) -> bool {
        self.on() && self.root.contains_key(&w)
    }

    /// The worktrees listed directly under `p`, in order; empty when off.
    pub(super) fn members(&self, p: WorktreeId) -> &[(i64, WorktreeId)] {
        let lists = match self.mode {
            SideWorktrees::Off => return &[],
            SideWorktrees::Flat => &self.members,
            SideWorktrees::Nested => &self.kids,
        };
        lists.get(&p).map_or(&[], Vec::as_slice)
    }

    /// Grouped worktrees of `project` (0 when off).
    pub(super) fn grouped_in(&self, project: ProjectId) -> usize {
        if !self.on() {
            return 0;
        }
        self.grouped.get(&project).copied().unwrap_or(0)
    }

    /// Builds everything from a full listing. O(worktrees x depth), plus
    /// one sort per group: each worktree is pushed once, so nothing scans
    /// or inserts in the middle of a list.
    pub(super) fn rebuild(&mut self, wts: &Worktrees, sessions: &Sessions) {
        let mode = self.mode;
        *self = Self {
            mode,
            ..Self::default()
        };
        for (&w, node) in wts {
            if let Some(s) = creator(node) {
                self.by_creator.entry(s).or_default().push(w);
            }
            if let Some(t) = target(node, sessions) {
                self.link.insert(w, t);
                self.by_target.entry(t).or_default().push(w);
            }
        }
        for (&w, node) in wts {
            let Some(placed) = self.placed(w, wts, sessions) else {
                continue;
            };
            let key = node.worktree.order_key();
            self.root.insert(w, placed);
            self.members.entry(placed.root).or_default().push(key);
            self.kids.entry(placed.parent).or_default().push(key);
            *self.grouped.entry(placed.project).or_default() += 1;
        }
        for list in self.members.values_mut().chain(self.kids.values_mut()) {
            list.sort_unstable();
        }
    }

    /// Worktree `w` arrived, or its creator or project changed (its row is
    /// already stored; `old_creator` is what it had before). Whether a root
    /// changed.
    pub(super) fn worktree_changed(
        &mut self,
        w: WorktreeId,
        old_creator: Option<SessionId>,
        wts: &Worktrees,
        sessions: &Sessions,
    ) -> bool {
        let new_creator = wts.get(&w).and_then(creator);
        if old_creator != new_creator {
            if let Some(s) = old_creator {
                drop_from(&mut self.by_creator, &s, |x| *x == w);
            }
            if let Some(s) = new_creator {
                push_unique(self.by_creator.entry(s).or_default(), w);
            }
        }
        self.relink(w, wts, sessions);
        self.refresh(w, wts, sessions)
    }

    /// Worktree `w` (with `old_creator`) was removed from `wts`. Whether a
    /// root changed.
    pub(super) fn worktree_removed(
        &mut self,
        w: WorktreeId,
        old_creator: Option<SessionId>,
        wts: &Worktrees,
        sessions: &Sessions,
    ) -> bool {
        if let Some(s) = old_creator {
            drop_from(&mut self.by_creator, &s, |x| *x == w);
        }
        self.relink(w, wts, sessions);
        self.refresh(w, wts, sessions)
    }

    /// Session `s` arrived, left, or changed worktree (`sessions` holds its
    /// row now, or not). O(1) unless it created worktrees. Whether a root
    /// changed.
    pub(super) fn session_moved(
        &mut self,
        s: SessionId,
        wts: &Worktrees,
        sessions: &Sessions,
    ) -> bool {
        let Some(created) = self.by_creator.get(&s).cloned() else {
            return false;
        };
        let mut changed = false;
        for w in created {
            self.relink(w, wts, sessions);
            changed |= self.refresh(w, wts, sessions);
        }
        changed
    }

    /// Worktree `w`'s order key changed: keep its group sorted. Whether it is
    /// a member (the group's rows moved).
    pub(super) fn reordered(
        &mut self,
        w: WorktreeId,
        old: (i64, WorktreeId),
        new: (i64, WorktreeId),
    ) -> bool {
        let Some(placed) = self.root.get(&w) else {
            return false;
        };
        for list in [
            self.members.get_mut(&placed.root),
            self.kids.get_mut(&placed.parent),
        ]
        .into_iter()
        .flatten()
        {
            remove_sorted(list, old);
            insert_sorted(list, new);
        }
        true
    }

    /// Files `w` under the target its creator works in now.
    fn relink(&mut self, w: WorktreeId, wts: &Worktrees, sessions: &Sessions) {
        let target = wts.get(&w).and_then(|node| target(node, sessions));
        let old = match target {
            Some(t) => self.link.insert(w, t),
            None => self.link.remove(&w),
        };
        if old == target {
            return;
        }
        if let Some(t) = old {
            drop_from(&mut self.by_target, &t, |x| *x == w);
        }
        if let Some(t) = target {
            push_unique(self.by_target.entry(t).or_default(), w);
        }
    }

    /// Recomputes the root of `start` and of every worktree whose chain
    /// passes through it. Whether any changed.
    fn refresh(&mut self, start: WorktreeId, wts: &Worktrees, sessions: &Sessions) -> bool {
        let mut seen = IdSet::default();
        let mut level = vec![start];
        let mut changed = false;
        // A worktree more than MAX_NESTING links below `start` has a chain
        // too long to resolve, before and after: no need to visit it.
        for _ in 0..=MAX_NESTING {
            let mut next = Vec::new();
            for w in level {
                if !seen.insert(w) {
                    continue;
                }
                changed |= self.assign(w, self.placed(w, wts, sessions), wts);
                if let Some(below) = self.by_target.get(&w) {
                    next.extend(below.iter().copied());
                }
            }
            if next.is_empty() {
                break;
            }
            level = next;
        }
        changed
    }

    /// Where `w` is grouped: its resolved origin, project and first link.
    fn placed(&self, w: WorktreeId, wts: &Worktrees, sessions: &Sessions) -> Option<Placed> {
        Some(Placed {
            root: resolve(w, wts, sessions)?,
            project: wts.get(&w)?.worktree.project_id,
            parent: *self.link.get(&w)?,
        })
    }

    /// Sets `w`'s placement, keeping the group lists and counts. Whether it
    /// changed.
    fn assign(&mut self, w: WorktreeId, new: Option<Placed>, wts: &Worktrees) -> bool {
        let old = match new {
            Some(placed) => self.root.insert(w, placed),
            None => self.root.remove(&w),
        };
        if old == new {
            return false;
        }
        if let Some(old) = old {
            drop_from(&mut self.members, &old.root, |&(_, m)| m == w);
            drop_from(&mut self.kids, &old.parent, |&(_, m)| m == w);
            if let Some(n) = self.grouped.get_mut(&old.project) {
                *n = n.saturating_sub(1);
            }
        }
        if let (Some(new), Some(node)) = (new, wts.get(&w)) {
            let key = node.worktree.order_key();
            insert_sorted(self.members.entry(new.root).or_default(), key);
            insert_sorted(self.kids.entry(new.parent).or_default(), key);
            *self.grouped.entry(new.project).or_default() += 1;
        }
        true
    }
}

/// `w`'s top-level origin by walking its creation chain (see the module
/// docs). O(depth).
fn resolve(w: WorktreeId, wts: &Worktrees, sessions: &Sessions) -> Option<WorktreeId> {
    let project = wts.get(&w)?.worktree.project_id;
    let mut cur = w;
    for _ in 0..=MAX_NESTING {
        let node = wts.get(&cur)?;
        if node.worktree.project_id != project {
            return None;
        }
        if !session_made(node) {
            return (cur != w).then_some(cur);
        }
        let next = target(node, sessions)?;
        if next == w {
            return None;
        }
        cur = next;
    }
    None
}
