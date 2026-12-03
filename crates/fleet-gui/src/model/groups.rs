//! Worktree groups: a collapsible layer above a project's worktrees.
//!
//! Groups are shown only once a listing carried them ([`Model::set_groups`],
//! called by the bridge when the daemon serves `worktree.groups`); without
//! that the model lists exactly what it did before groups existed.
//!
//! A project's top level is its groups and its ungrouped worktrees, sorted
//! together by `(order key, groups first, id)` ([`TopBlock::tiebreak`]); the
//! flatten merges the two sorted lists. A group's members are the worktrees
//! whose `group` names it, in their own worktree order. Membership is indexed
//! by the raw group id, known or not, so a member that arrives before its
//! group is listed as soon as the group does. A worktree whose group is not
//! known is listed at the top level.
//!
//! An explicit group wins over side-worktree nesting: a grouped worktree is
//! the top of its creation chain (`origin.rs`), so it is listed in its group
//! and the side worktrees it made nest under it there.
//!
//! Every update is a binary search into one sorted list (O(log n + k)).
//! Whether a group is collapsed is the user's view state: an expansion like
//! any other row's, seeded from and saved to `gui.json` by the app state.

use fleet_core::group::{TopBlock, WorktreeGroup, label_key};
use fleet_core::{ProjectId, WorktreeGroupId, WorktreeId};

use super::{Applied, IdMap, Model, NodeKey, insert_sorted, remove_sorted};
use crate::prefs::MAX_COLLAPSED_GROUPS;

/// The groups index (see the module docs).
#[derive(Debug, Default)]
pub(super) struct Groups {
    /// Whether the listing carried groups: the daemon serves them.
    pub(super) loaded: bool,
    pub(super) by_id: IdMap<WorktreeGroupId, WorktreeGroup>,
    /// Per project, its known groups by `(order key, id)`.
    pub(super) top: IdMap<ProjectId, Vec<(i64, WorktreeGroupId)>>,
    /// Per group id (known or not), the worktrees that name it, in
    /// worktree order.
    pub(super) members: IdMap<WorktreeGroupId, Vec<(i64, WorktreeId)>>,
    /// A group's collapsed state changed since the app state last asked.
    pub(super) collapsed_changed: bool,
    /// Projects whose groups this listing could not read: the listing is
    /// not complete, so their groups are carried over from the model it
    /// replaces and no saved collapsed state is pruned.
    pub(super) unread: Vec<ProjectId>,
}

impl Groups {
    pub(super) fn add_member(&mut self, group: Option<WorktreeGroupId>, key: (i64, WorktreeId)) {
        if let Some(g) = group {
            insert_sorted(self.members.entry(g).or_default(), key);
        }
    }

    pub(super) fn drop_member(&mut self, group: Option<WorktreeGroupId>, key: (i64, WorktreeId)) {
        let Some(g) = group else { return };
        if let Some(list) = self.members.get_mut(&g) {
            remove_sorted(list, key);
            if list.is_empty() {
                self.members.remove(&g);
            }
        }
    }
}

/// A top-level block's full sort key: `(order key, 0 group / 1 worktree, id)`.
pub(super) type TopKey = (i64, (u8, [u8; 16]));

impl Model {
    /// Turns groups on with the groups of a complete listing (every project's
    /// `list_worktree_groups`). O(groups log groups).
    pub fn set_groups(&mut self, groups: impl IntoIterator<Item = WorktreeGroup>) {
        self.groups.loaded = true;
        self.groups.by_id.clear();
        self.groups.top.clear();
        for g in groups {
            self.groups
                .top
                .entry(g.project_id)
                .or_default()
                .push((g.order_key(), g.id));
            self.groups.by_id.insert(g.id, g);
        }
        for list in self.groups.top.values_mut() {
            list.sort_unstable();
            list.dedup();
        }
        self.bump_structure();
        self.flush();
    }

    /// Marks the projects whose groups the listing could not read (see
    /// [`Self::set_groups`]): their groups come from the model this one
    /// replaces ([`Self::inherit_view_state`]), and nothing is pruned.
    pub fn set_unread_groups(&mut self, projects: Vec<ProjectId>) {
        self.groups.unread = projects;
    }

    /// Whether `project`'s groups could not be read: its rows offer no group
    /// action until a re-list reads them.
    #[must_use]
    pub fn groups_unread(&self, project: ProjectId) -> bool {
        self.groups.unread.contains(&project)
    }

    /// Whether some project's groups could not be read (the bridge re-lists).
    #[must_use]
    pub fn has_unread_groups(&self) -> bool {
        !self.groups.unread.is_empty()
    }

    /// Drops a removed project's groups, and their collapsed state (reported
    /// by [`Self::take_collapsed_changed`], so `gui.json` forgets them).
    pub(super) fn remove_project_groups(&mut self, project: ProjectId) {
        self.groups.unread.retain(|p| *p != project);
        for (_, id) in self.groups.top.remove(&project).unwrap_or_default() {
            self.groups.by_id.remove(&id);
            self.groups.members.remove(&id);
            if self.expansion.remove(&NodeKey::Group(id)) == Some(false) {
                self.groups.collapsed_changed = true;
            }
        }
    }

    /// Takes the groups of the projects this listing could not read from
    /// `old`, the model it replaces.
    pub(super) fn carry_unread_groups(&mut self, old: &Self) {
        for &project in &self.groups.unread {
            let Some(list) = old.groups.top.get(&project) else {
                continue;
            };
            for &(_, id) in list {
                if let Some(g) = old.groups.by_id.get(&id) {
                    insert_sorted(
                        self.groups.top.entry(project).or_default(),
                        (g.order_key(), id),
                    );
                    self.groups.by_id.insert(id, g.clone());
                }
            }
        }
    }

    /// Whether groups are shown: the listing carried them.
    #[must_use]
    pub const fn groups_loaded(&self) -> bool {
        self.groups.loaded
    }

    /// Looks up a group.
    #[must_use]
    pub fn group(&self, id: WorktreeGroupId) -> Option<&WorktreeGroup> {
        self.groups.by_id.get(&id)
    }

    /// The known group worktree `w` is in.
    #[must_use]
    pub fn group_of(&self, w: WorktreeId) -> Option<WorktreeGroupId> {
        self.worktrees
            .get(&w)?
            .worktree
            .group
            .filter(|g| self.groups.by_id.contains_key(g))
    }

    /// A project's groups, in sidebar order.
    pub fn project_groups(&self, project: ProjectId) -> impl Iterator<Item = &WorktreeGroup> {
        self.groups
            .top
            .get(&project)
            .into_iter()
            .flatten()
            .filter_map(|(_, g)| self.groups.by_id.get(g))
    }

    /// Whether a project has any group.
    #[must_use]
    pub fn project_has_groups(&self, project: ProjectId) -> bool {
        self.groups.top.get(&project).is_some_and(|l| !l.is_empty())
    }

    /// A group's members, in worktree order.
    #[must_use]
    pub fn group_members(&self, id: WorktreeGroupId) -> &[(i64, WorktreeId)] {
        self.groups.members.get(&id).map_or(&[], Vec::as_slice)
    }

    /// The label a new group of `project` takes: "Group N", with the lowest
    /// N no group of the project uses (labels compare as the daemon does).
    #[must_use]
    pub fn next_group_label(&self, project: ProjectId) -> String {
        let used: Vec<String> = self
            .project_groups(project)
            .map(|g| g.label.key())
            .collect();
        // At most MAX_GROUPS_PER_PROJECT groups, so one of these is free.
        (1..=fleet_core::group::MAX_GROUPS_PER_PROJECT + 1)
            .map(|n| format!("Group {n}"))
            .find(|label| !used.contains(&label_key(label)))
            .unwrap_or_else(|| "Group".to_owned())
    }

    /// The groups the user has collapsed, sorted, at most
    /// [`MAX_COLLAPSED_GROUPS`]: what `gui.json` keeps.
    #[must_use]
    pub fn collapsed_groups(&self) -> Vec<WorktreeGroupId> {
        let mut out: Vec<WorktreeGroupId> = self
            .expansion
            .iter()
            .filter_map(|(key, open)| match key {
                NodeKey::Group(g) if !open => Some(*g),
                _ => None,
            })
            .collect();
        out.sort_unstable();
        out.truncate(MAX_COLLAPSED_GROUPS);
        out
    }

    /// Applies the collapsed groups saved in `gui.json`. Once groups are
    /// loaded, collapsed state for a group the listing does not have is
    /// pruned (and the change reported by [`Self::take_collapsed_changed`]).
    pub fn seed_collapsed_groups(&mut self, saved: &[WorktreeGroupId]) {
        // Prune only against a complete listing: a project whose read failed
        // (a retryable refusal, say) may still hold the saved groups.
        let loaded = self.groups.loaded && self.groups.unread.is_empty();
        if loaded {
            let known = &self.groups.by_id;
            self.expansion
                .retain(|key, _| !matches!(key, NodeKey::Group(g) if !known.contains_key(g)));
        }
        for &g in saved.iter().take(MAX_COLLAPSED_GROUPS) {
            if !loaded || self.groups.by_id.contains_key(&g) {
                self.expansion.insert(NodeKey::Group(g), false);
            } else {
                self.groups.collapsed_changed = true;
            }
        }
        self.bump_structure();
        self.flush();
    }

    /// Whether a group's collapsed state changed since the last call.
    pub fn take_collapsed_changed(&mut self) -> bool {
        std::mem::replace(&mut self.groups.collapsed_changed, false)
    }

    /// The sort key of a top-level block (a group, or a worktree as if it
    /// were ungrouped).
    pub(super) fn top_key(&self, key: NodeKey) -> Option<TopKey> {
        match key {
            NodeKey::Group(g) => {
                let group = self.groups.by_id.get(&g)?;
                Some((group.order_key(), TopBlock::Group(g).tiebreak()))
            }
            NodeKey::Worktree(w) => {
                let (k, _) = self.worktrees.get(&w)?.worktree.order_key();
                Some((k, TopBlock::Worktree(w).tiebreak()))
            }
            _ => None,
        }
    }

    /// Whether worktree `w` is a block of its project's top level: not in a
    /// known group, not nested under another worktree.
    pub(super) fn at_top_level(&self, w: WorktreeId) -> bool {
        !self.origins.is_grouped(w) && self.group_of(w).is_none()
    }

    /// Upserts a group (`worktree_group_upserted`).
    pub(super) fn upsert_group(&mut self, g: WorktreeGroup) -> Applied {
        if !self.groups.loaded {
            return Applied::Ignored;
        }
        let (project, key) = (g.project_id, (g.order_key(), g.id));
        let old = match self.groups.by_id.get(&g.id) {
            Some(old) if *old == g => return Applied::Ignored,
            Some(old) => Some((old.project_id, (old.order_key(), old.id))),
            None => None,
        };
        self.groups.by_id.insert(g.id, g);
        if old == Some((project, key)) {
            // Label, color or retain: the rows stay where they are.
            return Applied::Content;
        }
        let mut visible = self.container_open(NodeKey::Project(project));
        if let Some((old_project, old_key)) = old {
            if let Some(list) = self.groups.top.get_mut(&old_project) {
                remove_sorted(list, old_key);
            }
            visible |= self.container_open(NodeKey::Project(old_project));
        }
        insert_sorted(self.groups.top.entry(project).or_default(), key);
        self.structure_applied(visible)
    }

    /// Removes a group (`worktree_group_removed`). Its members, until their
    /// own upserts say so, are listed at the top level.
    pub(super) fn remove_group(&mut self, id: WorktreeGroupId) -> Applied {
        let Some(old) = self.groups.by_id.remove(&id) else {
            return Applied::Ignored;
        };
        if let Some(list) = self.groups.top.get_mut(&old.project_id) {
            remove_sorted(list, (old.order_key(), id));
        }
        if self.expansion.remove(&NodeKey::Group(id)) == Some(false) {
            self.groups.collapsed_changed = true;
        }
        let visible = self.container_open(NodeKey::Project(old.project_id));
        self.structure_applied(visible)
    }
}
