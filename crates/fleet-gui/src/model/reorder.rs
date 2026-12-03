//! Sidebar reorder eligibility and drop-target queries.

use fleet_core::order::Place;
use fleet_core::{ProjectId, SessionId, WorktreeGroupId, WorktreeId};

use super::groups::TopKey;
use super::{MAX_ROW_DEPTH, Model, NodeKey, OrderKey, Placement};

/// A dragged row's landing place in the flattened sidebar.
///
/// The line is drawn at `boundary` (a row boundary from `0..=rows.len()`) and
/// indented to `depth`; the moved node lands immediately `place` `anchor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DropTarget {
    /// The moved node lands immediately before or after this sibling.
    pub anchor: NodeKey,
    /// Which side of `anchor` the moved node lands on.
    pub place: Place,
    /// The row boundary where the insertion line is drawn; for a join, the
    /// index of the row dropped on.
    pub boundary: usize,
    /// The indentation of the sibling rows ([`Row::indent`](super::Row::indent)).
    pub depth: u8,
    /// A drop *into* group `anchor` (a [`NodeKey::Group`]), on its header or
    /// its empty state: the row is lit instead of a line drawn, and the
    /// dragged worktree joins after the group's last member.
    pub join: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Partition {
    Projects,
    /// A project's top-level worktrees (all of them with grouping off) and
    /// its worktree groups' headers.
    ProjectWorktrees(ProjectId),
    /// The members of a worktree group.
    Members(WorktreeGroupId),
    /// The worktrees grouped under an origin worktree (grouping on).
    Group(WorktreeId),
    WorktreeSessions(WorktreeId),
    ParentActive(SessionId),
    ParentIdle(SessionId),
}

impl Model {
    /// Whether `key` can be moved among its siblings.
    ///
    /// Projects, worktrees, worktree tabs and nested delegates can move: a
    /// top-level worktree among the project's top-level worktrees, a grouped
    /// one among its group. Hidden sessions, project-level sessions, "Other
    /// Sessions" sessions, delegates listed under their own worktree, and
    /// synthetic rows (the section, its directories, groups) cannot.
    #[must_use]
    pub fn can_reorder(&self, key: NodeKey) -> bool {
        self.reorder_partition(key).is_some()
    }

    /// The visible siblings just before and after `key` in its partition.
    ///
    /// The returned neighbours are suitable anchors for moving up (`Before`
    /// the previous sibling) or down (`After` the next sibling). Returns
    /// `None` when `key` is not a reorderable member of a partition.
    #[must_use]
    pub fn reorder_neighbours(&self, key: NodeKey) -> Option<(Option<NodeKey>, Option<NodeKey>)> {
        self.reorder_partition(key)?;
        self.neighbours(key)
    }

    /// Where `dragged` would land at the given boundary of the visible rows.
    ///
    /// A valid target always anchors to a sibling in the same partition and
    /// rejects boundaries that would leave the dragged node in place.
    #[must_use]
    pub fn drop_target(&self, dragged: NodeKey, boundary: usize) -> Option<DropTarget> {
        if self.rows_dirty || boundary > self.rows.len() {
            return None;
        }
        let partition = self.reorder_partition(dragged)?;
        let (previous, next) = self.neighbours(dragged)?;
        let fits = |key| {
            self.reorder_partition(key)
                .is_some_and(|p| self.lands_in(dragged, partition, p))
        };
        let below = self.rows.get(boundary).map(|row| row.key);
        let above = boundary
            .checked_sub(1)
            .and_then(|index| self.rows.get(index))
            .map(|row| row.key);

        if let Some(anchor) = below
            && fits(anchor)
        {
            let depth = self.rows.get(boundary).map_or(0, |row| row.indent());
            let previous = previous.filter(|_| self.reorder_partition(anchor) == Some(partition));
            let next = next.filter(|_| self.reorder_partition(anchor) == Some(partition));
            return Self::target_unless_noop(
                dragged,
                anchor,
                Place::Before,
                boundary,
                depth,
                previous,
                next,
            );
        }

        let mut ancestor = above;
        for _ in 0..=MAX_ROW_DEPTH {
            let Some(key) = ancestor else { break };
            if fits(key) {
                // `key` is an ancestor of the row above, so its row is above
                // too: the scan covers its visible subtree only, and runs
                // during a drag, never per event.
                let row = *self.rows[..boundary].iter().rfind(|row| row.key == key)?;
                let depth = row.depth;
                let same = self.reorder_partition(key) == Some(partition);
                let (previous, next) = (previous.filter(|_| same), next.filter(|_| same));
                let closes_subtree = boundary == self.rows.len()
                    || self
                        .rows
                        .get(boundary)
                        .is_some_and(|row| row.depth <= depth);
                if closes_subtree {
                    return Self::target_unless_noop(
                        dragged,
                        key,
                        Place::After,
                        boundary,
                        row.indent(),
                        previous,
                        next,
                    );
                }
                return None;
            }
            ancestor = self.visual_parent(key);
        }
        None
    }

    fn target_unless_noop(
        dragged: NodeKey,
        anchor: NodeKey,
        place: Place,
        boundary: usize,
        depth: u8,
        previous: Option<NodeKey>,
        next: Option<NodeKey>,
    ) -> Option<DropTarget> {
        let noop = anchor == dragged
            || match place {
                Place::Before => Some(anchor) == next,
                Place::After => Some(anchor) == previous,
            };
        (!noop).then_some(DropTarget {
            anchor,
            place,
            boundary,
            depth,
            join: false,
        })
    }

    /// Whether a node of partition `from` may land among the nodes of
    /// partition `to`: the same partition, or, for a worktree, the top level
    /// of its project and that project's groups (it joins or leaves a group).
    fn lands_in(&self, dragged: NodeKey, from: Partition, to: Partition) -> bool {
        if from == to {
            return true;
        }
        let NodeKey::Worktree(w) = dragged else {
            return false;
        };
        let Some(project) = self.worktrees.get(&w).map(|n| n.worktree.project_id) else {
            return false;
        };
        // Its project's groups are unread: no drop joins or leaves a group.
        if self.groups_unread(project) {
            return false;
        }
        let project_of = |partition| match partition {
            Partition::ProjectWorktrees(p) => Some(p),
            Partition::Members(g) => self.groups.by_id.get(&g).map(|g| g.project_id),
            _ => None,
        };
        // A worktree nested under another (side worktrees) may join a group,
        // but keeps its place among its siblings otherwise.
        let from_project = match (from, to) {
            (Partition::Group(root), Partition::Members(_)) => {
                self.worktrees.get(&root).map(|n| n.worktree.project_id)
            }
            _ => project_of(from),
        };
        from_project == Some(project) && project_of(to) == Some(project)
    }

    /// Where `dragged` lands when released on row `ix` itself (the pointer in
    /// the row's middle band): into the group whose header or empty state the
    /// row is. Only a worktree of the group's project that is not already in
    /// it can join, and only one that can be reordered now.
    #[must_use]
    pub fn join_target(&self, dragged: NodeKey, ix: usize) -> Option<DropTarget> {
        if self.rows_dirty {
            return None;
        }
        let row = *self.rows.get(ix)?;
        let (NodeKey::Group(group) | NodeKey::GroupEmpty(group)) = row.key else {
            return None;
        };
        let NodeKey::Worktree(w) = dragged else {
            return None;
        };
        let partition = self.reorder_partition(dragged)?;
        if self.group_of(w) == Some(group)
            || !self.lands_in(dragged, partition, Partition::Members(group))
        {
            return None;
        }
        Some(DropTarget {
            anchor: NodeKey::Group(group),
            place: Place::After,
            boundary: ix,
            depth: row.indent(),
            join: true,
        })
    }

    fn reorder_partition(&self, key: NodeKey) -> Option<Partition> {
        match key {
            NodeKey::Project(id) => self
                .projects
                .contains_key(&id)
                .then_some(Partition::Projects),
            NodeKey::Worktree(id) => {
                let node = self.worktrees.get(&id)?;
                Some(match (self.origins.group_parent(id), self.group_of(id)) {
                    (Some(root), _) => Partition::Group(root),
                    (None, Some(group)) => Partition::Members(group),
                    (None, None) => Partition::ProjectWorktrees(node.worktree.project_id),
                })
            }
            NodeKey::Group(id) => Some(Partition::ProjectWorktrees(
                self.groups.by_id.get(&id)?.project_id,
            )),
            NodeKey::Session(id) => {
                let row = self.sessions.get(&id)?;
                // A delegate listed away from its parent has no stored order
                // among the sessions it is listed with.
                if row.hidden || self.elsewhere.contains_key(&id) {
                    return None;
                }
                match self.placement(row) {
                    Placement::Worktree(worktree) => Some(Partition::WorktreeSessions(worktree)),
                    Placement::Parent(parent) if self.idle_subtree(id) => {
                        Some(Partition::ParentIdle(parent))
                    }
                    Placement::Parent(parent) => Some(Partition::ParentActive(parent)),
                    Placement::Project(_) | Placement::Unassigned => None,
                }
            }
            // A queued delegate is not a session yet: it has no place in the
            // stored order, so it does not move.
            // Pinned-section rows never move, and are never anchors.
            NodeKey::Unassigned
            | NodeKey::Directory(_)
            | NodeKey::IdleGroup(_)
            | NodeKey::Queued(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::Pinned(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => None,
        }
    }

    fn neighbours(&self, key: NodeKey) -> Option<(Option<NodeKey>, Option<NodeKey>)> {
        match key {
            NodeKey::Project(id) => {
                let siblings = &self.project_order;
                let at = siblings
                    .binary_search(&self.projects.get(&id)?.order_key())
                    .ok()?;
                Some((
                    at.checked_sub(1)
                        .and_then(|index| siblings.get(index))
                        .map(|&(_, id)| NodeKey::Project(id)),
                    siblings.get(at + 1).map(|&(_, id)| NodeKey::Project(id)),
                ))
            }
            NodeKey::Group(id) => {
                let project = self.groups.by_id.get(&id)?.project_id;
                Some(self.top_neighbours(project, self.top_key(key)?))
            }
            NodeKey::Worktree(id) if self.group_of(id).is_some() => {
                let worktree = &self.worktrees.get(&id)?.worktree;
                let siblings = self.group_members(self.group_of(id)?);
                let at = siblings.binary_search(&worktree.order_key()).ok()?;
                Some((
                    at.checked_sub(1)
                        .and_then(|i| siblings.get(i))
                        .map(|&(_, w)| NodeKey::Worktree(w)),
                    siblings.get(at + 1).map(|&(_, w)| NodeKey::Worktree(w)),
                ))
            }
            NodeKey::Worktree(id)
                if self.origins.group_parent(id).is_none()
                    && self.project_has_groups(self.worktrees.get(&id)?.worktree.project_id) =>
            {
                let project = self.worktrees.get(&id)?.worktree.project_id;
                Some(self.top_neighbours(project, self.top_key(key)?))
            }
            NodeKey::Worktree(id) => {
                let worktree = &self.worktrees.get(&id)?.worktree;
                let (siblings, grouped) = match self.origins.group_parent(id) {
                    Some(parent) => (self.origins.members(parent), true),
                    None => (
                        self.project_worktrees.get(&worktree.project_id)?.as_slice(),
                        false,
                    ),
                };
                let at = siblings.binary_search(&worktree.order_key()).ok()?;
                // Among the top-level worktrees, step over the grouped ones:
                // they are listed under their origin.
                let sibling =
                    |&&(_, w): &&(i64, WorktreeId)| grouped || !self.origins.is_grouped(w);
                Some((
                    siblings[..at]
                        .iter()
                        .rev()
                        .find(sibling)
                        .map(|&(_, id)| NodeKey::Worktree(id)),
                    siblings[at + 1..]
                        .iter()
                        .find(sibling)
                        .map(|&(_, id)| NodeKey::Worktree(id)),
                ))
            }
            NodeKey::Session(id) => {
                let row = self.sessions.get(&id)?;
                if row.hidden {
                    return None;
                }
                let key = row.order_key();
                match self.placement(row) {
                    Placement::Worktree(worktree) => {
                        self.session_neighbours(self.worktree_sessions.get(&worktree)?, key)
                    }
                    Placement::Parent(parent) => {
                        let kids = self.session_children.get(&parent)?;
                        let list = if self.idle_subtree(id) {
                            &kids.idle
                        } else {
                            &kids.active
                        };
                        self.session_neighbours(list, key)
                    }
                    Placement::Project(_) | Placement::Unassigned => None,
                }
            }
            // Pinned-section rows never move, and are never anchors.
            NodeKey::Unassigned
            | NodeKey::Directory(_)
            | NodeKey::IdleGroup(_)
            | NodeKey::Queued(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::Pinned(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => None,
        }
    }

    /// The top-level blocks (groups, and worktrees at the top level) of
    /// `project` just before and after the block with key `me`. Steps over
    /// grouped and nested worktrees: O(log n + those next to it). For a move
    /// or a drag, never per event.
    fn top_neighbours(&self, project: ProjectId, me: TopKey) -> (Option<NodeKey>, Option<NodeKey>) {
        let worktrees = self
            .project_worktrees
            .get(&project)
            .map_or(&[][..], Vec::as_slice);
        let groups = self.groups.top.get(&project).map_or(&[][..], Vec::as_slice);
        let key_of = |k: NodeKey| self.top_key(k);
        // Every block sorting before `me`, then every one after; each list
        // is sorted, so the split points are binary searches.
        let w_split = worktrees
            .partition_point(|&(_, w)| key_of(NodeKey::Worktree(w)).is_some_and(|k| k < me));
        let g_split =
            groups.partition_point(|&(_, g)| key_of(NodeKey::Group(g)).is_some_and(|k| k < me));
        let top = |&&(_, w): &&(i64, WorktreeId)| self.at_top_level(w);
        let prev_w = worktrees[..w_split]
            .iter()
            .rev()
            .find(top)
            .map(|&(_, w)| NodeKey::Worktree(w));
        let next_w = worktrees[w_split..]
            .iter()
            .filter(|&&(_, w)| key_of(NodeKey::Worktree(w)) != Some(me))
            .find(top)
            .map(|&(_, w)| NodeKey::Worktree(w));
        let prev_g = g_split.checked_sub(1).map(|i| NodeKey::Group(groups[i].1));
        let next_g = groups[g_split..]
            .iter()
            .map(|&(_, g)| NodeKey::Group(g))
            .find(|&k| key_of(k) != Some(me));
        let pick = |a: Option<NodeKey>, b: Option<NodeKey>, later: bool| match (a, b) {
            (Some(a), Some(b)) => {
                let a_first = key_of(a) < key_of(b);
                Some(if a_first == later { b } else { a })
            }
            (a, b) => a.or(b),
        };
        (pick(prev_w, prev_g, true), pick(next_w, next_g, false))
    }

    /// The shown (non-hidden) sessions on either side of `key` in `siblings`.
    /// Steps over closed tabs, so it is O(log n + closed tabs next to it).
    fn session_neighbours(
        &self,
        siblings: &[OrderKey],
        key: OrderKey,
    ) -> Option<(Option<NodeKey>, Option<NodeKey>)> {
        let at = siblings.binary_search(&key).ok()?;
        let shown = |&&(_, id): &&OrderKey| self.sessions.get(&id).is_some_and(|row| !row.hidden);
        let previous = siblings[..at].iter().rev().find(shown);
        let next = siblings[at + 1..].iter().find(shown);
        Some((
            previous.map(|&(_, id)| NodeKey::Session(id)),
            next.map(|&(_, id)| NodeKey::Session(id)),
        ))
    }
}
