//! The pinned section at the top of the sidebar.
//!
//! A pin is a flag on the session or worktree row (`pinned`). The model keeps
//! the pinned ids in two small sets, so building the section costs
//! O(pinned items + their siblings), never a scan of every row. Each project
//! with pinned items shows, in the tree's order, its pinned worktrees and the
//! worktrees that hold pinned sessions. A place that holds pinned sessions
//! lists them, then one "Other Sessions" row for its unpinned ones. The
//! section shows only what the tree lists, and a divider row follows it.

use fleet_core::{ProjectId, SessionId, WorktreeGroupId, WorktreeId};

use std::mem;

use super::dirs::DirId;
use super::{
    Flat, IdMap, IdSet, MAX_ROW_DEPTH, Model, NodeKey, OrderKey, PinPlace, PinnedKey, Placement,
};

/// The pinned ids, and what the section showed at the last flatten.
#[derive(Debug, Default)]
pub(super) struct Pins {
    sessions: IdSet<SessionId>,
    worktrees: IdSet<WorktreeId>,
    /// The places (projects, worktrees, directories, the no-project section)
    /// the section showed: a change of their sessions rebuilds the rows even
    /// when the tree has them collapsed.
    shown: IdSet<NodeKey>,
    /// Worktrees in the section that hold pinned sessions: open by default.
    holders: IdSet<WorktreeId>,
    /// (Read by `child_count`.) The rows directly under each ancestry row of
    /// the section (projects,
    /// worktrees, the no-project section, directories, and each place's
    /// "Other Sessions" marker), as the section lists them.
    pub(super) children: IdMap<NodeKey, usize>,
}

impl Pins {
    /// Records a session's pin. Whether it changed.
    pub(super) fn set_session(&mut self, id: SessionId, pinned: bool) -> bool {
        if pinned {
            self.sessions.insert(id)
        } else {
            self.sessions.remove(&id)
        }
    }

    /// Records a worktree's pin. Whether it changed.
    pub(super) fn set_worktree(&mut self, id: WorktreeId, pinned: bool) -> bool {
        if pinned {
            self.worktrees.insert(id)
        } else {
            self.worktrees.remove(&id)
        }
    }
}

/// Where a pinned item is listed: under a project (in a worktree, or among
/// the project's own sessions), or under a directory of the no-project
/// section. Ordered as the tree is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum At {
    Project((i64, ProjectId), Spot),
    /// The directory's position in the section, then its id.
    Directory(usize, DirId),
}

/// Under a project: a worktree, by its place in the tree's order (groups
/// and side worktrees placed), or the project's own sessions after them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Spot {
    Worktree(usize, WorktreeId),
    Own,
}

/// One pinned item: a worktree (`session: None`) or a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PinItem {
    at: At,
    session: Option<OrderKey>,
}

impl Model {
    /// Whether the session or worktree `key` is pinned.
    #[must_use]
    pub fn is_pinned(&self, key: NodeKey) -> bool {
        match key.unpinned() {
            NodeKey::Session(s) => self.pins.sessions.contains(&s),
            NodeKey::Worktree(w) => self.pins.worktrees.contains(&w),
            _ => false,
        }
    }

    /// Whether session `id` is listed in the pinned section's top level
    /// (so it is left out of its parent's delegates there).
    pub(super) fn pinned_session(&self, id: SessionId) -> bool {
        self.pins.sessions.contains(&id)
    }

    /// Whether node `key` (never a copy) is a row of the tree: a closed
    /// session is not.
    pub(super) fn listed_in_tree(&self, key: NodeKey) -> bool {
        match key {
            NodeKey::Session(s) => self.sessions.get(&s).is_some_and(|r| !r.hidden),
            _ => true,
        }
    }

    /// Failed sessions the "Idle Agents" row `key` names with its red dot. A
    /// pinned copy names none: its tally would count pinned delegates listed
    /// elsewhere, and a failed delegate keeps its own red glyph. O(1).
    #[must_use]
    pub fn failed_in_group_row(&self, key: NodeKey) -> u32 {
        match key {
            NodeKey::IdleGroup(s) => self.failed_in_group(s),
            _ => 0,
        }
    }

    /// The session a row's creator mark names: the parent of a delegate the
    /// tree lists away from it, and of a pinned delegate (in the pinned
    /// section it is listed away from its parent; its pin names the creator
    /// in both sections).
    #[must_use]
    pub fn creator_mark(&self, id: SessionId) -> Option<SessionId> {
        self.elsewhere_parent(id).or_else(|| {
            self.pinned_session(id)
                .then(|| self.sessions.get(&id)?.parent)
                .flatten()
        })
    }

    /// Whether worktree `w` holds a shown pinned session. O(pinned sessions).
    pub(super) fn holds_pin(&self, w: WorktreeId) -> bool {
        self.pins.sessions.iter().any(|s| {
            self.sessions
                .get(s)
                .is_some_and(|row| !row.hidden && row.worktree == Some(w))
        })
    }

    /// How many shown pinned sessions are nested under `parent` (in its idle
    /// list only with `idle`). O(pinned sessions).
    fn pinned_kids(&self, parent: SessionId, idle: bool) -> usize {
        let idle_list = self.session_children.get(&parent).map(|k| &k.idle);
        self.pins
            .sessions
            .iter()
            .filter(|&&c| {
                self.sessions.get(&c).is_some_and(|row| {
                    !row.hidden
                        && self.nested_parent(c) == Some(parent)
                        && (!idle
                            || idle_list.is_some_and(|l| l.binary_search(&row.order_key()).is_ok()))
                })
            })
            .count()
    }

    /// How many sessions of `list` are not pinned (the ones a parent lists
    /// in the pinned section). O(list).
    pub(super) fn unpinned_kids(&self, list: &[OrderKey]) -> usize {
        list.iter()
            .filter(|&&(_, s)| !self.pins.sessions.contains(&s))
            .count()
    }

    /// The one membership fact of the pinned section: whether tree node `key`
    /// has a copy in it (open or collapsed), from the places the last flatten
    /// listed. Rebuilds (`container_open`), the selection rule
    /// (`Model::flatten`) and the counts (`pinned_child_count`) all use it.
    /// A session is in it when its own place is (a project's own sessions
    /// are a place of their own, apart from its worktrees); a closed one is
    /// not. O(1).
    pub(super) fn pin_shows(&self, key: NodeKey) -> bool {
        if self.pins.shown.is_empty() {
            return false;
        }
        let shown_place = |s: SessionId| {
            self.sessions
                .get(&s)
                .filter(|row| !row.hidden)
                .and_then(|_| self.place_of(s))
        };
        let place = match key.unpinned() {
            key @ (NodeKey::Project(_)
            | NodeKey::Worktree(_)
            | NodeKey::Directory(_)
            | NodeKey::Unassigned
            | NodeKey::PinnedOthers(PinPlace::Project(_))) => Some(key),
            NodeKey::Session(s) | NodeKey::IdleGroup(s) => shown_place(s),
            NodeKey::Queued(c) => self.queued.get(&c).and_then(|q| shown_place(q.parent)),
            NodeKey::PinnedOthers(PinPlace::Worktree(w)) => Some(NodeKey::Worktree(w)),
            NodeKey::PinnedOthers(PinPlace::Directory(d)) => Some(NodeKey::Directory(d)),
            _ => None,
        };
        place.is_some_and(|place| self.pins.shown.contains(&place))
    }

    /// The place session `s` is listed at, as `Pins::shown` records places: a
    /// worktree, a project's own sessions, or a directory.
    fn place_of(&self, s: SessionId) -> Option<NodeKey> {
        Some(match self.sessions.get(&s)?.own_place() {
            Placement::Worktree(w) => NodeKey::Worktree(w),
            Placement::Project(p) => NodeKey::PinnedOthers(PinPlace::Project(p)),
            Placement::Unassigned | Placement::Parent(_) => self.directory_of(s),
        })
    }

    /// How many rows the pinned section lists directly under copy `key`: the
    /// projection, not the tree.
    pub(super) fn pinned_child_count(&self, key: PinnedKey) -> usize {
        match key {
            // A pinned delegate is listed at its place there, not here.
            // O(pinned sessions), never a scan of the delegates.
            PinnedKey::Session(s) => self
                .child_count(NodeKey::Session(s))
                .saturating_sub(self.pinned_kids(s, false)),
            PinnedKey::IdleGroup(s) => self
                .child_count(NodeKey::IdleGroup(s))
                .saturating_sub(self.pinned_kids(s, true)),
            PinnedKey::Queued(_) => 0,
            key => self.pins.children.get(&key.node()).copied().unwrap_or(0),
        }
    }

    /// The row the pinned section lists `key` (a tree node) under, as a
    /// pinned-section key. `None` at its top.
    fn pinned_parent(&self, key: NodeKey) -> Option<NodeKey> {
        let place_row = |place: NodeKey, pinned: bool| match place {
            NodeKey::Worktree(w) if pinned || !self.pin_holder(w) => {
                NodeKey::Worktree(w).pinned_copy()
            }
            NodeKey::Worktree(w) => NodeKey::PinnedOthers(PinPlace::Worktree(w)),
            NodeKey::PinnedOthers(PinPlace::Project(p)) if pinned => {
                NodeKey::Project(p).pinned_copy()
            }
            NodeKey::Directory(d) if pinned => NodeKey::Directory(d).pinned_copy(),
            NodeKey::Directory(d) => NodeKey::PinnedOthers(PinPlace::Directory(d)),
            place => place,
        };
        Some(match key {
            NodeKey::Project(_) | NodeKey::Unassigned => return None,
            NodeKey::Worktree(w) => {
                NodeKey::Project(self.worktrees.get(&w)?.worktree.project_id).pinned_copy()
            }
            NodeKey::Directory(_) => NodeKey::Unassigned.pinned_copy(),
            NodeKey::PinnedOthers(PinPlace::Worktree(w)) => NodeKey::Worktree(w).pinned_copy(),
            NodeKey::PinnedOthers(PinPlace::Project(p)) => NodeKey::Project(p).pinned_copy(),
            NodeKey::PinnedOthers(PinPlace::Directory(d)) => NodeKey::Directory(d).pinned_copy(),
            NodeKey::IdleGroup(s) => NodeKey::Session(s).pinned_copy(),
            NodeKey::Queued(c) => NodeKey::Session(self.queued.get(&c)?.parent).pinned_copy(),
            NodeKey::Session(s) => {
                let row = self.sessions.get(&s)?;
                let pinned = self.pinned_session(s);
                if let Some(p) = self.nested_parent(s).filter(|_| !pinned) {
                    let idle = self
                        .session_children
                        .get(&p)
                        .is_some_and(|k| k.idle.binary_search(&row.order_key()).is_ok());
                    if idle {
                        NodeKey::IdleGroup(p).pinned_copy()
                    } else {
                        NodeKey::Session(p).pinned_copy()
                    }
                } else {
                    place_row(self.place_of(s)?, pinned)
                }
            }
            NodeKey::Pinned(_)
            | NodeKey::Group(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::PinDivider => {
                return None;
            }
        })
    }

    /// Opens every pinned-section row above the copy of `key`. Whether it
    /// opened anything (so a rebuild can show the copy).
    pub(super) fn open_pinned_ancestors(&mut self, key: NodeKey) -> bool {
        let mut opened = false;
        let mut cur = key;
        for _ in 0..=MAX_ROW_DEPTH {
            let Some(up) = self.pinned_parent(cur) else {
                break;
            };
            if !self.is_expanded(up) {
                self.expansion.insert(up, true);
                opened = true;
            }
            cur = up.unpinned();
        }
        opened
    }

    /// Whether a pinned-section worktree copy opens by default: it holds
    /// pinned sessions.
    pub(super) fn pin_holder(&self, id: WorktreeId) -> bool {
        self.pins.holders.contains(&id)
    }

    /// Fills the pin sets from a listing's rows.
    pub(super) fn index_pins(&mut self) {
        self.pins.sessions = self
            .sessions
            .values()
            .filter(|s| s.pinned)
            .map(|s| s.id)
            .collect();
        self.pins.worktrees = self
            .worktrees
            .values()
            .filter(|n| n.worktree.pinned)
            .map(|n| n.worktree.id)
            .collect();
    }

    /// The pinned items the tree lists, in tree order. O(p log p) in the
    /// pinned items, plus O(worktrees) of each project with a pinned
    /// worktree or a session in one (their order in the tree).
    pub(super) fn pin_items(&self) -> Vec<PinItem> {
        let mut items = Vec::with_capacity(self.pins.sessions.len() + self.pins.worktrees.len());
        let mut ranks: IdMap<ProjectId, IdMap<WorktreeId, usize>> = IdMap::default();
        let mut in_worktree = |w: WorktreeId| {
            let node = self.worktrees.get(&w)?;
            let p = node.worktree.project_id;
            let project = self.projects.get(&p)?;
            let rank = *ranks
                .entry(p)
                .or_insert_with(|| self.worktree_ranks(p))
                .get(&w)?;
            Some(At::Project(project.order_key(), Spot::Worktree(rank, w)))
        };
        for &w in &self.pins.worktrees {
            if let Some(at) = in_worktree(w) {
                items.push(PinItem { at, session: None });
            }
        }
        for &s in &self.pins.sessions {
            // A closed session is in neither section.
            let Some(row) = self.sessions.get(&s).filter(|row| !row.hidden) else {
                continue;
            };
            let at = match row.own_place() {
                Placement::Worktree(w) => in_worktree(w),
                Placement::Project(p) => self
                    .projects
                    .get(&p)
                    .map(|project| At::Project(project.order_key(), Spot::Own)),
                Placement::Unassigned | Placement::Parent(_) => {
                    self.dirs.get(&row.cwd).and_then(|d| {
                        let ix = self.dirs.listed_at(d).ok()?;
                        Some(At::Directory(ix, d))
                    })
                }
            };
            if let Some(at) = at {
                items.push(PinItem {
                    at,
                    session: Some(row.order_key()),
                });
            }
        }
        items.sort_unstable();
        items
    }

    /// Each worktree of project `p` with its place in the order the tree
    /// shows them: top-level worktrees and group headers merged as
    /// `flatten_top_level` does, each group's members, each worktree's side
    /// worktrees under it. Expansion is ignored. O(the project's worktrees).
    fn worktree_ranks(&self, p: ProjectId) -> IdMap<WorktreeId, usize> {
        let mut ranks = IdMap::default();
        let worktrees = self
            .project_worktrees
            .get(&p)
            .map_or(&[][..], Vec::as_slice);
        let mut groups = self
            .groups
            .top
            .get(&p)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .peekable();
        for &(key, w) in worktrees {
            if !self.at_top_level(w) {
                continue;
            }
            while let Some(&(_, g)) = groups.next_if(|&&(gk, _)| gk <= key) {
                self.rank_group(g, &mut ranks);
            }
            self.rank_worktree(w, &mut ranks, 0);
        }
        for &(_, g) in groups {
            self.rank_group(g, &mut ranks);
        }
        ranks
    }

    fn rank_group(&self, g: WorktreeGroupId, ranks: &mut IdMap<WorktreeId, usize>) {
        for &(_, w) in self.group_members(g) {
            self.rank_worktree(w, ranks, 0);
        }
    }

    fn rank_worktree(&self, w: WorktreeId, ranks: &mut IdMap<WorktreeId, usize>, depth: u8) {
        let next = ranks.len();
        ranks.entry(w).or_insert(next);
        if depth < MAX_ROW_DEPTH {
            for &(_, member) in self.origins.members(w) {
                self.rank_worktree(member, ranks, depth + 1);
            }
        }
    }

    /// Records what the section shows (see [`Pins::shown`]).
    /// Also counts the rows each ancestry row lists, as `flatten_pins` does.
    pub(super) fn note_pins(&mut self, items: &[PinItem]) {
        let mut shown = mem::take(&mut self.pins.shown);
        let mut holders = mem::take(&mut self.pins.holders);
        let mut children = mem::take(&mut self.pins.children);
        shown.clear();
        holders.clear();
        children.clear();
        for place in items.chunk_by(|a, b| a.at == b.at) {
            let pinned = place.iter().filter(|item| item.session.is_some()).count();
            // A place lists its pinned sessions, then its "Other Sessions" row;
            // a pinned worktree with none lists its sessions directly.
            let rows = |others: usize| match pinned {
                0 => others,
                n => n + usize::from(others > 0),
            };
            match place[0].at {
                At::Project((_, p), Spot::Worktree(_, w)) => {
                    shown.extend([NodeKey::Project(p), NodeKey::Worktree(w)]);
                    if pinned > 0 {
                        holders.insert(w);
                    }
                    *children.entry(NodeKey::Project(p)).or_default() += 1;
                    let others = self.others_count(PinPlace::Worktree(w));
                    children.insert(NodeKey::Worktree(w), rows(others));
                    children.insert(NodeKey::PinnedOthers(PinPlace::Worktree(w)), others);
                }
                At::Project((_, p), Spot::Own) => {
                    let marker = NodeKey::PinnedOthers(PinPlace::Project(p));
                    shown.extend([NodeKey::Project(p), marker]);
                    let others = self.others_count(PinPlace::Project(p));
                    *children.entry(NodeKey::Project(p)).or_default() += rows(others);
                    children.insert(marker, others);
                }
                At::Directory(_, d) => {
                    shown.extend([NodeKey::Unassigned, NodeKey::Directory(d)]);
                    *children.entry(NodeKey::Unassigned).or_default() += 1;
                    let others = self.others_count(PinPlace::Directory(d));
                    children.insert(NodeKey::Directory(d), rows(others));
                    children.insert(NodeKey::PinnedOthers(PinPlace::Directory(d)), others);
                }
            }
        }
        self.pins.shown = shown;
        self.pins.holders = holders;
        self.pins.children = children;
    }

    /// Pushes the pinned section and its divider; nothing when no pinned
    /// item is listed.
    pub(super) fn flatten_pins(&self, flat: &mut Flat, items: &[PinItem]) {
        if items.is_empty() {
            return;
        }
        flat.pinned = true;
        let mut unassigned = false;
        for chunk in items.chunk_by(|a, b| same_project(a.at, b.at)) {
            match chunk[0].at {
                At::Project((_, p), _) => {
                    let key = NodeKey::Project(p);
                    flat.push(key, 0);
                    if !self.is_expanded(flat.key(key)) {
                        continue;
                    }
                    for place in chunk.chunk_by(|a, b| a.at == b.at) {
                        if let At::Project(_, Spot::Worktree(_, w)) = place[0].at {
                            self.flatten_pinned_worktree(flat, w, place);
                        } else {
                            let lists = [
                                self.project_sessions.get(&p).map_or(&[][..], Vec::as_slice),
                                self.away_list(key),
                            ];
                            self.flatten_pinned_place(flat, PinPlace::Project(p), place, lists, 1);
                        }
                    }
                }
                At::Directory(_, d) => {
                    if !unassigned {
                        unassigned = true;
                        flat.push(NodeKey::Unassigned, 0);
                    }
                    if !self.is_expanded(flat.key(NodeKey::Unassigned)) {
                        continue;
                    }
                    let key = NodeKey::Directory(d);
                    flat.push(key, 1);
                    if self.is_expanded(flat.key(key)) {
                        let lists = [self.dirs.sessions(d), self.dirs.away(d)];
                        self.flatten_pinned_place(flat, PinPlace::Directory(d), chunk, lists, 2);
                    }
                }
            }
        }
        flat.pinned = false;
        flat.push(NodeKey::PinDivider, 0);
    }

    /// A worktree in the section: with pinned sessions, those and its
    /// "Other Sessions" row; else (pinned itself) its sessions as the tree
    /// lists them.
    fn flatten_pinned_worktree(&self, flat: &mut Flat, w: WorktreeId, items: &[PinItem]) {
        let key = NodeKey::Worktree(w);
        flat.push(key, 1);
        if !self.is_expanded(flat.key(key)) {
            return;
        }
        let lists = [
            self.worktree_sessions
                .get(&w)
                .map_or(&[][..], Vec::as_slice),
            self.away_list(key),
        ];
        if items.iter().all(|item| item.session.is_none()) {
            for list in lists {
                self.flatten_sessions(flat, list, 2, false);
            }
        } else {
            self.flatten_pinned_place(flat, PinPlace::Worktree(w), items, lists, 2);
        }
    }

    /// A place's pinned sessions, then its "Other Sessions" row when it has
    /// unpinned ones.
    fn flatten_pinned_place(
        &self,
        flat: &mut Flat,
        place: PinPlace,
        items: &[PinItem],
        lists: [&[OrderKey]; 2],
        depth: u8,
    ) {
        for (_, sid) in items.iter().filter_map(|item| item.session) {
            self.flatten_session(flat, sid, depth, false);
        }
        if self.others_count(place) > 0 {
            let key = NodeKey::PinnedOthers(place);
            flat.push(key, depth);
            if self.is_expanded(key) {
                for list in lists {
                    self.flatten_sessions(flat, list, depth + 1, false);
                }
            }
        }
    }

    /// Whether the pinned section lists the "Other Sessions" row of `place`:
    /// the place holds pinned sessions and unpinned ones.
    pub(super) fn pinned_others_live(&self, place: PinPlace) -> bool {
        let key = NodeKey::PinnedOthers(place);
        let holds = match place {
            PinPlace::Worktree(w) => self.pin_holder(w),
            _ => true,
        };
        holds && self.pin_shows(key) && self.pins.children.get(&key).is_some_and(|&n| n > 0)
    }

    /// Whether the pinned section lists the "Idle Agents" row of session `s`
    /// (it starts a chain again at a pinned session, so the tree may not).
    pub(super) fn pinned_idle_live(&self, s: SessionId) -> bool {
        self.pin_shows(NodeKey::IdleGroup(s))
            && self.node_live(NodeKey::Session(s))
            && self
                .session_children
                .get(&s)
                .is_some_and(|k| self.unpinned_kids(&k.idle) > 0)
            && !self.in_idle_group(s, true)
    }

    /// The pinned section's place rows (open by default), listed or not.
    pub(super) fn pinned_places(&self) -> Vec<NodeKey> {
        self.pins
            .shown
            .iter()
            .map(|&k| k.pinned_copy())
            .filter(|k| matches!(k, NodeKey::Pinned(_)))
            .collect()
    }

    /// How many rows an "Other Sessions" row of the pinned section holds.
    pub(super) fn others_count(&self, place: PinPlace) -> usize {
        let (own, away) = match place {
            PinPlace::Worktree(w) => (
                self.worktree_sessions
                    .get(&w)
                    .map_or(&[][..], Vec::as_slice),
                self.away_list(NodeKey::Worktree(w)),
            ),
            PinPlace::Project(p) => (
                self.project_sessions.get(&p).map_or(&[][..], Vec::as_slice),
                self.away_list(NodeKey::Project(p)),
            ),
            PinPlace::Directory(d) => (self.dirs.sessions(d), self.dirs.away(d)),
        };
        own.iter()
            .chain(away)
            .filter(|&&(_, s)| {
                !self.pins.sessions.contains(&s) && self.sessions.get(&s).is_some_and(|r| !r.hidden)
            })
            .count()
    }

    /// The default expansion of a pinned-section row: ancestry open, a
    /// worktree open when it holds pinned sessions, sessions as in the tree,
    /// every "Other Sessions" and "Idle Agents" row closed.
    pub(super) fn pinned_default(&self, key: PinnedKey) -> bool {
        match key {
            PinnedKey::Project(_) | PinnedKey::Unassigned | PinnedKey::Directory(_) => true,
            PinnedKey::Worktree(w) => self.pin_holder(w),
            PinnedKey::Session(_) => self.defaults.worktrees,
            PinnedKey::IdleGroup(_) | PinnedKey::Queued(_) => false,
        }
    }
}

fn same_project(a: At, b: At) -> bool {
    match (a, b) {
        (At::Project(x, _), At::Project(y, _)) => x == y,
        (At::Directory(x, _), At::Directory(y, _)) => x == y,
        _ => false,
    }
}
