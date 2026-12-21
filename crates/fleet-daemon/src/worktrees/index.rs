//! The in-memory worktree index: O(1) lookups by id and by (project, admin
//! name), plus the observed-status cache.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use compact_str::CompactString;
use fleet_core::group::{MAX_GROUPS_PER_PROJECT, TopBlock, WorktreeGroup};
use fleet_core::model::{Worktree, WorktreeOrigin, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, WorktreeGroupId, WorktreeId};
use fleet_git::{DiffBase, DiffCache};
use fleet_protocol::response::WorktreeGroupEntry;

pub(super) use super::identity::PathMap;
use super::identity::same_dir_key;
use super::snapshot::Fingerprint;

#[derive(Debug)]
struct UserAdmin {
    common: PathBuf,
    by_name: HashMap<CompactString, WorktreeId>,
}

/// Where an attached worktree keeps its git state in the user's repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Attachment {
    /// Canonical common dir of the user's repository.
    pub(super) common: PathBuf,
    /// Admin dir name under `<common>/worktrees/`, or
    /// [`fleet_git::MAIN_CHECKOUT`] for the main checkout.
    pub(super) admin: CompactString,
}

/// The branch's ahead count relative to the tracked base at one revision.
/// Kept with the committed diff cache so a base fast-forward can invalidate
/// only entries whose comparison changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BaseAhead {
    pub(super) base: DiffBase,
    pub(super) branch: CompactString,
    pub(super) head: CompactString,
    pub(super) ahead: u32,
}

/// Everything known about one worktree.
#[derive(Debug)]
pub(super) struct Entry {
    /// The persisted row (write-through cache of the store).
    pub(super) row: Worktree,
    /// Name of `<mirror>/worktrees/<name>`, once the checkout is registered.
    pub(super) admin: Option<CompactString>,
    /// For attached worktrees: where their git state lives, once resolved.
    pub(super) attachment: Option<Attachment>,
    /// Latest observed status.
    pub(super) status: Option<WorktreeStatus>,
    /// Repository-wide comparison base for the next status refresh. The
    /// `ready` bit distinguishes a resolved absence of a base from one that
    /// has not yet been resolved for this repository.
    pub(super) diff_base: Option<DiffBase>,
    pub(super) diff_base_ready: bool,
    /// Local default ref to probe on scans when the base is local or absent.
    /// Remote bases need no per-scan ref reads.
    pub(super) diff_local_ref: Option<CompactString>,
    /// Explicit local choice, including an absent ref while using the default.
    pub(super) diff_tracked_local_ref: Option<(CompactString, Option<CompactString>)>,
    diff_dependency: Option<(PathBuf, CompactString)>,
    /// Git-side caches for committed and uncommitted diff stats. Never sent
    /// over the wire or serialized directly.
    pub(super) diff_cache: DiffCache,
    /// The published diff was retained after an incomplete or failed scan.
    pub(super) diff_stale: bool,
    /// Ahead-of-base provenance aligned to a committed cache baseline.
    pub(super) base_ahead: Option<BaseAhead>,
    /// Change detector taken with `status` (see `snapshot`); `None` when the
    /// status cannot be vouched for after a restart.
    pub(super) fingerprint: Option<Fingerprint>,
    /// A removal (or recovery) currently owns this worktree.
    pub(super) busy: bool,
    /// Outstanding [`super::WorktreeLease`]s (sessions using the checkout).
    pub(super) leases: u32,
    /// Removal has begun: no new leases are granted.
    pub(super) draining: bool,
}

/// Resolved repository inputs, independent of any worktree's status/cache.
#[derive(Debug, Clone)]
struct ResolvedDiffBase {
    base: Option<DiffBase>,
    local_ref: Option<CompactString>,
}

/// One raw choice resolved by the shared repository pass, before default fallback.
#[derive(Debug, Clone)]
pub(super) struct CachedDiffChoice {
    pub(super) base: Option<DiffBase>,
    pub(super) local_ref: Option<CompactString>,
    pub(super) tracked_local_ref: Option<(CompactString, Option<CompactString>)>,
}

#[derive(Debug, Default)]
struct UserDiffBase {
    members: usize,
    resolved: Option<ResolvedDiffBase>,
}

/// Per-project secondary indexes.
#[derive(Debug, Default)]
struct ProjectIdx {
    by_admin: HashMap<CompactString, WorktreeId>,
    members: HashSet<WorktreeId>,
    /// Members created from the mirror (the mirror watcher serves these).
    owned: usize,
    diff_base: Option<ResolvedDiffBase>,
    diff_repository: Option<PathBuf>,
}

/// Project-scoped worktree group indexes. Group records outlive worktree
/// membership, so retained empty groups remain available without a project
/// worktree row to keep the cache alive.
#[derive(Debug, Default)]
struct ProjectGroups {
    by_id: HashMap<WorktreeGroupId, WorktreeGroup>,
    by_key: HashMap<String, WorktreeGroupId>,
    counts: HashMap<WorktreeGroupId, u32>,
    members: HashMap<WorktreeGroupId, HashSet<WorktreeId>>,
    by_worktree: HashMap<WorktreeId, WorktreeGroupId>,
}

impl ProjectGroups {
    fn upsert(&mut self, group: WorktreeGroup) {
        let id = group.id;
        let key = group.label.key();
        if let Some(previous) = self.by_id.insert(id, group) {
            let old_key = previous.label.key();
            if old_key != key && self.by_key.get(&old_key) == Some(&id) {
                self.by_key.remove(&old_key);
            }
        }
        self.by_key.insert(key, id);
        let count = self.members.get(&id).map_or(0, |members| {
            u32::try_from(members.len()).unwrap_or(u32::MAX)
        });
        self.counts.insert(id, count);
    }

    fn remove_group(&mut self, id: WorktreeGroupId) -> HashSet<WorktreeId> {
        if let Some(group) = self.by_id.remove(&id) {
            let key = group.label.key();
            if self.by_key.get(&key) == Some(&id) {
                self.by_key.remove(&key);
            }
        }
        self.counts.remove(&id);
        let members = self.members.remove(&id).unwrap_or_default();
        for worktree in &members {
            if self.by_worktree.get(worktree) == Some(&id) {
                self.by_worktree.remove(worktree);
            }
        }
        members
    }

    fn set_member(&mut self, worktree: WorktreeId, group: Option<WorktreeGroupId>) {
        let previous = self.by_worktree.get(&worktree).copied();
        if previous == group {
            return;
        }
        if let Some(previous) = previous {
            self.by_worktree.remove(&worktree);
            if let Some(members) = self.members.get_mut(&previous) {
                members.remove(&worktree);
                if members.is_empty() {
                    self.members.remove(&previous);
                }
            }
            if let Some(count) = self.counts.get_mut(&previous) {
                *count = count.saturating_sub(1);
            }
        }
        if let Some(group) = group {
            self.by_worktree.insert(worktree, group);
            let inserted = self.members.entry(group).or_default().insert(worktree);
            if inserted && let Some(count) = self.counts.get_mut(&group) {
                *count = count.saturating_add(1);
            }
        }
    }
}

/// All worktrees of the daemon. Callers hold the surrounding lock only for
/// the duration of a lookup or an in-place update, never across `.await`.
#[derive(Debug, Default)]
pub(super) struct Index {
    by_id: HashMap<WorktreeId, Entry>,
    projects: HashMap<ProjectId, ProjectIdx>,
    groups: HashMap<ProjectId, ProjectGroups>,
    group_projects: HashMap<WorktreeGroupId, ProjectId>,
    worktree_groups: HashMap<WorktreeId, WorktreeGroupId>,
    /// Attached worktrees by canonical checkout path (multi-id bucket so
    /// stored rows sharing a directory identity never orphan each other).
    attached_paths: PathMap<Vec<WorktreeId>>,
    owned_paths: PathMap<Vec<WorktreeId>>,
    /// Attached worktrees by (user repo common dir, admin name).
    user_admin: PathMap<UserAdmin>,
    user_diff_bases: PathMap<HashMap<ProjectId, UserDiffBase>>,
    /// Only explicit local choices participate; ordinary commits stay O(1).
    diff_dependencies: PathMap<HashMap<CompactString, HashSet<WorktreeId>>>,
    diff_choices: PathMap<HashMap<CompactString, CachedDiffChoice>>,
}

impl Index {
    pub(super) fn len(&self) -> usize {
        self.by_id.len()
    }

    pub(super) fn get(&self, id: WorktreeId) -> Option<&Entry> {
        self.by_id.get(&id)
    }

    pub(super) fn get_mut(&mut self, id: WorktreeId) -> Option<&mut Entry> {
        self.by_id.get_mut(&id)
    }

    /// The groups in one project, in top-level navigation order.
    pub(super) fn worktree_groups(&self, project: ProjectId) -> Vec<WorktreeGroupEntry> {
        let Some(groups) = self.groups.get(&project) else {
            return Vec::new();
        };
        let mut entries: Vec<_> = groups
            .by_id
            .values()
            .map(|group| WorktreeGroupEntry {
                group: group.clone(),
                worktrees: groups.counts.get(&group.id).copied().unwrap_or_default(),
            })
            .collect();
        entries.sort_unstable_by_key(|entry| {
            (
                entry.group.order_key(),
                TopBlock::Group(entry.group.id).tiebreak(),
            )
        });
        entries.truncate(MAX_GROUPS_PER_PROJECT);
        entries
    }

    pub(super) fn group(&self, project: ProjectId, id: WorktreeGroupId) -> Option<&WorktreeGroup> {
        self.groups.get(&project)?.by_id.get(&id)
    }

    pub(super) fn group_by_key(&self, project: ProjectId, key: &str) -> Option<&WorktreeGroup> {
        let groups = self.groups.get(&project)?;
        groups.by_id.get(groups.by_key.get(key)?)
    }

    pub(super) fn group_project(&self, id: WorktreeGroupId) -> Option<ProjectId> {
        self.group_projects.get(&id).copied()
    }

    /// Project ids with cached group records, including projects that only
    /// have retained empty groups.
    pub(super) fn group_project_ids(&self) -> Vec<ProjectId> {
        self.groups.keys().copied().collect()
    }

    pub(super) fn group_count(&self, project: ProjectId, id: WorktreeGroupId) -> Option<u32> {
        let groups = self.groups.get(&project)?;
        groups
            .by_id
            .contains_key(&id)
            .then(|| groups.counts.get(&id).copied().unwrap_or_default())
    }

    pub(super) fn group_members(&self, project: ProjectId, id: WorktreeGroupId) -> Vec<WorktreeId> {
        self.groups
            .get(&project)
            .and_then(|groups| groups.members.get(&id))
            .map(|members| members.iter().copied().collect())
            .unwrap_or_default()
    }

    pub(super) fn group_has_other_member(
        &self,
        project: ProjectId,
        group: WorktreeGroupId,
        worktree: WorktreeId,
    ) -> bool {
        self.groups
            .get(&project)
            .and_then(|groups| groups.members.get(&group))
            .is_some_and(|members| members.iter().any(|member| *member != worktree))
    }

    pub(super) fn project_groups(&self, project: ProjectId) -> Vec<WorktreeGroup> {
        self.groups
            .get(&project)
            .map(|groups| groups.by_id.values().cloned().collect())
            .unwrap_or_default()
    }

    pub(super) fn worktree_group(&self, id: WorktreeId) -> Option<WorktreeGroupId> {
        match self.by_id.get(&id) {
            Some(entry) => entry.row.group,
            None => self.worktree_groups.get(&id).copied(),
        }
    }

    pub(super) fn upsert_group(&mut self, group: WorktreeGroup) {
        self.group_projects.insert(group.id, group.project_id);
        self.groups
            .entry(group.project_id)
            .or_default()
            .upsert(group);
    }

    pub(super) fn set_worktree_group(
        &mut self,
        project: ProjectId,
        worktree: WorktreeId,
        group: Option<WorktreeGroupId>,
    ) {
        let previous = self.worktree_groups.get(&worktree).copied();
        if let Some(group) = group {
            self.groups
                .entry(project)
                .or_default()
                .set_member(worktree, Some(group));
        } else if let Some(groups) = self.groups.get_mut(&project) {
            groups.set_member(worktree, None);
        }
        match group {
            Some(group) => {
                self.worktree_groups.insert(worktree, group);
            }
            None => {
                if previous.is_some() {
                    self.worktree_groups.remove(&worktree);
                }
            }
        }
        if let Some(entry) = self.by_id.get_mut(&worktree) {
            entry.row.group = group;
        }
    }

    pub(super) fn remove_group(&mut self, project: ProjectId, id: WorktreeGroupId) {
        let members = self
            .groups
            .get_mut(&project)
            .map(|groups| groups.remove_group(id))
            .unwrap_or_default();
        for worktree in members {
            if self.worktree_groups.get(&worktree) == Some(&id) {
                self.worktree_groups.remove(&worktree);
            }
            if let Some(entry) = self.by_id.get_mut(&worktree)
                && entry.row.group == Some(id)
            {
                entry.row.group = None;
            }
        }
        self.group_projects.remove(&id);
    }

    /// Removes groups after their project is deleted, including retained
    /// empty groups that have no worktree row to evict with them.
    pub(super) fn evict_project_groups(&mut self, project: ProjectId) {
        if let Some(groups) = self.groups.remove(&project) {
            for id in groups.by_id.keys() {
                self.group_projects.remove(id);
            }
            for id in groups.by_worktree.keys() {
                self.worktree_groups.remove(id);
                if let Some(entry) = self.by_id.get_mut(id) {
                    entry.row.group = None;
                }
            }
        }
    }

    /// Top-level group and ungrouped worktree blocks in persisted order.
    pub(super) fn top_blocks(&self, project: ProjectId) -> Vec<(TopBlock, i64)> {
        let mut blocks: Vec<_> = self
            .project_groups(project)
            .into_iter()
            .map(|group| (TopBlock::Group(group.id), group.order_key()))
            .chain(self.project_entries(project).filter_map(|entry| {
                entry.row.group.is_none().then_some((
                    TopBlock::Worktree(entry.row.id),
                    entry.row.rank.unwrap_or(entry.row.created_at.as_millis()),
                ))
            }))
            .collect();
        blocks.sort_unstable_by_key(|(block, key)| (*key, block.tiebreak()));
        blocks
    }

    pub(super) fn remember_owned_diff_base(
        &mut self,
        project: ProjectId,
        base: Option<&DiffBase>,
        local_ref: Option<&CompactString>,
    ) {
        if let Some(project) = self.projects.get_mut(&project)
            && project.owned > 0
        {
            project.diff_base = Some(ResolvedDiffBase {
                base: base.cloned(),
                local_ref: local_ref.cloned(),
            });
        }
    }

    pub(super) fn remember_user_diff_base(
        &mut self,
        common: &Path,
        project: ProjectId,
        base: Option<&DiffBase>,
        local_ref: Option<&CompactString>,
    ) {
        if let Some(context) = self
            .user_diff_bases
            .get_mut(common)
            .and_then(|bases| bases.get_mut(&project))
        {
            context.resolved = Some(ResolvedDiffBase {
                base: base.cloned(),
                local_ref: local_ref.cloned(),
            });
        }
    }

    /// New rows share the last repository resolution in O(1). Missing entries
    /// still use the existing first-worktree tracking pass.
    pub(super) fn inherit_diff_base(&mut self, id: WorktreeId) {
        let Some(entry) = self.by_id.get(&id) else {
            return;
        };
        if entry.diff_base_ready {
            return;
        }
        let default = if entry.row.origin == WorktreeOrigin::Owned {
            self.projects
                .get(&entry.row.project_id)
                .and_then(|project| project.diff_base.as_ref())
        } else {
            entry
                .attachment
                .as_ref()
                .and_then(|attachment| self.user_diff_bases.get(&attachment.common))
                .and_then(|bases| bases.get(&entry.row.project_id))
                .and_then(|context| context.resolved.as_ref())
        }
        .cloned();
        let repository = if entry.row.origin == WorktreeOrigin::Owned {
            self.projects
                .get(&entry.row.project_id)
                .and_then(|project| project.diff_repository.as_ref())
        } else {
            entry
                .attachment
                .as_ref()
                .map(|attachment| &attachment.common)
        };
        let (base, probe, dependency) = if let Some(choice) = &entry.row.base_branch {
            let Some(repository) = repository else { return };
            let Some(cached) = self
                .diff_choices
                .get(repository)
                .and_then(|choices| choices.get(choice))
            else {
                return;
            };
            let base = if cached.base.is_some() {
                Some(ResolvedDiffBase {
                    base: cached.base.clone(),
                    local_ref: cached.local_ref.clone(),
                })
            } else {
                default
            };
            (
                base,
                cached.tracked_local_ref.clone(),
                Some((
                    repository.clone(),
                    super::status::tracked_dependency(choice, cached.tracked_local_ref.as_ref())
                        .cloned(),
                )),
            )
        } else {
            (default, None, None)
        };
        if let Some(base) = base
            && let Some(entry) = self.by_id.get_mut(&id)
        {
            entry.diff_base = base.base;
            entry.diff_local_ref = base.local_ref;
            entry.diff_tracked_local_ref.clone_from(&probe);
            entry.diff_base_ready = true;
        }
        if let Some((repository, reference)) = dependency {
            self.set_diff_dependency(id, &repository, reference.as_ref());
        }
    }

    pub(super) fn remember_diff_choices(
        &mut self,
        repository: &Path,
        owned: Option<ProjectId>,
        choices: HashMap<CompactString, CachedDiffChoice>,
    ) {
        if let Some(project) = owned.and_then(|id| self.projects.get_mut(&id)) {
            project.diff_repository = Some(repository.to_owned());
        }
        self.diff_choices.insert(repository, choices);
    }

    fn clear_diff_dependency(&mut self, id: WorktreeId) {
        let Some((repository, reference)) = self
            .by_id
            .get_mut(&id)
            .and_then(|entry| entry.diff_dependency.take())
        else {
            return;
        };
        if let Some(refs) = self.diff_dependencies.get_mut(&repository) {
            if let Some(members) = refs.get_mut(&reference) {
                members.remove(&id);
                if members.is_empty() {
                    refs.remove(&reference);
                }
            }
            if refs.is_empty() {
                self.diff_dependencies.remove(&repository);
            }
        }
    }

    pub(super) fn set_diff_dependency(
        &mut self,
        id: WorktreeId,
        repository: &Path,
        reference: Option<&CompactString>,
    ) {
        let old = self
            .by_id
            .get(&id)
            .and_then(|entry| entry.diff_dependency.as_ref());
        if old.is_some_and(|(repo, old)| same_dir_key(repo, repository) && Some(old) == reference) {
            return;
        }
        self.clear_diff_dependency(id);
        let Some(reference) = reference else { return };
        let Some(entry) = self.by_id.get_mut(&id) else {
            return;
        };
        entry.diff_dependency = Some((repository.to_owned(), reference.clone()));
        self.diff_dependencies
            .entry_or_default(repository)
            .entry(reference.clone())
            .or_default()
            .insert(id);
    }

    pub(super) fn has_diff_dependency(&self, repository: &Path, refs: &[CompactString]) -> bool {
        self.diff_dependencies
            .get(repository)
            .is_some_and(|dependencies| {
                refs.iter()
                    .any(|reference| dependencies.contains_key(reference))
            })
    }

    pub(super) fn project_entries(&self, project: ProjectId) -> impl Iterator<Item = &Entry> {
        self.projects
            .get(&project)
            .into_iter()
            .flat_map(|index| index.members.iter())
            .filter_map(|id| self.by_id.get(id))
    }

    /// Clones the rows indexed under one project, in unspecified order.
    pub(super) fn project_rows(&self, project: ProjectId) -> Vec<Worktree> {
        self.projects
            .get(&project)
            .into_iter()
            .flat_map(|index| index.members.iter())
            .filter_map(|id| self.by_id.get(id).map(|entry| entry.row.clone()))
            .collect()
    }

    fn insert_path_id(map: &mut PathMap<Vec<WorktreeId>>, path: &Path, id: WorktreeId) {
        let ids = map.entry_or_default(path);
        if !ids.contains(&id) {
            ids.push(id);
        }
    }

    fn remove_path_id(map: &mut PathMap<Vec<WorktreeId>>, path: &Path, id: WorktreeId) {
        let empty = if let Some(ids) = map.get_mut(path) {
            ids.retain(|existing| *existing != id);
            ids.is_empty()
        } else {
            false
        };
        if empty {
            map.remove(path);
        }
    }

    fn pick_path_id(&self, ids: &[WorktreeId], path: &Path) -> Option<WorktreeId> {
        ids.iter()
            .copied()
            .find(|id| self.by_id.get(id).is_some_and(|e| e.row.path == path))
            .or_else(|| ids.first().copied())
    }

    pub(super) fn owned_at_path(&self, path: &Path) -> Option<WorktreeId> {
        self.owned_paths
            .get(path)
            .and_then(|ids| self.pick_path_id(ids, path))
    }

    pub(super) fn owned_ids_at_path(&self, path: &Path) -> &[WorktreeId] {
        self.owned_paths.get(path).map_or(&[], Vec::as_slice)
    }

    /// Inserts a freshly loaded or created row.
    pub(super) fn insert(&mut self, row: Worktree, admin: Option<CompactString>) {
        let id = row.id;
        self.set_worktree_group(row.project_id, id, row.group);
        if row.origin == WorktreeOrigin::Owned {
            Self::insert_path_id(&mut self.owned_paths, &row.path, id);
        }
        let project = self.projects.entry(row.project_id).or_default();
        if project.members.insert(id) && row.origin == WorktreeOrigin::Owned {
            project.owned += 1;
        }
        if let Some(name) = &admin {
            project.by_admin.insert(name.clone(), id);
        }
        if row.origin.is_attached() {
            Self::insert_path_id(&mut self.attached_paths, &row.path, id);
        }
        self.by_id.insert(
            id,
            Entry {
                row,
                admin,
                attachment: None,
                status: None,
                diff_base: None,
                diff_base_ready: false,
                diff_local_ref: None,
                diff_tracked_local_ref: None,
                diff_dependency: None,
                diff_cache: DiffCache::default(),
                diff_stale: false,
                base_ahead: None,
                fingerprint: None,
                busy: false,
                leases: 0,
                draining: false,
            },
        );
        self.inherit_diff_base(id);
    }

    /// Replaces the row of a known worktree (state change), keeping its
    /// status and admin name. Inserts when unknown.
    pub(super) fn set_row(&mut self, row: Worktree) {
        match self.by_id.get_mut(&row.id) {
            Some(entry) => {
                let mut row = row;
                row.rank = entry.row.rank;
                row.group = entry.row.group;
                row.pinned = entry.row.pinned;
                entry.row = row;
            }
            None => self.insert(row, None),
        }
    }

    /// Changes the persisted rank in the cache and returns the new row.
    pub(super) fn set_rank(&mut self, id: WorktreeId, rank: i64) -> Option<Worktree> {
        let entry = self.by_id.get_mut(&id)?;
        entry.row.rank = Some(rank);
        Some(entry.row.clone())
    }

    /// Records the admin directory name of `id`.
    pub(super) fn set_admin(&mut self, id: WorktreeId, admin: Option<CompactString>) {
        let Some(entry) = self.by_id.get_mut(&id) else {
            return;
        };
        let project = self.projects.entry(entry.row.project_id).or_default();
        if let Some(old) = entry.admin.take() {
            project.by_admin.remove(&old);
        }
        if let Some(name) = &admin {
            project.by_admin.insert(name.clone(), id);
        }
        entry.admin = admin;
    }

    /// Drops a worktree. Returns whether its project has no *owned*
    /// worktrees left (the mirror watcher is then not needed).
    pub(super) fn remove(&mut self, id: WorktreeId) -> Option<(Entry, bool)> {
        self.clear_diff_dependency(id);
        let entry = self.by_id.remove(&id)?;
        self.set_worktree_group(entry.row.project_id, id, None);
        if entry.row.origin == WorktreeOrigin::Owned {
            Self::remove_path_id(&mut self.owned_paths, &entry.row.path, id);
        }
        let project = entry.row.project_id;
        if entry.row.origin.is_attached() {
            Self::remove_path_id(&mut self.attached_paths, &entry.row.path, id);
        }
        self.unbind_attachment(&entry);
        let (owned_left, any_left) = self.projects.get_mut(&project).map_or((0, false), |p| {
            if p.members.remove(&id) && entry.row.origin == WorktreeOrigin::Owned {
                p.owned = p.owned.saturating_sub(1);
                if p.owned == 0 {
                    p.diff_base = None;
                    if let Some(repository) = p.diff_repository.take() {
                        self.diff_choices.remove(&repository);
                    }
                }
            }
            if let Some(name) = &entry.admin {
                p.by_admin.remove(name);
            }
            (p.owned, !p.members.is_empty())
        });
        if !any_left {
            self.projects.remove(&project);
        }
        Some((entry, owned_left == 0))
    }

    fn remove_user_base_member(&mut self, common: &Path, project: ProjectId) {
        let empty = if let Some(contexts) = self.user_diff_bases.get_mut(common) {
            if let Some(context) = contexts.get_mut(&project) {
                context.members -= 1;
                if context.members == 0 {
                    contexts.remove(&project);
                }
            }
            contexts.is_empty()
        } else {
            false
        };
        if empty {
            self.user_diff_bases.remove(common);
        }
    }

    fn unbind_attachment(&mut self, entry: &Entry) {
        let Some(a) = &entry.attachment else { return };
        self.remove_user_base_member(&a.common, entry.row.project_id);
        if let Some(repo) = self.user_admin.get_mut(&a.common) {
            if repo.by_name.get(&a.admin) == Some(&entry.row.id) {
                repo.by_name.remove(&a.admin);
            }
            if repo.by_name.is_empty() {
                self.user_admin.remove(&a.common);
                self.user_diff_bases.remove(&a.common);
                self.diff_choices.remove(&a.common);
            }
        }
    }

    /// Records where the git state of attached worktree `id` lives.
    pub(super) fn set_attachment(&mut self, id: WorktreeId, attachment: Attachment) {
        if self
            .by_id
            .get(&id)
            .and_then(|entry| entry.attachment.as_ref())
            .is_some_and(|old| !same_dir_key(&old.common, &attachment.common))
        {
            self.clear_diff_dependency(id);
        }
        let Some(entry) = self.by_id.get_mut(&id) else {
            return;
        };
        let project = entry.row.project_id;
        let old = entry.attachment.replace(attachment.clone());
        if old
            .as_ref()
            .is_none_or(|old| !same_dir_key(&old.common, &attachment.common))
        {
            if let Some(old) = &old {
                self.remove_user_base_member(&old.common, project);
            }
            self.user_diff_bases
                .entry_or_default(&attachment.common)
                .entry(project)
                .or_default()
                .members += 1;
        }
        if let Some(old) = old
            && let Some(repo) = self.user_admin.get_mut(&old.common)
        {
            if repo.by_name.get(&old.admin) == Some(&id) {
                repo.by_name.remove(&old.admin);
            }
            if repo.by_name.is_empty() {
                self.user_admin.remove(&old.common);
                if !same_dir_key(&old.common, &attachment.common) {
                    self.user_diff_bases.remove(&old.common);
                    self.diff_choices.remove(&old.common);
                }
            }
        }
        let common = attachment.common;
        self.user_admin
            .entry_or_insert_with(&common, || UserAdmin {
                common: common.clone(),
                by_name: HashMap::new(),
            })
            .by_name
            .insert(attachment.admin, id);
        self.inherit_diff_base(id);
    }

    /// Records `attachment` for `id` unless another worktree already holds it
    /// (`Err` names the holder, nothing changes): two rows must never share a
    /// `(common dir, admin name)`, or one's watcher events would go to the
    /// other. Returns what `id` had before.
    pub(super) fn claim_attachment(
        &mut self,
        id: WorktreeId,
        attachment: Attachment,
    ) -> Result<Option<Attachment>, WorktreeId> {
        if let Some(holder) = self.by_user_admin(&attachment.common, &attachment.admin)
            && holder != id
        {
            return Err(holder);
        }
        let old = self.by_id.get(&id).and_then(|e| e.attachment.clone());
        self.set_attachment(id, attachment);
        Ok(old)
    }

    /// The attached worktree registered as `name` in the user repo `common`.
    pub(super) fn by_user_admin(&self, common: &Path, name: &str) -> Option<WorktreeId> {
        self.user_admin.get(common)?.by_name.get(name).copied()
    }

    /// Ids of the attached worktrees of the user repo `common`.
    pub(super) fn attached_in(&self, common: &Path) -> impl Iterator<Item = WorktreeId> + '_ {
        self.user_admin
            .get(common)
            .into_iter()
            .flat_map(|repo| repo.by_name.values().copied())
    }

    /// Which roots of the user repo `common`'s stream the attached worktrees
    /// need: `worktrees/` for linked ones, the common dir for the main checkout.
    pub(super) fn attached_roots(&self, common: &Path) -> fleet_git::Roots {
        self.user_admin
            .get(common)
            .into_iter()
            .flat_map(|repo| repo.by_name.keys())
            .fold(fleet_git::Roots::NONE, |roots, name| {
                roots
                    | if name.as_str() == fleet_git::MAIN_CHECKOUT {
                        fleet_git::Roots::COMMON
                    } else {
                        fleet_git::Roots::WORKTREES
                    }
            })
    }

    /// The user repositories that have attached worktrees.
    pub(super) fn attached_commons(&self) -> impl Iterator<Item = &Path> + '_ {
        self.user_admin.values().map(|repo| repo.common.as_path())
    }

    /// Whether any attached worktree still lives in the user repo `common`.
    pub(super) fn has_attached_in(&self, common: &Path) -> bool {
        self.user_admin.contains_key(common)
    }

    /// The attached worktree checked out at `path`.
    pub(super) fn by_attached_path(&self, path: &Path) -> Option<WorktreeId> {
        self.attached_paths
            .get(path)
            .and_then(|ids| self.pick_path_id(ids, path))
    }

    pub(super) fn attached_ids_at_path(&self, path: &Path) -> &[WorktreeId] {
        self.attached_paths.get(path).map_or(&[], Vec::as_slice)
    }

    /// Attached worktrees whose repository has not been resolved yet.
    pub(super) fn unresolved_attached(&self) -> Vec<WorktreeId> {
        self.by_id
            .values()
            .filter(|e| e.row.origin.is_attached() && e.attachment.is_none())
            .map(|e| e.row.id)
            .collect()
    }

    /// The worktree registered under `<mirror>/worktrees/<name>`.
    pub(super) fn by_admin(&self, project: ProjectId, name: &str) -> Option<WorktreeId> {
        self.projects.get(&project)?.by_admin.get(name).copied()
    }

    /// Ids of a project's worktrees.
    pub(super) fn members(&self, project: ProjectId) -> impl Iterator<Item = WorktreeId> + '_ {
        self.projects
            .get(&project)
            .into_iter()
            .flat_map(|p| p.members.iter().copied())
    }

    /// Whether `project` has any owned worktree that still occupies a
    /// checkout (what the mirror watcher is for).
    pub(super) fn has_live_owned(&self, project: ProjectId) -> bool {
        self.projects.get(&project).is_some_and(|p| p.owned > 0)
            && self.members(project).any(|id| {
                self.by_id.get(&id).is_some_and(|e| {
                    e.row.origin == WorktreeOrigin::Owned
                        && !matches!(e.row.state, WorktreeState::Archived)
                })
            })
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Entry> {
        self.by_id.values()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use fleet_core::Timestamp;
    use fleet_core::model::{WorktreeOrigin, WorktreeState};
    use fleet_core::{ProjectId, Slug, WorktreeId};

    use super::*;

    fn worktree() -> Worktree {
        Worktree {
            pinned: false,
            base_branch: None,
            id: WorktreeId::new(),
            project_id: ProjectId::new(),
            slug: match Slug::parse("one") {
                Some(slug) => slug,
                None => panic!("test slug is invalid"),
            },
            branch: "main".into(),
            base_ref: "refs/heads/main".into(),
            path: PathBuf::from("/tmp/one"),
            state: WorktreeState::Ready,
            created_at: Timestamp(1),
            origin: WorktreeOrigin::Owned,
            label: None,
            rank: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        }
    }

    #[test]
    fn owned_repository_base_is_shared_but_not_retained_without_members() {
        let first = worktree();
        let project = first.project_id;
        let mut index = Index::default();
        index.insert(first.clone(), None);
        index.remember_owned_diff_base(project, None, Some(&"refs/heads/main".into()));
        let second = Worktree {
            id: WorktreeId::new(),
            ..first.clone()
        };
        index.insert(second.clone(), None);
        assert!(
            index
                .get(second.id)
                .is_some_and(|entry| entry.diff_base_ready
                    && entry.diff_base.is_none()
                    && entry.diff_local_ref.as_deref() == Some("refs/heads/main"))
        );
        index.remove(first.id);
        index.remove(second.id);
        let third = Worktree {
            id: WorktreeId::new(),
            ..first
        };
        index.insert(third.clone(), None);
        assert!(!index.get(third.id).expect("inserted").diff_base_ready);
    }

    #[test]
    fn tracked_choices_do_not_inherit_default_and_dependencies_follow_removal() {
        let first = worktree();
        let mut index = Index::default();
        index.insert(first.clone(), None);
        index.remember_owned_diff_base(first.project_id, None, Some(&"refs/heads/main".into()));
        let tracked = Worktree {
            id: WorktreeId::new(),
            base_branch: Some("release".into()),
            ..first
        };
        index.insert(tracked.clone(), None);
        assert!(!index.get(tracked.id).expect("tracked").diff_base_ready);
        let old = Path::new("/tmp/old.git");
        let new = Path::new("/tmp/new.git");
        let refs = [CompactString::from("refs/heads/release")];
        let base = DiffBase {
            reference: "release".into(),
            oid: "release-oid".into(),
        };
        index.remember_diff_choices(
            old,
            Some(tracked.project_id),
            HashMap::from([(
                CompactString::from("release"),
                CachedDiffChoice {
                    base: Some(base.clone()),
                    local_ref: Some(refs[0].clone()),
                    tracked_local_ref: Some((refs[0].clone(), Some(base.oid.clone()))),
                },
            )]),
        );
        index.inherit_diff_base(tracked.id);
        assert_eq!(
            index.get(tracked.id).expect("tracked").diff_base.as_ref(),
            Some(&base)
        );
        assert!(index.get(tracked.id).expect("tracked").diff_base_ready);
        index.set_diff_dependency(tracked.id, old, Some(&refs[0]));
        assert!(index.has_diff_dependency(old, &refs));
        index.set_diff_dependency(tracked.id, new, Some(&refs[0]));
        assert!(!index.has_diff_dependency(old, &refs));
        assert!(index.has_diff_dependency(new, &refs));
        index.remove(tracked.id);
        assert!(!index.has_diff_dependency(new, &refs));
        assert!(index.diff_dependencies.is_empty());
    }

    #[test]
    fn attached_base_contexts_are_isolated_and_removed_with_their_last_member() {
        let mut first = worktree();
        first.origin = WorktreeOrigin::Attached;
        let common = PathBuf::from("/tmp/shared.git");
        let mut index = Index::default();
        index.insert(first.clone(), None);
        index.set_attachment(
            first.id,
            Attachment {
                common: common.clone(),
                admin: "first".into(),
            },
        );
        index.remember_user_diff_base(
            &common,
            first.project_id,
            None,
            Some(&"refs/heads/main".into()),
        );
        let second = Worktree {
            id: WorktreeId::new(),
            ..first.clone()
        };
        index.insert(second.clone(), None);
        index.set_attachment(
            second.id,
            Attachment {
                common: common.clone(),
                admin: "second".into(),
            },
        );
        assert!(index.get(second.id).expect("second").diff_base_ready);
        // Another project sharing the common directory has its own default.
        let third = Worktree {
            id: WorktreeId::new(),
            project_id: ProjectId::new(),
            ..first.clone()
        };
        index.insert(third.clone(), None);
        index.set_attachment(
            third.id,
            Attachment {
                common: common.clone(),
                admin: "third".into(),
            },
        );
        assert!(!index.get(third.id).expect("third").diff_base_ready);
        index.remove(first.id);
        index.remove(second.id);
        let fourth = Worktree {
            id: WorktreeId::new(),
            ..first
        };
        index.insert(fourth.clone(), None);
        index.set_attachment(
            fourth.id,
            Attachment {
                common,
                admin: "fourth".into(),
            },
        );
        assert!(
            !index.get(fourth.id).expect("fourth").diff_base_ready,
            "a detached project's old base must not seed a later attach"
        );
    }

    #[test]
    fn replacing_a_lifecycle_row_keeps_the_current_order_rank() {
        let row = worktree();
        let id = row.id;
        let mut index = Index::default();
        index.insert(row.clone(), None);
        assert!(index.set_rank(id, 77).is_some());

        let stale = Worktree {
            state: WorktreeState::Failed {
                reason: "recovery".into(),
            },
            ..row
        };
        index.set_row(stale);

        assert_eq!(index.get(id).map(|entry| entry.row.rank), Some(Some(77)));
    }

    #[cfg(windows)]
    #[test]
    fn windows_path_maps_require_directory_identity_for_case_aliases() {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt as _;

        use super::super::identity::{
            DirKey, ExactNormPath, LosslessCiPath, WindowsAuthority, WindowsDirId,
        };
        use super::super::resume::Scope;
        use super::super::status::{TrackingScope, WatchKey};
        use super::super::windows_tests::{toggle_ascii_case, verbatim_form};

        let tmp = tempfile::tempdir().unwrap();
        let owned_dir = tmp.path().join("Worktrees").join("Alpha").join("One");
        let attached_dir = tmp.path().join("Checkouts").join("Feat");
        let common_dir = tmp.path().join("Repo").join(".git");
        let unicode_dir = tmp.path().join("\u{00C4}pfel").join("Repo");
        let sharp_s_dir = tmp.path().join("\u{00DF}").join(".git");
        let double_s_dir = tmp.path().join("ss").join(".git");
        for dir in [
            &owned_dir,
            &attached_dir,
            &common_dir,
            &unicode_dir,
            &sharp_s_dir,
            &double_s_dir,
        ] {
            std::fs::create_dir_all(dir).unwrap();
        }

        let mut owned = worktree();
        owned.path = verbatim_form(&owned_dir);
        let owned_id = owned.id;

        let mut attached = worktree();
        attached.origin = WorktreeOrigin::Attached;
        attached.base_branch = Some("release".into());
        attached.path = attached_dir.clone();
        let attached_id = attached.id;

        let common_verbatim = verbatim_form(&common_dir);
        let common_alt_slashes = PathBuf::from(
            toggle_ascii_case(&common_dir)
                .to_string_lossy()
                .replace('\\', "/")
                + "/",
        );
        let common_mixed = toggle_ascii_case(&common_dir);

        let mut index = Index::default();
        index.insert(owned.clone(), None);
        index.insert(attached.clone(), None);
        index.set_attachment(
            attached_id,
            Attachment {
                common: common_verbatim.clone(),
                admin: "feat".into(),
            },
        );

        // 1. Live directories match across case, separator, and verbatim aliases.
        let owned_alt = PathBuf::from(
            toggle_ascii_case(&owned_dir)
                .to_string_lossy()
                .replace('\\', "/")
                + "/",
        );
        assert_eq!(index.owned_at_path(&owned_alt), Some(owned_id));
        assert_eq!(
            index.get(owned_id).map(|entry| entry.row.path.as_path()),
            Some(owned.path.as_path())
        );

        let attached_alt_verbatim = verbatim_form(&toggle_ascii_case(&attached_dir));
        let attached_alt_slashes = PathBuf::from(
            toggle_ascii_case(&attached_dir)
                .to_string_lossy()
                .replace('\\', "/"),
        );
        assert_eq!(
            index.by_attached_path(&attached_alt_verbatim),
            Some(attached_id)
        );
        assert_eq!(
            index.by_attached_path(&attached_alt_slashes),
            Some(attached_id)
        );

        assert_eq!(
            index.by_user_admin(&common_alt_slashes, "feat"),
            Some(attached_id)
        );
        assert!(index.has_attached_in(&common_mixed));
        let commons: Vec<&Path> = index.attached_commons().collect();
        assert_eq!(commons, vec![common_verbatim.as_path()]);

        let release_ref = CompactString::from("refs/heads/release");
        let base = DiffBase {
            reference: "release".into(),
            oid: "abc123".into(),
        };
        index.remember_user_diff_base(
            &common_alt_slashes,
            attached.project_id,
            None,
            Some(&"refs/heads/main".into()),
        );
        index.remember_diff_choices(
            &common_mixed,
            None,
            HashMap::from([(
                CompactString::from("release"),
                CachedDiffChoice {
                    base: Some(base.clone()),
                    local_ref: Some(release_ref.clone()),
                    tracked_local_ref: Some((release_ref.clone(), Some(base.oid.clone()))),
                },
            )]),
        );
        index.inherit_diff_base(attached_id);
        let entry = index.get(attached_id).expect("attached entry");
        assert!(entry.diff_base_ready);
        assert_eq!(entry.diff_base.as_ref(), Some(&base));
        assert!(index.has_diff_dependency(&common_alt_slashes, std::slice::from_ref(&release_ref)));

        index.set_attachment(
            attached_id,
            Attachment {
                common: common_alt_slashes.clone(),
                admin: "feat".into(),
            },
        );
        assert!(index.has_diff_dependency(&common_verbatim, std::slice::from_ref(&release_ref)));

        // 2. Non-ASCII live case aliases match via filesystem identity; distinct roots stay separate.
        let mut live_map = PathMap::new();
        live_map.insert(&unicode_dir, 1u32);
        let unicode_lower = tmp.path().join("\u{00E4}pfel").join("repo");
        assert_eq!(live_map.get(&verbatim_form(&unicode_lower)), Some(&1));

        live_map.insert(&sharp_s_dir, 2);
        live_map.insert(&double_s_dir, 3);
        assert_eq!(live_map.get(&sharp_s_dir), Some(&2));
        assert_eq!(live_map.get(&double_s_dir), Some(&3));

        // 3. Distinct filesystem identities with case-only paths never collide.
        let loc = |fid: u128| -> WindowsDirId { (WindowsAuthority::Local, (7u64, fid)) };
        let resolver = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Alpha" | r"\\?\c:\cs\Alpha") => Some(loc(100)),
            Some(r"C:\cs\alpha") => Some(loc(200)),
            _ => None,
        };
        let mut cs_map = PathMap::new();
        assert_eq!(
            cs_map.insert_with(Path::new(r"C:\cs\Alpha"), 1u32, resolver),
            None
        );
        assert_eq!(
            cs_map.insert_with(Path::new(r"C:\cs\alpha"), 2u32, resolver),
            None
        );
        assert_eq!(
            cs_map.get_with(Path::new(r"C:\cs\Alpha"), resolver),
            Some(&1)
        );
        assert_eq!(
            cs_map.get_with(Path::new(r"\\?\c:\cs\Alpha"), resolver),
            Some(&1)
        );
        assert_eq!(
            cs_map.get_with(Path::new(r"C:\cs\alpha"), resolver),
            Some(&2)
        );
        assert_eq!(cs_map.get_with(Path::new(r"C:\cs\ALPHA"), resolver), None);

        // Offline paths with distinct casing also stay distinct; exact verbatim/drive forms match.
        let mut offline_map = PathMap::new();
        offline_map.insert(Path::new(r"C:\Offline\Alpha"), 10u32);
        offline_map.insert(Path::new(r"C:\Offline\alpha"), 20u32);
        assert_eq!(
            offline_map.get(Path::new(r"\\?\c:\Offline\Alpha\")),
            Some(&10)
        );
        assert_eq!(offline_map.get(Path::new(r"C:\Offline\alpha")), Some(&20));
        assert_eq!(offline_map.get(Path::new(r"C:\Offline\ALPHA")), None);

        offline_map.insert(Path::new(r"C:\"), 4);
        assert_eq!(offline_map.get(Path::new(r"\\?\c:\")), Some(&4));
        assert_eq!(offline_map.get(Path::new("c:/")), Some(&4));
        assert_eq!(offline_map.get(Path::new("C:")), None);

        let mut bad_a: Vec<u16> = r"C:\Bad\".encode_utf16().collect();
        bad_a.push(0xD800);
        let mut bad_b: Vec<u16> = r"C:\Bad\".encode_utf16().collect();
        bad_b.push(0xD801);
        let path_a = PathBuf::from(OsString::from_wide(&bad_a));
        let path_b = PathBuf::from(OsString::from_wide(&bad_b));
        offline_map.insert(&path_a, 10);
        offline_map.insert(&path_b, 11);
        assert_eq!(offline_map.get(&path_a), Some(&10));
        assert_eq!(offline_map.get(&path_b), Some(&11));

        // 4. Scope::Repo, TrackingScope::Attached, and WatchKey::Repo share DirKey identity.
        let entry = index.get(attached_id).expect("attached entry");
        assert!(Scope::repo(common_alt_slashes.clone()).contains(entry));
        assert!(!Scope::repo(tmp.path().join("Other").join(".git")).contains(entry));

        let scope_a = Scope::repo(common_verbatim.clone());
        let scope_b = Scope::repo(common_alt_slashes.clone());
        assert_eq!(scope_a, scope_b);
        assert_eq!(
            TrackingScope::attached(common_verbatim.clone()),
            TrackingScope::attached(common_alt_slashes.clone())
        );
        assert_eq!(
            TrackingScope::attached(common_verbatim.clone()).lock_key(),
            TrackingScope::attached(common_alt_slashes.clone()).lock_key()
        );
        assert_eq!(
            WatchKey::repo(common_verbatim),
            WatchKey::repo(common_alt_slashes)
        );
        assert_ne!(
            DirKey::from_path_with(Path::new(r"C:\cs\Alpha"), resolver),
            DirKey::from_path_with(Path::new(r"C:\cs\alpha"), resolver)
        );
        assert_eq!(
            LosslessCiPath::from_exact(&ExactNormPath::from_path(Path::new(
                "C:\\Users\\\u{00C4}pfel"
            ))),
            LosslessCiPath::from_exact(&ExactNormPath::from_path(Path::new(
                "c:/users/\u{00E4}pfel/"
            )))
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_multi_id_path_map_keeps_remaining_row_on_detach() {
        use super::super::windows_tests::{toggle_ascii_case, verbatim_form};

        let tmp = tempfile::tempdir().unwrap();
        let attached_dir = tmp.path().join("SharedAttached");
        let owned_dir = tmp.path().join("SharedOwned");
        std::fs::create_dir_all(&attached_dir).unwrap();
        std::fs::create_dir_all(&owned_dir).unwrap();

        let attached_alt = toggle_ascii_case(&attached_dir);
        let owned_alt = verbatim_form(&toggle_ascii_case(&owned_dir));

        let mut wt_a = worktree();
        wt_a.origin = WorktreeOrigin::Attached;
        wt_a.path = attached_dir.clone();
        let id_a = wt_a.id;

        let mut wt_b = worktree();
        wt_b.origin = WorktreeOrigin::Attached;
        wt_b.path = attached_alt.clone();
        let id_b = wt_b.id;

        let mut own_a = worktree();
        own_a.origin = WorktreeOrigin::Owned;
        own_a.path = owned_dir.clone();
        let own_id_a = own_a.id;

        let mut own_b = worktree();
        own_b.origin = WorktreeOrigin::Owned;
        own_b.path = owned_alt.clone();
        let own_id_b = own_b.id;

        let mut index = Index::default();
        index.insert(wt_a, None);
        index.insert(wt_b, None);
        index.insert(own_a, None);
        index.insert(own_b, None);

        assert_eq!(index.attached_ids_at_path(&attached_dir), &[id_a, id_b]);
        assert_eq!(index.by_attached_path(&attached_dir), Some(id_a));
        assert_eq!(index.by_attached_path(&attached_alt), Some(id_b));

        // Detaching the first row leaves the second row reachable via both spellings.
        index.remove(id_a);
        assert_eq!(index.by_attached_path(&attached_dir), Some(id_b));
        assert_eq!(index.by_attached_path(&attached_alt), Some(id_b));
        assert_eq!(index.attached_ids_at_path(&attached_dir), &[id_b]);

        // Deleting the directory on disk before detaching the final row still clears all maps.
        std::fs::remove_dir(&attached_dir).unwrap();
        index.remove(id_b);
        assert_eq!(index.by_attached_path(&attached_dir), None);
        assert_eq!(index.by_attached_path(&attached_alt), None);
        assert_eq!(index.attached_paths.backing_counts(), (0, 0, 0, 0));

        // Owned multi-id bucket keeps the remaining row until the last id is removed.
        index.remove(own_id_a);
        assert_eq!(index.owned_at_path(&owned_dir), Some(own_id_b));
        assert_eq!(index.owned_at_path(&owned_alt), Some(own_id_b));
        index.remove(own_id_b);
        assert_eq!(index.owned_at_path(&owned_dir), None);
        assert_eq!(index.owned_paths.backing_counts(), (0, 0, 0, 0));
    }

    #[cfg(windows)]
    #[test]
    fn windows_non_ascii_paths_hash_distinctly_and_consistently() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher as _};

        use super::super::identity::{DirKey, ExactNormPath, LosslessCiPath};

        fn hash_of<T: Hash>(value: &T) -> u64 {
            let mut hasher = DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        }

        // 512 same-length non-ASCII paths must hash across distinct buckets (no 0xFFFF sentinel).
        let mut exact_hashes = HashSet::new();
        let mut ci_hashes = HashSet::new();
        let mut dir_hashes = HashSet::new();
        for offset in 0..512u32 {
            let ch = char::from_u32(0x4E00 + offset).unwrap();
            let path = PathBuf::from(format!("C:\\worktrees\\repo-{ch}{ch}"));
            exact_hashes.insert(hash_of(&ExactNormPath::from_path(&path)));
            ci_hashes.insert(hash_of(&LosslessCiPath::from_path(&path)));
            dir_hashes.insert(hash_of(&DirKey::from_path_with(&path, |_| None)));
        }
        assert!(
            exact_hashes.len() > 500,
            "expected distinct hashes for same-length Unicode ExactNormPath, got {}",
            exact_hashes.len()
        );
        assert!(
            ci_hashes.len() > 500,
            "expected distinct hashes for same-length Unicode LosslessCiPath, got {}",
            ci_hashes.len()
        );
        assert!(
            dir_hashes.len() > 500,
            "expected distinct hashes for same-length Unicode DirKey, got {}",
            dir_hashes.len()
        );

        // Equal folded keys always hash identically; special non-folding pairs stay distinct.
        for (a, b) in [
            ("C:\\repo\\\u{00C4}pfel", "c:/REPO/\u{00E4}pfel/"),
            ("C:\\repo\\caf\u{00E9}", "\\\\?\\c:\\REPO\\CAF\u{00C9}"),
        ] {
            let ka = LosslessCiPath::from_path(Path::new(a));
            let kb = LosslessCiPath::from_path(Path::new(b));
            assert_eq!(ka, kb, "{a} vs {b}");
            assert_eq!(hash_of(&ka), hash_of(&kb), "{a} vs {b}");
        }
        for (a, b) in [
            ("C:\\repo\\\u{00DF}\\.git", "C:\\repo\\ss\\.git"),
            ("C:\\repo\\\u{0130}\\.git", "C:\\repo\\i\\.git"),
            ("C:\\repo\\\u{FB01}\\.git", "C:\\repo\\fi\\.git"),
            ("C:\\repo\\\u{212A}\\.git", "C:\\repo\\k\\.git"),
            ("C:\\repo\\\u{017F}\\.git", "C:\\repo\\s\\.git"),
            ("C:\\repo\\\u{0131}\\.git", "C:\\repo\\i\\.git"),
        ] {
            assert_ne!(
                LosslessCiPath::from_path(Path::new(a)),
                LosslessCiPath::from_path(Path::new(b)),
                "{a} vs {b}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_path_map_read_and_write_agree_across_distinct_lexical_aliases() {
        use super::super::identity::{WindowsAuthority, WindowsDirId};

        let loc = |fid: u128| -> WindowsDirId { (WindowsAuthority::Local, (11u64, fid)) };
        let resolver = |p: &Path| match p.to_str() {
            Some(r"C:\Work\Repo" | r"Z:\Repo") => Some(loc(500)),
            Some(r"C:\Work\repo") => Some(loc(600)),
            _ => None,
        };

        let mut map = PathMap::new();
        assert_eq!(
            map.insert_with(Path::new(r"C:\Work\Repo"), 1u32, resolver),
            None
        );
        // Distinct lexical spelling (subst/junction/short alias) with same identity matches on reads.
        assert!(map.contains_key_with(Path::new(r"Z:\Repo"), resolver));
        assert_eq!(map.get_with(Path::new(r"Z:\Repo"), resolver), Some(&1));
        *map.get_mut_with(Path::new(r"Z:\Repo"), resolver).unwrap() = 2;
        assert_eq!(map.get_with(Path::new(r"C:\Work\Repo"), resolver), Some(&2));
        // Distinct live directory differing only in case remains isolated.
        assert!(!map.contains_key_with(Path::new(r"C:\Work\repo"), resolver));
        assert_eq!(map.get_with(Path::new(r"C:\Work\repo"), resolver), None);
        // Write and remove through the alias target the same slot cleanly.
        assert_eq!(
            map.insert_with(Path::new(r"Z:\Repo"), 3u32, resolver),
            Some(2)
        );
        assert_eq!(map.remove_with(Path::new(r"Z:\Repo"), resolver), Some(3));
        assert!(!map.contains_key_with(Path::new(r"C:\Work\Repo"), resolver));
        assert_eq!(map.backing_counts(), (0, 0, 0, 0));
    }

    #[cfg(windows)]
    #[test]
    fn windows_path_map_verifies_cached_id_after_same_volume_rename() {
        use std::cell::RefCell;

        use super::super::identity::{WindowsAuthority, WindowsDirId};

        let loc = |fid: u128| -> WindowsDirId { (WindowsAuthority::Local, (17u64, fid)) };
        let live: RefCell<HashMap<&'static str, WindowsDirId>> =
            RefCell::new(HashMap::from([(r"C:\Repos\old-wt", loc(700))]));
        let lookup = |p: &Path| p.to_str().and_then(|s| live.borrow().get(s).cloned());

        let mut map = PathMap::new();
        assert_eq!(
            map.insert_with(Path::new(r"C:\Repos\old-wt"), 1u32, lookup),
            None
        );

        // Same-volume rename keeps the file id at the new path while the old path disappears.
        live.borrow_mut().remove(r"C:\Repos\old-wt");
        live.borrow_mut().insert(r"C:\Repos\new-wt", loc(700));

        assert_eq!(map.get_with(Path::new(r"C:\Repos\new-wt"), lookup), None);
        assert!(!map.contains_key_with(Path::new(r"C:\Repos\new-wt"), lookup));

        // Inserting the renamed path allocates a separate slot and takes over the id index.
        assert_eq!(
            map.insert_with(Path::new(r"C:\Repos\new-wt"), 2u32, lookup),
            None
        );
        assert_eq!(
            map.get_with(Path::new(r"C:\Repos\new-wt"), lookup),
            Some(&2)
        );
        assert_eq!(
            map.get_with(Path::new(r"C:\Repos\old-wt"), lookup),
            Some(&1)
        );

        // Replacing the old path with a distinct directory keeps both entries isolated.
        live.borrow_mut().insert(r"C:\Repos\old-wt", loc(800));
        live.borrow_mut().insert(r"Z:\new-wt", loc(700));
        assert_eq!(
            map.get_with(Path::new(r"C:\Repos\old-wt"), lookup),
            Some(&1)
        );
        assert_eq!(map.get_with(Path::new(r"Z:\new-wt"), lookup), Some(&2));

        // Removing the old row leaves the renamed row and its live alias intact.
        assert_eq!(
            map.remove_with(Path::new(r"C:\Repos\old-wt"), lookup),
            Some(1)
        );
        assert_eq!(map.get_with(Path::new(r"Z:\new-wt"), lookup), Some(&2));
        assert_eq!(
            map.remove_with(Path::new(r"C:\Repos\new-wt"), lookup),
            Some(2)
        );
        assert_eq!(map.backing_counts(), (0, 0, 0, 0));
    }
}
