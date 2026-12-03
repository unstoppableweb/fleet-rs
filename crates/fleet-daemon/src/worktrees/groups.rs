//! Worktree group membership, metadata and top-level order.

use std::collections::HashSet;

use fleet_core::group::{
    GroupColor, GroupLabel, GroupPosition, GroupRef, MAX_GROUPS_PER_PROJECT, TopBlock,
    WorktreeGroup, label_key,
};
use fleet_core::model::{Worktree, WorktreeState};
use fleet_core::order::{MoveError, Place, plan_move};
use fleet_core::{ProjectId, Timestamp, WorktreeGroupId, WorktreeId};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::{WorktreeEntry, WorktreeGroupEntry};
use fleet_store::WriteCmd;

use super::Inner;
use super::index::Index;
use crate::error::{ServiceError, ServiceResult};

/// One atomic store/cache/event update to groups and their worktrees.
#[derive(Debug)]
pub(super) struct GroupChange {
    project: ProjectId,
    upsert: Vec<WorktreeGroup>,
    members: Vec<(WorktreeId, Option<WorktreeGroupId>)>,
    worktree_ranks: Vec<(WorktreeId, i64)>,
    deleted: Vec<WorktreeGroup>,
    worktree_ids: Vec<WorktreeId>,
    marked_worktrees: HashSet<WorktreeId>,
}

impl GroupChange {
    fn for_project(project: ProjectId) -> Self {
        Self {
            project,
            upsert: Vec::new(),
            members: Vec::new(),
            worktree_ranks: Vec::new(),
            deleted: Vec::new(),
            worktree_ids: Vec::new(),
            marked_worktrees: HashSet::new(),
        }
    }

    /// Store command to include in a caller's write or atomic batch.
    pub(super) fn command(&self) -> WriteCmd {
        WriteCmd::ApplyWorktreeGroups {
            upsert: self.upsert.clone(),
            members: self.members.clone(),
            worktree_ranks: self.worktree_ranks.clone(),
            delete: self.deleted.iter().map(|group| group.id).collect(),
        }
    }

    fn mark_worktree(&mut self, id: WorktreeId) {
        if self.marked_worktrees.insert(id) {
            self.worktree_ids.push(id);
        }
    }

    fn is_empty(&self) -> bool {
        self.upsert.is_empty()
            && self.members.is_empty()
            && self.worktree_ranks.is_empty()
            && self.deleted.is_empty()
    }
}

enum GroupResolution {
    Existing(WorktreeGroup),
    MissingLabel(GroupLabel),
}

impl Inner {
    /// Lists the groups of a ready project in top-level order.
    pub(super) async fn list_worktree_groups(
        &self,
        project: ProjectId,
    ) -> ServiceResult<Vec<WorktreeGroupEntry>> {
        self.ready().await?;
        self.ready_project(project).await?;
        let _order = self.order_lock(project).await;
        self.ready_project(project).await?;
        Ok(self.state.read().worktree_groups(project))
    }

    /// Moves a worktree into or out of a group, optionally changing its order
    /// in the destination list in the same write.
    pub(super) async fn set_worktree_group(
        &self,
        worktree: WorktreeId,
        group: Option<String>,
        position: Option<GroupPosition>,
    ) -> ServiceResult<WorktreeEntry> {
        self.ready().await?;
        let project = self
            .state
            .read()
            .get(worktree)
            .map(|entry| entry.row.project_id)
            .ok_or_else(|| ServiceError::not_found(worktree))?;
        self.ready_project(project).await?;
        let _order = self.order_lock(project).await;
        self.ready_project(project).await?;

        let mut row = {
            let state = self.state.read();
            let entry = state
                .get(worktree)
                .ok_or_else(|| ServiceError::not_found(worktree))?;
            reject_busy(entry.busy, &entry.row)?;
            entry.row.clone()
        };
        let mut change = self
            .plan_group_join(&mut row, group.as_deref())?
            .unwrap_or_else(|| GroupChange::for_project(project));
        if let Some(position) = position {
            let order = self.plan_group_position(project, &row, position, &change.deleted)?;
            change.merge_order(order);
        }
        if change.is_empty() {
            return self.worktree_entry(worktree);
        }

        self.deps.store.write(change.command()).await?;
        self.apply_group_change(&change);
        self.publish_group_upserts(&change);
        self.publish_group_worktrees(&change);
        self.publish_group_removals(&change);
        self.worktree_entry(worktree)
    }

    /// Changes a group's label, color or retain policy, creating a missing
    /// label only when the request is not a rename.
    pub(super) async fn update_worktree_group(
        &self,
        project: ProjectId,
        reference: String,
        label: Option<String>,
        color: Option<GroupColor>,
        retain: Option<bool>,
    ) -> ServiceResult<WorktreeGroup> {
        self.ready().await?;
        self.ready_project(project).await?;
        let _order = self.order_lock(project).await;
        self.ready_project(project).await?;
        if color == Some(GroupColor::Unknown) {
            return Err(ServiceError::invalid("unknown worktree group color"));
        }

        let resolution = self.resolve_group_for_update(project, &reference, label.is_some())?;
        let mut change = GroupChange::for_project(project);
        let updated = match resolution {
            GroupResolution::Existing(current) => {
                let next_label = match label {
                    Some(label) => parse_group_label(&label)?,
                    None => current.label.clone(),
                };
                let next = WorktreeGroup {
                    label: next_label,
                    color: color.unwrap_or(current.color),
                    retain: retain.unwrap_or(current.retain),
                    ..current.clone()
                };
                if next.label.key() != current.label.key()
                    && self
                        .state
                        .read()
                        .group_by_key(project, &next.label.key())
                        .is_some_and(|other| other.id != current.id)
                {
                    return Err(ServiceError::conflict(format!(
                        "a worktree group named {:?} already exists in project {project}",
                        next.label.as_str()
                    )));
                }
                let count = self
                    .state
                    .read()
                    .group_count(project, current.id)
                    .unwrap_or_default();
                let deleting = retain == Some(false) && count == 0;
                if next == current && !deleting {
                    return Ok(current);
                }
                if deleting {
                    change.deleted.push(next.clone());
                } else {
                    change.upsert.push(next.clone());
                }
                next
            }
            GroupResolution::MissingLabel(label) => {
                let state = self.state.read();
                let existing = state.project_groups(project);
                if existing.len() >= MAX_GROUPS_PER_PROJECT {
                    return Err(max_groups_error(project));
                }
                let next = WorktreeGroup {
                    id: WorktreeGroupId::new(),
                    project_id: project,
                    color: color.unwrap_or_else(|| {
                        GroupColor::pick(existing.iter().map(|group| group.color))
                    }),
                    retain: retain.unwrap_or(false),
                    rank: None,
                    created_at: Timestamp::now(),
                    label,
                };
                drop(state);
                change.upsert.push(next.clone());
                next
            }
        };

        if !change.is_empty() {
            self.deps.store.write(change.command()).await?;
            self.apply_group_change(&change);
            self.publish_group_upserts(&change);
            self.publish_group_removals(&change);
        }
        Ok(updated)
    }

    /// Removes a group, optionally ungrouping all its members atomically.
    pub(super) async fn remove_worktree_group(
        &self,
        project: ProjectId,
        reference: String,
        ungroup: bool,
    ) -> ServiceResult<()> {
        self.ready().await?;
        self.ready_project(project).await?;
        let _order = self.order_lock(project).await;
        self.ready_project(project).await?;
        let group = self.resolve_existing_group(project, &reference)?;
        let (count, member_ids) = {
            let state = self.state.read();
            let count = state.group_count(project, group.id).unwrap_or_default();
            let member_ids = state
                .group_members(project, group.id)
                .into_iter()
                .map(|id| {
                    let (key, indexed) = state.get(id).map_or((i64::MAX, false), |entry| {
                        (
                            entry.row.rank.unwrap_or(entry.row.created_at.as_millis()),
                            true,
                        )
                    });
                    (id, key, indexed)
                })
                .collect::<Vec<_>>();
            (count, member_ids)
        };
        if count > 0 && !ungroup {
            return Err(ServiceError::conflict(format!(
                "worktree group {:?} still contains {count} worktrees",
                group.label.as_str()
            )));
        }
        let mut member_ids = member_ids;
        member_ids.sort_unstable_by_key(|(id, key, _)| (*key, TopBlock::Worktree(*id).tiebreak()));
        let mut change = GroupChange::for_project(project);
        for (id, _, indexed) in member_ids {
            change.members.push((id, None));
            if indexed {
                change.mark_worktree(id);
            }
        }
        change.deleted.push(group);
        self.deps.store.write(change.command()).await?;
        self.apply_group_change(&change);
        self.publish_group_upserts(&change);
        self.publish_group_worktrees(&change);
        self.publish_group_removals(&change);
        Ok(())
    }

    /// Moves one top-level group next to another group or ungrouped worktree.
    pub(super) async fn move_worktree_group(
        &self,
        group: WorktreeGroupId,
        anchor: TopBlock,
        place: Place,
    ) -> ServiceResult<()> {
        self.ready().await?;
        let project = self
            .state
            .read()
            .group_project(group)
            .ok_or_else(|| ServiceError::not_found(group))?;
        self.ready_project(project).await?;
        let _order = self.order_lock(project).await;
        self.ready_project(project).await?;
        let change = self.plan_top_move(project, TopBlock::Group(group), anchor, place)?;
        if change.is_empty() {
            return Ok(());
        }
        self.deps.store.write(change.command()).await?;
        self.apply_group_change(&change);
        self.publish_group_upserts(&change);
        self.publish_group_worktrees(&change);
        self.publish_group_removals(&change);
        Ok(())
    }

    /// Creates or resolves the membership for a worktree row. Creation uses
    /// this before the row is inserted; the index's membership map makes the
    /// later insert idempotent.
    pub(super) fn plan_group_join(
        &self,
        row: &mut Worktree,
        reference: Option<&str>,
    ) -> ServiceResult<Option<GroupChange>> {
        let project = row.project_id;
        let current_id = {
            let state = self.state.read();
            if state.get(row.id).is_some() {
                state.worktree_group(row.id)
            } else {
                state.worktree_group(row.id).or(row.group)
            }
        };
        let target = match reference {
            Some(reference) => match self.resolve_group_for_join(project, reference)? {
                GroupResolution::Existing(group) => Some(group),
                GroupResolution::MissingLabel(label) => {
                    let state = self.state.read();
                    let existing = state.project_groups(project);
                    if existing.len() >= MAX_GROUPS_PER_PROJECT {
                        return Err(max_groups_error(project));
                    }
                    let group = WorktreeGroup {
                        id: WorktreeGroupId::new(),
                        project_id: project,
                        color: GroupColor::pick(existing.iter().map(|group| group.color)),
                        retain: false,
                        rank: Some(row.rank.unwrap_or(row.created_at.as_millis())),
                        created_at: Timestamp::now(),
                        label,
                    };
                    Some(group)
                }
            },
            None => None,
        };
        let target_id = target.as_ref().map(|group| group.id);
        if current_id == target_id {
            row.group = target_id;
            return Ok(None);
        }

        let mut change = GroupChange::for_project(project);
        if let Some(group) = target
            && self.state.read().group(project, group.id).is_none()
        {
            change.upsert.push(group);
        }
        change.members.push((row.id, target_id));
        change.mark_worktree(row.id);
        if let Some(previous_id) = current_id {
            let previous = {
                let state = self.state.read();
                let group = state.group(project, previous_id).cloned();
                group.filter(|group| should_delete_after_leave(&state, group, row.id))
            };
            if let Some(previous) = previous {
                change.deleted.push(previous);
            }
        }
        row.group = target_id;
        Ok(Some(change))
    }

    /// Plans clearing a worktree's membership as it leaves the index. A
    /// non-retained group is deleted with its last member in the same batch.
    pub(super) fn plan_group_leave(&self, row: &Worktree) -> Option<GroupChange> {
        let state = self.state.read();
        let group_id = if state.get(row.id).is_some() {
            state.worktree_group(row.id)
        } else {
            state.worktree_group(row.id).or(row.group)
        }?;
        let group_to_delete = state
            .group(row.project_id, group_id)
            .cloned()
            .filter(|group| should_delete_after_leave(&state, group, row.id));
        drop(state);

        let mut change = GroupChange::for_project(row.project_id);
        change.members.push((row.id, None));
        change.mark_worktree(row.id);
        if let Some(group) = group_to_delete {
            change.deleted.push(group);
        }
        Some(change)
    }

    /// Plans movement among the project's top-level blocks. `order_lock` is
    /// held by the caller while this plan is written and applied.
    pub(super) fn plan_top_move(
        &self,
        project: ProjectId,
        moving: TopBlock,
        anchor: TopBlock,
        place: Place,
    ) -> ServiceResult<GroupChange> {
        let state = self.state.read();
        let siblings = state.top_blocks(project);
        if !siblings.iter().any(|(block, _)| *block == moving) {
            let id = match moving {
                TopBlock::Group(id) => id.to_string(),
                TopBlock::Worktree(id) => id.to_string(),
            };
            return Err(ServiceError::not_found(id));
        }
        if !siblings.iter().any(|(block, _)| *block == anchor) {
            let other_project = match anchor {
                TopBlock::Group(id) => state.group_project(id),
                TopBlock::Worktree(id) => state.get(id).map(|entry| entry.row.project_id),
            };
            if other_project.is_some_and(|other| other != project) {
                return Err(ServiceError::invalid(
                    "the moved block and its anchor belong to different projects",
                ));
            }
            return Err(ServiceError::invalid(format!(
                "anchor {anchor:?} is not a top-level block in project {project}"
            )));
        }
        let ranks = plan_move(
            &siblings,
            moving,
            anchor,
            place,
            Timestamp::now().as_millis(),
        )
        .map_err(|error| map_top_move_error(error, moving, anchor, project))?;
        let mut change = GroupChange::for_project(project);
        for (block, rank) in ranks {
            match block {
                TopBlock::Group(id) => {
                    let mut group = state
                        .group(project, id)
                        .cloned()
                        .ok_or_else(|| ServiceError::not_found(id))?;
                    group.rank = Some(rank);
                    change.upsert.push(group);
                }
                TopBlock::Worktree(id) => {
                    change.add_worktree_ranks([(id, rank)]);
                }
            }
        }
        Ok(change)
    }

    /// Plans the optional order update for joining or leaving a group.
    fn plan_group_position(
        &self,
        project: ProjectId,
        row: &Worktree,
        position: GroupPosition,
        deleting: &[WorktreeGroup],
    ) -> ServiceResult<GroupChange> {
        let moving = TopBlock::Worktree(row.id);
        let state = self.state.read();
        let siblings = if let Some(group) = row.group {
            let TopBlock::Worktree(anchor) = position.anchor else {
                return Err(ServiceError::invalid(
                    "a worktree joining a group must be positioned next to a member worktree",
                ));
            };
            if let Some(entry) = state.get(anchor) {
                if entry.row.project_id != project {
                    return Err(ServiceError::invalid(format!(
                        "anchor worktree {anchor} belongs to a different project"
                    )));
                }
                if state.worktree_group(anchor) != Some(group) {
                    return Err(ServiceError::invalid(format!(
                        "anchor worktree {anchor} is not a member of group {group}"
                    )));
                }
            } else {
                return Err(ServiceError::invalid(format!(
                    "anchor worktree {anchor} is not a member of group {group}"
                )));
            }
            let mut siblings: Vec<_> = state
                .group_members(project, group)
                .into_iter()
                .filter(|id| *id != row.id)
                .filter_map(|id| {
                    let entry = state.get(id)?;
                    Some((
                        TopBlock::Worktree(id),
                        entry.row.rank.unwrap_or(entry.row.created_at.as_millis()),
                    ))
                })
                .collect();
            siblings.push((moving, row.rank.unwrap_or(row.created_at.as_millis())));
            siblings.sort_unstable_by_key(|(block, key)| (*key, block.tiebreak()));
            siblings
        } else {
            if position.anchor == moving {
                return Err(ServiceError::invalid(
                    "a worktree cannot be moved relative to itself",
                ));
            }
            let mut siblings: Vec<_> = state
                .top_blocks(project)
                .into_iter()
                .filter(|(block, _)| {
                    *block != moving
                        && match block {
                            TopBlock::Group(id) => !deleting.iter().any(|group| group.id == *id),
                            TopBlock::Worktree(_) => true,
                        }
                })
                .collect();
            siblings.push((moving, row.rank.unwrap_or(row.created_at.as_millis())));
            siblings.sort_unstable_by_key(|(block, key)| (*key, block.tiebreak()));
            if !siblings.iter().any(|(block, _)| *block == position.anchor) {
                let other_project = match position.anchor {
                    TopBlock::Group(id) => state.group_project(id),
                    TopBlock::Worktree(id) => state.get(id).map(|entry| entry.row.project_id),
                };
                if other_project.is_some_and(|other| other != project) {
                    return Err(ServiceError::invalid(format!(
                        "anchor {:?} belongs to a different project",
                        position.anchor
                    )));
                }
                return Err(ServiceError::invalid(format!(
                    "anchor {:?} is not a top-level block in project {project}",
                    position.anchor
                )));
            }
            siblings
        };
        let ranks = plan_move(
            &siblings,
            moving,
            position.anchor,
            position.place,
            Timestamp::now().as_millis(),
        )
        .map_err(|error| map_top_move_error(error, moving, position.anchor, project))?;
        let mut change = GroupChange::for_project(project);
        for (block, rank) in ranks {
            match block {
                TopBlock::Group(id) => {
                    let mut group = state
                        .group(project, id)
                        .cloned()
                        .ok_or_else(|| ServiceError::not_found(id))?;
                    group.rank = Some(rank);
                    change.upsert.push(group);
                }
                TopBlock::Worktree(id) => change.add_worktree_ranks([(id, rank)]),
            }
        }
        Ok(change)
    }

    fn resolve_existing_group(
        &self,
        project: ProjectId,
        reference: &str,
    ) -> ServiceResult<WorktreeGroup> {
        let state = self.state.read();
        match GroupRef::parse(reference) {
            GroupRef::Id(id) => state
                .group(project, id)
                .cloned()
                .ok_or_else(|| ServiceError::not_found(id)),
            GroupRef::Label(_) => state
                .group_by_key(project, &label_key(reference))
                .cloned()
                .ok_or_else(|| ServiceError::not_found(reference)),
        }
    }

    fn resolve_group_for_update(
        &self,
        project: ProjectId,
        reference: &str,
        is_rename: bool,
    ) -> ServiceResult<GroupResolution> {
        let state = self.state.read();
        match GroupRef::parse(reference) {
            GroupRef::Id(id) => state
                .group(project, id)
                .cloned()
                .map(GroupResolution::Existing)
                .ok_or_else(|| ServiceError::not_found(id)),
            GroupRef::Label(_) => match state.group_by_key(project, &label_key(reference)) {
                Some(group) => Ok(GroupResolution::Existing(group.clone())),
                None if is_rename => Err(ServiceError::not_found(reference)),
                None => Ok(GroupResolution::MissingLabel(parse_group_label(reference)?)),
            },
        }
    }

    fn resolve_group_for_join(
        &self,
        project: ProjectId,
        reference: &str,
    ) -> ServiceResult<GroupResolution> {
        let state = self.state.read();
        match GroupRef::parse(reference) {
            GroupRef::Id(id) => state
                .group(project, id)
                .cloned()
                .map(GroupResolution::Existing)
                .ok_or_else(|| ServiceError::not_found(id)),
            GroupRef::Label(_) => match state.group_by_key(project, &label_key(reference)) {
                Some(group) => Ok(GroupResolution::Existing(group.clone())),
                None => Ok(GroupResolution::MissingLabel(parse_group_label(reference)?)),
            },
        }
    }

    pub(super) fn apply_group_change(&self, change: &GroupChange) {
        let mut state = self.state.write();
        for group in &change.upsert {
            state.upsert_group(group.clone());
        }
        for (id, group) in &change.members {
            state.set_worktree_group(change.project, *id, *group);
        }
        for (id, rank) in &change.worktree_ranks {
            state.set_rank(*id, *rank);
        }
        for group in &change.deleted {
            state.remove_group(change.project, group.id);
        }
    }

    pub(super) fn publish_group_upserts(&self, change: &GroupChange) {
        for group in &change.upsert {
            self.deps
                .bus
                .publish(EventBody::WorktreeGroupUpserted(group.clone()));
        }
    }

    pub(super) fn publish_group_removals(&self, change: &GroupChange) {
        for group in &change.deleted {
            self.deps.bus.publish(EventBody::WorktreeGroupRemoved {
                id: group.id,
                project: group.project_id,
            });
        }
    }

    pub(super) fn publish_group_worktrees(&self, change: &GroupChange) {
        let rows = {
            let state = self.state.read();
            change
                .worktree_ids
                .iter()
                .filter_map(|id| state.get(*id).map(|entry| entry.row.clone()))
                .collect::<Vec<_>>()
        };
        for row in rows {
            self.deps.bus.publish(EventBody::WorktreeUpserted(row));
        }
    }

    fn worktree_entry(&self, id: WorktreeId) -> ServiceResult<WorktreeEntry> {
        let (worktree, status) = self
            .state
            .read()
            .get(id)
            .map(|entry| (entry.row.clone(), entry.status.clone()))
            .ok_or_else(|| ServiceError::not_found(id))?;
        Ok(WorktreeEntry {
            worktree,
            status,
            pull_request: self.deps.github.pull_request(id),
            diff_provenance: None,
        })
    }
}

impl GroupChange {
    fn merge_order(&mut self, order: Self) {
        if self.deleted.is_empty() {
            self.upsert.extend(order.upsert);
        } else {
            let deleted: HashSet<_> = self.deleted.iter().map(|group| group.id).collect();
            self.upsert.extend(
                order
                    .upsert
                    .into_iter()
                    .filter(|group| !deleted.contains(&group.id)),
            );
        }
        self.add_worktree_ranks(order.worktree_ranks);
    }

    fn add_worktree_ranks(&mut self, ranks: impl IntoIterator<Item = (WorktreeId, i64)>) {
        for (id, rank) in ranks {
            self.worktree_ranks.push((id, rank));
            self.mark_worktree(id);
        }
    }
}

fn parse_group_label(label: &str) -> ServiceResult<GroupLabel> {
    GroupLabel::parse(label).map_err(|error| ServiceError::invalid(error.to_string()))
}

fn max_groups_error(project: ProjectId) -> ServiceError {
    ServiceError::invalid(format!(
        "project {project} already has {MAX_GROUPS_PER_PROJECT} worktree groups"
    ))
}

fn reject_busy(busy: bool, row: &Worktree) -> ServiceResult<()> {
    if busy
        || matches!(
            row.state,
            WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
        )
    {
        return Err(ServiceError::conflict(format!(
            "worktree {} is being created or removed; group it when that is done",
            row.slug
        )));
    }
    Ok(())
}

fn map_top_move_error(
    error: MoveError,
    moving: TopBlock,
    anchor: TopBlock,
    project: ProjectId,
) -> ServiceError {
    match error {
        MoveError::SelfAnchor => {
            ServiceError::invalid("a block cannot be moved relative to itself")
        }
        MoveError::NotFound => {
            let id = match moving {
                TopBlock::Group(id) => id.to_string(),
                TopBlock::Worktree(id) => id.to_string(),
            };
            ServiceError::not_found(id)
        }
        MoveError::NotSibling => {
            ServiceError::invalid(format!("anchor {anchor:?} is not in project {project}"))
        }
    }
}

fn should_delete_after_leave(state: &Index, group: &WorktreeGroup, worktree: WorktreeId) -> bool {
    !group.retain && !state.group_has_other_member(group.project_id, group.id, worktree)
}
