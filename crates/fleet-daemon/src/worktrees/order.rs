//! Worktree sibling ordering.

use std::collections::HashMap;

use fleet_core::group::TopBlock;
use fleet_core::order::{MoveError, Place, plan_move};
use fleet_core::{Timestamp, WorktreeId};
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;

use super::Inner;
use crate::error::{ServiceError, ServiceResult};

impl Inner {
    pub(super) async fn move_worktree(
        &self,
        worktree: WorktreeId,
        anchor: WorktreeId,
        place: Place,
    ) -> ServiceResult<()> {
        self.ready().await?;
        let project = self
            .state
            .read()
            .get(worktree)
            .map(|entry| entry.row.project_id)
            .ok_or_else(|| ServiceError::not_found(worktree))?;
        let _serial = self.order_lock(project).await;
        let mut rows = self.state.read().project_rows(project);
        rows.sort_unstable_by(|left, right| {
            left.rank
                .unwrap_or(left.created_at.as_millis())
                .cmp(&right.rank.unwrap_or(right.created_at.as_millis()))
                .then_with(|| left.id.as_bytes().cmp(right.id.as_bytes()))
        });
        if !rows.iter().any(|row| row.id == worktree) {
            return Err(ServiceError::not_found(worktree));
        }
        if !rows.iter().any(|row| row.id == anchor) {
            let other_project = self
                .state
                .read()
                .get(anchor)
                .map(|entry| entry.row.project_id);
            if other_project.is_some_and(|other| other != project) {
                return Err(ServiceError::invalid(format!(
                    "worktree {worktree} and anchor {anchor} belong to different projects; a worktree cannot move between projects"
                )));
            }
            let other = self
                .deps
                .store
                .read(move |conn| fleet_store::worktrees::get(conn, anchor))
                .await?;
            match other {
                Some(other) if other.project_id != project => {
                    return Err(ServiceError::invalid(format!(
                        "worktree {worktree} and anchor {anchor} belong to different projects; a worktree cannot move between projects"
                    )));
                }
                Some(other) => rows.push(other),
                None => {
                    return Err(ServiceError::invalid(format!(
                        "anchor worktree {anchor} does not exist in project {project}"
                    )));
                }
            }
            rows.sort_unstable_by(|left, right| {
                left.rank
                    .unwrap_or(left.created_at.as_millis())
                    .cmp(&right.rank.unwrap_or(right.created_at.as_millis()))
                    .then_with(|| left.id.as_bytes().cmp(right.id.as_bytes()))
            });
        }
        let groups = self.state.read().project_groups(project);
        let has_groups = !groups.is_empty();
        let mut siblings: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    TopBlock::Worktree(row.id),
                    row.rank.unwrap_or(row.created_at.as_millis()),
                )
            })
            .chain(
                groups
                    .iter()
                    .map(|group| (TopBlock::Group(group.id), group.order_key())),
            )
            .collect();
        siblings.sort_unstable_by_key(|(block, key)| (*key, block.tiebreak()));
        let ranks = plan_move(
            &siblings,
            TopBlock::Worktree(worktree),
            TopBlock::Worktree(anchor),
            place,
            Timestamp::now().as_millis(),
        )
        .map_err(|error| match error {
            MoveError::SelfAnchor => {
                ServiceError::invalid("a worktree cannot be moved relative to itself")
            }
            MoveError::NotFound => ServiceError::not_found(worktree),
            MoveError::NotSibling => ServiceError::invalid(format!(
                "anchor worktree {anchor} is not in project {project}"
            )),
        })?;
        if ranks.is_empty() {
            return Ok(());
        }

        let mut worktree_ranks = Vec::new();
        let mut group_upserts = Vec::new();
        for (block, rank) in ranks {
            match block {
                TopBlock::Group(id) => {
                    let Some(mut group) = groups.iter().find(|group| group.id == id).cloned()
                    else {
                        return Err(ServiceError::internal(format!(
                            "worktree group {id} disappeared while its order lock was held"
                        )));
                    };
                    group.rank = Some(rank);
                    group_upserts.push(group);
                }
                TopBlock::Worktree(id) => worktree_ranks.push((id, rank)),
            }
        }

        let mut changed: HashMap<_, _> = rows.into_iter().map(|row| (row.id, row)).collect();
        for (id, rank) in &worktree_ranks {
            let Some(row) = changed.get_mut(id) else {
                return Err(ServiceError::internal(format!(
                    "worktree {id} disappeared while its order lock was held"
                )));
            };
            row.rank = Some(*rank);
        }
        let write = if has_groups {
            WriteCmd::ApplyWorktreeGroups {
                upsert: group_upserts.clone(),
                members: Vec::new(),
                worktree_ranks: worktree_ranks.clone(),
                delete: Vec::new(),
            }
        } else {
            WriteCmd::SetWorktreeRanks {
                ranks: worktree_ranks.clone(),
            }
        };
        self.deps.store.write(write).await?;
        let (group_events, events) = {
            let mut state = self.state.write();
            for group in &group_upserts {
                state.upsert_group(group.clone());
            }
            let events = worktree_ranks
                .iter()
                .filter_map(|(id, _)| {
                    state
                        .set_rank(*id, changed.get(id)?.rank?)
                        .or_else(|| changed.get(id).cloned())
                })
                .collect::<Vec<_>>();
            (group_upserts, events)
        };
        for group in group_events {
            self.deps
                .bus
                .publish(EventBody::WorktreeGroupUpserted(group));
        }
        for row in events {
            self.deps.bus.publish(EventBody::WorktreeUpserted(row));
        }
        Ok(())
    }
}
