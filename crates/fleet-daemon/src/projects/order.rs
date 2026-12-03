//! Project sibling ordering.

use std::collections::HashMap;

use fleet_core::order::{MoveError, Place, plan_move};
use fleet_core::{ProjectId, Timestamp};
use fleet_protocol::event::EventBody;
use fleet_store::{MAX_PAGE_LIMIT, Page, WriteCmd, projects};

use super::ProjectService;
use crate::error::{ServiceError, ServiceResult};

impl ProjectService {
    /// Moves a project beside another project in the persisted user order.
    pub(crate) async fn move_project(
        &self,
        project: ProjectId,
        anchor: ProjectId,
        place: Place,
    ) -> ServiceResult<()> {
        self.inner.move_project(project, anchor, place).await
    }
}

impl super::Inner {
    async fn move_project(
        &self,
        project: ProjectId,
        anchor: ProjectId,
        place: Place,
    ) -> ServiceResult<()> {
        let _serial = self.locks.lock(super::PROJECT_ORDER_LOCK.to_owned()).await;
        let rows = self
            .deps
            .store
            .read(|conn| {
                let mut rows = Vec::new();
                let mut after = None;
                loop {
                    let page = projects::list(
                        conn,
                        &Page {
                            after: after.take(),
                            limit: MAX_PAGE_LIMIT,
                        },
                    )?;
                    rows.extend(page.rows);
                    match page.next {
                        Some(cursor) => after = Some(cursor),
                        None => return Ok(rows),
                    }
                }
            })
            .await?;

        if !rows.iter().any(|row| row.id == project) {
            return Err(ServiceError::not_found(project));
        }
        if !rows.iter().any(|row| row.id == anchor) {
            return Err(ServiceError::invalid(format!(
                "anchor project {anchor} does not exist"
            )));
        }
        let siblings: Vec<_> = rows
            .iter()
            .map(|row| (row.id, row.rank.unwrap_or(row.created_at.as_millis())))
            .collect();
        let ranks = plan_move(
            &siblings,
            project,
            anchor,
            place,
            Timestamp::now().as_millis(),
        )
        .map_err(|error| match error {
            MoveError::SelfAnchor => {
                ServiceError::invalid("a project cannot be moved relative to itself")
            }
            MoveError::NotFound => ServiceError::not_found(project),
            MoveError::NotSibling => ServiceError::invalid(format!(
                "anchor project {anchor} is not in the project order"
            )),
        })?;
        if ranks.is_empty() {
            return Ok(());
        }

        let mut changed: HashMap<_, _> = rows.into_iter().map(|row| (row.id, row)).collect();
        for (id, rank) in &ranks {
            let Some(row) = changed.get_mut(id) else {
                return Err(ServiceError::internal(format!(
                    "project {id} disappeared while its order lock was held"
                )));
            };
            row.rank = Some(*rank);
        }
        let events: Vec<_> = ranks
            .iter()
            .filter_map(|(id, _)| changed.get(id).cloned())
            .collect();
        self.deps
            .store
            .write(WriteCmd::SetProjectRanks { ranks })
            .await?;
        for row in events {
            self.deps.bus.publish(EventBody::ProjectUpserted(row));
        }
        Ok(())
    }
}
