//! Session sibling ordering.

use fleet_core::order::{MoveError, Place, plan_move};
use fleet_core::{SessionId, Timestamp};
use fleet_store::{MAX_PAGE_LIMIT, Page, SessionFilter, sessions};

use super::env::Env;
use super::tabs::RowPatch;
use crate::error::{ServiceError, ServiceResult};

impl Env {
    pub(super) async fn move_session(
        self: &std::sync::Arc<Self>,
        session: SessionId,
        anchor: SessionId,
        place: Place,
    ) -> ServiceResult<()> {
        self.check_open()?;
        if session == anchor {
            return Err(ServiceError::invalid(
                "a session cannot be moved relative to itself",
            ));
        }
        let (moving, anchor_row) = self
            .store()
            .read(move |conn| Ok((sessions::get(conn, session)?, sessions::get(conn, anchor)?)))
            .await?;
        let moving = moving.ok_or_else(|| ServiceError::not_found(session))?;
        let anchor_row = anchor_row.ok_or_else(|| {
            ServiceError::invalid(format!("anchor session {anchor} does not exist"))
        })?;
        match (moving.parent, moving.worktree_id) {
            (None, Some(worktree))
                if anchor_row.parent.is_none() && anchor_row.worktree_id == Some(worktree) =>
            {
                let _serial = self.tab_lock(worktree).await;
                let filter = SessionFilter {
                    worktree: Some(worktree),
                    top_level: true,
                    include_hidden: true,
                    ..SessionFilter::default()
                };
                self.move_sibling_rows(session, anchor, filter, place).await
            }
            (Some(parent), _) if anchor_row.parent == Some(parent) => {
                let _serial = self.delegate_lock(parent).await;
                let filter = SessionFilter {
                    parent: Some(parent),
                    include_hidden: true,
                    ..SessionFilter::default()
                };
                self.move_sibling_rows(session, anchor, filter, place).await
            }
            _ => Err(ServiceError::invalid(
                "sessions can move only among top-level tabs in the same worktree or delegates of the same parent; a move never changes a session's worktree or parent",
            )),
        }
    }

    async fn move_sibling_rows(
        self: &std::sync::Arc<Self>,
        session: SessionId,
        anchor: SessionId,
        filter: SessionFilter,
        place: Place,
    ) -> ServiceResult<()> {
        let siblings = self
            .store()
            .read(move |conn| {
                let mut rows = Vec::new();
                let mut after = None;
                loop {
                    let page = sessions::list(
                        conn,
                        &filter,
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
        if !siblings.iter().any(|row| row.id == session) {
            return Err(ServiceError::not_found(session));
        }
        if !siblings.iter().any(|row| row.id == anchor) {
            return Err(ServiceError::invalid(format!(
                "anchor session {anchor} is not a sibling of session {session}"
            )));
        }
        let order: Vec<_> = siblings.iter().map(|row| (row.id, row.tab_order)).collect();
        let ranks = plan_move(&order, session, anchor, place, Timestamp::now().as_millis())
            .map_err(|error| match error {
                MoveError::SelfAnchor => {
                    ServiceError::invalid("a session cannot be moved relative to itself")
                }
                MoveError::NotFound => ServiceError::not_found(session),
                MoveError::NotSibling => ServiceError::invalid(format!(
                    "anchor session {anchor} is not a sibling of session {session}"
                )),
            })?;
        let writes: Vec<_> = ranks
            .into_iter()
            .filter_map(|(id, key)| {
                let old = order.iter().find(|&&(row, _)| row == id)?.1;
                Some((id, old, key))
            })
            .collect();
        write_or_undo(&writes, |id, tab_order| {
            let patch = RowPatch {
                tab_order: Some(tab_order),
                ..RowPatch::default()
            };
            async move { self.edit_row(id, &patch).await.map(|_| ()) }
        })
        .await
    }
}

/// Writes each `(id, old, new)` key in order; when one fails, puts that row
/// and the rows already written back to `old` (best effort, newest first, as
/// `reorder_tabs` does) so a retry starts from the order the user saw, and
/// returns that error.
async fn write_or_undo<F, Fut>(writes: &[(SessionId, i64, i64)], mut write: F) -> ServiceResult<()>
where
    F: FnMut(SessionId, i64) -> Fut,
    Fut: std::future::Future<Output = ServiceResult<()>>,
{
    for (done, &(id, _, new)) in writes.iter().enumerate() {
        if let Err(error) = write(id, new).await {
            // The failed row too: a live actor may hold the new key in
            // memory even though the store refused it.
            for &(id, old, _) in writes[..=done].iter().rev() {
                if let Err(e) = write(id, old).await {
                    tracing::warn!(session = %id, error = %e, "could not undo a partial session move");
                }
            }
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_write_puts_the_written_rows_back() {
        let [a, b, c] = [SessionId::new(), SessionId::new(), SessionId::new()];
        let writes = [(a, 1, 10), (b, 2, 20), (c, 3, 30)];
        let calls = std::sync::Mutex::new(Vec::new());
        let result = write_or_undo(&writes, |id, key| {
            calls.lock().map(|mut v| v.push((id, key))).ok();
            async move {
                if id == c && key == 30 {
                    Err(ServiceError::unavailable("store down"))
                } else {
                    Ok(())
                }
            }
        })
        .await;
        assert!(result.is_err());
        let calls = calls.into_inner().unwrap();
        assert_eq!(calls, [(a, 10), (b, 20), (c, 30), (c, 3), (b, 2), (a, 1)]);
    }

    #[tokio::test]
    async fn all_writes_succeed_without_undo() {
        let [a, b] = [SessionId::new(), SessionId::new()];
        let mut calls = Vec::new();
        write_or_undo(&[(a, 1, 10), (b, 2, 20)], |id, key| {
            calls.push((id, key));
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(calls, [(a, 10), (b, 20)]);
    }
}
