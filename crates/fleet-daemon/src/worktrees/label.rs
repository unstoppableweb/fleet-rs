//! A worktree's display label and pin (`update_worktree`).
//!
//! Both are fleet metadata: they live in fleet's row and nowhere else, so
//! setting them never touches git or the checkout and works for attached
//! worktrees exactly as for owned ones.

use std::sync::Arc;

use fleet_core::model::WorktreeState;
use fleet_core::{Change, WorktreeId, WorktreeLabel};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::WorktreeEntry;
use fleet_store::WriteCmd;

use super::Inner;
use crate::error::{ServiceError, ServiceResult};

/// What a request asks of the label, once its text is judged.
enum Wanted {
    Keep,
    Clear,
    Set(WorktreeLabel),
}

impl Wanted {
    /// Judges the text of a request: trimmed, empty means clear.
    fn parse(change: Change<String>) -> ServiceResult<Self> {
        Ok(match change {
            Change::Keep => Self::Keep,
            Change::Reset => Self::Clear,
            Change::Set(text) => match WorktreeLabel::parse(&text) {
                Ok(Some(label)) => Self::Set(label),
                Ok(None) => Self::Clear,
                Err(e) => return Err(ServiceError::invalid(e.to_string())),
            },
        })
    }
}

impl Inner {
    /// Sets or clears the label and/or the pin of `id`; answers the row as it
    /// is afterwards.
    ///
    /// Serialised per worktree, so two edits cannot reach the store in one
    /// order and the index in the other. The store is written first, then the
    /// index, then the event, as everywhere else in this service. An edit that
    /// changes nothing writes nothing and announces nothing.
    pub(super) async fn update(
        self: &Arc<Self>,
        id: WorktreeId,
        label: Change<String>,
        pinned: Option<bool>,
    ) -> ServiceResult<WorktreeEntry> {
        self.ready().await?;
        let wanted = Wanted::parse(label)?;
        let _one_edit_at_a_time = self.locks.lock(format!("label:{id}")).await;

        let project = {
            let st = self.state.read();
            let entry = st.get(id).ok_or_else(|| ServiceError::not_found(id))?;
            entry.row.project_id
        };
        let _order = self.order_lock(project).await;
        let current = {
            let st = self.state.read();
            let entry = st.get(id).ok_or_else(|| ServiceError::not_found(id))?;
            // A row being created is rewritten whole when the checkout is
            // done, and one being removed is going away: neither is the
            // place to keep a name.
            if entry.busy
                || matches!(
                    entry.row.state,
                    WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
                )
            {
                let verb = if matches!(wanted, Wanted::Keep) && pinned.is_some() {
                    "pin"
                } else {
                    "label"
                };
                return Err(ServiceError::conflict(format!(
                    "worktree {} is being created or removed; {verb} it when that is done",
                    entry.row.slug
                )));
            }
            (entry.row.label.clone(), entry.row.pinned)
        };
        let (current, current_pinned) = current;
        let next = match wanted {
            Wanted::Keep => current.clone(),
            Wanted::Clear => None,
            Wanted::Set(label) => Some(label),
        };
        let next_pinned = pinned.unwrap_or(current_pinned);
        let mut writes = Vec::new();
        if next != current {
            writes.push(WriteCmd::SetWorktreeLabel {
                id,
                label: next.clone(),
            });
        }
        if next_pinned != current_pinned {
            writes.push(WriteCmd::SetWorktreePinned {
                id,
                pinned: next_pinned,
            });
        }
        if !writes.is_empty() {
            let wanted = u64::try_from(writes.len()).unwrap_or(u64::MAX);
            // One transaction: the store never keeps half an edit that the
            // index does not show.
            let written = self.deps.store.write(WriteCmd::Batch(writes)).await?;
            // The store no longer holds the row (its project was removed with
            // it): nothing to edit, so the index stays and nothing is said.
            if written.rows < wanted {
                return Err(ServiceError::not_found(id));
            }
        }
        let mut st = self.state.write();
        let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
        let changed = entry.row.label != next || entry.row.pinned != next_pinned;
        entry.row.label = next;
        entry.row.pinned = next_pinned;
        let answer = WorktreeEntry {
            worktree: entry.row.clone(),
            status: entry.status.clone(),
            pull_request: self.deps.github.pull_request(id),
            diff_provenance: None,
        };
        drop(st);
        if changed {
            self.deps
                .bus
                .publish(EventBody::WorktreeUpserted(answer.worktree.clone()));
        }
        Ok(answer)
    }
}
