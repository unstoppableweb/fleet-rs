//! `AppState`'s side of worktree groups: the row menu's group actions, the
//! configure popover, drops onto and out of groups, and the collapsed groups
//! kept in `gui.json`. The index and the rows are the model's
//! (`model/groups.rs`); the views are `views/sidebar.rs` and
//! `views/overlay.rs`.
//!
//! Everything here needs groups to be loaded (the daemon serves
//! `worktree.groups`); without them nothing is offered and nothing is sent.

use fleet_core::group::{GroupColor, GroupPosition, TopBlock};
use fleet_core::order::Place;
use fleet_core::{ProjectId, WorktreeGroupId, WorktreeId};
use gpui::{Context, Pixels, Point};

use super::{AppState, OverlayRequest};
use crate::bridge::Action;
use crate::model::{DropTarget, Model, NodeKey};

/// A "New group" waiting for its group to arrive, so its editor can open.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PendingEditor {
    project: ProjectId,
    /// The label's comparison key ([`fleet_core::group::label_key`]).
    key: String,
    at: Point<Pixels>,
}

impl AppState {
    /// Whether worktree groups are offered: the connected daemon serves them
    /// and they are loaded.
    #[must_use]
    pub fn can_group(&self) -> bool {
        self.model.groups_loaded()
    }

    /// Whether `worktree`'s group actions are offered: groups are loaded and
    /// its project's groups were read (an unread project may have groups this
    /// model does not know, which a new label would silently join).
    #[must_use]
    pub fn can_group_worktree(&self, worktree: WorktreeId) -> bool {
        self.can_group()
            && self
                .model
                .worktree(worktree)
                .is_some_and(|n| !self.model.groups_unread(n.worktree.project_id))
    }

    /// Puts `worktree` in `group` ("Move to"), at the daemon's default place.
    pub fn join_group(
        &mut self,
        worktree: WorktreeId,
        group: WorktreeGroupId,
        cx: &mut Context<'_, Self>,
    ) {
        if self.can_group_worktree(worktree) {
            self.act(
                Action::SetWorktreeGroup {
                    worktree,
                    group: Some(group.to_string()),
                    position: None,
                },
                cx,
            );
        }
    }

    /// Takes `worktree` out of its group ("Remove from group").
    pub fn leave_group(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        if self.can_group_worktree(worktree) {
            self.act(
                Action::SetWorktreeGroup {
                    worktree,
                    group: None,
                    position: None,
                },
                cx,
            );
        }
    }

    /// "New group" / "Add to new group": creates a group named "Group N" (the
    /// lowest N unused in the project) holding `worktree`, then opens its
    /// editor at `at` once the daemon announces it.
    pub fn new_group_for(
        &mut self,
        worktree: WorktreeId,
        at: Point<Pixels>,
        cx: &mut Context<'_, Self>,
    ) {
        if !self.can_group_worktree(worktree) {
            return;
        }
        let Some(project) = self.model.worktree(worktree).map(|n| n.worktree.project_id) else {
            return;
        };
        let label = self.model.next_group_label(project);
        self.pending_group_editor = Some(PendingEditor {
            project,
            key: fleet_core::group::label_key(&label),
            at,
        });
        self.act(
            Action::SetWorktreeGroup {
                worktree,
                group: Some(label),
                position: None,
            },
            cx,
        );
    }

    /// Opens the configure popover of `group` at `at` (a header click, the
    /// row menu's "Edit group…").
    pub fn open_group_editor(
        &mut self,
        group: WorktreeGroupId,
        at: Point<Pixels>,
        cx: &mut Context<'_, Self>,
    ) {
        if self.can_group() && self.model.group(group).is_some() {
            self.overlay = Some(OverlayRequest::GroupEditor { group, at });
            cx.notify();
        }
    }

    /// Collapses or expands `group` (the chevron, "Collapse/Expand group").
    /// The choice is saved in `gui.json`.
    pub fn toggle_group(&mut self, group: WorktreeGroupId, cx: &mut Context<'_, Self>) {
        self.model.toggle(NodeKey::Group(group));
        self.sync_group_prefs(cx);
        cx.notify();
    }

    /// Changes a group from its configure popover; `None` keeps a setting.
    /// A blank label becomes a visible "Group N"; a label equal to the
    /// current one is not sent.
    pub fn update_group(
        &mut self,
        group: WorktreeGroupId,
        label: Option<String>,
        color: Option<GroupColor>,
        retain: Option<bool>,
        cx: &mut Context<'_, Self>,
    ) {
        let Some(current) = self.model.group(group) else {
            return;
        };
        let project = current.project_id;
        let label = label
            .map(|text| {
                let text = text.trim();
                if text.is_empty() {
                    self.model.next_group_label(project)
                } else {
                    text.to_owned()
                }
            })
            .filter(|text| text != current.label.as_str());
        let color = color.filter(|c| *c != current.color);
        let retain = retain.filter(|r| *r != current.retain);
        if label.is_none() && color.is_none() && retain.is_none() {
            return;
        }
        if label.is_some()
            && let Some((g, error)) = &mut self.group_editing
            && *g == group
        {
            *error = None;
        }
        self.act(
            Action::UpdateWorktreeGroup {
                project,
                group,
                label,
                color,
                retain,
            },
            cx,
        );
    }

    /// The configure popover of `group` opened (`Some`) or closed (`None`):
    /// a refused rename shows in it while it is open.
    pub fn set_group_editing(&mut self, group: Option<WorktreeGroupId>) {
        self.group_editing = group.map(|g| (g, None));
    }

    /// Why the last rename of `group` from its open popover was refused.
    #[must_use]
    pub fn group_rename_error(&self, group: WorktreeGroupId) -> Option<&str> {
        match &self.group_editing {
            Some((g, error)) if *g == group => error.as_deref(),
            _ => None,
        }
    }

    /// A rename was refused: under the name field when its popover is open,
    /// else on the project's row. Whether anything shown changed.
    pub(super) fn group_rename_failed(
        &mut self,
        project: ProjectId,
        group: WorktreeGroupId,
        message: String,
    ) -> bool {
        match &mut self.group_editing {
            Some((g, error)) if *g == group => *error = Some(message),
            _ => return self.fail_for_row(NodeKey::Project(project), message, false),
        }
        true
    }

    /// "Ungroup": deletes `group`, leaving its worktrees ungrouped.
    pub fn ungroup(&mut self, group: WorktreeGroupId, cx: &mut Context<'_, Self>) {
        if let Some(project) = self.model.group(group).map(|g| g.project_id) {
            self.act(Action::RemoveWorktreeGroup { project, group }, cx);
        }
    }

    /// Carries out a sidebar drop: `target` from [`Model::drop_target`] or
    /// [`Model::join_target`].
    pub fn request_drop(
        &mut self,
        dragged: NodeKey,
        target: DropTarget,
        cx: &mut Context<'_, Self>,
    ) {
        if !self.can_reorder() {
            return;
        }
        let action = if target.join {
            join_action(&self.model, dragged, target.anchor)
        } else {
            super::move_action(&self.model, dragged, target.anchor, target.place)
        };
        if let Some(action) = action {
            self.act(action, cx);
        }
    }

    /// After a batch of updates: opens the editor of a "New group" that
    /// arrived, and saves the collapsed groups if they changed. Whether
    /// anything shown changed.
    pub(super) fn after_group_updates(&mut self, cx: &mut Context<'_, Self>) -> bool {
        self.sync_group_prefs(cx);
        let Some(pending) = &self.pending_group_editor else {
            return false;
        };
        let Some(group) = self
            .model
            .project_groups(pending.project)
            .find(|g| g.label.key() == pending.key)
            .map(|g| g.id)
        else {
            return false;
        };
        let at = pending.at;
        self.pending_group_editor = None;
        if self.overlay.is_some() {
            return false;
        }
        self.overlay = Some(OverlayRequest::GroupEditor { group, at });
        true
    }

    /// Writes the collapsed groups to `gui.json` when the model says they
    /// changed (a chevron, a reveal, a removed group, a re-list that pruned
    /// one). Only while groups are loaded, so an older daemon never prunes
    /// what a newer one will list again.
    pub fn sync_group_prefs(&mut self, cx: &mut Context<'_, Self>) {
        if !self.model.take_collapsed_changed() || !self.model.groups_loaded() {
            return;
        }
        if self
            .settings
            .prefs
            .set_collapsed_groups(self.model.collapsed_groups())
        {
            self.persist_prefs(cx);
        }
    }
}

/// The request for a worktree dropped into `anchor`'s group: after its last
/// member, or with no position when it has none.
fn join_action(model: &Model, dragged: NodeKey, anchor: NodeKey) -> Option<Action> {
    let (NodeKey::Worktree(worktree), NodeKey::Group(group)) = (dragged, anchor) else {
        return None;
    };
    model.group(group)?;
    let position = model
        .group_members(group)
        .iter()
        .rev()
        .map(|&(_, w)| w)
        .find(|&w| w != worktree)
        .map(|last| GroupPosition {
            anchor: TopBlock::Worktree(last),
            place: Place::After,
        });
    Some(Action::SetWorktreeGroup {
        worktree,
        group: Some(group.to_string()),
        position,
    })
}

/// Whether `worktree` leaving `group` deletes it: a group not kept when
/// empty, with `worktree` its only member.
fn empties(model: &Model, worktree: WorktreeId, group: WorktreeGroupId) -> bool {
    model.group(group).is_some_and(|g| !g.retain)
        && model
            .group_members(group)
            .iter()
            .all(|&(_, w)| w == worktree)
        && model.group_of(worktree) == Some(group)
}

/// The request that moves a worktree or group next to `anchor` in a project
/// that has groups: a group moves among the top-level blocks; a worktree
/// lands next to `anchor` and in `anchor`'s group (none at the top level).
pub(super) fn group_move_action(
    model: &Model,
    moving: NodeKey,
    anchor: NodeKey,
    place: Place,
) -> Option<Action> {
    let block = |key| match key {
        NodeKey::Group(g) => Some(TopBlock::Group(g)),
        NodeKey::Worktree(w) => Some(TopBlock::Worktree(w)),
        _ => None,
    };
    match moving {
        NodeKey::Group(group) => Some(Action::MoveWorktreeGroup {
            group,
            anchor: block(anchor)?,
            place,
        }),
        NodeKey::Worktree(worktree) => {
            let group = match anchor {
                NodeKey::Worktree(a) => model.group_of(a),
                _ => None,
            };
            // Leaving a group it empties, next to that group's header: the
            // daemon deletes the group in the same step, so anchor on the
            // surviving block beside it (none: no position).
            let (anchor, place) = match anchor {
                NodeKey::Group(g) if empties(model, worktree, g) => {
                    match model.reorder_neighbours(anchor) {
                        Some((Some(previous), _)) => (previous, Place::After),
                        Some((None, Some(next))) => (next, Place::Before),
                        _ => {
                            return Some(Action::SetWorktreeGroup {
                                worktree,
                                group: None,
                                position: None,
                            });
                        }
                    }
                }
                _ => (anchor, place),
            };
            Some(Action::SetWorktreeGroup {
                worktree,
                group: group.map(|g| g.to_string()),
                position: Some(GroupPosition {
                    anchor: block(anchor)?,
                    place,
                }),
            })
        }
        _ => None,
    }
}
