//! One-shot desktop discovery/launch and the existing serialized GUI preference writer.

use fleet_core::WorktreeId;
use gpui::{Bounds, Context, Pixels};

use super::{AppState, OverlayRequest};
use crate::model::NodeKey;
use crate::open_in::LaunchError;

impl AppState {
    /// Refreshes installed apps on a worker. No polling or idle timer.
    pub fn detect_open_apps(&mut self, cx: &mut Context<'_, Self>) {
        if self.open_in.loading {
            return;
        }
        let Some(desktop) = self.open_in.desktop.clone() else {
            return;
        };
        self.open_in.loading = true;
        cx.spawn(async move |this, cx| {
            let targets = cx
                .background_executor()
                .spawn(async move { desktop.detect() })
                .await;
            this.update(cx, |state, cx| {
                state.open_in.targets = targets;
                state.open_in.loading = false;
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Opens the picker and rechecks installation (an app may have disappeared).
    pub fn open_in_menu(
        &mut self,
        worktree: WorktreeId,
        anchor: Bounds<Pixels>,
        cx: &mut Context<'_, Self>,
    ) {
        self.detect_open_apps(cx);
        self.overlay = Some(OverlayRequest::OpenIn { worktree, anchor });
        cx.notify();
    }

    /// Opens an explicit target, or the remembered target. With no valid pick,
    /// shows the menu. Tests install a fake `DesktopApps`; the default is inert.
    pub fn open_worktree_in(
        &mut self,
        worktree: WorktreeId,
        target: Option<&str>,
        anchor: Bounds<Pixels>,
        cx: &mut Context<'_, Self>,
    ) {
        if self.open_in.launching {
            return;
        }
        let selected = target.or(self.settings.prefs.prefs().last_open_app.as_deref());
        let Some(target) = self.open_in.preferred(selected).cloned() else {
            self.open_in_menu(worktree, anchor, cx);
            return;
        };
        let Some(node) = self.model.worktree(worktree) else {
            return;
        };
        let cwd = node.worktree.path.clone();
        let Some(desktop) = self.open_in.desktop.clone() else {
            return;
        };
        self.open_in.launching = true;
        cx.notify();
        cx.spawn(async move |this, cx| {
            let id = target.id;
            let result = cx
                .background_executor()
                .spawn(async move { desktop.launch(&target, &cwd) })
                .await;
            this.update(cx, |state, cx| {
                state.open_in.launching = false;
                match result {
                    Ok(()) => {
                        state.settings.prefs.set_open_app(id.to_owned());
                        state.persist_prefs(cx);
                    }
                    Err(LaunchError::Unavailable) => {
                        state.open_in.targets.retain(|target| target.id != id);
                        if state.model.selection() == Some(NodeKey::Worktree(worktree)) {
                            state.open_in_menu(worktree, anchor, cx);
                        }
                    }
                    Err(error) => {
                        state.fail_for_row(NodeKey::Worktree(worktree), error.to_string(), false);
                    }
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }
}
