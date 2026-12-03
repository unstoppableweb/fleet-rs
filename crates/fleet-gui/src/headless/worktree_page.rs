//! Worktree header, PR subsection and application picker in both appearances.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use fleet_core::model::{DiffStats, LineDelta, WorktreeState, WorktreeStatus};
use fleet_core::pull_request::{ChecksState, PullRequest, PullRequestState};
use fleet_core::{Timestamp, WorktreeLabel};
use gpui::{Bounds, point, px, size};

use super::HeadlessApp;
use crate::bridge::DemoWorld;
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::open_in::{DesktopApps, LaunchError, NativeApps, OpenIn, Target};
use crate::theme::ThemeMode;

/// Real installed icons are fine to read; this launcher can never open an app.
#[derive(Debug)]
struct PreviewApps(Vec<Target>);
impl DesktopApps for PreviewApps {
    fn detect(&self) -> Vec<Target> {
        self.0.clone()
    }
    fn launch(&self, _: &Target, _: &Path) -> Result<(), LaunchError> {
        Ok(())
    }
}

pub(super) fn render(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let targets = Arc::new(PreviewApps(NativeApps.detect()));
    let mut paths = Vec::new();
    for (name, width, has_pr, long) in [
        ("worktree-page", 1360., true, false),
        ("worktree-page-long", 1000., true, true),
        ("worktree-page-no-pr", 1000., false, false),
        ("worktree-base-tracked", 1360., true, false),
        ("worktree-base-missing", 1360., true, false),
        ("worktree-base-long", 1000., false, false),
    ] {
        for (appearance, theme) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
            let mut snapshot = DemoWorld::new(4).snapshot();
            snapshot.projects.truncate(1);
            snapshot.worktrees.truncate(1);
            snapshot.sessions.clear();
            snapshot.projects[0].name = "fleet-rs".into();
            let entry = &mut snapshot.worktrees[0];
            let id = entry.worktree.id;
            entry.worktree.branch = "dev/2026-11-09-worktree-page".into();
            entry.worktree.state = WorktreeState::Ready;
            if name.starts_with("worktree-base-") {
                entry.worktree.base_branch = Some("dev/2026-11-06-chat-tool-uplift".into());
            }
            if name == "worktree-base-long" {
                entry.worktree.base_branch = Some("feature/phase-one-with-a-very-long-stack-base-name-that-needs-the-full-width-of-the-git-facts-section".into());
            }
            entry.worktree.label = WorktreeLabel::fit(if long {
                "Memory: animations leak after a worktree has many running sessions and the owner keeps the page open for a long time"
            } else {
                "Memory: animations leak after opening a worktree"
            });
            entry.status = Some(WorktreeStatus {
                head: Some("95e67f3217df09b7e000ff42b3eb174ed2fe2a15".into()),
                upstream: Some("origin/main".into()),
                branch: Some(entry.worktree.branch.clone()),
                diff: Some(DiffStats {
                    base: if name == "worktree-base-tracked" {
                        "origin/dev/2026-11-06-chat-tool-uplift".into()
                    } else {
                        "origin/main".into()
                    },
                    committed: LineDelta {
                        added: 367,
                        removed: 47,
                        files: 9,
                    },
                    ..DiffStats::default()
                }),
                ..WorktreeStatus::default()
            });
            entry.pull_request = has_pr.then(|| {
                Box::new(PullRequest {
                    number: 47,
                    url: "https://github.com/unstoppableweb/fleet-rs/pull/47".into(),
                    title: "Remember the desktop window position and size".into(),
                    state: PullRequestState::Open,
                    merge_queue: None,
                    checks: Some(ChecksState::Passing),
                    body_preview: String::new(),
                    author: Some("dev".into()),
                    updated_at: Timestamp::now(),
                    base_ref: "main".into(),
                })
            });
            let mut app = HeadlessApp::new(
                size(px(width), px(1160.)),
                theme,
                Model::from_snapshot(snapshot, ExpandDefaults::default()),
            )?;
            app.select_first(|_, key| key == NodeKey::Worktree(id));
            app.with_state(|state, _| {
                state.open_in = OpenIn::new(targets.clone());
                state.open_in.targets = targets.detect();
                if let Some(target) = state.open_in.targets.first() {
                    state.settings.prefs.set_open_app(target.id.into());
                }
            });
            let path = dir.join(format!("{name}-{appearance}.png"));
            app.screenshot(&path)?;
            paths.push(path);
            if name == "worktree-page" {
                app.with_state(|state, cx| {
                    state.open_in_menu(
                        id,
                        Bounds::new(point(px(866.), px(68.)), size(px(100.), px(28.))),
                        cx,
                    );
                });
                let path = dir.join(format!("worktree-open-in-{appearance}.png"));
                app.screenshot(&path)?;
                paths.push(path);
            }
        }
    }
    Ok(paths)
}
