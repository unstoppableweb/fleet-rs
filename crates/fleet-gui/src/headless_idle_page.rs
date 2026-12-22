//! Screenshots of the Idle Agents page (the main panel when a session's
//! `Idle Agents` row is selected): the breakdown and the member list, in dark
//! and light, for a small mixed group and for a group of thousands (the list
//! is virtualized, so it builds only the rows on screen). Rendered headlessly
//! like [`crate::headless`]'s; no window is ever opened.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, ProjectState,
    Session, SessionState, Worktree, WorktreeOrigin, WorktreeState,
};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::WorktreeEntry;
use gpui::{px, size};

use crate::headless::{HeadlessApp, SHOT_SIZE, expect};
use crate::model::{ExpandDefaults, Model, NodeKey, SessionRow, Snapshot, idle_stats};
use crate::theme::ThemeMode;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;
pub(crate) const DAY: i64 = 24 * HOUR;

/// Sessions of one worktree, in creation order.
pub(crate) struct Builder {
    project: Project,
    worktree: Worktree,
    sessions: Vec<Session>,
    now: Timestamp,
}

impl Builder {
    /// Sessions in a fresh project and worktree.
    fn new() -> Self {
        let project = Project {
            rank: None,
            id: ProjectId::new(),
            slug: Slug::generate(),
            name: "fleet".into(),
            source: ProjectSource::Local {
                path: PathBuf::from("/tmp/fleet"),
            },
            mirror_path: PathBuf::from("/tmp/fleet.git"),
            default_branch: "main".into(),
            local_repo: None,
            state: ProjectState::Ready,
            created_at: Timestamp(0),
            reuse: fleet_core::model::WorktreeReuse::default(),
        };
        let worktree = Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: WorktreeId::new(),
            project_id: project.id,
            slug: Slug::generate(),
            branch: "feat/idle-agents".into(),
            base_ref: "main".into(),
            path: PathBuf::from("/tmp/wt"),
            state: WorktreeState::Ready,
            created_at: Timestamp(0),
            origin: WorktreeOrigin::Owned,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        };
        Self::at(project, worktree)
    }

    /// Sessions in an existing project and worktree.
    pub(crate) fn at(project: Project, worktree: Worktree) -> Self {
        Self {
            project,
            worktree,
            sessions: Vec::new(),
            now: Timestamp::now(),
        }
    }

    /// Adds a session last active `ago_ms` before now.
    pub(crate) fn add(
        &mut self,
        parent: Option<SessionId>,
        title: &str,
        harness: (HarnessKind, Option<&str>),
        model: Option<&str>,
        state: SessionState,
        ago_ms: i64,
    ) -> SessionId {
        let id = SessionId::new();
        let parent_row = parent.and_then(|p| self.sessions.iter().find(|s| s.id == p));
        let (root, depth) = parent_row.map_or((id, 0), |p| (p.root, p.depth + 1));
        let at = Timestamp(self.now.as_millis() - ago_ms);
        self.sessions.push(Session {
            pinned: false,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            native_sign_in: None,
            disable_native_subagents: None,
            id,
            parent,
            root,
            depth,
            project_id: Some(self.project.id),
            worktree_id: Some(self.worktree.id),
            cwd: PathBuf::from("/tmp/wt"),
            harness: HarnessRef {
                kind: harness.0,
                agent: harness.1.map(Into::into),
            },
            model: model.map(Into::into),
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: title.into(),
            state,
            native: NativeRef::default(),
            created_at: at,
            last_active_at: at,
            tab_order: 0,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        });
        id
    }

    /// The sessions added, in creation order.
    pub(crate) fn into_sessions(self) -> Vec<Session> {
        self.sessions
    }

    fn model(self) -> Model {
        Model::from_snapshot(
            Snapshot {
                projects: vec![self.project],
                worktrees: vec![WorktreeEntry {
                    worktree: self.worktree,
                    status: None,
                    pull_request: None,
                    diff_provenance: None,
                }],
                sessions: self.sessions.into_iter().map(SessionRow::from).collect(),
            },
            ExpandDefaults::default(),
        )
    }
}

pub(crate) fn running() -> SessionState {
    SessionState::Running {
        turn: TurnId::new(),
    }
}

/// A running session with one working delegate and a mixed idle group: every
/// state, three harnesses, several models, and two levels nested below one
/// member. Returns the model and the session the group is under.
fn mixed_group() -> (Model, SessionId) {
    use HarnessKind::{Acp, Claude, Codex, Fake};
    let mut b = Builder::new();
    let root = b.add(
        None,
        "Refactor the auth module",
        (Claude, None),
        Some("opus"),
        running(),
        0,
    );
    let r = Some(root);
    b.add(
        r,
        "Map the call sites",
        (Claude, None),
        Some("sonnet"),
        running(),
        0,
    );
    let review = b.add(
        r,
        "Review the diff",
        (Claude, None),
        Some("opus"),
        SessionState::Idle,
        4 * MINUTE + 10_000,
    );
    let check = b.add(
        Some(review),
        "Check token expiry paths",
        (Codex, None),
        Some("gpt-5-codex"),
        SessionState::Parked,
        2 * HOUR + MINUTE,
    );
    b.add(
        Some(check),
        "Scan the refresh flow",
        (Codex, None),
        Some("gpt-5-codex"),
        SessionState::Stopped,
        3 * DAY + HOUR,
    );
    b.add(
        r,
        "Survey session stores",
        (Acp, Some("gemini")),
        None,
        SessionState::Idle,
        12 * MINUTE,
    );
    b.add(
        r,
        "Fix the flaky retry",
        (Claude, None),
        Some("sonnet"),
        SessionState::Stopped,
        HOUR + 5 * MINUTE,
    );
    b.add(
        r,
        "Bump the lockfile",
        (Claude, None),
        Some("sonnet"),
        SessionState::Failed {
            reason: "harness exited unexpectedly".into(),
        },
        5 * HOUR,
    );
    b.add(
        r,
        "Draft the release notes",
        (Codex, None),
        Some("gpt-5-codex"),
        SessionState::Parked,
        DAY + HOUR,
    );
    b.add(
        r,
        "Scripted fixture run",
        (Fake, None),
        None,
        SessionState::Parked,
        2 * DAY,
    );
    (b.model(), root)
}

/// A group of `n` idle delegates under one running session.
fn large_group(n: usize) -> (Model, SessionId) {
    let mut b = Builder::new();
    let root = b.add(
        None,
        "Sweep the flaky tests",
        (HarnessKind::Codex, None),
        Some("gpt-5-codex"),
        running(),
        0,
    );
    for i in 0..n {
        let state = match i % 3 {
            0 => SessionState::Idle,
            1 => SessionState::Parked,
            _ => SessionState::Stopped,
        };
        let ago = i64::try_from(i).unwrap_or(0) * HOUR + HOUR;
        b.add(
            Some(root),
            &format!("Retry shard {i}"),
            (HarnessKind::Codex, None),
            Some("gpt-5-codex"),
            state,
            ago,
        );
    }
    (b.model(), root)
}

fn shots(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    for theme in ["dark", "light"] {
        let path = dir.join(format!("idle-page-{name}-{theme}.png"));
        app.screenshot(&path)?;
        out.push(path);
        app.toggle_theme();
    }
    Ok(())
}

/// Selects `parent`'s "Idle Agents" row, as a sidebar click does.
fn select_group(app: &mut HeadlessApp, parent: SessionId) {
    app.with_state(|s, cx| {
        s.model.select_key(NodeKey::IdleGroup(parent));
        s.reveal = true;
        cx.notify();
    });
}

/// Renders the Idle Agents page shots into `dir`; returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, a shot cannot be
/// written, or the page's breakdown is not the group's.
pub fn render_idle_page_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut out = Vec::new();
    let shot = size(px(SHOT_SIZE.0), px(SHOT_SIZE.1));

    let (model, root) = mixed_group();
    let stats = idle_stats(&model, root);
    expect(
        (stats.members, stats.nested, stats.failed) == (6, 2, 1),
        "six members, two nested below the review, one failed",
    )?;
    let mut app = HeadlessApp::new(shot, ThemeMode::Dark, model)?;
    select_group(&mut app, root);
    shots(&mut app, dir, "mixed", &mut out)?;

    let (model, root) = large_group(5_000);
    let mut app = HeadlessApp::new(shot, ThemeMode::Dark, model)?;
    select_group(&mut app, root);
    shots(&mut app, dir, "large", &mut out)?;
    Ok(out)
}
