//! The sidebar's row marks and their rich tooltips, headlessly: a dirty
//! worktree (with ahead, behind, background work, live sessions and one that
//! needs you), an attached worktree with a merge conflict, a worktree stopped
//! mid-rebase on conflicts, a closed session tree with delegates and
//! background work below, and a closed project with its roll-ups.
//!
//! Each row is swept from its right edge with dispatched pointer moves,
//! resting at every step until GPUI's tooltip delay passes; the tooltip GPUI
//! built there ([`ShownTooltip`]) says which mark the pointer is on. The run
//! fails when a mark has no tooltip, says the wrong thing, its hit target is
//! narrower than its glyph and gaps, or two targets overlap. Then each tooltip
//! is shown and captured (the dirty and conflict ones in dark and light, the
//! rest in dark), and every mark is clicked: the click must select its row
//! and open or close nothing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, ProjectState,
    Session, SessionState, Worktree, WorktreeOrigin, WorktreeState, WorktreeStatus,
};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::WorktreeEntry;
use gpui::{InputEvent as _, Modifiers, MouseMoveEvent, point, px, size};

use super::{HeadlessApp, expect};
use crate::model::{ExpandDefaults, Model, NodeKey, SessionRow, Snapshot};
use crate::theme::ThemeMode;
use crate::ui::{ROW_HEIGHT, ShownTooltip, Tooltip};

/// Window of the shots: the sidebar is the subject.
const SIZE: (f32, f32) = (1100.0, 620.0);
/// The sidebar's default width (`DEFAULT_SIDEBAR_WIDTH`).
const SIDEBAR_WIDTH: f32 = 380.0;
/// Where the sweep of a row stops: left of every right-hand mark.
const SWEEP_LEFT: f32 = 200.0;
/// Sweep step.
const SWEEP_STEP: f32 = 2.0;
/// A pointer position on the detail page, away from every row.
const AWAY: (f32, f32) = (760.0, 320.0);
/// Longer than GPUI's tooltip delay (500 ms).
const TOOLTIP_WAIT: Duration = Duration::from_millis(700);
/// Narrowest hit target a 12px mark may have: its glyph and 3px either side,
/// less one sweep step of measuring error.
const MIN_HIT_WIDTH: f32 = 16.0;

struct Fleet {
    model: Model,
    /// Dirty, ahead and behind, closed with sessions working in it.
    dirty: WorktreeId,
    /// Attached, with a merge conflict.
    conflict: WorktreeId,
    /// Mid-rebase, stopped on two conflicted files.
    rebase: WorktreeId,
    /// A closed tree: three delegates, background work in one.
    tree: SessionId,
    /// A closed project: background work and a session that needs you.
    closed: ProjectId,
}

fn project(name: &str) -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: name.into(),
        source: ProjectSource::Local {
            path: PathBuf::from(format!("/work/{name}")),
        },
        mirror_path: PathBuf::from(format!("/fleet/repos/{name}.git")),
        default_branch: "main".into(),
        local_repo: Some(PathBuf::from(format!("/work/{name}"))),
        state: ProjectState::Ready,
        created_at: Timestamp(0),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

fn worktree(project: ProjectId, branch: &str, origin: WorktreeOrigin) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: project,
        slug: Slug::generate(),
        branch: branch.into(),
        base_ref: "main".into(),
        path: PathBuf::from(format!("/work/fleet/{}", branch.replace('/', "-"))),
        state: WorktreeState::Ready,
        created_at: Timestamp(1_760_000_000_000),
        origin,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn tracking(branch: &str) -> WorktreeStatus {
    WorktreeStatus {
        branch: Some(branch.into()),
        head: Some("3f9c2ab41d7e".into()),
        upstream: Some(format!("origin/{branch}").into()),
        ..WorktreeStatus::default()
    }
}

fn session(
    worktree: &Worktree,
    parent: Option<&Session>,
    title: &str,
    state: SessionState,
    background: Vec<BackgroundTask>,
) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        background,
        id,
        parent: parent.map(|p| p.id),
        root: parent.map_or(id, |p| p.root),
        depth: parent.map_or(0, |p| p.depth + 1),
        project_id: Some(worktree.project_id),
        worktree_id: Some(worktree.id),
        cwd: worktree.path.clone(),
        harness: HarnessRef::new(HarnessKind::Claude),
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: title.into(),
        state,
        native: NativeRef::default(),
        created_at: Timestamp(0),
        last_active_at: Timestamp(0),
        tab_order: 0,
        hidden: false,
        last_turn: None,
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
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn running() -> SessionState {
    SessionState::Running {
        turn: TurnId::new(),
    }
}

fn needs_you() -> SessionState {
    SessionState::AwaitingApproval {
        turn: TurnId::new(),
    }
}

fn shell(id: &str) -> Vec<BackgroundTask> {
    vec![BackgroundTask::new(
        id,
        BackgroundKind::Shell,
        "npm run dev",
    )]
}

fn fleet() -> Fleet {
    let fleet = project("fleet");
    let dirty = worktree(fleet.id, "feat/onboarding", WorktreeOrigin::Owned);
    let conflict = worktree(fleet.id, "hotfix/cache-ttl", WorktreeOrigin::Attached);
    let rebase = worktree(fleet.id, "fleet/oak-phyd", WorktreeOrigin::Owned);
    let trees = worktree(fleet.id, "feat/sidebar-gutters", WorktreeOrigin::Owned);
    let api = project("api");
    let api_main = worktree(api.id, "feat/rate-limits", WorktreeOrigin::Owned);

    // A stopped parent's glyph leaves its delegates' work to the roll-up clock.
    let root = session(
        &trees,
        None,
        "Refactor the auth module",
        SessionState::Stopped,
        Vec::new(),
    );
    let sessions = vec![
        session(
            &dirty,
            None,
            "Implement the new steps",
            running(),
            Vec::new(),
        ),
        session(&dirty, None, "Check the copy", needs_you(), Vec::new()),
        session(
            &dirty,
            None,
            "Serve the preview",
            SessionState::Idle,
            shell("d1"),
        ),
        session(
            &trees,
            Some(&root),
            "Map the call sites",
            running(),
            Vec::new(),
        ),
        session(
            &trees,
            Some(&root),
            "Run the tests",
            SessionState::Idle,
            shell("t1"),
        ),
        session(
            &trees,
            Some(&root),
            "Review the diff",
            SessionState::Idle,
            Vec::new(),
        ),
        root,
        session(&api_main, None, "Tune the limits", needs_you(), Vec::new()),
        session(
            &api_main,
            None,
            "Load test",
            SessionState::Idle,
            shell("a1"),
        ),
        session(
            &api_main,
            None,
            "Old run",
            SessionState::Stopped,
            Vec::new(),
        ),
    ];
    let tree = sessions[6].id;
    let ids = (dirty.id, conflict.id, rebase.id, trees.id, api.id);
    let entries = vec![
        WorktreeEntry {
            worktree: dirty,
            status: Some(WorktreeStatus {
                ahead: 2,
                behind: 1,
                staged: 2,
                unstaged: 3,
                untracked: 1,
                ..tracking("feat/onboarding")
            }),
            pull_request: None,
            diff_provenance: None,
        },
        WorktreeEntry {
            worktree: conflict,
            status: Some(WorktreeStatus {
                staged: 2,
                conflicted: 1,
                ..tracking("hotfix/cache-ttl")
            }),
            pull_request: None,
            diff_provenance: None,
        },
        WorktreeEntry {
            worktree: rebase,
            status: Some(WorktreeStatus {
                branch: None,
                upstream: None,
                rebasing: Some("permission-mode-switching".into()),
                unstaged: 1,
                conflicted: 2,
                ..tracking("permission-mode-switching")
            }),
            pull_request: None,
            diff_provenance: None,
        },
        WorktreeEntry {
            worktree: trees,
            status: Some(tracking("feat/sidebar-gutters")),
            pull_request: None,
            diff_provenance: None,
        },
        WorktreeEntry {
            worktree: api_main,
            status: Some(tracking("feat/rate-limits")),
            pull_request: None,
            diff_provenance: None,
        },
    ];
    let model = Model::from_snapshot(
        Snapshot {
            projects: vec![fleet, api],
            worktrees: entries,
            sessions: sessions.into_iter().map(SessionRow::from).collect(),
        },
        ExpandDefaults::default(),
    );
    Fleet {
        model,
        dirty: ids.0,
        conflict: ids.1,
        rebase: ids.2,
        tree,
        closed: ids.4,
    }
}

/// The tooltips one row shows, by title: the leftmost and rightmost pointer x
/// that showed each, and what it said.
type Swept = BTreeMap<String, (f32, f32, Tooltip)>;

impl HeadlessApp {
    fn point_at(&mut self, x: f32, y: f32) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseMoveEvent {
                        position: point(px(x), px(y)),
                        pressed_button: None,
                        modifiers: Modifiers::default(),
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.draw();
    }

    /// The rich tooltip resting the pointer at (`x`, `y`) builds, if any.
    pub(crate) fn rich_tip_at(&mut self, x: f32, y: f32) -> Option<Tooltip> {
        self.point_at(AWAY.0, AWAY.1);
        self.cx.update(|cx| cx.set_global(ShownTooltip(None)));
        self.point_at(x, y);
        self.advance(TOOLTIP_WAIT);
        self.cx
            .update(|cx| cx.try_global::<ShownTooltip>().and_then(|s| s.0.clone()))
            .filter(|tip| tip.title().is_some())
    }

    /// The vertical centre of `key`'s row.
    pub(crate) fn mark_row_y(&mut self, key: NodeKey) -> Result<f32> {
        let index = self
            .with_state(|state, _| state.model.rows().iter().position(|row| row.key == key))
            .ok_or_else(|| anyhow!("sidebar row {key:?} is not visible"))?;
        #[expect(
            clippy::cast_precision_loss,
            reason = "the fixture has fewer than 20 rows"
        )]
        Ok(crate::views::SIDEBAR_LIST_TOP + (index as f32 + 0.5) * ROW_HEIGHT)
    }

    /// Sweeps `key`'s row from the sidebar's right edge leftwards.
    fn sweep(&mut self, key: NodeKey) -> Result<Swept> {
        let y = self.mark_row_y(key)?;
        let mut found = Swept::new();
        let mut x = SIDEBAR_WIDTH - SWEEP_STEP;
        while x >= SWEEP_LEFT {
            if let Some(tip) = self.rich_tip_at(x, y) {
                let title = tip.title().map(ToString::to_string).unwrap_or_default();
                found
                    .entry(title)
                    .and_modify(|(left, right, _)| {
                        *left = left.min(x);
                        *right = right.max(x);
                    })
                    .or_insert((x, x, tip));
            }
            x -= SWEEP_STEP;
        }
        self.point_at(AWAY.0, AWAY.1);
        Ok(found)
    }
}

/// Checks that `swept` holds exactly `titles` and that `title`'s body
/// contains each of `says`.
fn check_titles(swept: &Swept, titles: &[&str], row: &str) -> Result<()> {
    let got: Vec<&str> = swept.keys().map(String::as_str).collect();
    let mut want = titles.to_vec();
    want.sort_unstable();
    expect(
        got == want,
        &format!("{row}: rich tooltips {got:?}, wanted {want:?}"),
    )
}

fn check_says(swept: &Swept, title: &str, says: &[&str]) -> Result<()> {
    let (_, _, tip) = swept
        .get(title)
        .ok_or_else(|| anyhow!("no {title:?} tooltip"))?;
    let body = tip.body().to_string();
    for part in says {
        expect(
            body.contains(part),
            &format!("{title:?} says {body:?}, which lacks {part:?}"),
        )?;
    }
    Ok(())
}

/// Checks every mark's hit target on a row: each at least
/// [`MIN_HIT_WIDTH`] wide, and no two overlapping. The pointer shows one
/// tooltip at a time, so two targets that overlap show up as interleaved
/// extents (one mark's range reaching into or past its neighbour's).
fn check_targets(swept: &Swept, row: &str) -> Result<()> {
    let mut extents: Vec<(f32, f32, &str)> = swept
        .iter()
        .map(|(title, (left, right, _))| (*left, *right, title.as_str()))
        .collect();
    for (left, right, title) in &extents {
        let width = right - left + SWEEP_STEP;
        expect(
            width >= MIN_HIT_WIDTH,
            &format!("{row}: {title:?} answers over {width}px, under {MIN_HIT_WIDTH}px"),
        )?;
    }
    extents.sort_by(|a, b| a.0.total_cmp(&b.0));
    for pair in extents.windows(2) {
        let ((_, right, a), (left, _, b)) = (pair[0], pair[1]);
        expect(
            right < left,
            &format!("{row}: {a:?} (to {right}px) overlaps {b:?} (from {left}px)"),
        )?;
    }
    Ok(())
}

/// Clicks the middle of every mark on `key`'s row, starting each time from
/// another row selected: the click must select the row and change nothing
/// else (no row opens or closes).
fn check_clicks_select(app: &mut HeadlessApp, swept: &Swept, key: NodeKey) -> Result<()> {
    let y = app.mark_row_y(key)?;
    for (title, (left, right, _)) in swept {
        app.select_first(|_, k| matches!(k, NodeKey::Project(_)));
        let open_before = app.with_state(|s, _| s.model.is_expanded(key));
        let rows_before = app.rows();
        app.click_at((left + right) / 2., y);
        let selected = app.with_state(|s, _| s.model.selection());
        expect(
            selected == Some(key),
            &format!("clicking {title:?} selected {selected:?}, not its row {key:?}"),
        )?;
        let open_after = app.with_state(|s, _| s.model.is_expanded(key));
        expect(
            open_after == open_before && app.rows() == rows_before,
            &format!("clicking {title:?} opened or closed a row"),
        )?;
    }
    Ok(())
}

/// Rests the pointer in the middle of `title`'s target on `key`'s row and
/// writes `sidebar-tip-{name}-{theme}.png`.
fn shot(
    app: &mut HeadlessApp,
    swept: &Swept,
    key: NodeKey,
    title: &str,
    name: &str,
    dir: &Path,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    let (left, right, _) = swept
        .get(title)
        .ok_or_else(|| anyhow!("no {title:?} tooltip"))?;
    let y = app.mark_row_y(key)?;
    let shown = app.rich_tip_at((left + right) / 2., y);
    expect(
        shown.as_ref().and_then(Tooltip::title).map(AsRef::as_ref) == Some(title),
        &format!("the middle of {title:?}'s target shows it"),
    )?;
    let theme = if app.is_light() { "light" } else { "dark" };
    let path = dir.join(format!("sidebar-tip-{name}-{theme}.png"));
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// The row-mark tooltip shots: `sidebar-tip-{changes,conflict}-{dark,light}`
/// and `sidebar-tip-{rebase,ahead,behind,attached,background,live,attention,
/// delegates,background-below,project-totals,project-background,
/// project-attention}-dark`. Checks every mark's tooltip, its words and its
/// hit target on the way. Returns the files written.
///
/// # Errors
///
/// When a shot cannot be written or a check fails.
pub fn render_mark_tip_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let fleet = fleet();
    let (dirty, conflict, rebase, tree, closed) = (
        NodeKey::Worktree(fleet.dirty),
        NodeKey::Worktree(fleet.conflict),
        NodeKey::Worktree(fleet.rebase),
        NodeKey::Session(fleet.tree),
        NodeKey::Project(fleet.closed),
    );
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, fleet.model)?;
    // Closed rows show their roll-ups: the dirty worktree, the session tree
    // and the second project.
    app.with_state(|s, cx| {
        for key in [dirty, tree, closed] {
            s.model.set_expanded(key, false);
        }
        cx.notify();
    });
    // Nothing selected that a tooltip could cover.
    app.select_first(|_, key| matches!(key, NodeKey::Project(_)));
    let mut out = Vec::new();
    // Every mark at rest, no tooltip.
    let rows = dir.join("sidebar-tip-rows-dark.png");
    app.screenshot(&rows)?;
    out.push(rows);

    let on_dirty = app.sweep(dirty)?;
    check_titles(
        &on_dirty,
        &[
            "Uncommitted changes",
            "Ahead of upstream",
            "Behind upstream",
            "Background work",
            "Live sessions",
            "Needs you",
        ],
        "the dirty worktree",
    )?;
    check_says(
        &on_dirty,
        "Uncommitted changes",
        &[
            "2 staged \u{b7} 3 unstaged \u{b7} 1 untracked\n",
            "differ from its last commit",
        ],
    )?;
    check_says(
        &on_dirty,
        "Ahead of upstream",
        &["2 commits not yet on origin/feat/onboarding"],
    )?;
    check_says(
        &on_dirty,
        "Behind upstream",
        &["missing 1 commit from origin/feat/onboarding"],
    )?;
    check_says(
        &on_dirty,
        "Background work",
        &["1 session in this worktree has"],
    )?;
    check_says(
        &on_dirty,
        "Live sessions",
        &["3 sessions in this worktree hold"],
    )?;
    check_says(
        &on_dirty,
        "Needs you",
        &["1 session in this worktree is waiting for you"],
    )?;
    check_targets(&on_dirty, "the dirty worktree")?;

    let on_conflict = app.sweep(conflict)?;
    check_titles(
        &on_conflict,
        &["Attached worktree", "Uncommitted changes"],
        "the attached worktree",
    )?;
    check_says(
        &on_conflict,
        "Uncommitted changes",
        &[
            "2 staged \u{b7} 1 conflicted\n",
            "1 file has merge conflicts to resolve before it can be committed.",
        ],
    )?;
    check_says(
        &on_conflict,
        "Attached worktree",
        &["Fleet never deletes it"],
    )?;
    check_targets(&on_conflict, "the attached worktree")?;

    let on_rebase = app.sweep(rebase)?;
    check_titles(
        &on_rebase,
        &["Uncommitted changes"],
        "the worktree mid-rebase",
    )?;
    check_says(
        &on_rebase,
        "Uncommitted changes",
        &["A rebase stopped on 2 conflicted files: resolve them"],
    )?;
    check_targets(&on_rebase, "the worktree mid-rebase")?;

    let on_tree = app.sweep(tree)?;
    check_titles(
        &on_tree,
        &["Background work", "Delegates"],
        "the closed session tree",
    )?;
    check_says(&on_tree, "Delegates", &["handed work to 3 other sessions"])?;
    check_says(
        &on_tree,
        "Background work",
        &["A delegate under this session"],
    )?;
    check_targets(&on_tree, "the closed session tree")?;

    let on_closed = app.sweep(closed)?;
    check_titles(
        &on_closed,
        &[
            "Background work",
            "Needs you",
            "Worktrees and live sessions",
        ],
        "the closed project",
    )?;
    check_says(
        &on_closed,
        "Worktrees and live sessions",
        &["1 worktree in fleet. 2 of its sessions hold"],
    )?;
    check_says(&on_closed, "Background work", &["in this project has"])?;
    check_says(
        &on_closed,
        "Needs you",
        &["in this project is waiting for you"],
    )?;
    check_targets(&on_closed, "the closed project")?;

    let shots = |app: &mut HeadlessApp, out: &mut Vec<PathBuf>| -> Result<()> {
        shot(
            app,
            &on_dirty,
            dirty,
            "Uncommitted changes",
            "changes",
            dir,
            out,
        )?;
        shot(
            app,
            &on_conflict,
            conflict,
            "Uncommitted changes",
            "conflict",
            dir,
            out,
        )
    };
    shots(&mut app, &mut out)?;
    for (swept, key, title, name) in [
        (&on_rebase, rebase, "Uncommitted changes", "rebase"),
        (&on_dirty, dirty, "Ahead of upstream", "ahead"),
        (&on_dirty, dirty, "Behind upstream", "behind"),
        (&on_dirty, dirty, "Background work", "background"),
        (&on_dirty, dirty, "Live sessions", "live"),
        (&on_dirty, dirty, "Needs you", "attention"),
        (&on_conflict, conflict, "Attached worktree", "attached"),
        (&on_tree, tree, "Delegates", "delegates"),
        (&on_tree, tree, "Background work", "background-below"),
        (
            &on_closed,
            closed,
            "Worktrees and live sessions",
            "project-totals",
        ),
        (&on_closed, closed, "Background work", "project-background"),
        (&on_closed, closed, "Needs you", "project-attention"),
    ] {
        shot(&mut app, swept, key, title, name, dir, &mut out)?;
    }
    app.toggle_theme();
    shots(&mut app, &mut out)?;

    // A mark is part of its row: clicking one selects the row, as before.
    for (swept, key) in [
        (&on_dirty, dirty),
        (&on_conflict, conflict),
        (&on_rebase, rebase),
        (&on_tree, tree),
        (&on_closed, closed),
    ] {
        check_clicks_select(&mut app, swept, key)?;
    }
    Ok(out)
}
