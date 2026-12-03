//! Worktree creation origins, side-worktree grouping and origin tooltips.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, anyhow};
use compact_str::CompactString;
use fleet_core::model::{
    CreatedVia, CreationKind, HarnessKind, HarnessRef, SessionState, Worktree, WorktreeCreation,
    WorktreeOrigin, WorktreeState, WorktreeStatus,
};
use fleet_core::{SessionId, Slug, Timestamp, TurnId, WorktreeId, WorktreeLabel};
use fleet_protocol::WorktreeEntry;
use gpui::{InputEvent as _, Modifiers, MouseMoveEvent, point, px, size};

use super::{HeadlessApp, SHOT_SIZE, expect};
use crate::bridge::DemoWorld;
use crate::model::{ExpandDefaults, Model, NodeKey, SessionRow, Snapshot};
use crate::prefs::SideWorktrees;
use crate::theme::ThemeMode;
use crate::ui::ShownTooltip;

const TOOLTIP_WAIT: Duration = Duration::from_millis(700);
const TOOLTIP_AWAY: (f32, f32) = (760.0, 320.0);

pub(super) struct OriginFixture {
    pub(super) snapshot: Snapshot,
    project: fleet_core::ProjectId,
    pub(super) b: WorktreeId,
    /// The delegate of A's session working in B: listed under B, not a tab.
    pub(super) s_b: SessionId,
    gone: WorktreeId,
    old: WorktreeId,
    /// Made through the CLI by A's session, then by an agent the daemon could
    /// not attribute (`worktree.created_by.session`).
    cli_session: WorktreeId,
    cli_agent: WorktreeId,
}

fn creation(via: CreatedVia, client: Option<&str>, session: Option<SessionId>) -> WorktreeCreation {
    WorktreeCreation {
        via,
        kind: CreationKind::Create,
        client: client.map(CompactString::from),
        session,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the fixture keeps each worktree's display and creation facts explicit"
)]
fn worktree(
    template: &Worktree,
    project: fleet_core::ProjectId,
    id: WorktreeId,
    label: &str,
    branch: &str,
    age_ms: i64,
    created_by: Option<WorktreeCreation>,
    now: Timestamp,
) -> WorktreeEntry {
    let mut worktree = template.clone();
    worktree.id = id;
    worktree.project_id = project;
    worktree.slug = Slug::generate();
    worktree.branch = branch.into();
    worktree.base_ref = "main".into();
    worktree.path = format!("/work/fleet-rs/{}", branch.replace('/', "-")).into();
    worktree.state = WorktreeState::Ready;
    worktree.created_at = Timestamp(now.0.saturating_sub(age_ms));
    worktree.origin = WorktreeOrigin::Owned;
    worktree.label = WorktreeLabel::fit(label);
    worktree.rank = None;
    worktree.created_by = created_by;
    WorktreeEntry {
        worktree,
        status: Some(WorktreeStatus {
            branch: Some(branch.into()),
            ..WorktreeStatus::default()
        }),
        pull_request: None,
        diff_provenance: None,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the fixture keeps each session's delegation and display facts explicit"
)]
fn session(
    template: &SessionRow,
    id: SessionId,
    parent: Option<SessionId>,
    root: SessionId,
    depth: u16,
    project: fleet_core::ProjectId,
    worktree: &Worktree,
    title: &str,
    harness: HarnessKind,
    tab_order: i64,
    age_ms: i64,
    now: Timestamp,
) -> SessionRow {
    let created_at = Timestamp(now.0.saturating_sub(age_ms));
    let mut row = template.clone();
    row.id = id;
    row.parent = parent;
    row.root = root;
    row.depth = depth;
    row.project = Some(project);
    row.worktree = Some(worktree.id);
    row.cwd.clone_from(&worktree.path);
    row.harness = HarnessRef::new(harness);
    row.title = title.into();
    row.state = SessionState::Running {
        turn: TurnId::new(),
    };
    row.created_at = created_at;
    row.last_active_at = created_at;
    row.tab_order = tab_order;
    row.hidden = false;
    row.background.clear();
    row.interrupted = None;
    row.has_history = false;
    row.awaits_plan = false;
    row.last_turn_failed = false;
    row
}

pub(super) fn fixture() -> Result<OriginFixture> {
    let mut snapshot = DemoWorld::new(1).snapshot();
    snapshot.projects.truncate(1);
    let project = snapshot
        .projects
        .first()
        .ok_or_else(|| anyhow!("the demo fleet has no project"))?
        .id;
    let worktree_template = snapshot
        .worktrees
        .first()
        .ok_or_else(|| anyhow!("the demo project has no worktree"))?
        .worktree
        .clone();
    let session_template = snapshot
        .sessions
        .first()
        .ok_or_else(|| anyhow!("the demo project has no session"))?
        .clone();
    let now = Timestamp::now();
    let ids = [
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
        WorktreeId::new(),
    ];
    let sessions = [
        SessionId::new(),
        SessionId::new(),
        SessionId::new(),
        SessionId::new(),
        SessionId::new(),
    ];
    let [a, gui, cli, old, b, c, d, gone] = ids;
    let (cli_session, cli_agent) = (WorktreeId::new(), WorktreeId::new());
    let [s_a, s_b, s_c, s_d, s_tab] = sessions;

    let mut entries = vec![
        worktree(
            &worktree_template,
            project,
            a,
            "Origin: plan the work",
            "origin/plan-work",
            8 * 60 * 60 * 1_000,
            Some(creation(CreatedVia::Gui, None, None)),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            gui,
            "Created from Fleet GUI",
            "origin/gui-create",
            7 * 60 * 60 * 1_000,
            Some(creation(CreatedVia::Gui, Some("fleet-gui 0.1.0"), None)),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            cli,
            "Created from Fleet CLI",
            "origin/cli-create",
            6 * 60 * 60 * 1_000,
            Some(creation(CreatedVia::Cli, Some("fleet 0.1.0"), None)),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            old,
            "Legacy worktree",
            "origin/legacy",
            5 * 60 * 60 * 1_000,
            None,
            now,
        ),
        worktree(
            &worktree_template,
            project,
            b,
            "Delegate: implement grouping",
            "delegate/grouping",
            35 * 60 * 1_000,
            Some(creation(CreatedVia::Delegate, None, Some(s_a))),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            c,
            "Delegate: build origin facts",
            "delegate/origin-facts",
            25 * 60 * 1_000,
            Some(creation(CreatedVia::Delegate, None, Some(s_b))),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            d,
            "Delegate: add headless checks",
            "delegate/headless-checks",
            15 * 60 * 1_000,
            Some(creation(CreatedVia::Delegate, None, Some(s_c))),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            gone,
            "Delegate: review a closed session",
            "delegate/gone-session",
            5 * 60 * 1_000,
            Some(creation(CreatedVia::Delegate, None, Some(SessionId::new()))),
            now,
        ),
    ];
    let [entry_a, _, _, _, entry_b, entry_c, entry_d, _] = entries.as_slice() else {
        return Err(anyhow!(
            "the origin fixture has an unexpected worktree count"
        ));
    };
    snapshot.sessions = vec![
        // B's own top-level session: its tab, beside which the elsewhere
        // delegate below is listed but never lit.
        session(
            &session_template,
            s_tab,
            None,
            s_tab,
            0,
            project,
            &entry_b.worktree,
            "Review the grouping by hand",
            HarnessKind::Claude,
            0,
            20 * 60 * 1_000,
            now,
        ),
        session(
            &session_template,
            s_a,
            None,
            s_a,
            0,
            project,
            &entry_a.worktree,
            "Plan the origin work",
            HarnessKind::Claude,
            0,
            2 * 60 * 60 * 1_000,
            now,
        ),
        session(
            &session_template,
            s_b,
            Some(s_a),
            s_a,
            1,
            project,
            &entry_b.worktree,
            "Implement sidebar grouping",
            HarnessKind::Codex,
            1,
            35 * 60 * 1_000,
            now,
        ),
        session(
            &session_template,
            s_c,
            Some(s_b),
            s_a,
            2,
            project,
            &entry_c.worktree,
            "Build creation origin facts",
            HarnessKind::Acp,
            2,
            25 * 60 * 1_000,
            now,
        ),
        session(
            &session_template,
            s_d,
            Some(s_c),
            s_a,
            3,
            project,
            &entry_d.worktree,
            "Add headless origin checks",
            HarnessKind::Claude,
            3,
            15 * 60 * 1_000,
            now,
        ),
    ];
    // Kept apart from the fixed list above, whose shape the grouping reads.
    entries.extend([
        worktree(
            &worktree_template,
            project,
            cli_session,
            "CLI from a session",
            "origin/cli-session",
            6 * 60 * 60 * 1_000 - 1,
            Some(creation(CreatedVia::Cli, Some("fleet 0.1.0"), Some(s_a))),
            now,
        ),
        worktree(
            &worktree_template,
            project,
            cli_agent,
            "MCP from an agent",
            "origin/mcp-agent",
            6 * 60 * 60 * 1_000 - 2,
            Some(WorktreeCreation {
                agent: true,
                ..creation(CreatedVia::Mcp, Some("fleet-mcp 0.1.0"), None)
            }),
            now,
        ),
    ]);
    snapshot.worktrees = entries;
    Ok(OriginFixture {
        snapshot,
        project,
        b,
        s_b,
        gone,
        old,
        cli_session,
        cli_agent,
    })
}

pub(super) fn hover_tooltip(app: &mut HeadlessApp, x: f32, y: f32) -> Option<crate::ui::Tooltip> {
    point_at(app, TOOLTIP_AWAY.0, TOOLTIP_AWAY.1);
    app.cx.update(|cx| cx.set_global(ShownTooltip(None)));
    point_at(app, x, y);
    app.advance(TOOLTIP_WAIT);
    app.cx.update(|cx| {
        cx.try_global::<ShownTooltip>()
            .and_then(|shown| shown.0.clone())
    })
}

pub(super) fn point_at(app: &mut HeadlessApp, x: f32, y: f32) {
    let window = app.window;
    app.cx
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
    app.draw();
}

fn tooltip_text_contains(tip: &crate::ui::Tooltip, needle: &str) -> bool {
    tip.title().is_some_and(|title| title.contains(needle)) || tip.body().contains(needle)
}

fn check_origin_tooltip(
    app: &mut HeadlessApp,
    worktree: WorktreeId,
    needle: &str,
    what: &str,
) -> Result<()> {
    let y = app.mark_row_y(NodeKey::Worktree(worktree))?;
    let tip = hover_tooltip(app, 9.0, y)
        .ok_or_else(|| anyhow!("hovering worktree {worktree} did not open its origin tooltip"))?;
    expect(tooltip_text_contains(&tip, needle), what)
}

fn select(app: &mut HeadlessApp, worktree: WorktreeId, label: &str) -> Result<()> {
    expect(
        app.select_first(|_, key| key == NodeKey::Worktree(worktree)),
        &format!("the {label} worktree can be selected"),
    )
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, written: &mut Vec<PathBuf>) -> Result<()> {
    let path = dir.join(format!("{name}.png"));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

/// Renders the worktree origin, grouping and tooltip screenshots in both themes.
///
/// # Errors
/// Returns model, renderer, tooltip assertion, or screenshot write failures.
pub fn render_origin_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = Vec::new();
    for (appearance, theme) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
        let fixture = fixture()?;
        let mut app = HeadlessApp::new(
            size(px(SHOT_SIZE.0), px(900.0)),
            theme,
            Model::from_snapshot(fixture.snapshot, ExpandDefaults::default()),
        )?;
        expect(
            app.with_state(|state, _| state.model.side_worktrees()) == SideWorktrees::Off,
            "side-worktree grouping starts off",
        )?;
        select(&mut app, fixture.b, "grouping-off B")?;
        app.with_state(|state, cx| {
            state.model.select_key(NodeKey::Project(fixture.project));
            state.reveal = true;
            cx.notify();
        });
        shot(
            &mut app,
            dir,
            &format!("sidebar-origin-off-{appearance}"),
            &mut written,
        )?;

        check_origin_tooltip(
            &mut app,
            fixture.b,
            "Created by",
            "the B origin gutter tooltip mentions who created it",
        )?;
        shot(
            &mut app,
            dir,
            &format!("sidebar-origin-tooltip-{appearance}"),
            &mut written,
        )?;
        check_origin_tooltip(
            &mut app,
            fixture.gone,
            "closed or not loaded",
            "the missing creator tooltip says the session is closed or not loaded",
        )?;
        point_at(&mut app, TOOLTIP_AWAY.0, TOOLTIP_AWAY.1);

        for (mode, name) in [
            (SideWorktrees::Nested, "nested"),
            (SideWorktrees::Flat, "flat"),
        ] {
            let chosen = app.with_state(|state, cx| {
                state.model.set_side_worktrees(mode);
                state.model.select_key(NodeKey::Project(fixture.project));
                state.reveal = true;
                cx.notify();
                state.model.side_worktrees()
            });
            expect(chosen == mode, "side worktrees take the chosen mode")?;
            shot(
                &mut app,
                dir,
                &format!("sidebar-origin-{name}-{appearance}"),
                &mut written,
            )?;
        }

        // An elsewhere delegate is a tree root but not a tab: its worktree's
        // tabs show with none lit, and closing "the active tab" leaves it be.
        expect(
            app.select_first(|_, key| key == NodeKey::Session(fixture.s_b)),
            "the elsewhere delegate can be selected",
        )?;
        let (active, in_tabs) = app.with_state(|state, _| {
            (
                state.model.active_tab(),
                state.model.tabs(fixture.b).any(|t| t.id == fixture.s_b),
            )
        });
        expect(
            active == Some(fixture.s_b) && !in_tabs,
            "the elsewhere delegate is the active root but not one of B's tabs",
        )?;
        shot(
            &mut app,
            dir,
            &format!("worktree-origin-tabs-{appearance}"),
            &mut written,
        )?;
        let hid = app.with_state(|state, cx| {
            state.close_tab(fixture.s_b, cx);
            state
                .sent
                .iter()
                .any(|a| matches!(a, crate::bridge::Action::SetHidden { .. }))
        });
        expect(
            !hid,
            "closing the active tab never hides an elsewhere delegate",
        )?;

        for (worktree, name, label) in [
            (fixture.b, "worktree-origin", "B"),
            (fixture.gone, "worktree-origin-gone", "gone"),
            (fixture.old, "worktree-origin-unknown", "legacy"),
            (
                fixture.cli_session,
                "worktree-origin-cli-session",
                "CLI session",
            ),
            (fixture.cli_agent, "worktree-origin-mcp-agent", "MCP agent"),
        ] {
            select(&mut app, worktree, label)?;
            shot(&mut app, dir, &format!("{name}-{appearance}"), &mut written)?;
        }
    }
    Ok(written)
}
