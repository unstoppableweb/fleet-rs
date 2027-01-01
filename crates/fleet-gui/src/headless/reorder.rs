//! Sidebar reordering screenshots and interaction checks. The fixture is
//! deterministic, while all pointer and keyboard input goes through GPUI.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_client::BuildMatch;
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, ProjectState,
    Session, SessionState, Worktree, WorktreeOrigin, WorktreeState,
};
use fleet_core::order::{Place, plan_move};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::{EventBody, WorktreeEntry};
use gpui::{
    InputEvent as _, Modifiers, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, Point,
    point, px, size,
};
use uuid::Uuid;

use super::{HeadlessApp, expect};
use crate::bridge::{Action, ConnState, DaemonSummary, Update};
use crate::model::{DropTarget, ExpandDefaults, Model, NodeKey, SessionRow, Snapshot};
use crate::theme::ThemeMode;
use crate::ui::ROW_HEIGHT;

const SIZE: (f32, f32) = (1100.0, 860.0);
const POINTER_X: f32 = 160.0;
const MOVE_CEILING: i64 = 1_800_000_000_000;

struct Fleet {
    model: Model,
    rows: FleetRows,
}

struct FleetRows {
    projects: [ProjectId; 3],
    worktrees: [WorktreeId; 3],
    top_level: [SessionId; 3],
    busy: [SessionId; 2],
    idle: [SessionId; 3],
    sessions: Vec<Session>,
}

fn project_id(value: u128) -> ProjectId {
    ProjectId::from_uuid(Uuid::from_u128(value))
}

fn worktree_id(value: u128) -> WorktreeId {
    WorktreeId::from_uuid(Uuid::from_u128(value))
}

fn session_id(value: u128) -> SessionId {
    SessionId::from_uuid(Uuid::from_u128(value))
}

fn turn_id(value: u128) -> TurnId {
    TurnId::from_uuid(Uuid::from_u128(value))
}

fn slug(value: &str) -> Result<Slug> {
    Slug::parse(value).ok_or_else(|| anyhow!("invalid fixed slug {value:?}"))
}

pub(super) fn project(
    id: ProjectId,
    name: &str,
    created_at: i64,
    rank: Option<i64>,
) -> Result<Project> {
    Ok(Project {
        id,
        slug: slug(name)?,
        name: name.into(),
        source: ProjectSource::Local {
            path: PathBuf::from(format!("/work/{name}")),
        },
        mirror_path: PathBuf::from(format!("/fleet/repos/{name}.git")),
        default_branch: "main".into(),
        local_repo: None,
        state: ProjectState::Ready,
        created_at: Timestamp(created_at),
        rank,
        reuse: fleet_core::model::WorktreeReuse::default(),
    })
}

pub(super) fn worktree(
    id: WorktreeId,
    project: ProjectId,
    branch: &str,
    created_at: i64,
) -> Result<Worktree> {
    let branch_slug = branch.replace('/', "-");
    Ok(Worktree {
        pinned: false,
        base_branch: None,
        id,
        project_id: project,
        slug: slug(&branch_slug)?,
        branch: branch.into(),
        base_ref: "main".into(),
        path: PathBuf::from(format!("/work/fleet/{branch_slug}")),
        state: WorktreeState::Ready,
        created_at: Timestamp(created_at),
        origin: WorktreeOrigin::Owned,
        label: None,
        rank: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    })
}

fn harness(kind: HarnessKind, agent: Option<&str>) -> HarnessRef {
    HarnessRef {
        kind,
        agent: agent.map(Into::into),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the deterministic fixture spells out every variable session field"
)]
fn session(
    id: SessionId,
    parent: Option<SessionId>,
    root: SessionId,
    project: ProjectId,
    worktree: WorktreeId,
    title: &str,
    state: SessionState,
    tab_order: i64,
    created_at: i64,
    harness: HarnessRef,
) -> Session {
    Session {
        pinned: false,
        id,
        parent,
        root,
        depth: u16::from(parent.is_some()),
        project_id: Some(project),
        worktree_id: Some(worktree),
        cwd: PathBuf::from("/work/fleet"),
        harness,
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: title.into(),
        state,
        native: NativeRef::default(),
        created_at: Timestamp(created_at),
        last_active_at: Timestamp(created_at),
        tab_order,
        hidden: false,
        background: Vec::new(),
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
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn fleet() -> Result<Fleet> {
    let projects = [project_id(1), project_id(2), project_id(3)];
    let worktrees = [worktree_id(11), worktree_id(12), worktree_id(13)];
    let top_level = [session_id(101), session_id(102), session_id(103)];
    let busy = [session_id(111), session_id(112)];
    let idle = [session_id(113), session_id(114), session_id(115)];

    let projects_data = vec![
        project(projects[0], "fleet", 1_000, None)?,
        project(projects[1], "canopy", 2_500, Some(2_000))?,
        project(projects[2], "agent-lab", 3_000, None)?,
    ];
    let worktrees_data = vec![
        worktree(worktrees[0], projects[0], "feat/sidebar", 1_000)?,
        worktree(worktrees[1], projects[0], "fix/session-tabs", 2_000)?,
        worktree(worktrees[2], projects[0], "chore/release", 3_000)?,
    ];

    let sessions = vec![
        session(
            top_level[0],
            None,
            top_level[0],
            projects[0],
            worktrees[0],
            "Refactor sidebar ordering",
            SessionState::Running {
                turn: turn_id(1_001),
            },
            1_000,
            1_000,
            harness(HarnessKind::Claude, None),
        ),
        session(
            top_level[1],
            None,
            top_level[1],
            projects[0],
            worktrees[0],
            "Review the tab model",
            SessionState::Idle,
            2_000,
            2_000,
            harness(HarnessKind::Codex, None),
        ),
        session(
            top_level[2],
            None,
            top_level[2],
            projects[0],
            worktrees[0],
            "Trace a flaky scheduler",
            SessionState::Idle,
            3_000,
            3_000,
            harness(HarnessKind::Acp, Some("gemini")),
        ),
        session(
            busy[0],
            Some(top_level[0]),
            top_level[0],
            projects[0],
            worktrees[0],
            "Check row hit testing",
            SessionState::Running {
                turn: turn_id(1_111),
            },
            1_100,
            1_100,
            harness(HarnessKind::Claude, None),
        ),
        session(
            busy[1],
            Some(top_level[0]),
            top_level[0],
            projects[0],
            worktrees[0],
            "Review drag thresholds",
            SessionState::Running {
                turn: turn_id(1_112),
            },
            1_200,
            1_200,
            harness(HarnessKind::Codex, None),
        ),
        session(
            idle[0],
            Some(top_level[0]),
            top_level[0],
            projects[0],
            worktrees[0],
            "Read the interaction spec",
            SessionState::Idle,
            1_300,
            1_300,
            harness(HarnessKind::Claude, None),
        ),
        session(
            idle[1],
            Some(top_level[0]),
            top_level[0],
            projects[0],
            worktrees[0],
            "Compare keyboard bindings",
            SessionState::Idle,
            1_400,
            1_400,
            harness(HarnessKind::Codex, None),
        ),
        session(
            idle[2],
            Some(top_level[0]),
            top_level[0],
            projects[0],
            worktrees[0],
            "Document the reorder API",
            SessionState::Idle,
            1_500,
            1_500,
            harness(HarnessKind::Acp, Some("goose")),
        ),
    ];

    let model = Model::from_snapshot(
        Snapshot {
            projects: projects_data,
            worktrees: worktrees_data
                .into_iter()
                .map(|worktree| WorktreeEntry {
                    worktree,
                    status: None,
                    pull_request: None,
                    diff_provenance: None,
                })
                .collect(),
            sessions: sessions.iter().cloned().map(SessionRow::from).collect(),
        },
        ExpandDefaults {
            projects: false,
            worktrees: false,
        },
    );

    Ok(Fleet {
        model,
        rows: FleetRows {
            projects,
            worktrees,
            top_level,
            busy,
            idle,
            sessions,
        },
    })
}

fn connect(app: &mut HeadlessApp, fleet: &FleetRows, reorder: bool) {
    let mut updates = vec![Update::Conn(ConnState::Connected(DaemonSummary {
        pid: 41_234,
        version: "0.1.0".into(),
        started_at: Timestamp(1_700_000_000_000),
        build: BuildMatch::Same,
        reorder,
        pins: false,
        fork: false,
        dismiss_plan: false,
        created_by: false,
        created_by_session: false,
        focus: false,
        panel: false,
        connection: 0,
        session_endpoint: false,
        usage_limited: false,
        canopy_telemetry: false,
        canopy_ingest: false,
        canopy_web: false,
        mcp: crate::model::McpFeatures::default(),
    }))];
    app.push(&mut updates);
    app.settle();
    app.with_state(|state, cx| {
        for key in [
            NodeKey::Project(fleet.projects[0]),
            NodeKey::Worktree(fleet.worktrees[0]),
            NodeKey::Session(fleet.top_level[0]),
            NodeKey::IdleGroup(fleet.top_level[0]),
        ] {
            let _ = state.model.set_expanded(key, true);
        }
        if let Some(ix) = state
            .model
            .rows()
            .iter()
            .position(|row| row.key == NodeKey::Worktree(fleet.worktrees[0]))
        {
            let _ = state.model.select_ix(ix);
        }
        cx.notify();
    });
}

impl HeadlessApp {
    pub(super) fn active_drag(&mut self) -> bool {
        self.cx.update(|cx| cx.has_active_drag())
    }

    pub(super) fn row_index(&mut self, key: NodeKey) -> Result<usize> {
        self.with_state(|state, _| state.model.rows().iter().position(|row| row.key == key))
            .ok_or_else(|| anyhow!("sidebar row {key:?} is not visible"))
    }

    pub(super) fn row_center(&mut self, key: NodeKey) -> Result<Point<gpui::Pixels>> {
        let index = self.row_index(key)?;
        #[expect(
            clippy::cast_precision_loss,
            reason = "the deterministic fixture has fewer than 20 visible rows"
        )]
        let row_y = (index as f32 + 0.5) * ROW_HEIGHT + crate::views::SIDEBAR_LIST_TOP;
        Ok(point(px(POINTER_X), px(row_y)))
    }

    pub(super) fn reorder_sent_actions(&mut self) -> Vec<Action> {
        self.with_state(|state, _| state.sent.clone())
    }

    pub(super) fn clear_reorder_sent_actions(&mut self) {
        self.with_state(|state, _| state.sent.clear());
    }

    pub(super) fn reorder_mouse_move(
        &mut self,
        position: Point<gpui::Pixels>,
        pressed: Option<MouseButton>,
    ) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseMoveEvent {
                        position,
                        pressed_button: pressed,
                        modifiers: Modifiers::default(),
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }

    pub(super) fn reorder_mouse_down(
        &mut self,
        position: Point<gpui::Pixels>,
        button: MouseButton,
    ) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseDownEvent {
                        button,
                        position,
                        modifiers: Modifiers::default(),
                        click_count: 1,
                        first_mouse: false,
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }

    pub(super) fn reorder_mouse_up(&mut self, position: Point<gpui::Pixels>, button: MouseButton) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseUpEvent {
                        button,
                        position,
                        modifiers: Modifiers::default(),
                        click_count: 1,
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }

    pub(super) fn drag_to(&mut self, from: Point<gpui::Pixels>, to: Point<gpui::Pixels>) {
        self.reorder_mouse_move(from, None);
        self.reorder_mouse_down(from, MouseButton::Left);
        let threshold_position = point(from.x, px(from.y.as_f32() + 3.0));
        self.reorder_mouse_move(threshold_position, Some(MouseButton::Left));
        for step in 1..=3_u8 {
            let t = f32::from(step) / 3.0;
            let position = point(
                px(threshold_position.x.as_f32() + (to.x - threshold_position.x).as_f32() * t),
                px(threshold_position.y.as_f32() + (to.y - threshold_position.y).as_f32() * t),
            );
            self.reorder_mouse_move(position, Some(MouseButton::Left));
        }
    }

    pub(super) fn finish_drag(&mut self, position: Point<gpui::Pixels>) {
        self.reorder_mouse_up(position, MouseButton::Left);
    }
}

fn row_boundary_for_center(index: usize) -> usize {
    index + 1
}

fn target_at_center(
    app: &mut HeadlessApp,
    dragged: SessionId,
    over: NodeKey,
) -> Result<Option<DropTarget>> {
    let index = app.row_index(over)?;
    let boundary = row_boundary_for_center(index);
    Ok(app.with_state(|state, _| state.model.drop_target(NodeKey::Session(dragged), boundary)))
}

pub(super) fn save_shot(
    app: &mut HeadlessApp,
    dir: &Path,
    filename: &str,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    let path = dir.join(filename);
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

fn render_theme(
    dir: &Path,
    theme_name: &str,
    theme: ThemeMode,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    let fleet = fleet()?;
    let Fleet { model, rows } = fleet;
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), theme, model)?;
    connect(&mut app, &rows, true);

    let moving = rows.top_level[0];
    let after = rows.top_level[1];
    let anchor = rows.top_level[2];
    let from = app.row_center(NodeKey::Session(moving))?;
    let to = app.row_center(NodeKey::Session(after))?;
    app.drag_to(from, to);
    expect(app.active_drag(), "a connected reorder drag did not start")?;

    let target_index = app.row_index(NodeKey::Session(anchor))?;
    let expected_target = DropTarget {
        anchor: NodeKey::Session(anchor),
        place: Place::Before,
        boundary: target_index,
        depth: 2,
        join: false,
    };
    let after_index = app.row_index(NodeKey::Session(after))?;
    let target = app.with_state(|state, _| {
        state.model.drop_target(
            NodeKey::Session(moving),
            row_boundary_for_center(after_index),
        )
    });
    expect(
        target == Some(expected_target),
        "the top-level session drag did not target before the third tab",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("reorder-drag-{theme_name}.png"),
        written,
    )?;

    app.finish_drag(to);
    let expected_action = Action::MoveSession {
        session: moving,
        anchor,
        place: Place::Before,
    };
    expect(
        app.reorder_sent_actions() == vec![expected_action],
        "releasing the session drag did not send exactly the expected move",
    )?;

    let siblings: Vec<_> = rows
        .top_level
        .iter()
        .filter_map(|id| {
            rows.sessions
                .iter()
                .find(|session| session.id == *id)
                .map(|session| (session.id, session.tab_order))
        })
        .collect();
    let plan = plan_move(&siblings, moving, anchor, Place::Before, MOVE_CEILING)?;
    let moved_order = plan
        .iter()
        .find_map(|(id, order)| (*id == moving).then_some(*order))
        .ok_or_else(|| anyhow!("plan_move did not return an order for the moved session"))?;
    let mut moved = rows
        .sessions
        .iter()
        .find(|session| session.id == moving)
        .cloned()
        .ok_or_else(|| anyhow!("the moved session is missing from the fixture"))?;
    moved.tab_order = moved_order;
    let mut updates = vec![Update::Event(EventBody::SessionUpserted(moved))];
    app.push(&mut updates);
    app.settle();

    let result_ok = app.with_state(|state, _| {
        let model_rows = state.model.rows();
        let top_order: Vec<_> = model_rows
            .iter()
            .filter_map(|row| match row.key {
                NodeKey::Session(id)
                    if state.model.session(id).is_some_and(|session| {
                        session.parent.is_none() && session.worktree == Some(rows.worktrees[0])
                    }) =>
                {
                    Some(id)
                }
                _ => None,
            })
            .collect();
        let Some(moved_ix) = model_rows
            .iter()
            .position(|row| row.key == NodeKey::Session(moving))
        else {
            return false;
        };
        let subtree: Vec<_> = model_rows
            .iter()
            .skip(moved_ix + 1)
            .take(6)
            .map(|row| row.key)
            .collect();
        top_order == vec![rows.top_level[1], moving, rows.top_level[2]]
            && subtree
                == vec![
                    NodeKey::Session(rows.busy[0]),
                    NodeKey::Session(rows.busy[1]),
                    NodeKey::IdleGroup(moving),
                    NodeKey::Session(rows.idle[0]),
                    NodeKey::Session(rows.idle[1]),
                    NodeKey::Session(rows.idle[2]),
                ]
    });
    expect(
        result_ok,
        "the daemon upsert did not place the session and its expanded delegate subtree after tab two",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("reorder-result-{theme_name}.png"),
        written,
    )?;

    app.clear_reorder_sent_actions();
    let idle_moving = rows.idle[0];
    let idle_anchor = rows.idle[2];
    let idle_from = app.row_center(NodeKey::Session(idle_moving))?;
    let idle_to = app.row_center(NodeKey::Session(rows.idle[1]))?;
    app.drag_to(idle_from, idle_to);
    expect(
        app.active_drag(),
        "an idle-member reorder drag did not start",
    )?;
    let idle_target_index = app.row_index(NodeKey::Session(idle_anchor))?;
    let idle_target = target_at_center(&mut app, idle_moving, NodeKey::Session(rows.idle[1]))?;
    expect(
        idle_target
            == Some(DropTarget {
                anchor: NodeKey::Session(idle_anchor),
                place: Place::Before,
                boundary: idle_target_index,
                depth: 4,
                join: false,
            }),
        "the idle-member drag did not target inside its Idle Agents group",
    )?;
    save_shot(
        &mut app,
        dir,
        &format!("reorder-idle-drag-{theme_name}.png"),
        written,
    )?;
    let line_y = (36_u32 + u32::try_from(idle_target_index)? * 32) * 2;
    let valid_target_image = app
        .cx
        .capture_screenshot(app.window.into())
        .context("capturing the idle-group insertion line")?;
    let valid_target_pixel = *valid_target_image.get_pixel(240, line_y);

    for busy in rows.busy {
        let busy_point = app.row_center(NodeKey::Session(busy))?;
        app.reorder_mouse_move(busy_point, Some(MouseButton::Left));
        expect(
            target_at_center(&mut app, idle_moving, NodeKey::Session(busy))?.is_none(),
            "an idle member showed a target over an active delegate",
        )?;
        let no_target_image = app
            .cx
            .capture_screenshot(app.window.into())
            .context("capturing the busy-delegate drop slot")?;
        expect(
            *no_target_image.get_pixel(240, line_y) != valid_target_pixel,
            "the idle-group insertion line remained visible over a busy-delegate slot",
        )?;
    }
    app.press("escape")?;
    expect(
        !app.active_drag(),
        "Escape did not cancel the idle-member drag",
    )?;
    let release_point = app.row_center(NodeKey::Session(rows.busy[1]))?;
    app.finish_drag(release_point);
    expect(
        app.reorder_sent_actions().is_empty(),
        "cancelling the idle-member drag sent an action",
    )?;

    app.clear_reorder_sent_actions();
    let click_target = NodeKey::Session(rows.top_level[2]);
    let click_position = app.row_center(click_target)?;
    app.reorder_mouse_move(click_position, None);
    app.reorder_mouse_down(click_position, MouseButton::Left);
    expect(
        !app.active_drag(),
        "a stationary press started a drag before release",
    )?;
    app.reorder_mouse_up(click_position, MouseButton::Left);
    let clicked = app.with_state(|state, _| state.model.selection() == Some(click_target));
    expect(
        clicked,
        "a press and release without movement did not select the row",
    )?;
    expect(
        app.reorder_sent_actions().is_empty(),
        "a plain click sent a reorder action",
    )?;

    app.clear_reorder_sent_actions();
    let project = rows.projects[0];
    let project_anchor = rows.projects[2];
    let project_from = app.row_center(NodeKey::Project(project))?;
    let project_over = app.row_center(NodeKey::Project(rows.projects[1]))?;
    app.drag_to(project_from, project_over);
    expect(app.active_drag(), "a project reorder drag did not start")?;
    let project_anchor_index = app.row_index(NodeKey::Project(project_anchor))?;
    let project_over_index = app.row_index(NodeKey::Project(rows.projects[1]))?;
    let project_target = app.with_state(|state, _| {
        state.model.drop_target(
            NodeKey::Project(project),
            row_boundary_for_center(project_over_index),
        )
    });
    expect(
        project_target
            == Some(DropTarget {
                anchor: NodeKey::Project(project_anchor),
                place: Place::Before,
                boundary: project_anchor_index,
                depth: 0,
                join: false,
            }),
        "the project drag did not target the slot after the ranked project",
    )?;
    app.finish_drag(project_over);
    expect(
        app.reorder_sent_actions()
            == vec![Action::MoveProject {
                project,
                anchor: project_anchor,
                place: Place::Before,
            }],
        "a valid project drag did not send exactly one MoveProject action",
    )?;

    Ok(())
}

fn check_feature_disabled() -> Result<()> {
    let fleet = fleet()?;
    let Fleet { model, rows } = fleet;
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, model)?;
    connect(&mut app, &rows, false);

    let session = NodeKey::Session(rows.top_level[0]);
    let from = app.row_center(session)?;
    let to = app.row_center(NodeKey::Session(rows.top_level[1]))?;
    app.drag_to(from, to);
    expect(
        !app.active_drag(),
        "a daemon without reorder started a session drag preview",
    )?;
    app.finish_drag(to);
    expect(
        app.reorder_sent_actions().is_empty(),
        "a daemon without reorder received a drag action",
    )?;

    let right_click = app.row_center(session)?;
    app.reorder_mouse_move(right_click, None);
    app.reorder_mouse_down(right_click, MouseButton::Right);
    app.reorder_mouse_up(right_click, MouseButton::Right);
    // The session row's menu still opens, for Remove; its moves are disabled.
    expect(
        app.has_overlay(),
        "right-clicking a session row without reorder opened no menu",
    )?;
    expect(
        app.reorder_sent_actions().is_empty(),
        "right-clicking with reorder disabled sent an action",
    )?;
    Ok(())
}

/// Writes the dark and light drag, idle-group, and daemon-result screenshots.
/// Returns each written path.
///
/// # Errors
///
/// Fails on a rendering error, a filesystem error, or any failed interaction
/// assertion in the reorder path.
pub fn render_reorder_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut written = Vec::with_capacity(6);
    render_theme(dir, "dark", ThemeMode::Dark, &mut written)?;
    render_theme(dir, "light", ThemeMode::Light, &mut written)?;
    check_feature_disabled()?;
    Ok(written)
}
