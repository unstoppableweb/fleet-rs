//! Screenshots of the sidebar's session rows: a tree with delegates open and
//! then auto-collapsed once everything in it is idle, the left gutter's
//! harness marks (Claude, Codex, an ACP letter, the fake harness) and the right
//! gutter's child count, plus the "Other Sessions" section grouped by working
//! directory. Rendered headlessly like [`crate::headless`]'s; no window is
//! ever opened.

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationStatus, DelegationWait, HarnessKind, HarnessRef,
    NativeRef, PermissionMode, Project, ProjectSource, ProjectState, Session, SessionState,
    Worktree, WorktreeOrigin, WorktreeState,
};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::{EventBody, WorktreeEntry};
use gpui::{
    AppContext as _, HeadlessAppContext, Hsla, ParentElement as _, Render, Styled as _, div, px,
    size,
};

use crate::assets::{self, Assets};
use crate::bridge::Update;
use crate::headless::{HeadlessApp, expect};
use crate::model::{ExpandDefaults, Model, NodeKey, SessionRow, Snapshot};
use crate::theme::{Theme, ThemeMode};
use crate::ui::ListRow;

/// Window of the sidebar shots: narrow, so the sidebar is the subject.
const SIZE: (f32, f32) = (1100.0, 620.0);

/// Observe the inherited ink at paint time, through the real row element.
struct RowInkProbe {
    observed: [Rc<Cell<Option<Hsla>>>; 2],
}

impl Render for RowInkProbe {
    fn render(
        &mut self,
        _: &mut gpui::Window,
        cx: &mut gpui::Context<'_, Self>,
    ) -> impl gpui::IntoElement {
        div()
            .size_full()
            .flex()
            .flex_col()
            // A missing row override must not accidentally pass by inheriting primary.
            .text_color(cx.global::<Theme>().fg_tertiary)
            .children([false, true].into_iter().enumerate().map(|(i, selected)| {
                let observed = Rc::clone(&self.observed[i]);
                ListRow::new(if selected { "selected-ink" } else { "idle-ink" })
                    .selected(selected)
                    .child(
                        gpui::canvas(
                            |_, _, _| (),
                            move |_, (), window, _| {
                                observed.set(Some(window.text_style().color));
                            },
                        )
                        .size(px(1.0)),
                    )
            }))
    }
}

/// The process main thread is required, so this check runs with the shots.
fn check_list_row_ink() -> Result<()> {
    for mode in [ThemeMode::Dark, ThemeMode::Light] {
        let mut cx = HeadlessAppContext::with_platform(
            gpui_platform::current_platform(true).text_system(),
            Arc::new(Assets),
            gpui_platform::current_headless_renderer,
        );
        let theme = Theme::resolve(mode, gpui::WindowAppearance::Dark);
        cx.update(|cx| {
            assets::load_fonts(cx)?;
            cx.set_global(theme);
            Ok::<_, anyhow::Error>(())
        })?;
        let observed = std::array::from_fn(|_| Rc::new(Cell::new(None)));
        let window = cx.open_window(size(px(200.0), px(80.0)), |_, cx| {
            cx.new(|_| RowInkProbe {
                observed: observed.clone(),
            })
        })?;
        cx.update_window(window.into(), |_, window, cx| window.draw(cx).clear(cx))?;
        expect(
            observed[0].get() == Some(theme.fg_secondary),
            "unselected ListRow must paint its children with secondary ink",
        )?;
        expect(
            observed[1].get() == Some(theme.fg_primary),
            "selected ListRow must paint its children with primary ink",
        )?;
    }
    Ok(())
}

fn harness(kind: HarnessKind, agent: Option<&str>) -> HarnessRef {
    HarnessRef {
        kind,
        agent: agent.map(Into::into),
    }
}

/// A fleet to look at: one project, one worktree, and in it
///
/// - `refactor-auth` (Claude), running, with six delegates of every harness,
/// - `review-migration` (Codex), running, with two delegates,
/// - an ACP agent, the fake harness, and an ended Claude session, no delegates.
struct Fleet {
    model: Model,
    refactor: SessionId,
    refactor_delegates: Vec<SessionId>,
    review: SessionId,
    review_delegates: Vec<SessionId>,
    loose: SessionId,
}

/// Accumulates sessions in creation order (ids are time-ordered).
struct Builder {
    project: ProjectId,
    worktree: WorktreeId,
    sessions: Vec<Session>,
}

impl Builder {
    fn add(
        &mut self,
        parent: Option<SessionId>,
        title: &str,
        harness: HarnessRef,
        state: SessionState,
    ) -> SessionId {
        let id = SessionId::new();
        let parent_row = parent.and_then(|p| self.sessions.iter().find(|s| s.id == p));
        let (root, depth) = parent_row.map_or((id, 0), |p| (p.root, p.depth + 1));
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
            id,
            parent,
            root,
            depth,
            project_id: Some(self.project),
            worktree_id: Some(self.worktree),
            cwd: PathBuf::from("/tmp/wt"),
            harness,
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
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        });
        id
    }
}

/// Adds an unassigned session at `cwd`, optionally under a parent session.
fn add_unassigned(
    sessions: &mut Vec<Session>,
    cwd: &Path,
    parent: Option<SessionId>,
    title: &str,
    harness: HarnessRef,
    state: SessionState,
) -> SessionId {
    let id = SessionId::new();
    let parent_row = parent.and_then(|p| sessions.iter().find(|session| session.id == p));
    let (root, depth) = parent_row.map_or((id, 0), |session| (session.root, session.depth + 1));
    sessions.push(Session {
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
        id,
        parent,
        root,
        depth,
        project_id: None,
        worktree_id: None,
        cwd: cwd.to_owned(),
        harness,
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
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    });
    id
}

fn running() -> SessionState {
    SessionState::Running {
        turn: TurnId::new(),
    }
}

/// The project and worktree a shot's fleet lives in.
fn place(branch: &str) -> (Project, Worktree) {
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
        branch: branch.into(),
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
    (project, worktree)
}

/// A one-worktree model over `sessions`.
fn model_of(project: Project, worktree: Worktree, sessions: Vec<Session>) -> Model {
    Model::from_snapshot(
        Snapshot {
            projects: vec![project],
            worktrees: vec![WorktreeEntry {
                worktree,
                status: None,
                pull_request: None,
                diff_provenance: None,
            }],
            sessions: sessions.into_iter().map(SessionRow::from).collect(),
        },
        ExpandDefaults::default(),
    )
}

/// A model with two directories in "Other Sessions" and a mix of active and
/// idle work in each.
fn other_sessions_fleet() -> (Model, SessionId) {
    let notes = Path::new("/srv/scratch/notes");
    let build_cache = Path::new("/var/folders/tmp/build-cache/experiments/agent-sandbox");
    let mut sessions = Vec::new();
    let root = add_unassigned(
        &mut sessions,
        notes,
        None,
        "Trace local cache invalidation",
        harness(HarnessKind::Claude, None),
        running(),
    );
    add_unassigned(
        &mut sessions,
        notes,
        Some(root),
        "Map stale entry call sites",
        harness(HarnessKind::Codex, None),
        running(),
    );
    add_unassigned(
        &mut sessions,
        notes,
        Some(root),
        "Inspect the cache key format",
        harness(HarnessKind::Acp, Some("goose")),
        SessionState::Idle,
    );
    add_unassigned(
        &mut sessions,
        notes,
        Some(root),
        "Draft a reproduction note",
        harness(HarnessKind::Claude, None),
        SessionState::Idle,
    );
    add_unassigned(
        &mut sessions,
        build_cache,
        None,
        "Explore isolated build artifacts",
        harness(HarnessKind::Codex, None),
        running(),
    );
    add_unassigned(
        &mut sessions,
        build_cache,
        None,
        "Review artifact cleanup plan",
        harness(HarnessKind::Claude, None),
        SessionState::Parked,
    );

    let model = Model::from_snapshot(
        Snapshot {
            projects: Vec::new(),
            worktrees: Vec::new(),
            sessions: sessions.into_iter().map(SessionRow::from).collect(),
        },
        ExpandDefaults::default(),
    );
    (model, root)
}

fn fleet() -> Fleet {
    let (project, worktree) = place("feat/sidebar-gutters");
    let mut fleet = Builder {
        project: project.id,
        worktree: worktree.id,
        sessions: Vec::new(),
    };
    let claude = || harness(HarnessKind::Claude, None);
    let codex = || harness(HarnessKind::Codex, None);

    let refactor = fleet.add(None, "Refactor the auth module", claude(), running());
    let refactor_delegates = vec![
        fleet.add(Some(refactor), "Map the call sites", claude(), running()),
        fleet.add(Some(refactor), "Draft the migration", codex(), running()),
        fleet.add(
            Some(refactor),
            "Survey session stores",
            harness(HarnessKind::Acp, Some("gemini")),
            SessionState::Idle,
        ),
        fleet.add(
            Some(refactor),
            "Scripted fixture run",
            harness(HarnessKind::Fake, None),
            SessionState::Idle,
        ),
        fleet.add(
            Some(refactor),
            "Review the diff",
            claude(),
            SessionState::Idle,
        ),
        fleet.add(
            Some(refactor),
            "Check token expiry paths",
            codex(),
            SessionState::Idle,
        ),
    ];
    let review = fleet.add(None, "Review the migration", codex(), running());
    let review_delegates = vec![
        fleet.add(Some(review), "Run the schema checks", codex(), running()),
        fleet.add(
            Some(review),
            "Compare with staging",
            harness(HarnessKind::Acp, Some("goose")),
            SessionState::Idle,
        ),
    ];
    let loose = fleet.add(
        None,
        "Why is the scheduler flaky?",
        harness(HarnessKind::Acp, Some("opencode")),
        SessionState::Idle,
    );
    fleet.add(
        None,
        "Replay the recorded transcript",
        harness(HarnessKind::Fake, None),
        SessionState::Idle,
    );
    fleet.add(None, "Bump the lockfile", claude(), SessionState::Stopped);
    let sessions = fleet.sessions;

    let model = model_of(project, worktree, sessions);
    Fleet {
        model,
        refactor,
        refactor_delegates,
        review,
        review_delegates,
        loose,
    }
}

fn is_open(app: &mut HeadlessApp, id: SessionId) -> bool {
    app.with_state(|s, _| s.model.is_expanded(NodeKey::Session(id)))
}

fn shots(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    for theme in ["dark", "light"] {
        let path = dir.join(format!("sidebar-{name}-{theme}.png"));
        app.screenshot(&path)?;
        out.push(path);
        app.toggle_theme();
    }
    Ok(())
}

/// Renders the sidebar shots into `dir`, checks row ink in both appearances
/// and checks auto-collapse through the real event path; returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, a shot cannot be written,
/// row ink is wrong, or the tree does not collapse (or collapses when it must not).
pub fn render_sidebar_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    check_list_row_ink()?;
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let Fleet {
        model,
        refactor,
        refactor_delegates,
        review,
        review_delegates,
        loose,
    } = fleet();
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, model)?;
    let mut out = Vec::new();

    // 1. Both trees at work: open, every harness in the left gutter, the
    //    delegate count in the right one.
    app.select_first(|_, key| key == NodeKey::Session(loose));
    let rows_open = app.rows();
    shots(&mut app, dir, "trees-open", &mut out)?;

    // 2. The refactor tree finishes, delegate by delegate, then its root: the
    //    last one to go idle collapses it. The review tree is being read
    //    (a delegate is selected), so it stays open when it finishes.
    for id in &refactor_delegates {
        app.set_session_state(*id, SessionState::Idle);
    }
    expect(
        is_open(&mut app, refactor),
        "the root still runs, so the tree stays open",
    )?;
    app.set_session_state(refactor, SessionState::Idle);
    expect(
        !is_open(&mut app, refactor),
        "the fully idle tree collapses on its last transition",
    )?;
    expect(
        app.rows() == rows_open - 3,
        "the two working delegates and the one Idle Agents row left the rows",
    )?;

    app.select_first(|_, key| {
        Some(key) == review_delegates.first().map(|id| NodeKey::Session(*id))
    });
    for id in &review_delegates {
        app.set_session_state(*id, SessionState::Idle);
    }
    app.set_session_state(review, SessionState::Idle);
    expect(
        is_open(&mut app, review),
        "a tree whose delegate is selected stays open",
    )?;
    shots(&mut app, dir, "tree-collapsed", &mut out)?;

    // 3. The user opens the collapsed tree: it stays open through idle churn.
    app.with_state(|s, cx| {
        s.model.toggle(NodeKey::Session(refactor));
        cx.notify();
    });
    app.set_session_state(refactor_delegates[0], SessionState::Parked);
    expect(
        is_open(&mut app, refactor),
        "a tree the user opened stays open",
    )?;
    shots(&mut app, dir, "tree-reopened", &mut out)?;
    Ok(out)
}

/// A fleet for the "Idle Agents" shots: one working session whose delegates
/// are a mix of working, idle, parked and stopped, one of them idle itself but
/// with a working delegate of its own, plus a loose idle tab. Two sessions
/// inside the root's row fail late in the walk, to show the row flag.
struct IdleFleet {
    model: Model,
    root: SessionId,
    /// Idle all the way down: held by the root's "Idle Agents" row.
    review: SessionId,
    /// Idle itself, but a delegate of its own works: stays out of the row.
    draft: SessionId,
    draft_worker: SessionId,
    /// A direct member of the root's row.
    fix: SessionId,
    /// Below `review`, so folded two levels down.
    check: SessionId,
}

fn idle_fleet() -> IdleFleet {
    let (project, worktree) = place("feat/idle-agents");
    let mut fleet = Builder {
        project: project.id,
        worktree: worktree.id,
        sessions: Vec::new(),
    };
    let claude = || harness(HarnessKind::Claude, None);
    let codex = || harness(HarnessKind::Codex, None);
    let acp = |name| harness(HarnessKind::Acp, Some(name));

    let root = fleet.add(None, "Refactor the auth module", claude(), running());
    fleet.add(Some(root), "Map the call sites", claude(), running());
    let draft = fleet.add(
        Some(root),
        "Draft the migration",
        codex(),
        SessionState::Idle,
    );
    let draft_worker = fleet.add(Some(draft), "Run the schema checks", codex(), running());
    fleet.add(
        Some(draft),
        "Compare with staging",
        acp("goose"),
        SessionState::Idle,
    );
    fleet.add(
        Some(draft),
        "Dry-run on a copy",
        claude(),
        SessionState::Stopped,
    );
    fleet.add(
        Some(root),
        "Survey session stores",
        acp("antigravity"),
        SessionState::Idle,
    );
    let review = fleet.add(Some(root), "Review the diff", claude(), SessionState::Idle);
    let check = fleet.add(
        Some(review),
        "Check token expiry paths",
        codex(),
        SessionState::Parked,
    );
    fleet.add(
        Some(root),
        "Scripted fixture run",
        harness(HarnessKind::Fake, None),
        SessionState::Parked,
    );
    fleet.add(
        Some(root),
        "Bump the lockfile",
        claude(),
        SessionState::Stopped,
    );
    let fix = fleet.add(
        Some(root),
        "Fix the flaky retry",
        claude(),
        SessionState::Stopped,
    );
    fleet.add(
        None,
        "Why is the scheduler flaky?",
        acp("opencode"),
        SessionState::Idle,
    );
    let model = model_of(project, worktree, fleet.sessions);
    IdleFleet {
        model,
        root,
        review,
        draft,
        draft_worker,
        fix,
        check,
    }
}

/// The rows below the worktree as titles and `Idle Agents (n)`, indented by
/// depth, for the shots' assertions.
fn outline(app: &mut HeadlessApp) -> Vec<String> {
    app.with_state(|s, _| {
        let model = &s.model;
        model
            .rows()
            .iter()
            .filter_map(|row| {
                let is_unassigned = |id| {
                    model.session(id).is_some_and(|session| {
                        session.project.is_none() && session.worktree.is_none()
                    })
                };
                let (indent, label) = match row.key {
                    NodeKey::Unassigned => (
                        usize::from(row.depth),
                        format!("Other Sessions ({})", model.child_count(row.key)),
                    ),
                    NodeKey::Directory(id) => (
                        usize::from(row.depth),
                        format!(
                            "{} ({})",
                            model.directory_label(id)?,
                            model.child_count(row.key)
                        ),
                    ),
                    NodeKey::Session(id) => {
                        let indent = if is_unassigned(id) {
                            usize::from(row.depth)
                        } else {
                            usize::from(row.depth.saturating_sub(2))
                        };
                        (indent, model.session(id)?.title.to_string())
                    }
                    NodeKey::IdleGroup(_) => {
                        let indent = match row.key {
                            NodeKey::IdleGroup(id) if is_unassigned(id) => usize::from(row.depth),
                            _ => usize::from(row.depth.saturating_sub(2)),
                        };
                        (
                            indent,
                            format!("Idle Agents ({})", model.child_count(row.key)),
                        )
                    }
                    NodeKey::Queued(id) => {
                        let queued = model.queued_delegate(id)?;
                        let indent = if is_unassigned(queued.parent) {
                            usize::from(row.depth)
                        } else {
                            usize::from(row.depth.saturating_sub(2))
                        };
                        (indent, format!("[queued] {}", queued.title))
                    }
                    _ => return None,
                };
                Some(format!("{}{label}", "  ".repeat(indent)))
            })
            .collect()
    })
}

fn toggle(app: &mut HeadlessApp, key: NodeKey) {
    app.with_state(|s, cx| {
        s.model.toggle(key);
        cx.notify();
    });
}

/// Renders `sidebar-other-sessions-{dark,light}.png` into `dir`, checking the
/// directory grouping and the nested idle-delegate row; returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, a shot cannot be written,
/// a session falls under `$HOME`, or the rows are not what the model says.
pub fn render_other_sessions_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let (model, root) = other_sessions_fleet();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    expect(
        model.sessions().all(|session| {
            home.as_ref()
                .is_none_or(|home| !session.cwd.starts_with(home))
        }),
        "Other Sessions scene paths stay outside $HOME",
    )?;

    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, model)?;
    let mut out = Vec::new();
    app.select_first(|_, key| key == NodeKey::Session(root));
    toggle(&mut app, NodeKey::IdleGroup(root));
    expect(
        outline(&mut app)
            == [
                "Other Sessions (2)",
                "  /srv/scratch/notes (1)",
                "    Trace local cache invalidation",
                "      Map stale entry call sites",
                "      Idle Agents (2)",
                "        Inspect the cache key format",
                "        Draft a reproduction note",
                "  …/experiments/agent-sandbox (2)",
                "    Explore isolated build artifacts",
                "    Review artifact cleanup plan",
            ],
        "Other Sessions lists the directories, their sessions, and the idle group in row order",
    )?;
    shots(&mut app, dir, "other-sessions", &mut out)?;
    Ok(out)
}

/// Renders the "Idle Agents" shots into `dir` and checks the grouping on the
/// way (through the real event path):
/// `sidebar-idle-{collapsed,expanded,nested,regrouped,failed}-{dark,light}.png`;
/// returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, a shot cannot be written,
/// or the grouping is not what the rules say.
pub fn render_idle_group_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let IdleFleet {
        model,
        root,
        review,
        draft,
        draft_worker,
        fix,
        check,
    } = idle_fleet();
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, model)?;
    let mut out = Vec::new();

    // 1. Closed by default: the delegates that work, then one row for the idle
    //    ones. "Draft the migration" is idle but its worker is not, so it stays
    //    out, with its own idle delegates in its own row (it is outside every
    //    group, so it splits).
    app.select_first(|_, key| key == NodeKey::Session(root));
    expect(
        outline(&mut app)
            == [
                "Refactor the auth module",
                "  Map the call sites",
                "  Draft the migration",
                "    Run the schema checks",
                "    Idle Agents (2)",
                "  Idle Agents (5)",
                "Why is the scheduler flaky?",
            ],
        "an active root groups its idle delegates, recursively",
    )?;
    shots(&mut app, dir, "idle-collapsed", &mut out)?;

    // 2. The root's row opened, and a member selected: the members sit one
    //    level under the row, in their own order.
    toggle(&mut app, NodeKey::IdleGroup(root));
    app.select_first(|_, key| key == NodeKey::Session(review));
    expect(
        outline(&mut app).len() == 13,
        "the row shows its five members and the review's own delegate",
    )?;
    shots(&mut app, dir, "idle-expanded", &mut out)?;

    // 3. Below a member of the open row the delegates show directly: no
    //    second "Idle Agents" row inside it ("Review the diff" lists its
    //    delegate itself). "Draft the migration" is outside the row, so its
    //    own idle delegates still fold.
    toggle(&mut app, NodeKey::IdleGroup(draft));
    expect(
        outline(&mut app)
            == [
                "Refactor the auth module",
                "  Map the call sites",
                "  Draft the migration",
                "    Run the schema checks",
                "    Idle Agents (2)",
                "      Compare with staging",
                "      Dry-run on a copy",
                "  Idle Agents (5)",
                "    Survey session stores",
                "    Review the diff",
                "      Check token expiry paths",
                "    Scripted fixture run",
                "    Bump the lockfile",
                "    Fix the flaky retry",
                "Why is the scheduler flaky?",
            ],
        "a member's delegates show directly, never under a second row",
    )?;
    shots(&mut app, dir, "idle-nested", &mut out)?;

    // 4. The worker finishes: "Draft the migration" and its delegates fold
    //    into the root's row (now five), and the selection stays on screen.
    app.set_session_state(draft_worker, SessionState::Idle);
    expect(
        outline(&mut app).contains(&"  Idle Agents (6)".to_owned()),
        "a delegate whose subtree went idle joins the row",
    )?;
    shots(&mut app, dir, "idle-regrouped", &mut out)?;

    // 5. Two sessions fail inside the row, one a member and one folded two
    //    levels down. Failed is idle, so nothing moves; the row turns red and
    //    names the count (its tooltip: "Includes 2 failed").
    expect(
        app.with_state(|s, _| s.model.failed_in_group(root)) == 0,
        "no failure in the row yet",
    )?;
    let failure = || SessionState::Failed {
        reason: "exit 1".into(),
    };
    app.set_session_state(fix, failure());
    app.set_session_state(check, failure());
    expect(
        app.with_state(|s, _| s.model.failed_in_group(root)) == 2,
        "the row counts the failures inside it, whatever the depth",
    )?;
    expect(
        outline(&mut app).contains(&"  Idle Agents (6)".to_owned()),
        "failed sessions stay in the row",
    )?;
    shots(&mut app, dir, "idle-failed", &mut out)?;
    Ok(out)
}

/// A delegation of `parent` waiting for admission on `wait`, as the daemon's
/// `delegation_upserted` says it.
fn waiting(parent: &Session, child: SessionId, title: &str, wait: DelegationWait) -> Delegation {
    Delegation {
        child,
        parent: parent.id,
        root: parent.root,
        depth: parent.depth + 1,
        generation: 1,
        status: DelegationStatus::Queued,
        description: title.into(),
        created_at: Timestamp(0),
        updated_at: Timestamp(0),
        project: parent.project_id,
        phase: DelegationPhase::Queued,
        tool_item: None,
        reason: None,
        results: Vec::new(),
        notified: true,
        waiting_on: Some(wait),
        silent: false,
    }
}

/// Delivers `bodies` as daemon events and lets the app draw them.
fn deliver(app: &mut HeadlessApp, bodies: Vec<EventBody>) {
    let mut batch: Vec<Update> = bodies.into_iter().map(Update::Event).collect();
    app.push(&mut batch);
    app.settle();
}

/// Renders the queued-delegate shots into `dir` and checks the rows on the
/// way (through the real event path): `sidebar-queued-{rows,started}-{dark,light}.png`,
/// then `sidebar-silent-{open,closed}-{dark,light}.png`; returns the paths.
///
/// A working root has a working delegate, two delegations waiting for
/// admission with no session yet (one for a live session, one for a slot of
/// its tree) and a parked delegate whose follow-up waits for a live session.
/// Last, the working and the parked delegate show no sign of work for hours.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, a shot cannot be written,
/// or the rows are not what the rules say.
pub fn render_queued_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let (project, worktree) = place("feat/queued");
    let mut fleet = Builder {
        project: project.id,
        worktree: worktree.id,
        sessions: Vec::new(),
    };
    let claude = || harness(HarnessKind::Claude, None);
    let root = fleet.add(None, "Refactor the auth module", claude(), running());
    let map = fleet.add(Some(root), "Map the call sites", claude(), running());
    let parked = fleet.add(
        Some(root),
        "Bump the lockfile",
        harness(HarnessKind::Codex, None),
        SessionState::Parked,
    );
    let root_row = fleet.sessions[0].clone();
    let parked_row = fleet.sessions[2].clone();
    let model = model_of(project, worktree, fleet.sessions);
    let mut app = HeadlessApp::new(size(px(SIZE.0), px(SIZE.1)), ThemeMode::Dark, model)?;
    let mut out = Vec::new();

    let (audit, migration) = (SessionId::new(), SessionId::new());
    deliver(
        &mut app,
        vec![
            EventBody::DelegationUpserted(waiting(
                &root_row,
                audit,
                "Audit the session store",
                DelegationWait::LiveSessions,
            )),
            EventBody::DelegationUpserted(waiting(
                &root_row,
                migration,
                "Write the migration test",
                DelegationWait::TreeConcurrency,
            )),
            EventBody::DelegationUpserted(waiting(
                &root_row,
                parked,
                "Bump the lockfile",
                DelegationWait::LiveSessions,
            )),
        ],
    );
    // 1. The two without a session are rows of their own, busy delegates
    //    after the working one; the parked one keeps its row (in the open
    //    Idle Agents row here) with the queued glyph.
    toggle(&mut app, NodeKey::IdleGroup(root));
    app.select_first(|_, key| key == NodeKey::Session(root));
    expect(
        outline(&mut app)
            == [
                "Refactor the auth module",
                "  Map the call sites",
                "  [queued] Audit the session store",
                "  [queued] Write the migration test",
                "  Idle Agents (1)",
                "    Bump the lockfile",
            ],
        "queued delegates are listed under their parent",
    )?;
    expect(
        app.with_state(|s, _| {
            s.model.child_count(NodeKey::Session(root)) == 4
                && s.model.waiting_on(parked) == Some(DelegationWait::LiveSessions)
        }),
        "they count as delegates, and the parked one waits",
    )?;
    shots(&mut app, dir, "queued-rows", &mut out)?;
    // Each queued glyph has a rich tooltip that names the limit it waits
    // on: a row of its own, and the parked delegate's session row.
    for (key, says) in [
        (NodeKey::Queued(audit), "(max_live_sessions)"),
        (NodeKey::Queued(migration), "(max_tree_concurrency)"),
        (NodeKey::Session(parked), "(max_live_sessions)"),
    ] {
        let tip = queued_tip(&mut app, key)?;
        expect(
            tip.1.body().contains(says),
            &format!("{key:?}'s queued tooltip names {says}"),
        )?;
        if key == NodeKey::Queued(audit) {
            let y = app.mark_row_y(key)?;
            app.rich_tip_at(tip.0, y);
            let path = dir.join("sidebar-tip-queued-dark.png");
            app.screenshot(&path)?;
            out.push(path);
        }
    }

    // 2. The first is admitted: its session row takes the place of its row.
    let mut started = parked_row;
    started.id = audit;
    started.title = "Audit the session store".into();
    started.harness = claude();
    started.state = SessionState::Starting;
    let mut admitted = waiting(
        &root_row,
        audit,
        "Audit the session store",
        DelegationWait::LiveSessions,
    );
    admitted.waiting_on = None;
    admitted.status = DelegationStatus::Running;
    admitted.phase = DelegationPhase::Starting;
    deliver(
        &mut app,
        vec![
            EventBody::SessionUpserted(started),
            EventBody::DelegationUpserted(admitted),
        ],
    );
    expect(
        outline(&mut app)
            == [
                "Refactor the auth module",
                "  Map the call sites",
                "  Audit the session store",
                "  [queued] Write the migration test",
                "  Idle Agents (1)",
                "    Bump the lockfile",
            ],
        "an admitted delegate's session row replaces its queued row",
    )?;
    shots(&mut app, dir, "queued-started", &mut out)?;

    // 3. The working and the parked delegate show no sign of work: each row
    //    has the mark, then the closed row that hides one.
    let silent = |child, title| {
        let mut record = waiting(&root_row, child, title, DelegationWait::Other);
        record.waiting_on = None;
        record.status = DelegationStatus::Running;
        record.phase = DelegationPhase::Idle;
        record.silent = true;
        EventBody::DelegationUpserted(record)
    };
    let events = vec![
        silent(map, "Map the call sites"),
        silent(parked, "Bump the lockfile"),
    ];
    deliver(&mut app, events);
    let (top, group) = (NodeKey::Session(root), NodeKey::IdleGroup(root));
    let (busy, idle) = (NodeKey::Session(map), NodeKey::Session(parked));
    let marked = |app: &mut HeadlessApp, rows: &[NodeKey], bare: &[NodeKey]| -> Result<()> {
        for &key in rows {
            silence_tip(app, key)?.with_context(|| format!("no mark on {key:?}"))?;
        }
        for &key in bare {
            let none = silence_tip(app, key)?.is_none();
            expect(none, &format!("{key:?} has a mark"))?;
        }
        Ok(())
    };
    marked(&mut app, &[busy, idle], &[top, group])?;
    let x = silence_tip(&mut app, busy)?.context("no mark")?;
    let y = app.mark_row_y(busy)?;
    app.rich_tip_at(x, y);
    let path = dir.join("sidebar-tip-silent-dark.png");
    app.screenshot(&path)?;
    out.push(path);
    app.rich_tip_at(TIP_AWAY.0, TIP_AWAY.1);
    shots(&mut app, dir, "silent-open", &mut out)?;
    toggle(&mut app, group);
    app.settle();
    marked(&mut app, &[busy, group], &[top])?;
    shots(&mut app, dir, "silent-closed", &mut out)?;
    toggle(&mut app, top);
    app.settle();
    marked(&mut app, &[top], &[])?;
    Ok(out)
}

/// A pointer position on the detail page, away from every row.
const TIP_AWAY: (f32, f32) = (760.0, 320.0);

/// Where the pointer shows the `No sign of work` tooltip on `key`'s row, if it
/// has the mark. Sweeps the marks at the row's right.
fn silence_tip(app: &mut HeadlessApp, key: NodeKey) -> Result<Option<f32>> {
    let y = app.mark_row_y(key)?;
    let mut x = 377.0;
    while x > 200.0 {
        if let Some(tip) = app.rich_tip_at(x, y)
            && tip.title().map(AsRef::as_ref) == Some("No sign of work")
        {
            return Ok(Some(x));
        }
        x -= 3.0;
    }
    Ok(None)
}

/// The `Queued` tooltip of `key`'s row: where the pointer showed it, and the
/// tooltip. Sweeps the row's left gutter.
fn queued_tip(app: &mut HeadlessApp, key: NodeKey) -> Result<(f32, crate::ui::Tooltip)> {
    let y = app.mark_row_y(key)?;
    let mut x = 4.0;
    while x < 200.0 {
        if let Some(tip) = app.rich_tip_at(x, y)
            && tip.title().map(AsRef::as_ref) == Some("Queued")
        {
            return Ok((x, tip));
        }
        x += 3.0;
    }
    Err(anyhow::anyhow!("no Queued tooltip on {key:?}"))
}
