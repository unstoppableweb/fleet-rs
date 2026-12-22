//! Screenshots of background work: an idle session that waits on a shell job
//! and a subagent, its drawer closed and open, and the sidebar rows that show
//! it (the session's own glyph, a collapsed parent, a collapsed worktree).
//! Rendered headlessly like [`crate::headless`]'s; no window is ever opened.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::background::{BackgroundKind, BackgroundTask};
use fleet_core::model::{Session, SessionState};
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_protocol::EventBody;

use crate::bridge::Update;
use crate::headless::{HeadlessApp, expect};
use crate::model::NodeKey;
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::GlyphState;

/// A task that started `minutes` ago.
fn task(
    id: &str,
    kind: BackgroundKind,
    description: &str,
    minutes: i64,
    agent: Option<&str>,
) -> BackgroundTask {
    let mut task = BackgroundTask::new(id, kind, description)
        .started(Timestamp(Timestamp::now().as_millis() - minutes * 60_000));
    if let Some(agent) = agent {
        task = task.with_agent_type(agent);
    }
    task
}

/// Writes `tasks` and `state` onto session `id`, as the daemon's
/// `session_upserted` would.
fn upsert(
    app: &mut HeadlessApp,
    id: SessionId,
    state: SessionState,
    tasks: Vec<BackgroundTask>,
) -> Result<()> {
    let row = app
        .with_state(|s, _| s.model.session(id).cloned())
        .ok_or_else(|| anyhow!("session {id} is not in the model"))?;
    let session = Session {
        pinned: false,
        background: tasks,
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
        parent: row.parent,
        root: row.parent.unwrap_or(id),
        depth: row.depth,
        project_id: row.project,
        worktree_id: row.worktree,
        cwd: row.cwd,
        harness: row.harness,
        model: row.model,
        reasoning_effort: row.reasoning_effort,
        speed: row.speed,
        permission_mode: row.permission_mode,
        endpoint: None,
        title: row.title,
        state,
        native: fleet_core::model::NativeRef::default(),
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    };
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        session,
    ))]);
    app.settle();
    Ok(())
}

/// Collapses `key` if it is open.
fn collapse(app: &mut HeadlessApp, key: NodeKey) {
    app.with_state(|s, cx| {
        if s.model.is_expanded(key) {
            s.model.toggle(key);
        }
        cx.notify();
    });
}

/// The ids of `id`'s delegates.
fn delegates(app: &mut HeadlessApp, id: SessionId) -> Vec<SessionId> {
    app.with_state(|s, _| s.model.children(id).map(|c| c.id).collect())
}

/// Renders the background-work screenshots into `dir`; returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, the demo fleet lacks a
/// session with delegates, or a shot cannot be written.
pub fn render_background_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.open_transcript(sample::showcase(), Some("older".into()))?;
    app.settle();

    // The session in the owner's case: idle, and a polling loop on a long
    // gate script plus a reviewer subagent still running.
    let tasks = vec![
        task(
            "b1",
            BackgroundKind::Shell,
            "while [ ! -f /tmp/gate/done ]; do sleep 60; done",
            14,
            None,
        ),
        task(
            "b2",
            BackgroundKind::Shell,
            "./scripts/gate.sh --full GATE_TOKEN=s3cret",
            24,
            None,
        ),
        task(
            "b3",
            BackgroundKind::Agent,
            "Review the migration diff",
            3,
            Some("reviewer"),
        ),
    ];
    upsert(&mut app, id, SessionState::Idle, tasks)?;

    // Its delegates: the model keeps whatever states the demo gave them.
    let children = delegates(&mut app, id);
    let blocked = children
        .first()
        .copied()
        .ok_or_else(|| anyhow!("the session has no delegates"))?;

    // Sidebar roll-ups: a collapsed parent whose delegate waits, and a
    // collapsed worktree holding a waiting session. Both within the first
    // rows, so they are on screen.
    let rows: Vec<NodeKey> = app.with_state(|s, _| s.model.rows().iter().map(|r| r.key).collect());
    let parent = rows.iter().take(40).find_map(|key| match key {
        NodeKey::Session(other) if *other != id => app.with_state(|s, _| {
            let has_child = s.model.children(*other).next().is_some();
            has_child.then_some(*other)
        }),
        _ => None,
    });
    if let Some(parent) = parent {
        if let Some(child) = delegates(&mut app, parent).first().copied() {
            upsert(
                &mut app,
                child,
                SessionState::Idle,
                vec![task("d1", BackgroundKind::Shell, "npm run dev", 42, None)],
            )?;
        }
        collapse(&mut app, NodeKey::Session(parent));
    }
    let own_worktree = app.with_state(|s, _| s.model.session(id).and_then(|r| r.worktree));
    let parent_worktree =
        parent.and_then(|p| app.with_state(|s, _| s.model.session(p).and_then(|r| r.worktree)));
    let waiting_elsewhere = rows.iter().take(60).find_map(|key| match key {
        NodeKey::Session(other) => app.with_state(|s, _| {
            let r = s.model.session(*other)?;
            (r.parent.is_none()
                && r.worktree.is_some()
                && r.worktree != own_worktree
                && r.worktree != parent_worktree
                && s.model.children(*other).next().is_none())
            .then_some((*other, r.worktree?))
        }),
        _ => None,
    });
    if let Some((other, worktree)) = waiting_elsewhere {
        upsert(
            &mut app,
            other,
            SessionState::Idle,
            vec![
                task("e1", BackgroundKind::Shell, "cargo watch -x test", 5, None),
                task("e2", BackgroundKind::Shell, "tail -f build.log", 9, None),
            ],
        )?;
        collapse(&mut app, NodeKey::Worktree(worktree));
    }
    // Back on the session itself.
    app.select_first(|_, key| key == NodeKey::Session(id));
    app.settle();

    let (counts, below) = app.with_state(|s, _| {
        (
            s.model.totals(),
            parent.is_some_and(|p| s.model.has_background_below(p)),
        )
    });
    expect(
        counts.background >= 2,
        "the fleet counts the sessions that wait on background work",
    )?;
    expect(
        parent.is_none() || below,
        "a collapsed parent knows its delegate has background work",
    )?;

    // 1. Closed: the summary line, the header and the sidebar say it.
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("background-closed-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    // 2. Open: the list, with the delegate that needs a decision on top.
    app.toggle_theme();
    app.set_session_state(
        blocked,
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    );
    app.set_background_open(true);
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("background-open-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    // 3. Nothing running in the background: no drawer, an ordinary idle dot.
    app.toggle_theme();
    app.set_background_open(false);
    upsert(&mut app, id, SessionState::Idle, Vec::new())?;
    for child in delegates(&mut app, id) {
        app.set_session_state(child, SessionState::Stopped);
    }
    let path = dir.join("background-none-dark.png");
    app.screenshot(&path)?;
    written.push(path);

    // The reported regression: no own tasks, exactly one working delegate.
    upsert(
        &mut app,
        blocked,
        SessionState::Running {
            turn: TurnId::new(),
        },
        Vec::new(),
    )?;
    let (glyph, work, text) = app
        .with_state(|s, _| {
            let row = s.model.session(id)?;
            Some((
                GlyphState::for_session(&s.model, row),
                s.model.background_work(row),
                s.model.state_text(row),
            ))
        })
        .ok_or_else(|| anyhow!("selected session disappeared"))?;
    expect(
        glyph == GlyphState::Waiting && work.tasks == 0 && work.delegates == 1,
        "a delegate alone makes the parent and chip wait",
    )?;
    expect(
        text == "idle · waiting on 1 delegate",
        "the header names the delegate",
    )?;
    for open in [false, true] {
        app.set_background_open(open);
        for theme in ["dark", "light"] {
            if theme == "light" {
                app.toggle_theme();
            }
            let state = if open { "open" } else { "closed" };
            let path = dir.join(format!("background-delegate-{state}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
        app.toggle_theme();
    }
    app.set_background_open(false);

    // A running turn with work still going is running, not waiting.
    upsert(
        &mut app,
        id,
        SessionState::Running {
            turn: TurnId::new(),
        },
        vec![task("b1", BackgroundKind::Shell, "npm run gate", 2, None)],
    )?;
    let path = dir.join("background-running-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    Ok(written)
}
