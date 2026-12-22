//! Screenshots of a turn that did not complete: a session opened after the
//! fact, with the turn-end row where the turn stopped, and the sidebar dot of a
//! session that is idle because its last turn failed. Rendered headlessly like
//! [`crate::headless`]'s; no window is ever opened.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::event::{Severity, TurnOutcome};
use fleet_core::model::{LastTurn, NativeRef, Session, SessionState};
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_protocol::EventBody;

use crate::bridge::Update;
use crate::headless::{HeadlessApp, expect};
use crate::model::{NodeKey, StateKind};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::GlyphState;

/// The reason in the field report.
const REASON: &str = "workspace routing discovery unauthorized (401)";

/// Sets session `id`'s state and last turn, as the daemon's `session_upserted`
/// does at a turn end.
fn upsert(app: &mut HeadlessApp, id: SessionId, last_turn: Option<LastTurn>) -> Result<()> {
    let row = app
        .with_state(|s, _| s.model.session(id).cloned())
        .ok_or_else(|| anyhow!("session {id} is not in the model"))?;
    let session = Session {
        pinned: false,
        background: Vec::new(),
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
        state: SessionState::Idle,
        native: NativeRef::default(),
        created_at: row.created_at,
        last_active_at: row.last_active_at,
        tab_order: row.tab_order,
        hidden: false,
        last_turn,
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
    };
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
        session,
    ))]);
    app.settle();
    Ok(())
}

/// The sidebar glyph and the header words of session `id`.
fn glyph_and_text(app: &mut HeadlessApp, id: SessionId) -> Result<(GlyphState, String)> {
    app.with_state(|s, _| {
        s.model.session(id).map(|row| {
            (
                GlyphState::for_session(&s.model, row),
                s.model.state_text(row),
            )
        })
    })
    .ok_or_else(|| anyhow!("session {id} is not in the model"))
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, both: bool) -> Result<Vec<PathBuf>> {
    let mut written = Vec::new();
    for theme in if both {
        &["dark", "light"][..]
    } else {
        &["dark"][..]
    } {
        if *theme == "light" {
            app.toggle_theme();
        }
        let path = dir.join(format!("{name}-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    if both {
        app.toggle_theme();
    }
    Ok(written)
}

/// Renders the turn-end screenshots into `dir`; returns the paths.
///
/// # Errors
///
/// Fails when the headless renderer is unavailable, the demo fleet has no
/// session to open, a check does not hold, or a shot cannot be written.
pub fn render_turn_end_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    // Waiting takes precedence over a failed turn, so this scene needs no work.
    expect(
        app.select_first(|model, key| {
            matches!(key, NodeKey::Session(id)
                if model.session(id).is_some_and(|row|
                    row.kind() == StateKind::Idle && !model.is_waiting(row)))
        }),
        "an idle demo session with no outstanding work",
    )?;

    // 1. Opened after the failure: the user's message, then the row where the
    // turn stopped, then (the daemon kept it) the session row's last turn.
    let failed = TurnOutcome::Failed {
        message: REASON.into(),
        retryable: false,
    };
    let items = vec![
        sample::user("Check why the build fails on CI."),
        sample::assistant("Looking at the workflow logs now."),
        sample::user("Any luck?"),
        sample::turn_end(failed.clone()),
    ];
    let id = app.open_transcript(items, None)?;
    let last = LastTurn::new(TurnId::new(), Timestamp::now(), &failed);
    upsert(&mut app, id, Some(last))?;
    let (glyph, text) = glyph_and_text(&mut app, id)?;
    expect(
        glyph == GlyphState::IdleFailed,
        "an idle session whose last turn failed shows the failed dot",
    )?;
    expect(
        text == "idle · last turn failed",
        "its state is still idle, and says why it is flagged",
    )?;
    written.extend(shot(&mut app, dir, "turn-end-failed", true)?);

    // 2. Interrupted, and a long reason that wraps.
    let long = TurnOutcome::Failed {
        message: format!(
            "{REASON}: the workspace routing discovery request was refused, so the agent \
             could not reach any model; sign in again and send the message once more"
        ),
        retryable: true,
    };
    let items = vec![
        sample::user("Run the migration."),
        sample::turn_end(TurnOutcome::Interrupted),
        sample::user("Try again, then."),
        sample::notice(
            Severity::Error,
            "rate_limited",
            "You have reached your 5-hour limit",
        ),
        sample::turn_end(long),
    ];
    app.open_transcript(items, None)?;
    written.extend(shot(&mut app, dir, "turn-end-long", true)?);

    // 3. The next turn that completes clears the row's flag: a plain idle dot.
    let ok = LastTurn::new(TurnId::new(), Timestamp::now(), &TurnOutcome::Completed);
    upsert(&mut app, id, Some(ok))?;
    let (glyph, _) = glyph_and_text(&mut app, id)?;
    expect(
        glyph == GlyphState::Idle,
        "a completed turn clears the flag",
    )?;
    written.extend(shot(&mut app, dir, "turn-end-cleared", false)?);
    Ok(written)
}
