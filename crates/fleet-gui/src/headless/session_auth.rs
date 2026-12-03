//! Authentication drawer captures and behavior checks. Uses the actual
//! workspace in `HeadlessAppContext`; no native window or live daemon.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::model::{HarnessKind, SessionState};

use super::{HeadlessApp, expect};
use crate::bridge::{
    Command, ConnState, DemoEndpoints, Update, cpa_claude_id, demo_daemon_summary,
};
use crate::model::NodeKey;
use crate::theme::ThemeMode;
use crate::transcript::sample;

/// Render the current Native, Proxy and generic Endpoint routes, switching,
/// refusals, busy/unsupported states and an unavailable catalog.
///
/// # Errors
/// Returns renderer, behavior-check or image-writing failures.
pub fn render_session_auth_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    expect(
        app.select_first(|model, key| match key {
            NodeKey::Session(id) => model
                .session(id)
                .is_some_and(|row| row.harness.kind == HarnessKind::Claude && row.parent.is_none()),
            _ => false,
        }),
        "a Claude conversation exists",
    )?;
    let id = app
        .selected_session()
        .ok_or_else(|| anyhow!("no session selected"))?;
    app.open_transcript(sample::showcase(), None)?;
    app.with_state(|state, cx| -> Result<()> {
        let mut row = state
            .model
            .session(id)
            .cloned()
            .ok_or_else(|| anyhow!("missing session"))?;
        row.state = SessionState::Idle;
        row.endpoint = None;
        row.has_native = true;
        row.background.clear();
        row.awaits_plan = false;
        state.model.upsert_session(row);
        state.model.flush();
        cx.notify();
        Ok(())
    })?;
    app.push(&mut vec![Update::Endpoints {
        result: Ok(DemoEndpoints::default().list()),
        details: true,
    }]);
    app.settle();
    app.window.update(&mut app.cx, |workspace, _, cx| {
        workspace
            .session_view(cx)
            .clone()
            .update(cx, |view, cx| view.set_details_open(true, cx));
    })?;
    app.settle();
    let before = app.with_state(|state, _| state.commands.len());
    for _ in 0..8 {
        app.draw();
    }
    expect(
        app.with_state(|state, _| state.commands.len()) == before,
        "rendering the drawer sent no fresh catalog reads",
    )?;

    let mut paths = Vec::new();
    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let path = dir.join(format!(
            "session-auth-{name}-{}.png",
            if app.is_light() { "light" } else { "dark" }
        ));
        app.screenshot(&path)?;
        paths.push(path);
        Ok(())
    };
    for _ in 0..2 {
        shoot(&mut app, "native")?;
        app.with_state(|state, cx| state.switch_session_auth(id, Some(cpa_claude_id()), cx));
        expect(app.with_state(|state, _| matches!(state.commands.last(), Some(Command::UpdateSessionEndpoint { session, endpoint: Some(endpoint) }) if *session == id && *endpoint == cpa_claude_id())), "proxy selection sends the same session and compatible profile")?;
        shoot(&mut app, "switching")?;
        app.with_state(|state, cx| -> Result<()> {
            let mut row = state
                .model
                .session(id)
                .cloned()
                .ok_or_else(|| anyhow!("missing session"))?;
            row.endpoint = Some(cpa_claude_id());
            row.state = SessionState::Parked;
            state.model.upsert_session(row);
            state.model.flush();
            cx.notify();
            Ok(())
        })?;
        app.push(&mut vec![Update::SessionEndpointSettled {
            session: id,
            result: Ok(()),
        }]);
        app.settle();
        shoot(&mut app, "proxy")?;
        app.with_state(|state, cx| state.switch_session_auth(id, None, cx));
        expect(app.with_state(|state, _| matches!(state.commands.last(), Some(Command::UpdateSessionEndpoint { session, endpoint: None }) if *session == id)), "native selection is explicit None on the same session")?;
        app.push(&mut vec![Update::SessionEndpointSettled { session: id, result: Err("The turn started before authentication could change. Wait for it to finish and try again.".to_owned()) }]);
        app.settle();
        expect(
            app.with_state(|state, _| state.session_error(id).is_some()),
            "a refusal stays in the session",
        )?;
        shoot(&mut app, "refused")?;
        app.with_state(|state, cx| -> Result<()> {
            state.action_error = None;
            let generic = state
                .settings
                .endpoints
                .list()
                .into_iter()
                .flatten()
                .find(|info| info.connection.is_none())
                .ok_or_else(|| anyhow!("missing generic endpoint"))?
                .profile
                .id;
            let mut row = state
                .model
                .session(id)
                .cloned()
                .ok_or_else(|| anyhow!("missing session"))?;
            row.endpoint = Some(generic);
            state.model.upsert_session(row);
            state.model.flush();
            cx.notify();
            Ok(())
        })?;
        shoot(&mut app, "endpoint")?;
        app.set_session_state(
            id,
            SessionState::Running {
                turn: fleet_core::TurnId::new(),
            },
        );
        shoot(&mut app, "busy")?;
        app.set_session_state(id, SessionState::Parked);
        app.push(&mut vec![Update::Conn(ConnState::Connected(
            crate::bridge::DaemonSummary {
                session_endpoint: false,
                canopy_telemetry: false,
                canopy_ingest: false,
                canopy_web: false,
                ..demo_daemon_summary()
            },
        ))]);
        app.settle();
        shoot(&mut app, "older-daemon")?;
        app.push(&mut vec![Update::Conn(ConnState::Connected(
            demo_daemon_summary(),
        ))]);
        app.with_state(|state, cx| -> Result<()> {
            let mut row = state
                .model
                .session(id)
                .cloned()
                .ok_or_else(|| anyhow!("missing session"))?;
            row.endpoint = None;
            row.state = SessionState::Idle;
            state.model.upsert_session(row);
            state.model.flush();
            cx.notify();
            Ok(())
        })?;
        app.toggle_theme();
    }
    app.window.update(&mut app.cx, |_, window, cx| {
        window.resize(gpui::size(gpui::px(520.), gpui::px(860.)));
        window.bounds_changed(cx);
    })?;
    app.window.update(&mut app.cx, |workspace, window, cx| {
        workspace.set_sidebar_width(220., window, cx);
    })?;
    app.settle();
    shoot(&mut app, "narrow")?;
    app.toggle_theme();
    shoot(&mut app, "narrow")?;
    app.toggle_theme();
    app.window.update(&mut app.cx, |_, window, cx| {
        window.resize(gpui::size(gpui::px(1360.), gpui::px(860.)));
        window.bounds_changed(cx);
    })?;
    app.settle();
    app.push(&mut vec![Update::Endpoints {
        result: Err("fleetd disconnected".to_owned()),
        details: true,
    }]);
    app.settle();
    shoot(&mut app, "unavailable")?;
    expect(app.select_worktree(), "a worktree can still be selected")?;
    shoot(&mut app, "worktree")?;
    expect(
        app.select_first(|_, key| matches!(key, NodeKey::Project(_))),
        "a project can still be selected",
    )?;
    shoot(&mut app, "project")?;
    Ok(paths)
}
