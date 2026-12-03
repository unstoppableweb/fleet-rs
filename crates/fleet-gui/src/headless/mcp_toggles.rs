//! The plugins & skills panel's "MCP servers" section, headlessly: a
//! project's defaults and a session's selection (with `pending`), the empty
//! catalog, many servers with no plugins, and the wiring: a click sends a one-entry patch, and a daemon
//! without the selection feature gets no section.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use compact_str::CompactString;
use fleet_core::mcp_servers::McpServerName;
use fleet_core::model::SessionState;
use fleet_core::plugins::{PluginPatch, PluginSelection, SessionPluginsInfo};
use fleet_core::{SessionId, TurnId};

use gpui::{px, size};

use super::{HeadlessApp, SHOT_SIZE, ThemeMode};
use crate::bridge::{
    Action, ConnState, DemoWorld, Update, demo_daemon_summary, demo_mcp_servers,
    demo_plugin_catalog,
};
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::state::OverlayRequest;

/// A selection of the demo plugins with `servers` switched on.
fn selection(plugins: &[&str], servers: &[&str]) -> PluginSelection {
    let mut s = PluginSelection::of(plugins.iter().copied());
    s.mcp_servers = servers.iter().map(|n| CompactString::from(*n)).collect();
    s.normalize();
    s
}

/// Connects the app to a demo daemon serving every MCP feature except, when
/// `selection` is false, the per-session selection.
fn connect(app: &HeadlessApp, selection: bool) {
    let mut summary = demo_daemon_summary();
    summary.mcp.selection = selection;
    app.push(&mut vec![Update::Conn(ConnState::Connected(summary))]);
}

/// Renders the project, session and empty toggle shots into `dir`; returns
/// the paths.
///
/// # Errors
///
/// When the headless renderer cannot start, a file cannot be written, or a
/// wiring check fails.
pub fn render_mcp_toggle_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    connect(&app, true);
    app.settle();
    let mut written = Vec::new();

    // A project's defaults: two managed servers on.
    if !app.select_first(|_, key| matches!(key, NodeKey::Project(_))) {
        return Err(anyhow!("demo fleet has no project"));
    }
    let project = app
        .with_state(|s, _| match s.model.selection() {
            Some(NodeKey::Project(p)) => Some(p),
            _ => None,
        })
        .ok_or_else(|| anyhow!("no project selected"))?;
    app.open_overlay(OverlayRequest::ProjectPlugins(project));
    app.push(&mut vec![
        Update::PluginCatalog(demo_plugin_catalog()),
        Update::McpServers(Ok(demo_mcp_servers())),
        Update::ProjectPlugins {
            project,
            selection: selection(&["ud-canopy-data"], &["github", "linear"]),
        },
    ]);
    app.settle();
    let path = dir.join("mcp-toggles-project-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    app.dismiss_overlay();

    // A session's selection, after a click: the pending notice shows.
    let session = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(
        session,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    let info = |pending| SessionPluginsInfo {
        session,
        project: None,
        selection: selection(&["ud-perf"], &["github"]),
        generation: 3,
        pending,
        supported: true,
    };
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        app.open_overlay(OverlayRequest::SessionPlugins(session));
        app.push(&mut vec![
            Update::PluginCatalog(demo_plugin_catalog()),
            Update::McpServers(Ok(demo_mcp_servers())),
            Update::SessionPlugins(Box::new(info(false))),
        ]);
        app.settle();
        if theme == "dark" {
            check_toggle_sends_patch(&mut app, session)?;
        } else {
            app.with_state(|s, cx| s.toggle_mcp("slack", cx));
            app.push(&mut vec![Update::SessionPlugins(Box::new(behind(session)))]);
        }
        app.settle();
        let path = dir.join(format!("mcp-toggles-session-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        app.dismiss_overlay();
    }
    if app.is_light() {
        app.toggle_theme();
    }

    // No managed servers yet.
    app.open_overlay(OverlayRequest::SessionPlugins(session));
    app.push(&mut vec![
        Update::PluginCatalog(demo_plugin_catalog()),
        Update::McpServers(Ok(Vec::new())),
        Update::SessionPlugins(Box::new(info(false))),
    ]);
    app.settle();
    let path = dir.join("mcp-toggles-empty-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    app.dismiss_overlay();

    // Many servers and no plugins: the toggles scroll in the bounded list.
    let template = demo_mcp_servers().remove(0);
    let many = (0..30)
        .map(|i| {
            let mut entry = template.clone();
            entry.config.name = McpServerName::new(format!("server-{i:02}"))?;
            Ok(entry)
        })
        .collect::<Result<Vec<_>>>()?;
    app.open_overlay(OverlayRequest::SessionPlugins(session));
    app.push(&mut vec![
        Update::PluginCatalog(Vec::new()),
        Update::McpServers(Ok(many.clone())),
        Update::SessionPlugins(Box::new(info(false))),
    ]);
    app.settle();
    let path = dir.join("mcp-toggles-many-no-plugins-dark.png");
    app.screenshot(&path)?;
    written.push(path);
    app.dismiss_overlay();

    // The same in a 600px window, with the notice: the list shortens and
    // the footer stays in reach.
    let world = DemoWorld::new(80);
    let mut short = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(600.)),
        ThemeMode::Dark,
        Model::from_snapshot(world.snapshot(), ExpandDefaults::default()),
    )?;
    connect(&short, true);
    short.settle();
    let in_short = short
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    short.open_overlay(OverlayRequest::SessionPlugins(in_short));
    short.push(&mut vec![
        Update::PluginCatalog(Vec::new()),
        Update::McpServers(Ok(many)),
        Update::SessionPlugins(Box::new(SessionPluginsInfo {
            session: in_short,
            pending: true,
            ..info(false)
        })),
    ]);
    short.settle();
    let path = dir.join("mcp-toggles-many-no-plugins-short-dark.png");
    short.screenshot(&path)?;
    written.push(path);

    check_no_section_without_selection(&mut app, session, &info(false))?;
    Ok(written)
}

/// What the daemon answers once `slack` is on: a newer generation the
/// running harness has not loaded yet.
fn behind(session: SessionId) -> SessionPluginsInfo {
    SessionPluginsInfo {
        session,
        project: None,
        selection: selection(&["ud-perf"], &["github", "slack"]),
        generation: 4,
        pending: true,
        supported: true,
    }
}

/// A click on `slack` flips it on screen at once and sends a one-entry
/// `enable_mcp` patch; a second click sends the matching `disable_mcp`.
fn check_toggle_sends_patch(app: &mut HeadlessApp, session: SessionId) -> Result<()> {
    let on = |app: &mut HeadlessApp| {
        app.with_state(|s, _| {
            s.plugins
                .selection()
                .is_some_and(|sel| sel.mcp_servers.iter().any(|n| n == "slack"))
        })
    };
    let sent = |app: &mut HeadlessApp| {
        app.with_state(|s, _| {
            s.sent
                .iter()
                .filter_map(|a| match a {
                    Action::UpdateSessionPlugins { session: id, patch } if *id == session => {
                        Some(patch.clone())
                    }
                    _ => None,
                })
                .collect::<Vec<PluginPatch>>()
        })
    };
    let one = |names: &[&str]| names.iter().map(|n| CompactString::from(*n)).collect();
    app.with_state(|s, _| s.sent.clear());
    if on(app) {
        return Err(anyhow!("slack started switched on"));
    }
    for (click, wanted) in [
        (
            1,
            PluginPatch {
                enable_mcp: one(&["slack"]),
                ..PluginPatch::default()
            },
        ),
        (
            2,
            PluginPatch {
                disable_mcp: one(&["slack"]),
                ..PluginPatch::default()
            },
        ),
    ] {
        app.with_state(|s, cx| s.toggle_mcp("slack", cx));
        app.settle();
        if on(app) != (click == 1) {
            return Err(anyhow!("click {click} did not flip slack on screen"));
        }
        let patches = sent(app);
        if patches.last() != Some(&wanted) || patches.len() != click {
            return Err(anyhow!("click {click} sent {patches:?}, wanted {wanted:?}"));
        }
    }
    // Leave it switched on for the shot, and say what the daemon then says:
    // the running harness has not taken it yet.
    app.with_state(|s, cx| s.toggle_mcp("slack", cx));
    app.push(&mut vec![Update::SessionPlugins(Box::new(behind(session)))]);
    app.settle();
    if !app.with_state(|s, _| s.plugins.pending()) {
        return Err(anyhow!("the panel did not show the daemon's pending flag"));
    }
    Ok(())
}

/// A daemon without `mcp_servers.selection`: the panel draws no "MCP
/// servers" section (it gates on the same `toggles()`) and a toggle sends
/// nothing.
fn check_no_section_without_selection(
    app: &mut HeadlessApp,
    session: SessionId,
    info: &SessionPluginsInfo,
) -> Result<()> {
    connect(app, false);
    app.settle();
    app.open_overlay(OverlayRequest::SessionPlugins(session));
    app.push(&mut vec![
        Update::PluginCatalog(demo_plugin_catalog()),
        Update::McpServers(Ok(demo_mcp_servers())),
        Update::SessionPlugins(Box::new(info.clone())),
    ]);
    app.settle();
    if app.with_state(|s, _| s.mcp_features().toggles()) {
        return Err(anyhow!(
            "the panel would show MCP toggles without the selection feature"
        ));
    }
    app.with_state(|s, _| s.sent.clear());
    app.with_state(|s, cx| s.toggle_mcp("slack", cx));
    let sent = app.with_state(|s, _| s.sent.len());
    app.dismiss_overlay();
    connect(app, true);
    app.settle();
    if sent != 0 {
        return Err(anyhow!(
            "a toggle without the selection feature sent {sent} actions"
        ));
    }
    Ok(())
}
