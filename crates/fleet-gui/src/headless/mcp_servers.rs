//! Settings > MCP servers, headlessly: the page empty, populated with every
//! status and the plugins' servers, the add/edit form and the removal
//! confirmation.
//!
//! The daemon's answers are pushed through the mailbox the way the bridge
//! would; nothing opens (the sign-in page goes to a recording opener) and no
//! value is ever drawn: the demo servers hold slots, and the one value typed
//! here is a made-up word that leaves with the save request.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};
use fleet_client::BuildMatch;
use fleet_core::mcp_servers::{
    McpSecretSlotId, McpServerName, McpServerUsage, McpSignInResult, McpSignInStarted,
};
use fleet_core::{McpSignInId, ProjectId, Timestamp};
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::{DaemonCounters, DaemonStatus, Epoch};

use super::{HeadlessApp, expect};
use crate::bridge::{
    Command, ConnState, DaemonSummary, DemoWorld, Update, demo_mcp_servers, demo_plugin_catalog,
};
use crate::model::{
    DaemonPaths, ExpandDefaults, McpAuthKind, McpFeatures, McpForm, Model, PairList, PrefsState,
    SettingsModel, SettingsSection, SlotKey,
};
use crate::opener::{RecordingOpener, set_opener};
use crate::prefs::{Locks, Prefs};
use crate::theme::ThemeMode;

/// The window is taller than the design shots', so an open server shows whole.
const SHOT_HEIGHT: f32 = 1200.0;
/// What the sign-in shot's pretend daemon hands out to open.
const AUTHORIZE_URL: &str =
    "https://slack.com/oauth/v2/authorize?client_id=1234567890.0987654321&state=example";

fn name(s: &str) -> McpServerName {
    McpServerName::new(s).unwrap_or_else(|_| unreachable!("a fixed slug"))
}

impl HeadlessApp {
    /// Makes the window a connected daemon serving `mcp`, with the app's
    /// preferences in memory.
    fn connect_mcp_daemon(&mut self, mcp: McpFeatures) {
        let started = Timestamp(Timestamp::now().0 - 3_600_000);
        self.with_state(|s, _| {
            s.demo = false;
            s.settings = SettingsModel::new(
                PrefsState::new(Prefs::default(), Locks::default(), ThemeMode::Dark, None),
                Some(DaemonPaths::under(Path::new("/Users/example/.fleet"))),
            );
        });
        self.push(&mut vec![
            Update::Conn(ConnState::Connected(DaemonSummary {
                pid: 41234,
                version: "0.1.0".into(),
                started_at: started,
                build: BuildMatch::Same,
                reorder: false,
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
                mcp,
            })),
            Update::Status {
                at: Instant::now(),
                status: Box::new(DaemonStatus {
                    daemon: DaemonInfo {
                        pid: 41234,
                        version: "0.1.0".into(),
                        started_at: started,
                        build: Some("9fb64c6".into()),
                    },
                    epoch: Epoch(3),
                    uptime_ms: 3_600_000,
                    caller: None,
                    shared_sessions: None,
                    earlier_children: Vec::new(),
                    earlier_children_total: 0,
                    outside_callers_limited: false,
                    earlier_registry_problem: None,
                    codex_threads_problem: None,
                    agent_build_error: None,
                    store_copy: None,
                    in_job: false,
                    rss_bytes: Some(63 * 1024 * 1024),
                    counters: DaemonCounters::default(),
                    mcp_http: None,
                    github: None,
                }),
            },
        ]);
        self.settle();
    }

    /// Delivers what the bridge would, and lets the app apply it.
    fn mcp_bridge_says(&mut self, mut updates: Vec<Update>) {
        self.push(&mut updates);
        self.settle();
    }

    fn mcp_commands(&mut self) -> Vec<Command> {
        self.with_state(|s, _| std::mem::take(&mut s.commands))
    }

    /// Stages `form` and opens the form dialog over it, as the page's
    /// buttons do with the form they build.
    fn open_mcp_form(&mut self, form: McpForm) {
        self.with_state(|s, cx| {
            s.mcp.stage_form(form);
            s.overlay = Some(crate::state::OverlayRequest::McpServerForm);
            cx.notify();
        });
        self.settle();
    }
}

/// Renders the Settings > MCP servers shots into `dir`; returns the paths.
///
/// # Errors
///
/// When the headless renderer cannot start or a file cannot be written, or a
/// check of the wiring fails.
pub fn render_mcp_server_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let world = DemoWorld::new(40);
    let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(
        gpui::size(gpui::px(super::SHOT_SIZE.0), gpui::px(SHOT_HEIGHT)),
        ThemeMode::Dark,
        model,
    )?;
    let opened = Rc::new(RefCell::new(Vec::new()));
    app.cx
        .update(|cx| set_opener(cx, RecordingOpener(Rc::clone(&opened))));
    let mut written = Vec::new();
    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let path = dir.join(name);
        app.screenshot(&path)?;
        written.push(path);
        Ok(())
    };

    // -- gating: a daemon without the catalog has no section --------------------------------
    app.connect_mcp_daemon(McpFeatures::default());
    app.with_state(|s, cx| s.open_settings_page(Some(SettingsSection::General), cx));
    app.settle();
    let shown = app.with_state(|s, _| {
        SettingsSection::shown(s.mcp_features().catalog).any(|x| x == SettingsSection::McpServers)
    });
    expect(
        !shown,
        "a daemon without the MCP catalog showed the MCP servers tab",
    )?;
    app.with_state(|s, cx| s.show_settings_section(SettingsSection::McpServers, cx));
    expect(
        app.with_state(|s, _| s.settings.section) == SettingsSection::General,
        "show_settings_section(McpServers) switched without the catalog",
    )?;

    // -- empty ---------------------------------------------------------------------------
    app.connect_mcp_daemon(McpFeatures {
        catalog: true,
        selection: true,
        oauth: true,
    });
    app.mcp_commands();
    app.with_state(|s, cx| s.show_settings_section(SettingsSection::McpServers, cx));
    expect(
        app.mcp_commands().contains(&Command::ListMcpServers),
        "opening the section did not list the servers",
    )?;
    app.mcp_bridge_says(vec![
        Update::McpServers(Ok(Vec::new())),
        Update::PluginCatalog(Vec::new()),
    ]);
    shoot(&mut app, "mcp-settings-empty-dark.png")?;

    // -- populated, one server open ----------------------------------------------------------
    app.mcp_bridge_says(vec![
        Update::McpServers(Ok(demo_mcp_servers())),
        Update::PluginCatalog(demo_plugin_catalog()),
    ]);
    app.with_state(|s, cx| s.toggle_mcp_details(&name("slack"), cx));
    app.settle();
    shoot(&mut app, "mcp-settings-populated-dark.png")?;
    app.toggle_theme();
    shoot(&mut app, "mcp-settings-populated-light.png")?;
    app.toggle_theme();
    app.with_state(|s, cx| s.toggle_mcp_details(&name("slack"), cx));

    // -- a sign-in waiting for the browser ------------------------------------------------------
    app.with_state(|s, cx| s.sign_in_mcp(name("slack"), cx));
    let id = app
        .with_state(|s, _| s.mcp.sign_in().map(|s| s.id))
        .ok_or_else(|| anyhow!("Sign in started no sign-in"))?;
    expect(
        app.mcp_commands().contains(&Command::StartMcpSignIn {
            id,
            server: name("slack"),
        }),
        "Sign in did not ask fleetd to start one",
    )?;
    app.mcp_bridge_says(vec![Update::McpSignIn {
        id,
        update: crate::model::SignInUpdate::Started(Box::new(McpSignInStarted {
            attempt: McpSignInId::new(),
            authorize_url: AUTHORIZE_URL.to_owned(),
            redirect_uri: "http://127.0.0.1:3118/callback".to_owned(),
            expires_at: Timestamp(Timestamp::now().0 + 600_000),
        })),
    }]);
    expect(
        *opened.borrow() == [AUTHORIZE_URL.to_owned()],
        "the sign-in page was not handed to the (recording) opener exactly once",
    )?;
    shoot(&mut app, "mcp-settings-signing-in-dark.png")?;
    app.mcp_bridge_says(vec![Update::McpSignIn {
        id,
        update: crate::model::SignInUpdate::Finished(McpSignInResult::Cancelled),
    }]);

    // -- the form: add, edit, invalid -----------------------------------------------------------
    let taken = app.with_state(|s, _| s.mcp.names_except(None));
    let mut add = McpForm::new(taken.clone());
    "notion".clone_into(&mut add.name);
    "Pages and databases in the team workspace".clone_into(&mut add.description);
    "https://mcp.notion.com/mcp".clone_into(&mut add.url);
    add.auth = McpAuthKind::Bearer;
    app.open_mcp_form(add);
    expect(app.has_overlay(), "the add form did not open")?;
    shoot(&mut app, "mcp-settings-form-add-dark.png")?;
    app.dismiss_overlay();

    app.with_state(|s, cx| s.edit_mcp_server(&name("slack"), cx));
    app.settle();
    expect(app.has_overlay(), "the pencil did not open the edit form")?;
    shoot(&mut app, "mcp-settings-form-edit-dark.png")?;
    app.dismiss_overlay();

    // A server with stored values: each says so and offers Clear, none shows.
    app.with_state(|s, cx| s.edit_mcp_server(&name("github"), cx));
    app.settle();
    expect(app.has_overlay(), "the pencil did not open the edit form")?;
    shoot(&mut app, "mcp-settings-form-edit-stored-dark.png")?;
    app.dismiss_overlay();

    // A stdio server: a field per argument, and its variables.
    app.with_state(|s, cx| s.edit_mcp_server(&name("filesystem"), cx));
    app.settle();
    expect(app.has_overlay(), "the pencil did not open the edit form")?;
    shoot(&mut app, "mcp-settings-form-edit-stdio-dark.png")?;
    app.dismiss_overlay();

    let mut invalid = McpForm::new(taken);
    "github".clone_into(&mut invalid.name);
    "mcp.example.com/mcp".clone_into(&mut invalid.url);
    invalid.add_pair(PairList::Headers);
    "X Team".clone_into(&mut invalid.headers[0].key);
    expect(invalid.submit().is_err(), "an invalid form was accepted")?;
    app.open_mcp_form(invalid);
    shoot(&mut app, "mcp-settings-form-invalid-dark.png")?;
    app.dismiss_overlay();

    // -- a typed value leaves with the save and nowhere else -----------------------------------
    let typed = "example-typed-value";
    let held = app.with_state(|s, cx| {
        let github = name("github");
        let entry = s.mcp.get(&github)?;
        let mut form = McpForm::edit(entry, s.mcp.names_except(Some(&github)));
        form.set_value(SlotKey::Bearer, typed);
        let save = form.submit().ok()?;
        s.save_mcp_server(save, cx)?;
        Some(form.holds_values())
    });
    expect(
        held == Some(false),
        "the form still held the typed value after submit",
    )?;
    let sent = app.mcp_commands();
    let carried = sent.iter().any(|c| {
        matches!(c, Command::SaveMcpServer { save, .. }
            if save.secrets.iter().any(|(slot, _)| *slot == McpSecretSlotId::Bearer))
    });
    expect(carried, "the save request did not carry the bearer value")?;
    let kept = sent.iter().any(|c| {
        matches!(c, Command::SaveMcpServer { save, .. }
            if save.secrets.iter().any(|(_, value)| value.expose().contains(typed)))
    });
    expect(!kept, "the recorded save kept the typed value")?;
    let op = app
        .with_state(|s, _| s.mcp.op().map(|o| o.id))
        .ok_or_else(|| anyhow!("the save started no operation"))?;
    app.mcp_bridge_says(vec![Update::McpDone {
        id: op,
        result: Err("the example ends here".to_owned()),
    }]);
    app.with_state(crate::state::AppState::dismiss_mcp_outcome);

    // -- removal, with where it is used ---------------------------------------------------------
    app.with_state(|s, cx| s.request_remove_mcp_server(name("github"), cx));
    expect(
        app.mcp_commands()
            .contains(&Command::LoadMcpUsage(name("github"))),
        "the removal did not ask where the server is used",
    )?;
    app.mcp_bridge_says(vec![Update::McpUsage {
        server: name("github"),
        result: Ok(McpServerUsage {
            project_defaults: vec![ProjectId::new(), ProjectId::new()],
            sessions: Vec::new(),
            session_total: 7,
            live_sessions: 2,
        }),
    }]);
    expect(app.has_overlay(), "the trash did not open the confirmation")?;
    shoot(&mut app, "mcp-settings-remove-dark.png")?;
    app.dismiss_overlay();
    app.with_state(crate::state::AppState::cancel_mcp_removal);

    Ok(written)
}
