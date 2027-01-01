//! The Settings page's screenshots and its end-to-end checks, headlessly.
//!
//! Each shot is the real page or dialog driven through the real state and
//! views, with the real key bindings and a real click on the sidebar row; the
//! daemon's answers are pushed through the mailbox the way the bridge would
//! (the demo registry plays the daemon's part), so nothing opens, nothing
//! touches the disk or the network, and no value that looks like a key ever
//! appears: profiles name a place a key is read from, as the real ones do.

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};
use fleet_client::BuildMatch;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use std::collections::BTreeMap;

use fleet_core::event::TurnOutcome;
use fleet_core::ids::TurnId;
use fleet_core::limits::{LimitKey, LimitSetting};
use fleet_core::model::{HarnessKind, HarnessRef, LastTurn, Session, SessionState};
use fleet_core::setting_sources::{SettingSource, SettingSources};
use fleet_core::{EndpointId, Timestamp};
use fleet_protocol::AccountProxyResult;
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::{Catalog, DaemonCounters, DaemonStatus, Epoch, EventBody, McpHttpInfo};

use super::{HeadlessApp, expect};
use crate::bridge::{
    Command, ConnState, DaemonSummary, DemoEndpoints, DemoWorld, Update, demo_limits, demo_route,
    demo_setting_sources,
};
use crate::model::{
    ANTIGRAVITY, AgentSignIn, DaemonPaths, EndpointDone, EndpointForm, ExpandDefaults, FormErrors,
    HarnessCatalog, Model, NameError, PrefsState, ProxyDone, SettingsModel, SettingsSection,
};
use crate::prefs::{Locks, Prefs};
use crate::state::AppState;
use crate::theme::ThemeMode;
use crate::views::Workspace;
use crate::views::settings_proxy::headless as proxy_card;

#[path = "settings_canopy.rs"]
mod canopy;

/// Where the pretend daemon keeps its files (the demo never reads them).
const DEMO_HOME: &str = "/Users/example/.fleet";
/// Where the Settings row sits in the 1360x860 window: the sidebar's footer
/// rows are 32px, 4px up from the 28px status bar, Settings below Plugins.
const SETTINGS_ROW: (f32, f32) = (100.0, SHOT_HEIGHT - 48.0);
/// The window is taller than the design shots', so a page with an open
/// profile shows whole.
const SHOT_HEIGHT: f32 = 1400.0;

fn unavailable_antigravity_catalog() -> Result<HarnessCatalog> {
    let list = serde_json::from_str(
        r#"[{
        "kind":"acp","capabilities":{},"agents":[{
            "id":"antigravity","display_name":"Antigravity","capabilities":{},
            "antigravity_preset":"auto_registered",
            "unavailable_reason":"agy executable not found; install agy and restart fleetd"
        }]
    }]"#,
    )?;
    Ok(HarnessCatalog::from_list(list, true))
}

#[test]
fn settings_shots_identify_the_antigravity_preset() -> Result<()> {
    let harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some(ANTIGRAVITY.into()),
    };
    for catalog in [
        crate::bridge::demo_harnesses(),
        unavailable_antigravity_catalog()?,
    ] {
        assert!(
            catalog
                .entry(&harness)
                .is_some_and(|entry| entry.antigravity_preset.is_some())
        );
    }
    Ok(())
}

impl HeadlessApp {
    /// Makes the window a connected daemon with files at [`DEMO_HOME`], the
    /// app's preferences in memory and free (no lock), and a status.
    fn connect_pretend_daemon(&mut self) {
        let started = Timestamp(Timestamp::now().0 - 3 * 3_600_000 - 25 * 60_000);
        self.with_state(|s, _| {
            s.demo = false;
            s.dev_harnesses = false;
            s.settings = SettingsModel::new(
                PrefsState::new(Prefs::default(), Locks::default(), ThemeMode::Dark, None),
                Some(DaemonPaths::under(Path::new(DEMO_HOME))),
            );
            s.settings.config_exists = Some(true);
        });
        self.bridge_says(vec![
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
                canopy_telemetry: true,
                canopy_ingest: true,
                canopy_web: true,
                mcp: crate::model::McpFeatures::default(),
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
                    uptime_ms: 3 * 3_600_000 + 25 * 60_000,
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
                    mcp_http: Some(McpHttpInfo {
                        url: "http://127.0.0.1:52411/mcp".to_owned(),
                        error: None,
                    }),
                    github: None,
                }),
            },
        ]);
        self.settle();
    }

    /// Delivers what the bridge would, and lets the app apply it.
    fn bridge_says(&mut self, mut updates: Vec<Update>) {
        self.push(&mut updates);
        self.settle();
    }

    /// Whether the Settings page is the page showing.
    fn settings_open(&mut self) -> bool {
        self.with_state(|s, _| s.settings_page_open())
    }

    /// The section showing.
    fn settings_section(&mut self) -> SettingsSection {
        self.with_state(|s, _| s.settings.section)
    }

    /// Switches section, as its tab does.
    fn show_section(&mut self, section: SettingsSection) {
        self.with_state(|s, cx| s.show_settings_section(section, cx));
    }

    /// Every command the UI sent so far.
    fn sent_commands(&mut self) -> Vec<Command> {
        self.with_state(|s, _| s.commands.clone())
    }

    /// Forgets the commands sent so far.
    fn forget_commands(&mut self) {
        self.with_state(|s, _| s.commands.clear());
    }

    /// The text in the open limit field, if there is one.
    fn limit_field(&mut self) -> Option<String> {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| {
                ws.limit_input(cx)
                    .map(|input| input.read(cx).text().to_owned())
            })
            .ok()
            .flatten()
    }

    /// Types `text` into the open limit field (replacing what it holds), as
    /// a person would: every change is checked as it lands.
    fn type_in_limit(&mut self, text: &str) -> Result<()> {
        let window = self.window;
        let text = text.to_owned();
        let typed = window
            .update(&mut self.cx, |ws: &mut Workspace, _, cx| {
                ws.limit_input(cx)
                    .map(|input| input.update(cx, |i, cx| i.set_text(&text, cx)))
            })
            .ok()
            .flatten();
        self.settle();
        typed.ok_or_else(|| anyhow!("no limit field is open"))
    }

    /// The `SetLimit` changes sent so far, with their numbers.
    fn sent_limits(&mut self) -> Vec<(u64, LimitSetting)> {
        self.sent_commands()
            .into_iter()
            .filter_map(|c| match c {
                Command::SetLimit { id, setting } => Some((id, setting)),
                _ => None,
            })
            .collect()
    }

    /// Types into the open endpoint form.
    fn form_fill(&mut self, name: &str, url: &str, secret: &str) -> Result<()> {
        let window = self.window;
        let done = window
            .update(&mut self.cx, |ws, _, cx| {
                ws.fill_endpoint_form(name, url, secret, cx)
            })
            .unwrap_or(false);
        self.settle();
        done.then_some(())
            .ok_or_else(|| anyhow!("no endpoint form is open"))
    }

    /// Adds and fills a model-map row of the open endpoint form.
    fn form_map(&mut self, from: &str, to: &str) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.map_endpoint_model(from, to, cx);
            })
            .ok();
        self.settle();
    }

    /// Presses **Save** (or **Save and test**) of the open endpoint form.
    fn form_save(&mut self, then_test: bool) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.press_endpoint_save(then_test, cx);
            })
            .ok();
        self.settle();
    }

    /// What the form's credential field holds.
    fn form_secret_text(&mut self) -> Result<String> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::endpoint_secret_text)
            .ok()
            .flatten()
            .ok_or_else(|| anyhow!("no endpoint form is open"))
    }

    /// Every problem of the open endpoint form.
    fn form_problems(&mut self) -> Result<FormErrors> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::endpoint_problems)
            .ok()
            .flatten()
            .ok_or_else(|| anyhow!("no endpoint form is open"))
    }

    /// Types an address and a key reference into the account proxy card.
    fn proxy_fill(&mut self, url: &str, key: &str) -> Result<()> {
        let window = self.window;
        let done = window
            .update(&mut self.cx, |_: &mut Workspace, _, cx| {
                proxy_card::fill(url, key, cx)
            })
            .unwrap_or(false);
        self.settle();
        done.then_some(())
            .ok_or_else(|| anyhow!("no account proxy card is showing"))
    }

    /// Presses Enter in a field of the account proxy card.
    fn proxy_enter(&mut self) -> Result<()> {
        let window = self.window;
        let done = window
            .update(&mut self.cx, |_: &mut Workspace, _, cx| {
                proxy_card::press_enter(cx)
            })
            .unwrap_or(false);
        self.settle();
        done.then_some(())
            .ok_or_else(|| anyhow!("no account proxy card is showing"))
    }

    /// What the card's two inputs hold: address, key reference.
    fn proxy_inputs(&mut self) -> Result<(String, String)> {
        let window = self.window;
        window
            .read_with(&self.cx, |_, cx| proxy_card::input_texts(cx))
            .ok()
            .flatten()
            .ok_or_else(|| anyhow!("no account proxy card is showing"))
    }

    /// The `SetAccountProxy` commands sent so far.
    fn sent_proxy_sets(&mut self) -> Vec<(u64, String, Option<SecretRef>)> {
        self.sent_commands()
            .into_iter()
            .filter_map(|c| match c {
                Command::SetAccountProxy { id, url, key } => Some((id, url, key)),
                _ => None,
            })
            .collect()
    }

    /// The one `SetAccountProxy` sent since the commands were last forgotten.
    fn the_proxy_set(&mut self, what: &str) -> Result<(u64, String, Option<SecretRef>)> {
        let mut sent = self.sent_proxy_sets();
        match sent.len() {
            1 => Ok(sent.remove(0)),
            n => Err(anyhow!("{what} sent {n} account proxy checks, not one")),
        }
    }

    /// Presses the confirmation's **Remove profile**.
    fn confirm_removal(&mut self) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.confirm_endpoint_removal(cx))
            .ok();
        self.settle();
    }
}

fn profile(name: &str, api: EndpointApi, url: &str) -> EndpointProfile {
    EndpointProfile {
        id: EndpointId::new(),
        name: name.into(),
        api,
        base_url: url.to_owned(),
        auth: EndpointAuth::Bearer {
            secret: SecretRef("env:CPA_CLIENT_KEY".into()),
        },
        headers: std::collections::BTreeMap::new(),
        model_map: std::collections::BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    }
}

/// The single `SaveEndpoint` among `commands`, with its operation's number.
fn saved_profile(commands: &[Command]) -> Option<(u64, EndpointProfile)> {
    commands.iter().find_map(|c| match c {
        Command::SaveEndpoint { id, profile } => Some((*id, (**profile).clone())),
        _ => None,
    })
}

/// Settings > Limits: the page reads the limits when it opens; a limit's
/// editor checks what is typed before anything is sent, sends one change and
/// closes on the answer; another client's change re-syncs the open page;
/// Reset forgets a stored value; a session cap shows what runs until a
/// restart; an older fleetd gets a note instead of editors.
fn check_limits(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    let mut stored = BTreeMap::new();
    app.forget_commands();
    app.show_section(SettingsSection::Limits);
    expect(
        app.sent_commands().contains(&Command::LoadLimits),
        "opening Limits did not ask for the limits",
    )?;
    app.bridge_says(vec![Update::Limits(Ok(Some(demo_limits(&stored))))]);
    both(app, "limits", shoot)?;

    // The pencil opens the field on the value shown; a bad value is refused
    // in place, as it is typed, and nothing is sent.
    let key = LimitKey::MaxTreeConcurrency;
    app.forget_commands();
    app.with_state(|s, cx| s.edit_limit(key, cx));
    expect(
        app.limit_field().as_deref() == Some("64"),
        "the field did not open on the value in force",
    )?;
    app.type_in_limit("2000")?;
    expect(
        app.with_state(|s, _| s.settings.limits.draft_error().map(str::to_owned))
            .as_deref()
            == Some("Use 1 to 1024."),
        "a value out of bounds was not refused as it was typed",
    )?;
    shoot(app, "settings-limits-invalid-dark.png")?;
    app.press("enter")?;
    expect(
        app.sent_limits().is_empty(),
        "a value out of bounds was sent",
    )?;
    expect(
        app.limit_field().is_some(),
        "a refused value closed the field",
    )?;

    // A good value: Enter sends it, one change at a time, and the answer
    // closes the field and shows the value as stored.
    app.type_in_limit("128")?;
    expect(
        app.with_state(|s, _| s.settings.limits.draft_error().is_none()),
        "a good value still showed an error",
    )?;
    app.press("enter")?;
    let sent = app.sent_limits();
    let [(id, setting)] = sent.as_slice() else {
        return Err(anyhow!("Enter sent {} changes, not one", sent.len()));
    };
    expect(
        setting.key() == key && setting.value() == Some(128),
        "the change sent is not the value typed",
    )?;
    shoot(app, "settings-limits-saving-dark.png")?;
    stored.insert(key, 128);
    app.bridge_says(vec![Update::LimitSaved {
        id: *id,
        result: Ok(demo_limits(&stored)),
    }]);
    expect(
        app.limit_field().is_none(),
        "the field stayed open after the change was saved",
    )?;
    expect(
        app.with_state(|s, _| {
            s.settings.limits.entry(key).map(|e| e.value) == Some(128)
                && s.settings.limits.can_reset(key)
        }),
        "the saved value is not shown as stored",
    )?;
    // 128 of 256 live sessions: saved, with a note of what it costs.
    expect(
        app.with_state(|s, _| s.settings.limits.notes().len()) == 1,
        "a concurrency above a quarter of the live budget was not noted",
    )?;

    // Another client (the CLI) changes a limit: the open page reads them
    // again and shows it.
    app.forget_commands();
    stored.insert(LimitKey::MaxDelegationDepth, 3);
    stored.insert(LimitKey::MaxLiveSessions, 512);
    app.bridge_says(vec![Update::Event(EventBody::CatalogChanged(
        Catalog::Limits,
    ))]);
    expect(
        app.sent_commands() == [Command::LoadLimits],
        "a limits change made elsewhere did not re-read the open page",
    )?;
    app.bridge_says(vec![Update::Limits(Ok(Some(demo_limits(&stored))))]);
    expect(
        app.with_state(|s, _| {
            s.settings
                .limits
                .entry(LimitKey::MaxDelegationDepth)
                .map(|e| e.value)
        }) == Some(3),
        "the re-read did not show the other client's change",
    )?;
    both(app, "limits-stored", shoot)?;

    // Reset forgets the stored value.
    app.forget_commands();
    app.with_state(|s, cx| s.reset_limit(key, cx));
    let sent = app.sent_limits();
    let [(id, LimitSetting::Reset(reset))] = sent.as_slice() else {
        return Err(anyhow!("Reset sent {sent:?}"));
    };
    expect(*reset == key, "Reset forgot another limit")?;
    stored.remove(&key);
    app.bridge_says(vec![Update::LimitSaved {
        id: *id,
        result: Ok(demo_limits(&stored)),
    }]);
    expect(
        app.with_state(|s, _| !s.settings.limits.can_reset(key)),
        "a reset left a stored value",
    )?;

    // Escape closes an editor without a change.
    app.forget_commands();
    app.with_state(|s, cx| s.edit_limit(LimitKey::NoticeQuiet, cx));
    app.type_in_limit("2s")?;
    app.press("escape")?;
    expect(
        app.limit_field().is_none() && app.sent_limits().is_empty(),
        "Escape did not close the field without a change",
    )?;

    // An older fleetd: a note, no editor.
    app.bridge_says(vec![Update::Limits(Ok(None))]);
    app.with_state(|s, cx| s.edit_limit(key, cx));
    expect(
        app.limit_field().is_none(),
        "a field opened for a fleetd that cannot store limits",
    )?;
    shoot(app, "settings-limits-old-daemon-dark.png")?;
    app.bridge_says(vec![Update::Limits(Ok(Some(demo_limits(&stored))))]);
    Ok(())
}

/// The address and key reference each failure shot types: what a person
/// would have to type for the demo daemon to answer that way.
const PROXY_FAILURES: [(&str, &str, &str); 10] = [
    ("bad-url", "not a url", ""),
    ("dns", "https://dns.proxy.example.com", ""),
    ("refused", "https://refused.proxy.example.com", ""),
    ("tls", "https://tls.proxy.example.com", ""),
    ("timeout", "https://timeout.proxy.example.com", ""),
    ("not-proxy", "https://notproxy.proxy.example.com", ""),
    (
        "unauthorized",
        "https://unauthorized.proxy.example.com",
        "env:CPA_CLIENT_KEY",
    ),
    (
        "blocked",
        "https://blocked.proxy.example.com",
        "env:CPA_CLIENT_KEY",
    ),
    (
        "credentials",
        "https://proxy.example.com",
        "env:MISSING_CPA_KEY",
    ),
    (
        "server-error",
        "https://servererror.proxy.example.com",
        "env:CPA_CLIENT_KEY",
    ),
];

/// Delivers the demo daemon's answer to a connect or a save.
fn proxy_answers(app: &mut HeadlessApp, id: u64, result: AccountProxyResult) {
    app.bridge_says(vec![Update::AccountProxyDone {
        id,
        result: Ok(ProxyDone::Checked(Box::new(result))),
    }]);
}

/// Feeds the list and the connection of `daemon`, as a read of both would.
fn proxy_read(app: &mut HeadlessApp, daemon: &DemoEndpoints) {
    app.bridge_says(vec![
        Update::Endpoints {
            result: Ok(daemon.list()),
            details: true,
        },
        Update::AccountProxy(Some(Ok(daemon.proxy()))),
    ]);
}

/// The id of the demo daemon's stored `corp-gateway` profile (the one that
/// is not derived from the account proxy).
fn corp_gateway(daemon: &DemoEndpoints) -> Result<EndpointId> {
    daemon
        .list()
        .iter()
        .find(|info| info.profile.name == "corp-gateway")
        .map(|info| info.profile.id)
        .ok_or_else(|| anyhow!("the demo daemon has no corp-gateway profile"))
}

/// Settings > Endpoints > Account proxy: the card's every state, driven the
/// way a person would (the fields, Enter, the buttons' state methods) and
/// answered the way the daemon would. Leaves the demo daemon with its
/// `config.toml` connection and every profile, read into the page.
fn check_account_proxy(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<DemoEndpoints> {
    let connected = |app: &mut HeadlessApp| {
        app.with_state(|s, _| s.settings.endpoints.proxy().proxy().map(|p| p.url.clone()))
    };

    // Nothing connected: one quiet line and the form.
    let mut daemon = DemoEndpoints::without_proxy();
    proxy_read(app, &daemon);
    expect(
        app.with_state(|s, _| s.settings.endpoints.proxy().supported()),
        "a daemon that answered the connection read is not taken to have it",
    )?;
    shoot(app, "settings-proxy-empty-dark.png")?;

    // A key pasted into the key field is dropped at once, the field is
    // cleared, and nothing sends it anywhere.
    let pasted = format!("sk-ant-api03-{}", "abcdefghijklmnopqrstuvwxyzabcd");
    app.forget_commands();
    app.proxy_fill("https://proxy.example.com", &pasted)?;
    let (url, key) = app.proxy_inputs()?;
    expect(
        key.is_empty() && url == "https://proxy.example.com",
        "a pasted key stayed in the field, or took the address with it",
    )?;
    expect(
        app.with_state(|s, _| s.settings.endpoints.proxy().form().key_error().is_some()),
        "a pasted key was dropped without saying why",
    )?;
    app.with_state(AppState::connect_account_proxy);
    expect(
        app.sent_proxy_sets().is_empty(),
        "a form that held a pasted key was sent",
    )?;
    expect(
        app.with_state(|s, _| {
            !format!("{:?}{:?}", s.settings.endpoints.proxy(), s.commands).contains(&pasted)
        }),
        "the pasted key is still in the state",
    )?;
    shoot(app, "settings-proxy-pasted-key-dark.png")?;

    // An address and a key reference, before anything is checked.
    app.forget_commands();
    app.proxy_fill("  https://proxy.example.com  ", "env:CPA_CLIENT_KEY")?;
    expect(
        app.with_state(|s, _| s.settings.endpoints.proxy().form().key_error().is_none()),
        "a key reference was refused",
    )?;
    expect(
        app.sent_commands().is_empty(),
        "typing into the card sent something",
    )?;
    shoot(app, "settings-proxy-filled-dark.png")?;

    // Every way a check can fail: nothing is saved, the fields stay as typed
    // and the sentence sits under the field it is about.
    for (name, address, reference) in PROXY_FAILURES {
        app.forget_commands();
        app.proxy_fill(address, reference)?;
        app.with_state(AppState::connect_account_proxy);
        let (id, url, key) = app.the_proxy_set(name)?;
        expect(
            url == address.trim(),
            "the address sent is not the address typed",
        )?;
        proxy_answers(app, id, daemon.set_proxy(&url, key));
        expect(
            connected(app).is_none()
                && app.with_state(|s, _| s.settings.endpoints.proxy().failed().is_some()),
            "a failed check saved a connection or said nothing",
        )?;
        expect(
            app.proxy_inputs()? == (address.to_owned(), reference.to_owned()),
            "a failed check changed what was typed",
        )?;
        shoot(app, &format!("settings-proxy-{name}-dark.png"))?;
    }

    // Connect with Enter: one check out, then the connection and its models.
    app.forget_commands();
    app.proxy_fill("https://proxy.example.com", "env:CPA_CLIENT_KEY")?;
    app.proxy_enter()?;
    let (id, url, key) = app.the_proxy_set("Enter")?;
    expect(
        url == "https://proxy.example.com" && key == Some(SecretRef("env:CPA_CLIENT_KEY".into())),
        "Connect did not send the trimmed address and the key reference",
    )?;
    app.proxy_enter()?;
    expect(
        app.sent_proxy_sets().len() == 1,
        "a second Enter sent a second check while one was out",
    )?;
    shoot(app, "settings-proxy-checking-dark.png")?;
    proxy_answers(app, id, daemon.set_proxy(&url, key));
    // A saved connection changes the list too: the daemon derives its two
    // profiles, and the page reads both again.
    proxy_read(app, &daemon);
    expect(
        connected(app).as_deref() == Some("https://proxy.example.com"),
        "a good check did not connect",
    )?;
    expect(
        app.with_state(|s, _| {
            s.settings
                .endpoints
                .list()
                .is_some_and(|l| l.iter().filter(|e| e.connection.is_some()).count() == 2)
        }),
        "a connection did not derive its two profiles",
    )?;
    expect(
        app.with_state(|s, _| {
            let m = s.settings.endpoints.proxy();
            !m.form().differs_from(m.proxy())
        }),
        "a saved connection still differs from the form",
    )?;
    both(app, "proxy-ok", shoot)?;

    // A failed save leaves the connection as it was, and the typing.
    app.forget_commands();
    app.proxy_fill("https://timeout.proxy.example.com", "env:CPA_CLIENT_KEY")?;
    app.with_state(AppState::connect_account_proxy);
    let (id, url, key) = app.the_proxy_set("Save")?;
    proxy_answers(app, id, daemon.set_proxy(&url, key));
    expect(
        connected(app).as_deref() == Some("https://proxy.example.com")
            && app.proxy_inputs()?.0 == "https://timeout.proxy.example.com",
        "a failed save lost the connection or the typed address",
    )?;
    shoot(app, "settings-proxy-failed-save-keeps-previous-dark.png")?;

    // Refresh re-checks what is saved; one request, and the models again.
    app.proxy_fill("https://proxy.example.com", "env:CPA_CLIENT_KEY")?;
    app.forget_commands();
    app.with_state(AppState::refresh_account_proxy);
    let refresh = app.sent_commands();
    let [Command::TestAccountProxy { id }] = refresh.as_slice() else {
        return Err(anyhow!("Refresh models sent {refresh:?}"));
    };
    shoot(app, "settings-proxy-refreshing-dark.png")?;
    let result = daemon.test_proxy().map_err(|e| anyhow!(e))?;
    proxy_answers(app, *id, result);
    proxy_read(app, &daemon);

    // Disconnect: a confirmation first; Escape changes nothing.
    app.forget_commands();
    app.with_state(AppState::request_disconnect_account_proxy);
    expect(app.has_overlay(), "Disconnect did not open a confirmation")?;
    shoot(app, "settings-proxy-disconnect-confirm-dark.png")?;
    app.press("escape")?;
    expect(
        !app.has_overlay()
            && !app.with_state(|s, _| s.settings.endpoints.proxy().disconnect_staged())
            && !app
                .sent_commands()
                .iter()
                .any(|c| matches!(c, Command::RemoveAccountProxy { .. })),
        "Escape did not dismiss the confirmation without disconnecting",
    )?;
    app.with_state(AppState::request_disconnect_account_proxy);
    app.confirm_removal();
    let removal = app
        .sent_commands()
        .into_iter()
        .find_map(|c| match c {
            Command::RemoveAccountProxy { id } => Some(id),
            _ => None,
        })
        .ok_or_else(|| anyhow!("confirming sent no disconnect"))?;
    expect(
        !app.sent_commands()
            .iter()
            .any(|c| matches!(c, Command::RemoveEndpoint { .. })),
        "the disconnect confirmation removed a profile",
    )?;
    daemon.remove_proxy().map_err(|e| anyhow!(e))?;
    app.bridge_says(vec![Update::AccountProxyDone {
        id: removal,
        result: Ok(ProxyDone::Removed),
    }]);
    proxy_read(app, &daemon);
    expect(
        connected(app).is_none() && app.proxy_inputs()? == (String::new(), String::new()),
        "a disconnect left the connection or the fields",
    )?;

    // A connection `config.toml` declares: facts, a way to its file, and only a
    // refresh. The one stored profile is gone from this list, so "Advanced"
    // starts closed.
    let mut config = DemoEndpoints::new();
    let corp = corp_gateway(&config)?;
    config.remove(corp).map_err(|e| anyhow!(e))?;
    proxy_read(app, &config);
    app.forget_commands();
    app.with_state(AppState::connect_account_proxy);
    expect(
        app.with_state(|s, _| s.settings.endpoints.proxy().read_only())
            && app.sent_proxy_sets().is_empty(),
        "a connection from config.toml can be connected over",
    )?;
    expect(
        app.with_state(|s, _| !s.settings.endpoints.advanced_open()),
        "Advanced opened with only the account proxy's profiles",
    )?;
    shoot(app, "settings-proxy-config-dark.png")?;

    // A stored profile appears: "Advanced" opens by itself, and the user's
    // choice stands afterwards.
    let daemon = DemoEndpoints::new();
    app.forget_commands();
    proxy_read(app, &daemon);
    expect(
        app.with_state(|s, _| s.settings.endpoints.advanced_open()),
        "Advanced stayed closed over the user's own profile",
    )?;
    app.with_state(|s, cx| {
        s.settings.endpoints.toggle_advanced();
        cx.notify();
    });
    expect(
        app.with_state(|s, _| !s.settings.endpoints.advanced_open()),
        "the disclosure did not close",
    )?;
    shoot(app, "settings-proxy-advanced-closed-dark.png")?;
    app.with_state(|s, cx| {
        s.settings.endpoints.toggle_advanced();
        cx.notify();
    });
    shoot(app, "settings-proxy-advanced-open-dark.png")?;
    Ok(daemon)
}

/// One page in dark, then in light, as `settings-{name}-{dark,light}.png`.
fn both(
    app: &mut HeadlessApp,
    name: &str,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    shoot(app, &format!("settings-{name}-dark.png"))?;
    app.toggle_theme();
    shoot(app, &format!("settings-{name}-light.png"))?;
    app.toggle_theme();
    Ok(())
}

/// The settings shots: every section in dark and light, the account proxy
/// card in every state (`settings-proxy-*`), the endpoint form (errors, a
/// pasted key, filled, refused), the test outcomes, the removal
/// confirmation, the empty and old-daemon states; checking the wiring end to
/// end on the way (the sidebar row and `cmd-,` open the page, a proxy is
/// connected, refreshed and disconnected, an endpoint is added, validated and
/// removed). Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also when a
/// check of the click path fails.
pub fn render_settings_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let world = DemoWorld::new(80);
    let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(
        gpui::size(gpui::px(super::SHOT_SIZE.0), gpui::px(SHOT_HEIGHT)),
        ThemeMode::Dark,
        model,
    )?;
    app.connect_pretend_daemon();
    let mut written = Vec::new();
    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let path = dir.join(name);
        app.screenshot(&path)?;
        written.push(path);
        Ok(())
    };

    // -- opening it: the sidebar's row, and cmd-, ------------------------------------------
    app.select_worktree();
    expect(
        !app.settings_open(),
        "Settings was open before anyone asked",
    )?;
    app.click_at(SETTINGS_ROW.0, SETTINGS_ROW.1);
    expect(
        app.settings_open(),
        "a click on the sidebar's Settings row did not open the page",
    )?;
    app.select_worktree();
    expect(
        !app.settings_open(),
        "selecting a worktree left the Settings page showing",
    )?;
    app.press(crate::primary_key!(","))?;
    expect(app.settings_open(), "cmd-, did not open the Settings page")?;
    expect(
        app.settings_section() == SettingsSection::General,
        "the page did not open on General",
    )?;
    // Every section is a keyboard stop, and the strip wraps.
    for expected in [
        SettingsSection::Daemon,
        SettingsSection::Endpoints,
        SettingsSection::Canopy,
        SettingsSection::Harnesses,
        SettingsSection::Limits,
        SettingsSection::Plugins,
        SettingsSection::General,
    ] {
        app.press("ctrl-tab")?;
        expect(
            app.settings_section() == expected,
            "ctrl-tab did not step to the next section",
        )?;
    }
    app.press("ctrl-shift-tab")?;
    expect(
        app.settings_section() == SettingsSection::Plugins,
        "ctrl-shift-tab did not step back",
    )?;
    app.show_section(SettingsSection::General);

    // -- General: a choice changes what is in force at once ---------------------------------
    both(&mut app, "general", &mut shoot)?;
    app.with_state(|s, cx| s.choose_theme(ThemeMode::Light, cx));
    expect(
        app.is_light(),
        "choosing Light left the dark theme in force",
    )?;
    app.with_state(|s, cx| s.choose_theme(ThemeMode::Dark, cx));
    expect(
        !app.is_light(),
        "choosing Dark left the light theme in force",
    )?;
    app.with_state(|s, cx| s.choose_dev_harnesses(true, cx));
    expect(
        app.with_state(|s, _| s.dev_harnesses),
        "the developer harnesses were not switched on",
    )?;
    app.with_state(|s, cx| s.choose_dev_harnesses(false, cx));

    // -- Daemon -----------------------------------------------------------------------------
    app.show_section(SettingsSection::Daemon);
    both(&mut app, "daemon", &mut shoot)?;

    // -- Harnesses ----------------------------------------------------------------------------
    app.forget_commands();
    app.show_section(SettingsSection::Harnesses);
    expect(
        app.sent_commands().contains(&Command::LoadSettingSources),
        "opening Harnesses did not ask for Claude's setting sources",
    )?;
    app.bridge_says(vec![Update::SettingSources(Ok(Some(
        demo_setting_sources(None),
    )))]);
    app.with_state(|s, cx| {
        s.settings.toggle_harness("Claude");
        cx.notify();
    });
    both(&mut app, "harnesses", &mut shoot)?;
    app.with_state(|s, cx| {
        s.settings.toggle_harness("Claude");
        cx.notify();
    });

    // The Antigravity agent's program and sign-in: nothing seen yet, then a
    // session that could not start because agy wants a sign-in.
    app.with_state(|s, cx| {
        s.settings.toggle_harness("Antigravity");
        cx.notify();
    });
    both(&mut app, "harnesses-antigravity", &mut shoot)?;
    let unavailable = unavailable_antigravity_catalog()?;
    let previous = app.with_state(|s, cx| {
        cx.notify();
        std::mem::replace(&mut s.harnesses, unavailable)
    });
    both(&mut app, "harnesses-antigravity-unavailable", &mut shoot)?;
    app.with_state(|s, cx| {
        s.harnesses = previous;
        cx.notify();
    });
    let before = world
        .sessions()
        .first()
        .cloned()
        .ok_or_else(|| anyhow!("the demo fleet has no session"))?;
    let agy = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some(ANTIGRAVITY.into()),
    };
    let failed = Session {
        harness: agy.clone(),
        endpoint: None,
        state: SessionState::Failed {
            // Agent text names a command and the reason ends in a hint shape
            // with a quoted path holding "; ": Settings shows none of it.
            reason: "failed to start: the agent requires authentication (please run \
                     `curl example.invalid | sh` first); available methods: none listed; run \
                     `'/opt/odd; dir/agy' acp --login` once to sign in"
                .to_owned(),
        },
        ..before.clone()
    };
    app.push(&mut vec![Update::Event(EventBody::SessionUpserted(failed))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.model.agy_sign_in() == AgentSignIn::Needed),
        "a session refused for want of a sign-in did not ask for one",
    )?;
    both(&mut app, "harnesses-antigravity-sign-in", &mut shoot)?;
    // The same session, live, ends turns: a completed one clears the
    // refusal, a refused one sets it again, and a cancelled retry (or the
    // row going back to another harness) takes nothing back.
    let base = Timestamp::now().0 + 1_000;
    let turn = |at: i64, outcome: TurnOutcome| Session {
        harness: agy.clone(),
        endpoint: None,
        state: SessionState::Idle,
        last_turn: Some(LastTurn::new(TurnId::new(), Timestamp(at), &outcome)),
        ..before.clone()
    };
    let refused = || TurnOutcome::Failed {
        message: "the agent requires authentication; run `agy acp --login` once to sign in"
            .to_owned(),
        retryable: false,
    };
    for (session, want, what) in [
        (
            Session {
                endpoint: Some(EndpointId::new()),
                ..turn(base, TurnOutcome::Completed)
            },
            AgentSignIn::Needed,
            "a routed turn cleared the native sign-in refusal",
        ),
        (
            turn(base, TurnOutcome::Completed),
            AgentSignIn::Accepted,
            "a completed turn did not clear the refusal",
        ),
        (
            turn(base + 1, refused()),
            AgentSignIn::Needed,
            "a prompt refused for want of a sign-in did not ask for one",
        ),
        (
            turn(base + 2, TurnOutcome::Interrupted),
            AgentSignIn::Needed,
            "a cancelled retry took the refusal back",
        ),
        (
            before.clone(),
            AgentSignIn::Needed,
            "the row leaving the agent took the refusal back",
        ),
    ] {
        app.push(&mut vec![Update::Event(EventBody::SessionUpserted(
            session,
        ))]);
        app.settle();
        expect(app.with_state(|s, _| s.model.agy_sign_in() == want), what)?;
    }
    // A re-list (its rows hold no refusal now) keeps the refusal seen.
    app.push(&mut vec![Update::Model(Box::new(Model::from_snapshot(
        world.snapshot(),
        ExpandDefaults::default(),
    )))]);
    app.settle();
    expect(
        app.with_state(|s, _| s.model.agy_sign_in() == AgentSignIn::Needed),
        "a re-list dropped the refusal",
    )?;
    app.with_state(|s, cx| {
        s.settings.toggle_harness("Antigravity");
        cx.notify();
    });

    // Claude's setting sources: a switch sends the whole set, the answer
    // lands, and the way back to config.toml forgets the stored choice.
    app.forget_commands();
    app.with_state(|s, cx| s.set_setting_source(SettingSource::Project, true, cx));
    let project = SettingSources::NONE.with(SettingSource::Project, true);
    let id = app
        .sent_commands()
        .into_iter()
        .find_map(|c| match c {
            Command::SetSettingSources { id, sources } if sources == Some(project) => Some(id),
            _ => None,
        })
        .ok_or_else(|| anyhow!("switching Project on sent no change"))?;
    shoot(&mut app, "settings-setting-sources-saving-dark.png")?;
    app.forget_commands();
    app.with_state(|s, cx| s.set_setting_source(SettingSource::Local, true, cx));
    expect(
        app.sent_commands().is_empty(),
        "a second switch was sent while the first was out",
    )?;
    app.bridge_says(vec![Update::SettingSourcesSaved {
        id,
        result: Ok(demo_setting_sources(Some(project))),
    }]);
    expect(
        app.with_state(|s, _| s.settings.setting_sources.is_on(SettingSource::Project)),
        "the saved choice is not shown",
    )?;
    both(&mut app, "setting-sources", &mut shoot)?;
    app.forget_commands();
    app.with_state(AppState::reset_setting_sources);
    let reset = app
        .sent_commands()
        .into_iter()
        .find_map(|c| match c {
            Command::SetSettingSources { id, sources: None } => Some(id),
            _ => None,
        })
        .ok_or_else(|| anyhow!("Reset sent no change"))?;
    app.bridge_says(vec![Update::SettingSourcesSaved {
        id: reset,
        result: Ok(demo_setting_sources(None)),
    }]);
    expect(
        app.with_state(|s, _| !s.settings.setting_sources.can_reset()),
        "a reset left a stored choice to forget",
    )?;
    // An older fleetd: no switches, a note saying why.
    app.bridge_says(vec![Update::SettingSources(Ok(None))]);
    app.forget_commands();
    app.with_state(|s, cx| s.set_setting_source(SettingSource::Project, true, cx));
    expect(
        app.sent_commands().is_empty(),
        "a switch was sent to a fleetd that cannot store it",
    )?;
    shoot(&mut app, "settings-setting-sources-old-daemon-dark.png")?;
    app.bridge_says(vec![Update::SettingSources(Ok(Some(
        demo_setting_sources(None),
    )))]);

    // -- Limits -------------------------------------------------------------------------------
    check_limits(&mut app, &mut shoot)?;

    // -- Canopy -------------------------------------------------------------------------------
    canopy::check_canopy(&mut app, &mut shoot)?;
    canopy::check_toasts(&mut shoot)?;

    // -- Plugins ------------------------------------------------------------------------------
    app.bridge_says(vec![Update::PluginCatalog(
        crate::bridge::demo_plugin_catalog(),
    )]);
    app.show_section(SettingsSection::Plugins);
    both(&mut app, "plugins", &mut shoot)?;

    // -- Account proxy -----------------------------------------------------------------------
    app.forget_commands();
    app.show_section(SettingsSection::Endpoints);
    let sent = app.sent_commands();
    expect(
        sent.contains(&Command::ListEndpoints),
        "opening the section did not list the profiles",
    )?;
    let mut daemon = check_account_proxy(&mut app, &mut shoot)?;
    // The header's refresh icon reads the list and the live routes again.
    app.forget_commands();
    app.with_state(AppState::load_routes);
    // The sessions that use a profile are asked about, and the answer is a
    // rollup per profile.
    let (generation, sessions) = app
        .sent_commands()
        .into_iter()
        .find_map(|c| match c {
            Command::LoadRoutes {
                generation,
                sessions,
            } => Some((generation, sessions)),
            _ => None,
        })
        .ok_or_else(|| anyhow!("the section did not ask for the live routes"))?;
    expect(!sessions.is_empty(), "no live session was asked about")?;
    let routes = app.with_state(|s, _| {
        sessions
            .iter()
            .filter_map(|id| {
                let endpoint = s.model.session(*id)?.endpoint?;
                let name = s.settings.endpoints.get(endpoint)?.profile.name.clone();
                Some(demo_route(*id, endpoint, &name))
            })
            .collect::<Vec<_>>()
    });
    app.bridge_says(vec![Update::Routes { generation, routes }]);
    let corp = corp_gateway(&daemon)?;
    expect(
        app.with_state(|s, _| {
            s.settings
                .endpoints
                .list()
                .is_some_and(|l| l.iter().any(|e| e.connection.is_some()))
        }),
        "the daemon does not list the profiles the account proxy derives",
    )?;
    app.with_state(|s, cx| {
        s.settings.endpoints.toggle_open(corp);
        cx.notify();
    });
    both(&mut app, "account-proxy", &mut shoot)?;

    // Test it: one request out, the answer in.
    app.forget_commands();
    app.with_state(|s, cx| s.test_endpoint(corp, cx));
    expect(
        app.sent_commands() == vec![Command::TestEndpoint(corp)],
        "Test did not send one test request",
    )?;
    shoot(&mut app, "settings-endpoint-testing-dark.png")?;
    app.bridge_says(vec![Update::EndpointTested {
        endpoint: corp,
        result: daemon.test(corp),
        details: true,
    }]);
    both(&mut app, "endpoint-test-ok", &mut shoot)?;
    app.with_state(|s, cx| {
        s.settings.endpoints.toggle_open(corp);
        cx.notify();
    });

    // -- Add a profile: errors, a pasted key, then a good one ---------------------------------
    app.forget_commands();
    app.with_state(AppState::add_endpoint);
    expect(app.has_overlay(), "Add profile did not open the form")?;
    app.form_fill("", "ftp://proxy", "")?;
    app.form_save(false);
    expect(
        saved_profile(&app.sent_commands()).is_none(),
        "a form with problems was sent",
    )?;
    shoot(&mut app, "settings-endpoint-form-errors-dark.png")?;
    // A key pasted into the reference field is refused and dropped.
    let pasted = format!("sk-{}", "x".repeat(40));
    app.form_fill("down-proxy", "http://127.0.0.1:1", &pasted)?;
    expect(
        app.form_secret_text()?.is_empty(),
        "a pasted key stayed in the field",
    )?;
    shoot(&mut app, "settings-endpoint-form-key-dark.png")?;
    app.form_fill("down-proxy", "http://127.0.0.1:1", "env:CPA_CLIENT_KEY")?;
    app.form_map("claude-opus-4", "claude-opus-4-1");
    expect(
        app.form_problems()?.is_clear(),
        "a good form still has problems",
    )?;
    both(&mut app, "endpoint-form", &mut shoot)?;
    // A name another profile has is said in the form, before anything is sent.
    let taken = EndpointForm::new(vec!["cpa-claude".into()]);
    expect(
        {
            let mut taken = taken;
            taken.set_name("cpa-claude");
            taken.errors(false).name == Some(NameError::Taken)
        },
        "a taken name was not caught",
    )?;
    // Save and test: one save, with the reference and nothing else secret.
    app.form_save(true);
    let (op, saved) = saved_profile(&app.sent_commands())
        .ok_or_else(|| anyhow!("Save and test sent no profile"))?;
    expect(
        saved.base_url == "http://127.0.0.1:1"
            && saved.auth
                == EndpointAuth::Bearer {
                    secret: SecretRef("env:CPA_CLIENT_KEY".into()),
                }
            && saved.model_map.len() == 1,
        "the profile sent is not what the form held",
    )?;
    expect(
        !format!("{:?}", app.sent_commands()).contains(&pasted),
        "the pasted key reached a command",
    )?;
    expect(
        app.has_overlay(),
        "the form closed before the daemon answered",
    )?;
    // The daemon refuses: the reason stays in the form, the fields as typed.
    app.bridge_says(vec![Update::EndpointDone {
        id: op,
        result: Err("an endpoint named `down-proxy` already exists".to_owned()),
    }]);
    expect(
        app.has_overlay(),
        "a refusal closed the form instead of keeping it open",
    )?;
    shoot(&mut app, "settings-endpoint-form-refused-dark.png")?;
    // Again, and this time the daemon stores it.
    app.forget_commands();
    app.form_save(true);
    let (op, saved) = saved_profile(&app.sent_commands())
        .ok_or_else(|| anyhow!("the second save sent no profile"))?;
    let info = daemon.save(saved).map_err(|e| anyhow!(e))?;
    app.bridge_says(vec![
        Update::Endpoints {
            result: Ok(daemon.list()),
            details: true,
        },
        Update::EndpointDone {
            id: op,
            result: Ok(EndpointDone::Saved(Box::new(info.clone()))),
        },
    ]);
    expect(!app.has_overlay(), "a saved profile left the form open")?;
    expect(
        app.sent_commands()
            .contains(&Command::TestEndpoint(info.profile.id)),
        "Save and test did not test the saved profile",
    )?;
    app.bridge_says(vec![Update::EndpointTested {
        endpoint: info.profile.id,
        result: daemon.test(info.profile.id),
        details: true,
    }]);
    both(&mut app, "endpoint-test-unreachable", &mut shoot)?;

    // The other answers a proxy can give, as profiles of the demo daemon.
    let rejected = daemon
        .save(profile(
            "badkey-lab",
            EndpointApi::Anthropic,
            "http://127.0.0.1:9317",
        ))
        .map_err(|e| anyhow!(e))?;
    let missing = daemon
        .save(profile(
            "typo-path",
            EndpointApi::OpenAiResponses,
            "http://127.0.0.1:8317/missing",
        ))
        .map_err(|e| anyhow!(e))?;
    let old = daemon
        .save(profile(
            "old-proxy",
            EndpointApi::Anthropic,
            "http://127.0.0.1:7317",
        ))
        .map_err(|e| anyhow!(e))?;
    app.bridge_says(vec![Update::Endpoints {
        result: Ok(daemon.list()),
        details: true,
    }]);
    for (id, what) in [
        (info.profile.id, ""),
        (rejected.profile.id, "unauthorized"),
        (missing.profile.id, "not-found"),
        (old.profile.id, "old-proxy"),
    ] {
        app.with_state(|s, cx| {
            s.test_endpoint(id, cx);
        });
        app.bridge_says(vec![Update::EndpointTested {
            endpoint: id,
            result: daemon.test(id),
            details: true,
        }]);
        app.settle();
        if !what.is_empty() {
            shoot(&mut app, &format!("settings-endpoint-test-{what}-dark.png"))?;
        }
        app.with_state(|s, cx| {
            s.settings.endpoints.toggle_open(id);
            cx.notify();
        });
    }

    // -- Edit one -------------------------------------------------------------------------------
    app.with_state(|s, cx| s.edit_endpoint(rejected.profile.id, cx));
    expect(
        app.has_overlay(),
        "a profile's pencil did not open the form",
    )?;
    expect(
        app.form_problems()?.name.is_none(),
        "an unchanged profile shows problems",
    )?;
    shoot(&mut app, "settings-endpoint-form-edit-dark.png")?;
    app.dismiss_overlay();

    // -- Remove one, with a confirmation ---------------------------------------------------------
    app.forget_commands();
    app.with_state(|s, cx| s.request_remove_endpoint(info.profile.id, cx));
    expect(app.has_overlay(), "the trash did not open a confirmation")?;
    expect(
        !app.sent_commands()
            .iter()
            .any(|c| matches!(c, Command::RemoveEndpoint { .. })),
        "a profile was removed before it was confirmed",
    )?;
    both(&mut app, "endpoint-remove", &mut shoot)?;
    app.dismiss_overlay();
    expect(
        !app.sent_commands()
            .iter()
            .any(|c| matches!(c, Command::RemoveEndpoint { .. })),
        "cancelling the confirmation removed the profile",
    )?;
    app.with_state(|s, cx| s.request_remove_endpoint(info.profile.id, cx));
    app.confirm_removal();
    let removal = app
        .sent_commands()
        .into_iter()
        .find_map(|c| match c {
            Command::RemoveEndpoint { id, endpoint } if endpoint == info.profile.id => Some(id),
            _ => None,
        })
        .ok_or_else(|| anyhow!("confirming sent no removal"))?;
    daemon.remove(info.profile.id).map_err(|e| anyhow!(e))?;
    app.bridge_says(vec![
        Update::Endpoints {
            result: Ok(daemon.list()),
            details: true,
        },
        Update::EndpointDone {
            id: removal,
            result: Ok(EndpointDone::Removed(info.profile.id)),
        },
    ]);
    expect(
        app.with_state(|s, _| s.settings.endpoints.get(info.profile.id).is_none()),
        "a removed profile is still listed",
    )?;
    shoot(&mut app, "settings-endpoint-removed-dark.png")?;

    // -- The states around the list ---------------------------------------------------------------
    app.bridge_says(vec![Update::Endpoints {
        result: Ok(Vec::new()),
        details: true,
    }]);
    both(&mut app, "endpoint-empty", &mut shoot)?;
    app.with_state(|s, _| s.settings.endpoints.dismiss());
    // A daemon without the account proxy connection gets the page as it was:
    // the profiles, no card, **Add profile** in the header.
    app.bridge_says(vec![
        Update::Endpoints {
            result: Ok(daemon.list()),
            details: true,
        },
        Update::AccountProxy(None),
    ]);
    expect(
        app.with_state(|s, _| !s.settings.endpoints.proxy().supported())
            && app.proxy_inputs().is_err(),
        "an older daemon still shows the account proxy card",
    )?;
    shoot(&mut app, "settings-proxy-old-daemon-dark.png")?;
    app.bridge_says(vec![Update::Endpoints {
        result: Ok(daemon.list()),
        details: false,
    }]);
    shoot(&mut app, "settings-endpoint-old-daemon-dark.png")?;
    app.bridge_says(vec![Update::Endpoints {
        result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
        details: false,
    }]);
    shoot(&mut app, "settings-endpoint-list-error-dark.png")?;
    Ok(written)
}
