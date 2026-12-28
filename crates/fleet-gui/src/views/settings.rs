//! The Settings page: preferences of the app, the running daemon, the
//! endpoint profiles (the account proxy), what the harnesses offer, and a way
//! into the plugin catalog.
//!
//! It fills the detail pane when the sidebar's Settings row (or `cmd-,`, or
//! the app menu's **Settings\u{2026}**) asks for it and goes away when anything in the
//! tree is selected, like the plugin manager. Its sections are peer views of
//! one context, so they are the shared tab strip above the page
//! ([`docs/design/pages.md`](../../../docs/design/pages.md)); nothing here owns
//! state: the page is rebuilt from [`AppState`] each frame and a click calls an
//! `AppState` method (`state/settings.rs`).
//!
//! The endpoints section is `settings_endpoints.rs`. The limits section's
//! editor and the endpoints section's account proxy card (both own text
//! fields) belong to the detail view, which owns their entities and hands
//! them in as elements (`views/detail.rs`, as it does for a worktree's
//! label).

use fleet_core::endpoint::NATIVE_ANTIGRAVITY_ACCOUNT_RISK_NOTICE;
use fleet_core::limits::{LimitApplies, LimitKey};
use fleet_core::model::{HarnessKind, OnRestart};
use fleet_core::setting_sources::SettingSource;
use fleet_protocol::{ClaudeSettingSources, SettingSourcesOrigin};
use gpui::{
    AnyElement, App, ClickEvent, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    SharedString, Styled as _, Window, div, prelude::FluentBuilder as _, px,
};

use crate::bridge::ConnState;
use crate::model::limits::{self as limit_text, GROUPS};
use crate::model::{
    AgentSignIn, HarnessEntry, LimitsState, SettingsSection, SourcesState, family_label,
};
use crate::prefs::SideWorktrees;
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme, ThemeMode};
use crate::ui::{
    Badge, BadgeTone, Button, ButtonSize, ButtonVariant, Choice, Dot, DotTone, Entry, EntryList,
    Fact, FactsSection, Icon, IconName, IconSize, InlineNote, NoteTone, Notice, NoticeIntent,
    PageHeader, Tab, TabBar, entry_fact, entry_fact_wrapped, entry_group, entry_member, space,
};
use crate::{clock, format};

/// Models listed in an open harness before "and n more".
const LISTED_MODELS: usize = 30;

type Handler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// A click that runs `f` on the state.
pub(super) fn on_state(
    state: &Entity<AppState>,
    f: impl Fn(&mut AppState, &mut gpui::Context<'_, AppState>) + 'static,
) -> Handler {
    let state = state.clone();
    Box::new(move |_, _, cx| {
        state.update(cx, |s, cx| f(s, cx));
    })
}

/// The strip of sections above the page.
pub(super) fn tabs(app: &AppState, state: &Entity<AppState>) -> TabBar {
    TabBar::new().tabs(
        SettingsSection::shown(app.mcp_features().catalog).map(|section| {
            let state = state.clone();
            Tab::new(("settings-tab", section as usize), section.label())
                .selected(app.settings.section == section)
                .on_click(move |_, _, cx| {
                    state.update(cx, |s, cx| s.show_settings_section(section, cx));
                })
        }),
    )
}

/// The page's header: the title, and what the showing section can do.
fn header(app: &AppState, state: &Entity<AppState>) -> PageHeader {
    let mut header = PageHeader::new("Settings")
        .leading(Icon::new(IconName::Settings).size(IconSize::Xl))
        .description(match app.settings.section {
            SettingsSection::General => "How fleet looks and which agents it offers.",
            SettingsSection::Daemon => "The fleetd this app is connected to, and its files.",
            SettingsSection::Endpoints if app.settings.endpoints.proxy().supported() => {
                "Send new Claude and Codex sessions through a CLIProxyAPI you run."
            }
            SettingsSection::Endpoints => {
                "Where new sessions send their model requests: a proxy you run, such as CLIProxyAPI."
            }
            SettingsSection::Canopy => {
                "The Canopy account this fleetd signs in to. fleetd keeps the key; the app never sees it."
            }
            SettingsSection::Harnesses => {
                "The agents registered with fleetd, and what Claude sessions read from your files."
            }
            SettingsSection::Limits => {
                "How far agents may delegate, how much they may queue, and how many sessions run at once."
            }
            SettingsSection::McpServers => {
                "MCP servers fleet manages for your sessions, and the ones plugins bring."
            }
            SettingsSection::Plugins => "Skills, commands, agents and MCP servers.",
        });
    if app.settings.section == SettingsSection::Endpoints {
        let busy = app.settings.endpoints.is_busy();
        header = header.action(
            Button::icon_only("refresh-endpoints", IconName::RefreshCw)
                .variant(ButtonVariant::Ghost)
                .on_click(on_state(state, |s, cx| {
                    s.list_endpoints(cx);
                    s.load_routes(cx);
                })),
        );
        // With the account proxy card, the card holds the page's primary and
        // **Add profile** lives under "Advanced".
        if !app.settings.endpoints.proxy().supported() {
            header = header.action(
                Button::new("add-endpoint", "Add profile")
                    .icon(IconName::Plus)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Primary)
                    .disabled(busy)
                    .on_click(on_state(state, AppState::add_endpoint)),
            );
        }
    }
    if app.settings.section == SettingsSection::McpServers {
        header = super::settings_mcp::header(app, state, header);
    }
    header
}

/// The page's sections, in order. `limit_editor` is the field of the limit
/// being edited, when one is; `proxy_card` is the account proxy card.
pub(super) fn page(
    app: &AppState,
    state: &Entity<AppState>,
    t: &Theme,
    limit_editor: Option<AnyElement>,
    proxy_card: Option<AnyElement>,
    cx: &App,
) -> Vec<AnyElement> {
    let mut page: Vec<AnyElement> = vec![header(app, state).into_any_element()];
    if let Some(error) = app.page_error() {
        page.push(super::action_error::notice(error.to_owned(), state).into_any_element());
    }
    match app.settings.section {
        SettingsSection::General => page.extend(general(app, state, t.mode)),
        SettingsSection::Daemon => page.extend(daemon(app, state, t, cx)),
        SettingsSection::Endpoints => {
            page.extend(super::settings_endpoints::sections(
                app, state, proxy_card, cx,
            ));
        }
        SettingsSection::Canopy => page.extend(super::settings_canopy::sections(app, state)),
        SettingsSection::Harnesses => page.extend(harnesses(app, state, t, cx)),
        SettingsSection::Limits => page.extend(limits(app, state, t, limit_editor)),
        SettingsSection::McpServers => page.extend(super::settings_mcp::sections(app, state, cx)),
        SettingsSection::Plugins => page.extend(plugins(app, state)),
    }
    page
}

// -- General -----------------------------------------------------------------------

fn choices(options: Vec<AnyElement>) -> AnyElement {
    div()
        .flex()
        .flex_row()
        .gap(px(6.))
        .children(options)
        .into_any_element()
}

pub(super) fn on_off(
    id: &'static str,
    state: &Entity<AppState>,
    on: bool,
    set: fn(&mut AppState, bool, &mut gpui::Context<'_, AppState>),
) -> AnyElement {
    let option = |label: &'static str, id: String, value: bool| {
        Choice::new(id, label, on == value)
            .on_click(on_state(state, move |s, cx| set(s, value, cx)))
            .into_any_element()
    };
    choices(vec![
        option("On", format!("{id}-on"), true),
        option("Off", format!("{id}-off"), false),
    ])
}

const fn theme_name(mode: ThemeMode) -> &'static str {
    match mode {
        ThemeMode::System => "System",
        ThemeMode::Dark => "Dark",
        ThemeMode::Light => "Light",
    }
}

/// `shown` is the palette in force now: `cmd-shift-t` flips it without
/// touching the saved choice.
fn general(app: &AppState, state: &Entity<AppState>, shown: ThemeMode) -> Vec<AnyElement> {
    let prefs = &app.settings.prefs;
    let effective = prefs.effective();
    let locks = prefs.locks();
    let theme = if locks.theme {
        Fact::new("Theme", format!("{}, set by --theme", theme_name(shown)))
    } else {
        Fact::element(
            "Theme",
            choices(
                [ThemeMode::System, ThemeMode::Dark, ThemeMode::Light]
                    .into_iter()
                    .map(|mode| {
                        Choice::new(("theme", mode as usize), theme_name(mode), shown == mode)
                            .on_click(on_state(state, move |s, cx| s.choose_theme(mode, cx)))
                            .into_any_element()
                    })
                    .collect(),
            ),
        )
    };
    let motion = match locks.reduce_motion {
        Some(forced) => Fact::new(
            "Reduce motion",
            format!(
                "{}, set by FLEET_REDUCE_MOTION",
                if forced { "On" } else { "Off" }
            ),
        ),
        None => Fact::element(
            "Reduce motion",
            on_off(
                "reduce-motion",
                state,
                effective.reduce_motion,
                AppState::choose_reduce_motion,
            ),
        ),
    };
    let side = effective.side_worktrees;
    let side_option = |mode: SideWorktrees, label: &'static str| {
        Choice::new(("side-worktrees", mode as usize), label, side == mode)
            .on_click(on_state(state, move |s, cx| {
                s.choose_side_worktrees(mode, cx);
            }))
            .into_any_element()
    };
    let group_side_worktrees = Fact::element(
        "Worktrees an agent created",
        choices(vec![
            side_option(SideWorktrees::Off, "Each on its own"),
            side_option(SideWorktrees::Nested, "Under the worktree that created it"),
            side_option(SideWorktrees::Flat, "Under the first worktree of the chain"),
        ]),
    )
    .stacked()
    .note("A worktree an agent made with fleet_delegate can be listed under the worktree its session worked in, or every one directly under the worktree the chain started from.");
    let developer = if locks.dev_harnesses {
        Fact::new(
            "Show developer harnesses",
            if app.demo {
                "On in the demo"
            } else {
                "On, set by --dev-harnesses or FLEET_GUI_DEV_HARNESSES"
            },
        )
    } else {
        Fact::element(
            "Show developer harnesses",
            on_off(
                "dev-harnesses",
                state,
                effective.dev_harnesses,
                AppState::choose_dev_harnesses,
            ),
        )
    };
    let mut out: Vec<AnyElement> = vec![
        FactsSection::new("Appearance")
            .fact(theme)
            .fact(motion)
            .into_any_element(),
        FactsSection::new("Sidebar")
            .fact(group_side_worktrees)
            .into_any_element(),
        FactsSection::new("Harness pickers")
            .fact(developer)
            .into_any_element(),
    ];
    out.extend(on_restart(app, state));
    out.push(
        InlineNote::new(
            NoteTone::Info,
            match prefs.path() {
                Some(path) => format!(
                    "Kept in {}. A launch flag or an environment variable overrides what is saved here.",
                    path.display()
                ),
                None => "Kept for this session only. A launch flag or an environment variable overrides what is chosen here."
                    .to_owned(),
            },
        )
        .into_any_element(),
    );
    out.push(
        InlineNote::new(
            NoteTone::Info,
            "The scripted harness is for developing fleet: it answers without a model.",
        )
        .into_any_element(),
    );
    if let Some(error) = prefs.save_error() {
        out.push(
            Notice::new(NoticeIntent::Destructive, "Could not save your preferences")
                .body(error.to_owned())
                .into_any_element(),
        );
    }
    out
}

/// What fleetd does with the sessions a shutdown interrupted, at its next
/// start, and with a turn a usage limit stopped: stored in the daemon, so
/// each shows only on one that has the choice.
fn on_restart(app: &AppState, state: &Entity<AppState>) -> Vec<AnyElement> {
    let restart = &app.settings.on_restart;
    let usage = &app.settings.usage_resume;
    let (restart_now, usage_now) = (restart.current(), usage.current());
    if restart_now.is_none() && usage_now.is_none() {
        return Vec::new();
    }
    let mut section = FactsSection::new("Sessions");
    if let Some(current) = restart_now {
        let option = |choice: OnRestart, label: &'static str| {
            Choice::new(("on-restart", choice as usize), label, current == choice)
                .on_click(on_state(state, move |s, cx| {
                    s.choose_on_restart(choice, cx);
                }))
                .into_any_element()
        };
        section = section.fact(
            Fact::element(
                "When the daemon restarts",
                choices(vec![
                    option(OnRestart::AutoResume, "Resume interrupted sessions"),
                    option(OnRestart::Manual, "List them for me to resume"),
                ]),
            )
            .stacked()
            .note("Applies the next time fleetd starts. Listed sessions wait under Interrupted Sessions in the sidebar."),
        );
    }
    if let Some(current) = usage_now {
        let option = |enabled: bool, label: &'static str| {
            Choice::new(
                ("usage-resume", usize::from(enabled)),
                label,
                current == enabled,
            )
            .on_click(on_state(state, move |s, cx| {
                s.choose_usage_resume(enabled, cx);
            }))
            .into_any_element()
        };
        section = section.fact(
            Fact::element(
                "When a usage limit stops a turn",
                choices(vec![
                    option(true, "Continue when the limit resets"),
                    option(false, "Leave it for me"),
                ]),
            )
            .stacked()
            .note("The continue shows under Scheduled, where you can cancel it. A message you send first replaces it."),
        );
    }
    let mut out = vec![section.into_any_element()];
    for model_saving_error in [
        (restart.is_saving(), restart.error()),
        (usage.is_saving(), usage.error()),
    ] {
        match model_saving_error {
            (true, _) => {
                out.push(InlineNote::new(NoteTone::Working, "Saving\u{2026}").into_any_element());
            }
            (false, Some(error)) => {
                out.push(
                    InlineNote::new(NoteTone::Destructive, error.to_owned()).into_any_element(),
                );
            }
            (false, None) => {}
        }
    }
    out
}

// -- Daemon ----------------------------------------------------------------------

fn connection(app: &AppState, t: &Theme) -> AnyElement {
    let (tone, text) = match &app.conn {
        ConnState::Connected(_) if app.demo => (DotTone::Filter, "Demo: no daemon".to_owned()),
        ConnState::Connected(_) => (DotTone::Success, "Connected".to_owned()),
        ConnState::Connecting => (DotTone::Attention, "Connecting".to_owned()),
        ConnState::Restarting => (DotTone::Attention, "Restarting".to_owned()),
        ConnState::Reconnecting { attempt } => (
            DotTone::Attention,
            format!("Reconnecting (attempt {attempt})"),
        ),
        ConnState::Failed { error } => (DotTone::Danger, format!("Cannot connect: {error}")),
    };
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::INLINE))
        .type_xs()
        .text_color(t.fg_secondary)
        .child(Dot::new(tone))
        .child(text)
        .into_any_element()
}

fn daemon(app: &AppState, state: &Entity<AppState>, t: &Theme, cx: &App) -> Vec<AnyElement> {
    let now = clock::now(cx);
    let mut status =
        FactsSection::new("Status").fact(Fact::element("Connection", connection(app, t)));
    if let Some(d) = &app.daemon {
        let info = &d.daemon;
        // Uptime and "started … ago" read the clock; draw again when either
        // next reads differently.
        let up_ms = u64::try_from(now.since(info.started_at).as_millis()).unwrap_or(u64::MAX);
        clock::redraw_in(
            cx,
            format::uptime_changes_in(up_ms).min(format::ago_changes_in(info.started_at, now)),
        );
        status = status
            .fact(Fact::new("Version", info.version.to_string()).mono())
            .fact(
                Fact::new(
                    "Build",
                    info.build.as_deref().unwrap_or("unknown").to_owned(),
                )
                .mono(),
            )
            .fact(Fact::new("Process id", info.pid.to_string()).mono())
            .fact(Fact::new(
                "Uptime",
                format!(
                    "{} (started {})",
                    format::uptime(up_ms),
                    format::ago(info.started_at, now)
                ),
            ));
        if let Some(rss) = d.rss_bytes {
            status = status.fact(Fact::new("Memory", format::bytes(rss)));
        }
        if let Some(github) = &d.github {
            status = status.fact(Fact::new("GitHub", github.clone()));
        }
    }
    let connected = matches!(app.conn, ConnState::Connected(_)) && !app.demo;
    let restart = Button::new("restart-fleetd", "Restart daemon")
        .icon(IconName::RotateCcw)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .disabled(!connected)
        .on_click(on_state(state, AppState::request_restart_daemon));
    status = status.fact(Fact::element("Restart fleetd", restart));
    let mut out: Vec<AnyElement> = vec![status.into_any_element()];
    if app.daemon.as_ref().is_some_and(|d| d.in_job) {
        out.push(
            InlineNote::new(
                NoteTone::Warning,
                "fleetd runs in a caller's job; it can end when the window that started it closes.",
            )
            .into_any_element(),
        );
    }
    out.push(
        InlineNote::new(
            NoteTone::Info,
            "A restart pauses every session that can resume and stops the rest. fleetd starts again next to this app, so a changed config.toml is read.",
        )
        .into_any_element(),
    );

    // Where its files are.
    if let Some(paths) = &app.settings.paths {
        let exists = app.settings.config_exists;
        let open = Button::new(
            "open-config",
            if exists == Some(true) {
                "Open in editor"
            } else {
                "Show folder"
            },
        )
        .icon(IconName::FilePen)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .on_click(on_state(state, AppState::open_config_file));
        let config_state = match exists {
            Some(true) => "Present",
            Some(false) => "Not created yet: fleetd uses its defaults",
            None => "Looking",
        };
        out.push(
            FactsSection::new("Files")
                .fact(
                    Fact::new("Data root", paths.home.display().to_string())
                        .mono()
                        .stacked(),
                )
                .fact(
                    Fact::new("Socket", paths.socket.display().to_string())
                        .mono()
                        .stacked(),
                )
                .fact(
                    Fact::new("Configuration", paths.config.display().to_string())
                        .mono()
                        .stacked(),
                )
                .fact(Fact::element(
                    "config.toml",
                    div()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(space::INLINE))
                        .type_xs()
                        .text_color(t.fg_tertiary)
                        .child(config_state)
                        .child(open),
                ))
                .into_any_element(),
        );
        out.push(
            InlineNote::new(
                NoteTone::Info,
                "fleetd does not report its configuration over the wire: config.toml is where it is set, and the account proxy and defaults below are read from it.",
            )
            .into_any_element(),
        );
    }

    // What it serves besides the app.
    if let Some(mcp) = app.daemon.as_ref().and_then(|d| d.mcp_http.as_ref()) {
        let value = if mcp.url.is_empty() {
            "Enabled, but not serving".to_owned()
        } else {
            mcp.url.clone()
        };
        let mut section =
            FactsSection::new("Services").fact(Fact::new("MCP over HTTP", value).mono());
        if let Some(error) = &mcp.error {
            section = section.fact(Fact::new("Reason", error.clone()));
        }
        out.push(section.into_any_element());
    }
    out
}

// -- Harnesses -------------------------------------------------------------------

fn capability_line(entry: &HarnessEntry) -> String {
    let c = &entry.caps;
    let mut have: Vec<&str> = Vec::new();
    if c.resume {
        have.push("resumes");
    }
    if c.interrupt {
        have.push("interrupts");
    }
    if c.steer_mid_turn {
        have.push("steers mid-turn");
    }
    if c.plugins {
        have.push("plugins");
    }
    if c.endpoint_routing {
        have.push("account proxy");
    }
    if have.is_empty() {
        "No optional capabilities reported".to_owned()
    } else {
        have.join(", ")
    }
}

/// The Antigravity agent's program and sign-in. fleetd reports neither the
/// configured `[antigravity] binary` nor a sign-in check, so the program and
/// the login command are the preset's defaults, and the sign-in state is
/// what its sessions showed (kept by the model, no scan here). No text from
/// a failure is ever shown as a command.
fn antigravity_sign_in(app: &AppState, cx: &App) -> AnyElement {
    let (state, command) = match app.model.agy_sign_in() {
        AgentSignIn::Unknown => (
            "Not checked yet. If a session asks for one, run this once:",
            true,
        ),
        AgentSignIn::Needed => ("Needed: the agent refused a session. Run this once:", true),
        AgentSignIn::Accepted => ("Signed in: the newest turn completed.", false),
    };
    let mut rows = vec![
        entry_fact(
            "Program",
            "agy acp ([antigravity] binary in config.toml)",
            true,
            cx,
        ),
        entry_fact("Sign-in", state, false, cx),
    ];
    if command {
        rows.push(
            div()
                .debug_selector(|| "agy-login-command".into())
                .child(entry_fact("Command", "agy acp --login", true, cx))
                .into_any_element(),
        );
        rows.push(entry_fact_wrapped(
            "",
            "If [antigravity] binary names another program, use its path in place of agy.",
            false,
            cx,
        ));
    }
    rows.push(
        div()
            .debug_selector(|| "agy-account-risk".into())
            .child(InlineNote::new(
                NoteTone::Warning,
                NATIVE_ANTIGRAVITY_ACCOUNT_RISK_NOTICE,
            ))
            .into_any_element(),
    );
    entry_group("Sign-in", rows, cx)
}

#[cfg(all(test, debug_assertions))]
mod tests {
    use fleet_core::{Capabilities, endpoint::AntigravityPreset, model::HarnessKind};
    use fleet_protocol::{HarnessAgentInfo, HarnessInfo};
    use gpui::{AppContext as _, TestAppContext, WindowAppearance, size};

    use super::*;
    use crate::bridge::Mailbox;
    use crate::model::{ANTIGRAVITY, ExpandDefaults, HarnessCatalog};

    #[gpui::test]
    fn antigravity_sign_in_and_risk_are_rendered_for_the_preset(cx: &mut TestAppContext) {
        check_antigravity_sign_in(cx, true);
    }

    #[gpui::test]
    fn a_custom_antigravity_bridge_has_no_preset_sign_in(cx: &mut TestAppContext) {
        check_antigravity_sign_in(cx, false);
    }

    fn check_antigravity_sign_in(cx: &mut TestAppContext, preset: bool) {
        let label = "Antigravity CLI";
        let list = vec![HarnessInfo {
            kind: HarnessKind::Acp,
            agents: vec![HarnessAgentInfo {
                select_options: Vec::new(),
                id: ANTIGRAVITY.into(),
                display_name: label.into(),
                unavailable_reason: Some("agy executable not found".into()),
                antigravity_preset: preset.then_some(AntigravityPreset::AutoRegistered),
                capabilities: Capabilities::default(),
                models: Vec::new(),
                effort_levels: Vec::new(),
                routed_catalogs: None,
            }],
            default_agent: None,
            capabilities: Capabilities::default(),
            models: Vec::new(),
            effort_levels: Vec::new(),
        }];
        let state = cx.update(|cx| {
            cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
            cx.new(|cx| {
                let mut state = AppState::new(cx, Mailbox::new(8), ExpandDefaults::default(), true);
                state.harnesses = HarnessCatalog::from_list(list, true);
                state.settings.toggle_harness(label);
                state
            })
        });
        let (_, cx) = cx.add_window_view(|_, _| HarnessPanel(state.clone()));
        cx.simulate_resize(size(px(1000.), px(1400.)));
        cx.run_until_parked();
        assert_eq!(cx.debug_bounds("agy-login-command").is_some(), preset);
        assert_eq!(cx.debug_bounds("agy-account-risk").is_some(), preset);
    }

    struct HarnessPanel(Entity<AppState>);

    impl gpui::Render for HarnessPanel {
        fn render(&mut self, _: &mut Window, cx: &mut gpui::Context<'_, Self>) -> impl IntoElement {
            let app = self.0.read(cx);
            div().children(harnesses(app, &self.0, cx.global::<Theme>(), cx))
        }
    }
}

fn harnesses(app: &AppState, state: &Entity<AppState>, t: &Theme, cx: &App) -> Vec<AnyElement> {
    let catalog = &app.harnesses;
    if !catalog.is_loaded() {
        return vec![div().w_full().h(px(160.)).into_any_element()];
    }
    let mut list = EntryList::new("Offered by this fleetd");
    for (ix, entry) in catalog.choices(app.dev_harnesses).enumerate() {
        let key = entry.label.clone();
        let open = app.settings.is_harness_open(&key);
        let toggle = state.clone();
        let family = family_label(entry.harness.kind);
        let mut e = Entry::new(("harness", ix), entry.label.clone())
            .summary(entry.unavailable_reason.clone().map_or_else(
                || capability_line(entry),
                |reason| format!("Unavailable: {reason}"),
            ))
            .facts(format!(
                "{} \u{b7} {}",
                family,
                match entry.models.len() {
                    0 => "any model id".to_owned(),
                    1 => "1 model".to_owned(),
                    n => format!("{n} models"),
                }
            ))
            .details(open, move |_, _, cx| {
                toggle.update(cx, |s, cx| {
                    s.settings.toggle_harness(&key);
                    cx.notify();
                });
            });
        if open {
            let mut rows: Vec<AnyElement> = entry
                .models
                .iter()
                .take(LISTED_MODELS)
                .map(|m| {
                    entry_member(
                        if m.is_default { "Default" } else { "Model" },
                        m.id.to_string(),
                        if m.name == m.id {
                            m.description.clone()
                        } else {
                            m.name.clone()
                        },
                        cx,
                    )
                })
                .collect();
            if entry.models.len() > LISTED_MODELS {
                rows.push(entry_fact(
                    format!("{} more", entry.models.len() - LISTED_MODELS),
                    "Not listed here",
                    false,
                    cx,
                ));
            }
            if rows.is_empty() {
                rows.push(entry_fact(
                    "Models",
                    "None listed: type any model id when starting a session",
                    false,
                    cx,
                ));
            }
            e = e.body(entry_group("Models", rows, cx));
            if entry.antigravity_preset.is_some() {
                e = e.body(antigravity_sign_in(app, cx));
            }
            if !entry.effort_levels.is_empty() {
                let levels = entry
                    .effort_levels
                    .iter()
                    .map(|l| crate::model::effort_label(l))
                    .collect::<Vec<_>>()
                    .join(", ");
                e = e.body(entry_group(
                    "Reasoning effort",
                    vec![entry_fact("Levels", levels, false, cx)],
                    cx,
                ));
            }
        }
        list = list.entry(e);
    }
    let mut out = vec![
        list.into_any_element(),
        InlineNote::new(
            NoteTone::Info,
            "fleetd lists what each agent can do and which models it offers. Whether an agent's own program is installed is found out when a session starts.",
        )
        .into_any_element(),
    ];
    // A choice for Claude only, and only when this fleetd runs Claude.
    if catalog
        .choices(true)
        .any(|e| e.harness.kind == HarnessKind::Claude)
    {
        out.extend(setting_sources(app, state, t));
    }
    out
}

/// What one source loads, said once beside its switch.
const fn source_note(source: SettingSource) -> &'static str {
    match source {
        SettingSource::User => {
            "Your own ~/.claude: settings, hooks, permission rules, enabled plugins, skills and global CLAUDE.md, in every session."
        }
        SettingSource::Project => {
            "The repository's CLAUDE.md, .claude/skills and .claude/settings.json, including its hooks."
        }
        SettingSource::Local => "The untracked .claude/settings.local.json and CLAUDE.local.md.",
    }
}

const fn source_label(source: SettingSource) -> &'static str {
    match source {
        SettingSource::User => "User",
        SettingSource::Project => "Project",
        SettingSource::Local => "Local",
    }
}

/// The On/Off pair of one source. Nothing answers a click while a change is
/// out (the model ignores it), so the pair stays as the daemon last said.
fn source_switch(state: &Entity<AppState>, source: SettingSource, on: bool) -> AnyElement {
    let option = |label: &'static str, value: bool| {
        Choice::new(
            SharedString::from(format!("source-{}-{label}", source.as_str())),
            label,
            on == value,
        )
        .on_click(on_state(state, move |s, cx| {
            s.set_setting_source(source, value, cx);
        }))
        .into_any_element()
    };
    choices(vec![option("On", true), option("Off", false)])
}

/// Where the sources in force come from, and the way back to `config.toml`.
fn sources_origin(
    info: ClaudeSettingSources,
    can_reset: bool,
    state: &Entity<AppState>,
    t: &Theme,
) -> AnyElement {
    let text = match info.origin {
        SettingSourcesOrigin::Stored => "Chosen here, stored by fleetd",
        SettingSourcesOrigin::Config => "config.toml",
        SettingSourcesOrigin::Default => "Default: none",
        SettingSourcesOrigin::Unknown => "Set by fleetd",
    };
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::INLINE))
        .type_xs()
        .text_color(t.fg_tertiary)
        .child(text)
        .when(can_reset, |d| {
            d.child(
                Button::new(
                    "reset-setting-sources",
                    if info.config.is_some() {
                        "Use config.toml"
                    } else {
                        "Reset"
                    },
                )
                .icon(IconName::RotateCcw)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(on_state(state, AppState::reset_setting_sources)),
            )
        })
        .into_any_element()
}

/// Settings > Harnesses > Claude setting sources: one switch per place Claude
/// Code reads settings, memory and skills from.
fn setting_sources(app: &AppState, state: &Entity<AppState>, t: &Theme) -> Vec<AnyElement> {
    let model = &app.settings.setting_sources;
    let info = match model.state() {
        // Room kept for the group until the daemon answers.
        SourcesState::Loading => return vec![div().w_full().h(px(200.)).into_any_element()],
        SourcesState::Unsupported => {
            return vec![
                InlineNote::new(
                    NoteTone::Info,
                    "This fleetd reads Claude's setting sources from config.toml when it starts and cannot change them here. A newer fleetd can.",
                )
                .into_any_element(),
            ];
        }
        SourcesState::Failed(reason) => {
            return vec![
                InlineNote::new(
                    NoteTone::Destructive,
                    format!("Could not read Claude's setting sources: {reason}"),
                )
                .into_any_element(),
            ];
        }
        SourcesState::Known(info) => info,
    };
    let mut section = FactsSection::new("Claude setting sources");
    for source in SettingSource::ALL {
        section = section.fact(
            Fact::element(
                source_label(source),
                source_switch(state, source, info.sources.contains(source)),
            )
            .note(source_note(source)),
        );
    }
    section = section.fact(Fact::element(
        "In force from",
        sources_origin(*info, model.can_reset() && !model.is_saving(), state, t),
    ));
    let mut out = vec![section.into_any_element()];
    if model.is_saving() {
        out.push(InlineNote::new(NoteTone::Working, "Saving\u{2026}").into_any_element());
    }
    if let Some(reason) = model.error() {
        out.push(
            InlineNote::new(NoteTone::Destructive, format!("Could not save: {reason}"))
                .into_any_element(),
        );
    }
    if !info.sources.project {
        out.push(
            InlineNote::new(
                NoteTone::Info,
                "Project is off: Claude agents do not read a repository's CLAUDE.md or its skills.",
            )
            .into_any_element(),
        );
    }
    out.push(
        InlineNote::new(
            NoteTone::Warning,
            "Hooks and allow rules in the files you load run in fleet sessions and can approve an agent's tool calls without asking you. A default permission mode in them does not apply: the session's own mode wins.",
        )
        .into_any_element(),
    );
    out.push(
        InlineNote::new(
            NoteTone::Info,
            "Applies to sessions started or resumed after a change. An agent already running keeps what it started with.",
        )
        .into_any_element(),
    );
    out
}

// -- Limits ----------------------------------------------------------------------

/// What one row says under its label: what the limit bounds, and when a
/// change applies if not at once.
fn limit_note(key: LimitKey, applies: LimitApplies) -> String {
    let what = limit_text::note(key);
    match applies {
        LimitApplies::Restart => format!("{what} Applies when fleetd restarts."),
        LimitApplies::Live | LimitApplies::Unknown => what.to_owned(),
    }
}

/// A row's value when it is not being edited: the value, where it comes
/// from, what runs until a restart, and the pencil (and **Reset** for a
/// stored value).
fn limit_value(
    app: &AppState,
    state: &Entity<AppState>,
    t: &Theme,
    key: LimitKey,
    ix: usize,
) -> Option<AnyElement> {
    let model = &app.settings.limits;
    let entry = model.entry(key)?;
    let quiet = |text: String| div().type_2xs().text_color(t.fg_tertiary).child(text);
    let mut origin = limit_text::origin_label(entry.origin).to_owned();
    if let Some(running) = entry.running {
        origin = format!(
            "{origin}, {} until restart",
            fleet_core::limits::format_value(entry.unit, running)
        );
    }
    let busy = model.is_saving();
    Some(
        div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE))
            .child(
                div()
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child(limit_text::shown_value(entry)),
            )
            .child(quiet(origin))
            .child(
                Button::icon_only(("edit-limit", ix), IconName::Pencil)
                    .disabled(busy)
                    .on_click(on_state(state, move |s, cx| s.edit_limit(key, cx))),
            )
            .when(model.can_reset(key), |d| {
                d.child(
                    Button::new(("reset-limit", ix), "Reset")
                        .icon(IconName::RotateCcw)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(on_state(state, move |s, cx| s.reset_limit(key, cx))),
                )
            })
            .into_any_element(),
    )
}

/// Settings > Limits: every agent limit the daemon reports, grouped, each
/// with its value, where it comes from, and an editor that checks what is
/// typed against the limit's unit and bounds.
fn limits(
    app: &AppState,
    state: &Entity<AppState>,
    t: &Theme,
    mut editor: Option<AnyElement>,
) -> Vec<AnyElement> {
    let model = &app.settings.limits;
    match model.state() {
        // Room kept for the groups until the daemon answers.
        LimitsState::Loading => return vec![div().w_full().h(px(480.)).into_any_element()],
        LimitsState::Unsupported => {
            return vec![
                InlineNote::new(
                    NoteTone::Info,
                    "This fleetd reads its limits from config.toml when it starts and cannot change them here. A newer fleetd can.",
                )
                .into_any_element(),
            ];
        }
        LimitsState::Failed(reason) => {
            return vec![
                InlineNote::new(
                    NoteTone::Destructive,
                    format!("Could not read the limits: {reason}"),
                )
                .into_any_element(),
            ];
        }
        LimitsState::Known(_) => {}
    }
    let mut out: Vec<AnyElement> = Vec::with_capacity(GROUPS.len() + 4);
    let mut ix = 0;
    for (title, keys) in GROUPS {
        let mut section = FactsSection::new(title);
        for key in keys.iter().copied() {
            ix += 1;
            let Some(entry) = model.entry(key) else {
                continue;
            };
            let applies = entry.applies;
            let value = if model.editing() == Some(key) {
                editor.take()
            } else {
                limit_value(app, state, t, key, ix)
            };
            let Some(value) = value else {
                continue;
            };
            section = section
                .fact(Fact::element(limit_text::label(key), value).note(limit_note(key, applies)));
        }
        out.push(section.into_any_element());
    }
    for text in model.notes() {
        out.push(InlineNote::new(NoteTone::Warning, text.clone()).into_any_element());
    }
    if let Some(key) = model.saving_key() {
        out.push(
            InlineNote::new(
                NoteTone::Working,
                format!("Saving {}\u{2026}", limit_text::label(key).to_lowercase()),
            )
            .into_any_element(),
        );
    }
    if let Some((key, reason)) = model.error() {
        out.push(
            InlineNote::new(
                NoteTone::Destructive,
                format!("{} was not saved: {reason}", limit_text::label(key)),
            )
            .into_any_element(),
        );
    }
    out.push(
        InlineNote::new(
            NoteTone::Info,
            "A value set here is stored by fleetd and used over config.toml; Reset goes back to config.toml, else the default. Lowering a limit stops nothing that is running: it holds back what starts next.",
        )
        .into_any_element(),
    );
    out.push(
        InlineNote::new(
            NoteTone::Info,
            "Agents cannot change these. They are told the limit in force when they reach it.",
        )
        .into_any_element(),
    );
    out
}

// -- Plugins ---------------------------------------------------------------------

fn plugins(app: &AppState, state: &Entity<AppState>) -> Vec<AnyElement> {
    let count = app.plugins.catalog().map(<[_]>::len);
    let value = match count {
        Some(n) => format!("{} in the catalog", format::int(n as u64)),
        None => "Reading the catalog".to_owned(),
    };
    vec![
        FactsSection::new("Catalog")
            .fact(Fact::element(
                "Plugins",
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .child(Badge::new(value).tone(BadgeTone::Neutral).muted(true))
                    .child(
                        Button::new("open-plugins", "Manage plugins")
                            .icon(IconName::Puzzle)
                            .size(ButtonSize::Compact)
                            .variant(ButtonVariant::Secondary)
                            .on_click(on_state(state, |s, cx| s.open_plugins_page(None, cx))),
                    ),
            ))
            .into_any_element(),
        InlineNote::new(
            NoteTone::Info,
            "Add, update and remove plugins on the Plugins page. Which plugin is on for a project or a session is chosen from that project's or session's own plugins panel.",
        )
        .into_any_element(),
    ]
}
