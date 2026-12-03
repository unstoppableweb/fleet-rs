//! Settings > Account proxy: the daemon's endpoint profiles, each with the
//! result of its last test, which sessions use it and how their requests
//! have fared.
//!
//! fleet does not run a proxy or manage its accounts (a design decision): the
//! user runs `CLIProxyAPI`, and this
//! page configures and validates the address fleetd sends sessions to. The
//! page holds no state; the data is [`EndpointsModel`](crate::model::EndpointsModel).
//!
//! When the daemon has the account proxy connection, the section is the
//! account proxy card (`settings_proxy.rs`) and, behind "Advanced: other
//! endpoints", the profiles that are not derived from it.

use fleet_core::endpoint::{EndpointApi, EndpointAuth, EndpointVia};
use fleet_core::model::HarnessKind;
use fleet_protocol::{EndpointInfo, EndpointSource};
use gpui::{AnyElement, App, Entity, IntoElement, ParentElement as _, Styled as _, div, px};

use super::settings::on_state;
use crate::format;
use crate::model::{
    EndpointDone, EndpointFinished, EndpointOpKind, ProxyLoad, ReportTone, Rollup, TestState,
    family_label, report, summary,
};
use crate::state::AppState;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, EmptyState, Entry, EntryList, Fact, FactsSection, Icon,
    IconName, InlineNote, NoteTone, Notice, NoticeIntent, entry_fact, entry_group, entry_link,
    entry_member,
};

/// Sessions listed as links under a profile.
const SESSIONS_LINKED: usize = 3;
/// Room kept for the list until the daemon answers.
const RESERVED_HEIGHT: f32 = 160.0;

/// What a finished save or removal says.
pub(super) fn finished_text(finished: &EndpointFinished) -> (NoticeIntent, String, Option<String>) {
    let name = &finished.op.name;
    match &finished.result {
        Ok(EndpointDone::Saved(_)) => (NoticeIntent::Positive, format!("Saved {name}"), None),
        Ok(EndpointDone::Removed(_)) => (
            NoticeIntent::Positive,
            format!("Removed {name}"),
            Some("Sessions that used it keep running; one that resumes later needs a profile with the same id.".to_owned()),
        ),
        Err(reason) => (
            NoticeIntent::Destructive,
            match finished.op.kind {
                EndpointOpKind::Save { .. } => format!("Could not save {name}"),
                EndpointOpKind::Remove => format!("Could not remove {name}"),
            },
            Some(reason.clone()),
        ),
    }
}

const fn api_label(api: EndpointApi) -> &'static str {
    match api {
        EndpointApi::Anthropic => "Anthropic Messages",
        EndpointApi::OpenAiResponses => "OpenAI Responses",
        EndpointApi::OpenAiChat => "OpenAI Chat",
        EndpointApi::Gemini => "Gemini",
        EndpointApi::Unknown => "Unknown API",
    }
}

fn credential_text(auth: &EndpointAuth) -> String {
    match auth {
        EndpointAuth::None => "None".to_owned(),
        EndpointAuth::Bearer { secret } => format!("Bearer token from {}", secret.0),
        EndpointAuth::ApiKey { secret } => format!("API key from {}", secret.0),
    }
}

fn defaults_text(kinds: &[HarnessKind]) -> Option<String> {
    (!kinds.is_empty()).then(|| {
        kinds
            .iter()
            .map(|k| family_label(*k))
            .collect::<Vec<_>>()
            .join(" and ")
    })
}

/// The line under a profile: what the last test found, then how it is used.
fn facts_line(info: &EndpointInfo, app: &AppState) -> String {
    let id = info.profile.id;
    let mut parts: Vec<String> = Vec::new();
    parts.push(match app.settings.endpoints.test(id) {
        Some(TestState::Running) => "Testing".to_owned(),
        Some(TestState::Done(test)) => summary(test),
        Some(TestState::Failed(_)) => "Could not test".to_owned(),
        None => "Not tested".to_owned(),
    });
    if let Some(defaults) = defaults_text(&info.default_for) {
        parts.push(format!("Default for {defaults}"));
    }
    parts.push(
        match info.source {
            EndpointSource::Config => "config.toml",
            EndpointSource::Store => "Added here",
        }
        .to_owned(),
    );
    parts.join(" \u{b7} ")
}

fn plural(n: u32, noun: &str) -> String {
    format!(
        "{} {noun}{}",
        format::int(u64::from(n)),
        if n == 1 { "" } else { "s" }
    )
}

// -- an open profile -----------------------------------------------------------------

fn test_group(info: &EndpointInfo, app: &AppState, cx: &App) -> Option<AnyElement> {
    let state = app.settings.endpoints.test(info.profile.id)?;
    let rows: Vec<AnyElement> = match state {
        TestState::Running => vec![
            InlineNote::new(
                NoteTone::Working,
                "Sending one request through fleetd to the address above\u{2026}",
            )
            .into_any_element(),
        ],
        TestState::Failed(reason) => {
            vec![InlineNote::new(NoteTone::Destructive, reason.clone()).into_any_element()]
        }
        TestState::Done(test) => {
            let r = report(test, &info.profile.base_url);
            let mut rows = vec![
                InlineNote::new(
                    match r.tone {
                        ReportTone::Good => NoteTone::Info,
                        ReportTone::Warning => NoteTone::Warning,
                        ReportTone::Bad => NoteTone::Destructive,
                    },
                    r.headline.clone(),
                )
                .into_any_element(),
            ];
            rows.extend(
                r.facts
                    .iter()
                    .map(|(label, value, mono)| entry_fact(*label, value.clone(), *mono, cx)),
            );
            if let Some(advice) = &r.advice {
                rows.push(InlineNote::new(NoteTone::Info, advice.clone()).into_any_element());
            }
            rows
        }
    };
    Some(entry_group("Last test", rows, cx))
}

fn profile_group(info: &EndpointInfo, cx: &App) -> AnyElement {
    let p = &info.profile;
    let mut rows = vec![
        entry_fact("API", api_label(p.api), false, cx),
        entry_fact(
            "Route",
            match p.via {
                EndpointVia::Gateway => "Through fleetd's gateway: the key stays in fleetd",
                EndpointVia::Direct => "Direct: the agent gets the address and the key",
            },
            false,
            cx,
        ),
        entry_fact("Credential", credential_text(&p.auth), true, cx),
    ];
    if let Some(connection) = &info.connection {
        rows.push(entry_fact(
            "Account proxy",
            format!("Connection `{connection}` in config.toml"),
            false,
            cx,
        ));
    }
    for (from, to) in &p.model_map {
        rows.push(entry_member(
            "Model map",
            from.to_string(),
            format!("is sent as {to}"),
            cx,
        ));
    }
    if !p.headers.is_empty() {
        rows.push(entry_fact(
            "Headers",
            format!("{} set, values hidden", p.headers.len()),
            false,
            cx,
        ));
    }
    let compat = [
        (p.compat.disable_betas, "no beta headers"),
        (p.compat.disable_prompt_caching, "no prompt caching"),
        (p.compat.no_inline_tools, "no inline tool definitions"),
    ]
    .iter()
    .filter(|(on, _)| *on)
    .map(|(_, what)| *what)
    .collect::<Vec<_>>();
    if !compat.is_empty() {
        rows.push(entry_fact("Compatibility", compat.join(", "), false, cx));
    }
    rows.push(entry_fact(
        "Defined in",
        match info.source {
            EndpointSource::Config => "config.toml (change it there, then restart fleetd)",
            EndpointSource::Store => "this app, stored by fleetd",
        },
        false,
        cx,
    ));
    if info.shadowed {
        rows.push(entry_fact(
            "Shadowed",
            "A profile of the same name in config.toml takes over; this one resolves by id only",
            false,
            cx,
        ));
    }
    entry_group("Profile", rows, cx)
}

fn rollup_rows(r: &Rollup, cx: &App) -> Vec<AnyElement> {
    let mut rows = vec![entry_fact(
        "Requests",
        format!(
            "{} from {}: {} answered, {} refused, {} failed",
            format::int(r.requests),
            plural(r.routes, "live session"),
            format::int(r.success),
            format::int(r.client_errors),
            format::int(r.server_errors + r.upstream_errors),
        ),
        false,
        cx,
    )];
    if r.credential_rejections > 0 {
        rows.push(entry_fact(
            "Key rejected",
            format!(
                "{} times: check the credential, then test again",
                format::int(r.credential_rejections)
            ),
            false,
            cx,
        ));
    }
    if let Some(version) = &r.proxy_version {
        rows.push(entry_fact("Proxy version", version.clone(), true, cx));
    }
    for a in &r.accounts {
        rows.push(entry_fact(
            "Account",
            format!(
                "{}: {} responses{}",
                a.index,
                format::int(a.responses),
                if a.current { ", serving now" } else { "" }
            ),
            true,
            cx,
        ));
    }
    rows
}

fn sessions_group(
    info: &EndpointInfo,
    app: &AppState,
    state: &Entity<AppState>,
    ix: usize,
    cx: &App,
) -> AnyElement {
    let id = info.profile.id;
    let mut rows: Vec<AnyElement> = Vec::new();
    match app.settings.endpoints.usage(id) {
        None => rows.push(entry_fact(
            "Used by",
            "No session yet. A session picks its profile when it starts.",
            false,
            cx,
        )),
        Some(usage) => {
            rows.push(entry_fact(
                "Used by",
                format!("{}, {} live", plural(usage.sessions, "session"), usage.live),
                false,
                cx,
            ));
            let routes = app.settings.endpoints.routes();
            if usage.live > 0 {
                match routes.of(id) {
                    Some(rollup) => rows.extend(rollup_rows(rollup, cx)),
                    None if routes.loading() => rows.push(entry_fact(
                        "Requests",
                        "Reading the live routes\u{2026}",
                        false,
                        cx,
                    )),
                    None => rows.push(entry_fact(
                        "Requests",
                        "No live route yet: a session opens its route with its first turn",
                        false,
                        cx,
                    )),
                }
                if usage.live as usize > crate::model::ROUTE_SAMPLE {
                    rows.push(entry_fact(
                        "Sampled",
                        format!(
                            "The {} most recent live sessions",
                            crate::model::ROUTE_SAMPLE
                        ),
                        false,
                        cx,
                    ));
                }
            }
            for (k, session) in usage.recent_live.iter().take(SESSIONS_LINKED).enumerate() {
                let Some(row) = app.model.session(*session) else {
                    continue;
                };
                let (state, session) = (state.clone(), *session);
                rows.push(entry_link(
                    ("endpoint-session", ix * 16 + k),
                    "Session",
                    row.title.to_string(),
                    false,
                    move |_, _, cx| {
                        state.update(cx, |s, cx| {
                            s.select_session(session);
                            cx.notify();
                        });
                    },
                    cx,
                ));
            }
        }
    }
    entry_group("Sessions", rows, cx)
}

// -- the section -------------------------------------------------------------------------

fn status(app: &AppState, state: &Entity<AppState>) -> Vec<AnyElement> {
    let endpoints = &app.settings.endpoints;
    let mut out: Vec<AnyElement> = Vec::new();
    if let Some(op) = endpoints.op() {
        let title = match op.kind {
            EndpointOpKind::Save { .. } => format!("Saving {}", op.name),
            EndpointOpKind::Remove => format!("Removing {}", op.name),
        };
        out.push(
            Notice::new(NoticeIntent::Neutral, title)
                .trailing(Icon::new(IconName::LoaderCircle).spin())
                .into_any_element(),
        );
    } else if let Some(finished) = endpoints.finished() {
        let (intent, title, body) = finished_text(finished);
        let mut notice = Notice::new(intent, title);
        if let Some(body) = body {
            notice = notice.body(body);
        }
        out.push(
            notice
                .trailing(
                    Button::icon_only("dismiss-endpoint-notice", IconName::X)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(on_state(state, |s, cx| {
                            s.settings.endpoints.dismiss();
                            cx.notify();
                        })),
                )
                .into_any_element(),
        );
    }
    if let Some(error) = endpoints.list_error() {
        out.push(
            Notice::new(NoticeIntent::Destructive, "Could not list the profiles")
                .body(error.to_owned())
                .trailing(
                    Button::new("retry-endpoints", "Retry")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(on_state(state, AppState::list_endpoints)),
                )
                .into_any_element(),
        );
    }
    if endpoints.list().is_some() && !endpoints.details_supported() && !app.demo {
        out.push(
            Notice::new(NoticeIntent::Attention, "fleetd is older than this app")
                .body("Test results are shorter and defaults are not shown. Restart it to update.")
                .trailing(
                    Button::new("restart-for-endpoints", "Restart daemon")
                        .icon(IconName::RotateCcw)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(on_state(state, AppState::request_restart_daemon)),
                )
                .into_any_element(),
        );
    }
    out
}

fn displayed_proxy_owns(info: &EndpointInfo, displayed: Option<&str>) -> bool {
    displayed.is_some() && info.connection.as_deref() == displayed
}

fn route_default<'a>(
    label: &'static str,
    profiles: impl Iterator<Item = &'a EndpointInfo>,
    displayed: Option<&str>,
) -> Option<Fact> {
    let mut names = Vec::new();
    let mut on_displayed_proxy = false;
    for profile in profiles {
        if displayed_proxy_owns(profile, displayed) {
            on_displayed_proxy = true;
        } else {
            names.push(profile.profile.name.as_str());
        }
    }
    if on_displayed_proxy {
        names.insert(0, "Account proxy");
        Some(Fact::new(label, names.join(", ")))
    } else {
        (!names.is_empty()).then(|| Fact::new(label, names.join(", ")).mono())
    }
}

fn defaults(app: &AppState, state: &Entity<AppState>) -> Option<AnyElement> {
    let endpoints = &app.settings.endpoints;
    let list = endpoints.list()?;
    if !endpoints.details_supported() {
        return None;
    }
    let displayed = endpoints.proxy().proxy().map(|proxy| proxy.name.as_str());
    let value = |kind: HarnessKind| {
        let label = family_label(kind);
        let profiles = list.iter().filter(|info| info.default_for.contains(&kind));
        route_default(label, profiles, displayed).unwrap_or_else(|| {
            Fact::new(
                label,
                format!("None: new sessions use {label}'s own sign-in"),
            )
        })
    };
    let open = Button::new("endpoint-defaults-config", "Open config.toml")
        .icon(IconName::FilePen)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .on_click(on_state(state, AppState::open_config_file));
    let mut section = FactsSection::new("Defaults")
        .fact(value(HarnessKind::Claude))
        .fact(value(HarnessKind::Codex));
    let antigravity = list.iter().filter(|info| {
        info.default_for_agents.iter().any(|harness| {
            harness.kind == HarnessKind::Acp && harness.agent.as_deref() == Some("antigravity")
        })
    });
    if let Some(fact) = route_default("Antigravity", antigravity, displayed) {
        section = section.fact(fact);
    }
    if app.settings.paths.is_some() {
        section = section.fact(Fact::element("Change a default", open));
    }
    Some(section.into_any_element())
}

fn profiles(app: &AppState, state: &Entity<AppState>, cx: &App) -> AnyElement {
    let endpoints = &app.settings.endpoints;
    let Some(list) = endpoints.list() else {
        return div().w_full().h(px(RESERVED_HEIGHT)).into_any_element();
    };
    // With the account proxy card, the profiles it derives are the card's.
    let simple = endpoints.proxy().supported();
    let displayed = endpoints.proxy().proxy().map(|proxy| proxy.name.as_str());
    let list: Vec<&EndpointInfo> = list
        .iter()
        .filter(|info| !displayed_proxy_owns(info, displayed))
        .collect();
    if list.is_empty() {
        return div()
            .w_full()
            .h(px(280.))
            .child(
                EmptyState::new(
                    IconName::Globe,
                    if simple {
                        "No other endpoint profiles"
                    } else {
                        "No endpoint profiles yet"
                    },
                )
                    .description(if simple {
                        "Add a profile for another address that speaks the Anthropic or OpenAI API. The account proxy above covers a CLIProxyAPI."
                    } else {
                        "Run CLIProxyAPI (or any proxy that speaks the Anthropic or OpenAI API), then add its address here. New sessions can then send their requests through it."
                    })
                    .action(
                        Button::new("empty-add-endpoint", "Add profile")
                            .icon(IconName::Plus)
                            .size(ButtonSize::Compact)
                            .variant(ButtonVariant::Secondary)
                            .on_click(on_state(state, AppState::add_endpoint)),
                    ),
            )
            .into_any_element();
    }
    let busy = endpoints.is_busy();
    let mut group = EntryList::new("Profiles");
    for (ix, info) in list.iter().enumerate() {
        let id = info.profile.id;
        let open = endpoints.is_open(id);
        let running = app.endpoint_test_running(id);
        let editable = info.source == EndpointSource::Store;
        let mut entry = Entry::new(("endpoint", ix), info.profile.name.to_string())
            .version(api_label(info.profile.api))
            .summary(info.profile.base_url.clone())
            .summary_mono()
            .facts(facts_line(info, app))
            .details(
                open,
                on_state(state, move |s, cx| {
                    s.settings.endpoints.toggle_open(id);
                    cx.notify();
                }),
            )
            .action(
                Button::new(
                    ("test-endpoint", ix),
                    if running { "Testing\u{2026}" } else { "Test" },
                )
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::GhostQuiet)
                .disabled(running)
                .on_click(on_state(state, move |s, cx| s.test_endpoint(id, cx))),
            );
        if editable {
            entry = entry
                .action(
                    Button::icon_only(("edit-endpoint", ix), IconName::Pencil)
                        .variant(ButtonVariant::GhostQuiet)
                        .disabled(busy)
                        .on_click(on_state(state, move |s, cx| s.edit_endpoint(id, cx))),
                )
                .action(
                    Button::icon_only(("remove-endpoint", ix), IconName::Trash2)
                        .variant(ButtonVariant::GhostQuiet)
                        .disabled(busy)
                        .on_click(on_state(state, move |s, cx| {
                            s.request_remove_endpoint(id, cx);
                        })),
                );
        }
        if open {
            if let Some(test) = test_group(info, app, cx) {
                entry = entry.body(test);
            }
            entry = entry
                .body(profile_group(info, cx))
                .body(sessions_group(info, app, state, ix, cx));
        }
        group = group.entry(entry);
    }
    group.into_any_element()
}

const CLOSING_NOTE: &str = "fleet does not run a proxy or manage its accounts: run CLIProxyAPI yourself, add its address here and test it. Keys are never stored by fleet; a profile names where fleetd reads one (an environment variable, a file or the keychain).";

/// "Advanced: other endpoints": the disclosure, and when open the defaults,
/// the profiles that are not the account proxy's, and **Add profile**.
fn advanced(app: &AppState, state: &Entity<AppState>, cx: &App) -> Vec<AnyElement> {
    let endpoints = &app.settings.endpoints;
    let open = endpoints.advanced_open();
    let toggle = Button::new("toggle-advanced-endpoints", "Advanced: other endpoints")
        .icon(if open {
            IconName::ChevronDown
        } else {
            IconName::ChevronRight
        })
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::GhostQuiet)
        .on_click(on_state(state, |s, cx| {
            s.settings.endpoints.toggle_advanced();
            cx.notify();
        }));
    let mut out: Vec<AnyElement> = vec![div().flex().flex_row().child(toggle).into_any_element()];
    if !open {
        return out;
    }
    let displayed = endpoints.proxy().proxy().map(|proxy| proxy.name.as_str());
    let has_profiles = endpoints.list().is_some_and(|list| {
        list.iter()
            .any(|info| !displayed_proxy_owns(info, displayed))
    });
    // The empty state carries its own **Add profile**.
    if has_profiles {
        out.push(
            div()
                .flex()
                .flex_row()
                .child(
                    Button::new("add-endpoint", "Add profile")
                        .icon(IconName::Plus)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .disabled(endpoints.is_busy())
                        .on_click(on_state(state, AppState::add_endpoint)),
                )
                .into_any_element(),
        );
    }
    out.extend(defaults(app, state));
    out.push(profiles(app, state, cx));
    out.push(InlineNote::new(NoteTone::Info, CLOSING_NOTE).into_any_element());
    out
}

/// The section's parts, in order. `proxy_card` is the account proxy card,
/// which goes first when the daemon has the connection.
pub(super) fn sections(
    app: &AppState,
    state: &Entity<AppState>,
    proxy_card: Option<AnyElement>,
    cx: &App,
) -> Vec<AnyElement> {
    let mut out = status(app, state);
    match app.settings.endpoints.proxy().load() {
        ProxyLoad::Unsupported => {}
        // Room kept for the card until the daemon says whether it has one.
        ProxyLoad::Unknown => {
            out.push(div().w_full().h(px(RESERVED_HEIGHT)).into_any_element());
            return out;
        }
        ProxyLoad::Known(_) | ProxyLoad::Failed(_) => {
            out.extend(proxy_card);
            out.extend(advanced(app, state, cx));
            return out;
        }
    }
    out.extend(defaults(app, state));
    out.push(profiles(app, state, cx));
    out.push(InlineNote::new(NoteTone::Info, CLOSING_NOTE).into_any_element());
    out
}

#[cfg(test)]
mod tests {
    use fleet_core::EndpointId;
    use fleet_core::endpoint::{EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile};

    use super::*;
    use crate::model::{EndpointOp as Op, EndpointOpKind as Kind};

    fn finished(kind: Kind, result: Result<EndpointDone, String>) -> EndpointFinished {
        EndpointFinished {
            op: Op {
                id: 1,
                kind,
                name: "cpa-claude".into(),
            },
            result,
        }
    }

    fn saved() -> EndpointDone {
        EndpointDone::Saved(Box::new(EndpointInfo {
            profile: EndpointProfile {
                id: EndpointId::new(),
                name: "cpa-claude".into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::None,
                headers: std::collections::BTreeMap::new(),
                model_map: std::collections::BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            },
            source: EndpointSource::Store,
            shadowed: false,
            default_for: Vec::new(),
            default_for_agents: Vec::new(),
            connection: None,
        }))
    }

    #[test]
    fn a_saved_profile_a_removal_and_a_refusal_each_say_what_happened() {
        let (intent, title, body) =
            finished_text(&finished(Kind::Save { then_test: false }, Ok(saved())));
        assert_eq!(
            (intent, title.as_str(), body),
            (NoticeIntent::Positive, "Saved cpa-claude", None)
        );
        let (intent, title, body) = finished_text(&finished(
            Kind::Remove,
            Ok(EndpointDone::Removed(EndpointId::new())),
        ));
        assert_eq!(
            (intent, title.as_str()),
            (NoticeIntent::Positive, "Removed cpa-claude")
        );
        assert!(body.is_some_and(|b| b.contains("keep running")));
        let (intent, title, body) = finished_text(&finished(
            Kind::Save { then_test: true },
            Err("an endpoint named `cpa-claude` already exists".into()),
        ));
        assert_eq!(
            (intent, title.as_str()),
            (NoticeIntent::Destructive, "Could not save cpa-claude")
        );
        assert!(body.is_some_and(|b| b.contains("already exists")));
        let (_, title, _) = finished_text(&finished(Kind::Remove, Err("x".into())));
        assert_eq!(title, "Could not remove cpa-claude");
    }

    #[test]
    fn credentials_are_named_by_reference_and_defaults_by_family() {
        assert_eq!(credential_text(&EndpointAuth::None), "None");
        assert_eq!(
            credential_text(&EndpointAuth::Bearer {
                secret: fleet_core::endpoint::SecretRef("env:CPA_CLIENT_KEY".into())
            }),
            "Bearer token from env:CPA_CLIENT_KEY"
        );
        assert_eq!(defaults_text(&[]), None);
        assert_eq!(
            defaults_text(&[HarnessKind::Claude, HarnessKind::Codex]).as_deref(),
            Some("Claude and Codex")
        );
        assert_eq!(
            crate::model::host_of("http://127.0.0.1:8317"),
            "127.0.0.1:8317"
        );
    }
}
