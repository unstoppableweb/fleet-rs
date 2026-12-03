//! Settings > MCP servers: the daemon's managed MCP servers, each with its
//! status, what it needs from the person and its actions, then the servers
//! the plugins declare (read-only: a plugin owns them).
//!
//! The page holds no state: the data is
//! [`McpServersModel`](crate::model::McpServersModel) in [`AppState::mcp`],
//! and a click calls an `AppState` method (`state/mcp_servers.rs`). A secret
//! value is never shown: a slot reads "Stored by fleet", its reference, or
//! "Not set".

use fleet_core::mcp_servers::{
    CallbackHost, McpAuth, McpAuthState, McpCallback, McpServerEntry, McpServerSource,
    McpServerStatus, McpServerTransport, SecretSlot, SignOutReason,
};
use gpui::{AnyElement, App, Entity, IntoElement, ParentElement as _, Styled as _, div, px};

use super::settings::on_state;
use crate::format;
use crate::model::{McpBadge, McpFinished, SignInPhase, is_oauth, mcp_badge, plugin_servers};
use crate::state::AppState;
use crate::ui::{
    Badge, BadgeTone, Button, ButtonSize, ButtonVariant, EmptyState, Entry, EntryList, Icon,
    IconName, Notice, NoticeIntent, PageHeader, entry_fact, entry_group, entry_member, space,
};

/// Room kept for the list until the daemon answers.
const RESERVED_HEIGHT: f32 = 160.0;

/// The section's header actions: re-list, and **Add server**.
pub(super) fn header(app: &AppState, state: &Entity<AppState>, header: PageHeader) -> PageHeader {
    let busy = app.mcp.is_busy();
    header
        .action(
            Button::icon_only("refresh-mcp-servers", IconName::RefreshCw)
                .variant(ButtonVariant::Ghost)
                .disabled(busy)
                .on_click(on_state(state, AppState::list_mcp_servers)),
        )
        .action(
            Button::new("add-mcp-server", "Add server")
                .icon(IconName::Plus)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(busy)
                .on_click(on_state(state, AppState::add_mcp_server)),
        )
}

/// What a finished operation says: its intent, title and body.
fn finished_text(finished: &McpFinished) -> (NoticeIntent, String, Option<String>) {
    match &finished.outcome {
        Ok(words) => (NoticeIntent::Positive, words.clone(), None),
        Err(reason) => (
            NoticeIntent::Destructive,
            format!("{} {}", finished.op.kind.failure(), finished.op.server),
            Some(reason.clone()),
        ),
    }
}

fn dismiss(
    id: &'static str,
    state: &Entity<AppState>,
    f: fn(&mut AppState, &mut gpui::Context<'_, AppState>),
) -> Button {
    Button::icon_only(id, IconName::X)
        .variant(ButtonVariant::GhostQuiet)
        .on_click(on_state(state, f))
}

fn spinner() -> Icon {
    Icon::new(IconName::LoaderCircle).spin()
}

/// The notices over the list: the one operation, the one sign-in, and why
/// the last sign-in failed.
fn status(app: &AppState, state: &Entity<AppState>) -> Vec<AnyElement> {
    let mcp = &app.mcp;
    let mut out: Vec<AnyElement> = Vec::new();
    if let Some(op) = mcp.op() {
        out.push(
            Notice::new(
                NoticeIntent::Neutral,
                format!("{} {}", op.kind.progress(), op.server),
            )
            .trailing(spinner())
            .into_any_element(),
        );
    } else if let Some(finished) = mcp.finished() {
        let (intent, title, body) = finished_text(finished);
        let mut notice = Notice::new(intent, title);
        if let Some(body) = body {
            notice = notice.body(body);
        }
        out.push(
            notice
                .trailing(dismiss(
                    "dismiss-mcp-outcome",
                    state,
                    AppState::dismiss_mcp_outcome,
                ))
                .into_any_element(),
        );
    }
    if let Some(sign_in) = mcp.sign_in() {
        let title = format!("Signing in to {}", sign_in.server);
        out.push(match &sign_in.phase {
            SignInPhase::Starting => Notice::new(NoticeIntent::Neutral, title)
                .body("Asking fleetd for the sign-in page\u{2026}")
                .trailing(spinner())
                .into_any_element(),
            SignInPhase::Waiting(started) => Notice::new(NoticeIntent::Attention, title)
                .body(format!(
                    "Finish signing in in your browser. This sign-in expires at {}.",
                    format::utc(started.expires_at)
                ))
                .trailing(
                    div()
                        .flex()
                        .flex_row()
                        .gap(px(space::INLINE))
                        .child(
                            Button::new("reopen-mcp-sign-in", "Open page again")
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .on_click(on_state(state, |s, cx| s.reopen_mcp_sign_in_page(cx))),
                        )
                        .child(
                            Button::new("cancel-mcp-sign-in", "Cancel")
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::GhostQuiet)
                                .on_click(on_state(state, AppState::cancel_mcp_sign_in)),
                        ),
                )
                .into_any_element(),
        });
    } else if let Some((server, error)) = mcp.sign_in_error() {
        out.push(
            Notice::new(
                NoticeIntent::Destructive,
                format!("Could not sign in to {server}"),
            )
            .body(error.to_owned())
            .trailing(dismiss(
                "dismiss-mcp-sign-in-error",
                state,
                AppState::dismiss_mcp_sign_in_error,
            ))
            .into_any_element(),
        );
    }
    out
}

// -- words --------------------------------------------------------------------------

/// The command line, or the URL.
fn summary_line(entry: &McpServerEntry) -> String {
    match &entry.config.transport {
        McpServerTransport::Stdio { command, args, .. } => std::iter::once(command.as_str())
            .chain(args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" "),
        McpServerTransport::Http { url, .. } => url.clone(),
    }
}

const fn transport_label(transport: &McpServerTransport) -> &'static str {
    match transport {
        McpServerTransport::Stdio { .. } => "Stdio",
        McpServerTransport::Http { .. } => "HTTP",
    }
}

const fn auth_label(auth: &McpAuth) -> &'static str {
    match auth {
        McpAuth::None => "No authentication",
        McpAuth::Bearer { .. } => "Bearer token",
        McpAuth::OAuth { .. } => "OAuth",
    }
}

fn source_label(source: &McpServerSource) -> String {
    match source {
        McpServerSource::User => "Added here".to_owned(),
        McpServerSource::Import { tool, .. } => format!("Imported from {tool}"),
    }
}

/// A slot as the page may say it: never a value. Returns the words and
/// whether they are an identifier (a reference).
fn slot_text(slot: &SecretSlot) -> (String, bool) {
    match slot {
        SecretSlot::Unset => ("Not set".to_owned(), false),
        SecretSlot::Ref(reference) => (reference.0.to_string(), true),
        SecretSlot::Stored => ("Stored by fleet".to_owned(), false),
    }
}

/// A slot key the daemon reports missing (`env/KEY`, `header/name`,
/// `bearer`, `client-secret`) in the person's words; a header keeps the
/// spelling the config gives it.
fn slot_key_words(entry: &McpServerEntry, key: &str) -> String {
    if let Some(var) = key.strip_prefix("env/") {
        return var.to_owned();
    }
    if let Some(header) = key.strip_prefix("header/") {
        let shown = match &entry.config.transport {
            McpServerTransport::Http { headers, .. } => headers
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(header))
                .map_or(header, |(n, _)| n.as_str()),
            McpServerTransport::Stdio { .. } => header,
        };
        return format!("{shown} header");
    }
    match key {
        "bearer" => "bearer token".to_owned(),
        "client-secret" => "client secret".to_owned(),
        other => other.to_owned(),
    }
}

/// The quiet line under a server: transport, authentication, what is
/// missing, where it came from (least important last).
fn facts_line(entry: &McpServerEntry) -> String {
    let mut parts = vec![
        transport_label(&entry.config.transport).to_owned(),
        auth_label(&entry.config.auth).to_owned(),
    ];
    if let McpServerStatus::NeedsValue { keys } = &entry.status {
        let missing: Vec<String> = keys.iter().map(|k| slot_key_words(entry, k)).collect();
        parts.push(format!("Missing {}", missing.join(", ")));
    }
    parts.push(source_label(&entry.config.source));
    parts.join(" \u{b7} ")
}

const fn host_text(host: CallbackHost) -> &'static str {
    match host {
        CallbackHost::Loopback127 => "127.0.0.1",
        CallbackHost::Localhost => "localhost",
    }
}

fn callback_text(callback: &McpCallback) -> String {
    format!(
        "http://{}:{}{}",
        host_text(callback.host),
        callback.port,
        callback.path
    )
}

fn sign_in_text(state: &McpAuthState) -> String {
    match state {
        McpAuthState::None => "Not signed in".to_owned(),
        McpAuthState::SignedOut { reason } => match reason {
            Some(SignOutReason::Expired) => {
                "Signed out: the token expired before it could be refreshed".to_owned()
            }
            Some(SignOutReason::RefreshRefused) => {
                "Signed out: the provider refused to refresh the token".to_owned()
            }
            None | Some(SignOutReason::Revoked | SignOutReason::Unknown) => "Signed out".to_owned(),
            Some(SignOutReason::ServerChanged) => {
                "Signed out: the server's address changed".to_owned()
            }
            Some(SignOutReason::StorageUnavailable) => {
                "Signed out: the OS keychain is unavailable or locked, so the sign-in can't be stored securely".to_owned()
            }
        },
        McpAuthState::SigningIn => "Signing in".to_owned(),
        McpAuthState::SignedIn {
            expires_at: Some(at),
            ..
        } => format!("Signed in, the token expires at {}", format::utc(*at)),
        McpAuthState::SignedIn { .. } => "Signed in".to_owned(),
        McpAuthState::RefreshFailing { since, retry_at } => format!(
            "Refreshing the token has failed since {}; next try at {}",
            format::utc(*since),
            format::utc(*retry_at)
        ),
        McpAuthState::Unknown => "Unknown state: this fleetd is newer than the app".to_owned(),
    }
}

// -- an open server -----------------------------------------------------------------

fn transport_group(entry: &McpServerEntry, cx: &App) -> AnyElement {
    let rows = match &entry.config.transport {
        McpServerTransport::Stdio { command, args, .. } => {
            let mut rows = vec![entry_fact("Command", command.clone(), true, cx)];
            if !args.is_empty() {
                rows.push(entry_fact("Arguments", args.join(" "), true, cx));
            }
            rows
        }
        McpServerTransport::Http { url, .. } => vec![entry_fact("URL", url.clone(), true, cx)],
    };
    entry_group("Transport", rows, cx)
}

fn values_group(entry: &McpServerEntry, cx: &App) -> Option<AnyElement> {
    let mut rows: Vec<AnyElement> = Vec::new();
    let (kind, pairs) = match &entry.config.transport {
        McpServerTransport::Stdio { env, .. } => ("Variable", env),
        McpServerTransport::Http { headers, .. } => ("Header", headers),
    };
    for (key, slot) in pairs {
        rows.push(entry_member(kind, key.clone(), slot_text(slot).0, cx));
    }
    match &entry.config.auth {
        McpAuth::Bearer { secret } => {
            let (text, mono) = slot_text(secret);
            rows.push(entry_fact("Bearer token", text, mono, cx));
        }
        McpAuth::OAuth {
            client_id: Some(_),
            client_secret,
            ..
        } => {
            let (text, mono) = slot_text(client_secret);
            rows.push(entry_fact("Client secret", text, mono, cx));
        }
        McpAuth::None | McpAuth::OAuth { .. } => {}
    }
    (!rows.is_empty()).then(|| entry_group("Values", rows, cx))
}

fn auth_group(entry: &McpServerEntry, cx: &App) -> AnyElement {
    let mut rows = vec![entry_fact(
        "Kind",
        auth_label(&entry.config.auth),
        false,
        cx,
    )];
    if let McpAuth::OAuth {
        scopes,
        client_id,
        callback,
        ..
    } = &entry.config.auth
    {
        rows.push(if scopes.is_empty() {
            entry_fact("Scopes", "The server's defaults", false, cx)
        } else {
            entry_fact("Scopes", scopes.join(" "), true, cx)
        });
        rows.push(match client_id {
            Some(id) => entry_fact("Client ID", id.clone(), true, cx),
            None => entry_fact("Client ID", "Registered by fleet at sign-in", false, cx),
        });
        rows.push(match callback {
            Some(callback) => entry_fact("Callback", callback_text(callback), true, cx),
            None => entry_fact("Callback", "Any free port on 127.0.0.1", false, cx),
        });
        rows.push(entry_fact(
            "Sign-in",
            sign_in_text(&entry.auth_state),
            false,
            cx,
        ));
        if let McpAuthState::SignedIn { scopes, .. } = &entry.auth_state
            && !scopes.is_empty()
        {
            rows.push(entry_fact("Granted", scopes.join(" "), true, cx));
        }
    }
    entry_group("Authentication", rows, cx)
}

fn source_group(entry: &McpServerEntry, cx: &App) -> AnyElement {
    let mut rows = Vec::new();
    if let Some(description) = &entry.config.description {
        rows.push(entry_fact("Description", description.clone(), false, cx));
    }
    rows.push(match &entry.config.source {
        McpServerSource::User => entry_fact("Added", "In this app, stored by fleetd", false, cx),
        McpServerSource::Import { tool, item } => {
            entry_fact("Imported", format!("{item} from {tool}"), false, cx)
        }
    });
    entry_group("Source", rows, cx)
}

// -- the lists ----------------------------------------------------------------------

const fn badge_tone(badge: McpBadge) -> (BadgeTone, bool) {
    match badge {
        _ if badge.needs_you() => (BadgeTone::Warning, false),
        McpBadge::Ready => (BadgeTone::Neutral, true),
        _ => (BadgeTone::Neutral, false),
    }
}

/// A server's status badge, the same on the page and in the panel.
pub(super) fn status_badge(badge: McpBadge) -> Badge {
    let (tone, muted) = badge_tone(badge);
    Badge::new(badge.label()).tone(tone).muted(muted)
}

fn managed(
    app: &AppState,
    state: &Entity<AppState>,
    list: &[McpServerEntry],
    cx: &App,
) -> AnyElement {
    let mcp = &app.mcp;
    let busy = mcp.is_busy();
    let oauth = app.mcp_features().oauth;
    let mut group = EntryList::new("Managed");
    for (ix, entry) in list.iter().enumerate() {
        let name = &entry.config.name;
        let open = mcp.is_open(name);
        let badge = mcp_badge(entry, mcp.signing_in(name));
        let toggle = name.clone();
        let mut row = Entry::new(("mcp-server", ix), name.to_string())
            .summary(summary_line(entry))
            .summary_mono()
            .facts(facts_line(entry))
            .details(
                open,
                on_state(state, move |s, cx| s.toggle_mcp_details(&toggle, cx)),
            )
            .action(status_badge(badge));
        if is_oauth(entry) {
            let server = name.clone();
            if entry.auth_state.is_signed_in() {
                row = row.action(
                    Button::new(("mcp-sign-out", ix), "Sign out")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::GhostQuiet)
                        .disabled(busy)
                        .on_click(on_state(state, move |s, cx| {
                            s.sign_out_mcp(server.clone(), cx);
                        })),
                );
            } else if oauth && badge != McpBadge::SigningIn {
                row = row.action(
                    Button::new(("mcp-sign-in", ix), "Sign in")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::GhostQuiet)
                        .disabled(mcp.sign_in().is_some())
                        .on_click(on_state(state, move |s, cx| {
                            s.sign_in_mcp(server.clone(), cx);
                        })),
                );
            }
        }
        let (edit, remove) = (name.clone(), name.clone());
        row = row
            .action(
                Button::icon_only(("edit-mcp-server", ix), IconName::Pencil)
                    .variant(ButtonVariant::GhostQuiet)
                    .disabled(busy)
                    .on_click(on_state(state, move |s, cx| s.edit_mcp_server(&edit, cx))),
            )
            .action(
                Button::icon_only(("remove-mcp-server", ix), IconName::Trash2)
                    .variant(ButtonVariant::GhostQuiet)
                    .disabled(busy)
                    .on_click(on_state(state, move |s, cx| {
                        s.request_remove_mcp_server(remove.clone(), cx);
                    })),
            );
        if open {
            row = row.body(transport_group(entry, cx));
            if let Some(values) = values_group(entry, cx) {
                row = row.body(values);
            }
            row = row
                .body(auth_group(entry, cx))
                .body(source_group(entry, cx));
        }
        group = group.entry(row);
    }
    group.into_any_element()
}

fn plugin_transport(transport: &str) -> String {
    match transport {
        "stdio" => "Stdio".to_owned(),
        "http" => "HTTP".to_owned(),
        "sse" => "SSE".to_owned(),
        other => other.to_owned(),
    }
}

/// The servers plugins declare, read-only; `None` when there are none.
fn from_plugins(app: &AppState) -> Option<AnyElement> {
    let servers = plugin_servers(app.plugins.catalog().unwrap_or_default());
    if servers.is_empty() {
        return None;
    }
    let mut group = EntryList::new("From plugins");
    for (ix, server) in servers.iter().enumerate() {
        group = group.entry(
            Entry::new(("plugin-mcp-server", ix), server.name.to_owned())
                .summary(format!("From plugin {}", server.plugin))
                .facts(format!(
                    "{} \u{b7} Turned on with the plugin",
                    plugin_transport(server.transport)
                )),
        );
    }
    Some(group.into_any_element())
}

fn empty(state: &Entity<AppState>, busy: bool) -> AnyElement {
    div()
        .w_full()
        .h(px(280.))
        .child(
            EmptyState::new(IconName::Network, "No managed MCP servers yet")
                .description(
                    "Add an MCP server once and turn it on for any project or session. fleet keeps its values and sign-in, so no agent's own config needs a token.",
                )
                .action(
                    Button::new("empty-add-mcp-server", "Add server")
                        .icon(IconName::Plus)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .disabled(busy)
                        .on_click(on_state(state, AppState::add_mcp_server)),
                ),
        )
        .into_any_element()
}

/// The section's parts, in order.
pub(super) fn sections(app: &AppState, state: &Entity<AppState>, cx: &App) -> Vec<AnyElement> {
    let mcp = &app.mcp;
    let mut out = status(app, state);
    match mcp.list() {
        Some([]) => out.push(empty(state, mcp.is_busy())),
        Some(list) => out.push(managed(app, state, list, cx)),
        None => {
            // Room kept until the daemon answers; nothing is said yet.
            let Some(error) = mcp.list_error() else {
                out.push(div().w_full().h(px(RESERVED_HEIGHT)).into_any_element());
                return out;
            };
            out.push(
                Notice::new(NoticeIntent::Destructive, "Could not list the MCP servers")
                    .body(format!(
                        "{error}. Check that fleetd is running, then try again."
                    ))
                    .trailing(
                        Button::new("retry-mcp-servers", "Retry")
                            .size(ButtonSize::Compact)
                            .variant(ButtonVariant::Secondary)
                            .on_click(on_state(state, AppState::list_mcp_servers)),
                    )
                    .into_any_element(),
            );
        }
    }
    out.extend(from_plugins(app));
    out
}

#[cfg(test)]
mod tests {
    use fleet_core::endpoint::SecretRef;

    use super::*;
    use crate::model::{McpOp, McpOpKind};

    #[test]
    fn a_slot_says_where_its_value_is_never_the_value() {
        assert_eq!(slot_text(&SecretSlot::Unset), ("Not set".to_owned(), false));
        assert_eq!(
            slot_text(&SecretSlot::Stored),
            ("Stored by fleet".to_owned(), false)
        );
        assert_eq!(
            slot_text(&SecretSlot::Ref(SecretRef("env:GITHUB_TOKEN".into()))),
            ("env:GITHUB_TOKEN".to_owned(), true)
        );
    }

    #[test]
    fn the_lines_name_the_command_or_url_and_what_is_missing() {
        let servers = crate::bridge::demo_mcp_servers();
        let by = |n: &str| {
            servers
                .iter()
                .find(|e| e.config.name.as_str() == n)
                .unwrap()
        };
        assert_eq!(
            summary_line(by("filesystem")),
            "npx -y @modelcontextprotocol/server-filesystem /Users/example/work"
        );
        assert!(facts_line(by("filesystem")).starts_with("Stdio \u{b7} No authentication"));
        let stripe = facts_line(by("stripe"));
        assert!(
            stripe.contains("Missing Stripe-Account header, bearer token"),
            "{stripe}"
        );
        assert!(stripe.ends_with("Imported from canopy"), "{stripe}");
    }

    #[test]
    fn an_outcome_says_what_happened_or_why_not() {
        let op = McpOp {
            id: 1,
            kind: McpOpKind::Remove,
            server: fleet_core::mcp_servers::McpServerName::new("github").unwrap(),
        };
        let (intent, title, body) = finished_text(&McpFinished {
            op: op.clone(),
            outcome: Ok("Removed github".into()),
            stored: None,
        });
        assert_eq!(
            (intent, title.as_str(), body),
            (NoticeIntent::Positive, "Removed github", None)
        );
        let (intent, title, body) = finished_text(&McpFinished {
            op,
            outcome: Err("the catalog changed".into()),
            stored: None,
        });
        assert_eq!(
            (intent, title.as_str(), body.as_deref()),
            (
                NoticeIntent::Destructive,
                "Could not remove github",
                Some("the catalog changed")
            )
        );
    }

    #[test]
    fn only_a_server_that_needs_the_person_is_a_warning() {
        assert_eq!(badge_tone(McpBadge::Ready), (BadgeTone::Neutral, true));
        assert_eq!(badge_tone(McpBadge::SigningIn), (BadgeTone::Neutral, false));
        assert_eq!(badge_tone(McpBadge::Unknown), (BadgeTone::Neutral, false));
        for b in [
            McpBadge::NeedsValue,
            McpBadge::NeedsSignIn,
            McpBadge::RefreshFailing,
        ] {
            assert_eq!(badge_tone(b).0, BadgeTone::Warning);
        }
    }
}
