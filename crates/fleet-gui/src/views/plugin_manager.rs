//! The plugin manager page: the daemon's catalog, with what each plugin
//! provides, where it came from and where it is used, and the actions that
//! change it (add a plugin, add a marketplace, update, remove).
//!
//! It fills the detail pane when the sidebar's Plugins row (or `cmd-shift-p`)
//! asks for it, and goes away when anything in the tree is selected. Nothing
//! here owns state: the page is rebuilt from [`AppState`] each frame, and a
//! click calls an `AppState` method (see `state.rs`) or opens one of the forms
//! in `plugin_forms.rs` through [`OverlayRequest`].
//!
//! Which plugin is on for which session or project is not decided here: that
//! stays in the plugins & skills panel. This page changes what exists.

use compact_str::CompactString;
use fleet_core::ProjectId;
use fleet_core::plugins::{ApprovalRow, ApprovalScope, PluginEntry, PluginInventory, PluginUsage};
use gpui::{
    AnyElement, App, ClickEvent, Entity, IntoElement, ParentElement as _, Styled as _, Window, div,
    px,
};

use crate::format;
use crate::model::{
    EnableOffer, Finished, NodeKey, Outcome, PluginRequest, PluginTarget, UpdateChange,
    approval_scope, layout_label, provides_summary, source_kind, source_summary, usage_summary,
};
use crate::state::{AppState, OverlayRequest};
use crate::theme::Theme;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, EmptyState, Entry, EntryList, Icon, IconName, IconSize,
    Notice, NoticeIntent, PageHeader, entry_fact, entry_group, entry_link, entry_member, space,
};

/// Members listed in an open plugin before "and n more".
const LISTED_MEMBERS: usize = 30;
/// Sessions listed under "Used by" before the count says the rest.
const LISTED_SESSIONS: usize = 5;
/// Room kept for the catalog until the daemon answers, so the page does not
/// jump (nothing is drawn in it: no spinner, no "Loading").
const RESERVED_HEIGHT: f32 = 160.0;
/// Names a notice spells out before "and n more".
const NAMED_IN_NOTICE: usize = 4;

type Handler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

fn open_overlay(state: &Entity<AppState>, request: OverlayRequest) -> Handler {
    let state = state.clone();
    Box::new(move |_, _, cx| {
        state.update(cx, |s, cx| {
            s.overlay = Some(request);
            cx.notify();
        });
    })
}

/// What a finished operation says on the page.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct NoticeText {
    pub(super) intent: NoticeIntent,
    pub(super) title: String,
    pub(super) body: Option<String>,
}

fn named(names: &[CompactString]) -> String {
    let shown: Vec<&str> = names
        .iter()
        .take(NAMED_IN_NOTICE)
        .map(CompactString::as_str)
        .collect();
    let rest = names.len().saturating_sub(NAMED_IN_NOTICE);
    if rest == 0 {
        shown.join(", ")
    } else {
        format!("{} and {rest} more", shown.join(", "))
    }
}

/// The words for a finished operation; `None` for one that has no notice
/// (a preview belongs to its dialog). `project` names a project.
pub(super) fn notice_text(
    finished: &Finished,
    project: impl Fn(ProjectId) -> Option<String>,
) -> Option<NoticeText> {
    let (intent, title, body) = match &finished.outcome {
        Outcome::Previewed(_) => return None,
        Outcome::Added { name, warnings } => (
            NoticeIntent::Positive,
            format!("Added {name}"),
            warnings.first().map(|w| match warnings.len() {
                1 => format!("Warning: {w}"),
                n => format!("{n} warnings, the first: {w}"),
            }),
        ),
        Outcome::MarketplaceAdded { names } => (
            NoticeIntent::Positive,
            match names.len() {
                1 => "Added 1 plugin".to_owned(),
                n => format!("Added {n} plugins"),
            },
            Some(named(names)),
        ),
        Outcome::Updated { name, change } => match change {
            UpdateChange::Unchanged => (
                NoticeIntent::Neutral,
                format!("{name} is up to date"),
                Some("Its source holds what the catalog already has.".to_owned()),
            ),
            UpdateChange::Changed(phrases) => (
                NoticeIntent::Positive,
                format!("Updated {name}"),
                Some(format!(
                    "{}. Sessions that use it pick this up at their next turn. An update can add programs that run with your rights.",
                    sentence(&phrases.join(", "))
                )),
            ),
        },
        Outcome::Removed { name } => (NoticeIntent::Positive, format!("Removed {name}"), None),
        Outcome::Enabled { names, target } => (
            NoticeIntent::Positive,
            format!("Enabled {}", named(names)),
            Some(match target {
                PluginTarget::Project(id) => format!(
                    "For new sessions in {}.",
                    project(*id).unwrap_or_else(|| "the project".to_owned())
                ),
                PluginTarget::Session(_) => {
                    "For the session. It applies at the next turn.".to_owned()
                }
            }),
        ),
        Outcome::Failed(message) => (
            NoticeIntent::Destructive,
            finished.request.failure(),
            Some(message.clone()),
        ),
    };
    Some(NoticeText {
        intent,
        title,
        body,
    })
}

fn sentence(text: &str) -> String {
    let mut chars = text.chars();
    chars
        .next()
        .map(|c| c.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

fn enable_label(offer: &EnableOffer, app: &AppState) -> String {
    match offer.target {
        PluginTarget::Project(id) => format!(
            "Enable for {}",
            app.model
                .project(id)
                .map_or("the project", |p| p.name.as_str())
        ),
        PluginTarget::Session(_) => "Enable for this session".to_owned(),
    }
}

/// The page's single status line: what is running, or how the last
/// operation ended.
fn status(app: &AppState, state: &Entity<AppState>, t: &Theme) -> Option<AnyElement> {
    if let Some(running) = app.manager.running() {
        let mut notice = Notice::new(NoticeIntent::Neutral, running.request.progress());
        if let Some(source) = running.request.source() {
            notice = notice.body(source_summary(source));
        }
        return Some(
            notice
                .trailing(
                    Icon::new(IconName::LoaderCircle)
                        .spin()
                        .color(t.fg_tertiary),
                )
                .into_any_element(),
        );
    }
    let finished = app.manager.notice()?;
    let text = notice_text(finished, |id| {
        app.model.project(id).map(|p| p.name.to_string())
    })?;
    let mut notice = Notice::new(text.intent, text.title);
    if let Some(body) = text.body {
        notice = notice.body(body);
    }
    let mut actions = div()
        .flex_none()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::TIGHT));
    if let Some(offer) = app.manager.enable_offer() {
        let enable = state.clone();
        actions = actions.child(
            Button::new("enable-added", enable_label(&offer, app))
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(move |_, _, cx| {
                    enable.update(cx, AppState::enable_added_plugins);
                }),
        );
    }
    let dismiss = state.clone();
    actions = actions.child(
        Button::icon_only("dismiss-plugin-notice", IconName::X)
            .variant(ButtonVariant::GhostQuiet)
            .tooltip(Some("Dismiss"))
            .on_click(move |_, _, cx| {
                dismiss.update(cx, |s, cx| {
                    s.manager.dismiss();
                    cx.notify();
                });
            }),
    );
    Some(notice.trailing(actions).into_any_element())
}

fn header(app: &AppState, state: &Entity<AppState>, count: Option<usize>) -> PageHeader {
    let busy = app.manager.is_busy();
    let refresh = state.clone();
    let mut header = PageHeader::new("Plugins")
        .leading(Icon::new(IconName::Puzzle).size(IconSize::Xl))
        .description("Skills, commands, agents and MCP servers that sessions can use.");
    if let Some(count) = count {
        header = header.state(format!("{} in the catalog", format::int(count as u64)));
    }
    header
        .action(
            Button::icon_only("refresh-plugins", IconName::RefreshCw)
                .variant(ButtonVariant::Ghost)
                .disabled(busy)
                .on_click(move |_, _, cx| {
                    refresh.update(cx, |s, cx| {
                        s.manager.approval_note = None;
                        s.list_catalog(cx);
                        cx.notify();
                    });
                }),
        )
        .action(
            Button::new("add-marketplace", "Add marketplace")
                .icon(IconName::Repo)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .disabled(busy)
                .on_click(open_overlay(state, OverlayRequest::AddMarketplace)),
        )
        .action(
            Button::new("add-plugin", "Add plugin")
                .icon(IconName::Plus)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(busy)
                .on_click(open_overlay(state, OverlayRequest::AddPlugin)),
        )
}

fn empty(state: &Entity<AppState>) -> AnyElement {
    div()
        .w_full()
        .h(px(280.))
        .child(
            EmptyState::new(IconName::Puzzle, "No plugins yet")
                .description(
                    "Add a plugin from a folder or a git repository, or a marketplace that \
                     holds several. Sessions can then switch them on.",
                )
                .action(
                    div()
                        .flex()
                        .flex_row()
                        .gap(px(space::INLINE))
                        .child(
                            Button::new("empty-add-marketplace", "Add marketplace")
                                .icon(IconName::Repo)
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .on_click(open_overlay(state, OverlayRequest::AddMarketplace)),
                        )
                        .child(
                            Button::new("empty-add-plugin", "Add plugin")
                                .icon(IconName::Plus)
                                .size(ButtonSize::Compact)
                                .variant(ButtonVariant::Secondary)
                                .on_click(open_overlay(state, OverlayRequest::AddPlugin)),
                        ),
                ),
        )
        .into_any_element()
}

fn members(inventory: &PluginInventory, cx: &App) -> Vec<AnyElement> {
    let mut rows: Vec<AnyElement> = Vec::new();
    let mut total = 0usize;
    let mut push = |kind: &'static str, name: &str, description: &str| {
        total += 1;
        if rows.len() < LISTED_MEMBERS {
            rows.push(entry_member(
                kind,
                name.to_owned(),
                first_line(description),
                cx,
            ));
        }
    };
    for m in &inventory.skills {
        push("Skill", &m.name, &m.description);
    }
    for m in &inventory.commands {
        push("Command", &m.name, &m.description);
    }
    for m in &inventory.agents {
        push("Agent", &m.name, &m.description);
    }
    for m in &inventory.mcp_servers {
        push("MCP server", &m.name, &m.transport);
    }
    if total > rows.len() {
        rows.push(entry_fact(
            format!("{} more", total - rows.len()),
            "Not listed here",
            false,
            cx,
        ));
    }
    rows
}

/// The first line of a description, for a row.
fn first_line(text: &str) -> String {
    text.lines().next().unwrap_or("").trim().to_owned()
}

fn used_by(
    usage: Option<&PluginUsage>,
    app: &AppState,
    state: &Entity<AppState>,
    ix: usize,
    cx: &App,
) -> Option<AnyElement> {
    let usage = usage?;
    if !usage.is_used() {
        return Some(entry_group(
            "Used by",
            vec![entry_fact(
                "Nothing",
                "No project default or session has it on",
                false,
                cx,
            )],
            cx,
        ));
    }
    let mut rows: Vec<AnyElement> = Vec::new();
    for (pix, project) in usage.projects.iter().enumerate() {
        let name = app
            .model
            .project(*project)
            .map_or_else(|| project.to_string(), |p| p.name.to_string());
        let (state, id) = (state.clone(), *project);
        rows.push(entry_link(
            ("used-project", ix * 1024 + pix),
            "New sessions in",
            name,
            true,
            move |_, _, cx| {
                state.update(cx, |s, cx| {
                    s.model.select_key(NodeKey::Project(id));
                    s.reveal = true;
                    cx.notify();
                });
            },
            cx,
        ));
    }
    for (six, session) in usage.sessions.iter().take(LISTED_SESSIONS).enumerate() {
        let Some(row) = app.model.session(*session) else {
            continue;
        };
        let (state, id) = (state.clone(), *session);
        rows.push(entry_link(
            ("used-session", ix * 1024 + six),
            "Session",
            row.title.to_string(),
            false,
            move |_, _, cx| {
                state.update(cx, |s, cx| {
                    s.select_session(id);
                    cx.notify();
                });
            },
            cx,
        ));
    }
    let total = usize::try_from(usage.sessions_total).unwrap_or(usize::MAX);
    let listed = usage.sessions.len().min(LISTED_SESSIONS);
    if total > listed {
        rows.push(entry_fact(
            format!("{} more", format::int((total - listed) as u64)),
            "sessions have it on",
            false,
            cx,
        ));
    }
    Some(entry_group("Used by", rows, cx))
}

/// The details of an open plugin.
fn details(
    p: &PluginEntry,
    usage: Option<&PluginUsage>,
    app: &AppState,
    state: &Entity<AppState>,
    ix: usize,
    cx: &App,
) -> Vec<AnyElement> {
    let layouts = p
        .layouts
        .iter()
        .map(|l| layout_label(*l))
        .chain(p.agy_layout.then_some("Antigravity"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut source = vec![if p.builtin {
        entry_fact("Built-in", "Updated with fleetd", false, cx)
    } else {
        entry_fact(source_kind(&p.source), source_summary(&p.source), true, cx)
    }];
    if !layouts.is_empty() {
        source.push(entry_fact("Layout", layouts, false, cx));
    }
    source.push(entry_fact("Added", format::utc(p.added_at), false, cx));
    source.push(entry_fact(
        "Content id",
        p.root.chars().take(12).collect::<String>(),
        true,
        cx,
    ));
    let mut out = vec![entry_group("Source", source, cx)];
    let mut provides = members(&p.inventory, cx);
    if p.inventory.hooks > 0 {
        provides.push(crate::ui::entry_fact_wrapped(
            "Hooks",
            format!(
                "{} found. Claude can run them with your rights. Codex and sessions of the built-in claude-acp preset get the files, but Fleet does not know if they run them. Other agents get no hooks.",
                p.inventory.hooks
            ),
            false,
            cx,
        ));
    }
    if provides.is_empty() {
        provides.push(entry_fact(
            "Nothing",
            "It declares no skills, commands, agents or MCP servers",
            false,
            cx,
        ));
    }
    out.push(entry_group("Provides", provides, cx));
    if let Some(used) = used_by(usage, app, state, ix, cx) {
        out.push(used);
    }
    if !p.warnings.is_empty() {
        out.push(entry_group(
            "Warnings",
            p.warnings
                .iter()
                .map(|w| entry_fact("Warning", w.clone(), false, cx))
                .collect(),
            cx,
        ));
    }
    out
}

fn catalog(
    plugins: &[PluginEntry],
    app: &AppState,
    state: &Entity<AppState>,
    cx: &App,
) -> AnyElement {
    let busy = app.manager.is_busy();
    let mut list = EntryList::new("Catalog");
    for (ix, p) in plugins.iter().enumerate() {
        let open = app.manager.is_expanded(&p.name);
        let usage = app.manager.usage(&p.name);
        let mut facts = vec![provides_summary(&p.inventory)];
        if let Some(usage) = &usage {
            facts.push(usage_summary(usage));
        }
        facts.push(if p.builtin {
            "Built-in: updated with fleetd".to_owned()
        } else {
            format!("{} {}", source_kind(&p.source), source_summary(&p.source))
        });
        let name = p.name.clone();
        let toggle = state.clone();
        let update = state.clone();
        let remove = state.clone();
        let (update_name, remove_name) = (p.name.clone(), p.name.clone());
        let label = match p.source {
            fleet_core::plugins::PluginSource::Path { .. } => "Refresh",
            fleet_core::plugins::PluginSource::Git { .. } => "Update",
        };
        let mut entry = Entry::new(("plugin", ix), p.name.to_string())
            .facts(facts.join(" \u{b7} "))
            .details(open, move |_, _, cx| {
                toggle.update(cx, |s, cx| s.toggle_plugin_details(&name, cx));
            })
            .action(
                Button::new(("update-plugin", ix), label)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::GhostQuiet)
                    .disabled(busy)
                    .on_click(move |_, _, cx| {
                        update.update(cx, |s, cx| {
                            s.run_plugin(
                                PluginRequest::Update {
                                    name: update_name.clone(),
                                },
                                cx,
                            );
                        });
                    }),
            );
        if !p.builtin {
            entry = entry.action(
                Button::icon_only(("remove-plugin", ix), IconName::Trash2)
                    .variant(ButtonVariant::GhostQuiet)
                    .disabled(busy)
                    .on_click(move |_, _, cx| {
                        remove.update(cx, |s, cx| {
                            s.request_remove_plugin(remove_name.clone(), cx);
                        });
                    }),
            );
        }
        if let Some(version) = &p.version {
            entry = entry.version(format!("v{version}"));
        }
        if let Some(description) = &p.description {
            entry = entry.summary(first_line(description));
        }
        if open {
            for element in details(p, usage.as_ref(), app, state, ix, cx) {
                entry = entry.body(element);
            }
        }
        list = list.entry(entry);
    }
    list.into_any_element()
}

/// Who a row names. An agent never approves: its switch-on only updates the stamp.
fn attribution(row: &ApprovalRow) -> String {
    let stamp = &row.approval.stamp;
    let origin = stamp.origin.as_deref().unwrap_or("unknown source");
    let caller = stamp.changed_by.as_deref().unwrap_or("unknown caller");
    let name = row.requester.as_deref().unwrap_or("untitled");
    match (origin, caller) {
        ("inheritance", _) => "Copied from the project approval".to_owned(),
        (_, "session") if stamp.session.map(ApprovalScope::Session) == Some(row.key.scope) => {
            "Last changed by this session (an agent)".to_owned()
        }
        (_, "session") => format!("Last changed by session {name} (an agent)"),
        (_, "person") => "Approved by you".to_owned(),
        _ => "Approver unknown".to_owned(),
    }
}

fn approvals(app: &AppState, state: &Entity<AppState>, page: &mut Vec<AnyElement>) {
    use fleet_core::plugins::{ApprovalAction, STALE_APPROVAL_STEPS};
    let manager = &app.manager;
    if let Some(result) = &manager.approval_note {
        let notice = match result {
            Ok(text) => Notice::new(NoticeIntent::Neutral, text.clone()),
            Err(text) => Notice::new(NoticeIntent::Destructive, text.clone()),
        };
        let state = state.clone();
        let dismiss = Button::icon_only("dismiss-approval-notice", IconName::X)
            .variant(ButtonVariant::GhostQuiet)
            .aria_label("Dismiss approval notice")
            .tooltip(Some("Dismiss"))
            .on_click(move |_, _, cx| {
                state.update(cx, |s, cx| {
                    s.manager.approval_note = None;
                    cx.notify();
                });
            });
        page.push(notice.trailing(dismiss).into_any_element());
    }
    if let Some(text) = manager.refresh_note {
        page.push(Notice::new(NoticeIntent::Neutral, text).into_any_element());
    }
    let data = match &manager.approvals {
        Some(Ok(data)) => data,
        Some(Err(error)) => {
            page.push(Notice::new(NoticeIntent::Attention, error.clone()).into_any_element());
            return;
        }
        None => return,
    };
    if let Some(text) = data.stale_notice() {
        let notice = Notice::new(NoticeIntent::Attention, text).body(STALE_APPROVAL_STEPS);
        page.push(notice.into_any_element());
    }
    let title = if let Some((on, off)) = data.session_totals {
        let new = data.unseen;
        let count = format!(" · {new} new");
        let count = if new == 0 { "" } else { &count };
        format!("Extension approvals{count} · Sessions: {on} on, {off} off")
    } else {
        let text = "The running Fleet daemon is older than this app and cannot list switched-off copies. Restart Fleet to see them.";
        page.push(Notice::new(NoticeIntent::Attention, text).into_any_element());
        "Extension approvals".to_owned()
    };
    if data.rows.is_empty() && manager.after.is_none() && data.session_totals.is_some() {
        let empty = EmptyState::new(IconName::Puzzle, "No current extension approvals");
        page.push(div().h(px(RESERVED_HEIGHT)).child(empty).into_any_element());
        return;
    }
    let mut list = EntryList::new(title);
    for (index, row) in data.rows.iter().enumerate() {
        let stamp = &row.approval.stamp;
        let time = stamp.changed_at.map(format::approval_time);
        let time = time.as_deref().unwrap_or("Unknown time");
        let scope = approval_scope(row);
        let by = attribution(row);
        let action = |label: &'static str, edit| {
            let state = state.clone();
            let key = row.key.clone();
            let needs_counts = edit == ApprovalAction::Disable
                && matches!(key.scope, ApprovalScope::Project(_))
                && row.session_copies.is_none();
            let id = gpui::SharedString::from(format!("{label}-{key:?}"));
            Button::new(id, label)
                .aria_label(format!("{label}: {} · {scope} · {by}", key.id))
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::GhostQuiet)
                .disabled(manager.is_busy() || needs_counts)
                .on_click(move |_, _, cx| {
                    state.update(cx, |s, cx| s.request_approval(key.clone(), edit, cx));
                })
        };
        let prefix = if stamp.seen { "" } else { "New · " };
        let approval = if stamp.pending_from.is_some() {
            "Pending"
        } else {
            "Approved"
        };
        let status = if row.enabled { "on" } else { "off" };
        let copies = row
            .session_copies
            .as_ref()
            .map(|counts| format!(" · Sessions: {counts}"))
            .unwrap_or_default();
        let mut entry = Entry::new(("approval", index), format!("{prefix}{}", row.key.id))
            .version(format!("{approval} · {status}"))
            .summary(scope.to_owned())
            .facts(format!("{by}, {time}"));
        if !stamp.seen {
            entry = entry.action(action("Mark seen", ApprovalAction::Seen));
        }
        let remove = action("Remove approval", ApprovalAction::Disable);
        let tooltip = format!("{}{copies}", row.scope_label);
        list = list.entry(entry.action(remove.tooltip(Some(tooltip))));
    }
    let warning = "Removing a project approval removes its pending session copies, not other session approvals.";
    page.push(
        Notice::new(NoticeIntent::Neutral, warning)
            .body("A pending copy needs no approval from you. It can become ready when its session is idle.")
            .into_any_element(),
    );
    let mut links = div().flex().justify_end().gap(px(space::TIGHT));
    let newest = manager.after.as_ref().map(|_| ("Newest", None));
    let older = data.next.clone().map(|key| ("Older", Some(key)));
    for (label, after) in newest.into_iter().chain(older) {
        let state = state.clone();
        links = links.child(
            Button::new(label, label)
                .size(ButtonSize::Compact)
                .disabled(manager.is_busy())
                .on_click(move |_, _, cx| {
                    state.update(cx, |s, cx| s.read_approvals(after.clone(), cx));
                }),
        );
    }
    if manager.after.is_some() || data.next.is_some() {
        page.push(links.into_any_element());
    }
    page.push(list.into_any_element());
}

/// The page's sections, in order.
pub(super) fn page(
    app: &AppState,
    state: &Entity<AppState>,
    t: &Theme,
    cx: &App,
) -> Vec<AnyElement> {
    let plugins = app.plugins.catalog();
    let mut page: Vec<AnyElement> =
        vec![header(app, state, plugins.map(<[PluginEntry]>::len)).into_any_element()];
    if let Some(error) = app.page_error() {
        page.push(super::action_error::notice(error.to_owned(), state).into_any_element());
    }
    page.extend(status(app, state, t));
    approvals(app, state, &mut page);
    match plugins {
        None => page.push(div().w_full().h(px(RESERVED_HEIGHT)).into_any_element()),
        Some([]) => page.push(empty(state)),
        Some(plugins) => page.push(catalog(plugins, app, state, cx)),
    }
    page
}

#[cfg(test)]
mod tests {
    use compact_str::CompactString;
    use fleet_core::plugins::{MarketplacePreview, PluginSource};
    use fleet_core::{ProjectId, SessionId};

    use super::*;
    use crate::model::PluginRequest;

    fn finished(request: PluginRequest, outcome: Outcome) -> Finished {
        Finished {
            id: 1,
            request,
            outcome,
        }
    }

    fn add() -> PluginRequest {
        PluginRequest::Add {
            source: PluginSource::Path {
                path: "/a".into(),
                root: None,
            },
        }
    }

    fn text(f: &Finished) -> NoticeText {
        notice_text(f, |_| Some("fleet".to_owned())).expect("has a notice")
    }

    #[test]
    fn a_row_names_who_changed_it_and_never_says_an_agent_approved() {
        let (own, other) = (SessionId::new(), SessionId::new());
        let check = |origin, by, session: Option<SessionId>, expected| {
            let row = serde_json::from_value(serde_json::json!({
                "key":{"scope":ApprovalScope::Session(own),"id":"notes","generation":1},
                "approval":{"id":"notes","digest":"","grants":["tools"],"mode":"declared",
                    "origin":origin,"changed_by":by,"session":session},
                "enabled":true,"scope_label":"","requester":"Lead"
            }));
            assert_eq!(attribution(&row.unwrap()), expected);
        };
        let agent = "Last changed by this session (an agent)";
        check("mcp", "session", Some(own), agent);
        let agent = "Last changed by session Lead (an agent)";
        check("mcp", "session", Some(other), agent);
        let copy = "Copied from the project approval";
        check("inheritance", "session", Some(other), copy);
        check("cli", "person", None, "Approved by you");
        check("catalog", "internal", None, "Approver unknown");
    }

    #[test]
    fn a_failure_leads_with_what_failed_and_carries_the_daemons_reason() {
        let t = text(&finished(
            add(),
            Outcome::Failed("/a: not a directory".into()),
        ));
        assert_eq!(t.intent, NoticeIntent::Destructive);
        assert_eq!(t.title, "Could not add the plugin");
        assert_eq!(t.body.as_deref(), Some("/a: not a directory"));
    }

    #[test]
    fn additions_name_what_was_added_and_cap_the_list() {
        let t = text(&finished(
            add(),
            Outcome::Added {
                name: "ud-perf".into(),
                warnings: vec!["one".into(), "two".into()],
            },
        ));
        assert_eq!(t.title, "Added ud-perf");
        assert_eq!(t.body.as_deref(), Some("2 warnings, the first: one"));

        let names: Vec<CompactString> = ["a", "b", "c", "d", "e", "f"]
            .iter()
            .map(|n| (*n).into())
            .collect();
        let t = text(&finished(add(), Outcome::MarketplaceAdded { names }));
        assert_eq!(t.title, "Added 6 plugins");
        assert_eq!(t.body.as_deref(), Some("a, b, c, d and 2 more"));
    }

    #[test]
    fn an_update_says_up_to_date_or_what_changed() {
        let req = PluginRequest::Update { name: "p".into() };
        let t = text(&finished(
            req.clone(),
            Outcome::Updated {
                name: "p".into(),
                change: UpdateChange::Unchanged,
            },
        ));
        assert_eq!(
            (t.intent, t.title.as_str()),
            (NoticeIntent::Neutral, "p is up to date")
        );
        let t = text(&finished(
            req,
            Outcome::Updated {
                name: "p".into(),
                change: UpdateChange::Changed(vec![
                    "1 skill added".into(),
                    "version 1.0 to 1.1".into(),
                ]),
            },
        ));
        assert_eq!(t.title, "Updated p");
        assert!(
            t.body
                .as_deref()
                .is_some_and(|b| b.starts_with("1 skill added, version 1.0 to 1.1.")
                    && b.ends_with("An update can add programs that run with your rights."))
        );
    }

    #[test]
    fn enabling_says_where_and_a_preview_has_no_notice() {
        let project = ProjectId::new();
        let t = text(&finished(
            add(),
            Outcome::Enabled {
                names: vec!["p".into()],
                target: PluginTarget::Project(project),
            },
        ));
        assert_eq!(t.title, "Enabled p");
        assert_eq!(t.body.as_deref(), Some("For new sessions in fleet."));
        let t = text(&finished(
            add(),
            Outcome::Enabled {
                names: vec!["p".into()],
                target: PluginTarget::Session(SessionId::new()),
            },
        ));
        assert!(t.body.as_deref().is_some_and(|b| b.contains("next turn")));
        assert!(
            notice_text(
                &finished(add(), Outcome::Previewed(MarketplacePreview::default())),
                |_| None
            )
            .is_none()
        );
    }
}
