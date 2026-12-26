//! The "Plugins & skills" panel: which plugins a session runs with (or which a
//! project's new sessions start with), and which of their skills are off.
//!
//! One dialog for both targets. A plugin is a row with a switch box and a
//! disclosure chevron; expanded, it lists its skills, commands and agents —
//! each with its own box, dimmed while the plugin is off — and its MCP servers
//! (read-only: the daemon runs them while the plugin is on). After the plugins,
//! when the daemon serves managed MCP servers and their selection, an "MCP
//! servers" heading leads one row per managed server: its box, its name, a
//! status badge unless it is ready, and its description; with none
//! yet, one quiet row offers **Manage MCP servers** (Settings). A click flips
//! one entry and is sent as a one-entry patch (see [`PluginsModel`]); nothing
//! is applied to a running agent until its next turn, which the pending notice
//! says.
//!
//! [`PluginsModel`]: crate::model::PluginsModel

use std::collections::HashSet;

use compact_str::CompactString;
use gpui::{
    AnyElement, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, MouseButton, ParentElement as _, Pixels, Render,
    SharedString, StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::{McpBadge, MemberKind, PluginTarget, SettingsSection, mcp_badge, mcp_toggles};
use crate::state::{AppState, OverlayRequest};
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, CheckMark, Dialog, EmptyState, Icon, IconName, IconSize,
    ListHeader, ListRow, Notice, NoticeIntent, trailing,
};

/// Width of the panel.
const WIDTH: f32 = 540.0;
/// Tallest the list grows before it scrolls.
const LIST_MAX_HEIGHT: f32 = 380.0;
/// The panel's title, notices and buttons around the list, plus the room kept
/// above and below it: a shorter window shortens the list, never the footer.
const CHROME: f32 = 260.0;
/// The list is at least this tall, however short the window.
const LIST_MIN_HEIGHT: f32 = 160.0;
/// Room reserved for the list until the daemon answers, so it never jumps.
const LIST_RESERVED_HEIGHT: f32 = 96.0;

/// A plugin as a frame draws it, copied out of the state so the row builders
/// can use the context for listeners.
struct PluginRow {
    name: CompactString,
    description: SharedString,
    enabled: bool,
    members: Vec<MemberRow>,
    mcp: Vec<(SharedString, SharedString)>,
}

/// A managed MCP server as a frame draws it.
struct ManagedRow {
    name: SharedString,
    description: SharedString,
    on: bool,
    /// Shown only when the server is not ready.
    badge: Option<McpBadge>,
}

struct MemberRow {
    name: CompactString,
    description: SharedString,
    kind: MemberKind,
    on: bool,
}

/// What a frame needs from the state.
struct Snap {
    subtitle: Option<SharedString>,
    rows: Option<Vec<PluginRow>>,
    /// The managed servers, `None` when the section is not drawn.
    managed: Option<Vec<ManagedRow>>,
    /// Whether Settings shows its MCP servers section.
    manage_mcp: bool,
    pending: bool,
    unsupported: bool,
    session: bool,
    error: Option<String>,
}

/// The panel overlay.
pub(super) struct PluginsPanel {
    state: Entity<AppState>,
    target: PluginTarget,
    expanded: HashSet<CompactString>,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for PluginsPanel {}

impl Focusable for PluginsPanel {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl PluginsPanel {
    /// A panel editing `target`; asks the daemon for the catalog and the
    /// selection.
    pub(super) fn new(
        state: Entity<AppState>,
        target: PluginTarget,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        state.update(cx, |s, cx| s.begin_plugins(target, cx));
        let subs = vec![
            cx.observe(&state, |_, _, cx| cx.notify()),
            // Closed in any way: a catalog change no longer re-reads for it.
            cx.on_release(move |this, cx| {
                this.state.update(cx, |s, _| s.plugins.end(target));
            }),
        ];
        Self {
            state,
            target,
            expanded: HashSet::new(),
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// Opens a plugin's member list (headless screenshots).
    #[cfg(feature = "headless")]
    pub(super) fn expand(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        self.expanded.insert(plugin.into());
        cx.notify();
    }

    fn snapshot(&self, cx: &Context<'_, Self>) -> Snap {
        let s = self.state.read(cx);
        // The rule a toggle follows. An agent that cannot load plugins has
        // none: its notice says so instead.
        let subtitle = match self.target {
            PluginTarget::Session(_) if s.plugins.unsupported() => None,
            PluginTarget::Session(_) => Some("Changes apply at the next turn.".to_owned()),
            PluginTarget::Project(id) => Some(format!(
                "Defaults for new sessions in {}. Running sessions keep their own.",
                s.model
                    .project(id)
                    .map_or("this project", |p| p.name.as_str())
            )),
        };
        let rows = s.plugins.plugins().map(|plugins| {
            plugins
                .into_iter()
                .map(|p| PluginRow {
                    name: p.entry.name.clone(),
                    description: SharedString::from(
                        p.entry.description.clone().unwrap_or_default(),
                    ),
                    enabled: p.enabled,
                    members: p
                        .members
                        .iter()
                        .map(|m| MemberRow {
                            name: m.name.into(),
                            description: SharedString::from(m.description.to_owned()),
                            kind: m.kind,
                            on: m.on,
                        })
                        .collect(),
                    mcp: p
                        .entry
                        .inventory
                        .mcp_servers
                        .iter()
                        .map(|m| {
                            (
                                SharedString::from(m.name.to_string()),
                                SharedString::from(m.transport.to_string()),
                            )
                        })
                        .collect(),
                })
                .collect()
        });
        // The section waits for the listing like the plugins do, so the panel
        // does not grow under the pointer; a failed listing leaves it out.
        let features = s.mcp_features();
        let toggles = features.toggles() && s.mcp.list_error().is_none();
        let managed = match (toggles, s.mcp.list(), s.plugins.selection()) {
            (true, Some(catalog), Some(selection)) => Some(
                mcp_toggles(catalog, selection)
                    .into_iter()
                    .map(|m| {
                        let name = &m.entry.config.name;
                        let badge = mcp_badge(m.entry, s.mcp.signing_in(name));
                        ManagedRow {
                            name: SharedString::from(name.to_string()),
                            description: SharedString::from(
                                m.entry.config.description.clone().unwrap_or_default(),
                            ),
                            on: m.on,
                            badge: (badge != McpBadge::Ready).then_some(badge),
                        }
                    })
                    .collect(),
            ),
            _ => None,
        };
        let waiting = toggles && managed.is_none();
        Snap {
            subtitle: subtitle.map(Into::into),
            rows: rows.filter(|_| !waiting),
            managed,
            manage_mcp: features.catalog,
            pending: s.plugins.pending(),
            unsupported: s.plugins.unsupported(),
            session: matches!(self.target, PluginTarget::Session(_)),
            error: s.page_error().map(str::to_owned),
        }
    }

    /// Leaves the panel for the plugin manager page. `then` opens one of its
    /// forms right away (it replaces this panel); without it the panel closes.
    /// The page remembers which target the user came from, so what they add
    /// can be switched on there in one click.
    fn manage(&mut self, then: Option<OverlayRequest>, cx: &mut Context<'_, Self>) {
        let from = self.target;
        self.state.update(cx, |s, cx| {
            s.open_plugins_page(Some(from), cx);
            s.overlay = then;
        });
        // A form replaces the panel by itself; dismissing as well would close it.
        if then.is_none() {
            cx.emit(DismissEvent);
        }
    }

    /// Leaves the panel for Settings > MCP servers.
    fn manage_mcp(&mut self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.open_settings_page(Some(SettingsSection::McpServers), cx);
        });
        cx.emit(DismissEvent);
    }

    /// The "MCP servers" heading and its rows (or the empty row).
    fn managed_rows(snap: &Snap, t: &Theme, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        let Some(managed) = &snap.managed else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(managed.len() + 1);
        out.push(
            ListHeader::new("managed-mcp-header", "MCP servers")
                .count(u32::try_from(managed.len()).unwrap_or(u32::MAX))
                .into_any_element(),
        );
        if managed.is_empty() {
            // The disclosure slot, so the line starts under the heading.
            let mut row = ListRow::new("managed-mcp-empty")
                .inert(true)
                .child(disclosure(false, false, t))
                .child(
                    div()
                        .min_w_0()
                        .flex_1()
                        .truncate()
                        .text_color(t.fg_tertiary)
                        .child("No managed MCP servers yet."),
                );
            if snap.manage_mcp {
                row = row.child(
                    Button::new("panel-manage-mcp", "Manage MCP servers")
                        .variant(ButtonVariant::GhostQuiet)
                        .size(ButtonSize::Compact)
                        .on_click(cx.listener(|this, _, _, cx| this.manage_mcp(cx))),
                );
            }
            out.push(row.into_any_element());
            return out;
        }
        for (ix, m) in managed.iter().enumerate() {
            let flip = m.name.clone();
            let badge = m.badge.map(super::settings_mcp::status_badge);
            out.push(
                ListRow::new(("managed-mcp", ix))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |s, cx| s.toggle_mcp(&flip, cx));
                    }))
                    // The plugins' disclosure slot, so the boxes line up.
                    .child(disclosure(false, false, t))
                    .child(
                        div()
                            .flex_none()
                            .w(px(20.))
                            .flex()
                            .justify_center()
                            .child(CheckMark::new(m.on)),
                    )
                    .child(
                        div()
                            .flex_none()
                            .mono()
                            .medium()
                            .text_color(if m.on { t.fg_primary } else { t.fg_secondary })
                            .child(m.name.clone()),
                    )
                    .children(badge)
                    .child(
                        div()
                            .min_w_0()
                            .flex_1()
                            .truncate()
                            .text_color(t.fg_tertiary)
                            .child(m.description.clone()),
                    )
                    .into_any_element(),
            );
        }
        out
    }

    fn toggle_open(&mut self, plugin: &CompactString, cx: &mut Context<'_, Self>) {
        if !self.expanded.remove(plugin) {
            self.expanded.insert(plugin.clone());
        }
        cx.notify();
    }

    /// A plugin's row: disclosure, switch box, name, description, summary.
    fn plugin_row(
        &self,
        ix: usize,
        p: &PluginRow,
        t: &Theme,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let open = self.expanded.contains(&p.name);
        let expandable = !p.members.is_empty() || !p.mcp.is_empty();
        let total = p.members.len();
        let on = p.members.iter().filter(|m| m.on).count();
        let summary = if total == 0 {
            match p.mcp.len() {
                0 => "empty".to_owned(),
                1 => "1 MCP server".to_owned(),
                n => format!("{n} MCP servers"),
            }
        } else if on == total || !p.enabled {
            format!("{total} {}", plural(total, "skill", "skills"))
        } else {
            format!("{on} of {total} skills")
        };
        let name = p.name.clone();
        let flip = p.name.clone();
        let mut row = ListRow::new(("plugin", ix)).inert(!expandable);
        if expandable {
            row = row.on_click(cx.listener(move |this, _, _, cx| this.toggle_open(&name, cx)));
        }
        row.child(disclosure(open, expandable, t))
            .child(
                div()
                    .id(("plugin-on", ix))
                    .flex_none()
                    .w(px(20.))
                    .h(px(24.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |this, _, _, cx| {
                            this.state.update(cx, |s, cx| s.toggle_plugin(&flip, cx));
                            cx.stop_propagation();
                        }),
                    )
                    .child(CheckMark::new(p.enabled)),
            )
            .child(
                div()
                    .flex_none()
                    .mono()
                    .medium()
                    .text_color(if p.enabled {
                        t.fg_primary
                    } else {
                        t.fg_secondary
                    })
                    .child(SharedString::from(p.name.to_string())),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .truncate()
                    .text_color(t.fg_tertiary)
                    .child(p.description.clone()),
            )
            .child(trailing(summary, cx))
            .into_any_element()
    }

    /// One skill, command or agent: indented, with its own switch box.
    fn member_row(
        id: (usize, usize),
        plugin: &CompactString,
        enabled: bool,
        m: &MemberRow,
        t: &Theme,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let (plugin_ix, member_ix) = id;
        let ink = match (enabled, m.on) {
            (false, _) => t.fg_disabled,
            (true, true) => t.fg_primary,
            (true, false) => t.fg_tertiary,
        };
        let mut row = ListRow::new(("member", plugin_ix * 1024 + member_ix))
            .depth(1)
            .inert(!enabled);
        if enabled {
            let (plugin, skill) = (plugin.clone(), m.name.clone());
            row = row.on_click(cx.listener(move |this, _, _, cx| {
                this.state
                    .update(cx, |s, cx| s.toggle_skill(&plugin, &skill, cx));
            }));
        }
        row.child(div().flex_none().w(px(16.)))
            .child(
                div()
                    .flex_none()
                    .child(CheckMark::new(m.on).dimmed(!enabled)),
            )
            .child(
                div()
                    .flex_none()
                    .mono()
                    .text_color(ink)
                    .child(SharedString::from(m.name.to_string())),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .truncate()
                    .text_color(if enabled {
                        t.fg_tertiary
                    } else {
                        t.fg_disabled
                    })
                    .child(m.description.clone()),
            )
            .child(trailing(m.kind.label(), cx))
            .into_any_element()
    }

    /// An MCP server of a plugin: read-only; the daemon runs it while the
    /// plugin is on.
    fn mcp_row(
        id: (usize, usize),
        enabled: bool,
        (name, transport): &(SharedString, SharedString),
        t: &Theme,
        cx: &Context<'_, Self>,
    ) -> AnyElement {
        let (plugin_ix, ix) = id;
        ListRow::new(("mcp", plugin_ix * 1024 + ix))
            .depth(1)
            .inert(true)
            .child(div().flex_none().w(px(16.)))
            .child(
                div()
                    .flex_none()
                    .w(px(16.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(
                        Icon::new(IconName::Terminal)
                            .size(IconSize::Xs)
                            .color(t.fg_quaternary),
                    ),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .truncate()
                    .mono()
                    .text_color(if enabled {
                        t.fg_secondary
                    } else {
                        t.fg_disabled
                    })
                    .child(name.clone()),
            )
            .child(trailing(format!("MCP server, {transport}"), cx))
            .into_any_element()
    }

    fn list(
        &self,
        snap: &Snap,
        t: &Theme,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let Some(rows) = &snap.rows else {
            // Not answered yet: keep the room, show nothing (no spinner).
            return div().h(px(LIST_RESERVED_HEIGHT)).into_any_element();
        };
        let managed = Self::managed_rows(snap, t, cx);
        let max = (window.viewport_size().height - px(CHROME))
            .clamp(px(LIST_MIN_HEIGHT), px(LIST_MAX_HEIGHT));
        if rows.is_empty() {
            let empty = div().flex_none().h(px(200.)).child(
                EmptyState::new(IconName::Puzzle, "No plugins yet")
                    .description(
                        "Add a plugin from a folder or a git repository, or a marketplace \
                             that holds several. It then shows up here to switch on.",
                    )
                    .action(
                        div()
                            .flex()
                            .flex_row()
                            .gap(px(8.))
                            .child(
                                Button::new("panel-add-marketplace", "Add marketplace")
                                    .icon(IconName::Repo)
                                    .size(ButtonSize::Compact)
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.manage(Some(OverlayRequest::AddMarketplace), cx);
                                    })),
                            )
                            .child(
                                Button::new("panel-add-plugin", "Add plugin")
                                    .icon(IconName::Plus)
                                    .size(ButtonSize::Compact)
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.manage(Some(OverlayRequest::AddPlugin), cx);
                                    })),
                            ),
                    ),
            );
            // The empty state scrolls with the toggles under it.
            return scrolling(
                std::iter::once(empty.into_any_element())
                    .chain(managed)
                    .collect(),
                max,
            );
        }
        let mut out: Vec<AnyElement> = Vec::new();
        for (ix, p) in rows.iter().enumerate() {
            out.push(self.plugin_row(ix, p, t, cx));
            if self.expanded.contains(&p.name) {
                for (mix, m) in p.members.iter().enumerate() {
                    out.push(Self::member_row((ix, mix), &p.name, p.enabled, m, t, cx));
                }
                for (six, server) in p.mcp.iter().enumerate() {
                    out.push(Self::mcp_row(
                        (ix, six + p.members.len()),
                        p.enabled,
                        server,
                        t,
                        cx,
                    ));
                }
            }
        }
        out.extend(managed);
        scrolling(out, max)
    }
}

/// The bounded list the rows scroll in, with plugins or without, at most
/// `max` tall.
fn scrolling(rows: Vec<AnyElement>, max: Pixels) -> AnyElement {
    div()
        .id("plugin-rows")
        .debug_selector(|| "plugin-rows".to_owned())
        .w_full()
        .flex()
        .flex_col()
        .max_h(max)
        .overflow_y_scroll()
        // The rows carry their own 6px gutter; the list sits flush with
        // the dialog's content edge.
        .mx(px(-6.))
        .children(rows)
        .into_any_element()
}

/// The disclosure slot: always 16px so names line up whether or not a plugin
/// has anything to show.
fn disclosure(open: bool, expandable: bool, t: &Theme) -> gpui::Div {
    let slot = div()
        .flex_none()
        .w(px(16.))
        .h(px(20.))
        .flex()
        .items_center()
        .justify_center();
    if !expandable {
        return slot;
    }
    slot.child(
        Icon::new(if open {
            IconName::ChevronDown
        } else {
            IconName::ChevronRight
        })
        .size(IconSize::Xs)
        .color(t.fg_quaternary),
    )
}

const fn plural(n: usize, one: &'static str, many: &'static str) -> &'static str {
    if n == 1 { one } else { many }
}

impl Render for PluginsPanel {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let snap = self.snapshot(cx);
        let mut dialog = Dialog::new("Plugins & skills").width(WIDTH);
        if let Some(subtitle) = snap.subtitle.clone() {
            dialog = dialog.subtitle(subtitle);
        }
        if let Some(error) = snap.error.clone() {
            dialog = dialog.body(super::action_error::notice(error, &self.state));
        }
        if snap.unsupported {
            dialog = dialog.body(
                Notice::new(NoticeIntent::Attention, "This agent cannot load plugins")
                    .body("Your selection is kept for sessions on an agent that can."),
            );
        } else if snap.session && snap.pending {
            dialog = dialog.body(
                Notice::new(NoticeIntent::Attention, "Applies at the next turn")
                    .body("The agent loads your selection right before your next message."),
            );
        }
        let selection = self.state.read(cx).plugins.selection();
        if selection.is_some_and(|selection| !selection.extensions.is_empty()) {
            dialog = dialog.body(Notice::new(NoticeIntent::Neutral, "Switching off keeps the approval.")
                .body("An agent can switch an approved extension on again. The notice reports a change. It does not prove who made it."));
        }
        let list = self.list(&snap, &t, window, cx);
        dialog = dialog
            .body(list)
            .action(
                Button::new("manage-plugins", "Manage plugins")
                    .icon(IconName::Puzzle)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.manage(None, cx))),
            )
            .action(
                Button::new("done-plugins", "Done")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            );
        div()
            .debug_selector(|| "plugins-panel".to_owned())
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::mcp_servers::McpServerName;
    use fleet_core::plugins::{PluginSelection, SessionPluginsInfo};
    use fleet_core::{ProjectId, SessionId};
    use gpui::{AppContext as _, TestAppContext, WindowAppearance, size};

    use super::*;
    use crate::bridge::{
        ConnState, MAILBOX_CAPACITY, Mailbox, demo_daemon_summary, demo_mcp_servers,
    };
    use crate::model::ExpandDefaults;
    use crate::theme::ThemeMode;

    /// The panel placed as the workspace places a modal overlay: centered,
    /// as tall as its content.
    struct Centered(Entity<PluginsPanel>);

    impl Render for Centered {
        fn render(&mut self, _: &mut Window, _: &mut Context<'_, Self>) -> impl IntoElement {
            div()
                .size_full()
                .flex()
                .items_center()
                .justify_center()
                .child(self.0.clone())
        }
    }

    /// The panel for `target` with no plugins and `count` managed servers,
    /// in a window `height` px tall.
    fn panel_with_servers(
        cx: &mut TestAppContext,
        target: PluginTarget,
        count: usize,
        height: f32,
    ) -> &mut gpui::VisualTestContext {
        let template = demo_mcp_servers().remove(0);
        let servers = (0..count)
            .map(|i| {
                let mut entry = template.clone();
                entry.config.name = McpServerName::new(format!("server-{i}")).unwrap();
                entry
            })
            .collect();
        let state = cx.update(|cx| {
            cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
            cx.new(|cx| {
                let mut state = AppState::new(
                    cx,
                    Mailbox::new(MAILBOX_CAPACITY),
                    ExpandDefaults::default(),
                    true,
                );
                let mut summary = demo_daemon_summary();
                summary.mcp.catalog = true;
                summary.mcp.selection = true;
                state.conn = ConnState::Connected(summary);
                state
            })
        });
        let (_overlay, cx) = cx.add_window_view(|_, cx| {
            Centered(cx.new(|cx| PluginsPanel::new(state.clone(), target, cx)))
        });
        cx.simulate_resize(size(px(1200.), px(height)));
        state.update(cx, |s, cx| {
            s.plugins.set_catalog(Vec::new());
            match target {
                PluginTarget::Project(project) => {
                    s.plugins.apply_project(project, PluginSelection::default());
                }
                PluginTarget::Session(session) => {
                    s.plugins.apply_session(SessionPluginsInfo {
                        session,
                        project: None,
                        selection: PluginSelection::default(),
                        generation: 1,
                        pending: true,
                        supported: true,
                    });
                }
            }
            s.mcp.set_list(Ok(servers));
            cx.notify();
        });
        cx.run_until_parked();
        cx
    }

    #[gpui::test]
    fn many_managed_servers_scroll_when_there_are_no_plugins(cx: &mut TestAppContext) {
        let cx = panel_with_servers(cx, PluginTarget::Project(ProjectId::new()), 40, 1000.);
        let rows = cx
            .debug_bounds("plugin-rows")
            .expect("the toggles sit in the scrolling list");
        assert_eq!(
            rows.size.height,
            px(LIST_MAX_HEIGHT),
            "40 toggles fill the bounded list and scroll in it"
        );
    }

    /// The tallest panel (a session's, with its notice, no plugins and many
    /// servers) fits a 600px window, so its footer stays in reach.
    #[gpui::test]
    fn the_footer_stays_in_a_short_window(cx: &mut TestAppContext) {
        let cx = panel_with_servers(cx, PluginTarget::Session(SessionId::new()), 40, 600.);
        let panel = cx
            .debug_bounds("plugins-panel")
            .expect("the panel is drawn");
        assert!(
            panel.top() >= px(0.) && panel.bottom() <= px(600.),
            "the panel spans {:?} to {:?} of a 600px window",
            panel.top(),
            panel.bottom()
        );
    }
}
