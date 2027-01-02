//! `AppState`'s side of an extension's panel on the session page. The app keeps
//! no truth of its own: each event, new connection or selected tab reads the
//! panel again, and the daemon decides who gets one.

use fleet_core::plugins::{ExtensionOperation, SessionPluginsInfo};
use fleet_core::{RequestId, SessionId};
use fleet_protocol::request::RunExtension;
use fleet_protocol::response::ExtensionOutcome;
use gpui::Context;

use super::AppState;
use crate::bridge::{Command, ConnState};

/// What the session page shows of the panel.
#[derive(Debug, Default, PartialEq)]
pub struct ExtPanel {
    pub(super) pressing: Option<RequestId>,
    pub(crate) after: Option<RequestId>,
    refreshing: bool,
    pub notice: Option<(&'static str, &'static str)>,
    /// The panel stands in the place of the transcript.
    pub open: bool,
    /// The tab that the person selected. `None` asks for the first one.
    pub tab: Option<String>,
    /// The last [`ExtensionOutcome::Panel`].
    pub last: Option<ExtensionOutcome>,
    pub loading_strip: Option<ExtensionOutcome>,
    /// The latest read failed, so `last` may be out of date.
    pub failed: bool,
    /// Of the newest selection seen. An older one can arrive after it.
    generation: u64,
    active: bool,
}

impl ExtPanel {
    pub fn busy(&self) -> bool {
        self.pressing.is_some() || self.refreshing
    }

    pub(super) fn pressed(&mut self, id: RequestId, outcome: &ExtensionOutcome) -> bool {
        use ExtensionOutcome as Outcome;
        if self.pressing != Some(id) {
            return false;
        }
        self.pressing = None;
        self.after = None;
        self.notice = match outcome {
            Outcome::Pressed => None,
            Outcome::PanelChanged => Some(("The list changed.", "This press saved nothing.")),
            Outcome::Refused { .. } => {
                self.clear();
                Some((
                    "Fleet did not save your change.",
                    "Fleet refused the press.",
                ))
            }
            Outcome::Unknown | Outcome::ReplyBusy | Outcome::NotReleased => Some((
                "It is unclear if Fleet saved your change.",
                "Check the list before you press again.",
            )),
            _ => Some(("Fleet did not save your change.", "Try again.")),
        };
        self.refreshing = true;
        true
    }

    /// Whether the person still waits for, or was not told, the end of a press.
    pub(super) fn unsettled(&self) -> bool {
        self.pressing.is_some() || self.notice.is_some()
    }

    /// The connection of a press is gone, and with it the answer.
    pub(super) fn lose_press(&mut self) {
        if let Some(id) = self.pressing {
            self.pressed(id, &ExtensionOutcome::Unknown);
        }
    }

    /// Takes the answer to a read of `tab`. Returns whether anything shown
    /// changed.
    pub(super) fn apply(
        &mut self,
        tab: Option<&String>,
        after: Option<RequestId>,
        outcome: ExtensionOutcome,
    ) -> bool {
        if self.pressing.is_some() || after.is_none() || self.after != after {
            return false;
        }
        match outcome {
            // The person selected another tab meanwhile.
            _ if tab != self.tab.as_ref() => false,
            ExtensionOutcome::Refused { .. } => self.clear(),
            ExtensionOutcome::Panel { .. } => {
                let last = Some(outcome);
                let changed = self.refreshing || self.failed || self.last != last;
                self.refreshing = false;
                self.failed = false;
                self.loading_strip = None;
                self.last = last;
                changed
            }
            _ => !std::mem::replace(&mut self.failed, true),
        }
    }

    pub(super) fn gap(&mut self) -> bool {
        if !self.open {
            return self.clear();
        }
        self.after = None;
        self.failed = false;
        if let Some(ExtensionOutcome::Panel { nodes, .. }) = &mut self.last {
            nodes.clear();
            self.loading_strip = self.last.take();
        }
        true
    }

    /// Shows no panel. Returns whether anything changed.
    pub(super) fn clear(&mut self) -> bool {
        let old = std::mem::take(self);
        self.generation = old.generation;
        self.active = old.active;
        self.pressing = old.pressing;
        self.notice = old.notice;
        *self != old
    }

    /// Takes the session's new selection. Without an active approval the panel
    /// goes at once, with a read that was `due`. Returns whether to read it.
    pub(super) fn select(&mut self, info: &SessionPluginsInfo, due: bool) -> bool {
        let consent = info.selection.consent("checklist");
        let pending = consent.is_some_and(|approval| approval.stamp.pending_from.is_some());
        if info.generation < self.generation
            || (info.generation == self.generation && self.active && pending)
        {
            return due;
        }
        // The first one of a visit can be older than the list: the daemon decides.
        let first = self.generation == 0;
        // A take-back that this one replaced can still be on its way.
        if info.generation > self.generation {
            self.gap();
        }
        self.after = None;
        self.generation = info.generation;
        self.active = info
            .selection
            .standing_consent("checklist")
            .is_some_and(|approval| approval.allows(ExtensionOperation::Panel));
        if !self.active {
            self.clear();
        }
        self.active || first
    }
}

impl AppState {
    pub fn press_panel(&mut self, press: RunExtension, cx: &mut Context<'_, Self>) {
        let ConnState::Connected(daemon) = &self.conn else {
            return;
        };
        if self.panel.busy()
            || !self.panel.open
            || self.panel.last.is_none()
            || !daemon.panel
            || !press.session.is_some_and(|session| self.is_open(session))
        {
            return;
        }
        let id = RequestId::new();
        self.panel.pressing = Some(id);
        self.panel.notice = None;
        let command = Command::PressPanel(daemon.connection, id, Box::new(press));
        self.send_command(command, cx);
        cx.notify();
    }

    pub(super) fn is_open(&self, session: SessionId) -> bool {
        self.session
            .as_ref()
            .is_some_and(|slot| slot.id() == session)
    }

    /// Asks for the panel of the open session.
    pub fn read_panel(&mut self, cx: &mut Context<'_, Self>) {
        let (ConnState::Connected(daemon), Some(slot)) = (&self.conn, &self.session) else {
            return;
        };
        if !daemon.panel {
            self.panel.clear();
            return;
        }
        let (session, tab) = (slot.id(), self.panel.tab.clone());
        self.panel.after = Some(RequestId::new());
        let after = self.panel.after;
        self.send_command(Command::ReadPanel(session, tab, after), cx);
    }

    /// Shows `tab` of the panel in the place of the transcript.
    pub fn show_panel(&mut self, tab: Option<String>, cx: &mut Context<'_, Self>) {
        self.panel.open = true;
        self.panel.tab = tab;
        self.read_panel(cx);
        cx.notify();
    }

    /// Shows the transcript again.
    pub fn show_chat(&mut self, cx: &mut Context<'_, Self>) {
        self.panel.open = false;
        cx.notify();
    }
}

#[cfg(feature = "headless")]
#[cfg(test)]
mod tests {
    use fleet_core::plugins::PluginSelection;
    use fleet_protocol::EventBody;
    use fleet_protocol::response::{ExtensionOutcome as Outcome, PanelElement, PanelNode};
    use gpui::{AppContext as _, Entity, TestAppContext};

    use super::*;
    use crate::bridge::{DemoWorld, Mailbox, Update, demo_daemon_summary};
    use crate::model::{ExpandDefaults, Model, NodeKey};
    use crate::state::DRAIN_INTERVAL;

    struct Page(
        std::sync::Arc<Mailbox>,
        Entity<AppState>,
        SessionId,
        DemoWorld,
    );

    fn model(world: &DemoWorld) -> Model {
        Model::from_snapshot(world.snapshot(), ExpandDefaults::default())
    }

    fn connected(panel: bool, connection: u64) -> Update {
        let mut daemon = demo_daemon_summary();
        (daemon.panel, daemon.connection) = (panel, connection);
        Update::Conn(ConnState::Connected(daemon))
    }

    impl Page {
        fn replies(
            &self,
            cx: &mut TestAppContext,
        ) -> impl Fn(SessionId, Option<&str>, Outcome) -> Update + use<> {
            let after = self.1.read_with(cx, |state, _| state.panel.after);
            move |session, asked, outcome| Update::Panel {
                session,
                tab: asked.map(str::to_owned),
                after,
                outcome,
            }
        }

        fn open(cx: &mut TestAppContext, panel: bool) -> (Self, usize) {
            let (mailbox, defaults) = (Mailbox::new(64), ExpandDefaults::default());
            let state = cx.new(|cx| AppState::new(cx, mailbox.clone(), defaults, true));
            let mut page = Self(mailbox, state, SessionId::new(), DemoWorld::new(80));
            let model = model(&page.3);
            let key = |row: &crate::model::Row| matches!(row.key, NodeKey::Session(_));
            let key = model.rows().iter().find(|row| key(row)).unwrap().key;
            page.reads(cx, [Update::Model(Box::new(model)), connected(panel, 0)]);
            page.1.update(cx, |state, _| state.model.select_key(key));
            let reads = page.reads(cx, [connected(panel, 0)]);
            page.2 = page
                .1
                .read_with(cx, |s, _| s.session.as_ref().unwrap().id());
            (page, reads)
        }

        /// Applies `updates` and counts the panel reads they send.
        fn reads<const N: usize>(&self, cx: &mut TestAppContext, updates: [Update; N]) -> usize {
            self.1.update(cx, |state, _| state.commands.clear());
            self.0.push_batch(&mut updates.into());
            cx.executor().advance_clock(DRAIN_INTERVAL);
            cx.run_until_parked();
            let read = |command: &&Command| matches!(command, Command::ReadPanel(..));
            self.1
                .read_with(cx, |state, _| state.commands.iter().filter(read).count())
        }
    }

    fn list(version: &str) -> Outcome {
        let tabs = vec![fleet_core::plugins::PanelTab {
            id: "a".into(),
            title: "List".into(),
        }];
        Outcome::Panel {
            tabs,
            tab: "a".into(),
            nodes: vec![PanelNode {
                id: 1,
                parent: None,
                key: None,
                element: PanelElement::Button {
                    label: "Done".into(),
                    handle: 8,
                },
            }],
            version: version.into(),
        }
    }

    #[gpui::test]
    fn each_trigger_reads_once_and_a_hidden_list_reads_nothing(cx: &mut TestAppContext) {
        let (page, opened) = Page::open(cx, true);
        let changed = |session| {
            Update::Event(EventBody::SessionPanelChanged {
                session,
                project: None,
            })
        };
        assert_eq!(opened, 1);
        assert_eq!(page.reads(cx, [changed(page.2)]), 0, "Chat is selected");
        page.1.update(cx, |state, cx| state.show_panel(None, cx));
        assert_eq!(page.reads(cx, [changed(page.2), changed(page.2)]), 1);
        assert_eq!(page.reads(cx, [changed(SessionId::new())]), 0);
        assert_eq!(page.reads(cx, [Update::Model(Box::new(model(&page.3)))]), 1);
        assert_eq!(page.reads(cx, [connected(true, 1)]), 1);
        assert_eq!(page.reads(cx, [connected(false, 2)]), 0);
        assert_eq!(Page::open(cx, false).1, 0);
    }

    #[gpui::test]
    fn only_the_open_session_and_the_selected_tab_take_an_answer(cx: &mut TestAppContext) {
        let (page, _) = Page::open(cx, true);
        page.1
            .update(cx, |state, cx| state.show_panel(Some("a".into()), cx));
        let answer = page.replies(cx);
        page.reads(cx, [answer(page.2, Some("a"), list("1"))]);
        let refused = || Outcome::Refused {
            outside_input: false,
        };
        let other = SessionId::new();
        for late in [
            answer(other, Some("a"), list("2")),
            answer(other, Some("a"), refused()),
            answer(page.2, Some("b"), list("2")),
            answer(page.2, Some("b"), refused()),
            answer(page.2, None, Outcome::Busy),
        ] {
            page.reads(cx, [late]);
            page.1.read_with(cx, |state, _| {
                assert!(state.panel.last == Some(list("1")) && !state.panel.failed);
            });
        }
        page.1.update(cx, AppState::read_panel);
        let late = page.replies(cx)(page.2, Some("a"), refused());
        page.1.update(cx, AppState::read_panel);
        let answer = page.replies(cx);
        page.reads(cx, [late, answer(page.2, Some("a"), list("new"))]);
        let current = Some(list("new"));
        assert!(page.1.read_with(cx, |app, _| app.panel.last == current));
        page.1.update(cx, AppState::show_chat);
        page.reads(cx, [answer(page.2, Some("a"), refused())]);
        page.1
            .read_with(cx, |state, _| assert_eq!(state.panel, ExtPanel::default()));
    }

    fn selection(session: SessionId, generation: u64, approved: bool) -> Update {
        let extensions = serde_json::json!([{
            "id": "checklist", "digest": "", "grants": ["ui.session_panel"], "mode": "panel_only",
        }]);
        let mut selection = PluginSelection {
            enabled: vec!["checklist".into()],
            ..PluginSelection::default()
        };
        if approved {
            selection.extensions = serde_json::from_value(extensions).unwrap();
        }
        Update::Event(EventBody::SessionPlugins(SessionPluginsInfo {
            session,
            project: None,
            selection,
            generation,
            pending: false,
            supported: true,
        }))
    }

    fn pending(cx: &mut TestAppContext) -> (Page, RequestId) {
        let (page, _) = Page::open(cx, true);
        let id = RequestId::new();
        let answer = page.replies(cx);
        page.reads(cx, [answer(page.2, None, list("open"))]);
        page.1.update(cx, |state, _| {
            state.panel.open = true;
            state.panel.pressing = Some(id);
        });
        (page, id)
    }

    #[gpui::test]
    fn panel_press_refused_removes_the_strip_and_reads_once(cx: &mut TestAppContext) {
        for newer in [false, true] {
            let (page, id) = pending(cx);
            let refused = || Outcome::Refused {
                outside_input: false,
            };
            if newer {
                assert_eq!(page.reads(cx, [selection(page.2, 2, true)]), 1);
            }
            let late = page.replies(cx)(page.2, None, list("late"));
            let pressed = Update::Pressed(id, refused());
            assert_eq!(page.reads(cx, [pressed]), 1, "newer approval: {newer}");
            page.reads(cx, [late]);
            page.1.read_with(cx, |state, _| {
                assert!(!state.panel.open && state.panel.last.is_none());
            });
            let read = page.replies(cx)(page.2, None, refused());
            assert_eq!(page.reads(cx, [read]), 0, "no loop");
            assert!(page.1.read_with(cx, |app, _| app.panel.notice.is_some()));
        }
    }

    #[gpui::test]
    fn panel_press_result_stays_with_its_session(cx: &mut TestAppContext) {
        for lost in [false, true] {
            let (page, id) = pending(cx);
            let other = page.1.read_with(cx, |state, _| {
                let mut rows = state.model.sessions();
                rows.find(|row| row.id != page.2).unwrap().id
            });
            let go = |cx: &mut TestAppContext, session| {
                page.1.update(cx, |state, cx| {
                    state.select_session(session);
                    assert!(state.sync_session(cx));
                    let panel = &state.panel;
                    assert!(panel.last.is_none(), "a list never comes back unread");
                    (panel.pressing, panel.notice.is_some())
                })
            };
            let retry = |cx: &mut TestAppContext| {
                page.1.update(cx, |state, cx| {
                    state.retry_session(cx);
                    let panel = &state.panel;
                    assert!(panel.last.is_none(), "a list never comes back unread");
                    (panel.pressing, panel.notice.is_some())
                })
            };
            assert_eq!(go(cx, other), (None, false));
            assert_eq!(go(cx, page.2), (Some(id), false));
            assert_eq!(retry(cx), (Some(id), false));
            go(cx, other);
            if lost {
                page.reads(cx, [connected(false, 1)]);
            } else {
                page.reads(cx, [Update::Pressed(id, Outcome::PanelChanged)]);
            }
            page.1
                .read_with(cx, |app, _| assert!(app.panel.notice.is_none()));
            assert_eq!(go(cx, page.2), (None, true), "lost: {lost}");
            assert_eq!(retry(cx), (None, true), "lost: {lost}");
            page.reads(cx, [connected(false, 2)]);
            page.1.update(cx, |state, _| {
                assert!(state.panel.notice.take().is_some());
            });
            go(cx, other);
            page.1
                .read_with(cx, |app, _| assert!(app.left_panels.is_empty()));
        }
    }

    #[gpui::test]
    fn panel_press_drops_a_read_from_before_the_save(cx: &mut TestAppContext) {
        let (page, id) = pending(cx);
        let answer = page.replies(cx);
        let old = || answer(page.2, None, list("old"));
        page.reads(cx, [old(), Update::Pressed(id, Outcome::Pressed), old()]);
        page.1.read_with(cx, |state, _| {
            assert!(state.panel.busy() && state.panel.last == Some(list("open")));
        });
    }

    #[gpui::test]
    fn panel_press_without_an_answer_reads_once_and_never_repeats(cx: &mut TestAppContext) {
        for version in ["open", "done"] {
            let (page, _) = pending(cx);
            let answer = page.replies(cx);
            assert_eq!(page.reads(cx, [connected(true, 1)]), 1);
            page.1.read_with(cx, |state, _| {
                assert!(state.panel.busy() && state.panel.notice.is_some());
                let repeat = |cmd: &Command| matches!(cmd, Command::PressPanel(..));
                assert!(!state.commands.iter().any(repeat));
            });
            let update = page.replies(cx)(page.2, None, list(version));
            assert_eq!(page.reads(cx, [update]), 0);
            page.reads(cx, [answer(page.2, None, list("stale"))]);
            page.1.read_with(cx, |state, _| {
                assert!(!state.panel.busy() && state.panel.last == Some(list(version)));
            });
        }
    }

    #[gpui::test]
    fn a_take_back_removes_the_list_in_each_order(cx: &mut TestAppContext) {
        let (page, _) = Page::open(cx, true);
        let id = page.2;
        let shown = |cx: &mut TestAppContext| {
            page.1.read_with(cx, |state, _| {
                let panel = &state.panel;
                (panel.open, panel.last.is_some(), panel.failed)
            })
        };
        page.1.update(cx, |state, cx| state.show_panel(None, cx));
        let answer = page.replies(cx);
        page.reads(cx, [answer(id, None, list("1"))]);
        assert_eq!(shown(cx), (true, true, false));
        page.1.update(cx, AppState::read_panel);
        let answer = page.replies(cx);
        let late = || answer(id, None, list("late"));
        assert_eq!(page.reads(cx, [selection(id, 2, false), late()]), 1);
        assert_eq!(shown(cx), (false, false, false), "the answer came first");
        for late in [list("1"), Outcome::Busy] {
            page.reads(cx, [answer(id, None, late)]);
            assert_eq!(shown(cx), (false, false, false), "the event came first");
        }
        assert_eq!(
            page.reads(cx, [selection(id, 1, true)]),
            0,
            "an older event"
        );
        page.reads(cx, [Update::Model(Box::new(model(&page.3)))]);
        let busy = page.replies(cx)(id, None, Outcome::Busy);
        page.reads(cx, [late(), busy]);
        assert_eq!(shown(cx), (false, false, true));
        let mut pending = selection(id, 3, true);
        if let Update::Event(EventBody::SessionPlugins(info)) = &mut pending {
            info.selection.extensions[0].stamp.pending_from = Some(fleet_core::ProjectId::new());
        }
        assert_eq!(page.reads(cx, [selection(id, 3, true), pending]), 1);
        let answer = page.replies(cx);
        page.reads(cx, [answer(id, None, list("2")), selection(id, 2, false)]);
        assert_eq!(shown(cx), (false, true, false), "approved again");
        page.reads(cx, [selection(id, 5, true), selection(id, 4, false)]);
        let failed = page.replies(cx)(id, None, Outcome::Unavailable);
        page.reads(cx, [failed]);
        assert_eq!(shown(cx), (false, false, true), "a late older take-back");
        let listing = || Update::Model(Box::new(model(&page.3)));
        let other = selection(SessionId::new(), 9, false);
        assert_eq!(page.reads(cx, [listing(), other]), 1);
        assert_eq!(page.reads(cx, [listing(), selection(id, 2, false)]), 1);
        assert_eq!(page.reads(cx, [listing(), selection(id, 6, false)]), 0);
        for case in ["full", "replace", "overflow", "gap", "switch"] {
            page.reads(cx, [selection(id, 7, true)]);
            let old = page.replies(cx)(id, None, list("old"));
            page.1.update(cx, |state, cx| {
                state.panel.last = Some(list("shown"));
                if case == "switch" {
                    let other = state.model.sessions().find(|row| row.id != id).unwrap().id;
                    for session in [other, id] {
                        state.select_session(session);
                        assert!(state.sync_session(cx));
                    }
                } else {
                    let mut updates = match case {
                        "replace" => vec![connected(true, 1)],
                        "gap" => vec![Update::PanelGap, listing()],
                        _ => vec![listing()],
                    };
                    state.apply_updates(&mut updates, case == "overflow", cx);
                }
            });
            let failed = page.replies(cx)(id, None, Outcome::Unavailable);
            page.reads(cx, [failed, old]);
            assert_eq!(shown(cx), (false, case == "full", true), "{case}");
        }
        assert_eq!(page.reads(cx, [selection(id, 6, false)]), 1);
        let renewed = page.replies(cx)(id, None, list("renewed"));
        page.reads(cx, [renewed]);
        assert_eq!(shown(cx), (false, true, false));
        page.1
            .update(cx, |state, cx| state.show_panel(Some("a".into()), cx));
        let answer = page.replies(cx);
        page.reads(cx, [answer(id, Some("a"), list("shown"))]);
        assert_eq!(page.reads(cx, [Update::PanelGap, listing()]), 1);
        assert_eq!(shown(cx), (true, false, false));
        page.1.read_with(cx, |app, _| {
            let Some(Outcome::Panel { tabs, nodes, .. }) = &app.panel.loading_strip else {
                panic!("the tabs stay")
            };
            assert!(tabs.len() == 1 && nodes.is_empty());
        });
        let fresh = page.replies(cx);
        page.reads(cx, [fresh(id, Some("a"), list("new"))]);
        page.1.read_with(cx, |state, _| {
            assert!(state.panel.open && state.panel.tab.as_deref() == Some("a"));
            assert_eq!(state.panel.last, Some(list("new")));
        });
    }

    #[gpui::test]
    fn overflow_reads_the_open_sessions_plugin_selection(cx: &mut TestAppContext) {
        let (page, _) = Page::open(cx, true);
        let id = page.2;
        page.reads(cx, [selection(id, 1, true)]);
        page.1.update(cx, |state, cx| state.show_panel(None, cx));
        let lost = std::array::from_fn::<_, 65, _>(|_| selection(id, 2, false));
        page.reads(cx, lost);
        assert_eq!(page.0.dropped(), 65);
        page.1.read_with(cx, |state, _| {
            assert!(state.panel.open);
            assert!(state.commands.contains(&Command::LoadSessionPlugins(id)));
        });
        let Update::Event(EventBody::SessionPlugins(info)) = selection(id, 2, false) else {
            unreachable!();
        };
        page.reads(cx, [Update::SessionPlugins(Box::new(info))]);
        page.1.read_with(cx, |state, _| assert!(!state.panel.open));
    }

    #[gpui::test]
    fn only_a_standing_panel_approval_of_the_open_session_keeps_the_list(cx: &mut TestAppContext) {
        for (case, keeps) in [("another", true), ("stale", false), ("tools", false)] {
            let (page, _) = pending(cx);
            let session = if keeps { SessionId::new() } else { page.2 };
            let mut update = selection(session, 2, !keeps);
            if let Update::Event(EventBody::SessionPlugins(info)) = &mut update
                && let Some(approval) = info.selection.extensions.first_mut()
            {
                approval.stale = case == "stale";
                if case == "tools" {
                    approval.mode = fleet_core::plugins::ExtensionMode::ToolsOnly;
                }
            }
            page.reads(cx, [update]);
            let shown = |app: &AppState| (app.panel.open, app.panel.last.is_some());
            let shown = page.1.read_with(cx, |app, _| shown(app));
            assert_eq!(shown, (keeps, keeps), "{case}");
        }
    }
}
