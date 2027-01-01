//! `AppState`'s side of an extension's panel on the session page. The app keeps
//! no truth of its own: each event, new connection or selected tab reads the
//! panel again, and the daemon decides who gets one.

use fleet_core::SessionId;
use fleet_core::plugins::{ExtensionOperation, SessionPluginsInfo};
use fleet_protocol::response::ExtensionOutcome;
use gpui::Context;

use super::AppState;
use crate::bridge::{Command, ConnState};

/// What the session page shows of the panel.
#[derive(Debug, Default, PartialEq)]
pub struct ExtPanel {
    /// The panel stands in the place of the transcript.
    pub open: bool,
    /// The tab that the person selected. `None` asks for the first one.
    pub tab: Option<String>,
    /// The last [`ExtensionOutcome::Panel`].
    pub last: Option<ExtensionOutcome>,
    /// The latest read failed, so `last` may be out of date.
    pub failed: bool,
    /// The approval is gone and no read was sent since, so each answer is old.
    revoked: bool,
    /// Of the newest selection seen. An older one can arrive after it.
    generation: u64,
}

impl ExtPanel {
    /// Takes the answer to a read of `tab`. Returns whether anything shown
    /// changed.
    pub(super) fn apply(&mut self, tab: Option<&String>, outcome: ExtensionOutcome) -> bool {
        match outcome {
            // The person selected another tab meanwhile.
            _ if self.revoked || tab != self.tab.as_ref() => false,
            ExtensionOutcome::Refused { .. } => self.clear(),
            ExtensionOutcome::Panel { .. } => {
                let last = Some(outcome);
                let changed = self.failed || self.last != last;
                self.failed = false;
                self.last = last;
                changed
            }
            _ => !std::mem::replace(&mut self.failed, true),
        }
    }

    /// Shows no panel. Returns whether anything changed.
    fn clear(&mut self) -> bool {
        let old = std::mem::take(self);
        self.generation = old.generation;
        *self != old
    }

    /// Takes the session's new selection. Without an active approval the panel
    /// goes at once, with a read that was `due`. Returns whether to read it.
    pub(super) fn select(&mut self, info: &SessionPluginsInfo, due: bool) -> bool {
        if info.generation < self.generation {
            return due;
        }
        self.generation = info.generation;
        let active = info
            .selection
            .standing_consent("checklist")
            .is_some_and(|approval| approval.allows(ExtensionOperation::Panel));
        if !active {
            self.clear();
            self.revoked = true;
        }
        active
    }
}

impl AppState {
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
            self.panel = ExtPanel::default();
            return;
        }
        self.panel.revoked = false;
        let (session, tab) = (slot.id(), self.panel.tab.clone());
        self.send_command(Command::ReadPanel { session, tab }, cx);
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
    use fleet_protocol::{EventBody, response::ExtensionOutcome as Outcome};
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
            let read = |command: &&Command| matches!(command, Command::ReadPanel { .. });
            self.1
                .read_with(cx, |state, _| state.commands.iter().filter(read).count())
        }
    }

    fn answer(session: SessionId, asked: Option<&str>, outcome: Outcome) -> Update {
        let tab = asked.map(str::to_owned);
        Update::Panel {
            session,
            tab,
            outcome,
        }
    }

    fn list(version: &str) -> Outcome {
        let (tabs, nodes) = (Vec::new(), Vec::new());
        Outcome::Panel {
            tabs,
            tab: "a".into(),
            nodes,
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
        page.reads(cx, [answer(id, None, list("1"))]);
        assert_eq!(shown(cx), (true, true, false));
        assert_eq!(page.reads(cx, [selection(id, 2, false)]), 0);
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
        assert_eq!(page.reads(cx, [selection(id, 3, true)]), 1);
        page.reads(cx, [answer(id, None, list("2")), selection(id, 2, false)]);
        assert_eq!(shown(cx), (false, true, false), "approved again");
        let listing = || Update::Model(Box::new(model(&page.3)));
        let other = selection(SessionId::new(), 9, false);
        assert_eq!(page.reads(cx, [listing(), other]), 1);
        assert_eq!(page.reads(cx, [listing(), selection(id, 2, false)]), 1);
        assert_eq!(page.reads(cx, [listing(), selection(id, 4, false)]), 0);
    }
}
