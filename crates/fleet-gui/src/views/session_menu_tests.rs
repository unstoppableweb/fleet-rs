//! GUI tests of the session header's `…` menu: the real `Workspace` over the
//! real `AppState`, in GPUI's test app (a test platform with a no-op text
//! system: no window server, nothing on screen). Clicks and keys go through
//! the window's event dispatch, as the platform would deliver them.
//!
//! Text has no width here, so geometry comes from what is fixed in size: the
//! `…` button's painted bounds and the menu's 28px rows.

use std::sync::Arc;

use fleet_core::event::EventKind;
use fleet_core::model::SessionState;
use fleet_core::{SessionEvent, SessionId, Timestamp};
use fleet_protocol::{EventBody, StopScope};
use gpui::{
    AppContext as _, Bounds, Entity, Focusable as _, InputEvent as _, Modifiers, MouseButton,
    MouseDownEvent, MouseMoveEvent, MouseUpEvent, Pixels, TestAppContext, VisualTestContext,
    WindowAppearance, WindowHandle, point, px,
};

use crate::bridge::{
    Action, ConnState, DemoWorld, MAILBOX_CAPACITY, Mailbox, Update, demo_daemon_summary,
};
use crate::clock::Clock;
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::perf::Perf;
use crate::picker::{FixedPicker, set_picker};
use crate::state::{AppState, DRAIN_INTERVAL, OverlayRequest};
use crate::theme::{Theme, ThemeMode};
use crate::transcript::{Phase, SessionSlot, TranscriptUpdate, sample};
use crate::ui::{MENU_DIVIDER_MARGIN, MENU_PADDING, MENU_ROW_HEIGHT};
use crate::views::Workspace;
use crate::views::session_menu::{MENU_GAP, MenuProbe, SESSION_MENU_WIDTH};

/// The app with a session that has delegates open on its page.
struct Gui {
    window: WindowHandle<Workspace>,
    state: Entity<AppState>,
    mailbox: Arc<Mailbox>,
    session: SessionId,
}

#[cfg(debug_assertions)]
pub(super) fn approval_window(cx: &mut TestAppContext) -> WindowHandle<Workspace> {
    let mut gui = Gui::boot(cx);
    let turn = fleet_core::TurnId::new();
    gui.set_state(cx, SessionState::AwaitingApproval { turn });
    gui.window
}

impl Gui {
    fn boot(cx: &mut TestAppContext) -> Self {
        cx.update(|cx| {
            cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
            cx.set_global(Perf::new());
            cx.set_global(Clock::new(cx));
            set_picker(cx, FixedPicker(None));
            crate::actions::bind_keys(cx);
        });
        let mailbox = Mailbox::new(MAILBOX_CAPACITY);
        let mut state = None;
        let window = cx.add_window(|window, cx| {
            let entity = cx
                .new(|cx| AppState::new(cx, Arc::clone(&mailbox), ExpandDefaults::default(), true));
            state = Some(entity.clone());
            Workspace::new(entity, window, cx)
        });
        let state = state.expect("the window builder ran");
        // The window has the user's attention, as when they click in it:
        // focus moves are only reported for an active window.
        cx.update_window(window.into(), |_, window, _| window.activate_window())
            .expect("the window is open");
        let model = Model::from_snapshot(DemoWorld::new(80).snapshot(), ExpandDefaults::default());
        mailbox.push(Update::Model(Box::new(model)));
        mailbox.push(Update::Conn(ConnState::Connected(demo_daemon_summary())));
        let mut gui = Self {
            window,
            state,
            mailbox,
            session: SessionId::new(),
        };
        gui.settle(cx);
        gui.session = gui.select(cx, |m, id| {
            m.session(id).is_some_and(|s| s.parent.is_none()) && m.children(id).next().is_some()
        });
        gui.set_state(cx, SessionState::Idle);
        gui
    }

    /// Selects the first session `pick` accepts and opens its transcript.
    fn select(
        &mut self,
        cx: &mut TestAppContext,
        pick: impl Fn(&Model, SessionId) -> bool,
    ) -> SessionId {
        let id = self.state.update(cx, |s, cx| {
            let id = s
                .model
                .rows()
                .iter()
                .find_map(|row| match row.key {
                    NodeKey::Session(id) if pick(&s.model, id) => Some(id),
                    _ => None,
                })
                .expect("the demo fleet has such a session");
            s.select_session(id);
            s.sync_session(cx);
            cx.notify();
            id
        });
        self.settle(cx);
        let serial = self
            .state
            .read_with(cx, |s, _| s.session.as_ref().map_or(0, SessionSlot::serial));
        let transcript = sample::model_in(id, SessionState::Idle, sample::showcase(), None);
        self.mailbox.push(Update::Transcript {
            session: id,
            serial,
            update: TranscriptUpdate::Opened(Box::new(transcript)),
        });
        self.settle(cx);
        id
    }

    /// Sets the session's state, as a daemon `State` event would.
    fn set_state(&mut self, cx: &mut TestAppContext, state: SessionState) {
        let event = SessionEvent {
            session: self.session,
            seq: 1,
            at: Timestamp::now(),
            kind: EventKind::State { state },
        };
        self.mailbox.push(Update::Event(EventBody::Session {
            project: None,
            event,
        }));
        self.settle(cx);
    }

    fn draw(&self, cx: &mut TestAppContext) {
        cx.update_window(self.window.into(), |_, window, cx| {
            window.draw(cx).clear(cx);
        })
        .expect("the window is open");
    }

    /// Applies what is queued and redraws until nothing changes.
    fn settle(&mut self, cx: &mut TestAppContext) {
        for _ in 0..3 {
            cx.executor().advance_clock(DRAIN_INTERVAL);
            cx.run_until_parked();
            self.draw(cx);
        }
    }

    fn click(&mut self, cx: &mut TestAppContext, x: f32, y: f32) {
        let position = point(px(x), px(y));
        cx.update_window(self.window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseMoveEvent {
                    position,
                    pressed_button: None,
                    modifiers: Modifiers::default(),
                }
                .to_platform_input(),
                cx,
            );
            window.dispatch_event(
                MouseDownEvent {
                    button: MouseButton::Left,
                    position,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                    first_mouse: false,
                }
                .to_platform_input(),
                cx,
            );
            window.dispatch_event(
                MouseUpEvent {
                    button: MouseButton::Left,
                    position,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                }
                .to_platform_input(),
                cx,
            );
        })
        .expect("the window is open");
        self.settle(cx);
    }

    fn keys(&mut self, cx: &mut TestAppContext, keys: &str) {
        cx.simulate_keystrokes(self.window.into(), keys);
        self.settle(cx);
    }

    fn anchor(&self, cx: &mut TestAppContext) -> Bounds<Pixels> {
        self.window
            .read_with(cx, |ws, cx| ws.session_view(cx).read(cx).menu_anchor())
            .expect("the window is open")
    }

    /// Clicks the `…` button and checks the menu opened.
    fn open_menu(&mut self, cx: &mut TestAppContext) {
        let anchor = self.anchor(cx);
        assert!(anchor.size.width > px(0.), "the … button is painted");
        let center = anchor.center();
        self.click(cx, f32::from(center.x), f32::from(center.y));
        assert!(self.menu_open(cx), "a click on … opens the session menu");
    }

    fn menu_open(&self, cx: &mut TestAppContext) -> bool {
        self.window
            .read_with(cx, |ws, cx| ws.session_menu_probe(cx).is_some())
            .expect("the window is open")
    }

    fn overlay_open(&self, cx: &mut TestAppContext) -> bool {
        self.window
            .read_with(cx, |ws, _| ws.has_overlay())
            .expect("the window is open")
    }

    /// The centre of row `ix` of the open menu, `dividers` hairlines down.
    fn row_center(&self, cx: &mut TestAppContext, ix: u8, dividers: u8) -> (f32, f32) {
        let anchor = self.anchor(cx);
        let right = f32::from(anchor.right());
        let x = (right - SESSION_MENU_WIDTH).max(8.) + SESSION_MENU_WIDTH / 2.;
        let y = f32::from(anchor.bottom())
            + MENU_GAP
            + MENU_PADDING
            + MENU_ROW_HEIGHT * f32::from(ix)
            + MENU_ROW_HEIGHT / 2.
            + (2. * MENU_DIVIDER_MARGIN + 1.) * f32::from(dividers);
        (x, y)
    }

    /// Clicks row `ix` of the open menu, `dividers` hairlines down.
    fn click_row(&mut self, cx: &mut TestAppContext, ix: u8, dividers: u8) {
        let (x, y) = self.row_center(cx, ix, dividers);
        self.click(cx, x, y);
    }

    /// Moves the pointer onto row `ix` of the open menu.
    fn hover_row(&mut self, cx: &mut TestAppContext, ix: u8, dividers: u8) {
        let (x, y) = self.row_center(cx, ix, dividers);
        cx.update_window(self.window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseMoveEvent {
                    position: point(px(x), px(y)),
                    pressed_button: None,
                    modifiers: Modifiers::default(),
                }
                .to_platform_input(),
                cx,
            );
        })
        .expect("the window is open");
        self.settle(cx);
    }

    fn probe(&self, cx: &mut TestAppContext) -> MenuProbe {
        self.window
            .read_with(cx, Workspace::session_menu_probe)
            .expect("the window is open")
            .expect("the session menu is open")
    }

    fn sent(&self, cx: &mut TestAppContext) -> Vec<Action> {
        self.state.update(cx, |s, _| std::mem::take(&mut s.sent))
    }

    fn focus_composer(&mut self, cx: &mut TestAppContext) {
        self.window
            .update(cx, |ws, window, cx| ws.focus_composer(window, cx))
            .expect("the window is open");
        self.settle(cx);
    }

    fn composer_focused(&self, cx: &mut TestAppContext) -> bool {
        self.window
            .update(cx, |ws, window, cx| {
                ws.composer_input(cx).focus_handle(cx).is_focused(window)
            })
            .expect("the window is open")
    }
}

#[gpui::test]
fn a_click_on_an_available_row_sends_what_its_button_sent(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    // Edit label, Edit plugins | Park, Fork | Stop, Stop tree.
    gui.click_row(cx, 4, 2);
    assert_eq!(
        gui.sent(cx),
        [Action::Stop {
            session: gui.session,
            scope: StopScope::Session,
        }]
    );
    assert!(!gui.overlay_open(cx), "choosing a row closes the menu");
}

#[gpui::test]
fn resume_sends_resume_on_a_stopped_session(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.set_state(cx, SessionState::Stopped);
    gui.sent(cx);
    gui.open_menu(cx);
    gui.click_row(cx, 2, 1);
    assert_eq!(gui.sent(cx), [Action::Resume(gui.session)]);
}

#[gpui::test]
fn a_disabled_row_ignores_the_click(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.set_state(cx, SessionState::Stopped);
    gui.sent(cx);
    gui.open_menu(cx);
    // Stop is off on a stopped session.
    gui.click_row(cx, 4, 2);
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
    assert!(gui.menu_open(cx), "the menu stays");
}

#[gpui::test]
fn a_click_away_closes_the_menu_and_sends_nothing(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    gui.click(cx, 40., 600.);
    assert!(!gui.overlay_open(cx));
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
}

#[gpui::test]
fn edit_label_puts_the_keyboard_in_the_title_field(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.open_menu(cx);
    gui.click_row(cx, 0, 0);
    let id = gui.session;
    assert_eq!(gui.state.read_with(cx, |s, _| s.renaming), Some(id));
    let typing = gui
        .window
        .update(cx, |ws, window, cx| {
            ws.session_view(cx).read(cx).rename_focused(window, cx)
        })
        .expect("the window is open");
    assert!(typing, "the rename field has the keyboard");
    cx.simulate_input(gui.window.into(), "typed");
    let mut daemon = demo_daemon_summary();
    daemon.connection += 1; // The page opens again, and the text stays.
    gui.mailbox.push(Update::Conn(ConnState::Connected(daemon)));
    gui.settle(cx);
    gui.keys(cx, "enter");
    let title = "typed".into();
    let renamed = Action::Rename { session: id, title };
    assert_eq!(gui.sent(cx).last(), Some(&renamed));
    let other = gui.select(cx, |_, other| other != id); // No page gets another's text.
    for (to, own) in [(id, None), (other, Some(other))] {
        gui.open_menu(cx);
        gui.click_row(cx, 0, 0);
        cx.simulate_input(gui.window.into(), "typed");
        gui.state.update(cx, |s, cx| {
            s.select_session(to);
            s.renaming = own.or(s.renaming); // The tab menu does both at once.
            cx.notify();
        });
        gui.settle(cx);
        gui.keys(cx, "enter");
        let sent = format!("{:?}", gui.sent(cx));
        assert_eq!(sent.contains("Rename"), own.is_some(), "{sent}");
        assert!(!sent.contains("typed"), "{sent}");
    }
}

#[gpui::test]
fn the_keyboard_goes_back_to_the_composer_after_a_row(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.focus_composer(cx);
    assert!(gui.composer_focused(cx));
    gui.open_menu(cx);
    assert!(!gui.composer_focused(cx), "the open menu has the keyboard");
    gui.click_row(cx, 2, 1);
    assert_eq!(gui.sent(cx).last(), Some(&Action::Park(gui.session)));
    assert!(gui.composer_focused(cx), "Park hands the keyboard back");

    gui.open_menu(cx);
    gui.keys(cx, "escape");
    assert!(!gui.overlay_open(cx));
    assert!(gui.composer_focused(cx), "Escape hands it back too");

    gui.open_menu(cx);
    gui.click(cx, 40., 600.);
    assert!(gui.composer_focused(cx), "and a click away");
}

#[gpui::test]
fn the_menu_closes_when_its_page_goes_away(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let first = gui.session;
    gui.open_menu(cx);
    // Another session selected under the menu (the sidebar's arrows, a tab).
    gui.state.update(cx, |s, cx| {
        let other = s
            .model
            .rows()
            .iter()
            .find_map(|row| match row.key {
                NodeKey::Session(id) if id != first => Some(id),
                _ => None,
            })
            .expect("the demo fleet has another session");
        s.select_session(other);
        s.sync_session(cx);
        cx.notify();
    });
    gui.settle(cx);
    assert!(!gui.overlay_open(cx), "the menu does not outlive its page");

    // Settings over the page closes it as well.
    gui.state.update(cx, |s, cx| {
        s.select_session(first);
        s.sync_session(cx);
        cx.notify();
    });
    gui.settle(cx);
    gui.open_menu(cx);
    gui.keys(
        cx,
        if cfg!(target_os = "macos") {
            "cmd-,"
        } else {
            "ctrl-,"
        },
    );
    assert!(!gui.menu_open(cx), "Settings takes the page away");
}

#[gpui::test]
fn the_menu_closes_when_the_keyboard_leaves_it(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    // `cmd-1` (`ctrl-1` off macOS) focuses the sidebar; the arrows then move
    // the sidebar, and nothing the menu would do can reach the previous session.
    gui.keys(
        cx,
        if cfg!(target_os = "macos") {
            "cmd-1"
        } else {
            "ctrl-1"
        },
    );
    assert!(!gui.overlay_open(cx));
    gui.keys(cx, "down enter");
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
}

#[gpui::test]
fn the_menu_closes_when_its_session_is_removed(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    // Its worktree removed (from the CLI, another client): the session goes
    // with it, and the menu with the session, offering nothing.
    let (worktree, project) = gui.state.read_with(cx, |s, _| {
        let row = s.model.session(gui.session).expect("the session is there");
        (
            row.worktree.expect("a worktree session"),
            row.project.expect("a project session"),
        )
    });
    gui.mailbox.push(Update::Event(EventBody::WorktreeRemoved {
        id: worktree,
        project,
    }));
    gui.settle(cx);
    assert!(
        gui.state
            .read_with(cx, |s, _| s.model.session(gui.session).is_none())
    );
    assert!(!gui.overlay_open(cx), "the menu goes with its session");
    gui.keys(cx, "enter");
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
}

#[gpui::test]
fn the_menu_closes_when_the_plugins_page_opens(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.open_menu(cx);
    gui.keys(
        cx,
        if cfg!(target_os = "macos") {
            "cmd-shift-p"
        } else {
            "ctrl-shift-p"
        },
    );
    assert!(gui.state.read_with(cx, |s, _| s.plugins_page_open()));
    assert!(!gui.menu_open(cx), "Plugins takes the page away");
}

#[gpui::test]
fn the_menu_closes_with_its_tab(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let id = gui.session;
    gui.open_menu(cx);
    gui.sent(cx);
    gui.keys(
        cx,
        if cfg!(target_os = "macos") {
            "cmd-w"
        } else {
            "ctrl-w"
        },
    );
    assert!(!gui.menu_open(cx), "the menu goes with its tab");
    // What `cmd-w` sends is the tab's own business; the menu sent nothing.
    let menu_rows = [
        Action::Park(id),
        Action::Stop {
            session: id,
            scope: StopScope::Tree,
        },
    ];
    assert!(!gui.sent(cx).iter().any(|a| menu_rows.contains(a)));
}

#[gpui::test]
fn switching_away_closes_the_menu_and_keeps_the_keyboard(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.focus_composer(cx);
    gui.open_menu(cx);
    // Cmd-Tab to another app: GPUI reports it as a focus-out.
    VisualTestContext::from_window(gui.window.into(), cx).deactivate_window();
    gui.settle(cx);
    assert!(!gui.overlay_open(cx), "the menu closes");
    // Back again: the keyboard is in the composer, not the sidebar.
    cx.update_window(gui.window.into(), |_, window, _| window.activate_window())
        .expect("the window is open");
    gui.settle(cx);
    assert!(gui.composer_focused(cx), "the keyboard is where it was");
}

#[gpui::test]
fn edit_plugins_gives_the_keyboard_back_when_the_panel_closes(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.focus_composer(cx);
    gui.open_menu(cx);
    gui.click_row(cx, 1, 0);
    assert!(gui.overlay_open(cx), "Edit plugins opens the panel");
    assert!(!gui.menu_open(cx));
    assert!(!gui.composer_focused(cx), "the panel has the keyboard");
    gui.keys(cx, "escape");
    assert!(!gui.overlay_open(cx));
    assert!(gui.composer_focused(cx), "closing the panel gives it back");
}

#[gpui::test]
fn the_explanation_is_the_lit_rows(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.open_menu(cx);
    gui.keys(cx, "down down down");
    let probe = gui.probe(cx);
    assert_eq!(probe.highlight, Some(2));
    assert_eq!(probe.explaining, Some("Park"));
    // The pointer takes the one highlight, and the card goes with it.
    gui.hover_row(cx, 5, 2);
    let probe = gui.probe(cx);
    assert_eq!(probe.highlight, Some(5));
    assert_eq!(probe.explaining, Some("Stop tree"));
    // And the keyboard takes it back.
    gui.keys(cx, "up");
    let probe = gui.probe(cx);
    assert_eq!(probe.highlight, Some(4));
    assert_eq!(probe.explaining, Some("Stop"));
}

// -- Fork -----------------------------------------------------------------------

impl Gui {
    /// Marks the open session as having finished a turn (`last_turn`).
    fn give_history(&mut self, cx: &mut TestAppContext) {
        let id = self.session;
        self.state.update(cx, |s, cx| {
            let mut row = s.model.session(id).expect("the session").clone();
            row.has_history = true;
            row.has_native = true;
            s.model.upsert_session(row);
            s.model.flush();
            cx.notify();
        });
        self.settle(cx);
    }
}

#[gpui::test]
fn fork_is_disabled_until_a_turn_has_finished_and_says_why(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    let fork = gui.probe(cx).rows[3].clone();
    assert_eq!(fork.label, "Fork");
    assert!(!fork.enabled && !fork.destructive && fork.explained);
    gui.hover_row(cx, 3, 1);
    let probe = gui.probe(cx);
    assert_eq!(probe.explaining, Some("Fork"));
    assert!(
        probe
            .explanation
            .is_some_and(|why| why.contains("no turn has finished")),
        "{probe:?}"
    );
    gui.click_row(cx, 3, 1);
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
    assert!(gui.menu_open(cx), "a disabled Fork keeps the menu");
    // Mid-turn it is off too, for its own reason.
    gui.keys(cx, "escape");
    gui.give_history(cx);
    gui.set_state(
        cx,
        SessionState::Running {
            turn: fleet_core::TurnId::new(),
        },
    );
    gui.open_menu(cx);
    gui.hover_row(cx, 3, 1);
    let probe = gui.probe(cx);
    assert!(!probe.rows[3].enabled);
    assert!(
        probe
            .explanation
            .is_some_and(|why| why.contains("turn is running")),
        "{probe:?}"
    );
}

#[gpui::test]
fn fork_forks_at_once_and_opens_the_new_session_ready_to_type(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.give_history(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    assert!(gui.probe(cx).rows[3].enabled, "Fork is available");
    gui.click_row(cx, 3, 1);
    assert_eq!(gui.sent(cx), [Action::Fork(gui.session)]);
    assert!(!gui.overlay_open(cx), "choosing Fork closes the menu");

    // The daemon's answer: the new row, then the bridge selects it.
    let source = gui.session;
    let fork = SessionId::new();
    gui.state.update(cx, |s, cx| {
        let mut row = s.model.session(source).expect("the source").clone();
        row.id = fork;
        row.root = fork;
        row.title = format!("{} (fork)", row.title).into();
        s.model.upsert_session(row);
        s.model.flush();
        cx.notify();
    });
    gui.mailbox.push(Update::SelectSession(fork));
    gui.settle(cx);
    assert_eq!(gui.selection(cx), Some(NodeKey::Session(fork)));
    assert!(
        gui.composer_focused(cx),
        "the new session's composer has the keyboard"
    );
}

/// Whichever comes first, the failure of the old open or the new connection,
/// and also when one drain brings both.
#[gpui::test]
fn a_new_connection_opens_an_unloaded_session_one_time(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let page = |gui: &Gui, cx: &TestAppContext| {
        gui.state.read_with(cx, |s, _| {
            let slot = s.session.as_ref().expect("an open session");
            (slot.serial(), slot.phase().clone())
        })
    };
    let fail = |gui: &Gui, serial| {
        gui.mailbox.push(Update::Transcript {
            session: gui.session,
            serial,
            update: TranscriptUpdate::Failed("refused".into()),
        });
    };
    let connect = |gui: &Gui, connection| {
        let mut daemon = demo_daemon_summary();
        daemon.connection += connection;
        gui.mailbox.push(Update::Conn(ConnState::Connected(daemon)));
    };
    let orders = [(true, false), (false, false), (true, true), (false, true)];
    for (connection, (failure_first, one_drain)) in (1..).zip(orders) {
        gui.state.update(cx, AppState::retry_session);
        let (old, phase) = page(&gui, cx);
        assert_eq!(phase, Phase::Loading);
        if failure_first {
            fail(&gui, old);
        } else {
            connect(&gui, connection);
        }
        if !one_drain {
            gui.settle(cx);
        }
        if failure_first {
            connect(&gui, connection);
        } else {
            fail(&gui, old);
        }
        gui.settle(cx);
        let (new, phase) = page(&gui, cx);
        let order = format!("failure first: {failure_first}, one drain: {one_drain}");
        assert_eq!(phase, Phase::Loading, "{order}");
        assert_ne!(new, old, "{order}");

        // The second open fails too: the page says so, and there is no third.
        fail(&gui, new);
        gui.settle(cx);
        connect(&gui, connection);
        gui.settle(cx);
        let failed = Phase::Failed("refused".into());
        assert_eq!(page(&gui, cx), (new, failed), "{order}");
    }
}

#[gpui::test]
fn a_daemon_without_fork_shows_no_fork_row(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.give_history(cx);
    gui.mailbox.push(Update::Conn(ConnState::Connected(
        crate::bridge::DaemonSummary {
            fork: false,
            created_by: false,
            created_by_session: false,
            ..demo_daemon_summary()
        },
    )));
    gui.settle(cx);
    gui.open_menu(cx);
    assert!(
        !gui.probe(cx).rows.iter().any(|r| r.label == "Fork"),
        "{:?}",
        gui.probe(cx).rows
    );
}

#[gpui::test]
fn dismiss_plan_targets_only_the_stopped_offer(cx: &mut TestAppContext) {
    use fleet_core::{RequestId, TurnId, plan::PendingPlan};

    const DISMISS_PLAN: &str = "dismiss-plan-3";

    let mut gui = Gui::boot(cx);
    let id = gui.session;
    let item = sample::proposed_plan("# Keep this plan");
    let plan = PendingPlan {
        request: RequestId::new(),
        turn: TurnId::new(),
        item: item.id,
        implementing: None,
        claim: None,
    };
    gui.state.update(cx, |state, cx| {
        let mut row = state.model.session(id).unwrap().clone();
        row.state = SessionState::Stopped;
        row.awaits_plan = true;
        row.has_history = true;
        row.has_native = true;
        row.unanswered_plan = Some(plan.request);
        state.model.upsert_session(row);
        state.model.flush();
        let transcript = sample::model_in(id, SessionState::Stopped, vec![item], None);
        state.session = Some(SessionSlot::with_model(transcript));
        cx.notify();
    });
    gui.settle(cx);
    gui.open_menu(cx);
    assert_eq!(gui.probe(cx).rows[3].label, "Dismiss plan");
    gui.sent(cx);
    // Dismissed elsewhere while its row is lit: Enter chooses no other row.
    gui.keys(cx, "down down down down");
    assert_eq!(gui.probe(cx).highlight, Some(3));
    for offer in [None, Some(plan.request)] {
        gui.state.update(cx, |state, cx| {
            let mut row = state.model.session(id).unwrap().clone();
            row.unanswered_plan = offer;
            state.model.upsert_session(row);
            state.model.flush();
            cx.notify();
        });
        gui.settle(cx);
        if offer.is_none() {
            let probe = gui.probe(cx);
            assert_eq!((probe.rows[3].label, probe.highlight), ("Fork", None));
            gui.keys(cx, "enter");
            assert!(gui.menu_open(cx));
            assert_eq!(gui.sent(cx), [] as [Action; 0]);
        }
    }
    gui.click_row(cx, 3, 1);
    assert!(gui.overlay_open(cx));
    gui.set_state(cx, SessionState::Idle);
    assert!(!gui.overlay_open(cx));
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
    let other = PendingPlan {
        request: RequestId::new(),
        ..plan
    };
    gui.state.update(cx, |state, cx| {
        let slot = state.session.as_mut().unwrap();
        slot.apply(TranscriptUpdate::Approvals(vec![
            plan.request("# Keep this plan"),
            other.request("# Another"),
        ]));
        cx.notify();
    });
    let mut visual = VisualTestContext::from_window(gui.window.into(), cx);
    for state in [
        SessionState::Idle,
        SessionState::Parked,
        SessionState::Running { turn: plan.turn },
    ] {
        gui.set_state(cx, state);
        assert!(visual.debug_bounds(DISMISS_PLAN).is_none());
    }
    let mut old = demo_daemon_summary();
    old.dismiss_plan = false;
    gui.mailbox.push(Update::Conn(ConnState::Connected(old)));
    gui.set_state(cx, SessionState::Stopped);
    assert!(visual.debug_bounds(DISMISS_PLAN).is_none());
    gui.mailbox
        .push(Update::Conn(ConnState::Connected(demo_daemon_summary())));
    gui.settle(cx);
    gui.sent(cx);
    gui.click_control(cx, DISMISS_PLAN);
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
    gui.click_control(cx, "confirm-dismiss-plan");
    assert_eq!(gui.sent(cx), [Action::DismissPlan(id, plan.request)]);
    gui.state.update(cx, |state, _| {
        let slot = state.session.as_mut().unwrap();
        assert_eq!(slot.approvals().len(), 2);
        slot.resolve(plan.request);
        assert_eq!(slot.approvals(), &[other.request("# Another")]);
        assert!(slot.model().unwrap().index_of(plan.item).is_some());
    });
}

// -- Remove ---------------------------------------------------------------------

impl Gui {
    fn confirmation_open(&self, cx: &mut TestAppContext) -> bool {
        self.window
            .read_with(cx, |ws, _| ws.remove_confirmation_open())
            .expect("the window is open")
    }

    fn open_overlay(&mut self, cx: &mut TestAppContext, request: OverlayRequest) {
        self.state.update(cx, |s, cx| {
            s.overlay = Some(request);
            cx.notify();
        });
        self.settle(cx);
    }

    /// Clicks row `ix` of a context menu opened at `at`, `dividers` down.
    fn click_menu_at(&mut self, cx: &mut TestAppContext, at: (f32, f32), ix: u8, dividers: u8) {
        let y = at.1
            + MENU_PADDING
            + MENU_ROW_HEIGHT * f32::from(ix)
            + MENU_ROW_HEIGHT / 2.
            + (2. * MENU_DIVIDER_MARGIN + 1.) * f32::from(dividers);
        self.click(cx, at.0 + 40., y);
    }

    fn selection(&self, cx: &mut TestAppContext) -> Option<NodeKey> {
        self.state.read_with(cx, |s, _| s.model.selection())
    }

    /// The worktree's tabs, in order.
    fn tabs(&self, cx: &mut TestAppContext) -> Vec<SessionId> {
        self.state.read_with(cx, |s, _| {
            let worktree = s
                .model
                .session(self.session)
                .and_then(|r| r.worktree)
                .expect("a worktree session");
            s.model.tabs(worktree).map(|t| t.id).collect()
        })
    }

    fn remove(&mut self, cx: &mut TestAppContext, id: SessionId) {
        self.state.update(cx, |s, cx| s.remove_session(id, cx));
        self.settle(cx);
    }
}

#[gpui::test]
fn remove_is_the_last_row_and_opens_the_confirmation(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.sent(cx);
    gui.open_menu(cx);
    let probe = gui.probe(cx);
    let last = probe.rows.last().expect("the menu has rows");
    assert_eq!(last.label, "Remove\u{2026}");
    assert!(last.enabled && last.destructive && last.explained);
    // Edit label, Edit plugins | Park, Fork | Stop, Stop tree, Remove.
    gui.click_row(cx, 6, 2);
    assert!(!gui.menu_open(cx));
    assert!(gui.confirmation_open(cx), "Remove asks first");
    assert_eq!(
        gui.sent(cx),
        [] as [Action; 0],
        "nothing is sent before confirming"
    );
    gui.keys(cx, "escape");
    assert!(!gui.overlay_open(cx), "Escape cancels");
    assert_eq!(gui.sent(cx), [] as [Action; 0]);
}

#[gpui::test]
fn the_tab_menu_and_the_row_menu_offer_remove(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let session = gui.session;
    let at = (300., 200.);
    // Rename, Move left, Move right | Close tab, Remove.
    gui.open_overlay(
        cx,
        OverlayRequest::TabMenu {
            session,
            at: point(px(at.0), px(at.1)),
        },
    );
    gui.click_menu_at(cx, at, 4, 1);
    assert!(
        gui.confirmation_open(cx),
        "the tab menu's Remove asks first"
    );
    gui.keys(cx, "escape");

    // Move up, Move down | Pin, Remove.
    gui.open_overlay(
        cx,
        OverlayRequest::RowMenu {
            key: NodeKey::Session(session),
            at: point(px(at.0), px(at.1)),
        },
    );
    gui.click_menu_at(cx, at, 3, 1);
    assert!(
        gui.confirmation_open(cx),
        "the row menu's Remove asks first"
    );
    assert_eq!(
        gui.sent(cx)
            .iter()
            .filter(|a| matches!(a, Action::RemoveSession { .. }))
            .count(),
        0
    );
    let available = gui.state.read_with(cx, |s, _| {
        (
            s.row_menu_available(NodeKey::Session(session)),
            s.row_menu_available(NodeKey::Unassigned),
        )
    });
    assert_eq!(available, (true, false), "every session row has the menu");
}

#[gpui::test]
fn removing_sends_one_action_for_the_session(cx: &mut TestAppContext) {
    // The action always stops the whole tree (see `Action::RemoveSession`),
    // with or without delegates the GUI can see.
    let mut gui = Gui::boot(cx);
    let parent = gui.session;
    gui.sent(cx);
    gui.remove(cx, parent);
    assert_eq!(gui.sent(cx), [Action::RemoveSession { session: parent }]);
    let lone = gui.select(cx, |m, id| {
        m.session(id).is_some_and(|s| s.parent.is_none()) && m.children(id).next().is_none()
    });
    gui.sent(cx);
    gui.remove(cx, lone);
    assert_eq!(gui.sent(cx), [Action::RemoveSession { session: lone }]);
}

#[gpui::test]
fn removing_the_active_tab_selects_its_neighbour(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let tabs = gui.tabs(cx);
    let at = tabs
        .iter()
        .position(|t| *t == gui.session)
        .expect("the session is a tab");
    let expected = tabs
        .get(at + 1)
        .or_else(|| at.checked_sub(1).and_then(|p| tabs.get(p)))
        .copied()
        .expect("the demo worktree has another tab");
    gui.remove(cx, gui.session);
    assert_eq!(gui.selection(cx), Some(NodeKey::Session(expected)));
}

#[gpui::test]
fn removing_the_parent_of_the_selection_moves_it_off_the_tree(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let parent = gui.session;
    let child = gui.select(cx, |m, id| {
        m.session(id).is_some_and(|s| s.parent == Some(parent))
    });
    gui.remove(cx, parent);
    let now = gui.selection(cx);
    assert_ne!(
        now,
        Some(NodeKey::Session(child)),
        "not left inside the removed tree"
    );
    assert_ne!(now, Some(NodeKey::Session(parent)));
}

#[gpui::test]
fn removing_an_inactive_tab_keeps_the_selection(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let other = gui
        .tabs(cx)
        .into_iter()
        .find(|t| *t != gui.session)
        .expect("the demo worktree has another tab");
    gui.remove(cx, other);
    assert_eq!(gui.selection(cx), Some(NodeKey::Session(gui.session)));
}

#[gpui::test]
fn removing_a_delegate_selects_its_parent(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    let parent = gui.session;
    let child = gui.select(cx, |m, id| {
        m.session(id).is_some_and(|s| s.parent == Some(parent))
    });
    gui.remove(cx, child);
    assert_eq!(gui.selection(cx), Some(NodeKey::Session(parent)));
}

// -- Authentication in the info drawer ------------------------------------------

impl Gui {
    fn auth_fixture(&mut self, cx: &mut TestAppContext) {
        self.session = self.select(cx, |model, id| {
            model
                .session(id)
                .is_some_and(|row| row.harness.kind == fleet_core::model::HarnessKind::Claude)
        });
        self.set_state(cx, SessionState::Idle);
        self.give_history(cx);
        let id = self.session;
        self.state.update(cx, |state, cx| {
            let mut row = state.model.session(id).unwrap().clone();
            row.endpoint = Some(crate::bridge::cpa_claude_id());
            row.background.clear();
            row.awaits_plan = false;
            state.model.upsert_session(row);
            state.model.flush();
            cx.notify();
        });
        self.mailbox.push(Update::Endpoints {
            result: Ok(crate::bridge::DemoEndpoints::default().list()),
            details: true,
        });
        self.settle(cx);
    }

    fn click_control(&mut self, cx: &mut TestAppContext, selector: &'static str) {
        let bounds = VisualTestContext::from_window(self.window.into(), cx)
            .debug_bounds(selector)
            .unwrap_or_else(|| panic!("{selector} was not rendered"));
        let center = bounds.center();
        self.click(cx, f32::from(center.x), f32::from(center.y));
    }
}

#[gpui::test]
fn the_keyboard_stays_on_the_page_when_a_list_comes_and_goes(cx: &mut TestAppContext) {
    let mut gui = panel_page(cx);
    // The sidebar would take "j" as a step to the next session.
    gui.keys(cx, "ctrl-tab j");
    assert!(gui.composer_focused(cx), "the list came");
    gui.keys(cx, "ctrl-tab ctrl-tab down");
    gui.state.update(cx, |state, _| state.panel.last = None);
    // Without a new frame the old button would take the key.
    gui.settle(cx);
    gui.keys(cx, "j");
    assert!(gui.composer_focused(cx), "the button went");
    // A session that never had a panel: no strip, so the key opens nothing.
    gui.select(cx, |model, id| model.children(id).next().is_none());
    gui.keys(cx, "ctrl-tab");
    assert!(!gui.state.read_with(cx, |state, _| state.panel.open));
}

/// A session page with a list of one button. The composer has the keyboard.
fn panel_page(cx: &mut TestAppContext) -> Gui {
    use fleet_protocol::response::{ExtensionOutcome as Outcome, PanelElement, PanelNode};
    let mut gui = Gui::boot(cx);
    let session = gui.session;
    let mut daemon = demo_daemon_summary();
    daemon.connection += 1;
    daemon.panel = true;
    gui.mailbox.push(Update::Conn(ConnState::Connected(daemon)));
    gui.settle(cx);
    let node = PanelNode {
        id: 1,
        parent: None,
        key: None,
        element: PanelElement::Button {
            label: "Done".into(),
            handle: 8,
        },
    };
    let outcome = Outcome::Panel {
        tabs: vec![],
        tab: "a".into(),
        nodes: vec![node],
        version: "v1".into(),
    };
    gui.mailbox.push(Update::Panel {
        session,
        tab: None,
        after: gui.state.read_with(cx, |state, _| state.panel.after),
        outcome,
    });
    gui.focus_composer(cx);
    gui
}

#[cfg(all(feature = "headless", debug_assertions))]
#[gpui::test]
fn panel_press_sends_once_until_the_next_read(cx: &mut TestAppContext) {
    use crate::bridge::Command;
    use fleet_protocol::{request::ExtensionAction, response::ExtensionOutcome as Outcome};
    let mut gui = panel_page(cx);
    gui.keys(cx, "ctrl-tab");
    gui.state.update(cx, |state, _| state.commands.clear());
    // A held key: one press, when it is released.
    gui.keys(cx, "down enter enter enter");
    assert!(!gui.state.read_with(cx, |state, _| state.panel.busy()));
    let keystroke = gpui::Keystroke::parse("enter").unwrap();
    VisualTestContext::from_window(gui.window.into(), cx)
        .simulate_event(gpui::KeyUpEvent { keystroke });
    assert!(gui.state.read_with(cx, |state, _| state.panel.busy()));
    gui.settle(cx);
    gui.click_control(cx, "panel-button-8");
    let id = gui.state.read_with(cx, |state, _| {
        let [Command::PressPanel(_, id, press)] = state.commands.as_slice() else {
            panic!("expected one press")
        };
        assert_eq!(press.session, Some(gui.session));
        assert!(
            matches!(&press.action, ExtensionAction::Press { handle: 8, version, tab, .. }
            if version == "v1" && tab == "a")
        );
        *id
    });
    gui.mailbox.push(Update::Pressed(id, Outcome::Pressed));
    gui.settle(cx);
    gui.click_control(cx, "panel-button-8");
    gui.state.read_with(cx, |state, _| {
        assert!(matches!(state.commands.as_slice(),
            [Command::PressPanel(..), Command::ReadPanel(_, _, Some(read))] if *read != id));
    });
}

#[gpui::test]
fn session_auth_switch_waits_for_the_daemon_and_keeps_errors_in_its_session(
    cx: &mut TestAppContext,
) {
    let mut gui = Gui::boot(cx);
    gui.auth_fixture(cx);
    gui.click_control(cx, "details");
    gui.click_control(cx, "session-auth-native");
    let id = gui.session;
    assert!(
        VisualTestContext::from_window(gui.window.into(), cx)
            .debug_bounds("interrupt")
            .is_none(),
        "switching an idle conversation does not offer a mid-turn Interrupt"
    );
    gui.state.read_with(cx, |state, _| {
        assert_eq!(state.session_endpoint_pending, Some(id));
        assert_eq!(state.model.session(id).unwrap().endpoint, Some(crate::bridge::cpa_claude_id()), "switching is not optimistic");
        #[cfg(feature = "headless")]
        assert!(matches!(state.commands.last(), Some(crate::bridge::Command::UpdateSessionEndpoint { session, endpoint: None }) if *session == id));
    });
    gui.mailbox.push(Update::SessionEndpointSettled {
        session: id,
        result: Err("The turn started before the route could change.".to_owned()),
    });
    gui.settle(cx);
    gui.state.read_with(cx, |state, _| {
        assert_eq!(state.session_endpoint_pending, None);
        assert!(
            state
                .session_error(id)
                .is_some_and(|why| why.contains("turn started"))
        );
        assert!(state.session_error(SessionId::new()).is_none());
        assert_eq!(
            state.model.session(id).unwrap().endpoint,
            Some(crate::bridge::cpa_claude_id())
        );
    });
    gui.click_control(cx, "session-auth-native");
    assert_eq!(
        gui.state
            .read_with(cx, |state, _| state.session_endpoint_pending),
        Some(id),
        "a refusal leaves the action retryable"
    );
    gui.mailbox.push(Update::SessionEndpointSettled {
        session: id,
        result: Ok(()),
    });
    gui.settle(cx);
    assert_eq!(
        gui.state
            .read_with(cx, |state, _| state.session_endpoint_pending),
        None
    );
}

#[gpui::test]
fn session_auth_cannot_switch_midturn_with_background_work_or_on_old_daemons(
    cx: &mut TestAppContext,
) {
    let mut gui = Gui::boot(cx);
    gui.auth_fixture(cx);
    let id = gui.session;
    gui.click_control(cx, "details");
    gui.set_state(
        cx,
        SessionState::Running {
            turn: fleet_core::TurnId::new(),
        },
    );
    gui.click_control(cx, "session-auth-native");
    assert_eq!(
        gui.state
            .read_with(cx, |state, _| state.session_endpoint_pending),
        None
    );
    gui.set_state(cx, SessionState::Idle);
    gui.state.update(cx, |state, cx| {
        let mut row = state.model.session(id).unwrap().clone();
        row.background
            .push(fleet_core::background::BackgroundTask::new(
                "job",
                fleet_core::background::BackgroundKind::Shell,
                "waiting",
            ));
        state.model.upsert_session(row);
        state.model.flush();
        cx.notify();
    });
    gui.settle(cx);
    gui.click_control(cx, "session-auth-native");
    gui.state.read_with(cx, |state, _| {
        assert_eq!(state.session_endpoint_pending, None);
        assert!(
            state
                .session_auth_disabled_reason(id)
                .unwrap()
                .contains("background work")
        );
    });
    gui.auth_fixture(cx);
    gui.mailbox.push(Update::Conn(ConnState::Connected(
        crate::bridge::DaemonSummary {
            session_endpoint: false,
            canopy_telemetry: false,
            canopy_ingest: false,
            canopy_web: false,
            ..demo_daemon_summary()
        },
    )));
    gui.settle(cx);
    gui.click_control(cx, "session-auth-native");
    gui.state.read_with(cx, |state, _| {
        assert_eq!(state.session_endpoint_pending, None);
        assert!(
            state
                .session_auth_disabled_reason(gui.session)
                .unwrap()
                .contains("Restart fleetd")
        );
    });
}

#[gpui::test]
fn session_auth_filters_generic_and_wrong_api_profiles_and_requires_a_resume_reference(
    cx: &mut TestAppContext,
) {
    let mut gui = Gui::boot(cx);
    gui.auth_fixture(cx);
    gui.state.update(cx, |state, cx| {
        let id = gui.session;
        let mut row = state.model.session(id).unwrap().clone();
        let infos = crate::bridge::DemoEndpoints::default().list();
        let choices: Vec<_> = infos
            .iter()
            .filter(|info| crate::state::session_auth::proxy_compatible(&row, info))
            .map(|info| info.profile.id)
            .collect();
        assert_eq!(choices, vec![crate::bridge::cpa_claude_id()]);
        row.endpoint = None;
        row.has_native = false;
        state.model.upsert_session(row);
        state.model.flush();
        state.switch_session_auth(id, Some(crate::bridge::cpa_claude_id()), cx);
        assert_eq!(state.session_endpoint_pending, None);
        assert!(
            state
                .session_auth_disabled_reason(id)
                .unwrap()
                .contains("resume reference")
        );
        let mut row = state.model.session(id).unwrap().clone();
        row.has_native = true;
        row.state = SessionState::Stopped;
        state.model.upsert_session(row);
        state.model.flush();
        state.switch_session_auth(id, Some(crate::bridge::cpa_codex_id()), cx);
        assert_eq!(
            state.session_endpoint_pending, None,
            "another harness's API cannot be selected"
        );
        state.switch_session_auth(id, Some(crate::bridge::cpa_claude_id()), cx);
        assert_eq!(
            state.session_endpoint_pending,
            Some(id),
            "a stopped conversation can select its next auth"
        );
    });
}

#[gpui::test]
fn a_failed_session_offers_resume_beside_its_reason(cx: &mut TestAppContext) {
    let mut gui = Gui::boot(cx);
    gui.give_history(cx);
    let reason = "boom".into();
    gui.set_state(cx, SessionState::Failed { reason });
    gui.sent(cx);
    let button = |gui: &Gui, cx: &mut TestAppContext| {
        VisualTestContext::from_window(gui.window.into(), cx).debug_bounds("resume-failed")
    };
    let center = button(&gui, cx).expect("the button is painted").center();
    gui.click(cx, f32::from(center.x), f32::from(center.y));
    assert_eq!(gui.sent(cx), [Action::Resume(gui.session)]);
    gui.state.update(cx, |s, cx| {
        let mut row = s.model.session(gui.session).unwrap().clone();
        row.has_native = false;
        s.model.upsert_session(row);
        s.model.flush();
        cx.notify();
    });
    gui.settle(cx);
    assert_eq!(button(&gui, cx), None, "nothing to resume");
    gui.open_menu(cx);
    let resume = gui.probe(cx).rows[2].clone();
    assert_eq!((resume.label, resume.enabled), ("Resume", false));
}
