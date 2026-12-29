//! The session page header, headlessly: the header block (title row and the
//! Subagents box) closed off by its hairline, the `…` actions menu, and the
//! rich tooltips of Park, Fork, Stop and Stop tree, in dark and light.
//!
//! The menu is opened by a real click on the `…` button, walked with the real
//! key bindings and hovered with dispatched pointer events; the run fails when
//! the rows, their order, their ink or their availability are not the header
//! buttons' rules, or a row does not send what its button sent.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use fleet_core::SessionId;
use fleet_core::model::SessionState;
use fleet_protocol::StopScope;
use gpui::{Bounds, InputEvent as _, Modifiers, MouseMoveEvent, Pixels, point, px, size};

use super::{HeadlessApp, expect};
use crate::bridge::{Action, DemoWorld};
use crate::model::{ExpandDefaults, Model, NodeKey};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::{MENU_DIVIDER_MARGIN, MENU_PADDING, MENU_ROW_HEIGHT};
use crate::views::Workspace;
use crate::views::session_menu::{MenuProbe, MenuProbeRow};

/// Width the workspace gives the session menu (`SESSION_MENU_WIDTH`).
const MENU_WIDTH: f32 = 200.0;
/// Gap between the `…` button and its menu.
const MENU_GAP: f32 = 4.0;
/// Longer than GPUI's tooltip delay (500 ms).
const TOOLTIP_WAIT: Duration = Duration::from_millis(700);

impl HeadlessApp {
    /// The `…` button's window bounds as last painted.
    fn session_menu_anchor(&mut self) -> Bounds<Pixels> {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| {
                ws.session_view(cx).read(cx).menu_anchor()
            })
            .unwrap_or_default()
    }

    /// The session menu as drawn, if it is open.
    fn session_menu(&mut self) -> Option<MenuProbe> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::session_menu_probe)
            .ok()
            .flatten()
    }

    /// Opens or closes the open session's Subagents box.
    fn set_subagents_open(&mut self, open: bool) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.session_view(cx)
                    .update(cx, |v, cx| v.set_subagents_open(open, cx));
            })
            .ok();
        self.settle();
    }

    /// Clicks the `…` button where it was painted.
    fn click_session_menu(&mut self) -> Result<()> {
        let anchor = self.session_menu_anchor();
        expect(
            anchor.size.width > px(0.),
            "the session header paints its … button",
        )?;
        let center = anchor.center();
        self.click_at(f32::from(center.x), f32::from(center.y));
        Ok(())
    }

    /// The centre of row `ix` of the open session menu, with `dividers`
    /// hairlines above it.
    fn session_menu_row(&mut self, ix: u8, dividers: u8) -> (f32, f32) {
        let anchor = self.session_menu_anchor();
        let left = (f32::from(anchor.right()) - MENU_WIDTH).max(8.);
        let top = f32::from(anchor.bottom()) + MENU_GAP + MENU_PADDING;
        let y = top
            + MENU_ROW_HEIGHT * f32::from(ix)
            + MENU_ROW_HEIGHT / 2.
            + (2. * MENU_DIVIDER_MARGIN + 0.5) * f32::from(dividers);
        (left + MENU_WIDTH / 2., y)
    }

    /// Rests the pointer at (`x`, `y`) until a tooltip there shows.
    fn hover_at(&mut self, x: f32, y: f32) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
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
            .ok();
        self.settle();
        self.advance(TOOLTIP_WAIT);
    }

    fn drain_sent(&mut self) -> Vec<Action> {
        self.with_state(|s, _| std::mem::take(&mut s.sent))
    }
}

fn row(label: &'static str, enabled: bool, destructive: bool, explained: bool) -> MenuProbeRow {
    MenuProbeRow {
        label,
        enabled,
        destructive,
        explained,
    }
}

/// Checks the open menu's rows against `want`.
fn check_rows(app: &mut HeadlessApp, want: &[MenuProbeRow], what: &str) -> Result<()> {
    let menu = app
        .session_menu()
        .ok_or_else(|| anyhow!("{what}: the session menu is not open"))?;
    expect(menu.rows == want, &format!("{what}: rows {:?}", menu.rows))
}

/// Opens the menu, walks `downs` rows with the keyboard, presses Enter and
/// checks the one action sent.
fn choose_with_keys(app: &mut HeadlessApp, downs: usize, want: &Action) -> Result<()> {
    app.click_session_menu()?;
    app.drain_sent();
    for _ in 0..downs {
        app.press("down")?;
    }
    app.press("enter")?;
    expect(!app.has_overlay(), "Enter closes the menu")?;
    let sent = app.drain_sent();
    if let Action::Stop { session, .. } = *want {
        app.push(&mut vec![crate::bridge::Update::StopSettled(session, None)]);
        app.settle();
    }
    expect(
        sent.as_slice() == std::slice::from_ref(want),
        &format!("Enter sent {sent:?}, wanted {want:?}"),
    )
}

/// Writes `name-{theme}.png` for the current theme and records it.
fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    let theme = if app.is_light() { "light" } else { "dark" };
    let path = dir.join(format!("{name}-{theme}.png"));
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// The header shots: `header-subagents-{open,closed}-`, `header-plain-`,
/// `header-menu-`, `header-menu-keyboard-`,
/// `header-tip-{park,fork-disabled,stop,stop-tree}-` in dark and light, and
/// `header-tip-fork-`, `header-menu-stopped-` and `header-tip-stop-disabled-`
/// in dark. Checks the menu's rows and the actions they send on the way.
/// Returns the files written.
///
/// # Errors
///
/// When a shot cannot be written or a check fails.
pub fn render_header_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::showcase(), None)?;

    // The menu, by a real click: every row in order, the stops in red.
    app.click_session_menu()?;
    // Fork is off until a turn has finished (the demo's rows have none).
    let full = [
        row("Edit label", true, false, false),
        row("Edit plugins", true, false, false),
        row("Park", true, false, true),
        row("Fork", false, false, true),
        row("Stop", true, true, true),
        row("Stop tree", true, true, true),
        row("Remove\u{2026}", true, true, true),
    ];
    check_rows(&mut app, &full, "idle session with delegates")?;
    expect(
        app.session_menu().and_then(|m| m.highlight).is_none(),
        "a clicked menu starts with no keyboard row",
    )?;
    app.press("escape")?;
    expect(!app.has_overlay(), "Escape closes the menu")?;

    // Each row sends what its header button sent, chosen with the keyboard.
    choose_with_keys(&mut app, 3, &Action::Park(id))?;
    choose_with_keys(
        &mut app,
        4,
        &Action::Stop {
            session: id,
            scope: StopScope::Session,
        },
    )?;
    choose_with_keys(
        &mut app,
        5,
        &Action::Stop {
            session: id,
            scope: StopScope::Tree,
        },
    )?;
    // Edit label puts the title in its field; Edit plugins opens the panel.
    app.click_session_menu()?;
    app.press("down")?;
    app.press("enter")?;
    expect(
        app.with_state(|s, _| s.renaming) == Some(id),
        "Edit label renames in place",
    )?;
    let window = app.window;
    let typing = window
        .update(&mut app.cx, |ws, window, cx| {
            ws.session_view(cx).read(cx).rename_focused(window, cx)
        })
        .unwrap_or(false);
    expect(typing, "the rename field has the keyboard")?;
    app.with_state(|s, cx| {
        s.renaming = None;
        cx.notify();
    });
    app.click_session_menu()?;
    app.press("down down enter")?;
    expect(app.has_overlay(), "Edit plugins opens the plugins panel")?;
    expect(
        app.session_menu().is_none(),
        "the plugins panel replaces the menu",
    )?;
    app.dismiss_overlay();
    app.drain_sent();

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        // The header block, with the Subagents box open and closed above the
        // hairline.
        app.set_subagents_open(true);
        shot(&mut app, dir, "header-subagents-open", &mut written)?;
        app.set_subagents_open(false);
        shot(&mut app, dir, "header-subagents-closed", &mut written)?;

        app.click_session_menu()?;
        shot(&mut app, dir, "header-menu", &mut written)?;
        for (name, ix, dividers) in [
            ("header-tip-park", 2, 1),
            ("header-tip-fork-disabled", 3, 1),
            ("header-tip-stop", 4, 2),
            ("header-tip-stop-tree", 5, 2),
        ] {
            let (x, y) = app.session_menu_row(ix, dividers);
            app.hover_at(x, y);
            let want = full.get(usize::from(ix)).map(|r| r.label);
            expect(
                app.session_menu().and_then(|m| m.explaining) == want,
                &format!("pointing at {want:?} explains it"),
            )?;
            shot(&mut app, dir, name, &mut written)?;
        }
        // Park the pointer off the menu, then walk it with the keyboard.
        app.hover_at(4., 4.);
        app.press("down down down")?;
        let menu = app.session_menu();
        expect(
            menu.as_ref().and_then(|m| m.highlight) == Some(2)
                && menu.and_then(|m| m.explaining) == Some("Park"),
            "Down walks the rows and explains the one it is on",
        )?;
        shot(&mut app, dir, "header-menu-keyboard", &mut written)?;
        app.press("escape")?;
    }
    if app.is_light() {
        app.toggle_theme();
    }

    fork_shots(&mut app, id, dir, &mut written)?;
    stopped_shots(&mut app, id, dir, &mut written)?;
    let reason = "harness exited unexpectedly".into();
    app.set_session_state(id, SessionState::Failed { reason });
    for _ in 0..2 {
        shot(&mut app, dir, "session-failed", &mut written)?;
        app.toggle_theme();
    }
    plain_shots(&mut app, dir, &mut written)?;
    narrow_shots(dir, &mut written)?;
    Ok(written)
}

/// Fork once the session has finished a turn: available, explained beside
/// the menu, and chosen by a real click it sends `Fork` for the session.
fn fork_shots(
    app: &mut HeadlessApp,
    id: SessionId,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    app.with_state(|s, cx| {
        if let Some(mut row) = s.model.session(id).cloned() {
            row.has_history = true;
            row.has_native = true;
            s.model.upsert_session(row);
            s.model.flush();
        }
        cx.notify();
    });
    app.settle();
    app.click_session_menu()?;
    let menu = app
        .session_menu()
        .ok_or_else(|| anyhow!("the session menu is not open"))?;
    expect(
        menu.rows.get(3) == Some(&row("Fork", true, false, true)),
        &format!("Fork is available after a turn: {:?}", menu.rows),
    )?;
    let (x, y) = app.session_menu_row(3, 1);
    app.hover_at(x, y);
    expect(
        app.session_menu().and_then(|m| m.explaining) == Some("Fork"),
        "pointing at Fork explains it",
    )?;
    shot(app, dir, "header-tip-fork", written)?;
    app.drain_sent();
    app.click_at(x, y);
    expect(!app.has_overlay(), "choosing Fork closes the menu")?;
    let sent = app.drain_sent();
    expect(sent == [Action::Fork(id)], &format!("Fork sent {sent:?}"))
}

/// A window too narrow for the explanation beside the menu (the sidebar at
/// its 220px minimum, 300px of page): the card goes under the menu instead
/// of off the window's edge.
fn narrow_shots(dir: &Path, written: &mut Vec<PathBuf>) -> Result<()> {
    let model = Model::from_snapshot(DemoWorld::new(80).snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(size(px(NARROW.0), px(NARROW.1)), ThemeMode::Dark, model)?;
    let window = app.window;
    window
        .update(&mut app.cx, |ws, window, cx| {
            ws.set_sidebar_width(220., window, cx);
        })
        .ok();
    app.settle();
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::showcase(), None)?;
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        app.click_session_menu()?;
        for (name, ix, dividers) in [
            ("header-narrow-tip-park", 2, 1),
            ("header-narrow-tip-stop-tree", 5, 2),
        ] {
            let (x, y) = app.session_menu_row(ix, dividers);
            app.hover_at(x, y);
            expect(
                app.session_menu().and_then(|m| m.explaining).is_some(),
                "a narrow window still explains the row",
            )?;
            shot(&mut app, dir, name, written)?;
        }
        app.press("escape")?;
    }
    Ok(())
}

/// The narrow window (logical pixels).
const NARROW: (f32, f32) = (520.0, 760.0);

/// A stopped session: Resume in Park's place, Stop disabled with its tooltip
/// still showing, Stop tree kept.
fn stopped_shots(
    app: &mut HeadlessApp,
    id: SessionId,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    app.set_session_state(id, SessionState::Stopped);
    app.click_session_menu()?;
    check_rows(
        app,
        &[
            row("Edit label", true, false, false),
            row("Edit plugins", true, false, false),
            row("Resume", true, false, true),
            row("Fork", true, false, true),
            row("Stop", false, true, true),
            row("Stop tree", true, true, true),
            row("Remove\u{2026}", true, true, true),
        ],
        "stopped session",
    )?;
    // The keyboard skips the disabled Stop.
    app.press("down down down down down")?;
    expect(
        app.session_menu().and_then(|m| m.highlight) == Some(5),
        "Down skips a disabled row",
    )?;
    app.press("escape")?;
    app.click_session_menu()?;
    shot(app, dir, "header-menu-stopped", written)?;
    let (x, y) = app.session_menu_row(4, 2);
    app.hover_at(x, y);
    expect(
        app.session_menu().and_then(|m| m.explaining) == Some("Stop"),
        "a disabled row still explains itself",
    )?;
    shot(app, dir, "header-tip-stop-disabled", written)?;
    app.drain_sent();
    // A click on a disabled row does nothing and keeps the menu.
    app.click_at(x, y);
    expect(
        app.drain_sent().is_empty() && app.has_overlay(),
        "a disabled row ignores clicks",
    )?;
    app.press("escape")?;

    // Parked: Park off, Stop on.
    app.set_session_state(id, SessionState::Parked);
    app.click_session_menu()?;
    check_rows(
        app,
        &[
            row("Edit label", true, false, false),
            row("Edit plugins", true, false, false),
            row("Park", false, false, true),
            row("Fork", true, false, true),
            row("Stop", true, true, true),
            row("Stop tree", true, true, true),
            row("Remove\u{2026}", true, true, true),
        ],
        "parked session",
    )?;
    app.press("escape")?;
    Ok(())
}

/// A session without delegates: no Subagents box and no Stop tree, the
/// hairline straight under the title row.
fn plain_shots(app: &mut HeadlessApp, dir: &Path, written: &mut Vec<PathBuf>) -> Result<()> {
    let found = app.select_first(|m, key| {
        matches!(key, NodeKey::Session(id)
            if m.session(id).is_some_and(|s| s.parent.is_none() && s.state.is_live())
                && m.children(id).next().is_none())
    });
    expect(found, "demo fleet has a live session without delegates")?;
    app.open_transcript(sample::showcase(), None)?;
    shot(app, dir, "header-plain", written)?;
    app.click_session_menu()?;
    let menu = app
        .session_menu()
        .ok_or_else(|| anyhow!("the session menu is not open"))?;
    expect(
        menu.rows.len() == 6 && !menu.rows.iter().any(|r| r.label == "Stop tree"),
        "no Stop tree without delegates",
    )?;
    app.press("escape")?;
    Ok(())
}
