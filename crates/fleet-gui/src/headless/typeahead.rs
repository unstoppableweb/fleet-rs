//! Headless screenshots and checks of the composer's `/` typeahead.
//!
//! Every shot goes through the real path: the set arrives as the bridge would
//! deliver a daemon's (`TranscriptUpdate::Commands`), the text is typed into
//! the real composer input, and keys are dispatched through GPUI's key
//! bindings, so the key context, the actions and the edit are exercised, not
//! just painted.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_core::SessionId;
use fleet_core::commands::{CommandSyntax, SessionCommands};
use fleet_core::model::SessionState;
use gpui::{
    Bounds, InputEvent as _, Keystroke, Modifiers, MouseButton, MouseDownEvent, MouseMoveEvent,
    MouseUpEvent, Pixels, point, px,
};

use super::HeadlessApp;
use crate::bridge::Update;
use crate::theme::ThemeMode;
use crate::transcript::{TranscriptUpdate, sample};

/// First picker row measured during headless layout, including release builds.
#[derive(Default)]
pub(crate) struct TypeaheadRowBounds(pub Option<Bounds<Pixels>>);

impl gpui::Global for TypeaheadRowBounds {}

impl HeadlessApp {
    fn click_first_typeahead_row(&mut self) -> Result<()> {
        let bounds = self
            .cx
            .update(|cx| cx.try_global::<TypeaheadRowBounds>().and_then(|row| row.0))
            .filter(|bounds| bounds.size.width > px(0.) && bounds.size.height > px(0.))
            .filter(|_| self.typeahead_open())
            .ok_or_else(|| anyhow!("typeahead check failed: first picker row was not laid out"))?;
        let at = bounds.center();
        self.click_at(f32::from(at.x), f32::from(at.y));
        Ok(())
    }

    /// Delivers `set` to the open session, as the bridge delivers a daemon's
    /// answer or a `session_commands` event.
    pub fn deliver_commands(&mut self, set: SessionCommands) {
        let serial = self.open_serial();
        let session = set.session;
        self.push(&mut vec![Update::Transcript {
            session,
            serial,
            update: TranscriptUpdate::Commands(Box::new(set)),
        }]);
        self.settle();
    }

    /// Presses `keys` (GPUI keystroke syntax: `down`, `enter`, `shift-enter`)
    /// in the focused window, through the bindings.
    ///
    /// # Errors
    ///
    /// Fails when a keystroke does not parse.
    pub fn press(&mut self, keys: &'static str) -> Result<()> {
        let window = self.window;
        for key in keys.split_whitespace() {
            let keystroke = Keystroke::parse(key).map_err(|e| anyhow!("keystroke `{key}`: {e}"))?;
            // Not `WindowHandle::update`: that leases the root view, which the
            // handlers (through its children) may need to update.
            self.cx
                .update_window(window.into(), |_, window, cx| {
                    window.dispatch_keystroke(keystroke, cx)
                })
                .ok();
            self.settle();
        }
        Ok(())
    }

    /// Moves the pointer to the window position (`x`, `y`) in logical pixels
    /// and clicks the left button there, as the platform would deliver it.
    pub fn click_at(&mut self, x: f32, y: f32) {
        let position = point(px(x), px(y));
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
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
            .ok();
        self.settle();
    }

    /// Whether the composer's input has the keyboard focus.
    pub fn composer_focused(&mut self) -> bool {
        use gpui::Focusable as _;
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.composer_input(cx).focus_handle(cx).is_focused(window)
            })
            .unwrap_or(false)
    }

    /// Whether the composer's input refuses typing (a session that cannot
    /// take a message, or a message in flight).
    pub fn composer_disabled(&mut self) -> bool {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.composer_input(cx).read(cx).is_disabled()
            })
            .unwrap_or(false)
    }

    /// The composer's text.
    pub fn composer_text(&mut self) -> String {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.composer_input(cx).read(cx).text().to_owned()
            })
            .unwrap_or_default()
    }
}

fn require(ok: bool, what: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        bail!("typeahead check failed: {what}")
    }
}

/// The typeahead screenshots, in dark and light: the open list, a filtered
/// one, the highlight moved, a capped search with `Show all`, nothing
/// matching, a harness that has not reported yet, and Codex (typing `/` and
/// `$`, both listing `$name`). Also checks the keyboard path end to end.
/// Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also fails when a
/// key does not do what the menu promises.
pub fn render_typeahead_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::showcase(), None)?;
    keyboard_checks(&mut app, id)?;

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        // Revisions only go up (the slot drops an older set), so each pass
        // starts above the last one's.
        let base = if theme == "dark" { 10 } else { 20 };
        let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
            let path = dir.join(format!("typeahead-{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
            Ok(())
        };

        // Claude: `/` browses everything.
        let mut claude = sample::commands(id, CommandSyntax::Slash, true);
        claude.rev = base;
        app.deliver_commands(claude);
        app.type_in_composer("/");
        shoot(&mut app, "open")?;
        app.type_in_composer("Please run /rev");
        shoot(&mut app, "filtered")?;
        app.press("down down")?;
        shoot(&mut app, "navigated")?;
        app.type_in_composer("/rev");
        shoot(&mut app, "show-all")?;
        // Up from the first row wraps onto `Show all`.
        app.press("up")?;
        shoot(&mut app, "show-all-highlighted")?;
        app.type_in_composer("/zzzz");
        shoot(&mut app, "empty")?;

        // A harness that has not reported yet.
        let mut waiting = sample::commands(id, CommandSyntax::Slash, false);
        waiting.rev = base + 1;
        app.deliver_commands(waiting);
        app.type_in_composer("/");
        shoot(&mut app, "discovering")?;

        // Codex: both triggers list `$name`.
        let mut codex = sample::commands(id, CommandSyntax::Dollar, true);
        codex.rev = base + 2;
        app.deliver_commands(codex);
        app.type_in_composer("$");
        shoot(&mut app, "codex-dollar")?;
        app.type_in_composer("/rev");
        shoot(&mut app, "codex-slash")?;

        // Leave the composer as found for the next pass.
        app.type_in_composer("");
    }
    Ok(written)
}

/// Drives the keyboard path through the real bindings and checks the text.
fn keyboard_checks(app: &mut HeadlessApp, id: SessionId) -> Result<()> {
    let mut claude = sample::commands(id, CommandSyntax::Slash, true);
    claude.rev = 1;
    app.deliver_commands(claude);

    // Enter accepts the first row; the caret ends after the inserted space.
    app.type_in_composer("/");
    app.press("enter")?;
    let first = app.composer_text();
    require(
        first.starts_with("/batch ") && first.trim_end() == "/batch",
        &format!("Enter on `/` inserts the first row, got {first:?}"),
    )?;

    // Tab accepts like Enter; the arrows move first; text around the trigger
    // is kept.
    app.type_in_composer("see /rev and more");
    app.press("home")?;
    app.press("right right right right right right right right")?;
    let before = app.composer_text();
    app.press("down tab")?;
    let after = app.composer_text();
    require(
        after != before && after.contains(" and more"),
        &format!("Tab inserted somewhere sensible: {after:?}"),
    )?;

    // Escape closes the list without touching the text.
    app.type_in_composer("/rev");
    app.press("escape")?;
    require(
        app.composer_text() == "/rev",
        "Escape leaves the draft alone",
    )?;

    // Shift+Enter is not the menu's: it inserts a newline.
    app.type_in_composer("/rev");
    app.press("shift-enter")?;
    require(
        app.composer_text() == "/rev\n",
        "Shift+Enter still inserts a newline while the list is open",
    )?;

    // Missing rows must fail without sending a click elsewhere, even after
    // a previous list has painted rows.
    app.type_in_composer("/zzzz");
    require(
        app.click_first_typeahead_row().is_err()
            && app.composer_text() == "/zzzz"
            && app.composer_focused(),
        "a missing picker row refuses the click and leaves the draft focused",
    )?;

    // Click the rendered row, not a guessed point in the transcript: a
    // transcript click correctly takes focus and closes the picker.
    app.type_in_composer("/");
    app.click_first_typeahead_row()?;
    let clicked = app.composer_text();
    require(
        clicked == "/batch ",
        &format!("clicking a row inserts it, got {clicked:?}"),
    )?;
    require(
        app.composer_focused(),
        "the input keeps the focus after a click on the list",
    )?;

    // Codex: `/` typed, `$` inserted.
    let mut codex = sample::commands(id, CommandSyntax::Dollar, true);
    codex.rev = 2;
    app.deliver_commands(codex);
    app.type_in_composer("/rev");
    app.press("enter")?;
    let inserted = app.composer_text();
    require(
        inserted.starts_with("$review"),
        &format!("Codex inserts $ whichever was typed, got {inserted:?}"),
    )?;
    app.type_in_composer("");
    focus_checks(app, id)?;
    discovery_check(app, id)?;
    Ok(())
}

/// The list belongs to the focused input: a shortcut that takes the keyboard
/// elsewhere, a footer menu or another surface opening over the composer all
/// take it down, and it returns with the caret.
fn focus_checks(app: &mut HeadlessApp, id: SessionId) -> Result<()> {
    let mut claude = sample::commands(id, CommandSyntax::Slash, true);
    claude.rev = 3;
    app.deliver_commands(claude);

    app.type_in_composer("/");
    require(app.typeahead_open(), "`/` opens the list")?;
    app.press(crate::primary_key!("1"))?;
    require(
        !app.typeahead_open() && !app.composer_focused(),
        "focusing the sidebar takes the list down",
    )?;
    app.press(crate::primary_key!("l"))?;
    require(
        app.composer_focused() && app.typeahead_open(),
        "the list returns with the caret",
    )?;

    // A footer menu opened over it holds the keyboard, so the list goes; when
    // the menu closes the keyboard is the composer's again and so is the list.
    app.open_composer_menu("model");
    require(
        app.composer_menu_open("model") && !app.typeahead_open(),
        "an open footer menu and the list are not shown together",
    )?;
    app.press("escape")?;
    require(
        !app.composer_menu_open("model") && app.composer_focused() && app.typeahead_open(),
        "closing the menu gives the composer, and its list, back",
    )?;

    // The new-session picker by shortcut, over an open footer menu: only the
    // picker is left.
    app.open_composer_menu("model");
    app.press(crate::primary_key!("t"))?;
    require(app.has_overlay(), "cmd-t opens the picker")?;
    require(
        !app.composer_menu_open("model") && !app.typeahead_open(),
        "nothing floats over the picker but the picker",
    )?;
    app.dismiss_overlay();
    app.type_in_composer("");
    Ok(())
}

/// "Discovering…" is for at most the grace period, even when nothing else
/// repaints: a timer takes the line down at the limit.
fn discovery_check(app: &mut HeadlessApp, id: SessionId) -> Result<()> {
    let mut waiting = sample::commands(id, CommandSyntax::Slash, false);
    waiting.rev = 4;
    app.deliver_commands(waiting);
    app.type_in_composer("/");
    require(
        app.typeahead_open(),
        "an unreported set says it is discovering",
    )?;
    // An idle app: no frame is drawn while the time passes, so only the
    // timer can take the line down.
    app.advance_unpainted(Duration::from_secs(14));
    require(
        app.typeahead_open(),
        "still discovering inside the grace period",
    )?;
    app.advance_unpainted(Duration::from_secs(2));
    require(
        !app.typeahead_open(),
        "the line goes at the limit without any other repaint",
    )?;
    app.settle();
    app.type_in_composer("");
    Ok(())
}
