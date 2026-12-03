//! Headless checks of the composer's scrolling: a long draft keeps the view
//! where the wheel put it across frames, shows the caret again once typing or
//! a caret move asks for it, and a wheel stops where the wheel says.
//!
//! Every check goes through the real path: the wheel is dispatched to the
//! window at a computed position, and the layout and paint run as they do on
//! screen, so the offset the composer keeps is the one it draws.

use std::path::{Path, PathBuf};

use anyhow::{Result, anyhow};
use fleet_core::model::SessionState;
use gpui::{
    InputEvent as _, Modifiers, Pixels, Point, ScrollDelta, ScrollEvent, ScrollSource, TouchPhase,
    point, px,
};

use super::{HeadlessApp, expect};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::Probe;

/// Lines in the long draft: far more than the composer shows.
const DRAFT_LINES: usize = 200;

/// The keys that move the caret to the start of the text, as the platform has them.
#[cfg(target_os = "macos")]
const DOC_START: &str = "cmd-up";
#[cfg(not(target_os = "macos"))]
const DOC_START: &str = "ctrl-home";

impl HeadlessApp {
    /// One wheel event at `at`: `dy` pixels, positive up. The window routes it
    /// to the text field under it, as the platform would.
    pub(super) fn wheel(&mut self, at: Point<Pixels>, dy: f32) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    ScrollEvent {
                        position: at,
                        delta: ScrollDelta::Pixels(point(px(0.), px(dy))),
                        modifiers: Modifiers::default(),
                        touch_phase: TouchPhase::Moved,
                        source: ScrollSource::Pointer,
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }
}

/// How far the text can scroll: all its rows, less the rows the box shows.
fn overflow_of(probe: &Probe) -> Pixels {
    probe.line_height * probe.rows.len() - probe.bounds.size.height
}

/// The middle of a field's box, where a wheel lands.
fn middle(probe: &Probe) -> Point<Pixels> {
    probe.bounds.center()
}

/// Whether the caret is drawn above or below the field's box.
fn caret_off_screen(probe: &Probe) -> bool {
    probe
        .caret
        .is_some_and(|c| c.top() < probe.bounds.top() || c.bottom() > probe.bounds.bottom())
}

/// Types `text` at the composer's caret, as the platform's text input does
/// (the headless key path does not insert plain characters).
fn type_at_caret(app: &mut HeadlessApp, text: &str) {
    let window = app.window;
    let text = text.to_owned();
    window
        .update(&mut app.cx, |ws, window, cx| {
            let input = ws.composer_input(cx);
            input.update(cx, |input, cx| {
                let at = input.cursor();
                input.replace_range(at..at, &text, window, cx);
            });
        })
        .ok();
    app.settle();
}

/// What the composer's input showed in its last frame.
fn composer(app: &mut HeadlessApp) -> Result<Probe> {
    app.composer_probe()
        .ok_or_else(|| anyhow!("the composer was not drawn"))
}

/// Writes the composer's middle-of-draft shots (dark and light) after checking
/// the scrolling. Returns the files written.
///
/// # Errors
///
/// Fails when the headless app cannot render or a check does not hold.
pub fn render_scroll_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::showcase(), None)?;

    let draft = (1..=DRAFT_LINES)
        .map(|n| format!("draft line {n}"))
        .collect::<Vec<_>>()
        .join("\n");
    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }

        // The caret is at the end, so the draft opens scrolled to it.
        app.type_in_composer(&draft);
        let probe = composer(&mut app)?;
        let overflow = overflow_of(&probe);
        expect(
            overflow > px(0.) && probe.scroll_y == overflow,
            "a long draft opens at its end",
        )?;

        // A wheel to the top holds across frames, though the caret is at the end.
        app.wheel(middle(&probe), 100_000.);
        for _ in 0..3 {
            app.settle();
            let probe = composer(&mut app)?;
            expect(
                probe.scroll_y == px(0.),
                &format!("the wheel's top is kept, scroll {:?}", probe.scroll_y),
            )?;
        }
        expect(
            caret_off_screen(&composer(&mut app)?),
            "the caret is off screen while the view is at the top",
        )?;

        // The middle of the draft, with the caret still off screen.
        let probe = composer(&mut app)?;
        app.wheel(middle(&probe), -(f32::from(overflow) / 2.));
        let probe = composer(&mut app)?;
        expect(
            probe.scroll_y > px(0.) && probe.scroll_y < overflow,
            &format!("a wheel stops in the middle, scroll {:?}", probe.scroll_y),
        )?;
        expect(
            caret_off_screen(&probe),
            "the caret is off screen in the middle of the draft",
        )?;
        let middle_at = probe.scroll_y;
        let path = dir.join(format!("composer-scrolled-middle-{theme}.png"));
        app.screenshot(&path)?;
        written.push(path);
        app.settle();
        expect(
            composer(&mut app)?.scroll_y == middle_at,
            "the middle holds across frames",
        )?;

        // A caret moved to the start shows the top; a wheel down then reaches
        // the bottom and holds there, the caret still at the start.
        app.press(DOC_START)?;
        expect(
            composer(&mut app)?.scroll_y == px(0.),
            "a caret moved to the start shows the top",
        )?;
        let probe = composer(&mut app)?;
        app.wheel(middle(&probe), -100_000.);
        for _ in 0..3 {
            app.settle();
            expect(
                composer(&mut app)?.scroll_y == overflow,
                "the wheel's bottom is kept, with the caret at the start",
            )?;
        }

        // Typing after the view has moved away brings the caret back: the caret
        // is at the start and the view at the bottom, so typing moves the view
        // up to it.
        type_at_caret(&mut app, "x");
        let probe = composer(&mut app)?;
        expect(
            probe.selection == (1..1) && probe.scroll_y == px(0.) && !caret_off_screen(&probe),
            &format!(
                "typing at the caret shows it again, scroll {:?}, caret {:?}",
                probe.scroll_y, probe.caret
            ),
        )?;

        app.type_in_composer("");
    }
    Ok(written)
}
