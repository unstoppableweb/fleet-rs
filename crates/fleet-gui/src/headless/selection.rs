//! Headless screenshots and checks of the composer's text selection.
//!
//! Every check goes through the real path: mouse events are dispatched to the
//! window at computed positions, so hit-testing, the selection model and the
//! painted rectangles are exercised together, and the painted rows are compared
//! with the selected text.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_core::model::SessionState;
use gpui::{
    InputEvent as _, Modifiers, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, Pixels,
    Point, point, px,
};

use super::HeadlessApp;
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::Probe;

/// A paragraph long enough to wrap in the composer of a 1360 px window.
const LONG: &str = "wrapped paragraph that keeps going well past the right edge of the composer so \
that it has to soft wrap onto a second visual row and then a third one as well, which is where \
the highlight used to go wrong and this tail makes sure of a fourth row in a narrow composer";

impl HeadlessApp {
    /// What the composer's input showed in the last frame.
    pub fn composer_probe(&mut self) -> Option<Probe> {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| ws.composer_input(cx).read(cx).probe())
            .ok()
            .flatten()
    }

    /// Presses the left button at `position` with `modifiers` (`clicks` in a
    /// row), without moving the pointer there first.
    pub(super) fn mouse_down(
        &mut self,
        position: Point<Pixels>,
        modifiers: Modifiers,
        clicks: usize,
    ) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseDownEvent {
                        button: MouseButton::Left,
                        position,
                        modifiers,
                        click_count: clicks,
                        first_mouse: false,
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }

    /// Moves the pointer to `position` with `pressed` held.
    pub(super) fn mouse_move(&mut self, position: Point<Pixels>, pressed: Option<MouseButton>) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseMoveEvent {
                        position,
                        pressed_button: pressed,
                        modifiers: Modifiers::default(),
                    }
                    .to_platform_input(),
                    cx,
                );
            })
            .ok();
        self.settle();
    }

    /// Moves the pointer to `position` with the left button held.
    fn mouse_drag(&mut self, position: Point<Pixels>) {
        self.mouse_move(position, Some(MouseButton::Left));
    }

    /// Clicks the left button at `position`.
    pub(super) fn click(&mut self, position: Point<Pixels>) {
        self.mouse_down(position, Modifiers::default(), 1);
        self.mouse_up(position);
    }

    /// Lets `frames` frames pass (16 ms each) with the pointer still.
    pub(super) fn wait(&mut self, frames: usize) {
        for _ in 0..frames {
            self.step();
        }
    }

    /// Releases the left button at `position`.
    fn mouse_up(&mut self, position: Point<Pixels>) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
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

    /// Drags the left button from `from` to `to` in a few steps.
    pub(super) fn drag(&mut self, from: Point<Pixels>, to: Point<Pixels>) {
        self.mouse_down(from, Modifiers::default(), 1);
        for step in 1..=4_u8 {
            let t = f32::from(step) / 4.0;
            self.mouse_drag(from + (to - from) * t);
        }
        self.mouse_up(to);
    }
}

/// Where the middle of visual `row` (0 is the top of the text) at horizontal
/// offset `x` from the input's left edge is on screen.
fn row_point(probe: &Probe, row: usize, x: f32) -> Point<Pixels> {
    point(
        probe.bounds.left() + px(x),
        probe.bounds.top() + probe.line_height * row + probe.line_height / 2. - probe.scroll_y,
    )
}

/// How many rows of `line_height` fit in `height` (rounded to the nearest,
/// never negative).
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a handful of rows; negatives are clamped first"
)]
fn rows_in(height: Pixels, line_height: Pixels) -> usize {
    (height / line_height).max(0.).round() as usize
}

/// The visual rows (0 is the top of the text) the painted rectangles cover.
fn painted_rows(probe: &Probe) -> Vec<usize> {
    probe
        .painted
        .iter()
        .map(|b| {
            rows_in(
                b.top() - probe.bounds.top() + probe.scroll_y,
                probe.line_height,
            )
        })
        .collect()
}

/// The visual rows that hold selected text or a selected line break.
fn expected_rows(probe: &Probe, text: &str) -> Vec<usize> {
    let sel = &probe.selection;
    probe
        .rows
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            let has_text = sel.start.max(row.start) < sel.end.min(row.end);
            let newline_selected =
                text[row.end..].starts_with('\n') && sel.start <= row.end && sel.end > row.end;
            has_text || newline_selected
        })
        .map(|(ix, _)| ix)
        .collect()
}

fn require(ok: bool, what: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        bail!("selection check failed: {what}")
    }
}

/// Checks the painted rows equal the rows of the selected text.
fn check(app: &mut HeadlessApp, what: &str) -> Result<Probe> {
    let text = app.composer_text();
    let probe = app
        .composer_probe()
        .ok_or_else(|| anyhow!("{what}: the composer has not painted"))?;
    require(
        !probe.selected_text.is_empty(),
        &format!("{what}: nothing is selected"),
    )?;
    let (got, expected) = (painted_rows(&probe), expected_rows(&probe, &text));
    require(
        got == expected,
        &format!(
            "{what}: painted rows {got:?}, selection {:?} ({:?}) covers rows {expected:?}",
            probe.selection, probe.selected_text
        ),
    )?;
    check_extents(&probe, what)?;
    Ok(probe)
}

/// Checks each painted rectangle spans the selected part of its row: a row the
/// selection starts above is highlighted from the left edge, and a soft-wrapped
/// row the selection runs through is highlighted to the right edge.
fn check_extents(probe: &Probe, what: &str) -> Result<()> {
    let sel = &probe.selection;
    let (left, right) = (probe.bounds.left(), probe.bounds.right());
    for (row, rect) in painted_rows(probe).into_iter().zip(&probe.painted) {
        let range = &probe.rows[row];
        let soft = probe
            .rows
            .get(row + 1)
            .is_some_and(|n| n.start == range.end);
        if sel.start <= range.start && row > 0 {
            require(
                rect.left() == left,
                &format!("{what}: row {row} is selected from its start but starts at {rect:?}"),
            )?;
        }
        if soft && sel.end >= range.end {
            require(
                rect.right() == right,
                &format!(
                    "{what}: soft-wrapped row {row} is selected through its end but ends at {rect:?}"
                ),
            )?;
        }
    }
    Ok(())
}

/// The composer's selection screenshots, in dark and light, after dragging
/// down and up over explicit and soft-wrapped rows; checks the painted rows
/// against the selected text each time. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also fails when a
/// highlight does not cover the rows of the selected text.
pub fn render_selection_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();

    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::showcase(), None)?;

    for theme in ["dark", "light"] {
        if theme == "light" {
            app.toggle_theme();
        }
        let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
            let path = dir.join(format!("selection-{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
            Ok(())
        };

        // Explicit newlines: drag down, then up over the same rows.
        app.type_in_composer("alpha one\nbravo two\ncharlie three\ndelta four\necho five");
        let probe = app.composer_probe().ok_or_else(|| anyhow!("no probe"))?;
        let (top, bottom) = (row_point(&probe, 1, 40.), row_point(&probe, 3, 40.));
        app.drag(top, bottom);
        check(&mut app, "down-drag over newlines")?;
        shoot(&mut app, "newlines-down")?;
        app.drag(bottom, top);
        let up = check(&mut app, "up-drag over newlines")?;
        require(up.reversed, "an up-drag is a reversed selection")?;
        shoot(&mut app, "newlines-up")?;

        // A soft-wrapped paragraph between two short ones.
        app.type_in_composer(&format!("first\n{LONG}\nlast"));
        let probe = app.composer_probe().ok_or_else(|| anyhow!("no probe"))?;
        require(
            probe.rows.len() >= 5,
            &format!("the long paragraph wraps ({} rows)", probe.rows.len()),
        )?;
        let last = probe.rows.len() - 1;
        let (a, b) = (row_point(&probe, last, 20.), row_point(&probe, 1, 60.));
        app.drag(b, a);
        check(&mut app, "down-drag over wrapped rows")?;
        shoot(&mut app, "wrapped-down")?;
        app.drag(a, b);
        check(&mut app, "up-drag over wrapped rows")?;
        shoot(&mut app, "wrapped-up")?;

        // Content taller than the box: scrolled, then dragged up.
        let tall: Vec<String> = (1..=14).map(|n| format!("line {n}")).collect();
        app.type_in_composer(&tall.join("\n"));
        let probe = app.composer_probe().ok_or_else(|| anyhow!("no probe"))?;
        require(
            probe.scroll_y > px(0.),
            "a tall draft scrolls to the caret at the end",
        )?;
        let visible = rows_in(probe.bounds.size.height, probe.line_height);
        let first = rows_in(probe.scroll_y, probe.line_height);
        let (low, high) = (
            row_point(&probe, first + visible - 1, 10.),
            row_point(&probe, first + 1, 10.),
        );
        app.drag(low, high);
        check(&mut app, "up-drag in a scrolled composer")?;
        shoot(&mut app, "scrolled-up")?;
        app.drag(high, low);
        check(&mut app, "down-drag in a scrolled composer")?;
        shoot(&mut app, "scrolled-down")?;

        caret_at_wraps(&mut app, &mut shoot)?;
        drag_beyond_the_input(&mut app, &mut shoot)?;

        app.type_in_composer("");
    }
    Ok(written)
}

/// The visual row the painted caret is on, and how far it is from the input's
/// left edge; none while a selection or no caret shows.
fn caret_at(probe: &Probe) -> Option<(usize, Pixels)> {
    let caret = probe.caret?;
    Some((
        rows_in(
            caret.top() - probe.bounds.top() + probe.scroll_y,
            probe.line_height,
        ),
        caret.left() - probe.bounds.left(),
    ))
}

/// Checks the composer shows a caret at `offset`, on visual `row`, at the
/// input's left edge or (`at_left` false) somewhere right of it.
fn check_caret(
    app: &mut HeadlessApp,
    what: &str,
    offset: usize,
    row: usize,
    at_left: bool,
) -> Result<Probe> {
    let probe = app
        .composer_probe()
        .ok_or_else(|| anyhow!("{what}: the composer has not painted"))?;
    require(
        probe.selection == (offset..offset),
        &format!(
            "{what}: the caret is at {:?}, not {offset}",
            probe.selection
        ),
    )?;
    let (got_row, x) = caret_at(&probe).ok_or_else(|| anyhow!("{what}: no caret is painted"))?;
    require(
        got_row == row,
        &format!("{what}: the caret is drawn on row {got_row}, not row {row}"),
    )?;
    require(
        (x == px(0.)) == at_left,
        &format!(
            "{what}: the caret is {x:?} from the left edge, expected {}",
            if at_left { "the edge itself" } else { "a gap" }
        ),
    )?;
    Ok(probe)
}

/// The rows of `probe` that a soft wrap started, as `(row, start)`.
fn wrapped_rows(probe: &Probe) -> Vec<(usize, usize)> {
    probe
        .rows
        .iter()
        .enumerate()
        .skip(1)
        .filter(|(ix, r)| probe.rows[ix - 1].end == r.start)
        .map(|(ix, r)| (ix, r.start))
        .collect()
}

/// The moving end of the selection, given its fixed end `anchor`.
fn head_of(probe: &Probe, anchor: usize) -> usize {
    if probe.selection.start == anchor {
        probe.selection.end
    } else {
        probe.selection.start
    }
}

fn probe_of(app: &mut HeadlessApp) -> Result<Probe> {
    app.composer_probe()
        .ok_or_else(|| anyhow!("the composer has not painted"))
}

/// The caret at a soft wrap: a click at the left edge of a wrapped row, Up and
/// Down across wrapped rows, Home, End and Left all keep it on the row it is
/// on, though the offset is also the end of the row above.
fn caret_at_wraps(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    const DOC_START: &str = if cfg!(target_os = "macos") {
        "cmd-up"
    } else {
        "ctrl-home"
    };
    app.type_in_composer(&format!("{LONG} {LONG}"));
    app.press(DOC_START)?;
    let probe = probe_of(app)?;
    let wraps = wrapped_rows(&probe);
    let visible = rows_in(probe.bounds.size.height, probe.line_height);
    require(
        wraps.len() >= 3 && visible >= 4,
        &format!(
            "the long paragraph wraps into 4 rows that show ({} wraps, {visible} visible)",
            wraps.len()
        ),
    )?;
    let ((r1, s1), (r2, s2), (r3, s3)) = (wraps[0], wraps[1], wraps[2]);
    let far_right = f32::from(probe.bounds.size.width) - 1.;

    // Clicking the far left of a wrapped row puts the caret there, not at the
    // end of the row above.
    for &(row, start) in &wraps[..3] {
        app.click(row_point(&probe, row, 0.));
        check_caret(
            app,
            &format!("click at the start of row {row}"),
            start,
            row,
            true,
        )?;
    }
    shoot(app, "caret-click")?;
    // Clicking past the end of the row above is that same offset, at its end.
    app.click(row_point(&probe, r1 - 1, far_right));
    check_caret(app, "click past the end of a row", s1, r1 - 1, false)?;
    shoot(app, "caret-click-end")?;

    // Up and Down from a row start go to the neighbouring row's start (the
    // goal column is 0), not by the end of the row above.
    app.click(row_point(&probe, r2, 0.));
    app.press("up")?;
    check_caret(app, "up from the start of row 2", s1, r1, true)?;
    shoot(app, "caret-up")?;
    app.press("down")?;
    check_caret(app, "down to the start of row 2", s2, r2, true)?;
    app.press("down")?;
    check_caret(app, "down to the start of row 3", s3, r3, true)?;
    app.press("up up")?;
    check_caret(app, "up two rows", s1, r1, true)?;

    // Down from the end of a row (affinity upstream) lands on the next row.
    app.click(row_point(&probe, r1 - 1, far_right));
    app.press("down")?;
    let after = probe_of(app)?;
    require(
        caret_at(&after).is_some_and(|(row, _)| row == r1),
        "down from the end of row 0 lands on row 1",
    )?;
    require(
        after.selection.start > s1 && after.selection.start <= s2,
        &format!(
            "down from the end of row 0 lands inside row 1: {:?}",
            after.selection
        ),
    )?;

    // End goes to the end of the row it is drawn on, Home to its start.
    app.click(row_point(&probe, r2, 60.));
    app.press("end")?;
    check_caret(app, "end on a wrapped row", s3, r2, false)?;
    shoot(app, "caret-end")?;
    app.press("home")?;
    check_caret(app, "home on a wrapped row", s2, r2, true)?;
    shoot(app, "caret-home")?;
    app.press("home")?;
    check_caret(app, "home again", s2, r2, true)?;
    app.press("end end")?;
    check_caret(app, "end again", s3, r2, false)?;
    // Right from the end of the row passes the wrap; Left comes back onto the
    // start of the lower row.
    app.press("right")?;
    check_caret(app, "right past the end of a row", s3 + 1, r3, false)?;
    app.press("left")?;
    check_caret(app, "left onto the start of a row", s3, r3, true)?;
    app.press("left")?;
    let back = probe_of(app)?;
    require(
        back.selection.start < s3 && caret_at(&back).is_some_and(|(row, _)| row == r2),
        "left again goes back along the row above",
    )?;
    // Typing keeps the caret with what was typed.
    app.click(row_point(&probe, r3, 0.));
    app.press("x")?;
    let typed = check_caret(app, "typing at the start of a row", s3 + 1, r3, false)?;
    require(
        typed.selected_text.is_empty(),
        "typing leaves a caret, not a selection",
    )?;

    // A selection across wrap starts paints the rows it covers.
    app.type_in_composer(&format!("{LONG} {LONG}"));
    app.press(DOC_START)?;
    let probe = probe_of(app)?;
    let (a, b) = (row_point(&probe, r1, 0.), row_point(&probe, r3, 0.));
    app.drag(a, b);
    let selected = check(app, "drag between wrapped row starts")?;
    require(
        selected.selection == (s1..s3),
        &format!("the drag selects {:?}, not {s1}..{s3}", selected.selection),
    )?;
    require(
        painted_rows(&selected) == [r1, r2],
        "a selection ending at a row start leaves that row unpainted",
    )?;
    shoot(app, "caret-selection")?;
    Ok(())
}

/// A drag that leaves the input keeps selecting, scrolls the text while the
/// pointer is above or below it, and ends at the release wherever it is.
fn drag_beyond_the_input(
    app: &mut HeadlessApp,
    shoot: &mut dyn FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    let tall: Vec<String> = (1..=30).map(|n| format!("line {n}")).collect();
    app.type_in_composer(&tall.join(
        "
",
    ));
    let probe = probe_of(app)?;
    let len = probe.rows.last().map_or(0, |r| r.end);
    require(
        probe.scroll_y > px(0.),
        "a tall draft scrolls to the caret at the end",
    )?;
    let bottom_scroll = probe.scroll_y;
    let visible = rows_in(probe.bounds.size.height, probe.line_height);
    let first = rows_in(probe.scroll_y, probe.line_height);
    require(
        !probe.dragging && !probe.autoscrolling,
        "nothing is dragging before a press",
    )?;

    // Press near the bottom, then drag above the input.
    let start = row_point(&probe, first + visible - 2, 10.);
    app.mouse_down(start, Modifiers::default(), 1);
    let anchor = probe_of(app)?.selection.start;
    let above = point(start.x, probe.bounds.top() - px(60.));
    app.mouse_drag(above);
    let mid = probe_of(app)?;
    require(
        mid.dragging,
        "the drag outlives the pointer leaving the input",
    )?;
    require(
        mid.autoscrolling,
        "the pointer above a scrolled input starts the auto-scroll",
    )?;
    require(
        mid.selection.end == anchor && mid.selection.start < anchor,
        &format!(
            "dragging above extends the selection up from {anchor}: {:?}",
            mid.selection
        ),
    )?;
    shoot(app, "drag-above")?;
    // Held still, the text keeps scrolling and the selection keeps growing,
    // at a modest rate: never more than a row and a half per 33 ms tick.
    let mut last = mid;
    let mut steps = 0;
    while last.scroll_y > px(0.) {
        app.wait(2);
        let now = probe_of(app)?;
        require(
            now.scroll_y <= last.scroll_y && last.scroll_y - now.scroll_y <= now.line_height * 1.5,
            &format!(
                "auto-scroll up moves modestly: {:?} to {:?}",
                last.scroll_y, now.scroll_y
            ),
        )?;
        require(
            now.selection.start <= last.selection.start && now.selection.end == anchor,
            "the selection only grows upward while the text scrolls up",
        )?;
        last = now;
        steps += 1;
        require(
            steps < 400,
            "the text scrolls to the top in reasonable time",
        )?;
    }
    app.wait(4);
    let top = probe_of(app)?;
    require(
        top.selection == (0..anchor),
        &format!(
            "at the top the selection reaches the start: {:?}",
            top.selection
        ),
    )?;
    require(
        !top.autoscrolling && top.dragging,
        "the timer stops when the text cannot scroll further, the drag goes on",
    )?;

    // Now below the input: the other way, to the end of the text.
    let below = point(start.x, top.bounds.bottom() + px(60.));
    app.mouse_drag(below);
    let mut last = probe_of(app)?;
    require(last.autoscrolling, "below the input starts the auto-scroll")?;
    let mut steps = 0;
    while last.autoscrolling {
        app.wait(2);
        let now = probe_of(app)?;
        require(
            now.scroll_y >= last.scroll_y && head_of(&now, anchor) >= head_of(&last, anchor),
            "the selection head only moves down while the text scrolls down",
        )?;
        last = now;
        steps += 1;
        require(
            steps < 400,
            "the text scrolls to the bottom in reasonable time",
        )?;
    }
    require(
        last.selection == (anchor..len) && last.scroll_y == bottom_scroll,
        &format!(
            "at the bottom the selection reaches the end: {:?}, scrolled {:?} of {bottom_scroll:?}",
            last.selection, last.scroll_y
        ),
    )?;
    shoot(app, "drag-below")?;

    // Back over the input: the timer stops and nothing scrolls on its own.
    app.mouse_drag(row_point(&last, first + 2, 30.));
    let inside = probe_of(app)?;
    require(
        inside.dragging && !inside.autoscrolling,
        "no timer runs while the pointer is over the input",
    )?;
    app.wait(20);
    let still = probe_of(app)?;
    require(
        still.scroll_y == inside.scroll_y && still.selection == inside.selection,
        "a held pointer over the input changes nothing",
    )?;

    // Release outside the input, below it: the drag is over.
    app.mouse_drag(below);
    app.mouse_up(below);
    let released = probe_of(app)?;
    require(
        !released.dragging && !released.autoscrolling,
        "a release outside the input ends the drag and its timer",
    )?;
    app.mouse_drag(above);
    app.wait(20);
    let after = probe_of(app)?;
    require(
        after.selection == released.selection && after.scroll_y == released.scroll_y,
        "moving after the release selects and scrolls nothing",
    )?;

    // A release this window never saw: the next move without the button ends it.
    app.mouse_down(start, Modifiers::default(), 1);
    app.mouse_move(above, None);
    let lost = probe_of(app)?;
    require(
        !lost.dragging && !lost.autoscrolling,
        "a move without the button ends a drag whose release was lost",
    )?;
    app.mouse_up(start);
    Ok(())
}
