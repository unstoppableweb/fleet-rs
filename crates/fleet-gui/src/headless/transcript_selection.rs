//! Headless interaction checks and screenshots for selecting transcript text.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use fleet_core::event::{ToolKind, ToolStatus};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, SessionId, TurnId};
use gpui::{
    Bounds, Entity, InputEvent as _, ListOffset, Modifiers, MouseButton, MouseDownEvent,
    MouseMoveEvent, MouseUpEvent, Pixels, Point, TextLayout, point, px,
};

use super::{HeadlessApp, SHOT_SIZE};
use crate::opener::{RecordingOpener, set_opener};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::views::{SessionView, Workspace};

#[cfg(target_os = "macos")]
const COPY: &str = "cmd-c";
#[cfg(not(target_os = "macos"))]
const COPY: &str = "ctrl-c";
#[cfg(target_os = "macos")]
const SELECT_ALL: &str = "cmd-a";
#[cfg(not(target_os = "macos"))]
const SELECT_ALL: &str = "ctrl-a";

type DrawnRun = (TextLayout, Bounds<Pixels>);
type Opened = Rc<RefCell<Vec<String>>>;

impl HeadlessApp {
    fn selection_session_view(&mut self) -> Result<Entity<SessionView>> {
        self.window
            .read_with(&self.cx, Workspace::session_view)
            .map_err(|error| anyhow!("reading the session view: {error}"))
    }

    pub(super) fn selected_transcript_text(&mut self) -> Result<Option<String>> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, SessionView::selected_text))
    }

    fn transcript_focused(&mut self) -> Result<bool> {
        let window = self.window;
        window
            .update(&mut self.cx, |workspace, window, cx| {
                let view = workspace.session_view(cx);
                view.update(cx, |view, _| view.transcript_focused(window))
            })
            .map_err(|error| anyhow!("reading transcript focus: {error}"))
    }

    fn drawn_run(&mut self, needle: &str) -> Result<DrawnRun> {
        let view = self.selection_session_view()?;
        let (found, visible_text) = view.read_with(&self.cx, |view, _| {
            let runs = view.transcript_hits().runs();
            let visible_text = runs
                .iter()
                .map(|(_, layout, _)| layout.text().clone())
                .collect::<Vec<_>>();
            let found = runs
                .into_iter()
                .find(|(_, layout, _)| layout.text().contains(needle))
                .map(|(_, layout, visible)| (layout, visible));
            (found, visible_text)
        });
        found.ok_or_else(|| {
            anyhow!("no visible transcript text contains {needle:?}; runs: {visible_text:?}")
        })
    }

    /// A point in the first glyph of `needle` in the most recently painted run.
    pub(super) fn text_point(&mut self, needle: &str) -> Result<Point<Pixels>> {
        let (layout, _) = self.drawn_run(needle)?;
        let index = layout
            .text()
            .find(needle)
            .ok_or_else(|| anyhow!("{needle:?} is not in its drawn run"))?;
        let at = layout
            .position_for_index(index)
            .ok_or_else(|| anyhow!("{needle:?} has no text position"))?;
        Ok(at + point(px(1.), layout.line_height() / 2.))
    }

    /// A point just before the caret after `needle`, so a drag includes it.
    fn after_text_point(&mut self, needle: &str) -> Result<Point<Pixels>> {
        let (layout, _) = self.drawn_run(needle)?;
        let index = layout
            .text()
            .find(needle)
            .ok_or_else(|| anyhow!("{needle:?} is not in its drawn run"))?
            + needle.len();
        let at = layout
            .position_for_index(index)
            .ok_or_else(|| anyhow!("the end of {needle:?} has no text position"))?;
        Ok(at + point(px(1.), layout.line_height() / 2.))
    }

    fn user_more_point(&mut self, needle: &str) -> Result<Point<Pixels>> {
        let (layout, _) = self.drawn_run(needle)?;
        let text = layout.bounds();
        Ok(point(text.left() + px(5.), text.bottom() + px(16.)))
    }

    fn mouse_down_at(&mut self, at: Point<Pixels>, modifiers: Modifiers, clicks: usize) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseDownEvent {
                        button: MouseButton::Left,
                        position: at,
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

    fn mouse_move_at(&mut self, at: Point<Pixels>, pressed: Option<MouseButton>) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseMoveEvent {
                        position: at,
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

    fn mouse_up_at(&mut self, at: Point<Pixels>) {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.dispatch_event(
                    MouseUpEvent {
                        button: MouseButton::Left,
                        position: at,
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

    pub(super) fn click_point(&mut self, at: Point<Pixels>) {
        self.mouse_down_at(at, Modifiers::default(), 1);
        self.mouse_up_at(at);
    }

    fn drag_between(&mut self, from: Point<Pixels>, to: Point<Pixels>) {
        self.mouse_down_at(from, Modifiers::default(), 1);
        for step in 1..=4_u8 {
            let t = f32::from(step) / 4.0;
            self.mouse_move_at(from + (to - from) * t, Some(MouseButton::Left));
        }
        self.mouse_up_at(to);
    }

    fn shift_click_at(&mut self, at: Point<Pixels>) {
        self.mouse_down_at(
            at,
            Modifiers {
                shift: true,
                ..Modifiers::default()
            },
            1,
        );
        self.mouse_up_at(at);
    }

    fn list_viewport(&mut self) -> Result<Bounds<Pixels>> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.list().viewport_bounds()))
    }

    fn row_bounds(&mut self, row: usize) -> Result<Bounds<Pixels>> {
        let view = self.selection_session_view()?;
        view.read_with(&self.cx, |view, _| view.list().bounds_for_item(row))
            .ok_or_else(|| anyhow!("transcript row {row} has no visible bounds"))
    }

    fn item_count(&mut self) -> Result<usize> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.list().item_count()))
    }

    fn item_height(&mut self, row: usize) -> Result<Pixels> {
        Ok(self.row_bounds(row)?.size.height)
    }

    fn selection_ends(&mut self) -> Result<Option<crate::transcript::selection::Ends>> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.selection_ends()))
    }

    fn transcript_pinned(&mut self) -> Result<Option<crate::transcript::sticky::Pinned>> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.pinned()))
    }

    fn jump_visible(&mut self) -> Result<bool> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.jump_visible()))
    }

    fn list_top(&mut self) -> Result<ListOffset> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, _| view.list().logical_scroll_top()))
    }

    fn clipboard_text(&mut self) -> Option<String> {
        self.cx
            .update(|cx| cx.read_from_clipboard().and_then(|item| item.text()))
    }

    fn pixel_at(&mut self, at: Point<Pixels>) -> Result<[u8; 4]> {
        let image = self
            .cx
            .capture_screenshot(self.window.into())
            .context("capturing a headless pixel probe")?;
        let scale_x = Pixels::from(image.width()) / px(SHOT_SIZE.0);
        let scale_y = Pixels::from(image.height()) / px(SHOT_SIZE.1);
        let x = u32::from((at.x * scale_x).round());
        let y = u32::from((at.y * scale_y).round());
        image
            .get_pixel_checked(x, y)
            .map(|pixel| pixel.0)
            .ok_or_else(|| {
                anyhow!(
                    "pixel probe at {at:?} maps outside the {}x{} screenshot",
                    image.width(),
                    image.height()
                )
            })
    }

    fn transcript_composer_text(&mut self) -> Result<String> {
        let view = self.selection_session_view()?;
        Ok(view.read_with(&self.cx, |view, cx| {
            view.composer_input(cx).read(cx).text().to_owned()
        }))
    }

    fn tool_heads(&mut self) -> Vec<(usize, ItemId)> {
        self.state.read_with(&self.cx, |state, _| {
            state.session.as_ref().map_or_else(Vec::new, |slot| {
                slot.heads()
                    .iter()
                    .filter_map(|&row| Some((row, slot.display_item(row)?.id)))
                    .collect()
            })
        })
    }

    fn selection_pending_frames(&mut self) -> usize {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.simulate_next_frame(cx)
            })
            .unwrap_or(0)
    }
}

/// Runs the transcript selection checks and writes three screenshots into `dir`.
///
/// # Errors
///
/// Fails at the first interaction that does not match the selection contract,
/// or when the headless app cannot render or write a screenshot.
pub fn run_transcript_selection_check(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let session = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(session, SessionState::Idle);

    check_cross_message_drag_and_copy(&mut app, session)?;
    check_click_expansion_and_shift(&mut app)?;
    check_copy_format(&mut app)?;
    check_table_cells(&mut app)?;
    check_select_all_and_streaming(&mut app, session)?;
    check_clearing(&mut app)?;
    check_links(&mut app, session)?;
    check_row_clicks_and_drags(&mut app, session)?;
    check_scroll_preserves_selection(&mut app)?;
    check_streaming_preserves_selection(&mut app, session)?;
    check_auto_scroll_and_idle(&mut app)?;
    check_pinned_copy_and_jump(&mut app)?;
    check_composer_typing(&mut app)?;

    let mut written = render_selection_shots(&mut app, session, dir)?;
    written.push(render_tool_steps_shot(&mut app, dir)?);
    Ok(written)
}

fn require(name: &str, ok: bool, detail: impl std::fmt::Display) -> Result<()> {
    if ok {
        Ok(())
    } else {
        bail!("check {name} failed: {detail}")
    }
}

fn check_cross_message_drag_and_copy(app: &mut HeadlessApp, _session: SessionId) -> Result<()> {
    app.open_transcript(
        vec![
            sample::user("The green token starts here."),
            sample::assistant("Then the blue token finishes."),
        ],
        None,
    )?;
    let from = app.text_point("green")?;
    let to = app.after_text_point("blue")?;
    app.drag_between(from, to);
    let expected = "green token starts here.\n\nThen the blue";
    let selected = app.selected_transcript_text()?;
    require(
        "1a cross-message selected span",
        selected.as_deref() == Some(expected),
        format!("got {selected:?}, expected {expected:?}"),
    )?;
    app.press(COPY)?;
    let copied = app.clipboard_text();
    require(
        "1b Cmd+C copies the selected span",
        copied.as_deref() == Some(expected),
        format!("clipboard is {copied:?}, expected {expected:?}"),
    )
}

fn check_click_expansion_and_shift(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(
        vec![sample::assistant(
            "Start with alpha beta gamma.\n\n```text\nline one\nline two\n```\n\nLast paragraph.",
        )],
        None,
    )?;
    let beta = app.text_point("beta")?;
    app.mouse_down_at(beta, Modifiers::default(), 1);
    app.mouse_up_at(beta);
    app.mouse_down_at(beta, Modifiers::default(), 2);
    app.mouse_up_at(beta);
    let selected = app.selected_transcript_text()?;
    require(
        "2a double-click selects one word",
        selected.as_deref() == Some("beta"),
        format!("got {selected:?}"),
    )?;

    let paragraph = app.text_point("alpha")?;
    app.mouse_down_at(paragraph, Modifiers::default(), 3);
    app.mouse_up_at(paragraph);
    let selected = app.selected_transcript_text()?;
    require(
        "2b triple-click selects a markdown paragraph",
        selected.as_deref() == Some("Start with alpha beta gamma."),
        format!("got {selected:?}"),
    )?;

    let code_line = app.text_point("line two")?;
    app.mouse_down_at(code_line, Modifiers::default(), 3);
    app.mouse_up_at(code_line);
    let selected = app.selected_transcript_text()?;
    require(
        "2c triple-click selects one code line",
        selected.as_deref() == Some("line two"),
        format!("got {selected:?}"),
    )?;

    app.mouse_down_at(beta, Modifiers::default(), 2);
    app.mouse_up_at(beta);
    let gamma = app.text_point("gamma")?;
    app.shift_click_at(gamma);
    let selected = app.selected_transcript_text()?;
    require(
        "2d Shift-click extends the current word selection",
        selected.as_deref() == Some("beta gamma"),
        format!("got {selected:?}"),
    )
}

fn check_copy_format(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(
        vec![sample::assistant(
            "Intro.\n\n- item\n\n1. item\n\n```text\ncode verbatim\n```\n\n| left | right |\n| --- | --- |\n| alpha | beta |",
        )],
        None,
    )?;
    let from = app.text_point("Intro")?;
    let to = app.after_text_point("beta")?;
    app.drag_between(from, to);
    let selected = app.selected_transcript_text()?;
    let expected = "Intro.\n- item\n1. item\n\ncode verbatim\n\nleft\tright\nalpha\tbeta";
    require(
        "3 readable markdown copy format",
        selected.as_deref() == Some(expected),
        format!("got {selected:?}, expected {expected:?}"),
    )
}

/// Empty cells keep their separators in a copy, and a click on the painted glyphs
/// of a right-aligned cell lands on them (GPUI shifts aligned lines when it paints
/// them, not in its index conversions).
fn check_table_cells(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(
        vec![sample::assistant(
            "| left | a much longer centred header | right aligned header |\n| :-- | :-: | --: |\n| x |  | alpha omega |\n|  | y | wz |",
        )],
        None,
    )?;
    let from = app.text_point("left")?;
    // The end of a right-aligned cell is its box's right edge (`after_text_point`
    // reads unaligned positions).
    let last = app.drawn_run("wz")?.0.bounds();
    let to = point(last.right() - px(1.), last.center().y);
    app.drag_between(from, to);
    let selected = app.selected_transcript_text()?;
    let expected =
        "left\ta much longer centred header\tright aligned header\nx\t\talpha omega\n\ty\twz";
    require(
        "3b empty table cells keep their tabs and row breaks",
        selected.as_deref() == Some(expected),
        format!("got {selected:?}, expected {expected:?}"),
    )?;

    let (layout, _) = app.drawn_run("alpha omega")?;
    let bounds = layout.bounds();
    let (Some(left), Some(right)) = (
        layout.position_for_index(0),
        layout.position_for_index("alpha omega".len()),
    ) else {
        bail!("the right-aligned cell has no glyph positions");
    };
    // The first painted glyph: right-aligned text ends at the box's right edge.
    let at = point(
        bounds.right() - (right.x - left.x) + px(3.),
        left.y + layout.line_height() / 2.,
    );
    app.mouse_down_at(at, Modifiers::default(), 1);
    app.mouse_up_at(at);
    app.mouse_down_at(at, Modifiers::default(), 2);
    app.mouse_up_at(at);
    let word = app.selected_transcript_text()?;
    require(
        "3c a double click on a right-aligned cell's first word selects it",
        word.as_deref() == Some("alpha"),
        format!("got {word:?} at {at:?} in {bounds:?}"),
    )?;

    // The right half of a word's last letter is still that word, not the space
    // after the edge the press snaps to.
    let (Some(last_start), Some(last_end)) = (
        layout.position_for_index("alph".len()),
        layout.position_for_index("alpha".len()),
    ) else {
        bail!("the right-aligned cell has no glyph positions");
    };
    let shift = at.x - px(3.) - left.x;
    let at = point(
        shift + last_start.x + (last_end.x - last_start.x) * 0.75,
        at.y,
    );
    app.mouse_down_at(at, Modifiers::default(), 1);
    app.mouse_up_at(at);
    app.mouse_down_at(at, Modifiers::default(), 2);
    app.mouse_up_at(at);
    let word = app.selected_transcript_text()?;
    require(
        "3d a double click on the right half of a word's last letter selects the word",
        word.as_deref() == Some("alpha"),
        format!("got {word:?} at {at:?}"),
    )?;

    // A drag after a double click grows by whole words, read at the glyph under
    // the pointer: ending on the right half of "two"'s last letter takes in "two"
    // and not the space past the edge the pointer is nearer.
    app.open_transcript(vec![sample::assistant("one two three")], None)?;
    let (line, _) = app.drawn_run("one two three")?;
    let (Some(o_start), Some(o_end)) = (
        line.position_for_index("one tw".len()),
        line.position_for_index("one two".len()),
    ) else {
        bail!("the paragraph has no glyph positions");
    };
    let from = app.text_point("one")?;
    let to = point(
        o_start.x + (o_end.x - o_start.x) * 0.75,
        o_start.y + line.line_height() / 2.,
    );
    app.mouse_down_at(from, Modifiers::default(), 1);
    app.mouse_up_at(from);
    app.mouse_down_at(from, Modifiers::default(), 2);
    app.mouse_move_at(to, Some(MouseButton::Left));
    app.mouse_up_at(to);
    let words = app.selected_transcript_text()?;
    require(
        "3e a word drag ending on a word's last letter takes the word, no more",
        words.as_deref() == Some("one two"),
        format!("got {words:?} dragging {from:?} to {to:?}"),
    )?;

    // Cmd+A ends at the last run, and an empty last cell keeps its tab.
    app.open_transcript(
        vec![sample::assistant("| a | b |\n| - | - |\n| c |  |")],
        None,
    )?;
    let at = app.text_point("c")?;
    app.click_point(at);
    app.press(SELECT_ALL)?;
    let all = app.selected_transcript_text()?;
    require(
        "3f Cmd+A keeps an empty last cell's tab",
        all.as_deref() == Some("a\tb\nc\t"),
        format!("got {all:?}"),
    )
}

fn check_select_all_and_streaming(app: &mut HeadlessApp, session: SessionId) -> Result<()> {
    let first = sample::user("first loaded message");
    let last = sample::assistant("last loaded answer");
    let last_id = last.id;
    app.open_transcript(vec![first, last], None)?;
    let at = app.text_point("first loaded")?;
    app.click_point(at);
    app.press(SELECT_ALL)?;
    let selected = app.selected_transcript_text()?;
    require(
        "4a Cmd+A selects the loaded transcript",
        selected.as_deref() == Some("first loaded message\n\nlast loaded answer"),
        format!("got {selected:?}"),
    )?;
    app.press(COPY)?;
    let copied = app.clipboard_text();
    require(
        "4b Cmd+C copies the loaded transcript",
        copied == selected,
        format!("clipboard is {copied:?}, selection is {selected:?}"),
    )?;
    app.deliver(
        session,
        vec![sample::delta(
            session,
            last_id,
            " streamed after select-all",
        )],
    );
    app.settle();
    let after = app.selected_transcript_text()?;
    require(
        "4c streaming after Cmd+A stays outside the selection",
        after == selected,
        format!("selection changed from {selected:?} to {after:?}"),
    )?;
    app.press(COPY)?;
    let copied_after = app.clipboard_text();
    require(
        "4d Cmd+C still excludes streamed text",
        copied_after == selected,
        format!("clipboard is {copied_after:?}, expected {selected:?}"),
    )?;

    // An earlier row of the running turn that grows after Cmd+A (a running
    // tool's output, a message an upsert completes) keeps its selected length.
    let middle = sample::assistant("partial answer");
    let middle_id = middle.id;
    app.open_transcript(
        vec![
            sample::user("the question"),
            middle,
            sample::assistant("closing words"),
        ],
        None,
    )?;
    let at = app.text_point("the question")?;
    app.click_point(at);
    app.press(SELECT_ALL)?;
    let selected = app.selected_transcript_text()?;
    let mut grown = sample::assistant("partial answer, grown after select-all");
    grown.id = middle_id;
    app.deliver(session, vec![sample::upsert(session, 20, grown)]);
    app.settle();
    let after = app.selected_transcript_text()?;
    require(
        "4e an earlier row that grows after Cmd+A keeps its selected length",
        selected.as_deref() == Some("the question\n\npartial answer\n\nclosing words")
            && after == selected,
        format!("selection {selected:?} -> {after:?}"),
    )
}

fn check_clearing(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(
        vec![
            sample::user("clear this selection"),
            sample::assistant("afterward"),
        ],
        None,
    )?;
    let from = app.text_point("clear")?;
    let to = app.after_text_point("afterward")?;
    app.drag_between(from, to);
    app.press("escape")?;
    let selected = app.selected_transcript_text()?;
    require(
        "5a Escape clears transcript selection",
        selected.is_none(),
        format!("got {selected:?}"),
    )?;
    let from = app.text_point("clear")?;
    let to = app.after_text_point("afterward")?;
    app.drag_between(from, to);
    app.type_in_composer("draft");
    let still_selected = app.selected_transcript_text()?;
    require(
        "5b selection remains before clicking the composer",
        still_selected.is_some(),
        format!("got {still_selected:?}"),
    )?;
    let composer = app
        .composer_probe()
        .ok_or_else(|| anyhow!("check 5b: composer has not painted"))?;
    app.click_point(composer.bounds.center());
    let selected = app.selected_transcript_text()?;
    require(
        "5b clicking the composer clears transcript selection",
        selected.is_none(),
        format!("got {selected:?}"),
    )
}

fn check_links(app: &mut HeadlessApp, _session: SessionId) -> Result<()> {
    let opened: Opened = Rc::default();
    app.cx
        .update(|cx| set_opener(cx, RecordingOpener(Rc::clone(&opened))));
    app.open_transcript(
        vec![sample::assistant(
            "Read [design notes](https://example.com/design) and keep reading.",
        )],
        None,
    )?;
    let design = app.text_point("design")?;
    app.click_point(design);
    require(
        "6a clicking a link opens its address",
        opened.borrow().as_slice() == ["https://example.com/design"],
        format!("opener requests: {:?}", opened.borrow()),
    )?;
    let design = app.text_point("design")?;
    let notes = app.after_text_point("notes")?;
    app.drag_between(design, notes);
    let selected = app.selected_transcript_text()?;
    require(
        "6b a drag that stays inside a link selects its own text",
        selected
            .as_deref()
            .is_some_and(|text| text.contains("design") && text.contains("notes")),
        format!("selected {selected:?}"),
    )?;
    require(
        "6b dragging inside a link opens nothing",
        opened.borrow().as_slice() == ["https://example.com/design"],
        format!("opener requests: {:?}", opened.borrow()),
    )?;
    let design = app.text_point("design")?;
    let keep = app.text_point("keep")?;
    app.drag_between(design, keep);
    require(
        "6c a drag leaving a link opens nothing",
        opened.borrow().as_slice() == ["https://example.com/design"],
        format!("opener requests: {:?}", opened.borrow()),
    )
}

fn check_row_clicks_and_drags(app: &mut HeadlessApp, _session: SessionId) -> Result<()> {
    let tool = sample::tool(
        ToolKind::Execute,
        "Bash",
        "echo a deliberately long command",
        ToolStatus::Completed,
        Some("command output\n"),
    );
    let tool_id = tool.id;
    app.open_transcript(
        vec![tool.clone(), sample::assistant("after the tool")],
        None,
    )?;
    let before = app.item_height(0)?;
    let bash = app.text_point("Bash")?;
    app.click_point(bash);
    let after = app.item_height(0)?;
    require(
        "7a a click toggles a tool row open",
        after > before,
        format!("tool row height stayed {before:?} -> {after:?}"),
    )?;

    app.open_transcript(vec![tool, sample::assistant("after the tool")], None)?;
    let before = app.item_height(0)?;
    let bash = app.text_point("Bash")?;
    let after_tool = app.text_point("after the tool")?;
    app.drag_between(bash, after_tool);
    let after = app.item_height(0)?;
    let selected = app.selected_transcript_text()?;
    require(
        "7b a drag from a closed tool row selects without opening it",
        after == before && selected.is_some(),
        format!("height {before:?} -> {after:?}, selection {selected:?}, row {tool_id}"),
    )?;

    app.open_transcript(sample::turns(), None)?;
    let before_count = app.item_count()?;
    let summary = app.text_point("Read")?;
    app.click_point(summary);
    let after_count = app.item_count()?;
    require(
        "7c a click expands a collapsed turn summary",
        after_count > before_count,
        format!("row count stayed {before_count} -> {after_count}"),
    )?;

    app.open_transcript(sample::turns(), None)?;
    let before_count = app.item_count()?;
    let from = app.text_point("Read")?;
    let to = app.text_point("Edit")?;
    app.drag_between(from, to);
    let after_count = app.item_count()?;
    let selected = app.selected_transcript_text()?;
    require(
        "7d a drag from a collapsed turn summary selects without expanding it",
        after_count == before_count && selected.is_some(),
        format!("row count {before_count} -> {after_count}, selection {selected:?}"),
    )?;

    let long_text = (0..40)
        .map(|line| format!("long user line {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    app.open_transcript(vec![sample::user(&long_text)], None)?;
    let row = 0;
    let before = app.item_height(row)?;
    let more = app.user_more_point("long user line 0")?;
    app.click_point(more);
    let after = app.item_height(row)?;
    require(
        "7e a click on Show more expands a long user message",
        after > before,
        format!("user row height stayed {before:?} -> {after:?}"),
    )?;

    app.open_transcript(vec![sample::user(&long_text)], None)?;
    let before = app.item_height(row)?;
    let more = app.user_more_point("long user line 0")?;
    let destination = app.text_point("long user line 0")?;
    app.drag_between(more, destination);
    let after = app.item_height(row)?;
    let selected = app.selected_transcript_text()?;
    require(
        "7f a drag from Show more selects without expanding the long user message",
        after == before && selected.is_some(),
        format!("user row height {before:?} -> {after:?}, selection {selected:?}"),
    )
}

fn check_scroll_preserves_selection(app: &mut HeadlessApp) -> Result<()> {
    let items: Vec<_> = (0..25)
        .map(|index| {
            if index % 2 == 0 {
                sample::user(&format!("scroll row {index}"))
            } else {
                sample::assistant(&format!("scroll row {index}"))
            }
        })
        .collect();
    app.open_transcript(items, None)?;
    let from = app.text_point("scroll row 22")?;
    let to = app.after_text_point("scroll row 23")?;
    app.drag_between(from, to);
    let selected = app.selected_transcript_text()?;
    require(
        "8a select across two transcript rows",
        selected.is_some(),
        format!("got {selected:?}"),
    )?;
    let viewport = app.list_viewport()?;
    app.wheel(viewport.center(), 100_000.);
    let out_of_view =
        app.drawn_run("scroll row 22").is_err() && app.drawn_run("scroll row 23").is_err();
    let after_up = app.selected_transcript_text()?;
    require(
        "8b scrolling selected rows out of view preserves the selection",
        out_of_view && after_up == selected,
        format!("out of view: {out_of_view}, selection {after_up:?}, expected {selected:?}"),
    )?;
    let viewport = app.list_viewport()?;
    app.wheel(viewport.center(), -100_000.);
    let visible_again =
        app.drawn_run("scroll row 22").is_ok() && app.drawn_run("scroll row 23").is_ok();
    let after_back = app.selected_transcript_text()?;
    require(
        "8c scrolling back preserves the selection",
        visible_again && after_back == selected,
        format!("visible again: {visible_again}, selection {after_back:?}, expected {selected:?}"),
    )
}

fn check_streaming_preserves_selection(app: &mut HeadlessApp, session: SessionId) -> Result<()> {
    let last = sample::assistant("the last message is still streaming");
    let last_id = last.id;
    app.open_transcript(
        vec![
            sample::user("fixed earlier text"),
            sample::assistant("middle text"),
            last,
        ],
        None,
    )?;
    let from = app.text_point("fixed")?;
    let to = app.after_text_point("earlier")?;
    app.drag_between(from, to);
    let before = app.selected_transcript_text()?;
    app.deliver(
        session,
        vec![
            sample::upsert(session, 10, sample::user("a later appended row")),
            sample::delta(session, last_id, " plus a streamed delta"),
        ],
    );
    app.settle();
    let after = app.selected_transcript_text()?;
    require(
        "9 streaming rows and deltas leave an earlier selection unchanged",
        before.is_some() && after == before,
        format!("selection {before:?} -> {after:?}"),
    )
}

fn check_auto_scroll_and_idle(app: &mut HeadlessApp) -> Result<()> {
    let items: Vec<_> = (0..50)
        .map(|index| sample::assistant(&format!("autoscroll row {index}")))
        .collect();
    app.open_transcript(items, None)?;
    let viewport = app.list_viewport()?;
    app.wheel(viewport.center(), 100_000.);
    let top_before = app.list_top()?;
    let visible_last_before = (0..app.item_count()?)
        .filter_map(|row| {
            let bounds = app.row_bounds(row).ok()?;
            (bounds.bottom() > viewport.top() && bounds.top() < viewport.bottom()).then_some(row)
        })
        .max()
        .ok_or_else(|| anyhow!("check 10a: no transcript rows were visible at the start"))?;
    let start = app.text_point("autoscroll row 0")?;
    let viewport = app.list_viewport()?;
    let below = point(viewport.center().x, viewport.bottom() + px(2.));
    app.mouse_down_at(start, Modifiers::default(), 1);
    app.mouse_move_at(below, Some(MouseButton::Left));
    let head_before = app
        .selection_ends()?
        .map(|ends| ends.end.ix)
        .ok_or_else(|| anyhow!("check 10a: pointer move made no selection"))?;
    for _ in 0..32 {
        app.advance(Duration::from_millis(16));
    }
    let head_after = app
        .selection_ends()?
        .map(|ends| ends.end.ix)
        .ok_or_else(|| anyhow!("check 10a: selection disappeared during auto-scroll"))?;
    let top_after_scroll = app.list_top()?;
    let moved_past = head_after > visible_last_before;
    require(
        "10a a held drag auto-scrolls past the initially visible rows",
        top_after_scroll != top_before && moved_past,
        format!(
            "list top {top_before:?} -> {top_after_scroll:?}; selection head {head_before} -> {head_after}, initially visible through row {visible_last_before}"
        ),
    )?;
    app.mouse_up_at(below);
    let top_after_release = app.list_top()?;
    let frames_after_release = app.summary().frame.n;
    for _ in 0..60 {
        app.advance_unpainted(Duration::from_millis(50));
    }
    let frames_later = app.summary().frame.n;
    let top_later = app.list_top()?;
    require(
        "10b auto-scroll stops at release and leaves no idle frames",
        top_later == top_after_release
            && frames_later == frames_after_release
            && app.selection_pending_frames() == 0,
        format!(
            "top {top_after_release:?} -> {top_later:?}, frames {frames_after_release} -> {frames_later}"
        ),
    )?;
    app.press("escape")?;
    let frames_after_escape = app.summary().frame.n;
    for _ in 0..60 {
        app.advance_unpainted(Duration::from_millis(50));
    }
    require(
        "10c clearing selection leaves no idle frames",
        app.selected_transcript_text()?.is_none()
            && app.summary().frame.n == frames_after_escape
            && app.selection_pending_frames() == 0,
        format!(
            "frames after Escape: {} -> {}",
            frames_after_escape,
            app.summary().frame.n
        ),
    )
}

fn check_pinned_copy_and_jump(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(sample::turns(), None)?;
    let heads = app.tool_heads();
    let [_, (long_row, _), ..] = heads.as_slice() else {
        bail!("check 11a: expected collapsed turns with at least two heads, got {heads:?}");
    };
    let view = app.selection_session_view()?;
    view.update(&mut app.cx, |view, _| {
        view.list().scroll_to(ListOffset {
            item_ix: *long_row + 4,
            offset_in_item: px(0.),
        });
    });
    app.settle();
    let pinned = app.transcript_pinned()?;
    require(
        "11a a user message is pinned at the transcript top",
        pinned.is_some_and(|pin| pin.head == *long_row),
        format!("pinned message is {pinned:?}"),
    )?;
    let viewport = app.list_viewport()?;
    let pin_at = point(viewport.center().x, viewport.top() + px(44.));
    app.drag_between(pin_at, pin_at + point(px(35.), px(0.)));
    let selected = app.selected_transcript_text()?;
    require(
        "11b dragging from the pinned copy selects nothing",
        selected.is_none(),
        format!("got {selected:?}"),
    )?;
    app.click_point(pin_at);
    let top = app.list_top()?;
    require(
        "11c clicking the pinned copy scrolls to its message",
        top.item_ix == *long_row,
        format!("list top is {top:?}, expected row {long_row}"),
    )?;

    let items: Vec<_> = (0..30)
        .map(|index| sample::assistant(&format!("jump row {index}")))
        .collect();
    app.open_transcript(items, None)?;
    let viewport = app.list_viewport()?;
    app.wheel(viewport.center(), 100_000.);
    require(
        "11d scrolling away from the tail shows Jump to latest",
        app.jump_visible()?,
        "jump button is not visible",
    )?;
    let viewport = app.list_viewport()?;
    let jump = point(viewport.center().x, viewport.bottom() - px(32.));
    app.mouse_down_at(jump, Modifiers::default(), 1);
    let selected = app.selected_transcript_text()?;
    require(
        "11e pressing Jump to latest starts no selection",
        selected.is_none(),
        format!("got {selected:?}"),
    )?;
    app.mouse_up_at(jump);
    app.click_point(jump);
    require(
        "11f clicking Jump to latest returns to the tail",
        !app.jump_visible()?,
        "jump button is still visible",
    )
}

fn check_composer_typing(app: &mut HeadlessApp) -> Result<()> {
    app.open_transcript(
        vec![
            sample::user("transcript text for selection"),
            sample::assistant("later text"),
        ],
        None,
    )?;
    app.type_in_composer("hello");
    let from = app.text_point("transcript")?;
    let to = app.after_text_point("selection")?;
    app.drag_between(from, to);
    require(
        "12a a transcript drag takes keyboard focus",
        app.transcript_focused()?,
        "transcript does not have focus",
    )?;
    app.press("x")?;
    let text = app.transcript_composer_text()?;
    require(
        "12b typing with transcript focus inserts once into composer",
        text == "hellox",
        format!("composer text is {text:?}"),
    )?;
    require(
        "12c typing returns focus to composer",
        app.composer_focused(),
        "composer does not have focus",
    )
}

fn render_selection_shots(
    app: &mut HeadlessApp,
    session: SessionId,
    dir: &Path,
) -> Result<Vec<PathBuf>> {
    // A live turn exposes its tool calls as rows; an idle turn folds them into
    // the user message's summary row, which is not a distinct selection row.
    app.set_session_state(
        session,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    app.open_transcript(
        vec![
            sample::user("The user bubble starts this selection."),
            sample::assistant(
                "A markdown paragraph with `inline code` and [a link](https://example.com).\n\n```rust\nlet answer = 42;\n```\n\n| Key | Value |\n| --- | --- |\n| alpha | beta |\n\nThe table is followed by this paragraph.",
            ),
            sample::tool(
                ToolKind::Execute,
                "Bash",
                "echo finish",
                ToolStatus::Completed,
                Some("finished"),
            ),
        ],
        None,
    )?;
    // A run with a link is wrapped differently from plain text; both start at the
    // message's left edge (a wrapper once offset its link text by its own origin).
    let linked = app.drawn_run("inline code")?.0.bounds();
    let plain = app.drawn_run("The table is followed")?.0.bounds();
    require(
        "13 a paragraph with a link starts where a plain paragraph does",
        (linked.left() - plain.left()).abs() < px(0.5),
        format!("linked {linked:?}, plain {plain:?}"),
    )?;
    let highlight_probe = app.text_point("user bubble")? + point(px(-1.), px(0.));
    let unselected_pixel = app.pixel_at(highlight_probe)?;
    let from = app.text_point("user bubble")?;
    let to = app.after_text_point("Bash")?;
    app.drag_between(from, to);
    let selected_pixel = app.pixel_at(highlight_probe)?;
    let selection = app.selected_transcript_text()?;
    let ends = app.selection_ends()?;
    let runs = app.selection_session_view()?.read_with(&app.cx, |view, _| {
        view.transcript_hits()
            .runs()
            .into_iter()
            .map(|(key, layout, _)| (key, layout.text().clone()))
            .collect::<Vec<_>>()
    });
    require(
        "13 selection screenshot spans user, markdown, code, table and tool row",
        selection.as_deref().is_some_and(|text| {
            text.contains("user bubble")
                && text.contains("inline code")
                && text.contains("a link")
                && text.contains("let answer = 42;")
                && text.contains("alpha\tbeta")
                && text.contains("Bash")
        }),
        format!("selection is {selection:?}; ends {ends:?}; painted runs {runs:?}"),
    )?;
    require(
        "13a the selected glyph highlight is painted",
        selected_pixel != unselected_pixel,
        format!(
            "pixel at {highlight_probe:?} was {unselected_pixel:?} unselected and {selected_pixel:?} selected"
        ),
    )?;
    let mut written = Vec::new();
    for (name, light) in [("dark", false), ("light", true)] {
        if app.is_light() != light {
            app.toggle_theme();
        }
        let path = dir.join(format!("transcript-selection-{name}.png"));
        app.screenshot(&path)?;
        written.push(path);
    }
    Ok(written)
}

fn render_tool_steps_shot(app: &mut HeadlessApp, dir: &Path) -> Result<PathBuf> {
    app.open_transcript(
        vec![
            sample::tool(
                ToolKind::Read,
                "Read",
                "src/first.rs",
                ToolStatus::Completed,
                Some("first output"),
            ),
            sample::tool(
                ToolKind::Execute,
                "Bash",
                "cargo test",
                ToolStatus::Completed,
                Some("tests passed"),
            ),
            sample::tool(
                ToolKind::Edit,
                "Edit",
                "src/third.rs",
                ToolStatus::Completed,
                Some("file updated"),
            ),
        ],
        None,
    )?;
    let from = app.text_point("Read")?;
    let to = app.after_text_point("Edit")?;
    app.drag_between(from, to);
    let selected = app.selected_transcript_text()?;
    require(
        "13b steps screenshot selects across tool rows",
        selected.as_deref().is_some_and(|text| {
            text.contains("Read") && text.contains("Bash") && text.contains("Edit")
        }),
        format!("selection is {selected:?}"),
    )?;
    let path = dir.join("transcript-selection-steps-dark.png");
    app.screenshot(&path)?;
    Ok(path)
}
