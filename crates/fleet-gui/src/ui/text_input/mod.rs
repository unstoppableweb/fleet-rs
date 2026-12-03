//! `TextInput`: the one text field, single or multi-line.
//!
//! GPUI ships no text input, and Zed's editor is GPL, so this is the minimal
//! piece ported from GPUI's `examples/input.rs` (Apache-2.0) and extended to
//! what fleet needs: wrapped multi-line text that grows with its content,
//! selection by mouse, double and triple click, word and line movement and
//! deletion, vertical movement with a sticky column, clipboard, IME
//! composition, and Enter-to-submit (Shift+Enter for a newline).
//!
//! The editing itself is [`EditBuffer`] (pure, tested); this file is the
//! GPUI glue: actions, the platform input handler, and the element that
//! shapes, paints and hit-tests the text.
//!
//! At a soft wrap one byte offset is both the end of a row and the start of the
//! next; the caret's affinity says which it is drawn on (see `geometry`). A drag
//! that starts in the input follows the pointer until the button is released,
//! and scrolls the text while the pointer is above or below it.
//!
//! The view moves on its own only when asked: an edit, a move of the caret or
//! selection, or the field gaining the keyboard shows the caret. A wheel or
//! trackpad scroll is kept by the next layout (see `scroll_for_layout`).
//!
//! Not supported: undo/redo, drag-and-drop of text, spellcheck, bidirectional
//! caret movement, and horizontal scrolling (long lines wrap).

mod buffer;
mod geometry;

use std::ops::Range;
use std::time::Duration;

use gpui::{
    App, AvailableSpace, Bounds, ClipboardItem, ContentMask, Context, CursorStyle, DispatchPhase,
    ElementId, ElementInputHandler, Entity, EntityInputHandler, EventEmitter, FocusHandle,
    Focusable, GlobalElementId, InspectorElementId, InteractiveElement as _, IntoElement,
    KeyBinding, LayoutId, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent,
    ParentElement as _, Pixels, Point, Render, ScrollEvent, SharedString, Style, Styled as _, Task,
    TextAlign, TextRun, UTF16Selection, UnderlineStyle, Window, WrappedLine, actions, div, fill,
    point, px, relative, size,
};
use smallvec::SmallVec;

pub use buffer::EditBuffer;
use geometry::{
    Affinity, Beyond, VisualRow, autoscroll_step, beyond, caret_row, drag_target_y, row_end,
    row_index, row_start, scroll_for_layout, selection_spans, x_in_row,
};

use crate::theme::Theme;

actions!(
    text_input,
    [
        Backspace,
        Delete,
        DeleteWordLeft,
        DeleteWordRight,
        Left,
        Right,
        Up,
        Down,
        WordLeft,
        WordRight,
        SelectLeft,
        SelectRight,
        SelectUp,
        SelectDown,
        SelectWordLeft,
        SelectWordRight,
        SelectAll,
        Home,
        End,
        SelectHome,
        SelectEnd,
        DocStart,
        DocEnd,
        SelectDocStart,
        SelectDocEnd,
        Paste,
        Cut,
        Copy,
        Enter,
        Newline,
        Submit,
        Cancel,
    ]
);

/// How often the text scrolls while a drag is held above or below the input.
const AUTOSCROLL_TICK: Duration = Duration::from_millis(33);

/// Key context of a focused text input.
pub const CONTEXT: &str = "TextInput";

/// Key context of a focused text input with a typeahead list open over it:
/// both identifiers, so bindings keyed on `TextInput && typeahead` apply and
/// plain `TextInput` ones still do.
pub const TYPEAHEAD_CONTEXT: &str = "TextInput typeahead";

/// Registers the editing key bindings.
pub fn bind_keys(cx: &mut App) {
    let c = Some(CONTEXT);
    cx.bind_keys([
        KeyBinding::new("backspace", Backspace, c),
        KeyBinding::new("delete", Delete, c),
        KeyBinding::new("left", Left, c),
        KeyBinding::new("right", Right, c),
        KeyBinding::new("up", Up, c),
        KeyBinding::new("down", Down, c),
        KeyBinding::new("shift-left", SelectLeft, c),
        KeyBinding::new("shift-right", SelectRight, c),
        KeyBinding::new("shift-up", SelectUp, c),
        KeyBinding::new("shift-down", SelectDown, c),
        KeyBinding::new("home", Home, c),
        KeyBinding::new("end", End, c),
        KeyBinding::new("shift-home", SelectHome, c),
        KeyBinding::new("shift-end", SelectEnd, c),
        KeyBinding::new("enter", Enter, c),
        KeyBinding::new("shift-enter", Newline, c),
        KeyBinding::new("escape", Cancel, c),
    ]);
    #[cfg(target_os = "macos")]
    cx.bind_keys([
        KeyBinding::new("alt-backspace", DeleteWordLeft, c),
        KeyBinding::new("alt-delete", DeleteWordRight, c),
        KeyBinding::new("alt-left", WordLeft, c),
        KeyBinding::new("alt-right", WordRight, c),
        KeyBinding::new("shift-alt-left", SelectWordLeft, c),
        KeyBinding::new("shift-alt-right", SelectWordRight, c),
        KeyBinding::new("cmd-left", Home, c),
        KeyBinding::new("cmd-right", End, c),
        KeyBinding::new("shift-cmd-left", SelectHome, c),
        KeyBinding::new("shift-cmd-right", SelectEnd, c),
        KeyBinding::new("cmd-up", DocStart, c),
        KeyBinding::new("cmd-down", DocEnd, c),
        KeyBinding::new("shift-cmd-up", SelectDocStart, c),
        KeyBinding::new("shift-cmd-down", SelectDocEnd, c),
        KeyBinding::new("cmd-a", SelectAll, c),
        KeyBinding::new("cmd-c", Copy, c),
        KeyBinding::new("cmd-x", Cut, c),
        KeyBinding::new("cmd-v", Paste, c),
        KeyBinding::new("cmd-enter", Submit, c),
        KeyBinding::new("ctrl-a", Home, c),
        KeyBinding::new("ctrl-e", End, c),
    ]);
    #[cfg(not(target_os = "macos"))]
    cx.bind_keys([
        KeyBinding::new("ctrl-backspace", DeleteWordLeft, c),
        KeyBinding::new("ctrl-delete", DeleteWordRight, c),
        KeyBinding::new("ctrl-left", WordLeft, c),
        KeyBinding::new("ctrl-right", WordRight, c),
        KeyBinding::new("shift-ctrl-left", SelectWordLeft, c),
        KeyBinding::new("shift-ctrl-right", SelectWordRight, c),
        KeyBinding::new("ctrl-home", DocStart, c),
        KeyBinding::new("ctrl-end", DocEnd, c),
        KeyBinding::new("ctrl-a", SelectAll, c),
        KeyBinding::new("ctrl-c", Copy, c),
        KeyBinding::new("ctrl-x", Cut, c),
        KeyBinding::new("ctrl-v", Paste, c),
        KeyBinding::new("ctrl-enter", Submit, c),
    ]);
}

/// What a [`TextInput`] tells its owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextInputEvent {
    /// The text changed.
    Changed,
    /// The user asked to send (Enter, or Cmd/Ctrl+Enter).
    Submit,
    /// The user pressed Escape.
    Cancel,
}

/// What a [`TextInput`] showed in its last frame (headless checks only).
#[cfg(feature = "headless")]
#[derive(Debug, Clone)]
pub struct Probe {
    /// The element's bounds in the window.
    pub bounds: Bounds<Pixels>,
    /// The height of one visual row.
    pub line_height: Pixels,
    /// How far the text is scrolled up inside the bounds.
    pub scroll_y: Pixels,
    /// The selected byte range (empty for a caret).
    pub selection: Range<usize>,
    /// Whether the caret is the start of the selection (selected right to left).
    pub reversed: bool,
    /// The selected text, as copy would put it on the clipboard.
    pub selected_text: String,
    /// The painted selection rectangles, in window coordinates.
    pub painted: Vec<Bounds<Pixels>>,
    /// The byte range of every visual row, top to bottom.
    pub rows: Vec<Range<usize>>,
    /// The painted caret, in window coordinates (none for a selection or
    /// while unfocused).
    pub caret: Option<Bounds<Pixels>>,
    /// A drag that started in the input is in progress.
    pub dragging: bool,
    /// The auto-scroll timer is running.
    pub autoscrolling: bool,
}

/// A shaped copy of the text, with the geometry the input needs.
struct Shaped {
    lines: SmallVec<[WrappedLine; 1]>,
    /// Byte offset where each paragraph starts.
    starts: Vec<usize>,
    line_height: Pixels,
}

impl Shaped {
    fn new(
        text: &SharedString,
        runs: &[TextRun],
        font_size: Pixels,
        line_height: Pixels,
        wrap: Option<Pixels>,
        window: &Window,
    ) -> Self {
        let lines = window
            .text_system()
            .shape_text(text.clone(), font_size, runs, wrap, None)
            .unwrap_or_default();
        let mut starts = Vec::with_capacity(lines.len());
        let mut at = 0;
        for paragraph in text.split('\n') {
            starts.push(at);
            at += paragraph.len() + 1;
        }
        Self {
            lines,
            starts,
            line_height,
        }
    }

    fn rows_of(line: &WrappedLine) -> usize {
        line.wrap_boundaries().len() + 1
    }

    fn total_rows(&self) -> usize {
        self.lines.iter().map(Self::rows_of).sum::<usize>().max(1)
    }

    fn height(&self) -> Pixels {
        self.line_height * self.total_rows()
    }

    fn paragraph_of(&self, offset: usize) -> usize {
        self.starts
            .partition_point(|&s| s <= offset)
            .saturating_sub(1)
            .min(self.lines.len().saturating_sub(1))
    }

    fn top_of(&self, paragraph: usize) -> Pixels {
        self.line_height
            * self.lines[..paragraph]
                .iter()
                .map(Self::rows_of)
                .sum::<usize>()
    }

    /// Where the caret for byte `offset` sits, relative to the text origin.
    fn position_for_index(&self, offset: usize) -> Point<Pixels> {
        if self.lines.is_empty() {
            return point(px(0.), px(0.));
        }
        let p = self.paragraph_of(offset);
        let local = offset
            .saturating_sub(self.starts[p])
            .min(self.lines[p].len());
        let top = self.top_of(p);
        let at = self.lines[p]
            .position_for_index(local, self.line_height)
            .unwrap_or_else(|| point(self.lines[p].width(), px(0.)));
        point(at.x, top + at.y)
    }

    /// Where the caret for byte `offset` with `affinity` sits, relative to
    /// the text origin. At a soft wrap, downstream is x 0 of the row below,
    /// where GPUI would put it at the end of the row above.
    fn caret_position(&self, offset: usize, affinity: Affinity) -> Point<Pixels> {
        let at = self.position_for_index(offset);
        if affinity == Affinity::Upstream {
            return at;
        }
        let rows = self.visual_rows();
        let row = caret_row(&rows, offset, affinity);
        let Some(r) = rows.get(row) else {
            return at;
        };
        let measure = |o| self.position_for_index(o).x;
        point(
            x_in_row(offset, r.range.start, measure),
            self.line_height * row,
        )
    }

    /// The byte offset nearest to `at`, relative to the text origin, and the
    /// side of a soft wrap the caret belongs on there: downstream when `at`
    /// is on the row the offset starts.
    fn hit(&self, at: Point<Pixels>, text_len: usize) -> Hit {
        let upstream = |offset| Hit {
            offset,
            affinity: Affinity::Upstream,
        };
        if self.lines.is_empty() || at.y < px(0.) {
            return upstream(0);
        }
        if at.y >= self.height() {
            return upstream(text_len);
        }
        let mut top = px(0.);
        for (p, line) in self.lines.iter().enumerate() {
            let height = self.line_height * Self::rows_of(line);
            if at.y < top + height {
                let y = at.y - top;
                let local = line
                    .closest_index_for_position(point(at.x.max(px(0.)), y), self.line_height)
                    .unwrap_or_else(|nearest| nearest);
                // The first row of a paragraph starts at 0, which has no row
                // above to be confused with.
                let row = row_index(y, self.line_height);
                let starts_row = row > 0 && wrap_starts(line).nth(row - 1) == Some(local);
                return Hit {
                    offset: self.starts[p] + local,
                    affinity: if starts_row {
                        Affinity::Downstream
                    } else {
                        Affinity::Upstream
                    },
                };
            }
            top += height;
        }
        upstream(text_len)
    }

    /// Every visual row, top to bottom (row `n` is at `line_height * n`).
    fn visual_rows(&self) -> Vec<VisualRow> {
        let paragraphs = self.lines.len();
        let mut rows = Vec::with_capacity(self.total_rows());
        for (p, line) in self.lines.iter().enumerate() {
            let start = self.starts[p];
            let mut breaks = vec![0];
            breaks.extend(wrap_starts(line));
            breaks.push(line.len());
            let last = breaks.len() - 2;
            rows.extend(breaks.windows(2).enumerate().map(|(row, w)| VisualRow {
                range: start + w[0]..start + w[1],
                soft_wrapped: row < last,
                newline: row == last && p + 1 < paragraphs,
            }));
        }
        rows
    }
}

/// A byte offset in the text and which side of a soft wrap its caret is on.
#[derive(Debug, Clone, Copy)]
struct Hit {
    offset: usize,
    affinity: Affinity,
}

/// Where each row after the first of `line` starts, as a byte offset into the
/// paragraph.
fn wrap_starts(line: &WrappedLine) -> impl Iterator<Item = usize> + '_ {
    line.wrap_boundaries().iter().filter_map(|b| {
        line.runs()
            .get(b.run_ix)
            .and_then(|r| r.glyphs.get(b.glyph_ix))
            .map(|glyph| glyph.index)
    })
}

/// A selection drag that started in the input.
struct Drag {
    /// Where the pointer last was, in window coordinates. It may be outside
    /// the input: the drag follows it until the button is released.
    pointer: Point<Pixels>,
    /// Scrolls the text while the pointer is above or below the input;
    /// dropping it stops the timer.
    autoscroll: Option<Task<()>>,
}

/// A text field. See the module docs.
pub struct TextInput {
    focus: FocusHandle,
    buffer: EditBuffer,
    placeholder: SharedString,
    multiline: bool,
    /// Kept to one line whatever `multiline` says (a question's single-line answer).
    one_line: bool,
    enter_submits: bool,
    rows: (usize, usize),
    disabled: bool,
    /// A secret: drawn as one `*` per byte (so every offset of the text is an
    /// offset of what is drawn), never copied or cut, and never handed to the
    /// platform's text services in clear.
    masked: bool,
    shaped: Option<Shaped>,
    bounds: Option<Bounds<Pixels>>,
    scroll_y: Pixels,
    goal_x: Option<Pixels>,
    /// Which side of a soft wrap the caret is on, when its offset is both the
    /// end of one row and the start of the next.
    affinity: Affinity,
    drag: Option<Drag>,
    /// The caret is brought into view by the next layout: the text was edited,
    /// the caret or selection moved, or the field gained the keyboard. A wheel
    /// scroll does not set it, so the offset it set stands.
    reveal: bool,
    /// The field had the keyboard when it was last laid out (gaining it shows
    /// the caret).
    was_focused: bool,
    /// A typeahead list is open over this input: the key context gains
    /// `typeahead`, which is what the typeahead's bindings are keyed on.
    typeahead: bool,
    /// The selection rectangles of the last frame, in window coordinates (the
    /// headless checks compare them with what is selected).
    #[cfg(feature = "headless")]
    painted_selection: Vec<Bounds<Pixels>>,
    /// The caret rectangle of the last frame, in window coordinates.
    #[cfg(feature = "headless")]
    painted_caret: Option<Bounds<Pixels>>,
}

impl EventEmitter<TextInputEvent> for TextInput {}

impl Focusable for TextInput {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl std::fmt::Debug for TextInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TextInput")
            .field("len", &self.buffer.text().len())
            .field("multiline", &self.multiline)
            .finish_non_exhaustive()
    }
}

impl TextInput {
    /// A one-line field: Enter submits.
    pub fn single_line(cx: &mut Context<'_, Self>) -> Self {
        Self::build(false, cx)
    }

    /// A wrapping field that grows from one row to `max_rows`; Enter submits and
    /// Shift+Enter inserts a newline.
    pub fn multi_line(max_rows: usize, cx: &mut Context<'_, Self>) -> Self {
        let mut input = Self::build(true, cx);
        input.rows = (1, max_rows.max(1));
        input
    }

    fn build(multiline: bool, cx: &mut Context<'_, Self>) -> Self {
        Self {
            focus: cx.focus_handle(),
            buffer: EditBuffer::new(),
            placeholder: SharedString::default(),
            multiline,
            one_line: false,
            enter_submits: true,
            rows: (1, 1),
            disabled: false,
            masked: false,
            shaped: None,
            bounds: None,
            scroll_y: px(0.),
            goal_x: None,
            affinity: Affinity::default(),
            drag: None,
            typeahead: false,
            reveal: false,
            was_focused: false,
            #[cfg(feature = "headless")]
            painted_selection: Vec::new(),
            #[cfg(feature = "headless")]
            painted_caret: None,
        }
    }

    /// What the last frame showed, for the headless checks.
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn probe(&self) -> Option<Probe> {
        let shaped = self.shaped.as_ref()?;
        Some(Probe {
            bounds: self.bounds?,
            line_height: shaped.line_height,
            scroll_y: self.scroll_y,
            selection: self.buffer.selection(),
            reversed: self.buffer.reversed(),
            selected_text: self.buffer.selected_text().to_owned(),
            painted: self.painted_selection.clone(),
            rows: shaped.visual_rows().into_iter().map(|r| r.range).collect(),
            caret: self.painted_caret,
            dragging: self.drag.is_some(),
            autoscrolling: self.drag.as_ref().is_some_and(|d| d.autoscroll.is_some()),
        })
    }

    /// Tells the input a typeahead list is open (or closed) over it. While
    /// open the key context is `TextInput typeahead`, so the typeahead's
    /// bindings (arrows, Enter, Tab, Escape) win over the input's own; with
    /// no listener for them they fall through to the input.
    pub fn set_typeahead(&mut self, open: bool, cx: &mut Context<'_, Self>) {
        if self.typeahead != open {
            self.typeahead = open;
            cx.notify();
        }
    }

    /// Whether a typeahead list is open over this input.
    #[must_use]
    pub const fn is_typeahead_open(&self) -> bool {
        self.typeahead
    }

    /// The caret's byte offset (the moving end of the selection).
    #[must_use]
    pub fn cursor(&self) -> usize {
        self.buffer.cursor()
    }

    /// The selection's anchor (the end that stays put) and its caret, as byte
    /// offsets. Equal when nothing is selected.
    #[must_use]
    pub fn anchor_and_cursor(&self) -> (usize, usize) {
        let range = self.buffer.selection();
        if self.buffer.reversed() {
            (range.end, range.start)
        } else {
            (range.start, range.end)
        }
    }

    /// Selects from `anchor` to `cursor` (byte offsets into the current text),
    /// as a drag would: restores what [`Self::anchor_and_cursor`] reported.
    pub fn select_between(&mut self, anchor: usize, cursor: usize, cx: &mut Context<'_, Self>) {
        self.buffer.move_to(anchor, false);
        self.buffer.move_to(cursor, true);
        self.reveal = true;
        self.goal_x = None;
        cx.notify();
    }

    /// Whether nothing is selected (the selection is a caret).
    #[must_use]
    pub const fn is_caret(&self) -> bool {
        self.buffer.is_caret()
    }

    /// Whether the input is disabled (it ignores typing).
    #[must_use]
    pub const fn is_disabled(&self) -> bool {
        self.disabled
    }

    /// The text's window bounds as last painted (what IME candidate windows are placed
    /// against); `None` before the first paint.
    #[must_use]
    pub const fn painted_bounds(&self) -> Option<Bounds<Pixels>> {
        self.bounds
    }

    /// Whether an IME composition is in progress (its keys are the IME's).
    #[must_use]
    pub fn is_composing(&self) -> bool {
        self.buffer.marked().is_some()
    }

    /// Replaces the byte `range` with `text`, puts the caret after it and
    /// tells the owner (`Changed`), as typing would. Ignored when disabled.
    /// `range` must lie on character boundaries.
    pub fn replace_range(
        &mut self,
        range: Range<usize>,
        text: &str,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.edit(window, cx, |b| b.replace(Some(range), text));
    }

    /// Shown while empty.
    pub fn set_placeholder(
        &mut self,
        placeholder: impl Into<SharedString>,
        cx: &mut Context<'_, Self>,
    ) {
        let placeholder = placeholder.into();
        if self.placeholder != placeholder {
            self.placeholder = placeholder;
            cx.notify();
        }
    }

    /// Makes Enter insert a newline (and only Cmd/Ctrl+Enter submit).
    pub const fn set_enter_submits(&mut self, submits: bool) {
        self.enter_submits = submits;
    }

    /// A disabled field shows its text dimmed and ignores input.
    pub fn set_disabled(&mut self, disabled: bool, cx: &mut Context<'_, Self>) {
        if self.disabled != disabled {
            self.disabled = disabled;
            cx.notify();
        }
    }

    /// The text.
    #[must_use]
    pub fn text(&self) -> &str {
        self.buffer.text()
    }

    /// Whether the field is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Replaces the text, putting the caret at its end.
    pub fn set_text(&mut self, text: &str, cx: &mut Context<'_, Self>) {
        self.buffer.set_text(text);
        self.scroll_y = px(0.);
        self.reveal = true;
        self.goal_x = None;
        self.affinity = Affinity::Upstream;
        cx.emit(TextInputEvent::Changed);
        cx.notify();
    }

    /// Empties the field.
    pub fn clear(&mut self, cx: &mut Context<'_, Self>) {
        self.set_text("", cx);
    }

    /// Selects all text.
    pub fn select_all_text(&mut self, cx: &mut Context<'_, Self>) {
        self.buffer.select_all();
        self.reveal = true;
        cx.notify();
    }

    /// Makes the field a secret one: drawn masked, never copied or cut. A
    /// secret is always one line.
    pub fn set_masked(&mut self, masked: bool, cx: &mut Context<'_, Self>) {
        if self.masked != masked {
            self.masked = masked;
            cx.notify();
        }
    }

    /// Keeps the field to one line, whatever it was built as: Enter submits, a
    /// paste's newlines become spaces, and the field does not grow.
    pub fn set_one_line(&mut self, one_line: bool, cx: &mut Context<'_, Self>) {
        if self.one_line != one_line {
            self.one_line = one_line;
            cx.notify();
        }
    }

    /// Whether the field takes newlines and grows with its text.
    const fn is_multiline(&self) -> bool {
        self.multiline && !self.one_line && !self.masked
    }

    /// The rows the field may take: its own limits when it is multi-line, else one.
    const fn row_limits(&self) -> (usize, usize) {
        if self.is_multiline() {
            self.rows
        } else {
            (1, 1)
        }
    }

    fn display(&self) -> SharedString {
        if self.buffer.is_empty() {
            self.placeholder.clone()
        } else if self.masked {
            SharedString::from("*".repeat(self.buffer.text().len()))
        } else {
            SharedString::from(self.buffer.text().to_owned())
        }
    }

    fn changed(&mut self, window: &Window, cx: &mut Context<'_, Self>) {
        self.goal_x = None;
        self.reveal = true;
        // The caret stays with the text before it, where it was typed.
        self.affinity = Affinity::Upstream;
        window.notify_text_input_changed(&self.focus);
        cx.emit(TextInputEvent::Changed);
        cx.notify();
    }

    /// The caret or selection moved: the next layout shows the caret.
    fn moved(&mut self, window: &Window, cx: &mut Context<'_, Self>) {
        self.reveal = true;
        self.selection_moved(window, cx);
    }

    /// The selection changed without asking for the caret to be shown (a drag,
    /// where autoscroll moves the view).
    fn selection_moved(&self, window: &Window, cx: &mut Context<'_, Self>) {
        window.notify_text_selection_changed(&self.focus);
        cx.notify();
    }

    fn edit(
        &mut self,
        window: &Window,
        cx: &mut Context<'_, Self>,
        f: impl FnOnce(&mut EditBuffer),
    ) {
        if self.disabled {
            return;
        }
        f(&mut self.buffer);
        self.changed(window, cx);
    }

    /// Moves the caret with `f`; it ends on the `affinity` side of a soft wrap.
    fn navigate(
        &mut self,
        window: &Window,
        cx: &mut Context<'_, Self>,
        affinity: Affinity,
        f: impl FnOnce(&mut EditBuffer),
    ) {
        self.goal_x = None;
        f(&mut self.buffer);
        self.affinity = affinity;
        self.moved(window, cx);
    }

    /// Home or End on the visual row the caret is drawn on (the logical line
    /// when the text has not been laid out, or the field is one line).
    fn row_edge(&mut self, home: bool, extend: bool, window: &Window, cx: &mut Context<'_, Self>) {
        let rows = match &self.shaped {
            Some(shaped) if self.is_multiline() => shaped.visual_rows(),
            _ => Vec::new(),
        };
        // Home puts the caret before the row's first character, End after its
        // last: at a soft wrap those are the two sides of the same offset.
        let affinity = if home {
            Affinity::Downstream
        } else {
            Affinity::Upstream
        };
        if rows.is_empty() {
            self.navigate(window, cx, affinity, |b| {
                if home {
                    b.home(extend);
                } else {
                    b.end(extend);
                }
            });
            return;
        }
        let cursor = self.buffer.cursor();
        let target = if home {
            row_start(&rows, cursor, self.affinity)
        } else {
            row_end(&rows, cursor, self.affinity)
        };
        self.navigate(window, cx, affinity, |b| b.move_to(target, extend));
    }

    fn vertical(&mut self, dir: i8, extend: bool, window: &Window, cx: &mut Context<'_, Self>) {
        let Some(shaped) = &self.shaped else {
            return;
        };
        let caret = shaped.caret_position(self.buffer.cursor(), self.affinity);
        let x = self.goal_x.unwrap_or(caret.x);
        let y = caret.y + shaped.line_height * f32::from(dir) + shaped.line_height / 2.;
        let len = self.buffer.text().len();
        let hit = if y < px(0.) {
            Hit {
                offset: 0,
                affinity: Affinity::Upstream,
            }
        } else if y >= shaped.height() {
            Hit {
                offset: len,
                affinity: Affinity::Upstream,
            }
        } else {
            shaped.hit(point(x, y), len)
        };
        self.buffer.move_to(hit.offset, extend);
        self.affinity = hit.affinity;
        self.goal_x = Some(x);
        self.moved(window, cx);
    }

    /// The byte offset nearest to a window position (for the IME).
    fn index_at(&self, position: Point<Pixels>) -> usize {
        let (Some(bounds), Some(shaped)) = (&self.bounds, &self.shaped) else {
            return 0;
        };
        let at = point(
            position.x - bounds.left(),
            position.y - bounds.top() + self.scroll_y,
        );
        shaped.hit(at, self.buffer.text().len()).offset
    }

    /// What a pointer at `position` selects up to. Outside the input it is
    /// clamped to the text: the nearest fully visible row while the text can
    /// still scroll that way, else its start or end.
    fn hit_at(&self, position: Point<Pixels>) -> Hit {
        let (Some(bounds), Some(shaped)) = (&self.bounds, &self.shaped) else {
            return Hit {
                offset: 0,
                affinity: Affinity::Upstream,
            };
        };
        let y = drag_target_y(
            position.y - bounds.top(),
            bounds.size.height,
            self.scroll_y,
            shaped.height(),
            shaped.line_height,
        );
        let x = (position.x - bounds.left()).clamp(px(0.), bounds.size.width);
        shaped.hit(point(x, y), self.buffer.text().len())
    }

    /// Which way, if any, a drag with the pointer where it is should scroll
    /// the text: it is above or below the input and there is more text there.
    fn autoscroll_direction(&self) -> Option<Beyond> {
        let (Some(drag), Some(bounds), Some(shaped)) = (&self.drag, &self.bounds, &self.shaped)
        else {
            return None;
        };
        let overflow = shaped.height() - bounds.size.height;
        beyond(drag.pointer.y - bounds.top(), bounds.size.height).filter(|b| match b {
            Beyond::Above(_) => self.scroll_y > px(0.),
            Beyond::Below(_) => self.scroll_y < overflow,
        })
    }

    /// Extends the selection to the dragging pointer, and starts or stops the
    /// auto-scroll timer to match where the pointer is.
    fn follow_pointer(&mut self, window: &Window, cx: &mut Context<'_, Self>) {
        let Some(drag) = &self.drag else {
            return;
        };
        let hit = self.hit_at(drag.pointer);
        self.buffer.move_to(hit.offset, true);
        self.affinity = hit.affinity;
        self.goal_x = None;
        self.selection_moved(window, cx);

        let scrolling = self.autoscroll_direction().is_some();
        let Some(drag) = &mut self.drag else {
            return;
        };
        if !scrolling {
            drag.autoscroll = None;
        } else if drag.autoscroll.is_none() {
            // Only while the pointer is out of bounds, so an idle drag costs
            // no frames.
            drag.autoscroll = Some(cx.spawn_in(window, async move |this, cx| {
                loop {
                    cx.background_executor().timer(AUTOSCROLL_TICK).await;
                    let more = this.update_in(cx, |input, window, cx| input.autoscroll(window, cx));
                    if !more.unwrap_or(false) {
                        break;
                    }
                }
            }));
        }
    }

    /// One auto-scroll tick: moves the text toward the pointer and extends the
    /// selection over what scrolled in. Whether the timer should keep going.
    fn autoscroll(&mut self, window: &Window, cx: &mut Context<'_, Self>) -> bool {
        if let (Some(direction), Some(bounds), Some(shaped)) =
            (self.autoscroll_direction(), &self.bounds, &self.shaped)
        {
            let overflow = (shaped.height() - bounds.size.height).max(px(0.));
            let delta = match direction {
                Beyond::Above(by) => -autoscroll_step(by, shaped.line_height),
                Beyond::Below(by) => autoscroll_step(by, shaped.line_height),
            };
            self.scroll_y = (self.scroll_y + delta).clamp(px(0.), overflow);
        }
        self.follow_pointer(window, cx);
        self.drag.as_ref().is_some_and(|d| d.autoscroll.is_some())
    }

    /// The pointer moved anywhere in the window.
    fn on_pointer_move(
        &mut self,
        ev: &MouseMoveEvent,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) {
        let Some(drag) = &mut self.drag else {
            return;
        };
        if ev.pressed_button == Some(MouseButton::Left) {
            drag.pointer = ev.position;
            self.follow_pointer(window, cx);
        } else {
            // The release happened where this window never saw it.
            self.drag = None;
        }
    }

    /// The left button went up anywhere in the window: the drag is over.
    fn on_pointer_up(&mut self, ev: &MouseUpEvent) {
        if ev.button == MouseButton::Left {
            self.drag = None;
        }
    }

    // -- action handlers --------------------------------------------------------

    fn on_enter(&mut self, _: &Enter, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() && !self.enter_submits {
            self.on_newline(&Newline, window, cx);
        } else {
            cx.emit(TextInputEvent::Submit);
        }
    }

    fn on_newline(&mut self, _: &Newline, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() {
            self.edit(window, cx, |b| b.insert("\n"));
        }
    }

    fn paste(&mut self, _: &Paste, window: &mut Window, cx: &mut Context<'_, Self>) {
        let Some(text) = cx.read_from_clipboard().and_then(|c| c.text()) else {
            return;
        };
        let text = if self.is_multiline() {
            text.replace("\r\n", "\n")
        } else {
            text.replace(['\r', '\n'], " ")
        };
        self.edit(window, cx, |b| b.insert(&text));
    }

    fn copy(&mut self, _: &Copy, _: &mut Window, cx: &mut Context<'_, Self>) {
        if !self.buffer.is_caret() && !self.masked {
            cx.write_to_clipboard(ClipboardItem::new_string(
                self.buffer.selected_text().to_owned(),
            ));
        }
    }

    fn cut(&mut self, _: &Cut, window: &mut Window, cx: &mut Context<'_, Self>) {
        if !self.buffer.is_caret() && !self.masked {
            cx.write_to_clipboard(ClipboardItem::new_string(
                self.buffer.selected_text().to_owned(),
            ));
            self.edit(window, cx, |b| b.replace(None, ""));
        }
    }

    fn on_mouse_down(
        &mut self,
        ev: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        window.focus(&self.focus, cx);
        let hit = self.hit_at(ev.position);
        self.affinity = hit.affinity;
        match ev.click_count {
            2 => {
                self.buffer.select_word_at(hit.offset);
                self.affinity = Affinity::Upstream;
            }
            n if n >= 3 => {
                self.buffer.select_line_at(hit.offset);
                self.affinity = Affinity::Upstream;
            }
            _ => {
                self.drag = Some(Drag {
                    pointer: ev.position,
                    autoscroll: None,
                });
                self.buffer.move_to(hit.offset, ev.modifiers.shift);
            }
        }
        self.goal_x = None;
        self.moved(window, cx);
    }

    fn on_scroll(&mut self, ev: &ScrollEvent, window: &mut Window, cx: &mut Context<'_, Self>) {
        let (Some(bounds), Some(shaped)) = (&self.bounds, &self.shaped) else {
            return;
        };
        let overflow = shaped.height() - bounds.size.height;
        if overflow <= px(0.) {
            return;
        }
        let delta = ev.delta.pixel_delta(shaped.line_height).y;
        let scroll_y = (self.scroll_y - delta).clamp(px(0.), overflow);
        // The wheel moves the view by itself: the next layout keeps this offset
        // until an edit or a move asks for the caret. Only a real change repaints.
        if scroll_y != self.scroll_y {
            self.scroll_y = scroll_y;
            self.reveal = false;
            cx.notify();
        }
        cx.stop_propagation();
        let _ = window;
    }
}

macro_rules! navigation {
    ($($name:ident, $action:ty, $affinity:ident, $body:expr;)+) => {
        impl TextInput {
            $(
                fn $name(&mut self, _: &$action, window: &mut Window, cx: &mut Context<'_, Self>) {
                    self.navigate(window, cx, Affinity::$affinity, $body);
                }
            )+
        }
    };
}

// The affinity is where the caret ends up at a soft wrap: moving left onto the
// start of a row lands before its first character (downstream), moving right
// onto the end of a row lands after its last (upstream), so the caret keeps
// travelling the way the key points.
navigation! {
    left, Left, Downstream, |b| b.left(false);
    right, Right, Upstream, |b| b.right(false);
    select_left, SelectLeft, Downstream, |b| b.left(true);
    select_right, SelectRight, Upstream, |b| b.right(true);
    word_left, WordLeft, Downstream, |b| b.word_left_by(false);
    word_right, WordRight, Upstream, |b| b.word_right_by(false);
    select_word_left, SelectWordLeft, Downstream, |b| b.word_left_by(true);
    select_word_right, SelectWordRight, Upstream, |b| b.word_right_by(true);
    select_all, SelectAll, Upstream, EditBuffer::select_all;
    doc_start, DocStart, Upstream, |b| b.move_to(0, false);
    doc_end, DocEnd, Upstream, |b| b.move_to(usize::MAX, false);
    select_doc_start, SelectDocStart, Upstream, |b| b.move_to(0, true);
    select_doc_end, SelectDocEnd, Upstream, |b| b.move_to(usize::MAX, true);
}

impl TextInput {
    fn home(&mut self, _: &Home, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.row_edge(true, false, window, cx);
    }

    fn end(&mut self, _: &End, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.row_edge(false, false, window, cx);
    }

    fn select_home(&mut self, _: &SelectHome, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.row_edge(true, true, window, cx);
    }

    fn select_end(&mut self, _: &SelectEnd, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.row_edge(false, true, window, cx);
    }

    fn up(&mut self, _: &Up, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() {
            self.vertical(-1, false, window, cx);
        } else {
            self.navigate(window, cx, Affinity::Upstream, |b| b.move_to(0, false));
        }
    }

    fn down(&mut self, _: &Down, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() {
            self.vertical(1, false, window, cx);
        } else {
            self.navigate(window, cx, Affinity::Upstream, |b| {
                b.move_to(usize::MAX, false);
            });
        }
    }

    fn select_up(&mut self, _: &SelectUp, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() {
            self.vertical(-1, true, window, cx);
        } else {
            self.navigate(window, cx, Affinity::Upstream, |b| b.move_to(0, true));
        }
    }

    fn select_down(&mut self, _: &SelectDown, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.is_multiline() {
            self.vertical(1, true, window, cx);
        } else {
            self.navigate(window, cx, Affinity::Upstream, |b| {
                b.move_to(usize::MAX, true);
            });
        }
    }

    fn backspace(&mut self, _: &Backspace, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.edit(window, cx, EditBuffer::backspace);
    }

    fn delete(&mut self, _: &Delete, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.edit(window, cx, EditBuffer::delete);
    }

    fn delete_word_left(
        &mut self,
        _: &DeleteWordLeft,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.edit(window, cx, EditBuffer::delete_word_left);
    }

    fn delete_word_right(
        &mut self,
        _: &DeleteWordRight,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.edit(window, cx, EditBuffer::delete_word_right);
    }

    #[expect(clippy::unused_self, reason = "an action handler")]
    fn submit(&mut self, _: &Submit, _: &mut Window, cx: &mut Context<'_, Self>) {
        cx.emit(TextInputEvent::Submit);
    }

    #[expect(clippy::unused_self, reason = "an action handler")]
    fn cancel(&mut self, _: &Cancel, _: &mut Window, cx: &mut Context<'_, Self>) {
        cx.emit(TextInputEvent::Cancel);
    }
}

impl EntityInputHandler for TextInput {
    fn text_for_range(
        &mut self,
        range: Range<usize>,
        actual: &mut Option<Range<usize>>,
        _: &mut Window,
        _: &mut Context<'_, Self>,
    ) -> Option<String> {
        let range = self.buffer.range_from_utf16(&range);
        actual.replace(self.buffer.range_to_utf16(&range));
        let text = self.buffer.text().get(range)?;
        if self.masked {
            return Some("*".repeat(text.len()));
        }
        Some(text.to_owned())
    }

    fn selected_text_range(
        &mut self,
        _: bool,
        _: &mut Window,
        _: &mut Context<'_, Self>,
    ) -> Option<UTF16Selection> {
        Some(UTF16Selection {
            range: self.buffer.range_to_utf16(&self.buffer.selection()),
            reversed: self.buffer.reversed(),
        })
    }

    fn marked_text_range(&self, _: &mut Window, _: &mut Context<'_, Self>) -> Option<Range<usize>> {
        self.buffer.marked().map(|r| self.buffer.range_to_utf16(&r))
    }

    fn unmark_text(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.buffer.unmark();
        window.notify_text_input_changed(&self.focus);
        cx.notify();
    }

    fn replace_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let range = range.map(|r| self.buffer.range_from_utf16(&r));
        let text = if self.is_multiline() {
            text.to_owned()
        } else {
            text.replace(['\r', '\n'], " ")
        };
        self.edit(window, cx, |b| b.replace(range, &text));
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        selected: Option<Range<usize>>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let range = range.map(|r| self.buffer.range_from_utf16(&r));
        // The selection is relative to the new text, in UTF-16.
        let inner = selected.map(|r| {
            let probe = EditBuffer::from_text(text);
            probe.range_from_utf16(&r)
        });
        self.edit(window, cx, |b| b.replace_and_mark(range, text, inner));
    }

    fn bounds_for_range(
        &mut self,
        range: Range<usize>,
        bounds: Bounds<Pixels>,
        _: &mut Window,
        _: &mut Context<'_, Self>,
    ) -> Option<Bounds<Pixels>> {
        let shaped = self.shaped.as_ref()?;
        let range = self.buffer.range_from_utf16(&range);
        let start = shaped.position_for_index(range.start);
        let end = shaped.position_for_index(range.end);
        Some(Bounds::from_corners(
            point(
                bounds.left() + start.x,
                bounds.top() + start.y - self.scroll_y,
            ),
            point(
                bounds.left() + end.x,
                bounds.top() + end.y + shaped.line_height - self.scroll_y,
            ),
        ))
    }

    fn character_index_for_point(
        &mut self,
        at: Point<Pixels>,
        _: &mut Window,
        _: &mut Context<'_, Self>,
    ) -> Option<usize> {
        self.bounds?;
        Some(self.buffer.to_utf16(self.index_at(at)))
    }
}

impl EditBuffer {
    fn from_text(text: &str) -> Self {
        let mut b = Self::new();
        b.set_text(text);
        b
    }
}

/// The element that shapes, paints and hit-tests the text.
struct TextElement {
    input: Entity<TextInput>,
}

struct Prepaint {
    shaped: Shaped,
    scroll_y: Pixels,
    selection: Vec<Bounds<Pixels>>,
    caret: Option<Bounds<Pixels>>,
    placeholder: bool,
    focused: bool,
}

impl IntoElement for TextElement {
    type Element = Self;

    fn into_element(self) -> Self {
        self
    }
}

fn runs_for(
    window: &Window,
    len: usize,
    color: gpui::Hsla,
    marked: Option<Range<usize>>,
) -> SmallVec<[TextRun; 3]> {
    let base = TextRun {
        len,
        font: window.text_style().font(),
        color,
        background_color: None,
        underline: None,
        strikethrough: None,
    };
    let Some(m) = marked.filter(|m| m.end <= len && m.start < m.end) else {
        return SmallVec::from_elem(base, 1);
    };
    let mut runs = SmallVec::new();
    if m.start > 0 {
        runs.push(TextRun {
            len: m.start,
            ..base.clone()
        });
    }
    runs.push(TextRun {
        len: m.end - m.start,
        underline: Some(UnderlineStyle {
            color: Some(color),
            thickness: px(1.),
            wavy: false,
        }),
        ..base.clone()
    });
    if m.end < len {
        runs.push(TextRun {
            len: len - m.end,
            ..base
        });
    }
    runs
}

impl gpui::Element for TextElement {
    type RequestLayoutState = ();
    type PrepaintState = Prepaint;

    fn id(&self) -> Option<ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static core::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, ()) {
        let input = self.input.read(cx);
        let text = input.display();
        let (min_rows, max_rows) = input.row_limits();
        let style = window.text_style();
        let font_size = style.font_size.to_pixels(window.rem_size());
        let line_height = style.line_height_in_pixels(window.rem_size());
        let runs = runs_for(window, text.len(), style.color, None);
        let mut layout = Style::default();
        layout.size.width = relative(1.).into();
        let id = window.request_measured_layout(layout, move |known, available, window, _| {
            let width = known.width.or(match available.width {
                AvailableSpace::Definite(w) => Some(w),
                _ => None,
            });
            let shaped = Shaped::new(&text, &runs, font_size, line_height, width, window);
            let rows = shaped.total_rows().clamp(min_rows, max_rows);
            size(width.unwrap_or_default(), line_height * rows)
        });
        (id, ())
    }

    fn prepaint(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        &mut (): &mut (),
        window: &mut Window,
        cx: &mut App,
    ) -> Prepaint {
        let theme = *cx.global::<Theme>();
        let input = self.input.read(cx);
        let placeholder = input.buffer.is_empty();
        let text = input.display();
        let style = window.text_style();
        let color = if input.disabled {
            theme.fg_disabled
        } else if placeholder {
            theme.fg_tertiary
        } else {
            style.color
        };
        let font_size = style.font_size.to_pixels(window.rem_size());
        let line_height = style.line_height_in_pixels(window.rem_size());
        let runs = runs_for(window, text.len(), color, input.buffer.marked());
        let shaped = Shaped::new(
            &text,
            &runs,
            font_size,
            line_height,
            Some(bounds.size.width),
            window,
        );

        let cursor = if placeholder {
            0
        } else {
            input.buffer.cursor()
        };
        let caret_at = shaped.caret_position(cursor, input.affinity);
        let overflow = (shaped.height() - bounds.size.height).max(px(0.));
        let focused = input.focus.is_focused(window) && !input.disabled;
        // The caret is shown when something asked for it: an edit or a move,
        // the field gaining the keyboard, or the text growing while the caret
        // is at its end. Otherwise the offset the input holds stands.
        let grew = input
            .shaped
            .as_ref()
            .is_some_and(|before| before.height() != shaped.height());
        let at_end = cursor == input.buffer.text().len();
        let reveal = input.reveal || (focused && !input.was_focused) || (grew && at_end);
        let scroll_y = scroll_for_layout(
            input.scroll_y,
            overflow,
            bounds.size.height,
            reveal.then_some((caret_at.y, line_height)),
        );
        let origin = point(bounds.left(), bounds.top() - scroll_y);
        let mut selection = Vec::new();
        let mut caret = None;
        if !placeholder && focused {
            let sel = input.buffer.selection();
            if sel.start < sel.end {
                let rows = shaped.visual_rows();
                selection = selection_spans(&rows, &sel)
                    .into_iter()
                    .map(|span| {
                        let row = &rows[span.row];
                        let measure = |offset| shaped.position_for_index(offset).x;
                        let x0 = x_in_row(span.start, row.range.start, measure);
                        let mut x1 = if span.to_edge {
                            bounds.size.width
                        } else {
                            x_in_row(span.end, row.range.start, measure)
                        };
                        if span.newline {
                            x1 += px(4.);
                        }
                        Bounds::new(
                            point(origin.x + x0, origin.y + line_height * span.row),
                            size((x1 - x0).max(px(2.)), line_height),
                        )
                    })
                    .collect();
            } else {
                caret = Some(Bounds::new(
                    point(origin.x + caret_at.x, origin.y + caret_at.y),
                    size(px(1.5), line_height),
                ));
            }
        } else if placeholder && focused {
            caret = Some(Bounds::new(origin, size(px(1.5), line_height)));
        }
        Prepaint {
            shaped,
            scroll_y,
            selection,
            caret,
            placeholder,
            focused,
        }
    }

    fn paint(
        &mut self,
        _: Option<&GlobalElementId>,
        _: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        &mut (): &mut (),
        prepaint: &mut Prepaint,
        window: &mut Window,
        cx: &mut App,
    ) {
        let theme = *cx.global::<Theme>();
        let focus = self.input.read(cx).focus.clone();
        window.handle_input(
            &focus,
            ElementInputHandler::new(bounds, self.input.clone()),
            cx,
        );
        // A drag that began in the input follows the pointer wherever it goes
        // until the button is released, so these listen to the whole window
        // (in the capture phase, before anything under the pointer can stop
        // the event), not only to the input's own bounds.
        window.on_mouse_event({
            let input = self.input.clone();
            move |ev: &MouseMoveEvent, phase, window, cx| {
                if phase == DispatchPhase::Capture {
                    input.update(cx, |input, cx| input.on_pointer_move(ev, window, cx));
                }
            }
        });
        window.on_mouse_event({
            let input = self.input.clone();
            move |ev: &MouseUpEvent, phase, _, cx| {
                if phase == DispatchPhase::Capture {
                    input.update(cx, |input, _| input.on_pointer_up(ev));
                }
            }
        });
        let line_height = prepaint.shaped.line_height;
        let origin = point(bounds.left(), bounds.top() - prepaint.scroll_y);
        window.with_content_mask(Some(ContentMask { bounds }), |window| {
            for rect in &prepaint.selection {
                window.paint_quad(fill(*rect, theme.bg_accent_subtle));
            }
            for (p, line) in prepaint.shaped.lines.iter().enumerate() {
                let top = prepaint.shaped.top_of(p);
                // Painting failures (a missing glyph atlas entry) are not
                // actionable here; the next frame retries.
                let _ = line.paint(
                    point(origin.x, origin.y + top),
                    line_height,
                    TextAlign::Left,
                    None,
                    window,
                    cx,
                );
            }
            if let Some(caret) = prepaint.caret {
                window.paint_quad(fill(caret, theme.fg_primary));
            }
        });
        let placeholder = prepaint.placeholder;
        let scroll_y = prepaint.scroll_y;
        let focused = prepaint.focused;
        #[cfg(feature = "headless")]
        let selection = std::mem::take(&mut prepaint.selection);
        #[cfg(feature = "headless")]
        let caret = prepaint.caret;
        let shaped = std::mem::replace(
            &mut prepaint.shaped,
            Shaped {
                lines: SmallVec::new(),
                starts: Vec::new(),
                line_height,
            },
        );
        self.input.update(cx, |input, _| {
            // A shaped placeholder is not text to hit-test.
            input.shaped = (!placeholder).then_some(shaped);
            input.bounds = Some(bounds);
            input.scroll_y = scroll_y;
            input.reveal = false;
            input.was_focused = focused;
            #[cfg(feature = "headless")]
            {
                input.painted_selection = selection;
                input.painted_caret = caret;
            }
        });
    }
}

impl Render for TextInput {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        div()
            .w_full()
            .key_context(if self.typeahead {
                TYPEAHEAD_CONTEXT
            } else {
                CONTEXT
            })
            .track_focus(&self.focus)
            .cursor(if self.disabled {
                CursorStyle::OperationNotAllowed
            } else {
                CursorStyle::IBeam
            })
            .on_action(cx.listener(Self::backspace))
            .on_action(cx.listener(Self::delete))
            .on_action(cx.listener(Self::delete_word_left))
            .on_action(cx.listener(Self::delete_word_right))
            .on_action(cx.listener(Self::left))
            .on_action(cx.listener(Self::right))
            .on_action(cx.listener(Self::up))
            .on_action(cx.listener(Self::down))
            .on_action(cx.listener(Self::word_left))
            .on_action(cx.listener(Self::word_right))
            .on_action(cx.listener(Self::select_left))
            .on_action(cx.listener(Self::select_right))
            .on_action(cx.listener(Self::select_up))
            .on_action(cx.listener(Self::select_down))
            .on_action(cx.listener(Self::select_word_left))
            .on_action(cx.listener(Self::select_word_right))
            .on_action(cx.listener(Self::select_all))
            .on_action(cx.listener(Self::home))
            .on_action(cx.listener(Self::end))
            .on_action(cx.listener(Self::select_home))
            .on_action(cx.listener(Self::select_end))
            .on_action(cx.listener(Self::doc_start))
            .on_action(cx.listener(Self::doc_end))
            .on_action(cx.listener(Self::select_doc_start))
            .on_action(cx.listener(Self::select_doc_end))
            .on_action(cx.listener(Self::paste))
            .on_action(cx.listener(Self::cut))
            .on_action(cx.listener(Self::copy))
            .on_action(cx.listener(Self::on_enter))
            .on_action(cx.listener(Self::on_newline))
            .on_action(cx.listener(Self::submit))
            .on_action(cx.listener(Self::cancel))
            .on_mouse_down(MouseButton::Left, cx.listener(Self::on_mouse_down))
            .on_scroll(cx.listener(Self::on_scroll))
            .child(TextElement { input: cx.entity() })
    }
}

#[cfg(test)]
mod tests;
