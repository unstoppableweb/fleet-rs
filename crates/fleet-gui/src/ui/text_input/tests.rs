//! The field's view of its text, in GPUI's test app: the real layout and paint,
//! with the wheel, the keys and the pointer delivered as the platform delivers
//! them. The test platform has no text width, so every line is one row here,
//! which is what these tests need: the rows are the lines.

use std::cell::Cell;
use std::rc::Rc;

use gpui::{
    AppContext as _, Bounds, ClipboardItem, Context, Entity, Focusable as _, InputEvent as _,
    IntoElement, Modifiers, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent,
    ParentElement as _, Pixels, Point, Render, ScrollDelta, ScrollEvent, ScrollSource, Styled as _,
    TestAppContext, TouchPhase, Window, WindowAppearance, WindowHandle, div, point, px,
};

use super::{AUTOSCROLL_TICK, TextInput, TextInputEvent, bind_keys};
use crate::theme::{Theme, ThemeMode};

/// The rows the field may grow to in these tests.
const ROWS: u16 = 8;
/// Lines of text: far more than `ROWS`, so the field scrolls.
const LINES: u16 = 200;

/// The keys that move the caret to the start of the text, as the platform has them.
#[cfg(target_os = "macos")]
const DOC_START: &str = "cmd-up";
#[cfg(not(target_os = "macos"))]
const DOC_START: &str = "ctrl-home";

/// `n` numbered lines, joined by line breaks.
fn lines(n: u16) -> String {
    (1..=n)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The field, in a box as the composer and the question card put it.
struct Host {
    input: Entity<TextInput>,
}

impl Render for Host {
    fn render(&mut self, _: &mut Window, _: &mut Context<'_, Self>) -> impl IntoElement {
        div().w(px(480.)).child(self.input.clone())
    }
}

/// A field in a window that is active and holds the keyboard.
struct Field {
    window: WindowHandle<Host>,
    input: Entity<TextInput>,
}

impl Field {
    fn new(cx: &mut TestAppContext, max_rows: u16) -> Self {
        cx.update(|cx| {
            cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
            bind_keys(cx);
        });
        let mut made = None;
        let window = cx.add_window(|_, cx| {
            let input = cx.new(|cx| TextInput::multi_line(usize::from(max_rows), cx));
            made = Some(input.clone());
            Host { input }
        });
        let input = made.expect("the window builder ran");
        cx.update_window(window.into(), |_, window, _| window.activate_window())
            .expect("the window is open");
        let mut field = Self { window, input };
        field.draw(cx);
        let input = field.input.clone();
        cx.update_window(window.into(), |_, window, cx| {
            let focus = input.focus_handle(cx);
            window.focus(&focus, cx);
        })
        .expect("the window is open");
        field.draw(cx);
        field
    }

    /// One frame: layout and paint.
    fn draw(&mut self, cx: &mut TestAppContext) {
        cx.update_window(self.window.into(), |_, window, cx| {
            window.draw(cx).clear(cx);
        })
        .expect("the window is open");
    }

    fn set_text(&mut self, cx: &mut TestAppContext, text: &str) {
        let text = text.to_owned();
        self.input.update(cx, |input, cx| input.set_text(&text, cx));
        self.draw(cx);
    }

    /// The offset the text is drawn at.
    fn scroll(&self, cx: &mut TestAppContext) -> Pixels {
        self.input.read_with(cx, |input, _| input.scroll_y)
    }

    /// The field's bounds in the last frame.
    fn bounds(&self, cx: &mut TestAppContext) -> Bounds<Pixels> {
        self.input
            .read_with(cx, |input, _| input.bounds.expect("the field was drawn"))
    }

    fn line_height(&self, cx: &mut TestAppContext) -> Pixels {
        self.input.read_with(cx, |input, _| {
            input
                .shaped
                .as_ref()
                .expect("the text was laid out")
                .line_height
        })
    }

    /// How far the text can scroll.
    fn overflow(&self, cx: &mut TestAppContext) -> Pixels {
        let row = self.line_height(cx);
        row * f32::from(LINES - ROWS)
    }

    fn text(&self, cx: &mut TestAppContext) -> String {
        self.input.read_with(cx, |input, _| input.text().to_owned())
    }

    fn cursor(&self, cx: &mut TestAppContext) -> usize {
        self.input.read_with(cx, |input, _| input.cursor())
    }

    /// Keys, as the focused window receives them.
    fn keys(&mut self, cx: &mut TestAppContext, keys: &str) {
        cx.simulate_keystrokes(self.window.into(), keys);
        self.draw(cx);
    }

    fn type_text(&mut self, cx: &mut TestAppContext, text: &str) {
        cx.simulate_input(self.window.into(), text);
        self.draw(cx);
    }

    /// One wheel event over the field: `dy` pixels, positive up.
    fn wheel(&mut self, cx: &mut TestAppContext, dy: f32) {
        let at = self.bounds(cx).center();
        cx.update_window(self.window.into(), |_, window, cx| {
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
        .expect("the window is open");
        self.draw(cx);
    }

    fn mouse(
        &mut self,
        cx: &mut TestAppContext,
        at: Point<Pixels>,
        event: impl FnOnce(Point<Pixels>) -> gpui::PlatformInput,
    ) {
        let input = event(at);
        cx.update_window(self.window.into(), |_, window, cx| {
            window.dispatch_event(input, cx);
        })
        .expect("the window is open");
        self.draw(cx);
    }

    fn mouse_down(&mut self, cx: &mut TestAppContext, at: Point<Pixels>) {
        self.mouse(cx, at, |position| {
            MouseDownEvent {
                button: MouseButton::Left,
                position,
                modifiers: Modifiers::default(),
                click_count: 1,
                first_mouse: false,
            }
            .to_platform_input()
        });
    }

    fn mouse_drag(&mut self, cx: &mut TestAppContext, at: Point<Pixels>) {
        self.mouse(cx, at, |position| {
            MouseMoveEvent {
                position,
                pressed_button: Some(MouseButton::Left),
                modifiers: Modifiers::default(),
            }
            .to_platform_input()
        });
    }

    fn mouse_up(&mut self, cx: &mut TestAppContext, at: Point<Pixels>) {
        self.mouse(cx, at, |position| {
            MouseUpEvent {
                button: MouseButton::Left,
                position,
                modifiers: Modifiers::default(),
                click_count: 1,
            }
            .to_platform_input()
        });
    }
}

#[gpui::test]
fn a_wheel_to_the_top_holds_across_layouts_with_the_caret_at_the_end(cx: &mut TestAppContext) {
    let mut field = Field::new(cx, ROWS);
    field.set_text(cx, &lines(LINES));
    let end = field.cursor(cx);
    assert_eq!(
        field.scroll(cx),
        field.overflow(cx),
        "the caret at the end is shown"
    );

    field.wheel(cx, 100_000.);
    for _ in 0..3 {
        field.draw(cx);
        assert_eq!(
            field.scroll(cx),
            px(0.),
            "the wheel's top is not pulled back"
        );
    }
    assert_eq!(
        field.cursor(cx),
        end,
        "scrolling moves the view, not the caret"
    );
}

#[gpui::test]
fn a_wheel_to_the_bottom_holds_from_a_caret_at_the_start(cx: &mut TestAppContext) {
    let mut field = Field::new(cx, ROWS);
    field.set_text(cx, &lines(LINES));
    field.keys(cx, DOC_START);
    assert_eq!(
        field.scroll(cx),
        px(0.),
        "a caret at the start shows the top"
    );

    field.wheel(cx, -100_000.);
    let overflow = field.overflow(cx);
    for _ in 0..3 {
        field.draw(cx);
        assert_eq!(
            field.scroll(cx),
            overflow,
            "the wheel's bottom is not pulled back"
        );
    }
    assert_eq!(field.cursor(cx), 0);
}

#[gpui::test]
fn typing_after_a_scroll_away_brings_the_caret_back(cx: &mut TestAppContext) {
    let mut field = Field::new(cx, ROWS);
    field.set_text(cx, &lines(LINES));
    field.wheel(cx, 100_000.);
    assert_eq!(field.scroll(cx), px(0.));

    field.type_text(cx, "x");
    assert!(field.text(cx).ends_with("line 200x"));
    assert_eq!(
        field.scroll(cx),
        field.overflow(cx),
        "the typed caret is shown"
    );
}

#[gpui::test]
fn a_drag_past_the_bottom_still_autoscrolls(cx: &mut TestAppContext) {
    let mut field = Field::new(cx, ROWS);
    field.set_text(cx, &lines(LINES));
    field.wheel(cx, 100_000.);

    let bounds = field.bounds(cx);
    let row = field.line_height(cx);
    let start = point(bounds.left() + px(10.), bounds.top() + row / 2.);
    let beyond = point(bounds.left() + px(10.), bounds.bottom() + px(40.));
    field.mouse_down(cx, start);
    field.mouse_drag(cx, beyond);
    assert!(
        field.input.read_with(cx, |i, _| i
            .drag
            .as_ref()
            .is_some_and(|d| d.autoscroll.is_some())),
        "the pointer below the field starts the timer"
    );
    for _ in 0..60 {
        cx.executor().advance_clock(AUTOSCROLL_TICK);
        cx.run_until_parked();
    }
    field.draw(cx);
    assert!(
        field.scroll(cx) > px(0.),
        "the text scrolled toward the pointer"
    );
    let selection = field.input.read_with(cx, |i, _| i.buffer.selection());
    assert!(selection.end > 0, "the selection follows the drag");
    field.mouse_up(cx, beyond);
}

#[gpui::test]
fn a_field_grows_with_its_text_up_to_its_row_limit(cx: &mut TestAppContext) {
    let mut field = Field::new(cx, ROWS);
    field.set_text(cx, "one");
    let row = field.line_height(cx);
    let height = |field: &Field, cx: &mut TestAppContext| field.bounds(cx).size.height;

    assert_eq!(height(&field, cx), row, "one line is one row");
    field.set_text(cx, &lines(3));
    assert_eq!(height(&field, cx), row * 3., "three lines are three rows");
    field.set_text(cx, &lines(LINES));
    assert_eq!(
        height(&field, cx),
        row * f32::from(ROWS),
        "the limit caps the growth"
    );
}

#[gpui::test]
fn a_one_line_field_takes_no_line_break_and_a_secret_is_one_line(cx: &mut TestAppContext) {
    let submits = Rc::new(Cell::new(0_u32));
    let mut field = Field::new(cx, ROWS);
    let counted = Rc::clone(&submits);
    cx.update(|cx| {
        cx.subscribe(&field.input, move |_, event: &TextInputEvent, _| {
            if *event == TextInputEvent::Submit {
                counted.set(counted.get() + 1);
            }
        })
        .detach();
    });

    field.input.update(cx, |i, cx| i.set_one_line(true, cx));
    field.draw(cx);
    field.keys(cx, "a shift-enter b");
    assert_eq!(
        field.text(cx),
        "ab",
        "shift-enter adds no line break to a one-line answer"
    );
    field.keys(cx, "enter");
    assert_eq!(submits.get(), 1, "enter submits");

    field.input.update(cx, |i, cx| {
        i.set_one_line(false, cx);
        i.set_masked(true, cx);
    });
    field.set_text(cx, &lines(LINES));
    let row = field.line_height(cx);
    assert_eq!(
        field.bounds(cx).size.height,
        row,
        "a secret is one row, however long"
    );
    field.keys(cx, "shift-enter");
    assert_eq!(
        field.text(cx).matches('\n').count(),
        usize::from(LINES) - 1,
        "a secret takes no line break"
    );
}

#[gpui::test]
fn a_paste_keeps_the_line_breaks_of_a_multi_line_field(cx: &mut TestAppContext) {
    #[cfg(target_os = "macos")]
    const PASTE: &str = "cmd-v";
    #[cfg(not(target_os = "macos"))]
    const PASTE: &str = "ctrl-v";

    let mut field = Field::new(cx, ROWS);
    cx.write_to_clipboard(ClipboardItem::new_string("first\r\nsecond\nthird".into()));
    field.keys(cx, PASTE);
    assert_eq!(
        field.text(cx),
        "first\nsecond\nthird",
        "the answer keeps its lines"
    );

    field.input.update(cx, |i, cx| i.set_one_line(true, cx));
    field.set_text(cx, "");
    field.keys(cx, PASTE);
    assert_eq!(
        field.text(cx),
        "first  second third",
        "a one-line field takes the same paste on one line"
    );
}
