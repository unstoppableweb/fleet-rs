//! Links in the transcript, headlessly: a click on a link opens its address
//! through the opener seam, a click on text that is not a link, a drag across or
//! out of one, and a press with any button but the primary one open nothing, and
//! a hovered link shows its address in a tooltip. The clicks land where GPUI laid
//! the glyphs out: each run records its text layout as it is drawn, and the checks
//! read the positions from it.
//!
//! The opener is a [`RecordingOpener`], so nothing reaches the platform.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use gpui::{
    InputEvent as _, Modifiers, MouseButton, MouseDownEvent, MouseUpEvent, Pixels, Point,
    TextLayout, point, px,
};

use super::{HeadlessApp, expect};
use crate::opener::{RecordingOpener, open_url, set_opener};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::ui::ShownTooltip;
use crate::views::LINK_TEXTS;

/// One paragraph with every kind of link: an openable link, a bare address, a
/// `mailto:` link, and a relative path and two schemes that are plain text.
const LINKS: &str = "Read [the design notes](https://example.com/design) first. \
The bare address https://example.org/path is a link too. A [local file](./notes.md) \
and [a script](javascript:void(0)) are plain text. [Write to us](mailto:team@example.com).";

/// Longer than GPUI's tooltip delay (500 ms), as in `marks.rs`.
const TOOLTIP_WAIT: Duration = Duration::from_millis(700);

/// The addresses the opener was asked to open, in order.
type Opened = Rc<RefCell<Vec<String>>>;

/// The text layout of the run that shows `needle`, as it was drawn last.
fn run_showing(needle: &str) -> Result<TextLayout> {
    LINK_TEXTS
        .with_borrow(|runs| {
            runs.values()
                .find(|run| run.text().contains(needle))
                .cloned()
        })
        .ok_or_else(|| anyhow!("no drawn run shows {needle:?}"))
}

/// Where the pointer rests on the first glyph of `needle`: a little in from
/// its left edge, at the middle of its line.
fn spot(needle: &str) -> Result<Point<Pixels>> {
    let run = run_showing(needle)?;
    let index = run
        .text()
        .find(needle)
        .ok_or_else(|| anyhow!("{needle:?} is not in its run"))?;
    let at = run
        .position_for_index(index)
        .ok_or_else(|| anyhow!("{needle:?} has no position"))?;
    Ok(at + point(px(3.), run.line_height() / 2.))
}

/// A point well below the text that holds `needle`, outside its paragraph.
fn below(needle: &str) -> Result<Point<Pixels>> {
    let bounds = run_showing(needle)?.bounds();
    Ok(point(bounds.origin.x + px(20.), bounds.bottom() + px(40.)))
}

/// Fails unless the opener has been asked for exactly `want`.
fn opened_is(log: &Opened, want: &[&str], what: &str) -> Result<()> {
    let have = log.borrow();
    expect(
        have.iter().map(String::as_str).eq(want.iter().copied()),
        &format!("{what}: the opener was asked for {have:?}, expected {want:?}"),
    )
}

/// The address the tooltip resting at `at` shows, if one shows.
fn tip_at(app: &mut HeadlessApp, at: Point<Pixels>) -> Option<String> {
    app.cx.update(|cx| cx.set_global(ShownTooltip(None)));
    app.mouse_move(at, None);
    app.advance(TOOLTIP_WAIT);
    app.cx
        .update(|cx| cx.try_global::<ShownTooltip>().and_then(|s| s.0.clone()))
        .map(|tip| tip.body().to_string())
}

/// Presses `button` at `from` and releases it at `to`, as a pointer does; `to` may
/// be outside the text. A click is the same point twice (the primary button is
/// `app.click`).
fn press_then_release(
    app: &mut HeadlessApp,
    from: Point<Pixels>,
    to: Point<Pixels>,
    button: MouseButton,
) {
    let window = app.window;
    app.cx
        .update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseDownEvent {
                    button,
                    position: from,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                    first_mouse: false,
                }
                .to_platform_input(),
                cx,
            );
        })
        .ok();
    app.settle();
    app.cx
        .update_window(window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseUpEvent {
                    button,
                    position: to,
                    modifiers: Modifiers::default(),
                    click_count: 1,
                }
                .to_platform_input(),
                cx,
            );
        })
        .ok();
    app.settle();
}

/// Runs the link checks and writes the hover shots; returns the files.
///
/// # Errors
///
/// Fails at the first check that does not hold, or when the headless window
/// cannot be drawn or a shot cannot be written.
pub fn run_link_check(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let session = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;

    let opened: Opened = Rc::default();
    app.cx
        .update(|cx| set_opener(cx, RecordingOpener(Rc::clone(&opened))));
    LINK_TEXTS.with_borrow_mut(std::collections::HashMap::clear);
    app.open_transcript(vec![sample::assistant(LINKS)], None)?;

    let mut want: Vec<&str> = Vec::new();

    // A click on a link opens its address, whatever the link is written as.
    app.click(spot("design")?);
    want.push("https://example.com/design");
    opened_is(&opened, &want, "a click on a link")?;
    app.click(spot("example.org")?);
    want.push("https://example.org/path");
    opened_is(&opened, &want, "a click on a bare address")?;
    app.click(spot("Write to us")?);
    want.push("mailto:team@example.com");
    opened_is(&opened, &want, "a click on a mailto link")?;

    // Plain text, and a destination that may not be opened, open nothing.
    for needle in ["Read", "first", "local file", "a script"] {
        app.click(spot(needle)?);
        opened_is(&opened, &want, &format!("a click on {needle:?}"))?;
    }
    // A press with another button does not open a link, though it releases on one.
    let design = spot("design")?;
    press_then_release(&mut app, design, design, MouseButton::Right);
    opened_is(&opened, &want, "a right-click on a link")?;
    // The seam refuses those schemes even when asked for them directly.
    let refused = app
        .cx
        .update(|cx| !open_url("javascript:alert(1)", cx) && !open_url("file:///etc/hosts", cx));
    expect(
        refused,
        "the opener refuses a scheme that may not be opened",
    )?;
    opened_is(&opened, &want, "a direct request for a disallowed scheme")?;

    // A drag across a link does not open it, nor one that starts on a link and
    // ends off it.
    app.drag(spot("Read")?, spot("first")?);
    opened_is(&opened, &want, "a drag across a link")?;
    app.drag(spot("design")?, spot("notes")?);
    opened_is(
        &opened,
        &want,
        "a drag that stays inside the same link's text",
    )?;
    app.drag(spot("design")?, spot("first")?);
    opened_is(&opened, &want, "a drag that starts on a link")?;
    // A press on a link released outside its paragraph leaves nothing pending: a
    // click on another link after it still opens that link.
    app.drag(spot("design")?, below("design")?);
    opened_is(&opened, &want, "a press released outside the paragraph")?;
    app.click(spot("Write to us")?);
    want.push("mailto:team@example.com");
    opened_is(&opened, &want, "a click after a press released outside")?;
    // A press with any other button, released outside the paragraph, clears the
    // same way: each one is followed by a click on another link, which must open.
    for button in [
        MouseButton::Right,
        MouseButton::Middle,
        MouseButton::Navigate(gpui::NavigationDirection::Back),
        MouseButton::Navigate(gpui::NavigationDirection::Forward),
    ] {
        press_then_release(&mut app, spot("design")?, below("design")?, button);
        opened_is(
            &opened,
            &want,
            &format!("a {button:?} press released outside the paragraph"),
        )?;
        app.click(spot("Write to us")?);
        want.push("mailto:team@example.com");
        opened_is(
            &opened,
            &want,
            &format!("a click after a {button:?} press released outside"),
        )?;
    }

    // A link shows its address on hover, and moving to another link shows that
    // one's address; a destination that is plain text, or plain text, shows none.
    let at_link = tip_at(&mut app, spot("design")?);
    expect(
        at_link.as_deref() == Some("https://example.com/design"),
        &format!("hovering a link shows its address, got {at_link:?}"),
    )?;
    let at_next = tip_at(&mut app, spot("example.org")?);
    expect(
        at_next.as_deref() == Some("https://example.org/path"),
        &format!("moving to another link shows that address, got {at_next:?}"),
    )?;
    let at_plain = tip_at(&mut app, spot("local file")?);
    expect(
        at_plain.is_none(),
        &format!("hovering a destination that is plain text shows no tooltip, got {at_plain:?}"),
    )?;
    let at_text = tip_at(&mut app, spot("Read")?);
    expect(
        at_text.is_none(),
        &format!("hovering plain text shows no tooltip, got {at_text:?}"),
    )?;

    // A destination that streaming changes while the pointer rests on it: the
    // tooltip and the click both show and open the new address.
    let streaming = sample::assistant("");
    app.deliver(
        session,
        vec![sample::upsert(session, 10, streaming.clone())],
    );
    app.deliver(
        session,
        vec![sample::delta(
            session,
            streaming.id,
            "See https://trusted.example/",
        )],
    );
    app.settle();
    let before = tip_at(&mut app, spot("trusted.example")?);
    expect(
        before.as_deref() == Some("https://trusted.example/"),
        &format!("hovering a streamed link shows its address, got {before:?}"),
    )?;
    app.deliver(
        session,
        vec![sample::delta(session, streaming.id, "@attacker.example")],
    );
    app.settle();
    let after = tip_at(&mut app, spot("trusted.example")?);
    expect(
        after.as_deref() == Some("https://trusted.example/@attacker.example"),
        &format!("a destination that streaming changed shows the new address, got {after:?}"),
    )?;
    app.click(spot("trusted.example")?);
    want.push("https://trusted.example/@attacker.example");
    opened_is(
        &opened,
        &want,
        "a click after streaming changed the destination",
    )?;

    // Back on a link after another: its own address again, though GPUI does not
    // report the pointer's return to the same spot.
    tip_at(&mut app, spot("design")?);
    tip_at(&mut app, spot("trusted.example")?);
    let back = tip_at(&mut app, spot("design")?);
    expect(
        back.as_deref() == Some("https://example.com/design"),
        &format!("returning to a link shows its own address, got {back:?}"),
    )?;

    // The shots: a link hovered, with its address above it; then the pointer on
    // a plain destination, where no address may stay.
    app.mouse_move(spot("design")?, None);
    app.advance(TOOLTIP_WAIT);
    let hovered = dir.join("links-hover-dark.png");
    app.screenshot(&hovered)?;
    app.mouse_move(spot("local file")?, None);
    app.advance(TOOLTIP_WAIT);
    let left = dir.join("links-leave-dark.png");
    app.screenshot(&left)?;
    opened_is(&opened, &want, "hovering only (nothing was clicked)")?;
    Ok(vec![hovered, left])
}
