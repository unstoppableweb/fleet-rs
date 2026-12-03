//! Collapsed turns and the sticky user message, headlessly: the shots in dark
//! and light, checks of the pinned head at each scroll position, and a scroll
//! bench over a long session of collapsed turns.

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow, ensure};
use fleet_core::ItemId;
use fleet_core::model::SessionState;
use gpui::{Entity, ListOffset, px};

use super::HeadlessApp;
use crate::perf::{Percentiles, percentiles};
use crate::theme::ThemeMode;
use crate::transcript::sample;
use crate::transcript::sticky::Pinned;
use crate::views::{SessionView, Workspace};

impl HeadlessApp {
    fn session_view(&mut self) -> Result<Entity<SessionView>> {
        self.window
            .read_with(&self.cx, Workspace::session_view)
            .map_err(|e| anyhow!("reading the window: {e}"))
    }

    /// Display rows of the section heads, with their item ids.
    fn heads(&mut self) -> Vec<(usize, ItemId)> {
        self.state.read_with(&self.cx, |s, _| {
            s.session.as_ref().map_or_else(Vec::new, |slot| {
                slot.heads()
                    .iter()
                    .filter_map(|&row| Some((row, slot.display_item(row)?.id)))
                    .collect()
            })
        })
    }

    /// Runs `f` on the session view's list and redraws once: the frame a
    /// scroll event draws.
    fn scroll(&mut self, view: &Entity<SessionView>, f: impl FnOnce(&gpui::ListState)) {
        view.update(&mut self.cx, |v, cx| {
            f(v.list());
            cx.notify();
        });
        self.draw();
    }

    /// The pin the last frame drew.
    fn pinned(&mut self, view: &Entity<SessionView>) -> Option<Pinned> {
        view.read_with(&self.cx, |v, _| v.pinned())
    }
}

/// Scrolls with `f`, then checks that the first frame already pinned what the
/// settled frames pin (no one-frame-stale pin) and returns it.
fn scroll_and_pin(
    app: &mut HeadlessApp,
    view: &Entity<SessionView>,
    what: &str,
    f: impl FnOnce(&gpui::ListState),
) -> Result<Option<Pinned>> {
    app.scroll(view, f);
    let first = app.pinned(view);
    app.settle();
    let settled = app.pinned(view);
    ensure!(
        first == settled,
        "{what}: the first frame pinned {first:?}, settled {settled:?}"
    );
    Ok(settled)
}

/// The shots (`turns-{collapsed,expanded,pinned,handoff,previous}-{dark,light}.png`)
/// and the pin checks. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also fails when
/// a pin is not the expected one or a click on the pinned copy does not land
/// on its message.
pub fn render_turn_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let mut written = Vec::new();
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    app.open_transcript(sample::turns(), None)?;
    app.type_in_composer("");
    let view = app.session_view()?;

    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        for theme in ["dark", "light"] {
            if (theme == "light") != app.is_light() {
                app.toggle_theme();
            }
            let path = dir.join(format!("turns-{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
        Ok(())
    };

    // (a) Every turn ended: each folds to its message, summary row and answer.
    let heads = app.heads();
    ensure!(heads.len() == 4, "expected 4 sections, got {heads:?}");
    shoot(&mut app, "collapsed")?;

    // (b) The second turn expanded, clicked while the list follows the tail:
    // its summary row stays on top, and the clicked row does not move.
    let (long_row, long_id) = heads[1];
    let top_of = |app: &mut HeadlessApp| {
        view.read_with(&app.cx, |v, _| {
            v.list().bounds_for_item(long_row).map(|b| b.top())
        })
    };
    let before = top_of(&mut app);
    view.update(&mut app.cx, |v, cx| v.toggle_turn(long_id, cx));
    app.settle();
    let after = top_of(&mut app);
    ensure!(
        before.is_some() && before == after,
        "expanding at the tail moved the clicked row: {before:?} -> {after:?}"
    );
    let heads = app.heads();
    let [(first, _), (long, _), ..] = heads[..] else {
        return Err(anyhow!("expected 4 sections, got {heads:?}"));
    };
    app.scroll(&view, |list| {
        list.scroll_to(ListOffset {
            item_ix: long,
            offset_in_item: px(0.),
        });
    });
    ensure!(
        app.pinned(&view).is_none(),
        "a head at the very top must not pin"
    );
    shoot(&mut app, "expanded")?;

    // (c) Mid-turn: the long request pinned, three lines and a fading fourth.
    let pin = scroll_and_pin(&mut app, &view, "mid-turn", |list| {
        list.scroll_to(ListOffset {
            item_ix: long + 4,
            offset_in_item: px(0.),
        });
    })?;
    ensure!(
        pin.map(|p| p.head) == Some(long) && pin.is_some_and(|p| p.shift == 0.0),
        "mid-turn: expected head {long} unshifted, got {pin:?}"
    );
    shoot(&mut app, "pinned")?;

    // (d) The next head arriving under the pinned copy pushes it up: the
    // long request reaching the first turn's pinned message.
    let pin = scroll_and_pin(&mut app, &view, "hand-off", |list| {
        list.scroll_to(ListOffset {
            item_ix: long,
            offset_in_item: px(0.),
        });
        list.scroll_by(px(-40.));
    })?;
    ensure!(
        pin.map(|p| p.head) == Some(first) && pin.is_some_and(|p| p.shift < 0.0),
        "hand-off: expected head {first} pushed up, got {pin:?}"
    );
    shoot(&mut app, "handoff")?;
    // Past the hand-off the next head takes over once its row is out of view.
    let pin = scroll_and_pin(&mut app, &view, "taken over", |list| {
        list.scroll_to(ListOffset {
            item_ix: long + 1,
            offset_in_item: px(0.),
        });
    })?;
    ensure!(
        pin.map(|p| p.head) == Some(long),
        "taken over: expected head {long}, got {pin:?}"
    );

    // (e) Back up into the first turn: its head pins in place of the next.
    let pin = scroll_and_pin(&mut app, &view, "previous", |list| {
        list.scroll_to(ListOffset {
            item_ix: first + 1,
            offset_in_item: px(0.),
        });
    })?;
    ensure!(
        pin.map(|p| p.head) == Some(first),
        "previous: expected head {first}, got {pin:?}"
    );
    shoot(&mut app, "previous")?;

    // A click on the pinned copy lands the list's top on the real message.
    let (_, first_id) = heads[0];
    view.update(&mut app.cx, |v, cx| v.scroll_to_message(first_id, cx));
    app.settle();
    let top = view.read_with(&app.cx, |v, _| v.list().logical_scroll_top());
    ensure!(
        top.item_ix == first && top.offset_in_item == px(0.) && app.pinned(&view).is_none(),
        "click: expected the top on row {first}, got {top:?}"
    );
    Ok(written)
}

/// Frame times while scrolling a long session of collapsed turns.
#[derive(Debug, Clone, Copy)]
pub struct ScrollBench {
    /// Items in the transcript.
    pub items: usize,
    /// Rows in the list (what the collapse left).
    pub rows: usize,
    /// Frames drawn while scrolling.
    pub frames: usize,
    /// Frames that pinned a user message.
    pub pinned: usize,
    /// One scroll step, apply and draw, in milliseconds.
    pub total: Percentiles,
}

/// Opens `turns` ended turns of `tools` tool calls each and scrolls from the
/// top to the bottom `step` px a frame.
///
/// # Errors
///
/// See [`HeadlessApp::new`].
pub fn run_turns_scroll_bench(turns: usize, tools: usize, step: f32) -> Result<ScrollBench> {
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(id, SessionState::Idle);
    let items = sample::turns_bulk(turns, tools);
    let n = items.len();
    app.open_transcript(items, None)?;
    app.type_in_composer("");
    let view = app.session_view()?;
    let rows = app.transcript_len();
    app.scroll(&view, |list| {
        list.scroll_to(ListOffset {
            item_ix: 0,
            offset_in_item: px(0.),
        });
    });
    app.settle();
    let mut times = Vec::new();
    let mut pinned = 0;
    // Bounded: a list stuck short of its end must not loop forever.
    for _ in 0..20_000 {
        let before = view.read_with(&app.cx, |v, _| v.list().logical_scroll_top());
        let t = Instant::now();
        app.scroll(&view, |list| list.scroll_by(px(step)));
        times.push(t.elapsed().as_secs_f32() * 1000.0);
        pinned += usize::from(app.pinned(&view).is_some());
        let after = view.read_with(&app.cx, |v, _| v.list().logical_scroll_top());
        if after == before || after.item_ix >= rows {
            break;
        }
    }
    Ok(ScrollBench {
        items: n,
        rows,
        frames: times.len(),
        pinned,
        total: percentiles(&mut times),
    })
}
