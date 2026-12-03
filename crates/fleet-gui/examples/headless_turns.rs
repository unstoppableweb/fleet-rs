//! Collapsed turns and the sticky user message, headlessly: no window is ever
//! opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_turns -- OUT_DIR
//! ```
//!
//! Writes `turns-{collapsed,expanded,pinned,handoff,previous}-{dark,light}.png`
//! into `OUT_DIR` (default `target/screenshots`), checking the pinned head at
//! each scroll position and a click on the pinned copy. Then counts the frames
//! an idle session page draws with a message pinned (it must draw none), and
//! times scrolling a long session of collapsed turns at two hidden-step counts
//! (the frame must not grow with what is hidden). Exits non-zero on a failed
//! check.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "an example: the report is the output"
)]

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use fleet_gui::headless::{render_turn_shots, run_pinned_idle_check, run_turns_scroll_bench};
use fleet_gui::transcript::sample;
use gpui::{ListOffset, px};

fn main() -> Result<ExitCode> {
    let dir = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_turn_shots(&dir)? {
        println!("{}", path.display());
    }

    // Idle with the long request pinned: the second section expanded (so
    // there is room to scroll into it), a row in.
    let (scene, pin) = run_pinned_idle_check(sample::turns(), 150, |slot| {
        let head = *slot.heads().get(1)?;
        let id = slot.display_item(head)?.id;
        slot.toggle_section(id);
        Some(ListOffset {
            item_ix: head + 1,
            offset_in_item: px(0.),
        })
    })?;
    println!(
        "idle (turns, pinned {:?}): {} s, {} heartbeats, {} frames, {} state notifies, {} \
         requests  {}",
        pin.map(|p| p.head),
        scene.seconds,
        scene.heartbeats,
        scene.frames,
        scene.notifies,
        scene.requests,
        if scene.passed() { "ok" } else { "FAIL" },
    );
    let mut ok = scene.passed() && pin.is_some();

    let mut p50s = Vec::new();
    for tools in [10, 100] {
        let b = run_turns_scroll_bench(50, tools, 40.0)?;
        println!(
            "scroll 50 turns x {tools} tools: {} items, {} rows, {} frames ({} pinned), step ms: \
             mean {:.2}  p50 {:.2}  p95 {:.2}  p99 {:.2}  max {:.2}",
            b.items,
            b.rows,
            b.frames,
            b.pinned,
            b.total.mean,
            b.total.p50,
            b.total.p95,
            b.total.p99,
            b.total.max,
        );
        ok &= b.rows < 50 * 6 && b.pinned > 0;
        p50s.push(b.total.p50);
    }
    // Hidden steps cost nothing per frame: ten times as many may not double it.
    if let [few, many] = p50s[..] {
        ok &= many < few.max(0.5) * 2.0;
    }
    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        eprintln!("a check failed");
        ExitCode::FAILURE
    })
}
