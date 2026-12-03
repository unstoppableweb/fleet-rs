//! The idle-frame check, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_idle [-- SESSIONS [SECONDS]]
//! cargo run --release --features headless --example headless_idle -- gpu [WIDTH HEIGHT]
//! ```
//!
//! The first form simulates `SECONDS` (default 150) of an idle, connected
//! daemon per scene (a status poll every two seconds, events that re-send what
//! the app holds) over a demo fleet of `SESSIONS` (default 400), counts the
//! frames drawn, and exits non-zero unless every scene drew only the clock's
//! minute wakes (`docs/design/motion.md`, "An idle window draws nothing").
//!
//! The second form (macOS) renders single frames of the demo fleet on the GPU
//! at `WIDTH`x`HEIGHT` logical pixels (default 1360x860, drawn at 2x) and
//! prints this process's `footprint` before, right after, and 1.5 s after
//! each: what one frame costs in GPU memory.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "an example: the report is the output"
)]

use std::process::{Command, ExitCode};
use std::time::Duration;

use anyhow::{Context as _, Result};
use fleet_gui::headless::{HeadlessApp, SHOT_SESSIONS, run_idle_check};
use fleet_gui::model::{ExpandDefaults, Model};
use fleet_gui::theme::ThemeMode;
use gpui::{px, size};

fn main() -> Result<ExitCode> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("gpu") {
        let num =
            |ix: usize, default: f32| args.get(ix).and_then(|a| a.parse().ok()).unwrap_or(default);
        gpu(num(1, 1360.0), num(2, 860.0))?;
        return Ok(ExitCode::SUCCESS);
    }
    let num =
        |ix: usize, default: u64| args.get(ix).and_then(|a| a.parse().ok()).unwrap_or(default);
    let sessions = usize::try_from(num(0, 400)).unwrap_or(400);
    let seconds = num(1, 150);
    let scenes = run_idle_check(sessions, seconds)?;
    let mut ok = true;
    for scene in &scenes {
        println!(
            "{:<16} {:>4} s  {:>3} heartbeats  {:>2} frames (clock owed {})  {} state notifies  \
             {} requests  {} canopy reads  {}",
            scene.name,
            scene.seconds,
            scene.heartbeats,
            scene.frames,
            scene.expected_frames,
            scene.notifies,
            scene.requests,
            scene.canopy_reads,
            if scene.passed() { "ok" } else { "FAIL" },
        );
        ok &= scene.passed();
    }
    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        eprintln!("an idle window drew frames nothing asked for");
        ExitCode::FAILURE
    })
}

/// Renders frames on the GPU and prints the process footprint around them.
fn gpu(width: f32, height: f32) -> Result<()> {
    let world = fleet_gui::bridge::DemoWorld::new(SHOT_SESSIONS);
    let model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
    let mut app = HeadlessApp::new(size(px(width), px(height)), ThemeMode::Dark, model)?;
    footprint("before any GPU frame")?;
    for frame in 1..=2 {
        app.render_gpu_frame()?;
        footprint(&format!("right after GPU frame {frame}"))?;
        std::thread::sleep(Duration::from_millis(1500));
        footprint(&format!("1.5 s after GPU frame {frame}"))?;
    }
    Ok(())
}

/// Prints `footprint`'s total and its graphics lines for this process.
fn footprint(label: &str) -> Result<()> {
    let out = Command::new("footprint")
        .args(["-p", &std::process::id().to_string()])
        .output()
        .context("running footprint (macOS only)")?;
    println!("{label}:");
    for line in String::from_utf8_lossy(&out.stdout).lines().filter(|line| {
        line.contains("Footprint:") || line.contains("(graphics)") || line.contains("IOSurface")
    }) {
        println!("    {}", line.trim());
    }
    Ok(())
}
