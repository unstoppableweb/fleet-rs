//! Headless frame-timing bench: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_bench [-- SESSIONS FRAMES EVENTS_PER_FRAME]
//! ```
//!
//! `headless_bench nav [SESSIONS FRAMES EVENTS_PER_FRAME]` is the fleet bench with a
//! sidebar search on and the sidebar scrolling every frame (the sticky rows).
//!
//! `headless_bench session-tables [ITEMS [FRAMES [APPENDS_PER_SEC]]]` is the same with
//! replies that hold 20-row markdown tables (400 items is 200 tables).
//!
//! `headless_bench session [ITEMS [FRAMES [APPENDS_PER_SEC]]]` instead opens a long
//! transcript (default 10,000 items) and renders frames while 50 items per second are
//! appended and the last row streams text.
//!
//! Renders `FRAMES` frames (default 600) of a `SESSIONS`-session demo fleet (default
//! 10,000), applying `EVENTS_PER_FRAME` synthetic events (default 33, about 2,000
//! per second at 60 Hz) before each, and prints mean/p95 CPU time per frame and
//! RSS. GPU time and presentation are not included.

#![expect(clippy::print_stdout, reason = "an example: the report is the output")]

use anyhow::Result;
use fleet_gui::headless::{BenchConfig, SessionBenchConfig, run_bench, run_session_bench};

fn main() -> Result<()> {
    let mut raw = std::env::args().skip(1).peekable();
    if let Some(mode) = raw.next_if(|a| a == "session" || a == "session-tables") {
        return session(mode == "session-tables", raw.map(|a| a.parse::<usize>()));
    }
    let nav = raw.next_if(|a| a == "nav").is_some();
    let mut args = raw.map(|a| a.parse::<usize>());
    let defaults = BenchConfig::default();
    let mut next = |default: usize| args.next().transpose().map(|v| v.unwrap_or(default));
    let config = BenchConfig {
        sessions: next(defaults.sessions)?,
        frames: next(defaults.frames)?,
        events_per_frame: next(defaults.events_per_frame)?,
        query: nav.then_some("fix"),
        scroll: nav,
        ..defaults
    };
    let report = run_bench(config)?;
    let ms = |p: fleet_gui::perf::Percentiles| {
        format!(
            "mean {:.2}  p50 {:.2}  p95 {:.2}  p99 {:.2}  max {:.2}",
            p.mean, p.p50, p.p95, p.p99, p.max
        )
    };
    println!(
        "headless bench: {} sessions, {} rows, {} frames, {} events/frame ({} events applied), \
         search {:?}, scrolling {}",
        config.sessions,
        report.rows,
        report.frames,
        config.events_per_frame,
        report.events,
        config.query,
        config.scroll
    );
    println!("  frame  (render..paint) ms: {}", ms(report.frame));
    println!("  apply  (one batch)     ms: {}", ms(report.apply));
    println!("  total  (apply + draw)  ms: {}", ms(report.total));
    match report.rss_bytes {
        Some(b) => println!(
            "  rss: {:.1} MiB",
            f64::from(u32::try_from(b >> 10).unwrap_or(u32::MAX)) / 1024.0
        ),
        None => println!("  rss: unavailable"),
    }
    Ok(())
}

/// `session[-tables] [ITEMS [FRAMES [APPENDS_PER_SEC]]]`: a long transcript,
/// tail-following. `session-tables` fills it with replies holding 20-row tables
/// (400 items is 200 tables).
fn session(
    tables: bool,
    mut args: impl Iterator<Item = Result<usize, std::num::ParseIntError>>,
) -> Result<()> {
    let defaults = SessionBenchConfig::default();
    let mut next = |default: usize| args.next().transpose().map(|v| v.unwrap_or(default));
    let config = SessionBenchConfig {
        items: next(defaults.items)?,
        frames: next(defaults.frames)?,
        appends_per_sec: next(defaults.appends_per_sec)?,
        tables,
        ..defaults
    };
    let report = run_session_bench(config)?;
    let ms = |p: fleet_gui::perf::Percentiles| {
        format!(
            "mean {:.2}  p50 {:.2}  p95 {:.2}  p99 {:.2}  max {:.2}",
            p.mean, p.p50, p.p95, p.p99, p.max
        )
    };
    println!(
        "headless session bench: {} items opened, {} rows at the end, {} frames, {} appends/s \
         ({} appended, {} stream deltas), following tail: {}",
        config.items,
        report.rows,
        config.frames,
        config.appends_per_sec,
        report.appended,
        report.deltas,
        report.following
    );
    println!("  frame  (render..paint) ms: {}", ms(report.frame));
    println!("  total  (apply + draw)  ms: {}", ms(report.total));
    println!("  idle   (nothing new)   ms: {}", ms(report.idle_total));
    match report.rss_bytes {
        Some(b) => println!(
            "  rss: {:.1} MiB",
            f64::from(u32::try_from(b >> 10).unwrap_or(u32::MAX)) / 1024.0
        ),
        None => println!("  rss: unavailable"),
    }
    Ok(())
}
