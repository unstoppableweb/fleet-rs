//! Renders the "Import from Canopy" screenshots and times the checklist,
//! headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_import [-- ITEMS FRAMES]
//! ```
//!
//! Writes `import-*.png` into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`), then prints the CPU frame time of a checklist of
//! `ITEMS` items (default 4,096, the most a plan holds) over `FRAMES` frames
//! (default 300) in which one item is ticked each frame.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths and the timing are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::{render_import_shots, run_import_bench};

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_import_shots(&dir)? {
        println!("{}", path.display());
    }
    let mut args = std::env::args().skip(1).map(|a| a.parse::<usize>());
    let items = args.next().transpose()?.unwrap_or(4096);
    let frames = args.next().transpose()?.unwrap_or(300);
    let bench = run_import_bench(items, frames)?;
    let p = bench.frame;
    println!(
        "import checklist: {} items, {} rows; scan answer {:.1} ms; frame ms over {} frames: \
         mean {:.2}  p50 {:.2}  p95 {:.2}  max {:.2}",
        bench.items, bench.rows, bench.scan_apply_ms, p.n, p.mean, p.p50, p.p95, p.max
    );
    Ok(())
}
