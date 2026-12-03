//! Worktree diff-stat screenshots, rendered headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_diff_stats
//! ```
//!
//! Writes `diff-stats-sidebar-{dark,light}.png`,
//! `diff-stats-detail-{dark,light}.png`, and
//! `diff-stats-detail-nobase-{dark,light}.png` into `$FLEET_GUI_SHOT_DIR`
//! (default `target/screenshots`). Read them to check sidebar stat formatting,
//! truncation and selection, plus the worktree detail's committed and
//! uncommitted sections and notes.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in fleet_gui::headless_diff_stats::render_diff_stats_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
