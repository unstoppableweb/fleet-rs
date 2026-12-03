//! Renders PR status screenshots through the real GPUI views, without opening a window.
//!
//! Writes the sidebar, tooltip, worktree detail, and daemon GitHub status
//! matrix into `FLEET_GUI_SHOT_DIR` (default `target/screenshots`).

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_pr_status_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_pr_status_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
