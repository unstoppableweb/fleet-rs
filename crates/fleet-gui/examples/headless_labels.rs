//! Renders the worktree-label screenshots and runs the edit-flow checks,
//! headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_labels
//! ```
//!
//! Writes `label-page-*`, `label-edit-*` and `label-project-page-*` PNGs
//! (dark and light) into `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`).
//! Read them to check the title with the branch under it, the inline field,
//! the sidebar rows and the project page's list.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_label_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_label_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
