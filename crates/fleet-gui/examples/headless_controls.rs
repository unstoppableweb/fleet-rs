//! Renders the screenshots of the add-project dialog, projects being
//! prepared, and the model and thinking-effort controls, headlessly: no
//! window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_controls
//! ```
//!
//! Writes `add-project-*`, `project-{preparing,failed,ready}-dark.png`,
//! `picker-*`, `composer-*` and `remove-session-{dark,light}` PNGs into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`). Read them to check
//! the layout and the open menus.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless_controls::render_control_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_control_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
