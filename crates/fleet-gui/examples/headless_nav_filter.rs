//! Renders the sidebar's search, Filter menu and sticky parent rows through
//! the real GPUI views, headlessly.
#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_nav_filter_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_nav_filter_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
