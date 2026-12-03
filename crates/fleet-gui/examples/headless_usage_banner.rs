//! Renders the usage-banner screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_usage_banner
//! ```
//!
//! Writes `usage-banner-{opened,updated,crossed,reset}-{dark,light}.png` into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`), and fails if a banner is
//! not where the thresholds put it.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless_usage_banner::render_usage_banner_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_usage_banner_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
