//! Renders the background-work screenshots, headlessly: no window is ever
//! opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_background
//! ```
//!
//! Writes `background-{closed,open}-{dark,light}.png`, `background-none-dark.png`
//! `background-delegate-{closed,open}-{dark,light}.png`
//! and `background-running-dark.png` into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`). Read them to check the drawer, the header and the
//! sidebar's waiting glyph and roll-ups.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless_background::render_background_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_background_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
