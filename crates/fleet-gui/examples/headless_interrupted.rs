//! Renders the Interrupted Sessions screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_interrupted [-- <out-dir>]
//! ```
//!
//! Writes `interrupted-{nav,page}-{dark,light}.png`, `interrupted-empty-dark.png`
//! and `settings-on-restart-{dark,light}.png` into the first argument, else
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`), checking on the way
//! that the sidebar row shows only in manual mode and that the page's buttons
//! send what they say.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_interrupted_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_interrupted_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
