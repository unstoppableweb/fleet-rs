//! Renders the scheduled-send screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_scheduled [-- <out-dir>]
//! ```
//!
//! Writes `scheduled-{page,chips,edit}-{dark,light}.png` into the first
//! argument, else `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`),
//! checking on the way that Cancel and Save send what they say and that a send
//! that goes out leaves.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_scheduled_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_scheduled_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
