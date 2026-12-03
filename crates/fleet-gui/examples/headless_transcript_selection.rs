//! Headless interaction checks and screenshots for selecting transcript text.
//!
//! ```text
//! cargo run -p fleet-gui --features headless --example headless_transcript_selection
//! ```
//!
//! Writes `transcript-selection-{dark,light}.png` and
//! `transcript-selection-steps-dark.png` into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`). Read all three screenshots.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written path is the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::run_transcript_selection_check;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in run_transcript_selection_check(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
