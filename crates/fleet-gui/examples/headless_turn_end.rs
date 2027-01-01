//! Renders the turn-end screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_turn_end
//! ```
//!
//! Writes `turn-end-{limit,failed}-{normal,focus}-{dark,light}.png`,
//! `turn-end-long-{dark,light}.png` and `turn-end-cleared-dark.png` into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`): a session opened after
//! its turn stopped early, in the normal view and in Focus Mode (the banner above
//! the composer, the row in the transcript where the turn stopped, and the idle
//! dot in the failed ink in the sidebar), then an interrupted turn, an error
//! notice and a long reason, then the same session once a later turn completed.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless_turn_end::render_turn_end_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_turn_end_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
