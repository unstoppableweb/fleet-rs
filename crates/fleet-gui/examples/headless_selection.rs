//! Renders only the composer text-selection screenshots, headlessly: no window
//! is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_selection
//! ```
//!
//! Writes `selection-{newlines,wrapped,scrolled}-{down,up}`, `selection-caret-*`
//! (the caret at soft wraps) and `selection-drag-{above,below}` (a drag that left
//! the input), each `-{dark,light}.png`, into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`) after checking that the highlight covers the rows of the
//! selected text, the caret sits on the row it is drawn on, and the drag follows
//! the pointer out of the input.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_selection_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_selection_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
