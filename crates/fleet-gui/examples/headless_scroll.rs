//! Renders the composer's scrolling checks headlessly: a long draft opened at its
//! end, scrolled with the wheel to the top, the middle and the bottom, and
//! shown again when typing asks for the caret. No window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_scroll
//! ```
//!
//! Writes `composer-scrolled-middle-{dark,light}.png` (the caret off screen,
//! the view in the middle of the draft) into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`), after checking every step; the run fails when a step
//! does not hold.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_scroll_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_scroll_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
