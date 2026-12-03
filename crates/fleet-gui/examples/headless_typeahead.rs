//! Renders only the composer typeahead screenshots, headlessly: no window is
//! ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_typeahead
//! ```
//!
//! Writes `typeahead-{open,filtered,navigated,show-all,show-all-highlighted,empty,discovering,codex-dollar,codex-slash}-{dark,light}.png`
//! into `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`) after checking the
//! keyboard path through the real bindings. The same files are part of
//! `headless_shots`.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_typeahead_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_typeahead_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
