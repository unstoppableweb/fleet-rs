//! Renders the Idle Agents page, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_idle_page [-- DIR]
//! ```
//!
//! Writes `idle-page-{mixed,large}-{dark,light}.png` into `DIR`, else
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`): a mixed group (every
//! idle state, three harnesses, nested delegates) and a group of 5,000. Read
//! them to check the header, the breakdown and the list rows.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless_idle_page::render_idle_page_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_idle_page_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
