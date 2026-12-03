//! Renders and checks the sidebar reorder flow through real GPUI input,
//! headlessly. No window is opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_reorder -- [OUT_DIR]
//! ```
//!
//! Writes `reorder-{drag,idle-drag,result}-{dark,light}.png` into `OUT_DIR`,
//! `$FLEET_GUI_SHOT_DIR`, or `target/screenshots`. Check the drag preview at
//! the pointer, each insertion line's slot and indent, the idle group's
//! sibling-only target, and the daemon-confirmed order with the delegate tree
//! still under its moved session.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_reorder_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_reorder_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
