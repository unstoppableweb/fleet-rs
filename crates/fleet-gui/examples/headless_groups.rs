//! Renders and checks worktree groups in the sidebar through real GPUI
//! input, headlessly. No window is opened.
//!
//! ```text
//! cargo run --features headless --example headless_groups -- [OUT_DIR]
//! ```
//!
//! Exits non-zero when a check fails: the header, rail and count, the empty
//! state, collapse (saved for `gui.json`), the row menu's group items, the
//! configure popover, the drop targets, and the gate (no `worktree.groups`,
//! no group anywhere). Writes `groups-{sidebar,drag,menu,popover}-{dark,light}.png`
//! into `OUT_DIR`, `$FLEET_GUI_SHOT_DIR`, or `target/screenshots`.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_group_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_group_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
