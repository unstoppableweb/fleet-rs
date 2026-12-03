//! Renders the session header screenshots and runs the actions-menu checks,
//! headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_header
//! ```
//!
//! Writes `header-{subagents-open,subagents-closed,plain,menu,menu-keyboard}-*`,
//! `header-tip-{park,fork-disabled,stop,stop-tree}-*` (dark and light),
//! `header-tip-fork-dark`, `header-menu-stopped-dark` and
//! `header-tip-stop-disabled-dark` into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`), and fails when the `…` menu's rows, their order,
//! ink or availability, or what they send, are not the header's rules.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_header_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_header_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
