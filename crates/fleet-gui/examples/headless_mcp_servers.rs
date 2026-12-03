//! Renders the managed MCP server shots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_mcp_servers [-- <out-dir>]
//! ```
//!
//! Writes Settings > MCP servers (`mcp-settings-*`: empty, populated with
//! every status and the plugins' servers, the add and edit forms (OAuth, stored values, stdio), the removal
//! confirmation) and the panel's toggles (`mcp-toggles-*`: a project's
//! defaults, a session's selection with `pending`, many servers and no
//! plugins, also in a 600px window) into the first argument,
//! else `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`).

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::{render_mcp_server_shots, render_mcp_toggle_shots};

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_mcp_server_shots(&dir)?
        .into_iter()
        .chain(render_mcp_toggle_shots(&dir)?)
    {
        println!("{}", path.display());
    }
    Ok(())
}
