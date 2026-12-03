//! Renders only the plugins screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_plugins
//! ```
//!
//! Writes the plugins & skills panel shots (`plugins-session-{dark,light}.png`,
//! `plugins-unsupported-dark.png`, `plugins-project-dark.png`,
//! `plugins-empty-dark.png`) and the plugin manager shots
//! (`plugins-manager-*`, `plugins-add-*`, `plugins-marketplace-*`,
//! `plugins-remove-*`, and the notices) into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`). The same files are part of `headless_shots`.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::{render_manager_shots, render_plugin_shots};

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_plugin_shots(&dir)?
        .into_iter()
        .chain(render_manager_shots(&dir)?)
    {
        println!("{}", path.display());
    }
    Ok(())
}
