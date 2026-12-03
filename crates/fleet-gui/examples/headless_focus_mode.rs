//! Focus Mode renders. Never opens an on-screen window.
use anyhow::Result;
use std::path::PathBuf;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    fleet_gui::headless::render_focus_mode_shots(&dir)?;
    Ok(())
}
