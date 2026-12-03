//! Capture and check session authentication without opening an on-screen window.
#![expect(clippy::print_stdout, reason = "example paths are its output")]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_session_auth_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_session_auth_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
