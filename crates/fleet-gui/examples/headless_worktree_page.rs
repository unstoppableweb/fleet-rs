//! No native window or application is opened. Detection reads installed icons;
//! the launcher is a fake, including when the menu is exercised.
#![expect(clippy::print_stdout, reason = "example output is the artifact list")]
use std::path::PathBuf;
fn main() -> anyhow::Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in fleet_gui::headless::render_worktree_page_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
