//! Lifecycle screenshots and event/interaction regressions. Never opens a window.
#![expect(clippy::print_stdout, reason = "the example reports its artifacts")]

use std::path::PathBuf;

fn main() -> anyhow::Result<()> {
    let dir = std::env::args_os().nth(1).map_or_else(
        || PathBuf::from("target/screenshots/readiness"),
        PathBuf::from,
    );
    for path in fleet_gui::headless::render_readiness_shots(&dir)? {
        println!("{}", path.display());
    }
    println!("worktree readiness: all event and interaction checks passed");
    Ok(())
}
