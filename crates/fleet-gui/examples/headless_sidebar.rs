//! Renders the sidebar screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_sidebar
//! ```
//!
//! Writes `sidebar-{trees-open,tree-collapsed,tree-reopened}-{dark,light}.png`
//! into `$FLEET_GUI_SHOT_DIR` (default
//! `target/screenshots`), `sidebar-idle-{collapsed,expanded,nested,regrouped,failed}-{dark,light}.png`
//! (the "Idle Agents" row), `sidebar-queued-{rows,started}-{dark,light}.png`
//! (delegations waiting for admission), `sidebar-silent-{open,closed}-{dark,light}.png`
//! (delegates with no sign of work), `sidebar-other-sessions-{dark,light}.png`
//! (sessions grouped by working directory), and `sidebar-tip-*.png` (the rich
//! tooltip of every row mark: `changes` and `conflict` in dark and light, the
//! rest in dark). Read them to check the gutters (state, harness mark, child
//! count), the auto-collapse and the tooltips. Fails when a mark's tooltip is
//! missing, says the wrong thing, or its hit target is too narrow.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_mark_tip_shots;
use fleet_gui::headless_sidebar::{
    render_idle_group_shots, render_other_sessions_shots, render_queued_shots, render_sidebar_shots,
};

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    let mut paths = render_sidebar_shots(&dir)?;
    paths.extend(render_idle_group_shots(&dir)?);
    paths.extend(render_queued_shots(&dir)?);
    paths.extend(render_other_sessions_shots(&dir)?);
    paths.extend(render_mark_tip_shots(&dir)?);
    for path in paths {
        println!("{}", path.display());
    }
    Ok(())
}
