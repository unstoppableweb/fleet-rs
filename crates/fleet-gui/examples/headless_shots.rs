//! Renders the design screenshots headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_shots
//! ```
//!
//! Writes `design-{dark,light}-{session,worktree}.png`, the attached-worktree shots
//! (`attach-{project-page-before-scan,project-page,open-existing,worktree-page,detach,refused}-{dark,light}.png`) and the session-view shots
//! (`session-`, `approval-`, `picker-`, `remove-worktree-`, `tab-menu-` in dark and
//! light), the plugins & skills shots (`plugins-{session,project,unsupported,empty}-*.png`),
//! the plugin manager shots (`plugins-manager-*`, `plugins-add-*`,
//! `plugins-marketplace-*`, `plugins-remove-*`) and the composer's `/` typeahead shots
//! (`typeahead-{open,filtered,navigated,show-all,show-all-highlighted,empty,discovering,codex-dollar,codex-slash}-{dark,light}.png`)
//! and the composer's text-selection shots
//! (`selection-{newlines,wrapped,scrolled}-{down,up}-{dark,light}.png`)
//! into `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`). Read the PNGs to check fonts, icons, colours
//! and layout. See `fleet_gui::headless` for how this avoids the window server.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::{
    SHOT_SESSIONS, render_attach_shots, render_attachment_shots, render_design_shots,
    render_manager_shots, render_plugin_shots, render_selection_shots, render_session_shots,
    render_state_shots, render_typeahead_shots,
};

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    let sessions = std::env::var("FLEET_GUI_SHOT_SESSIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(SHOT_SESSIONS);
    for path in render_design_shots(&dir, sessions)?
        .into_iter()
        .chain(render_session_shots(&dir)?)
        .chain(render_attach_shots(&dir)?)
        .chain(render_plugin_shots(&dir)?)
        .chain(render_manager_shots(&dir)?)
        .chain(render_typeahead_shots(&dir)?)
        .chain(render_attachment_shots(&dir)?)
        .chain(render_selection_shots(&dir)?)
        .chain(render_state_shots(&dir)?)
    {
        println!("{}", path.display());
    }
    Ok(())
}
