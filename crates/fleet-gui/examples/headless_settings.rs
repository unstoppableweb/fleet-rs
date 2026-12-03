//! Renders only the Settings screenshots, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_settings [-- <out-dir>]
//! ```
//!
//! Writes `settings-{general,daemon,harnesses,setting-sources,limits,limits-stored,plugins,account-proxy}-{dark,light}.png`
//! (and `settings-harnesses-antigravity{,-sign-in}-{dark,light}.png`),
//! (and `settings-setting-sources-{saving,old-daemon}-dark.png`,
//! `settings-limits-{invalid,saving,old-daemon}-dark.png`),
//! the endpoint form and test shots (`settings-endpoint-*`), the account proxy
//! card in each state (`settings-proxy-*`) and the removal
//! confirmation into the first argument, else `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`),
//! checking the click, key and form paths on the way.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_settings_shots;

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("FLEET_GUI_SHOT_DIR"))
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_settings_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
