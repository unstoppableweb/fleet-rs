//! Renders only the attachment screenshots, headlessly: no window is ever
//! opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_attachments
//! ```
//!
//! Writes `attachments-{drop-target,composer,sent}-{dark,light}.png` into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`) after dropping,
//! pasting and removing files through the real composer. The same files are
//! part of `headless_shots`.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_attachment_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_attachment_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
