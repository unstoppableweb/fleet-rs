//! Links in the transcript, checked headlessly: a click opens its address
//! through the opener seam (recorded, so nothing opens), a click on plain text
//! or a drag across a link does not, and a hovered link shows its address.
//! Exits with an error at the first check that does not hold.
//!
//! ```text
//! cargo run --features headless --example headless_links
//! ```
//!
//! Writes `links-hover-dark.png` (a link hovered, its address above it) and
//! `links-leave-dark.png` (the pointer moved onto plain text: no address) into
//! `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`). Read both.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written path is the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::run_link_check;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in run_link_check(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
