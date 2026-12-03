//! Renders the transcript's markdown screenshots headlessly: no window is ever
//! opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_markdown
//! ```
//!
//! Writes `markdown-{table,table-wide,audit-text,audit-lists,audit-blocks,audit-tables}-{dark,light}.png`
//! and the streaming-table states `markdown-stream-{header,delimiter,row}-dark.png`
//! into `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`). Read them to check
//! the table (header, rules, alignment, wrapping, scrolling) and every other
//! markdown construct.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_markdown_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_markdown_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
