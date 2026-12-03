//! Renders the question-card screenshots, headlessly: no window is ever
//! opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_questions
//! ```
//!
//! Writes `question-{single,answered,stepper-multi,preview,secret,stepper-last,async,long-answer}-{dark,light}.png`
//! into `$FLEET_GUI_SHOT_DIR` (default `target/screenshots`), after answering
//! through the real key bindings and checking what the app sent; the run
//! fails when a step does not behave.

#![expect(
    clippy::print_stdout,
    reason = "an example: the written paths are the output"
)]

use std::path::PathBuf;

use anyhow::Result;
use fleet_gui::headless::render_question_shots;

fn main() -> Result<()> {
    let dir = std::env::var_os("FLEET_GUI_SHOT_DIR")
        .map_or_else(|| PathBuf::from("target/screenshots"), PathBuf::from);
    for path in render_question_shots(&dir)? {
        println!("{}", path.display());
    }
    Ok(())
}
