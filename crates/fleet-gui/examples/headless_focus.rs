//! Checks composer focus through real GPUI input, headlessly: a chosen session
//! takes the keyboard into its composer, drafts and carets come back per
//! session, and dialogs, renames and disabled composers keep their keyboard.
//! No window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_focus
//! ```

#![expect(
    clippy::print_stdout,
    reason = "an example: the pass line is the output"
)]

use anyhow::Result;
use fleet_gui::headless::run_focus_check;

fn main() -> Result<()> {
    run_focus_check()?;
    println!("composer focus: all checks passed");
    Ok(())
}
