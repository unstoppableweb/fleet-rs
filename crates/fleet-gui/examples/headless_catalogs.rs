//! The catalog-change check, headlessly: no window is ever opened.
//!
//! ```text
//! cargo run --release --features headless --example headless_catalogs
//! ```
//!
//! Delivers bursts of `catalog_changed` events with each page that shows a
//! catalog open (the plugin manager, Settings' sections, a project's plugins
//! panel) and with none open, prints what each burst made the app ask the
//! daemon for, and exits non-zero unless an open page read its own list once
//! per burst and a closed one read nothing and notified nothing.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "an example: the report is the output"
)]

use std::process::ExitCode;

use fleet_gui::headless::run_catalog_check;

fn main() -> ExitCode {
    match run_catalog_check() {
        Ok(steps) => {
            for step in &steps {
                println!(
                    "{:<38} {} notifies  sent {:?}",
                    step.name, step.notifies, step.sent
                );
            }
            println!("ok");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error:#}");
            ExitCode::FAILURE
        }
    }
}
