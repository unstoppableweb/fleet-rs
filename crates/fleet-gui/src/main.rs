//! `fleet-gui` entry point.

#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]
#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a binary: usage and argument errors go to the terminal"
)]

use fleet_gui::config::{Config, Parsed, USAGE};
use tracing_subscriber::EnvFilter;

fn main() {
    let config = match Config::parse(std::env::args().skip(1)) {
        Ok(Parsed::Run(config)) => config,
        Ok(Parsed::Help) => {
            println!("{USAGE}");
            return;
        }
        Err(error) => {
            eprintln!("fleet-gui: {error}\n\n{USAGE}");
            std::process::exit(2);
        }
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    fleet_gui::app::run(config, env!("FLEET_BUILD_ID_RESOLVED"));
}
