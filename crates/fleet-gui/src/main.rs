//! `fleet-gui` entry point.

#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]
#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a binary: usage and argument errors go to the terminal"
)]

use std::io::Write as _;

use fleet_gui::config::{Config, Parsed, USAGE};
use tracing_subscriber::EnvFilter;

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "AttachConsole connects a detached subsystem binary to its parent console for CLI output"
)]
fn attach_parent_console_if_detached() {
    if !cfg!(debug_assertions) {
        const ATTACH_PARENT_PROCESS: u32 = u32::MAX;
        unsafe extern "system" {
            fn AttachConsole(dw_process_id: u32) -> i32;
        }
        // SAFETY: `ATTACH_PARENT_PROCESS` is a documented sentinel value; failure
        // when no parent console exists or one is already attached is ignored.
        let _ = unsafe { AttachConsole(ATTACH_PARENT_PROCESS) };
    }
}

fn resolve_cli(parsed: Result<Parsed, String>) -> Result<Config, i32> {
    match parsed {
        Ok(Parsed::Run(config)) => Ok(config),
        Ok(Parsed::Help) => {
            #[cfg(windows)]
            attach_parent_console_if_detached();
            println!("{USAGE}");
            let _ = std::io::stdout().flush();
            Err(0)
        }
        Err(error) => {
            #[cfg(windows)]
            attach_parent_console_if_detached();
            eprintln!("fleet-gui: {error}\n\n{USAGE}");
            let _ = std::io::stderr().flush();
            Err(2)
        }
    }
}

fn main() {
    let config = match resolve_cli(Config::parse(std::env::args().skip(1))) {
        Ok(config) => config,
        Err(0) => return,
        Err(code) => std::process::exit(code),
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    fleet_gui::app::run(config, env!("FLEET_BUILD_ID_RESOLVED"));
}

#[cfg(test)]
mod tests {
    use fleet_gui::config::Config;

    use super::resolve_cli;

    #[test]
    fn cli_help_and_invalid_arguments_return_expected_exit_codes() {
        assert_eq!(resolve_cli(Config::parse(["--help".to_owned()])), Err(0));
        assert_eq!(
            resolve_cli(Config::parse(["--unknown-flag".to_owned()])),
            Err(2)
        );
    }
}
