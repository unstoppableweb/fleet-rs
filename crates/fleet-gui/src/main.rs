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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsoleStream {
    Stdout,
    Stderr,
}

#[cfg(any(windows, test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ConsoleAttachPlan {
    attach: bool,
    keep_stdout: bool,
    keep_stderr: bool,
}

const fn should_attach_parent_console_early(config: &Config) -> bool {
    config.exit_after.is_some()
}

#[cfg(any(windows, test))]
const fn plan_console_attach(
    stream: ConsoleStream,
    stdout_valid: bool,
    stderr_valid: bool,
) -> ConsoleAttachPlan {
    let target_valid = match stream {
        ConsoleStream::Stdout => stdout_valid,
        ConsoleStream::Stderr => stderr_valid,
    };
    if target_valid {
        ConsoleAttachPlan {
            attach: false,
            keep_stdout: false,
            keep_stderr: false,
        }
    } else {
        ConsoleAttachPlan {
            attach: true,
            keep_stdout: stdout_valid,
            keep_stderr: stderr_valid,
        }
    }
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "Win32 console APIs connect a detached subsystem binary to its parent console while keeping redirected handles"
)]
fn attach_parent_console_if_needed(stream: ConsoleStream) {
    if !cfg!(debug_assertions) {
        const ATTACH_PARENT_PROCESS: u32 = u32::MAX;
        const STD_OUTPUT_HANDLE: u32 = (-11_i32).cast_unsigned();
        const STD_ERROR_HANDLE: u32 = (-12_i32).cast_unsigned();

        type Handle = std::os::windows::raw::HANDLE;
        unsafe extern "system" {
            fn AttachConsole(dw_process_id: u32) -> i32;
            fn GetStdHandle(n_std_handle: u32) -> Handle;
            fn SetStdHandle(n_std_handle: u32, h_handle: Handle) -> i32;
        }

        let invalid = std::ptr::without_provenance_mut::<std::ffi::c_void>(usize::MAX);
        let is_valid = |handle: Handle| !handle.is_null() && handle != invalid;

        // SAFETY: `GetStdHandle` accepts the documented `STD_*_HANDLE` constants
        // and returns a handle, null, or `INVALID_HANDLE_VALUE`.
        let stdout = unsafe { GetStdHandle(STD_OUTPUT_HANDLE) };
        // SAFETY: same contract as above for `STD_ERROR_HANDLE`.
        let stderr = unsafe { GetStdHandle(STD_ERROR_HANDLE) };

        let plan = plan_console_attach(stream, is_valid(stdout), is_valid(stderr));
        if !plan.attach {
            return;
        }

        // SAFETY: `ATTACH_PARENT_PROCESS` is a documented sentinel value; failure
        // when no parent console exists or one is already attached returns 0.
        if unsafe { AttachConsole(ATTACH_PARENT_PROCESS) } == 0 {
            return;
        }

        if plan.keep_stdout {
            // SAFETY: `stdout` was returned as a valid standard handle by
            // `GetStdHandle` earlier in this function.
            let _ = unsafe { SetStdHandle(STD_OUTPUT_HANDLE, stdout) };
        }
        if plan.keep_stderr {
            // SAFETY: `stderr` was returned as a valid standard handle by
            // `GetStdHandle` earlier in this function.
            let _ = unsafe { SetStdHandle(STD_ERROR_HANDLE, stderr) };
        }
    }
}

fn attach_parent_console_for_platform(stream: ConsoleStream) {
    #[cfg(windows)]
    attach_parent_console_if_needed(stream);
    #[cfg(not(windows))]
    let _ = stream;
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

fn prepare_startup_with(
    config: &Config,
    windows_subsystem: bool,
    attach_console: impl FnOnce(ConsoleStream),
    init_tracing_fn: impl FnOnce(),
) {
    if windows_subsystem && should_attach_parent_console_early(config) {
        attach_console(ConsoleStream::Stderr);
    }
    init_tracing_fn();
}

fn resolve_cli(parsed: Result<Parsed, String>) -> Result<Config, i32> {
    match parsed {
        Ok(Parsed::Run(config)) => Ok(config),
        Ok(Parsed::Help) => {
            attach_parent_console_for_platform(ConsoleStream::Stdout);
            println!("{USAGE}");
            let _ = std::io::stdout().flush();
            Err(0)
        }
        Err(error) => {
            attach_parent_console_for_platform(ConsoleStream::Stderr);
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
    prepare_startup_with(
        &config,
        cfg!(windows),
        attach_parent_console_for_platform,
        init_tracing,
    );
    fleet_gui::app::run(config, env!("FLEET_BUILD_ID_RESOLVED"));
}

#[cfg(test)]
mod tests {
    use fleet_gui::config::{Config, Parsed};

    use super::{
        ConsoleAttachPlan, ConsoleStream, plan_console_attach, prepare_startup_with, resolve_cli,
    };

    #[test]
    fn cli_help_and_invalid_arguments_return_expected_exit_codes() {
        assert_eq!(resolve_cli(Config::parse(["--help".to_owned()])), Err(0));
        assert_eq!(
            resolve_cli(Config::parse(["--unknown-flag".to_owned()])),
            Err(2)
        );
    }

    #[test]
    fn startup_dispatch_attaches_parent_console_before_tracing_for_exit_after() {
        #[derive(Debug, PartialEq, Eq)]
        enum Step {
            Attach(ConsoleStream),
            InitTracing,
        }

        let record = |config: &Config, windows_subsystem: bool| {
            let steps = std::cell::RefCell::new(Vec::new());
            prepare_startup_with(
                config,
                windows_subsystem,
                |stream| steps.borrow_mut().push(Step::Attach(stream)),
                || steps.borrow_mut().push(Step::InitTracing),
            );
            steps.into_inner()
        };

        assert_eq!(record(&Config::default(), true), vec![Step::InitTracing]);

        let Ok(Parsed::Run(normal)) = Config::parse(["--demo".to_owned(), "10".to_owned()]) else {
            panic!("parse failed");
        };
        assert_eq!(record(&normal, true), vec![Step::InitTracing]);

        let Ok(Parsed::Run(timed)) = Config::parse(["--exit-after".to_owned(), "2".to_owned()])
        else {
            panic!("parse failed");
        };
        assert_eq!(
            record(&timed, true),
            vec![Step::Attach(ConsoleStream::Stderr), Step::InitTracing]
        );
        assert_eq!(record(&timed, false), vec![Step::InitTracing]);
    }

    #[test]
    fn console_attach_plan_keeps_redirected_standard_handles() {
        assert_eq!(
            plan_console_attach(ConsoleStream::Stderr, false, false),
            ConsoleAttachPlan {
                attach: true,
                keep_stdout: false,
                keep_stderr: false,
            }
        );
        assert_eq!(
            plan_console_attach(ConsoleStream::Stderr, false, true),
            ConsoleAttachPlan {
                attach: false,
                keep_stdout: false,
                keep_stderr: false,
            }
        );
        assert_eq!(
            plan_console_attach(ConsoleStream::Stderr, true, false),
            ConsoleAttachPlan {
                attach: true,
                keep_stdout: true,
                keep_stderr: false,
            }
        );
        assert_eq!(
            plan_console_attach(ConsoleStream::Stdout, true, false),
            ConsoleAttachPlan {
                attach: false,
                keep_stdout: false,
                keep_stderr: false,
            }
        );
        assert_eq!(
            plan_console_attach(ConsoleStream::Stdout, false, true),
            ConsoleAttachPlan {
                attach: true,
                keep_stdout: false,
                keep_stderr: true,
            }
        );
        assert_eq!(
            plan_console_attach(ConsoleStream::Stdout, true, true),
            ConsoleAttachPlan {
                attach: false,
                keep_stdout: false,
                keep_stderr: false,
            }
        );
    }
}
