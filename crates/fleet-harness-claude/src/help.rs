//! The model aliases `claude --help` documents.
//!
//! The help is read-only and needs no account, so it answers before any
//! session ran: it is how the model list learns about an alias (`fable`) the
//! account's `initialize` answer may not carry. The driver runs it once and
//! keeps the result (`ClaudeDriver::models`).

use std::path::Path;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::Command;

/// Longest `claude --help` is given.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);

/// Most of the help that is read (the real one is about 15 KB).
const MAX_BYTES: u64 = 256 * 1024;

/// The alias that stands for "whatever Claude Code defaults to"; not a model.
const DEFAULT_ALIAS: &str = "default";

/// The aliases the help names for `--model`, in order.
///
/// They are the quoted words of the option's own paragraph ("an alias for the
/// latest model (e.g. 'fable', 'opus', or 'sonnet') or a model's full
/// name"); the paragraph ends at the next option.
pub(crate) fn parse_aliases(help: &str) -> Vec<String> {
    let mut lines = help
        .lines()
        .skip_while(|line| !line.trim_start().starts_with("--model "));
    let Some(first) = lines.next() else {
        return Vec::new();
    };
    let rest = lines.take_while(|line| !line.trim_start().starts_with('-'));
    let paragraph = std::iter::once(first)
        .chain(rest)
        .collect::<Vec<_>>()
        .join(" ");
    let mut aliases: Vec<String> = Vec::new();
    // Between quotes: the odd pieces of a split on the quote, but only those
    // a later quote closes (n quotes make n + 1 pieces and n / 2 pairs).
    let pieces: Vec<&str> = paragraph.split('\'').collect();
    let closed = (pieces.len() - 1) / 2;
    for &quoted in pieces.iter().skip(1).step_by(2).take(closed) {
        let is_alias = quoted.starts_with(|c: char| c.is_ascii_lowercase())
            && quoted
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
        if is_alias && quoted != DEFAULT_ALIAS && !aliases.iter().any(|a| a == quoted) {
            aliases.push(quoted.to_owned());
        }
    }
    aliases
}

/// Process creation flag suppressing a visible console for Windows `--help` probes.
#[cfg(windows)]
const HELP_CREATION_FLAGS: u32 = 0x0800_0000;

/// Runs `binary --help` and reads the aliases it documents; `None` when it
/// cannot be run, does not finish within `timeout`, or names none.
///
/// Read-only: no session, no network, no write. A child that outlives
/// `timeout` is killed, and at most 256 KiB of its output is read.
pub(crate) async fn documented_aliases(
    binary: &Path,
    timeout: Duration,
    removals: Option<&fleet_harness::endpoint::GatewayEnvNames>,
) -> Option<Vec<String>> {
    let mut cmd = Command::new(binary);
    cmd.arg("--help")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        cmd.creation_flags(HELP_CREATION_FLAGS);
    }
    let mut child = {
        let names = removals.map(|set| set.read());
        #[cfg(windows)]
        let base_names = match &names {
            Some(names) => super::launch::filter_windows_allowlist(
                super::launch::minimal_env_names(),
                names.iter().map(String::as_str),
            ),
            None => super::launch::minimal_env_names(),
        };
        #[cfg(not(windows))]
        let base_names = super::launch::minimal_env_names();
        fleet_proc::EnvPolicy::allowlist(base_names)
            .with_harness_path()
            .apply(&mut cmd);
        if let Some(names) = &names {
            for name in names.iter() {
                cmd.env_remove(name);
            }
        }
        cmd.spawn().ok()?
    };
    let stdout = child.stdout.take()?;
    let mut help = Vec::new();
    let finished = tokio::time::timeout(timeout, async {
        stdout.take(MAX_BYTES).read_to_end(&mut help).await?;
        // Output cut at the cap leaves the child blocked on a full pipe.
        let _ = child.start_kill();
        child.wait().await
    })
    .await;
    if !matches!(finished, Ok(Ok(_))) {
        return None;
    }
    let aliases = parse_aliases(&String::from_utf8_lossy(&help));
    (!aliases.is_empty()).then_some(aliases)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `claude --help` of 2.1.316, unchanged.
    const HELP: &str = include_str!("../tests/fixtures/claude-2.1.316-help.txt");

    #[test]
    fn the_aliases_come_from_the_model_option_in_order() {
        assert_eq!(parse_aliases(HELP), ["fable", "opus", "sonnet"]);
    }

    #[test]
    fn only_the_model_options_paragraph_counts() {
        // Quoted words elsewhere (`--fallback-model`, examples) are not aliases.
        let help = "\
Options:
  --fallback-model <model>              Fall back to 'haiku' when busy
  --model <model>                       Model for the session. Alias
                                        'sonnet' or 'opus-fast', the 'default'
                                        one, 'Not An Alias', 'sonnet', or a
                                        full name.
  -n, --name <name>                     Name, e.g. 'opus'
";
        assert_eq!(parse_aliases(help), ["sonnet", "opus-fast"]);
    }

    #[test]
    fn help_without_a_model_option_names_nothing() {
        let none: [&str; 0] = [];
        assert_eq!(parse_aliases(""), none);
        assert_eq!(parse_aliases("Usage: claude\n  --print  'opus'\n"), none);
        assert_eq!(parse_aliases("  --model <model>  no quotes here\n"), none);
        // Unterminated quote: the half-open piece is not an alias.
        assert_eq!(parse_aliases("  --model <model>  say 'opus\n"), none);
    }

    #[cfg(unix)]
    mod run {
        use std::os::unix::fs::PermissionsExt;
        use std::path::PathBuf;

        use super::*;

        /// Runs a freshly written script once, so its first exec is not inside a
        /// timed call, retrying while another test's fork still holds it open for
        /// writing (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
        fn warm_up(path: &Path) {
            for _ in 0..500 {
                match std::process::Command::new(path).arg("__warm_up__").status() {
                    Err(e) if e.raw_os_error() == Some(26) => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    status => {
                        assert!(status.is_ok(), "{}: {status:?}", path.display());
                        return;
                    }
                }
            }
            panic!("{} stayed busy (ETXTBSY) for 5 s", path.display());
        }

        fn script(dir: &Path, body: &str) -> PathBuf {
            let path = dir.join("claude");
            std::fs::write(
                &path,
                format!("#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n{body}\n"),
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            warm_up(&path);
            path
        }

        #[tokio::test]
        async fn the_help_is_read_from_the_binary() {
            let dir = tempfile::tempdir().unwrap();
            let fixture = dir.path().join("help.txt");
            std::fs::write(&fixture, HELP).unwrap();
            let binary = script(
                dir.path(),
                &format!(r#"[ "$1" = "--help" ] && cat "{}""#, fixture.display()),
            );
            assert_eq!(
                documented_aliases(&binary, TIMEOUT, None).await.unwrap(),
                ["fable", "opus", "sonnet"]
            );
        }

        #[tokio::test]
        async fn help_probe_uses_harness_fallback_path() {
            const FIXTURE: &str = "FLEET_HELP_PATH_FIXTURE";
            if std::env::var_os(FIXTURE).is_none() {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "help::tests::run::help_probe_uses_harness_fallback_path",
                    ])
                    .env_clear()
                    .env(FIXTURE, "1")
                    .env("PATH", "/fixture/bin")
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stdout)
                );
                return;
            }
            let dir = tempfile::tempdir().unwrap();
            let binary = script(
                dir.path(),
                r#"
                [ "$1" = "--help" ] || exit 1
                case "$PATH" in
                    /fixture/bin:/opt/homebrew/bin:/usr/local/bin) echo "--model <model> 'fallback'" ;;
                    *:/opt/homebrew/bin:/usr/local/bin) exit 1 ;;
                    *) echo "--model <model> 'no-fallback'" ;;
                esac
            "#,
            );
            let only_path =
                std::sync::Arc::new(parking_lot::RwLock::new(["PATH".to_owned()].into()));
            assert_eq!(
                documented_aliases(&binary, TIMEOUT, Some(&only_path)).await,
                Some(vec!["no-fallback".to_owned()])
            );
            assert_eq!(
                documented_aliases(&binary, TIMEOUT, None).await,
                Some(vec!["fallback".to_owned()])
            );
        }

        #[tokio::test]
        async fn a_missing_silent_or_slow_binary_names_nothing() {
            let dir = tempfile::tempdir().unwrap();
            assert!(
                documented_aliases(&dir.path().join("absent"), TIMEOUT, None)
                    .await
                    .is_none()
            );
            let silent = script(dir.path(), "exit 1");
            assert!(documented_aliases(&silent, TIMEOUT, None).await.is_none());

            let slow = script(dir.path(), "exec sleep 30");
            let started = std::time::Instant::now();
            assert!(
                documented_aliases(&slow, Duration::from_millis(200), None)
                    .await
                    .is_none()
            );
            assert!(started.elapsed() < Duration::from_secs(10), "bounded");
        }
    }

    #[cfg(windows)]
    mod windows_run {
        use std::os::windows::process::CommandExt as _;

        use super::*;

        #[tokio::test]
        async fn missing_or_non_claude_binary_returns_none_without_console() {
            let dir = tempfile::tempdir().unwrap();
            assert!(
                documented_aliases(&dir.path().join("absent.exe"), TIMEOUT, None)
                    .await
                    .is_none()
            );
            let self_exe = std::env::current_exe().unwrap();
            assert!(documented_aliases(&self_exe, TIMEOUT, None).await.is_none());

            // Compile a small probe executable that reports an alias only when
            // invoked with `--help` inside a consoleless CREATE_NO_WINDOW group
            // (null console HWND and isolated process list containing only itself).
            let src = dir.path().join("help_probe.rs");
            let exe = dir.path().join("help_probe.exe");
            std::fs::write(
                &src,
                r#"
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetConsoleWindow() -> *mut core::ffi::c_void;
    fn GetConsoleProcessList(list: *mut u32, count: u32) -> u32;
}
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["--child"] {
        let out = std::process::Command::new(std::env::current_exe().unwrap()).arg("--help").output().unwrap();
        print!("{}", String::from_utf8_lossy(&out.stdout));
        return;
    }
    if args != ["--help"] {
        std::process::exit(2);
    }
    let mut pids = [0u32; 8];
    let (hwnd, count) = unsafe {
        (GetConsoleWindow(), GetConsoleProcessList(pids.as_mut_ptr(), 8))
    };
    if hwnd.is_null() && count == 1 && pids[0] == std::process::id() {
        println!("  --model <model>  Model alias (e.g. 'isolated-no-hwnd')");
    } else {
        println!("  --model <model>  Model alias (e.g. 'attached-console')");
    }
}
"#,
            )
            .unwrap();
            let status = std::process::Command::new("rustc")
                .creation_flags(HELP_CREATION_FLAGS)
                .args(["--edition=2024"])
                .arg(&src)
                .arg("-o")
                .arg(&exe)
                .status()
                .expect("compile Windows help probe");
            assert!(status.success(), "rustc probe exited with {status}");
            assert_eq!(HELP_CREATION_FLAGS, 0x0800_0000);
            assert_eq!(
                documented_aliases(&exe, TIMEOUT, None).await,
                Some(vec!["isolated-no-hwnd".to_owned()])
            );
            let inherited = std::process::Command::new(&exe)
                .creation_flags(HELP_CREATION_FLAGS)
                .arg("--child")
                .output()
                .unwrap();
            assert!(inherited.status.success());
            assert_eq!(
                parse_aliases(&String::from_utf8_lossy(&inherited.stdout)),
                ["attached-console"]
            );
        }
    }
}
