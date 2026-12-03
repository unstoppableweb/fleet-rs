//! The agent build guard: `[agents.build]`, the environment fleetd gives the
//! agent processes it spawns, and the `cargo` shim (this binary, run through
//! a symlink named `cargo` or `cargo-clippy`).
//!
//! fleetd owns `$FLEET_HOME/build-guard/`: `bin/` (the shim symlinks, never
//! on any login `PATH`), `slots/` (see [`fleet_proc::build_slots`]) and
//! `claude-env.sh`. Only harness processes see it, through the session
//! environment (ARCHITECTURE section 7, "Agent build guard").

use std::ffi::OsString;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context as _;
use fleet_proc::build_slots::{self, Entry, HELD_ENV, SLOT_DIR_ENV, SLOTS_ENV};
use serde::Deserialize;

/// `[agents]`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AgentsSection {
    pub(crate) build: BuildSection,
}

/// `[agents.build]`: the build environment of fleet-run agents.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BuildSection {
    /// Off: agents get no build environment at all (plain cargo).
    pub(crate) enabled: bool,
    /// `CARGO_BUILD_JOBS` for agents (`0` = leave it unset).
    pub(crate) jobs: u32,
    /// False: set `CARGO_INCREMENTAL=0`. True: add no edit for this variable.
    pub(crate) incremental: bool,
    /// Heavy cargo commands running at once across all agents (`0` = no limit).
    pub(crate) slots: u32,
}

impl Default for BuildSection {
    fn default() -> Self {
        Self {
            enabled: true,
            jobs: 8,
            incremental: false,
            slots: 3,
        }
    }
}

const SHIMS: [&str; 2] = ["cargo", "cargo-clippy"];

fn private_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

/// Writes `path` whole by renaming a sibling into place, so a shim or a
/// `claude` reading it never sees a partial file or a missing link.
fn replace(path: &Path, write: impl FnOnce(&Path) -> std::io::Result<()>) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    write(&tmp)?;
    std::fs::rename(&tmp, path)
}

fn utf8(path: &Path) -> anyhow::Result<&str> {
    path.to_str()
        .with_context(|| format!("{} is not UTF-8", path.display()))
}

/// Sets up `home/build-guard` and returns the session environment edits, or
/// none when the guard is off.
pub(crate) fn prepare(
    home: &Path,
    cfg: &BuildSection,
) -> anyhow::Result<Vec<(String, Option<String>)>> {
    if !cfg.enabled {
        return Ok(Vec::new());
    }
    let root = home.join(build_slots::DIR);
    let bin = root.join("bin");
    let slots = root.join("slots");
    for dir in [&root, &bin, &slots] {
        private_dir(dir).with_context(|| format!("create {}", dir.display()))?;
    }
    let exe = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .context("locate fleetd")?;
    for name in SHIMS {
        let link = bin.join(name);
        replace(&link, |tmp| std::os::unix::fs::symlink(&exe, tmp))
            .with_context(|| format!("link {}", link.display()))?;
    }
    // A smaller count than last run: the slots above it are no longer taken.
    if let Ok(items) = std::fs::read_dir(&slots) {
        for item in items.flatten() {
            let index = item
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("slot-"))
                .and_then(|n| n.parse::<u32>().ok());
            if index.is_some_and(|i| i >= cfg.slots) {
                let _ = std::fs::remove_file(item.path());
            }
        }
    }
    for i in 0..cfg.slots {
        let slot = slots.join(format!("slot-{i}"));
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&slot)
            .with_context(|| format!("create {}", slot.display()))?;
    }
    let bin_str = utf8(&bin)?;
    // Claude's Bash tool replays a login-shell snapshot whose `export PATH`
    // can put `~/.cargo/bin` ahead of the shim; Claude sources this file
    // after the snapshot, before every command.
    let env_file = root.join("claude-env.sh");
    let quoted = bin_str.replace('\'', r"'\''");
    replace(&env_file, |tmp| {
        std::fs::write(tmp, format!("export PATH='{quoted}':\"$PATH\"\n"))?;
        std::fs::set_permissions(tmp, std::fs::Permissions::from_mode(0o400))
    })
    .with_context(|| format!("write {}", env_file.display()))?;

    let daemon_path = std::env::var_os("PATH").unwrap_or_default();
    let path =
        std::env::join_paths(std::iter::once(bin.clone()).chain(
            std::env::split_paths(&daemon_path).filter(|dir| !build_slots::is_shim_dir(dir)),
        ))
        .context("join PATH")?;
    let path = path
        .into_string()
        .map_err(|_| anyhow::anyhow!("PATH is not UTF-8"))?;
    let mut env = vec![
        ("PATH".to_owned(), Some(path)),
        (SLOTS_ENV.to_owned(), Some(cfg.slots.to_string())),
        (SLOT_DIR_ENV.to_owned(), Some(utf8(&slots)?.to_owned())),
        // fleetd started from a guarded cargo must not pass the exemption on.
        (HELD_ENV.to_owned(), None),
        // shortcut: replaces a CLAUDE_ENV_FILE the daemon itself was given;
        // chain to it here if someone ever relies on one.
        (
            "CLAUDE_ENV_FILE".to_owned(),
            Some(utf8(&env_file)?.to_owned()),
        ),
    ];
    if cfg.jobs > 0 {
        env.push(("CARGO_BUILD_JOBS".to_owned(), Some(cfg.jobs.to_string())));
    }
    if !cfg.incremental {
        env.push(("CARGO_INCREMENTAL".to_owned(), Some("0".to_owned())));
    }
    Ok(env)
}

/// Runs the shim when this binary was started as `cargo` or `cargo-clippy`.
pub(crate) fn dispatch() -> Option<ExitCode> {
    let argv0 = std::env::args_os().next()?;
    let name = Path::new(&argv0).file_name()?.to_str()?;
    if name == HOLDER {
        return Some(hold());
    }
    SHIMS.contains(&name).then(|| shim(name))
}

/// argv0 of the process that holds a build's slot (see [`hold`]).
const HOLDER: &str = "fleet-build-slot";

/// Holds the slot lock it was given as stdin until its parent, the build's
/// cargo (the shim's pid, kept across `exec`), is gone: it is then
/// reparented and exits, and the lock goes with it. cargo and what it starts
/// never get the descriptor, so a process a build leaves running cannot keep
/// the slot; a holder killed with the build's process group frees it at once.
fn hold() -> ExitCode {
    let parent = std::env::args()
        .nth(1)
        .and_then(|p| p.parse::<i32>().ok())
        .and_then(rustix::process::Pid::from_raw);
    while parent.is_some() && rustix::process::getppid() == parent {
        std::thread::sleep(Duration::from_millis(100));
    }
    ExitCode::SUCCESS
}

/// Subcommands that compile, and so take a slot. Everything else (`fmt`,
/// `metadata`, `tree`, `--version`, ...) passes straight through.
const HEAVY: &[&str] = &[
    "build", "b", "check", "c", "clippy", "test", "t", "run", "r", "bench", "doc", "d", "nextest",
    "install", "fix", "rustc", "rustdoc", "llvm-cov", "miri", "package", "publish",
];

/// cargo's global options that take a separate value.
const VALUED: &[&str] = &["--config", "-C", "-Z", "--color"];

/// The cargo subcommand in `args`, if any.
fn subcommand(args: &[OsString]) -> Option<&str> {
    let mut args = args.iter().filter_map(|a| a.to_str());
    while let Some(arg) = args.next() {
        if VALUED.contains(&arg) {
            args.next();
        } else if !arg.starts_with('-') && !arg.starts_with('+') {
            return Some(arg);
        }
    }
    None
}

#[expect(clippy::print_stderr, reason = "the shim's only output, for the agent")]
fn shim(name: &str) -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let Some(real) = real_program(name) else {
        eprintln!("fleet: no {name} on PATH besides fleet's build-slot shim");
        return ExitCode::from(127);
    };
    let command = if name == "cargo-clippy" {
        Some("clippy")
    } else {
        subcommand(&args).filter(|s| HEAVY.contains(s))
    };
    let mut cmd = std::process::Command::new(&real);
    cmd.args(&args);
    if let Some(command) = command
        && std::env::var_os(HELD_ENV).is_none()
    {
        match take_slot(command).and_then(|slot| slot.map(hand_over).transpose()) {
            Ok(Some(())) => {
                cmd.env(HELD_ENV, "1");
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("fleet: build slots unavailable ({error:#}); running without one");
            }
        }
    }
    let error = cmd.exec();
    eprintln!("fleet: could not run {}: {error}", real.display());
    ExitCode::from(126)
}

/// Waits for a slot (one line on stderr while it does, nothing on stdout)
/// and returns its locked file. `None`: no limit.
#[expect(clippy::print_stderr, reason = "the shim's only output, for the agent")]
fn take_slot(command: &str) -> anyhow::Result<Option<std::fs::File>> {
    let slots: usize = match std::env::var(SLOTS_ENV) {
        Ok(n) => n.parse().context(SLOTS_ENV)?,
        Err(_) => 0,
    };
    let Some(dir) = std::env::var_os(SLOT_DIR_ENV).filter(|_| slots > 0) else {
        return Ok(None);
    };
    let dir = PathBuf::from(dir);
    let entry = Entry::current(command);
    let start = entry.pid as usize % slots;
    let mut waiter = None;
    let file = loop {
        if let Some((_, file)) = build_slots::try_acquire(&dir, slots, start, &entry)? {
            break file;
        }
        if waiter.is_none() {
            eprintln!("fleet: waiting for a build slot ({slots} in use)");
            // Only for `fleet build-slots`: a sandbox may not let it be written.
            waiter = Some(build_slots::wait_record(&dir, &entry).ok());
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    drop(waiter);
    Ok(Some(file))
}

/// Gives the slot to a [`hold`]er child; this process's own descriptor is
/// close-on-exec, so the cargo it becomes does not have it.
fn hand_over(slot: std::fs::File) -> anyhow::Result<()> {
    std::process::Command::new(std::env::current_exe().context("locate fleetd")?)
        .arg0(HOLDER)
        .arg(std::process::id().to_string())
        .stdin(slot)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .context("start the slot holder")?;
    Ok(())
}

/// The first `name` on `PATH` that is neither this binary nor in a shim
/// directory, so the shim never runs itself and rustup proxies
/// (`cargo +nightly`) keep working.
fn real_program(name: &str) -> Option<PathBuf> {
    let me = std::env::current_exe().and_then(std::fs::metadata).ok()?;
    let path = std::env::var_os("PATH")?;
    // Another fleet's shim (a fleetd started by an agent) would pick this one
    // in turn, and the two would exec each other forever.
    std::env::split_paths(&path)
        .filter(|dir| !build_slots::is_shim_dir(dir))
        .map(|dir| dir.join(name))
        .find(|candidate| {
            std::fs::metadata(candidate).is_ok_and(|m| {
                m.is_file()
                    && m.permissions().mode() & 0o111 != 0
                    && (m.dev(), m.ino()) != (me.dev(), me.ino())
            })
        })
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use super::*;

    fn sub(args: &[&str]) -> Option<String> {
        let args: Vec<OsString> = args.iter().map(OsStr::new).map(OsStr::to_owned).collect();
        subcommand(&args).map(str::to_owned)
    }

    #[test]
    fn finds_the_subcommand_past_global_options() {
        assert_eq!(sub(&["+nightly", "build"]).as_deref(), Some("build"));
        assert_eq!(
            sub(&["--config", "a=1", "-C", "dir", "test"]).as_deref(),
            Some("test")
        );
        assert_eq!(sub(&["--version"]), None);
        assert_eq!(sub(&["-q", "fmt", "--check"]).as_deref(), Some("fmt"));
    }
}
