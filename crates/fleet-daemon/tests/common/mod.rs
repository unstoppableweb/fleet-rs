//! Helpers shared by the daemon's integration tests that count git processes,
//! restart the daemon over a watched repository, and feed it watcher events.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test binary uses a different subset of this shared module"
)]

#[cfg(unix)]
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

use fleet_daemon::test_support::FakeWatchSource;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How long a test waits for something that depends on the OS reporting a
/// file change. See `tests/attach.rs` for why it is this long.
pub const EVENT_WAIT: Duration = Duration::from_secs(120);

/// A `git` wrapper that appends its working directory and arguments to a log
/// before running the real one, so a test can say exactly which git processes
/// the daemon ran (`for-each-ref` once, no `worktree list`, no `rev-parse`)
/// and *where*, not just how many.
#[cfg(unix)]
pub struct GitLog {
    pub log: PathBuf,
    pub wrapper: PathBuf,
    /// While this file exists, each `git status` waits after it is logged, one
    /// minute at most: a test that is killed leaves no process.
    pub hold: PathBuf,
}

/// Runs a freshly written script once, so its first exec is not inside a timed
/// call, retrying while another test's fork still holds it open for writing
/// (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
#[cfg(unix)]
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

#[cfg(unix)]
impl GitLog {
    pub fn install(dir: &Path) -> TestResult<Self> {
        use std::os::unix::fs::PermissionsExt as _;
        let real = std::env::var_os("PATH")
            .into_iter()
            .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
            .map(|d| d.join("git"))
            .find(|p| p.is_file())
            .ok_or("no git on PATH")?;
        let log = dir.join("git-calls.log");
        std::fs::write(&log, "")?;
        let hold = dir.join("git-status.hold");
        let wrapper = dir.join("git-logged");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\nprintf '%s|%s\\n' \"$PWD\" \"$*\" >> '{}'\ncase \" $* \" in *\" status \"*) i=0; while [ -e '{}' ] && [ $i -lt 1200 ]; do sleep 0.05; i=$((i+1)); done;; esac\nexec '{}' \"$@\"\n",
                log.display(),
                hold.display(),
                real.display()
            ),
        )?;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
        warm_up(&wrapper);
        Ok(Self { log, wrapper, hold })
    }

    /// `(working directory, subcommand)` of every call so far. `worktree
    /// list` and `worktree prune` are told apart.
    pub fn entries(&self) -> Vec<(PathBuf, String)> {
        let text = std::fs::read_to_string(&self.log).unwrap_or_default();
        text.lines()
            .filter_map(|line| {
                let (cwd, args) = line.split_once('|').unwrap_or(("", line));
                let mut words = args.split_whitespace();
                let mut sub = None;
                while let Some(word) = words.next() {
                    if word == "-c" {
                        words.next();
                    } else if !word.starts_with('-') {
                        sub = Some(word);
                        break;
                    }
                }
                let sub = sub?;
                let name = if sub == "worktree" {
                    format!("worktree {}", words.next().unwrap_or(""))
                } else {
                    sub.to_owned()
                };
                Some((PathBuf::from(cwd), name))
            })
            .collect()
    }

    /// Calls so far, by subcommand.
    pub fn calls(&self) -> BTreeMap<String, usize> {
        let mut out = BTreeMap::new();
        for (_, name) in self.entries() {
            *out.entry(name).or_insert(0) += 1;
        }
        out
    }

    /// The directories in which `subcommand` ran, with how often (every
    /// `git status` runs in the checkout it describes).
    pub fn dirs_of(&self, subcommand: &str) -> BTreeMap<PathBuf, usize> {
        let mut out = BTreeMap::new();
        for (cwd, name) in self.entries() {
            if name == subcommand {
                *out.entry(cwd).or_insert(0) += 1;
            }
        }
        out
    }

    /// The log as written (`<cwd>|<arguments>` per call), for failure messages.
    pub fn raw(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// How many calls of `subcommand` there were.
    pub fn count(&self, subcommand: &str) -> usize {
        self.calls().get(subcommand).copied().unwrap_or(0)
    }

    /// The calls once the daemon has made its last expected one and been
    /// quiet for a moment: waits for `last` to show up (how long that takes
    /// depends on the machine's load), then for stragglers.
    pub async fn settled(&self, last: &str) -> TestResult<BTreeMap<String, usize>> {
        let deadline = Instant::now() + EVENT_WAIT;
        while self.count(last) == 0 {
            if Instant::now() > deadline {
                return Err(format!("timed out waiting for a git {last}").into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        tokio::time::sleep(Duration::from_millis(600)).await;
        Ok(self.calls())
    }
}

/// The git directory a checkout's worktree is watched in, and the name a
/// watcher reports it under: `(<common dir>, <admin dir name>)`, or `.` for a
/// repository's main checkout. Read from the checkout's own `.git`.
pub fn watched_as(checkout: &Path) -> TestResult<(PathBuf, String)> {
    let dot_git = checkout.join(".git");
    if dot_git.is_dir() {
        return Ok((dot_git, ".".to_owned()));
    }
    let text = std::fs::read_to_string(&dot_git)?;
    let admin = PathBuf::from(
        text.trim()
            .strip_prefix("gitdir:")
            .ok_or("not a gitdir file")?
            .trim(),
    );
    let name = admin
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("no admin dir name")?
        .to_owned();
    let common = admin
        .parent()
        .and_then(Path::parent)
        .ok_or("no common dir")?
        .to_owned();
    Ok((common, name))
}

/// Has the stand-in watcher report `checkout`'s worktree as changed, as the
/// OS watcher does when its `HEAD`, `index` or `logs/HEAD` changes.
pub async fn report(watch: &FakeWatchSource, checkout: &Path) -> TestResult {
    let (dir, name) = watched_as(checkout)?;
    watch.dirty(&dir, &[&name]).await;
    Ok(())
}
