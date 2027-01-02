//! Helpers shared by the daemon's integration tests that count git processes,
//! restart the daemon over a watched repository, and feed it watcher events.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test binary uses a different subset of this shared module"
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fleet_daemon::test_support::FakeWatchSource;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How long a test waits for something that depends on the OS reporting a
/// file change. See `tests/attach.rs` for why it is this long.
pub const EVENT_WAIT: Duration = Duration::from_secs(120);

/// A `git` wrapper that appends its working directory and arguments to a log
/// before running the real one, so a test can say exactly which git processes
/// the daemon ran (`for-each-ref` once, no `worktree list`, no `rev-parse`)
/// and *where*, not just how many.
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

impl GitLog {
    #[cfg(unix)]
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
                "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\nprintf '%s|%s\\n' \"$PWD\" \"$*\" >> '{}' || exit 1\ncase \" $* \" in *\" status \"*) i=0; while [ -e '{}' ] && [ $i -lt 1200 ]; do sleep 0.05; i=$((i+1)); done;; esac\nexec '{}' \"$@\"\n",
                log.display(),
                hold.display(),
                real.display()
            ),
        )?;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
        warm_up(&wrapper);
        Ok(Self { log, wrapper, hold })
    }

    #[cfg(windows)]
    pub fn install(dir: &Path) -> TestResult<Self> {
        use std::os::windows::process::CommandExt as _;
        static EXE: std::sync::OnceLock<Result<Vec<u8>, String>> = std::sync::OnceLock::new();
        let path = std::env::var_os("PATH").ok_or("no git.exe on PATH")?;
        let real = std::env::split_paths(&path)
            .map(|d| d.join("git.exe"))
            .find(|p| p.is_file())
            .ok_or("no git.exe on PATH")?;
        let (log, hold) = (dir.join("git-calls.log"), dir.join("git-status.hold"));
        let wrapper = dir.join("git-logged.exe");
        std::fs::write(&log, "")?;
        let cfg = wrapper.with_extension("cfg");
        if !cfg.exists() {
            let (l, h, r) = (log.display(), hold.display(), real.display());
            std::fs::write(&cfg, format!("{l}\n{h}\n{r}\n"))?;
        }
        if !wrapper.exists() {
            let bytes = EXE
                .get_or_init(|| {
                    let build = tempfile::tempdir().map_err(|e| e.to_string())?;
                    let (src, exe) = (build.path().join("git-log.rs"), build.path().join("git-log.exe"));
                    let code = r#"use std::{ffi::OsString,io::Write,os::windows::process::CommandExt,path::Path,process::Command,time::Duration};
fn main(){let e=std::env::current_exe().unwrap_or_else(|_|std::process::exit(1));let c=std::fs::read_to_string(e.with_extension("cfg")).unwrap_or_else(|_|std::process::exit(1));let mut l=c.lines();let(Some(log),Some(hold),Some(real))=(l.next(),l.next(),l.next()) else{std::process::exit(1)};let a:Vec<OsString>=std::env::args_os().skip(1).collect();let d=std::env::current_dir().and_then(std::fs::canonicalize).or_else(|_|std::env::current_dir()).unwrap_or_default();let j=a.iter().map(|x|x.to_string_lossy()).collect::<Vec<_>>().join(" ");{let mut f=std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap_or_else(|err|{eprintln!("git-log open {log}: {err}");std::process::exit(1)});if let Err(err)=f.write_all(format!("{}|{j}\n",d.display()).as_bytes()){eprintln!("git-log write {log}: {err}");std::process::exit(1);}}if a.iter().any(|x|x=="status"){for _ in 0..1200{if !Path::new(hold).exists(){break}std::thread::sleep(Duration::from_millis(50));}}std::process::exit(Command::new(real).args(&a).creation_flags(0x0800_0000).status().ok().and_then(|s|s.code()).unwrap_or(1));}"#;
                    std::fs::write(&src, code).map_err(|e| e.to_string())?;
                    let mut cmd = std::process::Command::new("rustc");
                    cmd.creation_flags(0x0800_0000).args(["--edition=2024", "-C", "debuginfo=0"]);
                    if cfg!(target_arch = "x86_64") {
                        cmd.args(["--target", "x86_64-pc-windows-msvc"]);
                    }
                    let o = cmd.args([src.as_os_str(), "-o".as_ref(), exe.as_os_str()]).output().map_err(|e| e.to_string())?;
                    o.status.success().then(|| std::fs::read(&exe).map_err(|e| e.to_string())).transpose()?.ok_or_else(|| String::from_utf8_lossy(&o.stderr).into_owned())
                })
                .as_deref()
                .map_err(|e| std::io::Error::other(e.clone()))?;
            std::fs::write(&wrapper, bytes)?;
        }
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
