//! Helpers shared by the daemon's integration tests that count git processes,
//! restart the daemon over a watched repository, and feed it watcher events.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::expect_used,
    reason = "each test binary uses a different subset of this shared module"
)]

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fleet_daemon::test_support::FakeWatchSource;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Platform IPC stream connected to the daemon listener.
#[cfg(unix)]
pub type IpcStream = tokio::net::UnixStream;
#[cfg(windows)]
pub type IpcStream = tokio::net::windows::named_pipe::NamedPipeClient;

/// Connects to the daemon IPC endpoint (`Paths::socket`).
pub async fn connect_ipc(path: &Path) -> io::Result<IpcStream> {
    #[cfg(unix)]
    {
        tokio::net::UnixStream::connect(path).await
    }
    #[cfg(windows)]
    {
        use tokio::net::windows::named_pipe::ClientOptions;
        const ERROR_PIPE_BUSY: i32 = 231;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match ClientOptions::new().open(path) {
                Ok(client) => return Ok(client),
                Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                    if Instant::now() >= deadline {
                        return Err(err);
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

/// Canonicalizes `path` and strips any Windows verbatim `\\?\` prefix so the
/// path can be passed safely to `git.exe` and compared against `Paths::new`.
pub fn canonical(path: &Path) -> io::Result<PathBuf> {
    let real = path.canonicalize()?;
    #[cfg(windows)]
    {
        Ok(fleet_core::win_fs::strip_verbatim_prefix(&real))
    }
    #[cfg(not(windows))]
    {
        Ok(real)
    }
}

/// Makes `path` readable by non-owners (`0o644` on Unix, Everyone read ACE on Windows).
pub fn make_non_private(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let status = Command::new("icacls.exe")
            .arg(path)
            .args(["/grant", "*S-1-1-0:(R)"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        if status.success() {
            Ok(())
        } else {
            Err(io::Error::other(format!("icacls /grant failed: {status}")))
        }
    }
}

/// Short-path scratch directory: `/tmp` on Unix (preserves short Unix socket
/// paths and macOS `/tmp` symlink coverage) and default system temp on Windows.
pub fn scratch_dir() -> io::Result<tempfile::TempDir> {
    #[cfg(unix)]
    {
        tempfile::tempdir_in("/tmp")
    }
    #[cfg(not(unix))]
    {
        tempfile::tempdir()
    }
}

/// Writes a private owner-only file (`0o600` on Unix, owner-only DACL on Windows).
pub fn write_private_file(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::write(path, bytes)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
    }
    #[cfg(windows)]
    {
        use std::io::Write as _;
        let _ = std::fs::remove_file(path);
        let mut file = fleet_core::win_fs::create_private_file_new(path)?;
        file.write_all(bytes.as_ref())?;
        file.sync_all()
    }
}

/// Creates a directory alias (`symlink` on Unix, NTFS directory junction on Windows).
pub fn create_dir_alias(link: &Path, target: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link)
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let link_str = link.to_string_lossy().replace('/', "\\");
        let target_str = target.to_string_lossy().replace('/', "\\");
        let status = Command::new("cmd.exe")
            .args(["/C", "mklink", "/J", &link_str, &target_str])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        if status.success() {
            Ok(())
        } else {
            Err(io::Error::other(format!("mklink /J failed: {status}")))
        }
    }
}

/// Removes a directory tree, retrying briefly on transient Windows sharing violations.
pub async fn remove_dir_all_retry(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        let mut attempts = 0_u32;
        loop {
            match fleet_core::win_fs::remove_dir_all_no_follow(path) {
                Ok(()) => return Ok(()),
                Err(err) if matches!(err.raw_os_error(), Some(5 | 32 | 33)) && attempts < 20 => {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(err) => return Err(err),
            }
        }
    }
    #[cfg(not(windows))]
    {
        tokio::fs::remove_dir_all(path).await
    }
}

/// Removes a directory alias created by [`create_dir_alias`] without touching its target.
pub fn remove_dir_alias(link: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::remove_file(link)
    }
    #[cfg(windows)]
    {
        fleet_core::win_fs::remove_dir_all_no_follow(link)
    }
}

/// Whether `meta` (from `symlink_metadata`) represents a symlink or Windows reparse point.
pub fn is_reparse_or_symlink(meta: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        meta.is_symlink()
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        meta.is_symlink()
            || (meta.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }
}

/// Stable `(device, inode)` file identity for tests (`(dev, ino)` on Unix,
/// `(volume_serial, file_index)` on Windows).
pub fn file_id(path: &Path) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let meta = std::fs::metadata(path)?;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(windows)]
    {
        let file = fleet_core::win_fs::open_file_no_follow(path)?;
        Ok(fleet_core::win_fs::file_identity(&file)?.id())
    }
}

/// Compiles a tiny `std`-only Windows helper `.exe` via `rustc` (no console popup).
#[cfg(windows)]
pub fn compile_win_exe(dir: &Path, name: &str, src: &str) -> PathBuf {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let src_path = dir.join(format!("{name}.rs"));
    let exe_path = dir.join(format!("{name}.exe"));
    std::fs::write(&src_path, src).expect("write helper source");
    let output = Command::new("rustc")
        .args(["--edition=2021", "-O"])
        .arg(&src_path)
        .arg("-o")
        .arg(&exe_path)
        .stdin(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .expect("invoke rustc for test helper");
    assert!(
        output.status.success(),
        "rustc failed for {name}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    exe_path
}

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

#[cfg(windows)]
fn cached_git_wrapper() -> &'static Path {
    static BIN: std::sync::OnceLock<(tempfile::TempDir, PathBuf)> = std::sync::OnceLock::new();
    const SRC: &str = r#"
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::windows::process::CommandExt as _;
use std::process::{self, Command};

const CREATE_NO_WINDOW: u32 = 0x0800_0000;

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("__warm_up__") {
        process::exit(0);
    }
    let exe = env::current_exe().unwrap();
    let cfg = fs::read_to_string(exe.with_extension("cfg")).unwrap();
    let mut lines = cfg.lines();
    let log = lines.next().unwrap();
    let real = lines.next().unwrap();
    let cwd = env::current_dir().unwrap();
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(log) {
        let _ = writeln!(f, "{}|{}", cwd.display(), args.join(" "));
    }
    let status = Command::new(real)
        .args(&args)
        .creation_flags(CREATE_NO_WINDOW)
        .status()
        .expect("run real git");
    process::exit(status.code().unwrap_or(1));
}
"#;
    let (_, path) = BIN.get_or_init(|| {
        let dir = tempfile::tempdir().expect("tempdir for git wrapper");
        let bin = compile_win_exe(dir.path(), "git_logged", SRC);
        (dir, bin)
    });
    path.as_path()
}

impl GitLog {
    pub fn install(dir: &Path) -> TestResult<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let real = std::env::var_os("PATH")
                .into_iter()
                .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
                .map(|d| d.join("git"))
                .find(|p| p.is_file())
                .ok_or("no git on PATH")?;
            let log = dir.join("git-calls.log");
            std::fs::write(&log, "")?;
            let wrapper = dir.join("git-logged");
            std::fs::write(
                &wrapper,
                format!(
                    "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\nprintf '%s|%s\\n' \"$PWD\" \"$*\" >> '{}'\nexec '{}' \"$@\"\n",
                    log.display(),
                    real.display()
                ),
            )?;
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
            warm_up(&wrapper);
            Ok(Self { log, wrapper })
        }
        #[cfg(windows)]
        {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let real = std::env::var_os("PATH")
                .into_iter()
                .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
                .map(|d| d.join("git.exe"))
                .find(|p| p.is_file())
                .ok_or("no git.exe on PATH")?;
            let id = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let log = dir.join(format!("git-calls-{id}.log"));
            std::fs::write(&log, "")?;
            let wrapper = dir.join(format!("git-logged-{id}.exe"));
            let base = cached_git_wrapper();
            if std::fs::hard_link(base, &wrapper).is_err() {
                std::fs::copy(base, &wrapper)?;
            }
            std::fs::write(
                wrapper.with_extension("cfg"),
                format!("{}\n{}\n", log.display(), real.display()),
            )?;
            Ok(Self { log, wrapper })
        }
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
