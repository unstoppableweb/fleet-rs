//! Starting `fleetd` on demand.
//!
//! # Protocol
//!
//! 1. Try to connect. A daemon answers: done.
//! 2. Otherwise take the **spawn lock** (`run/spawn.lock`, an advisory
//!    `flock`, so it dies with its holder and never goes stale). While
//!    somebody else holds it, keep trying to connect (that somebody is
//!    starting the daemon) and re-trying the lock.
//! 3. Holding the lock, connect once more (the previous holder may have
//!    finished), and check the daemon's instance lock. If it is held, wait
//!    without launching; otherwise spawn `fleetd --home <home>`, detached: its
//!    own process group, stdin/stdout on `/dev/null`, stderr in
//!    `run/fleetd.stderr`. The lock file descriptor is close-on-exec, so the
//!    daemon never inherits it.
//! 4. Poll for the socket with a short, growing delay until the deadline.
//!    If the old owner exits before serving, use the one remaining launch.
//!    If our child already lost the race, return retryable `NotRunning` when
//!    the winner exits, releasing the spawn lock for another attempt.
//!
//! So N concurrent callers start at most one daemon. (`fleetd` has its own
//! single-instance lock as the backstop: a second daemon exits with
//! "already running" and callers just connect to the first.)

use std::ffi::OsString;
use std::fs::File;
#[cfg(not(windows))]
use std::fs::OpenOptions;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

#[cfg(unix)]
use rustix::fs::{FlockOperation, flock};
use tokio::time::Instant;

use crate::client::{Client, Connector};
use crate::error::{ClientError, Result, SpawnError};
use crate::options::SpawnOptions;
use crate::paths::Paths;

/// Environment variable naming the `fleetd` binary.
pub const FLEETD_BIN_ENV: &str = "FLEETD_BIN";

/// Platform executable filename for `fleetd`.
const FLEETD_BIN_NAME: &str = if cfg!(windows) {
    "fleetd.exe"
} else {
    "fleetd"
};

/// How long a spawned daemon that already exited is given to be replaced by
/// a sibling that is winning the race (or to leave a useful error).
const EXIT_GRACE: Duration = Duration::from_secs(3);
/// Delay bounds while polling for the socket.
const POLL_START: Duration = Duration::from_millis(10);
const POLL_MAX: Duration = Duration::from_millis(100);
/// Bytes of the daemon's stderr quoted in errors.
const LOG_TAIL: u64 = 2048;

/// Finds the `fleetd` binary: `explicit`, else `$FLEETD_BIN`, else a sibling
/// of the current executable (also one directory up when running from a
/// cargo `deps/` directory), else `PATH`.
///
/// Explicit and `$FLEETD_BIN` values are returned as given (a wrong one fails
/// when launched, with a pointed error).
pub fn resolve_fleetd(explicit: Option<&Path>) -> Result<PathBuf, SpawnError> {
    resolve_from(
        explicit,
        std::env::var_os(FLEETD_BIN_ENV),
        std::env::current_exe().ok().as_deref(),
        std::env::var_os("PATH"),
    )
}

fn resolve_from(
    explicit: Option<&Path>,
    env_bin: Option<OsString>,
    exe: Option<&Path>,
    path: Option<OsString>,
) -> Result<PathBuf, SpawnError> {
    if let Some(bin) = explicit {
        return Ok(bin.to_owned());
    }
    let mut tried = Vec::new();
    match env_bin.filter(|v| !v.is_empty()) {
        Some(bin) => return Ok(PathBuf::from(bin)),
        None => tried.push(format!("${FLEETD_BIN_ENV} (unset)")),
    }
    let dir = exe.and_then(Path::parent);
    let in_deps = dir.is_some_and(|d| d.file_name().is_some_and(|n| n == "deps"));
    let siblings = dir
        .into_iter()
        .chain(in_deps.then(|| dir.and_then(Path::parent)).flatten())
        .map(|d| d.join(FLEETD_BIN_NAME));
    for candidate in siblings {
        if is_executable(&candidate) {
            return Ok(candidate);
        }
        tried.push(candidate.display().to_string());
    }
    match path {
        Some(path) => {
            for dir in std::env::split_paths(&path) {
                let candidate = dir.join(FLEETD_BIN_NAME);
                if is_executable(&candidate) {
                    return Ok(candidate);
                }
            }
            tried.push("PATH".into());
        }
        None => tried.push("PATH (unset)".into()),
    }
    Err(SpawnError::NotFound { tried })
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    path.metadata()
        .is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.metadata().is_ok_and(|m| m.is_file())
}

/// Exclusive advisory lock serializing daemon spawns. Released on drop.
#[derive(Debug)]
struct SpawnLock {
    _file: File,
}

impl SpawnLock {
    /// `Ok(None)` while someone else holds it.
    #[cfg(unix)]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        let lock_err = |source| SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source,
        };
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&paths.run_dir)
            .map_err(lock_err)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(&paths.spawn_lock)
            .map_err(lock_err)?;
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(rustix::io::Errno::WOULDBLOCK) => Ok(None),
            Err(errno) => Err(lock_err(errno.into())),
        }
    }

    #[cfg(windows)]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        use fleet_core::win_ipc_acl as acl;
        let lock_err = |source| SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source,
        };
        acl::ensure_private_dir(&paths.home).map_err(lock_err)?;
        acl::ensure_private_dir(&paths.run_dir).map_err(lock_err)?;
        let file = acl::open_private_file(&paths.spawn_lock, true).map_err(lock_err)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(error)) => Err(lock_err(error)),
        }
    }

    #[cfg(not(any(unix, windows)))]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        Err(SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source: io::Error::new(
                io::ErrorKind::Unsupported,
                "daemon spawn locking is not implemented on this platform",
            ),
        })
    }
}

fn stderr_path(paths: &Paths) -> PathBuf {
    paths.run_dir.join("fleetd.stderr")
}

fn truncate_stderr(paths: &Paths) -> io::Result<()> {
    #[cfg(windows)]
    return fleet_core::win_ipc_acl::open_private_file(&stderr_path(paths), false)?.set_len(0);
    #[cfg(not(windows))]
    OpenOptions::new()
        .append(true)
        .open(stderr_path(paths))
        .and_then(|f| f.set_len(0))
}

/// Opens (and truncates) the daemon's stderr file. Append mode, so a later
/// `set_len(0)` really empties it while the daemon keeps writing.
#[cfg(unix)]
fn open_stderr(paths: &Paths) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(stderr_path(paths))?;
    file.set_len(0)?;
    Ok(file)
}

#[cfg(windows)]
fn open_stderr(paths: &Paths) -> io::Result<File> {
    let path = stderr_path(paths);
    let file = fleet_core::win_ipc_acl::open_private_file(&path, true)?;
    file.set_len(0)?;
    let id = fleet_core::win_fs::file_identity(&file)?.stable_id()?;
    let append = fleet_core::win_ipc_acl::open_private_append(&path)?;
    if fleet_core::win_fs::file_identity(&append)?.stable_id()? != id {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "stderr file changed during open",
        ));
    }
    drop(file);
    Ok(append)
}

#[cfg(not(any(unix, windows)))]
fn open_stderr(_paths: &Paths) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "private stderr files are not implemented on this platform",
    ))
}

fn read_tail(path: &Path) -> String {
    use std::io::{Read as _, Seek as _, SeekFrom};
    #[cfg(windows)]
    let Ok(mut file) = fleet_core::win_ipc_acl::open_private_read(path) else {
        return String::new();
    };
    #[cfg(not(windows))]
    let Ok(mut file) = File::open(path) else {
        return String::new();
    };
    let len = file.metadata().map_or(0, |m| m.len());
    if file
        .seek(SeekFrom::Start(len.saturating_sub(LOG_TAIL)))
        .is_err()
    {
        return String::new();
    }
    let mut buf = Vec::new();
    let _ = file.take(LOG_TAIL).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

#[cfg(windows)]
fn current_process_in_job() -> bool {
    use std::ffi::c_void;
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
    }

    let mut in_job = 0i32;
    // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle; null job checks any job.
    let ok = unsafe {
        IsProcessInJob(
            GetCurrentProcess().cast(),
            std::ptr::null_mut(),
            &raw mut in_job,
        )
    };
    ok != 0 && in_job != 0
}

#[cfg(windows)]
fn launch(bin: &Path, paths: &Paths, args: &[OsString], detach: bool) -> Result<Child, SpawnError> {
    use std::os::windows::process::CommandExt as _;
    const BASE: u32 = 0x0800_0200; // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
    const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
    let flags = if detach {
        BASE | CREATE_BREAKAWAY_FROM_JOB
    } else {
        BASE
    };
    let stderr = open_stderr(paths).map_or_else(|_| Stdio::null(), Stdio::from);
    let mut cmd = Command::new(bin);
    cmd.arg("--home").arg(&paths.home).args(args);
    if detach {
        cmd.arg("--detach");
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    cmd.creation_flags(flags).spawn().map_err(|source| {
        if detach && source.raw_os_error() == Some(5) && current_process_in_job() {
            return SpawnError::Launch {
                bin: PathBuf::from(FLEETD_BIN_NAME),
                source: io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "detached launch with CREATE_BREAKAWAY_FROM_JOB failed \
                         (the current job object may forbid breakaway): {source}"
                    ),
                ),
            };
        }
        SpawnError::Launch {
            bin: bin.to_owned(),
            source,
        }
    })
}

#[cfg(not(windows))]
fn launch(bin: &Path, paths: &Paths, args: &[OsString], detach: bool) -> Result<Child, SpawnError> {
    let launch_err = |source| SpawnError::Launch {
        bin: bin.to_owned(),
        source,
    };
    let stderr = open_stderr(paths).map_or_else(|_| Stdio::null(), Stdio::from);
    let mut command = Command::new(bin);
    command.arg("--home").arg(&paths.home).args(args);
    if detach {
        command.arg("--detach");
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr)
        // No process group of its own here: with `--detach`, fleetd calls
        // `setsid()` first thing (which a group leader cannot), and so leads a
        // new session and group; Ctrl-C in the caller's terminal does not
        // reach it, and its children share its session id (the caller check,
        // ARCHITECTURE §4 "Callers"). Without it (a daemon an agent starts), it
        // stays in the caller's session on purpose.
        .spawn()
        .map_err(launch_err)
}

/// Waits for the child on a helper thread so that a daemon exiting while
/// this (long-lived) process still runs does not linger as a zombie.
fn reap(mut child: Child) {
    let _ = std::thread::Builder::new()
        .name("fleetd-reaper".into())
        .spawn(move || {
            let _ = child.wait();
        });
}

pub(crate) async fn connect_or_spawn(
    connector: &Connector,
    spawn: &SpawnOptions,
) -> Result<Client> {
    let paths = connector.paths();
    let deadline = Instant::now() + spawn.timeout;
    let timeout_error = || {
        ClientError::Spawn(SpawnError::Timeout {
            after: spawn.timeout,
            log: read_tail(&stderr_path(paths)),
        })
    };
    #[cfg(windows)]
    let mut retry_delay = POLL_START;
    #[cfg_attr(
        not(windows),
        expect(clippy::never_loop, reason = "Windows retries stale discovery")
    )]
    loop {
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(ClientError::NotRunning(path))) if connector.is_session_home() => {
                return Err(ClientError::NotRunningForSessionHome(path));
            }
            Ok(Err(error)) if error.is_not_running() => break,
            #[cfg(windows)]
            Ok(Err(ClientError::Io { source, .. }))
                if source.kind() == io::ErrorKind::ConnectionAborted =>
            {
                if Instant::now() >= deadline {
                    return Err(timeout_error());
                }
                tokio::time::sleep_until((Instant::now() + retry_delay).min(deadline)).await;
                retry_delay = (retry_delay * 3 / 2).min(POLL_MAX);
            }
            Ok(Err(error)) => return Err(error),
        }
    }

    // Serialize spawners; whoever waits keeps an eye out for the daemon.
    let mut delay = POLL_START;
    let lock = loop {
        if let Some(lock) = SpawnLock::try_acquire(paths)? {
            break lock;
        }
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) if error.is_retryable_connect() => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 3 / 2).min(POLL_MAX);
    };

    // The previous holder may have finished the job.
    match tokio::time::timeout_at(deadline, connector.connect()).await {
        Err(_) => return Err(timeout_error()),
        Ok(Ok(client)) => return Ok(client),
        Ok(Err(error)) if error.is_retryable_connect() => {}
        Ok(Err(error)) => return Err(error),
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }

    // Keep ownership of any launched child until the attempt ends. None
    // means we still have our one launch available when the old owner exits.
    let mut child = None;
    let result = wait_for_daemon(connector, &mut child, spawn, deadline, timeout_error).await;
    drop(lock);
    if result.is_ok() {
        // Startup chatter is not interesting once we are up.
        let _ = truncate_stderr(paths);
    }
    if let Some(child) = child {
        reap(child);
    }
    result
}

async fn wait_for_daemon(
    connector: &Connector,
    child: &mut Option<Child>,
    spawn: &SpawnOptions,
    deadline: Instant,
    timeout_error: impl Fn() -> ClientError,
) -> Result<Client> {
    let mut delay = POLL_START;
    let mut exited: Option<(ExitStatus, Instant)> = None;
    let mut lost_start_race = false;
    loop {
        match tokio::time::timeout_at(deadline, connector.connect()).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) if error.is_retryable_connect() => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        // A shutdown, failed migration or crash can release the lock without
        // ever publishing a socket. We hold spawn.lock and may launch once;
        // retaining Some even after exit prevents any second launch.
        if child.is_none() && !connector.paths().daemon_is_locked()? {
            let bin = resolve_fleetd(spawn.fleetd_bin.as_deref())?;
            tracing::info!(bin = %bin.display(), home = %connector.paths().home.display(), "starting fleetd");
            let detach = crate::client::detach_spawned_daemon(connector.options());
            *child = Some(launch(&bin, connector.paths(), &spawn.args, detach)?);
        }
        if exited.is_none()
            && let Some(child) = child.as_mut()
            && let Ok(Some(status)) = child.try_wait()
        {
            // Backstop for a direct fleetd racing our lock probe. Once it
            // reported AlreadyRunning, wait while the winner owns the lock,
            // including during a long pre-migration backup.
            lost_start_race = connector.paths().daemon_is_locked()?
                || read_tail(&stderr_path(connector.paths()))
                    .contains("another fleetd is already running");
            exited = Some((status, Instant::now()));
        }
        if lost_start_race && !connector.paths().daemon_is_locked()? {
            // Our single launch is spent and the winner is gone. Release
            // spawn.lock via the caller so another attempt can recover.
            return Err(ClientError::NotRunning(connector.paths().socket.clone()));
        }
        // Our daemon died, but a rival may be coming up: allow it a moment,
        // then report what ours said.
        if let Some((status, at)) = exited
            && !lost_start_race
            && at.elapsed() >= EXIT_GRACE
        {
            return Err(ClientError::Spawn(SpawnError::Exited {
                status,
                log: read_tail(&stderr_path(connector.paths())),
            }));
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 3 / 2).min(POLL_MAX);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch_exe(path: &Path) {
        std::fs::write(path, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[cfg(windows)]
    const EXPECTED_BIN: &str = "fleetd.exe";
    #[cfg(not(windows))]
    const EXPECTED_BIN: &str = "fleetd";

    #[test]
    fn explicit_beats_env_beats_sibling_beats_path() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        let path_dir = dir.path().join("pathdir");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&path_dir).unwrap();
        touch_exe(&bin_dir.join(EXPECTED_BIN));
        touch_exe(&path_dir.join(EXPECTED_BIN));
        let exe = bin_dir.join("fleet");

        let explicit = Path::new("/x/explicit");
        let got = resolve_from(
            Some(explicit),
            Some("/x/env".into()),
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, explicit);

        let got = resolve_from(
            None,
            Some("/x/env".into()),
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, Path::new("/x/env"));

        let got = resolve_from(
            None,
            None,
            Some(&exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, bin_dir.join(EXPECTED_BIN));

        let other_exe = dir.path().join("elsewhere").join("fleet");
        let got = resolve_from(
            None,
            None,
            Some(&other_exe),
            Some(path_dir.clone().into_os_string()),
        )
        .unwrap();
        assert_eq!(got, path_dir.join(EXPECTED_BIN));
    }

    #[test]
    fn cargo_deps_dir_looks_one_level_up() {
        let dir = tempfile::tempdir().unwrap();
        let deps = dir.path().join("deps");
        std::fs::create_dir_all(&deps).unwrap();
        touch_exe(&dir.path().join(EXPECTED_BIN));
        let got = resolve_from(None, None, Some(&deps.join("test-abc")), None).unwrap();
        assert_eq!(got, dir.path().join(EXPECTED_BIN));
    }

    #[test]
    fn missing_binary_lists_what_was_tried() {
        let dir = tempfile::tempdir().unwrap();
        let err = resolve_from(None, None, Some(&dir.path().join("fleet")), None).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("FLEETD_BIN"), "{text}");
        assert!(text.contains("PATH"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn non_executable_files_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fleetd"), b"").unwrap();
        let err = resolve_from(None, None, Some(&dir.path().join("fleet")), None).unwrap_err();
        assert!(matches!(err, SpawnError::NotFound { .. }));
    }

    #[test]
    fn spawn_lock_is_exclusive_and_released_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let paths = Paths::new(dir.path().join("home"));
        #[cfg(not(windows))]
        let paths = Paths::new(dir.path());
        let first = SpawnLock::try_acquire(&paths).unwrap().expect("first lock");
        assert!(SpawnLock::try_acquire(&paths).unwrap().is_none());
        drop(first);
        assert!(SpawnLock::try_acquire(&paths).unwrap().is_some());

        #[cfg(windows)]
        {
            use std::io::Write as _;

            let pd = io::ErrorKind::PermissionDenied;
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();

            // A plain user-created home is tightened and accepted.
            let plain = Paths::new(dir.path().join("plain-home"));
            std::fs::create_dir(&plain.home).unwrap();
            drop(SpawnLock::try_acquire(&plain).unwrap().expect("plain lock"));
            fleet_core::win_ipc_acl::verify_private_handle(
                &fleet_core::win_fs::open_dir_walk_no_follow(&plain.home).unwrap(),
                true,
            )
            .unwrap();

            // Configured homes with `.` and `..` segments acquire the spawn lock cleanly.
            let dotted = Paths::new(dir.path().join(".").join("sub").join("..").join("dot-home"));
            drop(
                SpawnLock::try_acquire(&dotted)
                    .unwrap()
                    .expect("dotted home lock"),
            );

            // Parallel first-time spawn lock acquisition produces one holder and zero errors.
            let parallel_paths = std::sync::Arc::new(Paths::new(dir.path().join("parallel-home")));
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
            let mut workers = Vec::new();
            for _ in 0..8 {
                let p = std::sync::Arc::clone(&parallel_paths);
                let b = std::sync::Arc::clone(&barrier);
                workers.push(std::thread::spawn(move || {
                    b.wait();
                    let held = SpawnLock::try_acquire(&p).unwrap();
                    let got = held.is_some();
                    b.wait();
                    drop(held);
                    got
                }));
            }
            let acquired = workers
                .into_iter()
                .map(|h| h.join().unwrap())
                .filter(|&got| got)
                .count();
            assert_eq!(acquired, 1);

            // A home with an untrusted write ACE is refused without creating run_dir or lock.
            let bad = Paths::new(dir.path().join("unsafe-home"));
            let sid = fleet_core::win_ipc_acl::current_user_sid_string().unwrap();
            let sd = fleet_core::win_ipc_acl::OwnerOnlySd::from_dacl_body(&format!(
                "(A;OICI;FA;;;{sid})(A;OICI;FW;;;WD)"
            ))
            .unwrap();
            let (parent, leaf) =
                fleet_core::win_fs::open_parent_and_leaf_no_follow(&bad.home).unwrap();
            // SAFETY: `sd.raw_descriptor()` is a valid self-relative SD alive for the call.
            let bad_dir = unsafe {
                fleet_core::win_fs::open_child_no_follow_sd(
                    parent.dir(),
                    &leaf,
                    fleet_core::win_fs::DIR_READ_ACCESS | fleet_core::win_fs::DELETE,
                    fleet_core::win_fs::SHARE_ALL,
                    fleet_core::win_fs::ChildDisposition::CreateNew,
                    fleet_core::win_fs::ChildKind::Directory,
                    sd.raw_descriptor(),
                )
            }
            .unwrap();
            drop((bad_dir, parent));
            let err = SpawnLock::try_acquire(&bad).unwrap_err();
            assert!(matches!(err, SpawnError::Lock { ref source, .. } if source.kind() == pd));
            assert!(!bad.run_dir.exists() && !bad.spawn_lock.exists());

            // Append-only stderr writes at offset 0 after truncation with zero NUL padding.
            let mut stderr = open_stderr(&paths).unwrap();
            stderr.write_all(b"before\n").unwrap();
            truncate_stderr(&paths).unwrap();
            stderr.write_all(b"after\n").unwrap();
            drop(stderr);
            let sp = stderr_path(&paths);
            assert_eq!(std::fs::read(&sp).unwrap(), b"after\n");
            assert_eq!(read_tail(&sp), "after\n");

            // `read_tail` returns empty string on hard-linked, weak-DACL, and junction paths.
            let hl = paths.run_dir.join("stderr.hl");
            std::fs::hard_link(&sp, &hl).unwrap();
            assert_eq!(read_tail(&sp), "");
            assert_eq!(read_tail(&hl), "");
            std::fs::remove_file(&hl).unwrap();
            let weak_log = dir.path().join("weak.stderr");
            std::fs::write(&weak_log, b"untrusted").unwrap();
            assert_eq!(read_tail(&weak_log), "");
            let junc = dir.path().join("junc-run");
            create_test_junction(&junc, &paths.run_dir);
            assert_eq!(read_tail(&junc.join("fleetd.stderr")), "");
            let _ = std::fs::remove_dir(&junc);

            let chk = |p| {
                assert_eq!(open_stderr(p).unwrap_err().kind(), pd);
                assert_eq!(truncate_stderr(p).unwrap_err().kind(), pd);
            };
            let victim = dir.path().join("victim.txt");
            std::fs::write(&victim, b"keep").unwrap();
            std::fs::remove_file(&sp).unwrap();
            if std::os::windows::fs::symlink_file(&victim, &sp).is_ok() {
                chk(&paths);
                assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
                std::fs::remove_file(&sp).unwrap();
            }
            std::fs::create_dir(&sp).unwrap();
            chk(&paths);
            std::fs::create_dir_all(&bad.run_dir).unwrap();
            let bsp = stderr_path(&bad);
            std::fs::write(&bsp, b"keep").unwrap();
            chk(&bad);
            assert_eq!(std::fs::read(&bsp).unwrap(), b"keep");
        }
    }

    #[cfg(windows)]
    fn create_test_junction(junc: &Path, target: &Path) {
        use std::ffi::c_void;
        use std::fs::OpenOptions;
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::os::windows::io::AsRawHandle as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn DeviceIoControl(
                h: *mut c_void,
                code: u32,
                ib: *const u8,
                il: u32,
                ob: *mut c_void,
                ol: u32,
                br: *mut u32,
                ov: *mut c_void,
            ) -> i32;
        }

        std::fs::create_dir(junc).unwrap();
        let fh = OpenOptions::new()
            .write(true)
            .custom_flags(0x0220_0000)
            .open(junc)
            .unwrap();
        let canon = std::fs::canonicalize(target).unwrap();
        let raw = canon.to_string_lossy();
        let tr = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
        let enc16 = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
        let (sub, prt) = (enc16(&format!(r"\??\{tr}")), enc16(tr));
        let b2 = |v: &[u16]| u16::try_from(v.len() * 2).unwrap_or(0);
        let (sb, pb) = (b2(&sub), b2(&prt));
        let mut hdr = vec![0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb];
        hdr.extend(sub.into_iter().chain([0]).chain(prt).chain([0]));
        let buf: Vec<u8> = hdr.into_iter().flat_map(u16::to_le_bytes).collect();
        let (rh, bp, z) = (fh.as_raw_handle(), buf.as_ptr(), std::ptr::null_mut());
        let (len, mut ret) = (u32::try_from(buf.len()).unwrap_or(0), 0u32);
        // SAFETY: `rh` is an open empty dir handle and `bp` holds `IO_REPARSE_TAG_MOUNT_POINT`.
        let ok = unsafe { DeviceIoControl(rh, 0x0009_00A4, bp, len, z, 0, &raw mut ret, z) };
        assert_ne!(ok, 0);
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "helper subprocess invoked by windows_detached_launch_enforces_job_breakaway"]
    fn windows_detached_launch_job_helper() {
        use std::io::{Read as _, Write as _};

        match std::env::var("FLEET_TEST_JOB_ROLE").ok().as_deref() {
            Some("child") => {
                if let Some(ran) = std::env::var_os("FLEET_TEST_RAN") {
                    let _ = std::fs::write(ran, b"ran");
                }
                let stop = PathBuf::from(std::env::var_os("FLEET_TEST_STOP").unwrap());
                for _ in 0..750 {
                    if stop.exists() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                return;
            }
            Some("launcher") => {}
            _ => return,
        }
        let home = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_HOME").unwrap());
        let bin = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_BIN").unwrap());
        let expect = std::env::var("FLEET_TEST_JOB_EXPECT").unwrap();
        let paths = Paths::new(home);

        // Wait until the parent assigns this process to the test job object.
        let mut gate = [0u8; 1];
        io::stdin().read_exact(&mut gate).unwrap();

        let mut out = io::stdout().lock();
        match launch(&bin, &paths, &[], true) {
            Ok(child) => {
                assert_eq!(expect, "ok");
                writeln!(out, "FLEET_JOB_RESULT:OK:{}", child.id()).unwrap();
                out.flush().unwrap();
                // Stay alive inside the job until the parent closes the job handle.
                let mut hold = [0u8; 1];
                let _ = io::stdin().read(&mut hold);
            }
            Err(err @ SpawnError::Launch { .. }) => {
                assert_eq!(expect, "deny");
                let rendered = err.to_string();
                let bin_dir = bin.parent().unwrap().to_string_lossy();
                assert!(
                    !rendered.contains(bin_dir.as_ref()),
                    "breakaway error included binary path: {rendered}"
                );
                let SpawnError::Launch {
                    bin: err_bin,
                    source,
                } = err
                else {
                    unreachable!();
                };
                assert_eq!(err_bin, Path::new(FLEETD_BIN_NAME));
                assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
                assert!(
                    source.to_string().contains("breakaway"),
                    "unexpected error: {source}"
                );
                writeln!(out, "FLEET_JOB_RESULT:DENY").unwrap();
                out.flush().unwrap();
            }
            Err(other) => panic!("unexpected launch error: {other}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_detached_launch_enforces_job_breakaway() {
        use std::ffi::c_void;
        use std::io::{BufRead as _, BufReader, Write as _};
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
        use windows_sys::Win32::System::Threading::{OpenProcess, WaitForSingleObject};

        #[repr(C)]
        struct BasicLimit {
            per_process_user_time_limit: i64,
            per_job_user_time_limit: i64,
            limit_flags: u32,
            minimum_working_set_size: usize,
            maximum_working_set_size: usize,
            active_process_limit: u32,
            affinity: usize,
            priority_class: u32,
            scheduling_class: u32,
        }
        #[repr(C)]
        struct IoCounters {
            read_op: u64,
            write_op: u64,
            other_op: u64,
            read_tx: u64,
            write_tx: u64,
            other_tx: u64,
        }
        #[repr(C)]
        struct ExtendedLimit {
            basic: BasicLimit,
            io_info: IoCounters,
            process_memory_limit: usize,
            job_memory_limit: usize,
            peak_process_memory_used: usize,
            peak_job_memory_used: usize,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(sa: *const c_void, name: *const u16) -> *mut c_void;
            fn SetInformationJobObject(
                job: *mut c_void,
                class: u32,
                info: *const c_void,
                len: u32,
            ) -> i32;
            fn AssignProcessToJobObject(job: *mut c_void, proc_h: *mut c_void) -> i32;
            fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
            fn TerminateProcess(proc_h: *mut c_void, exit_code: u32) -> i32;
        }
        struct TerminateOnDrop(OwnedHandle, PathBuf);
        impl Drop for TerminateOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::write(&self.1, b"stop");
                // SAFETY: `self.0` owns a process handle with `PROCESS_TERMINATE`.
                unsafe {
                    let _ = TerminateProcess(self.0.as_raw_handle(), 1);
                }
            }
        }

        const JOB_OBJECT_LIMIT_BREAKAWAY_OK: u32 = 0x0000_0800;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
        const EXTENDED_LIMIT_CLASS: u32 = 9;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PROC_ACCESS: u32 = 0x0010_1001; // SYNCHRONIZE | QUERY_LIMITED | TERMINATE

        let dir = tempfile::tempdir().unwrap();
        let exe = std::env::current_exe().unwrap();
        // `launch` passes `--home <home> --detach`, which libtest does not accept.
        // A thin launcher shim delegates to the bounded `role=child` branch of this test binary.
        let script = dir.path().join("child.cmd");
        std::fs::write(
            &script,
            "@echo off\r\nset FLEET_TEST_JOB_ROLE=child\r\n\"%FLEET_TEST_HELPER_EXE%\" --exact spawn::tests::windows_detached_launch_job_helper --ignored --nocapture\r\n",
        )
        .unwrap();

        let run_case = |allow_breakaway: bool| {
            let tag = if allow_breakaway { "ok" } else { "deny" };
            let paths = Paths::new(dir.path().join(format!("home-{tag}")));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let ran = dir.path().join(format!("ran-{tag}.txt"));
            let stop = dir.path().join(format!("stop-{tag}.txt"));

            let mut launcher = Command::new(&exe)
                .args([
                    "--exact",
                    "spawn::tests::windows_detached_launch_job_helper",
                    "--ignored",
                    "--nocapture",
                ])
                .env("FLEET_TEST_JOB_ROLE", "launcher")
                .env("FLEET_TEST_JOB_HOME", &paths.home)
                .env("FLEET_TEST_JOB_BIN", &script)
                .env("FLEET_TEST_JOB_EXPECT", tag)
                .env("FLEET_TEST_HELPER_EXE", &exe)
                .env("FLEET_TEST_RAN", &ran)
                .env("FLEET_TEST_STOP", &stop)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .unwrap();

            // SAFETY: Creating an unnamed local job object and configuring limit flags.
            let job = unsafe {
                let raw = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                assert!(!raw.is_null(), "CreateJobObjectW failed");
                let job = OwnedHandle::from_raw_handle(raw);
                let mut info: ExtendedLimit = std::mem::zeroed();
                info.basic.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                    | if allow_breakaway {
                        JOB_OBJECT_LIMIT_BREAKAWAY_OK
                    } else {
                        0
                    };
                let len = u32::try_from(std::mem::size_of::<ExtendedLimit>()).unwrap();
                assert_ne!(
                    SetInformationJobObject(
                        job.as_raw_handle(),
                        EXTENDED_LIMIT_CLASS,
                        (&raw const info).cast(),
                        len,
                    ),
                    0,
                    "SetInformationJobObject failed: {}",
                    io::Error::last_os_error()
                );
                assert_ne!(
                    AssignProcessToJobObject(job.as_raw_handle(), launcher.as_raw_handle()),
                    0,
                    "AssignProcessToJobObject failed: {}",
                    io::Error::last_os_error()
                );
                job
            };

            let mut stdin = launcher.stdin.take().unwrap();
            stdin.write_all(b"g").unwrap();
            stdin.flush().unwrap();

            let mut reader = BufReader::new(launcher.stdout.take().unwrap());
            let result_line = loop {
                let mut line = String::new();
                let n = reader.read_line(&mut line).unwrap();
                assert!(n > 0, "helper exited before reporting result");
                if let Some(rest) = line.strip_prefix("FLEET_JOB_RESULT:") {
                    break rest.trim().to_owned();
                }
            };

            if allow_breakaway {
                let pid: u32 = result_line
                    .strip_prefix("OK:")
                    .unwrap_or_else(|| panic!("expected OK:<pid>, got {result_line}"))
                    .parse()
                    .unwrap();
                // SAFETY: `pid` is the live child process returned by `launch`.
                let child_raw = unsafe { OpenProcess(PROC_ACCESS, 0, pid) };
                assert!(!child_raw.is_null(), "OpenProcess({pid}) failed");
                // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
                let child_guard = TerminateOnDrop(
                    unsafe { OwnedHandle::from_raw_handle(child_raw) },
                    stop.clone(),
                );
                let mut in_job = -1i32;
                // SAFETY: Both handles are valid for `IsProcessInJob`.
                let ok = unsafe {
                    IsProcessInJob(
                        child_guard.0.as_raw_handle(),
                        job.as_raw_handle(),
                        &raw mut in_job,
                    )
                };
                assert_ne!(ok, 0);
                assert_eq!(in_job, 0, "detached child must not belong to caller job");

                // Closing the job terminates `launcher` while the detached child stays running.
                drop(job);
                let _ = launcher.wait().unwrap();
                drop(stdin);
                // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                let wait =
                    unsafe { WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 100) };
                assert_eq!(wait, WAIT_TIMEOUT, "detached child exited when job closed");

                std::fs::write(&stop, b"stop").unwrap();
                // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                let done =
                    unsafe { WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 5_000) };
                assert_eq!(done, WAIT_OBJECT_0, "detached child did not exit cleanly");
                assert!(ran.exists(), "detached child did not execute");
            } else {
                assert_eq!(result_line, "DENY");
                drop(stdin);
                let status = launcher.wait().unwrap();
                assert!(status.success(), "helper failed: {status}");
                drop(job);
                assert!(!ran.exists(), "child ran despite breakaway denial");
            }
        };

        run_case(true);
        run_case(false);
    }
}
