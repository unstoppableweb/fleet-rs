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
    let file = fleet_core::win_ipc_acl::open_private_file(&stderr_path(paths), true)?;
    file.set_len(0)?;
    Ok(file)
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
fn launch(bin: &Path, paths: &Paths, args: &[OsString], detach: bool) -> Result<Child, SpawnError> {
    use std::os::windows::process::CommandExt as _;
    const BASE: u32 = 0x0800_0200; // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
    let err = |source| SpawnError::Launch {
        bin: bin.to_owned(),
        source,
    };
    let run = |flags: u32| {
        let stderr = open_stderr(paths).map_or_else(|_| Stdio::null(), Stdio::from);
        let mut cmd = Command::new(bin);
        cmd.arg("--home").arg(&paths.home).args(args);
        if detach {
            cmd.arg("--detach");
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr);
        cmd.creation_flags(flags).spawn()
    };
    if detach {
        match run(BASE | 0x0100_0000) {
            Err(e) if e.raw_os_error() == Some(5) => {}
            other => return other.map_err(err),
        }
    }
    run(BASE).map_err(err)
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

async fn connect_before(connector: &Connector, deadline: Instant) -> Result<Client> {
    #[cfg(windows)]
    {
        let limit = deadline.min(Instant::now() + connector.options().handshake_timeout);
        connector.connect_until(limit).await
    }
    #[cfg(not(windows))]
    {
        let _ = deadline;
        connector.connect().await
    }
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
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(ClientError::NotRunning(path))) if connector.is_session_home() => {
                return Err(ClientError::NotRunningForSessionHome(path));
            }
            Ok(Err(error)) if error.is_not_running() => break,
            #[cfg(windows)]
            Ok(Err(ClientError::Io { source, .. }))
                if source.kind() == io::ErrorKind::ConnectionAborted
                    || source.raw_os_error() == Some(32) =>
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
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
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
    match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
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
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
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
            let pd = io::ErrorKind::PermissionDenied;
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let bad = Paths::new(dir.path().join("unsafe-home"));
            std::fs::create_dir(&bad.home).unwrap();
            let err = SpawnLock::try_acquire(&bad).unwrap_err();
            assert!(matches!(err, SpawnError::Lock { ref source, .. } if source.kind() == pd));
            assert!(!bad.run_dir.exists() && !bad.spawn_lock.exists());
            drop(open_stderr(&paths).unwrap());
            truncate_stderr(&paths).unwrap();
            let chk = |p| {
                assert_eq!(open_stderr(p).unwrap_err().kind(), pd);
                assert_eq!(truncate_stderr(p).unwrap_err().kind(), pd);
            };
            let (victim, sp) = (dir.path().join("victim.txt"), stderr_path(&paths));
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
}
