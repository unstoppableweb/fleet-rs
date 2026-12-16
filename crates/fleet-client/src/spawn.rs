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

/// Allows at most one retry after `Rejected(Unauthorized)` during startup wait loops
/// for a concurrent token file replacement, then fails fast on persistent rejections.
const MAX_UNAUTHORIZED_RETRIES: u8 = 1;

fn should_retry_connect(error: &ClientError, unauthorized_retries: &mut u8) -> bool {
    if error.is_retryable_connect() {
        return true;
    }
    if matches!(
        error,
        ClientError::Rejected(fleet_protocol::GoodbyeReason::Unauthorized)
    ) && *unauthorized_retries < MAX_UNAUTHORIZED_RETRIES
    {
        *unauthorized_retries += 1;
        return true;
    }
    false
}

fn poll_child_exit(
    paths: &Paths,
    child: &mut Child,
    exited: &mut Option<(ExitStatus, Instant)>,
    other_daemon_holds_lock: &mut bool,
) -> Result<()> {
    if exited.is_none()
        && let Ok(Some(status)) = child.try_wait()
    {
        // After AlreadyRunning, wait while another daemon holds the lock,
        // including during a long pre-migration backup.
        *other_daemon_holds_lock = paths.daemon_is_locked()?
            || read_tail(&stderr_path(paths)).contains("another fleetd is already running");
        *exited = Some((status, Instant::now()));
    }
    Ok(())
}

#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpawnedPidCheck {
    Accept,
    WaitingForChildExit,
}

#[cfg(windows)]
fn check_spawned_server_pid(
    paths: &Paths,
    client_pid: u32,
    child: &mut Option<Child>,
    exited: &mut Option<(ExitStatus, Instant)>,
    other_daemon_holds_lock: &mut bool,
) -> Result<SpawnedPidCheck> {
    let Some(spawned) = child.as_mut() else {
        return Ok(SpawnedPidCheck::Accept);
    };
    let spawned_pid = spawned.id();
    if client_pid == spawned_pid {
        return Ok(SpawnedPidCheck::Accept);
    }
    poll_child_exit(paths, spawned, exited, other_daemon_holds_lock)?;
    if *other_daemon_holds_lock {
        return Ok(SpawnedPidCheck::Accept);
    }
    if paths.daemon_is_locked()? {
        if exited.is_some() {
            *other_daemon_holds_lock = true;
            return Ok(SpawnedPidCheck::Accept);
        }
        return Ok(SpawnedPidCheck::WaitingForChildExit);
    }
    Err(ClientError::ServerIdentity(format!(
        "connected daemon pid {client_pid} does not match spawned fleetd pid {spawned_pid}"
    )))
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
        expect(clippy::never_loop, reason = "Windows retries outdated discovery")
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
            Ok(Err(error))
                if error.is_outdated_discovery()
                    || matches!(
                        &error,
                        ClientError::Io { source, .. } if source.raw_os_error() == Some(32)
                    ) =>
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
    let mut unauthorized_retries = 0u8;
    let lock = loop {
        if let Some(lock) = SpawnLock::try_acquire(paths)? {
            break lock;
        }
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(error)) if should_retry_connect(&error, &mut unauthorized_retries) => {}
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
        Ok(Err(error)) if should_retry_connect(&error, &mut unauthorized_retries) => {}
        Ok(Err(error)) => return Err(error),
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }

    // Keep ownership of any launched child until the attempt ends. None
    // means we still have our one launch available when the old owner exits.
    let mut child = None;
    let result = wait_for_daemon(
        connector,
        &mut child,
        spawn,
        deadline,
        &mut unauthorized_retries,
        timeout_error,
    )
    .await;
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
    unauthorized_retries: &mut u8,
    timeout_error: impl Fn() -> ClientError,
) -> Result<Client> {
    let mut delay = POLL_START;
    let mut exited: Option<(ExitStatus, Instant)> = None;
    let mut other_daemon_holds_lock = false;
    loop {
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline)).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => {
                #[cfg(windows)]
                if check_spawned_server_pid(
                    connector.paths(),
                    client.daemon().pid,
                    child,
                    &mut exited,
                    &mut other_daemon_holds_lock,
                )? == SpawnedPidCheck::WaitingForChildExit
                {
                    drop(client);
                } else {
                    return Ok(client);
                }
                #[cfg(not(windows))]
                return Ok(client);
            }
            Ok(Err(error)) if should_retry_connect(&error, unauthorized_retries) => {}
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
        if let Some(spawned) = child.as_mut() {
            poll_child_exit(
                connector.paths(),
                spawned,
                &mut exited,
                &mut other_daemon_holds_lock,
            )?;
        }
        if other_daemon_holds_lock && !connector.paths().daemon_is_locked()? {
            // Our single launch is spent and the winner is gone. Release
            // spawn.lock via the caller so another attempt can recover.
            return Err(ClientError::NotRunning(connector.paths().socket.clone()));
        }
        // Our daemon died, but a rival may be coming up: allow it a moment,
        // then report what ours said.
        if let Some((status, at)) = exited
            && !other_daemon_holds_lock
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

    #[test]
    fn retry_connect_bounds_unauthorized_and_rejects_generic_aborted() {
        use fleet_protocol::GoodbyeReason::Unauthorized;

        let mut retries = 0u8;
        let not_running = ClientError::NotRunning(PathBuf::from("pipe"));
        assert!(should_retry_connect(&not_running, &mut retries));
        assert_eq!(retries, 0);

        let unauth = ClientError::Rejected(Unauthorized);
        assert!(should_retry_connect(&unauth, &mut retries));
        assert_eq!(retries, 1);
        assert!(!should_retry_connect(&unauth, &mut retries));

        let mut cred_retries = 0u8;
        let session_only = ClientError::SessionCredentialOnlyRejected(Unauthorized);
        assert!(!should_retry_connect(&session_only, &mut cred_retries));
        assert_eq!(cred_retries, 0);

        #[cfg(windows)]
        {
            let plain_aborted = ClientError::io(
                "verify",
                io::Error::new(io::ErrorKind::ConnectionAborted, "plain abort"),
            );
            assert!(!plain_aborted.is_outdated_discovery());
            assert!(!plain_aborted.is_retryable_connect());
            assert!(!should_retry_connect(&plain_aborted, &mut cred_retries));

            let id_err = ClientError::ServerIdentity("mismatch".into());
            assert!(!id_err.is_outdated_discovery());
            assert!(!should_retry_connect(&id_err, &mut cred_retries));
        }
    }

    #[cfg(windows)]
    #[test]
    fn check_spawned_server_pid_enforces_match_unless_another_daemon_holds_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();

        let mut no_child = None;
        let mut exited = None;
        let mut lost = false;
        assert_eq!(
            check_spawned_server_pid(&paths, 1234, &mut no_child, &mut exited, &mut lost).unwrap(),
            SpawnedPidCheck::Accept
        );

        let exe = std::env::current_exe().unwrap();
        let spawn_dummy = || {
            use std::os::windows::process::CommandExt as _;
            Command::new(&exe)
                .arg("--help")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x0800_0000)
                .spawn()
                .unwrap()
        };
        let spawn_live = || {
            use std::os::windows::process::CommandExt as _;
            Command::new("sort.exe")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x0800_0000)
                .spawn()
                .unwrap()
        };

        // Matching PID succeeds.
        let mut c1 = Some(spawn_dummy());
        let pid1 = c1.as_ref().unwrap().id();
        let (mut e1, mut l1) = (None, false);
        assert_eq!(
            check_spawned_server_pid(&paths, pid1, &mut c1, &mut e1, &mut l1).unwrap(),
            SpawnedPidCheck::Accept
        );
        let _ = c1.unwrap().wait();

        // Non-matching PID after child exit, with no other daemon holding the lock, returns ServerIdentity.
        let mut c2 = Some(spawn_dummy());
        let pid2 = c2.as_ref().unwrap().id();
        let _ = c2.as_mut().unwrap().wait();
        let (mut e2, mut l2) = (None, false);
        let err = check_spawned_server_pid(&paths, pid2.wrapping_add(4), &mut c2, &mut e2, &mut l2)
            .unwrap_err();
        assert!(matches!(err, ClientError::ServerIdentity(_)), "{err:?}");

        // Live child with non-matching PID fails fast when fleetd.lock is not held,
        // waits while fleetd.lock is held, and accepts once the child exits.
        let mut live = Some(spawn_live());
        let live_pid = live.as_ref().unwrap().id();
        let (mut el, mut ll) = (None, false);
        let err = check_spawned_server_pid(
            &paths,
            live_pid.wrapping_add(4),
            &mut live,
            &mut el,
            &mut ll,
        )
        .unwrap_err();
        assert!(matches!(err, ClientError::ServerIdentity(_)), "{err:?}");
        assert!(el.is_none() && !ll);

        let lock =
            fleet_core::win_ipc_acl::open_private_file(&paths.run_dir.join("fleetd.lock"), true)
                .unwrap();
        lock.try_lock().unwrap();
        assert_eq!(
            check_spawned_server_pid(
                &paths,
                live_pid.wrapping_add(4),
                &mut live,
                &mut el,
                &mut ll
            )
            .unwrap(),
            SpawnedPidCheck::WaitingForChildExit
        );
        assert!(el.is_none() && !ll);

        drop(live.as_mut().unwrap().stdin.take());
        let _ = live.as_mut().unwrap().wait();
        assert_eq!(
            check_spawned_server_pid(
                &paths,
                live_pid.wrapping_add(4),
                &mut live,
                &mut el,
                &mut ll
            )
            .unwrap(),
            SpawnedPidCheck::Accept
        );
        assert!(el.is_some() && ll);
        drop(lock);
    }

    #[cfg(windows)]
    #[test]
    fn check_spawned_server_pid_rechecks_live_lock_after_child_exit() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();

        let exe = std::env::current_exe().unwrap();
        let mut child = {
            use std::os::windows::process::CommandExt as _;
            Some(
                Command::new(&exe)
                    .arg("--help")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .creation_flags(0x0800_0000)
                    .spawn()
                    .unwrap(),
            )
        };
        let child_pid = child.as_ref().unwrap().id();
        let _ = child.as_mut().unwrap().wait();

        // Poll exit while fleetd.lock is free.
        let (mut exited, mut other_holds_lock) = (None, false);
        poll_child_exit(
            &paths,
            child.as_mut().unwrap(),
            &mut exited,
            &mut other_holds_lock,
        )
        .unwrap();
        assert!(exited.is_some() && !other_holds_lock);

        // Another same-user daemon acquires fleetd.lock afterward.
        let lock =
            fleet_core::win_ipc_acl::open_private_file(&paths.run_dir.join("fleetd.lock"), true)
                .unwrap();
        lock.try_lock().unwrap();
        assert_eq!(
            check_spawned_server_pid(
                &paths,
                child_pid.wrapping_add(4),
                &mut child,
                &mut exited,
                &mut other_holds_lock,
            )
            .unwrap(),
            SpawnedPidCheck::Accept
        );
        assert!(other_holds_lock);
        drop(lock);
    }
}
