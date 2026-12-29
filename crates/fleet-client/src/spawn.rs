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

use fleet_core::file_lock::FileLock;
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
/// Fresh budget for classifying the Windows instance lock after a connect attempt.
#[cfg(windows)]
pub const FALLBACK_CLASSIFY_BUDGET: Duration = Duration::from_millis(500);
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
    _file: FileLock,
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
            Ok(()) => Ok(Some(Self {
                _file: FileLock::adopt(file),
            })),
            Err(rustix::io::Errno::WOULDBLOCK) => Ok(None),
            Err(errno) => Err(lock_err(errno.into())),
        }
    }

    #[cfg(all(test, windows))]
    fn try_acquire(paths: &Paths) -> Result<Option<Self>, SpawnError> {
        Self::try_acquire_until(
            paths,
            std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET,
        )
    }

    #[cfg(windows)]
    fn try_acquire_until(
        paths: &Paths,
        deadline: std::time::Instant,
    ) -> Result<Option<Self>, SpawnError> {
        use fleet_core::win_ipc_acl as acl;
        let lock_err = |source| SpawnError::Lock {
            path: paths.spawn_lock.clone(),
            source,
        };
        acl::ensure_private_dir_until(&paths.home, deadline).map_err(lock_err)?;
        acl::ensure_private_dir_until(&paths.run_dir, deadline).map_err(lock_err)?;
        let file =
            acl::open_private_file_until(&paths.spawn_lock, true, deadline).map_err(lock_err)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self {
                _file: FileLock::adopt(file),
            })),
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
    return fleet_core::win_ipc_acl::open_private_file_until(
        &stderr_path(paths),
        false,
        std::time::Instant::now(),
    )?
    .set_len(0);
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
fn open_stderr_until(paths: &Paths, deadline: std::time::Instant) -> io::Result<File> {
    let path = stderr_path(paths);
    let file = fleet_core::win_ipc_acl::open_private_file_until(&path, true, deadline)?;
    file.set_len(0)?;
    let id = fleet_core::win_fs::file_identity(&file)?.stable_id()?;
    let append = fleet_core::win_ipc_acl::open_private_append_until(&path, deadline)?;
    if fleet_core::win_fs::file_identity(&append)?.stable_id()? != id {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "stderr file changed during open",
        ));
    }
    drop(file);
    Ok(append)
}

#[cfg(all(test, windows))]
fn open_stderr(paths: &Paths) -> io::Result<File> {
    open_stderr_until(
        paths,
        std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET,
    )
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
    let Ok(mut file) = fleet_core::win_ipc_acl::open_private_read_no_retry(path) else {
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

async fn read_tail_bounded(path: PathBuf) -> String {
    const TAIL_BUDGET: Duration = Duration::from_millis(50);
    tokio::time::timeout(
        TAIL_BUDGET,
        tokio::task::spawn_blocking(move || read_tail(&path)),
    )
    .await
    .ok()
    .and_then(std::result::Result::ok)
    .unwrap_or_default()
}

#[cfg(windows)]
fn capped_win_deadline(deadline: Instant) -> Option<std::time::Instant> {
    let rem = deadline.checked_duration_since(Instant::now())?;
    if rem.is_zero() {
        return None;
    }
    Some(std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET.min(rem))
}

#[cfg(windows)]
async fn try_acquire_lock_until(
    paths: &Paths,
    deadline: Instant,
    timeout_error: &impl Fn() -> ClientError,
) -> Result<Option<SpawnLock>> {
    let Some(op_deadline) = capped_win_deadline(deadline) else {
        return Err(timeout_error());
    };
    let paths = paths.clone();
    let handle = tokio::task::spawn_blocking(move || {
        if std::time::Instant::now() >= op_deadline {
            return None;
        }
        Some(SpawnLock::try_acquire_until(&paths, op_deadline))
    });
    match tokio::time::timeout_at(deadline, handle).await {
        Ok(Ok(Some(res))) => res.map_err(ClientError::from),
        Ok(Ok(None)) | Err(_) => Err(timeout_error()),
        Ok(Err(error)) => Err(ClientError::io("spawn lock task", io::Error::other(error))),
    }
}

#[cfg(windows)]
async fn read_live_lock_holder_until(
    paths: &Paths,
    deadline: Instant,
    timeout_error: &impl Fn() -> ClientError,
) -> Result<crate::paths::LiveLockHolder> {
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }
    match paths.read_live_lock_holder_until(deadline).await {
        Err(ClientError::Timeout { .. }) if Instant::now() >= deadline => Err(timeout_error()),
        other => other,
    }
}

#[cfg(windows)]
async fn read_final_handoff_lock_holder_until(
    paths: &Paths,
    deadline: Instant,
    timeout_error: &impl Fn() -> ClientError,
) -> Result<crate::paths::LiveLockHolder> {
    #[cfg(test)]
    if let Ok(h) = WAIT_HOOK.try_with(std::sync::Arc::clone)
        && h.pause.swap(false, std::sync::atomic::Ordering::AcqRel)
    {
        h.n[2].notify_one();
        h.n[3].notified().await;
    }
    let fresh = read_live_lock_holder_until(paths, deadline, timeout_error).await?;
    #[cfg(test)]
    if let Ok(h) = WAIT_HOOK.try_with(std::sync::Arc::clone)
        && h.pause_after_lock_read
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    {
        h.n[2].notify_one();
        h.n[3].notified().await;
    }
    Ok(fresh)
}

#[cfg(windows)]
async fn open_stderr_bounded(
    paths: &Paths,
    deadline: Instant,
    timeout_error: &impl Fn() -> ClientError,
) -> Result<Stdio> {
    let Some(op_deadline) = capped_win_deadline(deadline) else {
        return Err(timeout_error());
    };
    let paths = paths.clone();
    let handle = tokio::task::spawn_blocking(move || {
        if std::time::Instant::now() >= op_deadline {
            return None;
        }
        Some(open_stderr_until(&paths, op_deadline))
    });
    match tokio::time::timeout_at(deadline, handle).await {
        Ok(Ok(Some(Ok(file)))) => Ok(Stdio::from(file)),
        Ok(Ok(Some(Err(_))) | Err(_)) => Ok(Stdio::null()),
        Ok(Ok(None)) | Err(_) => Err(timeout_error()),
    }
}

#[cfg(windows)]
fn current_process_in_job() -> bool {
    use std::ffi::c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
    }
    let mut in_job = 0i32;
    // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle; null job checks any job.
    let ok = unsafe { IsProcessInJob(GetCurrentProcess(), std::ptr::null_mut(), &raw mut in_job) };
    ok != 0 && in_job != 0
}

#[cfg(windows)]
fn process_is_in_job(proc_h: *mut std::ffi::c_void) -> io::Result<bool> {
    use std::ffi::c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn IsProcessInJob(proc_h: *mut c_void, job: *mut c_void, res: *mut i32) -> i32;
    }
    let mut in_job = 0i32;
    // SAFETY: `proc_h` is a valid Win32 process handle; null job checks any job.
    if unsafe { IsProcessInJob(proc_h, std::ptr::null_mut(), &raw mut in_job) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(in_job != 0)
}

#[cfg(windows)]
fn terminate_and_wait<T>(
    target: &mut T,
    kill: impl FnOnce(&mut T) -> io::Result<()>,
    wait: impl FnOnce(&mut T) -> io::Result<ExitStatus>,
    mut try_wait: impl FnMut(&mut T) -> io::Result<Option<ExitStatus>>,
    bound: Duration,
) -> String {
    let Err(ke) = kill(target) else {
        let _ = wait(target);
        return String::new();
    };
    let end = std::time::Instant::now() + bound;
    loop {
        match try_wait(target) {
            Ok(Some(_)) => return String::new(),
            Err(we) => return format!("; kill failed ({ke}); wait probe failed ({we})"),
            Ok(None) => match end.checked_duration_since(std::time::Instant::now()) {
                Some(r) if !r.is_zero() => std::thread::sleep(r.min(Duration::from_millis(50))),
                _ => return format!("; kill failed ({ke}); child exit unconfirmed"),
            },
        }
    }
}

#[cfg(windows)]
fn check_job_fallback() -> Result<(), io::Error> {
    use fleet_proc::AgentsJobCheck as C;
    let msg: String = match fleet_proc::check_process_in_any_agents_job(None, None) {
        C::Clear => return Ok(()),
        C::InJob => "cannot start fleetd inside a running fleetd's Windows job object".into(),
        C::Unclear { fleetd_pid, reason } => {
            let p = fleetd_pid.map_or(String::new(), |p| format!("pid {p}: "));
            format!("cannot confirm this process is outside fleetd ({p}{reason})")
        }
    };
    Err(io::Error::new(io::ErrorKind::PermissionDenied, msg))
}

#[cfg(windows)]
fn spawn_with_job_check(
    mut cmd: Command,
    bin: &Path,
    detach: bool,
    check_fb: fn() -> Result<(), io::Error>,
) -> Result<Child, SpawnError> {
    use std::os::windows::io::AsRawHandle as _;
    use std::os::windows::process::CommandExt as _;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
    let path_free_err = |source| SpawnError::Launch {
        bin: PathBuf::from(FLEETD_BIN_NAME),
        source,
    };
    let in_job = detach && current_process_in_job();
    let pre = in_job.then(check_fb);
    let flags = if detach {
        CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP | CREATE_BREAKAWAY_FROM_JOB
    } else {
        CREATE_NO_WINDOW
    };
    let mut fallback = false;
    let mut child = match cmd.creation_flags(flags).spawn() {
        Ok(child) => child,
        Err(source) if in_job && source.raw_os_error() == Some(5) => {
            if let Some(Err(e)) = pre {
                return Err(path_free_err(e));
            }
            fallback = true;
            cmd.creation_flags(CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP)
                .spawn()
                .map_err(|source| SpawnError::Launch {
                    bin: bin.to_owned(),
                    source,
                })?
        }
        Err(source) => {
            return Err(SpawnError::Launch {
                bin: bin.to_owned(),
                source,
            });
        }
    };
    if detach && !fallback {
        let b = Duration::from_secs(2);
        let f = |c: &mut Child| terminate_and_wait(c, Child::kill, Child::wait, Child::try_wait, b);
        match process_is_in_job(child.as_raw_handle()) {
            Ok(false) => {}
            Ok(true) if in_job => {
                if let Some(Err(e)) = pre {
                    let msg = format!("{e}{}", f(&mut child));
                    return Err(path_free_err(io::Error::new(e.kind(), msg)));
                }
            }
            Ok(true) => {
                let n = f(&mut child);
                return Err(path_free_err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("detached fleetd remained inside caller's Windows job object{n}"),
                )));
            }
            Err(source) => {
                let msg = format!("{source}{}", f(&mut child));
                return Err(path_free_err(io::Error::new(source.kind(), msg)));
            }
        }
    }
    Ok(child)
}

#[cfg(windows)]
fn launch(
    bin: &Path,
    paths: &Paths,
    args: &[OsString],
    detach: bool,
    stderr: Stdio,
) -> Result<Child, SpawnError> {
    let mut cmd = Command::new(bin);
    cmd.arg("--home").arg(&paths.home).args(args);
    if detach {
        cmd.arg("--detach");
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    spawn_with_job_check(cmd, bin, detach, check_job_fallback)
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

/// Allows at most one retry after a post-`Auth` token `Unauthorized` rejection
/// during startup wait loops, then returns the rejection.
pub(crate) const MAX_UNAUTHORIZED_RETRIES: u8 = 1;

pub(crate) struct AuthBudget {
    pub(crate) retries: u8,
    pub(crate) max: u8,
    pub(crate) rejected: bool,
    pub(crate) token_rotated: bool,
}
impl AuthBudget {
    pub(crate) const fn new(max: u8) -> Self {
        Self {
            retries: 0,
            max,
            rejected: false,
            token_rotated: false,
        }
    }
    pub(crate) const fn spent(&self) -> bool {
        self.retries > self.max
    }
}

fn should_retry_connect(error: &ClientError, budget: &mut AuthBudget) -> bool {
    if budget.spent() {
        return false;
    }
    if error.is_retryable_connect() {
        return true;
    }
    if matches!(
        error,
        ClientError::Rejected(fleet_protocol::GoodbyeReason::Unauthorized)
    ) && budget.rejected
        && budget.retries < budget.max
    {
        budget.retries += 1;
        return true;
    }
    false
}

#[cfg(windows)]
fn live_lock_is_held(holder: &crate::paths::LiveLockHolder) -> Result<bool> {
    use crate::paths::{
        LiveLockHolder, unbound_lock_identity_error, unsupported_lock_format_error,
    };
    match holder {
        LiveLockHolder::Bound(_) | LiveLockHolder::Starting => Ok(true),
        LiveLockHolder::Unlocked => Ok(false),
        LiveLockHolder::Unbound => Err(unbound_lock_identity_error()),
        LiveLockHolder::UnsupportedFormat => Err(unsupported_lock_format_error()),
    }
}

#[cfg(windows)]
async fn poll_child_exit(
    paths: &Paths,
    child: &mut Child,
    exited: &mut Option<(ExitStatus, Instant)>,
    other_daemon_holds_lock: &mut bool,
    deadline: Instant,
    timeout_error: &impl Fn() -> ClientError,
) -> Result<()> {
    if exited.is_none()
        && let Ok(Some(status)) = child.try_wait()
    {
        // After AlreadyRunning, wait while another daemon holds the lock,
        // including during a long pre-migration backup.
        let holder = read_live_lock_holder_until(paths, deadline, timeout_error).await?;
        let locked = live_lock_is_held(&holder)?;
        *other_daemon_holds_lock = locked
            || read_tail_bounded(stderr_path(paths))
                .await
                .contains("another fleetd is already running");
        *exited = Some((status, Instant::now()));
    }
    Ok(())
}

#[cfg(not(windows))]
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

#[cfg(test)]
#[derive(Default)]
pub(crate) struct WaitHook {
    pub(crate) n: [tokio::sync::Notify; 4],
    #[cfg(windows)]
    pub(crate) pause: std::sync::atomic::AtomicBool,
    #[cfg(windows)]
    pub(crate) pause_after_lock_read: std::sync::atomic::AtomicBool,
    #[cfg(windows)]
    pub(crate) outdated_seen: std::sync::atomic::AtomicUsize,
    #[cfg(windows)]
    pub(crate) budget_retries_after_outdated: std::sync::atomic::AtomicU8,
}
#[cfg(test)]
tokio::task_local! { pub(crate) static WAIT_HOOK: std::sync::Arc<WaitHook>; }

async fn connect_before(
    connector: &Connector,
    deadline: Instant,
    budget: &mut AuthBudget,
) -> Result<Client> {
    let limit = deadline.min(Instant::now() + connector.options().handshake_timeout);
    connector.connect_until_detailed(limit, budget).await
}

#[cfg(windows)]
async fn connect_before_with_target(
    connector: &Connector,
    deadline: Instant,
    budget: &mut AuthBudget,
    target: &crate::client::ConnectTarget,
) -> Result<Client> {
    let limit = deadline.min(Instant::now() + connector.options().handshake_timeout);
    connector
        .connect_with_target_until_detailed(limit, budget, target)
        .await
}

/// Launch outcome reported by [`crate::Client::connect_or_spawn_with_status`]
/// and [`crate::Connector::connect_or_spawn_with_status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectSpawnStatus {
    /// Connected to an already-existing daemon without launching a child.
    Existing,
    /// Launched a daemon process and connected to it.
    Spawned,
    /// Launched a daemon process that lost the startup race and handed off to
    /// a concurrent daemon.
    HandedOffAfterSpawn,
}

impl ConnectSpawnStatus {
    /// Returns `true` when the connected daemon is the process launched by
    /// this call.
    #[must_use]
    pub const fn connected_to_spawned(self) -> bool {
        matches!(self, Self::Spawned)
    }

    /// Returns `true` when this call spent its single launch allowance,
    /// whether it connected to its own child or handed off to a concurrent
    /// daemon.
    #[must_use]
    pub const fn launched(self) -> bool {
        !matches!(self, Self::Existing)
    }
}

pub(crate) async fn connect_or_spawn(
    connector: &Connector,
    spawn: &SpawnOptions,
) -> Result<Client> {
    connect_or_spawn_with_status(connector, spawn)
        .await
        .map(|(client, _)| client)
}

pub(crate) async fn connect_or_spawn_with_status(
    connector: &Connector,
    spawn: &SpawnOptions,
) -> Result<(Client, ConnectSpawnStatus)> {
    connect_or_spawn_with_limit_status(connector, spawn, MAX_UNAUTHORIZED_RETRIES).await
}

pub(crate) async fn connect_or_spawn_with_limit(
    connector: &Connector,
    spawn: &SpawnOptions,
    max_unauthorized_retries: u8,
) -> Result<Client> {
    connect_or_spawn_with_limit_status(connector, spawn, max_unauthorized_retries)
        .await
        .map(|(client, _)| client)
}

async fn connect_or_spawn_with_limit_status(
    connector: &Connector,
    spawn: &SpawnOptions,
    max_unauthorized_retries: u8,
) -> Result<(Client, ConnectSpawnStatus)> {
    let mut result = connect_or_spawn_inner(connector, spawn, max_unauthorized_retries).await;
    if let Err(ClientError::Spawn(SpawnError::Timeout { log, .. })) = &mut result {
        *log = read_tail_bounded(stderr_path(connector.paths())).await;
    }
    result
}

#[cfg(windows)]
fn is_windows_initial_connect_retry(error: &ClientError) -> bool {
    error.is_outdated_discovery()
        || matches!(error, ClientError::Timeout { .. })
        || matches!(
            error,
            ClientError::Io { source, .. } if matches!(source.raw_os_error(), Some(32 | 233))
        )
}

async fn connect_or_spawn_inner(
    connector: &Connector,
    spawn: &SpawnOptions,
    max_unauthorized_retries: u8,
) -> Result<(Client, ConnectSpawnStatus)> {
    let paths = connector.paths();
    let deadline = Instant::now() + spawn.timeout;
    let mut budget = AuthBudget::new(max_unauthorized_retries);
    let timeout_error = || {
        ClientError::Spawn(SpawnError::Timeout {
            after: spawn.timeout,
            log: String::new(),
        })
    };
    #[cfg(windows)]
    let mut retry_delay = POLL_START;
    // Without a start, outdated discovery needs the final lock check, also when
    // a later connection attempt uses up the remaining time.
    #[cfg(windows)]
    let mut classify = false;
    loop {
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline, &mut budget))
            .await
        {
            #[cfg(windows)]
            Err(_) if classify => break,
            #[cfg(windows)]
            Ok(Err(ClientError::Timeout { .. })) if classify && Instant::now() >= deadline => break,
            Err(_) => return Err(timeout_error()),
            Ok(Err(ClientError::Timeout { .. })) if Instant::now() >= deadline => {
                return Err(timeout_error());
            }
            Ok(Ok(client)) => return Ok((client, ConnectSpawnStatus::Existing)),
            Ok(Err(error)) if budget.spent() => return Err(error),
            Ok(Err(error)) if budget.token_rotated && should_retry_connect(&error, &mut budget) => {
            }
            Ok(Err(ClientError::NotRunning(path)))
                if !spawn.no_start && connector.is_session_home() =>
            {
                return Err(ClientError::NotRunningForSessionHome(path));
            }
            Ok(Err(error)) if error.is_not_running() => break,
            #[cfg(windows)]
            Ok(Err(error)) if is_windows_initial_connect_retry(&error) => {
                classify |= spawn.no_start && error.is_outdated_discovery();
                if Instant::now() >= deadline && !classify {
                    return Err(timeout_error());
                }
                tokio::time::sleep_until((Instant::now() + retry_delay).min(deadline)).await;
                if classify && Instant::now() >= deadline {
                    break;
                }
                retry_delay = (retry_delay * 3 / 2).min(POLL_MAX);
            }
            Ok(Err(error)) => return Err(error),
        }
    }

    if spawn.no_start {
        // Discovery or the socket can disappear before the instance lock is released.
        #[cfg(windows)]
        let locked = {
            let fresh = Instant::now() + FALLBACK_CLASSIFY_BUDGET;
            let holder = read_final_handoff_lock_holder_until(paths, fresh, &timeout_error).await?;
            live_lock_is_held(&holder)?
        };
        #[cfg(not(windows))]
        let locked = paths.daemon_is_locked()?;
        return Err(if locked {
            ClientError::NotAcceptingConnections
        } else {
            ClientError::StartDisabled(connector.is_session_home())
        });
    }

    // Serialize spawners; whoever waits keeps an eye out for the daemon.
    let mut delay = POLL_START;
    let lock = loop {
        #[cfg(windows)]
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        #[cfg(windows)]
        let acquired = try_acquire_lock_until(paths, deadline, &timeout_error).await?;
        #[cfg(not(windows))]
        let acquired = SpawnLock::try_acquire(paths)?;
        if let Some(lock) = acquired {
            break lock;
        }
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline, &mut budget))
            .await
        {
            Err(_) => return Err(timeout_error()),
            Ok(Err(ClientError::Timeout { .. })) if Instant::now() >= deadline => {
                return Err(timeout_error());
            }
            Ok(Ok(client)) => return Ok((client, ConnectSpawnStatus::Existing)),
            Ok(Err(error)) if should_retry_connect(&error, &mut budget) => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 3 / 2).min(POLL_MAX);
    };

    // The previous holder may have finished the job.
    match tokio::time::timeout_at(deadline, connect_before(connector, deadline, &mut budget)).await
    {
        Err(_) => return Err(timeout_error()),
        Ok(Ok(client)) => return Ok((client, ConnectSpawnStatus::Existing)),
        Ok(Err(error)) if should_retry_connect(&error, &mut budget) => {}
        Ok(Err(error)) => return Err(error),
    }
    if Instant::now() >= deadline {
        return Err(timeout_error());
    }

    // Keep ownership of any launched child until the attempt ends. None
    // means we still have our one launch available when the old owner exits.
    let mut child = None;
    let result = wait_for_daemon_with_status(
        connector,
        &mut child,
        spawn,
        deadline,
        &mut budget,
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

#[cfg(test)]
pub(crate) async fn wait_for_daemon(
    connector: &Connector,
    child: &mut Option<Child>,
    spawn: &SpawnOptions,
    deadline: Instant,
    budget: &mut AuthBudget,
    timeout_error: impl Fn() -> ClientError,
) -> Result<Client> {
    wait_for_daemon_with_status(connector, child, spawn, deadline, budget, timeout_error)
        .await
        .map(|(client, _)| client)
}

pub(crate) async fn wait_for_daemon_with_status(
    connector: &Connector,
    child: &mut Option<Child>,
    spawn: &SpawnOptions,
    deadline: Instant,
    budget: &mut AuthBudget,
    timeout_error: impl Fn() -> ClientError,
) -> Result<(Client, ConnectSpawnStatus)> {
    #[cfg(test)]
    let _ = WAIT_HOOK.try_with(|h| h.n[0].notify_one());
    let mut delay = POLL_START;
    let mut exited: Option<(ExitStatus, Instant)> = None;
    let mut other_daemon_holds_lock = false;
    #[cfg(windows)]
    let disc = |c: Option<&Client>| {
        ClientError::Disconnected(
            c.and_then(Client::disconnect_reason)
                .unwrap_or(crate::error::DisconnectReason::Eof),
        )
    };
    loop {
        #[cfg(windows)]
        {
            use crate::client::ConnectTarget;
            use crate::paths::LiveLockHolder;
            if budget.spent() {
                return Err(disc(None));
            }
            if let Some(spawned) = child.as_mut()
                && exited.is_none()
            {
                poll_child_exit(
                    connector.paths(),
                    spawned,
                    &mut exited,
                    &mut other_daemon_holds_lock,
                    deadline,
                    &timeout_error,
                )
                .await?;
            }
            let target_and_holder = if let Some(spawned) = child.as_ref() {
                if let Some((status, at)) = exited {
                    match read_live_lock_holder_until(connector.paths(), deadline, &timeout_error)
                        .await?
                    {
                        LiveLockHolder::Unlocked => {
                            if other_daemon_holds_lock {
                                return Err(ClientError::NotRunning(
                                    connector.paths().socket.clone(),
                                ));
                            }
                            if at.elapsed() >= EXIT_GRACE {
                                let log = read_tail_bounded(stderr_path(connector.paths())).await;
                                return Err(ClientError::Spawn(SpawnError::Exited { status, log }));
                            }
                            None
                        }
                        LiveLockHolder::Starting => {
                            other_daemon_holds_lock = true;
                            None
                        }
                        LiveLockHolder::Unbound => {
                            return Err(crate::paths::unbound_lock_identity_error());
                        }
                        LiveLockHolder::UnsupportedFormat => {
                            return Err(crate::paths::unsupported_lock_format_error());
                        }
                        LiveLockHolder::Bound(holder) => {
                            other_daemon_holds_lock = true;
                            Some((ConnectTarget::ExpectedHolder(holder.clone()), Some(holder)))
                        }
                    }
                } else {
                    Some((ConnectTarget::ExpectedPid(spawned.id()), None))
                }
            } else {
                Some((ConnectTarget::LiveDaemon, None))
            };
            if let Some((target, handoff_holder)) = target_and_holder {
                let connected = tokio::time::timeout_at(
                    deadline,
                    connect_before_with_target(connector, deadline, budget, &target),
                )
                .await;
                match connected {
                    Err(_) => return Err(timeout_error()),
                    Ok(Ok(client)) => {
                        if let Some(holder) = handoff_holder {
                            let fresh = read_final_handoff_lock_holder_until(
                                connector.paths(),
                                deadline,
                                &timeout_error,
                            )
                            .await?;
                            let alive = client
                                .server_process()
                                .is_some_and(fleet_core::win_ipc_acl::is_process_handle_alive);
                            if alive && fresh == LiveLockHolder::Bound(holder.clone()) {
                                if client.is_connected() {
                                    return Ok((client, ConnectSpawnStatus::HandedOffAfterSpawn));
                                } else if budget.spent() {
                                    return Err(disc(Some(&client)));
                                }
                            } else {
                                drop(client);
                                if !alive && fresh == LiveLockHolder::Bound(holder) {
                                    return Err(ClientError::NotRunning(
                                        connector.paths().socket.clone(),
                                    ));
                                }
                                return match fresh {
                                    LiveLockHolder::Unlocked => Err(ClientError::NotRunning(
                                        connector.paths().socket.clone(),
                                    )),
                                    LiveLockHolder::Unbound => {
                                        Err(crate::paths::unbound_lock_identity_error())
                                    }
                                    LiveLockHolder::UnsupportedFormat => {
                                        Err(crate::paths::unsupported_lock_format_error())
                                    }
                                    LiveLockHolder::Starting | LiveLockHolder::Bound(_) => {
                                        Err(ClientError::ServerIdentity(
                                            "daemon lock holder changed during startup handoff"
                                                .into(),
                                        ))
                                    }
                                };
                            }
                        } else if let Some(spawned) = child.as_mut() {
                            #[cfg(test)]
                            if let Ok(h) = WAIT_HOOK.try_with(std::sync::Arc::clone)
                                && h.pause.swap(false, std::sync::atomic::Ordering::AcqRel)
                            {
                                h.n[2].notify_one();
                                h.n[3].notified().await;
                            }
                            poll_child_exit(
                                connector.paths(),
                                spawned,
                                &mut exited,
                                &mut other_daemon_holds_lock,
                                deadline,
                                &timeout_error,
                            )
                            .await?;
                            let alive = client
                                .server_process()
                                .is_some_and(fleet_core::win_ipc_acl::is_process_handle_alive);
                            if exited.is_some() || !alive {
                                drop(client);
                                if exited.is_some() {
                                    continue;
                                }
                            } else if client.is_connected() {
                                return Ok((client, ConnectSpawnStatus::Spawned));
                            } else if budget.spent() {
                                return Err(disc(Some(&client)));
                            }
                        } else {
                            let alive = client
                                .server_process()
                                .is_some_and(fleet_core::win_ipc_acl::is_process_handle_alive);
                            if alive && client.is_connected() {
                                return Ok((client, ConnectSpawnStatus::Existing));
                            } else if budget.spent() {
                                return Err(disc(Some(&client)));
                            }
                            drop(client);
                        }
                    }
                    Ok(Err(error)) if should_retry_connect(&error, budget) => {
                        #[cfg(test)]
                        if error.is_outdated_discovery() {
                            let _ = WAIT_HOOK.try_with(|h| {
                                h.outdated_seen
                                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                                h.budget_retries_after_outdated
                                    .store(budget.retries, std::sync::atomic::Ordering::Release);
                                h.n[1].notify_one();
                            });
                        }
                    }
                    Ok(Err(error)) => return Err(error),
                }
            }
        }
        #[cfg(not(windows))]
        match tokio::time::timeout_at(deadline, connect_before(connector, deadline, budget)).await {
            Err(_) => return Err(timeout_error()),
            Ok(Ok(client)) => {
                let status = match child.as_ref() {
                    None => ConnectSpawnStatus::Existing,
                    Some(c) if exited.is_none() && c.id() == client.daemon().pid => {
                        ConnectSpawnStatus::Spawned
                    }
                    Some(_) => ConnectSpawnStatus::HandedOffAfterSpawn,
                };
                return Ok((client, status));
            }
            Ok(Err(error)) if should_retry_connect(&error, budget) => {}
            Ok(Err(error)) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(timeout_error());
        }
        // A shutdown, failed migration or crash can release the lock without
        // ever publishing a socket. We hold spawn.lock and may launch once;
        // retaining Some even after exit prevents any second launch.
        if child.is_none() {
            #[cfg(windows)]
            let locked = live_lock_is_held(
                &read_live_lock_holder_until(connector.paths(), deadline, &timeout_error).await?,
            )?;
            #[cfg(not(windows))]
            let locked = connector.paths().daemon_is_locked()?;
            if !locked {
                let bin = resolve_fleetd(spawn.fleetd_bin.as_deref())?;
                tracing::info!(bin = %bin.display(), home = %connector.paths().home.display(), "starting fleetd");
                let detach = crate::client::detach_spawned_daemon(connector.options());
                #[cfg(windows)]
                {
                    let stderr =
                        open_stderr_bounded(connector.paths(), deadline, &timeout_error).await?;
                    *child = Some(launch(
                        &bin,
                        connector.paths(),
                        &spawn.args,
                        detach,
                        stderr,
                    )?);
                }
                #[cfg(not(windows))]
                {
                    *child = Some(launch(&bin, connector.paths(), &spawn.args, detach)?);
                }
            }
            #[cfg(all(test, windows))]
            if locked {
                let _ = WAIT_HOOK.try_with(|h| h.n[2].notify_one());
            }
        }
        if let Some(spawned) = child.as_mut() {
            #[cfg(windows)]
            poll_child_exit(
                connector.paths(),
                spawned,
                &mut exited,
                &mut other_daemon_holds_lock,
                deadline,
                &timeout_error,
            )
            .await?;
            #[cfg(not(windows))]
            poll_child_exit(
                connector.paths(),
                spawned,
                &mut exited,
                &mut other_daemon_holds_lock,
            )?;
        }
        if other_daemon_holds_lock {
            #[cfg(windows)]
            let locked = live_lock_is_held(
                &read_live_lock_holder_until(connector.paths(), deadline, &timeout_error).await?,
            )?;
            #[cfg(not(windows))]
            let locked = connector.paths().daemon_is_locked()?;
            if !locked {
                // Our single launch is spent and the other daemon is gone. Release
                // spawn.lock via the caller so another attempt can recover.
                return Err(ClientError::NotRunning(connector.paths().socket.clone()));
            }
        }
        // Our daemon died, but another daemon may be coming up: allow a moment,
        // then report what ours said.
        if let Some((status, at)) = exited
            && !other_daemon_holds_lock
            && at.elapsed() >= EXIT_GRACE
        {
            #[cfg(windows)]
            let log = read_tail_bounded(stderr_path(connector.paths())).await;
            #[cfg(not(windows))]
            let log = read_tail(&stderr_path(connector.paths()));
            return Err(ClientError::Spawn(SpawnError::Exited { status, log }));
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

            struct BarrierGuard<'a>(&'a std::sync::Barrier);
            impl Drop for BarrierGuard<'_> {
                fn drop(&mut self) {
                    self.0.wait();
                }
            }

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
                    let mut held: Option<SpawnLock> = None;
                    let release = BarrierGuard(&b);
                    let res = match SpawnLock::try_acquire(&p) {
                        Ok(Some(lock)) => {
                            held = Some(lock);
                            Ok(true)
                        }
                        Ok(None) => Ok(false),
                        Err(err) => Err(format!("spawn lock error: {err}")),
                    };
                    drop(release);
                    drop(held);
                    res
                }));
            }
            let outcomes: Vec<Result<bool, String>> =
                workers.into_iter().map(|h| h.join().unwrap()).collect();
            for outcome in &outcomes {
                assert!(outcome.is_ok(), "worker failed: {outcome:?}");
            }
            let acquired = outcomes
                .into_iter()
                .filter(|outcome| matches!(outcome, Ok(true)))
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

    #[test]
    fn retry_connect_bounds_unauthorized_and_rejects_generic_aborted() {
        use fleet_protocol::GoodbyeReason::Unauthorized;

        let mut budget = AuthBudget::new(MAX_UNAUTHORIZED_RETRIES);
        let not_running = ClientError::NotRunning(PathBuf::from("pipe"));
        assert!(should_retry_connect(&not_running, &mut budget));
        assert_eq!(budget.retries, 0);

        let unauth = ClientError::Rejected(Unauthorized);
        assert!(!should_retry_connect(&unauth, &mut budget));
        assert_eq!(budget.retries, 0);
        budget.rejected = true;
        assert!(should_retry_connect(&unauth, &mut budget));
        assert_eq!(budget.retries, 1);
        assert!(!should_retry_connect(&unauth, &mut budget));

        let mut cred_budget = AuthBudget::new(MAX_UNAUTHORIZED_RETRIES);
        let session_only = ClientError::SessionCredentialOnlyRejected(Unauthorized);
        assert!(!should_retry_connect(&session_only, &mut cred_budget));
        assert_eq!(cred_budget.retries, 0);

        let id_err = ClientError::ServerIdentity("mismatch".into());
        assert!(!should_retry_connect(&id_err, &mut cred_budget));
        assert!(id_err.to_string().contains("mismatch"));

        #[cfg(windows)]
        {
            let plain_aborted = ClientError::io(
                "verify",
                io::Error::new(io::ErrorKind::ConnectionAborted, "plain abort"),
            );
            assert!(!plain_aborted.is_outdated_discovery());
            assert!(!plain_aborted.is_retryable_connect());
            assert!(!should_retry_connect(&plain_aborted, &mut cred_budget));
            assert!(!id_err.is_outdated_discovery());
            for code in [32, 233] {
                let err = ClientError::io("connect", io::Error::from_raw_os_error(code));
                assert!(err.is_retryable_connect() && is_windows_initial_connect_retry(&err));
                assert!(should_retry_connect(&err, &mut cred_budget));
            }
            let denied = ClientError::io("connect", io::Error::from_raw_os_error(5));
            assert!(!is_windows_initial_connect_retry(&denied));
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
    fn create_test_job(allow_breakaway: bool) -> std::os::windows::io::OwnedHandle {
        use std::ffi::c_void;
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};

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
        }
        const JOB_OBJECT_LIMIT_BREAKAWAY_OK: u32 = 0x0000_0800;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
        const EXTENDED_LIMIT_CLASS: u32 = 9;

        // SAFETY: Creating an unnamed local job object and setting extended limit flags.
        unsafe {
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
            job
        }
    }

    #[cfg(windows)]
    fn assign_to_test_job(job: &std::os::windows::io::OwnedHandle, proc_h: *mut std::ffi::c_void) {
        use std::os::windows::io::AsRawHandle as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn AssignProcessToJobObject(
                job: *mut std::ffi::c_void,
                proc_h: *mut std::ffi::c_void,
            ) -> i32;
        }
        // SAFETY: Both `job` and `proc_h` are valid handles.
        let ok = unsafe { AssignProcessToJobObject(job.as_raw_handle(), proc_h) };
        assert_ne!(
            ok,
            0,
            "AssignProcessToJobObject failed: {}",
            io::Error::last_os_error()
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "child subprocess invoked by windows_detached_launch_enforces_job_breakaway"]
    fn windows_detached_launch_child_marker() {
        let Some(ran) = std::env::var_os("FLEET_TEST_RAN") else {
            return;
        };
        let _ = std::fs::write(ran, b"ran");
        if let Some(stop) = std::env::var_os("FLEET_TEST_STOP") {
            let stop = PathBuf::from(stop);
            for _ in 0..750 {
                if stop.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "helper subprocess invoked by windows_detached_launch_enforces_job_breakaway"]
    fn windows_detached_launch_job_helper() {
        use std::io::Read as _;
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        let Some(role) = std::env::var_os("FLEET_TEST_JOB_ROLE") else {
            return;
        };
        let home = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_HOME").unwrap());
        let paths = Paths::new(home);
        let result_file = PathBuf::from(std::env::var_os("FLEET_TEST_RESULT_FILE").unwrap());
        let write_result = |body: &str| {
            let tmp = result_file.with_extension("tmp");
            std::fs::write(&tmp, body.as_bytes()).unwrap();
            std::fs::rename(&tmp, &result_file).unwrap();
        };

        if role == std::ffi::OsStr::new("cwd") {
            let op_deadline =
                std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
            let stderr =
                open_stderr_until(&paths, op_deadline).map_or_else(|_| Stdio::null(), Stdio::from);
            let err =
                launch(Path::new("fleet_cwd_probe.exe"), &paths, &[], true, stderr).unwrap_err();
            let SpawnError::Launch { source, .. } = err else {
                panic!("unexpected error variant: {err}");
            };
            assert_eq!(
                source.kind(),
                io::ErrorKind::NotFound,
                "unexpected error for bare name with CWD decoy: {source}"
            );
            write_result("CWD_IGNORED");
            return;
        }
        if role == std::ffi::OsStr::new("fleetd_parent") {
            let mut gate = [0u8; 1];
            io::stdin().read_exact(&mut gate).unwrap();
            let mut cmd = Command::new(std::env::var_os("FLEET_TEST_JOB_BIN").unwrap());
            cmd.arg("--exact")
                .arg("spawn::tests::windows_detached_launch_job_helper")
                .arg("--ignored");
            cmd.env("FLEET_TEST_JOB_ROLE", "launcher");
            cmd.env("FLEET_TEST_JOB_EXPECT", "fleetd_ancestor");
            cmd.env_remove(fleet_core::session_credential::SESSION_CREDENTIAL_ENV);
            cmd.env_remove(fleet_core::session_credential::SESSION_HOME_ENV);
            let out = cmd.output().unwrap();
            let so = String::from_utf8_lossy(&out.stdout);
            assert!(out.status.success(), "ancestor failed: {} {so}", out.status);
            return;
        }
        if role != std::ffi::OsStr::new("launcher") {
            return;
        }

        let bin = PathBuf::from(std::env::var_os("FLEET_TEST_JOB_BIN").unwrap());
        let expect = std::env::var("FLEET_TEST_JOB_EXPECT").unwrap();
        let child_argv: Vec<OsString> = [
            "--exact",
            "spawn::tests::windows_detached_launch_child_marker",
            "--ignored",
            "--nocapture",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();

        // Wait until the parent assigns this process to the test job object.
        if expect != "fleetd_ancestor" {
            let mut gate = [0u8; 1];
            io::stdin().read_exact(&mut gate).unwrap();
        }

        let _inner_job = if expect == "nested" {
            let inner = create_test_job(true);
            // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
            assign_to_test_job(&inner, unsafe { GetCurrentProcess().cast() });
            Some(inner)
        } else {
            None
        };

        let assert_path_free = |err: SpawnError, needle: &str| {
            let rendered = err.to_string();
            let bin_dir = bin.parent().unwrap().to_string_lossy();
            assert!(
                !rendered.contains(bin_dir.as_ref()),
                "error included binary path: {rendered}"
            );
            let SpawnError::Launch {
                bin: err_bin,
                source,
            } = err
            else {
                panic!("unexpected error variant: {err}");
            };
            assert_eq!(err_bin, Path::new(FLEETD_BIN_NAME));
            assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
            assert!(
                source.to_string().contains(needle),
                "unexpected error: {source}"
            );
        };

        let op_deadline = std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
        match expect.as_str() {
            "ok" | "ok_unclear" | "deny" | "nested" => {
                let mut cmd = Command::new(&bin);
                cmd.args(&child_argv)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(
                        open_stderr_until(&paths, op_deadline)
                            .map_or_else(|_| Stdio::null(), Stdio::from),
                    );
                let check_fb: fn() -> Result<(), io::Error> = if expect == "ok_unclear" {
                    || {
                        Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "cannot confirm this process is outside fleetd (unclear)",
                        ))
                    }
                } else {
                    check_job_fallback
                };
                let mut child = spawn_with_job_check(cmd, &bin, true, check_fb)
                    .unwrap_or_else(|e| panic!("detached launch in {expect} job failed: {e}"));
                write_result(&format!("OK:{}", child.id()));
                // Stay alive inside the job until the parent closes the job handle.
                let mut hold = [0u8; 1];
                let _ = io::stdin().read(&mut hold);
                let _ = child.wait();
            }
            "fleetd_ancestor" => {
                let stderr = open_stderr_until(&paths, op_deadline)
                    .map_or_else(|_| Stdio::null(), Stdio::from);
                let err = launch(&bin, &paths, &[], true, stderr).unwrap_err();
                assert!(
                    matches!(&err, SpawnError::Launch { source, .. } if source.to_string().contains("pid ")),
                    "missing pid: {err:?}"
                );
                assert_path_free(err, "older or other-session fleetd");
                write_result("ANCESTOR_DENY");
            }
            other => panic!("unknown expect mode: {other}"),
        }
    }

    #[cfg(windows)]
    fn wait_for_result_file(launcher: &mut Child, result_file: &Path) -> String {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(content) = std::fs::read_to_string(result_file) {
                return content.trim().to_owned();
            }
            if let Some(status) = launcher.try_wait().unwrap() {
                if let Ok(content) = std::fs::read_to_string(result_file) {
                    return content.trim().to_owned();
                }
                panic!("helper exited ({status}) before writing result file");
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for helper result file"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_detached_launch_enforces_job_breakaway() {
        use std::ffi::c_void;
        use std::io::Write as _;
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
        use windows_sys::Win32::System::Threading::{OpenProcess, WaitForSingleObject};

        #[link(name = "kernel32")]
        unsafe extern "system" {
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

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PROC_ACCESS: u32 = 0x0010_1001; // SYNCHRONIZE | QUERY_LIMITED | TERMINATE

        let dir = tempfile::tempdir().unwrap();
        let exe = std::env::current_exe().unwrap();

        // Bare executable names resolve via PATH and ignore a decoy in the working directory.
        let cwd_dir = dir.path().join("cwd");
        let empty_path = dir.path().join("empty_path");
        std::fs::create_dir_all(&cwd_dir).unwrap();
        std::fs::create_dir_all(&empty_path).unwrap();
        std::fs::write(cwd_dir.join("fleet_cwd_probe.exe"), b"").unwrap();
        let cwd_paths = Paths::new(dir.path().join("home-cwd"));
        fleet_core::win_ipc_acl::ensure_private_dir(&cwd_paths.home).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&cwd_paths.run_dir).unwrap();
        let cwd_result = dir.path().join("result-cwd.txt");
        let mut cwd_helper = Command::new(&exe)
            .args([
                "--exact",
                "spawn::tests::windows_detached_launch_job_helper",
                "--ignored",
                "--nocapture",
            ])
            .current_dir(&cwd_dir)
            .env("PATH", &empty_path)
            .env("FLEET_TEST_JOB_ROLE", "cwd")
            .env("FLEET_TEST_JOB_HOME", &cwd_paths.home)
            .env("FLEET_TEST_RESULT_FILE", &cwd_result)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .unwrap();
        assert_eq!(
            wait_for_result_file(&mut cwd_helper, &cwd_result),
            "CWD_IGNORED"
        );
        assert!(cwd_helper.wait().unwrap().success());

        let run_case = |mode: &str, outer_breakaway: bool| {
            let paths = Paths::new(dir.path().join(format!("home-{mode}")));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let ran = dir.path().join(format!("ran-{mode}.txt"));
            let stop = dir.path().join(format!("stop-{mode}.txt"));
            let result_file = dir.path().join(format!("result-{mode}.txt"));

            let (launcher_exe, role) = if mode == "fleetd_ancestor" {
                let fake = dir.path().join(FLEETD_BIN_NAME);
                std::fs::copy(&exe, &fake).unwrap();
                (fake, "fleetd_parent")
            } else {
                (exe.clone(), "launcher")
            };
            let mut launcher = Command::new(&launcher_exe)
                .args([
                    "--exact",
                    "spawn::tests::windows_detached_launch_job_helper",
                    "--ignored",
                    "--nocapture",
                ])
                .env("FLEET_TEST_JOB_ROLE", role)
                .env("FLEET_TEST_JOB_HOME", &paths.home)
                .env("FLEET_TEST_JOB_BIN", &exe)
                .env("FLEET_TEST_JOB_EXPECT", mode)
                .env("FLEET_TEST_RESULT_FILE", &result_file)
                .env("FLEET_TEST_RAN", &ran)
                .env("FLEET_TEST_STOP", &stop)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()
                .unwrap();

            let job = create_test_job(outer_breakaway);
            assign_to_test_job(&job, launcher.as_raw_handle());

            let mut stdin = launcher.stdin.take().unwrap();
            stdin.write_all(b"g").unwrap();
            stdin.flush().unwrap();

            let result_line = wait_for_result_file(&mut launcher, &result_file);

            match mode {
                "ok" | "ok_unclear" | "deny" | "nested" => {
                    let breaks = matches!(mode, "ok" | "ok_unclear");
                    let pid: u32 = result_line
                        .strip_prefix("OK:")
                        .unwrap_or_else(|| panic!("expected OK:<pid>, got {result_line}"))
                        .parse()
                        .unwrap();
                    // SAFETY: `pid` is the live child process returned by `spawn_with_job_check`.
                    let child_raw = unsafe { OpenProcess(PROC_ACCESS, 0, pid) };
                    assert!(!child_raw.is_null(), "OpenProcess({pid}) failed");
                    // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
                    let child_guard = TerminateOnDrop(
                        unsafe { OwnedHandle::from_raw_handle(child_raw) },
                        stop.clone(),
                    );
                    let mut in_job = -1i32;
                    // SAFETY: `child_guard.0` is valid; null job checks any job membership.
                    let ok = unsafe {
                        IsProcessInJob(
                            child_guard.0.as_raw_handle(),
                            std::ptr::null_mut(),
                            &raw mut in_job,
                        )
                    };
                    assert_ne!(ok, 0);
                    assert_eq!(in_job, i32::from(!breaks), "{mode} job membership");

                    // Closing the job ends `launcher`; detached child survives iff `breaks`.
                    drop(job);
                    let _ = launcher.wait().unwrap();
                    drop(stdin);
                    if breaks {
                        // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                        let wait = unsafe {
                            WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 100)
                        };
                        assert_eq!(wait, WAIT_TIMEOUT, "detached child exited when job closed");
                        std::fs::write(&stop, b"stop").unwrap();
                    }
                    // SAFETY: `child_guard.0` has `SYNCHRONIZE`.
                    let done =
                        unsafe { WaitForSingleObject(child_guard.0.as_raw_handle().cast(), 5_000) };
                    assert_eq!(done, WAIT_OBJECT_0, "{mode} child did not exit cleanly");
                    if breaks {
                        assert!(ran.exists(), "detached child did not execute");
                    }
                }
                "fleetd_ancestor" => {
                    assert_eq!(result_line, "ANCESTOR_DENY");
                    drop(stdin);
                    assert!(launcher.wait().unwrap().success());
                    drop(job);
                    assert!(!ran.exists(), "child ran under fleetd ancestor");
                }
                other => panic!("unexpected mode: {other}"),
            }
        };

        // Direct non-breakaway job and nested outer-job fall back; fleetd ancestor refuses.
        run_case("deny", false);
        run_case("nested", false);
        run_case("fleetd_ancestor", false);
        // Single-level breakaway survival runs when the test runner has no enclosing job.
        if !current_process_in_job() {
            run_case("ok", true);
            run_case("ok_unclear", true);
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_no_start_classifies_after_outdated_discovery() {
        use fleet_core::win_ipc_acl as acl;
        use std::sync::{Arc, atomic::Ordering};

        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path());
        crate::tests::write_private_test_file(
            &paths.discovery,
            br#"{"pid":1,"started_at":0,"version":"fake","protocol":{"min":1,"max":1},
                 "socket":"\\\\.\\pipe\\fleetd-0123456789abcdef"}"#,
        );
        let lock = acl::open_private_file(&paths.run_dir.join("fleetd.lock"), true).unwrap();
        assert!(acl::try_lock_range(&lock, acl::INSTANCE_MARKER_OFFSET, 1, true).unwrap());
        let connector = Connector::new(paths, crate::ConnectOptions::default());
        let mut opts = SpawnOptions::default().timeout(Duration::from_secs(1));
        opts.no_start = true;
        let hook = Arc::new(WaitHook::default());
        hook.pause.store(true, Ordering::Release);
        let start = Instant::now();
        let mut result =
            Box::pin(WAIT_HOOK.scope(hook.clone(), connect_or_spawn_inner(&connector, &opts, 0)));
        tokio::select! {
            early = &mut result => panic!("expected final lock probe, got {early:?}"),
            () = hook.n[2].notified() => {}
        }
        assert!(start.elapsed() >= opts.timeout);
        drop(lock);
        hook.n[3].notify_one();
        let error = result.await.unwrap_err().to_string();
        assert!(error.contains("starting it is disabled"), "{error}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_timeout_releases_lock_and_bounds_startup_deadline() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::options::ConnectOptions;
        use fleet_protocol::ClientKind;

        let no_detach_opts = |other: PathBuf| {
            let mut opts = ConnectOptions::new(ClientKind::Cli, "test");
            opts.session_homes = vec![other];
            opts
        };

        // Expired startup deadline returns immediately without a 250 ms sharing retry.
        let rt_zero = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt_zero.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let paths = Paths::new(dir.path().join("home"));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let _excl =
                fleet_core::win_ipc_acl::create_private_file_new(&paths.spawn_lock).unwrap();
            let connector = Connector::new(paths.clone(), no_detach_opts(dir.path().join("other")));
            let opts = SpawnOptions {
                timeout: Duration::ZERO,
                ..SpawnOptions::default()
            };
            let start = std::time::Instant::now();
            let res = connect_or_spawn(&connector, &opts).await;
            let elapsed = start.elapsed();
            assert!(
                matches!(res, Err(ClientError::Spawn(SpawnError::Timeout { .. }))),
                "expected Timeout, got {res:?}"
            );
            assert!(
                elapsed < Duration::from_millis(100),
                "expired deadline elapsed {elapsed:?}"
            );
        });

        // Pre-saturated blocking pool honors the startup deadline in try_acquire_lock_until.
        let rt_presat = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt_presat.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let paths = Paths::new(dir.path().join("home"));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let connector = Connector::new(paths.clone(), no_detach_opts(dir.path().join("other")));
            let opts = SpawnOptions {
                timeout: Duration::from_millis(60),
                ..SpawnOptions::default()
            };
            let (tx, rx) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = tx.send(());
                std::thread::sleep(Duration::from_millis(400));
            });
            rx.await.unwrap();
            let start = std::time::Instant::now();
            let res = connect_or_spawn(&connector, &opts).await;
            let elapsed = start.elapsed();
            assert!(
                matches!(res, Err(ClientError::Spawn(SpawnError::Timeout { .. }))),
                "expected Timeout, got {res:?} after {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_millis(250),
                "pre-saturated blocking pool delayed timeout: {elapsed:?}"
            );
            let _ = blocker.await;
        });

        // Timeout releases spawn.lock before the bounded tail read under a saturated blocking pool.
        let rt_sat = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt_sat.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let paths = Paths::new(dir.path().join("home"));
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
            fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
            let connector = Connector::new(paths.clone(), no_detach_opts(dir.path().join("other")));
            let opts = SpawnOptions {
                fleetd_bin: Some(std::env::current_exe().unwrap()),
                timeout: Duration::from_millis(120),
                ..SpawnOptions::default()
            };
            let paths_watch = paths.clone();
            let lock_free = Arc::new(AtomicBool::new(false));
            let lock_free_bg = Arc::clone(&lock_free);
            let watcher = tokio::spawn(async move {
                let stderr = stderr_path(&paths_watch);
                for _ in 0..40 {
                    if stderr.exists()
                        && SpawnLock::try_acquire(&paths_watch)
                            .ok()
                            .flatten()
                            .is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
                let _ = tokio::task::spawn_blocking(move || {
                    std::thread::sleep(Duration::from_millis(200));
                    if SpawnLock::try_acquire(&paths_watch)
                        .ok()
                        .flatten()
                        .is_some()
                    {
                        lock_free_bg.store(true, Ordering::SeqCst);
                    }
                    std::thread::sleep(Duration::from_millis(300));
                })
                .await;
            });
            let start = std::time::Instant::now();
            let res = connect_or_spawn(&connector, &opts).await;
            let elapsed = start.elapsed();
            assert!(
                matches!(res, Err(ClientError::Spawn(SpawnError::Timeout { .. }))),
                "expected Timeout, got {res:?} after {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_millis(350),
                "timeout waited on saturated blocking pool: {elapsed:?}"
            );
            let _ = watcher.await;
            assert!(
                lock_free.load(Ordering::SeqCst),
                "spawn.lock remained held during blocking pool saturation"
            );
        });
    }

    #[cfg(windows)]
    #[test]
    fn windows_detached_cleanup_waits_after_kill_error() {
        use std::os::windows::process::ExitStatusExt as _;
        let mut waited = false;
        let deny = |_: &mut bool| Err(io::Error::from(io::ErrorKind::PermissionDenied));
        let bad = |_: &mut bool| -> io::Result<ExitStatus> { unreachable!() };
        let (b, ok) = (Duration::from_millis(20), |w: &mut bool| {
            *w = true;
            Ok(Some(ExitStatus::from_raw(1)))
        });
        assert_eq!(terminate_and_wait(&mut waited, deny, bad, ok, b), "");
        assert!(waited, "wait must run after a kill error");
        let t0 = std::time::Instant::now();
        let msg = terminate_and_wait(&mut waited, deny, bad, |_| Ok(None), b);
        assert!(t0.elapsed() < Duration::from_millis(150));
        assert!(msg.contains("child exit unconfirmed"));
    }
}
