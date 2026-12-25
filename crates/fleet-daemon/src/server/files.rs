//! Run-directory plumbing: permissions, the single-instance lock, the auth
//! token, stale-socket detection and atomic file writes.
//!
//! Everything here is startup/shutdown-only, so it uses plain `std::fs` (a
//! handful of tiny syscalls) rather than bouncing through `spawn_blocking`.

#[cfg(any(unix, test))]
use std::fs;
use std::fs::File;
#[cfg(unix)]
use std::fs::OpenOptions;
use std::io::{self, Write as _};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rand::RngExt as _;
#[cfg(unix)]
use rustix::fs::{FlockOperation, flock};
#[cfg(unix)]
use tokio::net::UnixStream;

use super::ServerError;

/// Name of the single-instance lock file inside the run directory.
const LOCK_FILE: &str = "fleetd.lock";

/// How long a probe connect may take before the socket counts as live (a
/// wedged daemon that does not `accept` still owns the socket).
#[cfg(unix)]
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Creates `dir` (and parents) and forces mode 0700 on it.
#[cfg(unix)]
pub(super) fn ensure_run_dir(dir: &Path) -> Result<(), ServerError> {
    let io = |source| ServerError::io("prepare run dir", dir, source);
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(io)?;
    // `recursive` leaves an existing directory untouched, so tighten it.
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(io)
}

/// Creates `dir` (and parents) with a protected owner-only DACL on Windows.
#[cfg(all(windows, test))]
pub(super) fn ensure_run_dir(dir: &Path) -> Result<(), ServerError> {
    std::path::absolute(dir)
        .and_then(|abs| crate::win_fs::create_private_dir(&abs))
        .map(|_| ())
        .map_err(|source| ServerError::io("prepare run dir", dir, source))
}

/// Takes the exclusive, advisory single-instance lock for `dir`. The lock is
/// released when the returned file is dropped (or the process dies), so a
/// crashed daemon never leaves a stale lock behind.
#[cfg(unix)]
pub(super) async fn acquire_lock(dir: &Path, socket: &Path) -> Result<File, ServerError> {
    let path = dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| ServerError::io("open lock file", &path, e))?;
    // Clients briefly take this lock to observe whether an owner exists.
    // A probe must not reject the actual starter. Keep the retry bounded for
    // real competing daemons, and yield instead of blocking a runtime worker.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
    loop {
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(file),
            Err(rustix::io::Errno::WOULDBLOCK) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(ServerError::AlreadyRunning {
                        socket: socket.to_owned(),
                    });
                }
                tokio::time::sleep_until(
                    (tokio::time::Instant::now() + Duration::from_millis(10)).min(deadline),
                )
                .await;
            }
            Err(e) => return Err(ServerError::io("lock run dir", &path, io::Error::from(e))),
        }
    }
}

#[cfg(windows)]
pub(super) const LOCK_RETRY_BUDGET: Duration = Duration::from_millis(250);

#[cfg(windows)]
fn already_running_socket(dir_h: &File, _lock_path: &Path) -> PathBuf {
    super::win_pipe::read_pipe_name_in_dir(dir_h)
        .ok()
        .flatten()
        .unwrap_or_else(|| PathBuf::from("run/fleetd.lock"))
}

#[cfg(windows)]
async fn acquire_instance_lock_file_with<Open, Lock, Sleep, SleepFut>(
    dir_h: &File,
    dir: &Path,
    budget: Duration,
    mut now: impl FnMut() -> tokio::time::Instant,
    mut open_lock: Open,
    mut try_lock_owner: Lock,
    mut sleep_until: Sleep,
) -> Result<File, ServerError>
where
    Open: FnMut() -> io::Result<File>,
    Lock: FnMut(&File) -> io::Result<bool>,
    Sleep: FnMut(tokio::time::Instant) -> SleepFut,
    SleepFut: std::future::Future<Output = ()>,
{
    let path = dir.join(LOCK_FILE);
    let already_running = || ServerError::AlreadyRunning {
        socket: already_running_socket(dir_h, &path),
    };
    let open_deadline = now() + budget;
    let file = loop {
        match open_lock() {
            Ok(file) => break file,
            Err(e) if e.raw_os_error() == Some(32) => {
                let current = now();
                if current >= open_deadline {
                    return Err(already_running());
                }
                sleep_until((current + Duration::from_millis(10)).min(open_deadline)).await;
            }
            Err(e) => return Err(ServerError::io("open lock file", &path, e)),
        }
    };
    let owner_deadline = now() + budget;
    loop {
        match try_lock_owner(&file) {
            Ok(true) => return Ok(file),
            Ok(false) => {
                let current = now();
                if current >= owner_deadline {
                    return Err(already_running());
                }
                sleep_until((current + Duration::from_millis(10)).min(owner_deadline)).await;
            }
            Err(e) => return Err(ServerError::io("lock run dir", &path, e)),
        }
    }
}

/// Opens `run/fleetd.lock` with `FILE_SHARE_READ` only and takes the exclusive
/// instance-ownership byte-range lock (`INSTANCE_MARKER_OFFSET`), giving each
/// stage its own `budget`.
#[cfg(windows)]
pub(super) async fn acquire_instance_lock_file(
    dir_h: &File,
    dir: &Path,
    budget: Duration,
) -> Result<File, ServerError> {
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN, INSTANCE_MARKER_OFFSET, open_exclusive_lock_file_in_dir,
        try_lock_range,
    };
    acquire_instance_lock_file_with(
        dir_h,
        dir,
        budget,
        tokio::time::Instant::now,
        || open_exclusive_lock_file_in_dir(dir_h, LOCK_FILE.as_ref(), std::time::Instant::now()),
        |file| try_lock_range(file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true),
        tokio::time::sleep_until,
    )
    .await
}

/// Releases a byte-range lock on `run/fleetd.lock` when dropped unless disarmed.
#[cfg(windows)]
pub(super) struct RangeUnlockGuard<'a> {
    file: &'a File,
    offset: u64,
    len: u64,
    active: bool,
}

#[cfg(windows)]
impl RangeUnlockGuard<'_> {
    pub(super) fn disarm(mut self) {
        self.active = false;
    }
}

#[cfg(windows)]
impl Drop for RangeUnlockGuard<'_> {
    fn drop(&mut self) {
        if self.active
            && let Err(error) =
                fleet_core::win_ipc_acl::unlock_range(self.file, self.offset, self.len)
        {
            tracing::warn!(%error, "could not release lock range guard");
        }
    }
}

#[cfg(windows)]
fn wait_lock_backoff(wait: Duration) {
    if wait.is_zero() {
        std::thread::yield_now();
    } else {
        std::thread::sleep(wait);
    }
}

#[cfg(windows)]
fn lock_range_exclusive_with(
    _path: &Path,
    deadline: std::time::Instant,
    mut now: impl FnMut() -> std::time::Instant,
    mut try_lock: impl FnMut() -> io::Result<bool>,
    mut wait: impl FnMut(Duration),
) -> Result<(), ServerError> {
    let label = Path::new("run/fleetd.lock");
    let busy = || {
        ServerError::io(
            "lock record busy",
            label,
            io::Error::new(io::ErrorKind::WouldBlock, "lock record busy"),
        )
    };
    let mut delay_ms = 0u64;
    loop {
        match try_lock() {
            Ok(true) => return Ok(()),
            Ok(false) => {
                let Some(rem) = deadline.checked_duration_since(now()) else {
                    return Err(busy());
                };
                if rem.is_zero() {
                    return Err(busy());
                }
                if delay_ms == 0 {
                    wait(Duration::ZERO);
                    delay_ms = 1;
                } else {
                    wait(Duration::from_millis(delay_ms).min(rem));
                    delay_ms = (delay_ms * 2).min(10);
                }
            }
            Err(e) => return Err(ServerError::io("lock run dir", label, e)),
        }
    }
}

/// Acquires an exclusive byte-range lock on `run/fleetd.lock`, retrying lock
/// violations within its own `budget`.
#[cfg(windows)]
pub(super) fn lock_range_exclusive_blocking(
    dir: &Path,
    file: &File,
    offset: u64,
    len: u64,
    budget: Duration,
) -> Result<(), ServerError> {
    use fleet_core::win_ipc_acl::try_lock_range;
    let path = dir.join(LOCK_FILE);
    let deadline = std::time::Instant::now() + budget;
    lock_range_exclusive_with(
        &path,
        deadline,
        std::time::Instant::now,
        || try_lock_range(file, offset, len, true),
        wait_lock_backoff,
    )
}

/// Acquires the exclusive `[0, 4096)` payload write lock on `run/fleetd.lock`
/// within its own `budget`.
#[cfg(windows)]
pub(super) fn lock_holder_write_guard<'a>(
    dir: &Path,
    file: &'a File,
    budget: Duration,
) -> Result<RangeUnlockGuard<'a>, ServerError> {
    use fleet_core::win_ipc_acl::{LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET};
    lock_range_exclusive_blocking(dir, file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, budget)?;
    Ok(RangeUnlockGuard {
        file,
        offset: LOCK_HOLDER_OFFSET,
        len: LOCK_HOLDER_LEN,
        active: true,
    })
}

/// Acquires the exclusive byte-range holder-readiness marker lock on `run/fleetd.lock`,
/// retrying lock violations within its own `budget`.
#[cfg(windows)]
pub(super) fn lock_marker_exclusive_blocking(
    dir: &Path,
    file: &File,
    budget: Duration,
) -> Result<(), ServerError> {
    use fleet_core::win_ipc_acl::{LOCK_MARKER_LEN, LOCK_MARKER_OFFSET};
    lock_range_exclusive_blocking(dir, file, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, budget)
}

#[cfg(windows)]
fn lock_and_publish_holder_with_clock<W, N, Wait>(
    dir: &Path,
    file: &File,
    budget: Duration,
    mut now: N,
    mut wait: Wait,
    write_payload: W,
) -> Result<(), ServerError>
where
    W: FnOnce() -> Result<(), ServerError>,
    N: FnMut() -> std::time::Instant,
    Wait: FnMut(Duration),
{
    use fleet_core::win_ipc_acl::{
        LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET, LOCK_MARKER_LEN, LOCK_MARKER_OFFSET, try_lock_range,
    };
    let path = dir.join(LOCK_FILE);
    let payload_deadline = now() + budget;
    lock_range_exclusive_with(
        &path,
        payload_deadline,
        &mut now,
        || try_lock_range(file, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true),
        &mut wait,
    )?;
    let _write_guard = RangeUnlockGuard {
        file,
        offset: LOCK_HOLDER_OFFSET,
        len: LOCK_HOLDER_LEN,
        active: true,
    };
    write_payload()?;
    let marker_deadline = now() + budget;
    if let Err(err) = lock_range_exclusive_with(
        &path,
        marker_deadline,
        &mut now,
        || try_lock_range(file, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, true),
        &mut wait,
    ) {
        let _ = file.set_len(0);
        let _ = io::Write::flush(&mut &*file);
        let _ = file.sync_data();
        return Err(err);
    }
    Ok(())
}

/// Acquires `[0, 4096)` exclusively, runs `write_payload`, and acquires
/// readiness byte `4096` exclusively, giving each lock stage its own `budget`.
#[cfg(windows)]
pub(super) fn lock_and_publish_holder<W>(
    dir: &Path,
    file: &File,
    budget: Duration,
    write_payload: W,
) -> Result<(), ServerError>
where
    W: FnOnce() -> Result<(), ServerError>,
{
    lock_and_publish_holder_with_clock(
        dir,
        file,
        budget,
        std::time::Instant::now,
        wait_lock_backoff,
        write_payload,
    )
}

/// Whether something is accepting connections on the Unix socket at `path`.
#[cfg(unix)]
pub(super) async fn socket_is_live(path: &Path) -> bool {
    match tokio::time::timeout(PROBE_TIMEOUT, UnixStream::connect(path)).await {
        Ok(Ok(_stream)) => true,
        Ok(Err(_)) => false,
        // Connect did not complete: someone owns it and is not serving.
        Err(_elapsed) => true,
    }
}

/// Removes a leftover socket file (refuses to delete anything that is not a
/// socket).
#[cfg(unix)]
pub(super) fn remove_socket_file(path: &Path) -> Result<(), ServerError> {
    use std::os::unix::fs::FileTypeExt as _;
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_socket() => {
            fs::remove_file(path).map_err(|e| ServerError::io("remove stale socket", path, e))
        }
        Ok(_) => Err(ServerError::io(
            "remove stale socket",
            path,
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "path exists and is not a socket",
            ),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(ServerError::io("stat socket", path, e)),
    }
}

/// Writes `bytes` to `path` atomically (temp file in the same directory,
/// created with `mode`, then renamed over the target).
#[cfg(unix)]
pub(super) fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ServerError> {
    let io = |source| ServerError::io("write file", path, source);
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".{}.tmp", std::process::id()));
    let tmp = PathBuf::from(tmp);
    // A leftover from a crashed run with the same pid.
    let _ = fs::remove_file(&tmp);
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result.map_err(io)
}

#[cfg(windows)]
pub(super) fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ServerError> {
    use std::os::windows::ffi::OsStrExt as _;
    use std::path::{Component, Prefix};
    let err = |source| ServerError::io("write file", path, source);
    let inv = |msg| err(io::Error::new(io::ErrorKind::InvalidInput, msg));
    if (mode & 0o077) != 0 {
        return Err(err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "non-private file mode refused",
        )));
    }
    let raw = path.as_os_str().as_encoded_bytes();
    let has_parent = path.parent().is_some_and(|p| {
        !p.as_os_str().is_empty() && p.components().any(|c| !matches!(c, Component::Prefix(_)))
    });
    let (mut has_prefix, mut has_root, mut bad_component) = (false, false, false);
    for c in path.components() {
        match c {
            Component::Prefix(p) => {
                has_prefix = true;
                if p.kind().is_verbatim() || matches!(p.kind(), Prefix::DeviceNS(_)) {
                    bad_component = true;
                }
            }
            Component::RootDir => has_root = true,
            Component::ParentDir => bad_component = true,
            _ => {}
        }
    }
    let is_sep = |u: u16| u == u16::from(b'\\') || u == u16::from(b'/');
    let mut head = path.as_os_str().encode_wide();
    let ns_prefix = matches!(
        (head.next(), head.next(), head.next(), head.next()),
        (Some(a), Some(b), Some(c), Some(d))
            if is_sep(a)
                && is_sep(b)
                && (c == u16::from(b'?') || c == u16::from(b'.'))
                && is_sep(d)
    );
    let bad_prefix = ns_prefix || bad_component || (has_prefix && !has_root);
    // Reject trailing separators, dots, or spaces BEFORE `std::path::absolute` (Win32
    // `GetFullPathNameW` silently strips trailing `.` and `' '` from non-verbatim paths).
    let bad_tail = raw.ends_with(b"\\")
        || raw.ends_with(b"/")
        || raw.ends_with(b".")
        || raw.ends_with(b" ")
        || matches!(path.components().next_back(), Some(Component::CurDir));
    if !has_parent || bad_prefix || bad_tail {
        return Err(inv("invalid file path"));
    }
    let bad_leaf = |leaf: &std::ffi::OsStr| {
        let b = leaf.as_encoded_bytes();
        b.is_empty()
            || b.ends_with(b".")
            || b.ends_with(b" ")
            || b.iter().any(|&c| matches!(c, 0 | b'/' | b'\\' | b':'))
            || fleet_core::win_fs::is_reserved_device_name(&leaf.to_string_lossy())
            || crate::win_fs::is_reserved_prefix(leaf)
    };
    if path.file_name().is_none_or(bad_leaf) {
        return Err(inv("invalid leaf file name"));
    }
    let abs = std::path::absolute(path).map_err(err)?;
    let (Some(parent), Some(leaf)) = (abs.parent(), abs.file_name()) else {
        return Err(inv("path has no parent or leaf"));
    };
    if bad_leaf(leaf) {
        return Err(inv("invalid leaf file name"));
    }
    let parent_dir = crate::win_fs::open_existing_private_dir(parent).map_err(err)?;
    write_atomic_in_dir(&parent_dir, path, leaf, bytes).map(|_| ())
}

#[cfg(windows)]
pub(super) fn write_atomic_in_dir(
    d: &File,
    p: &Path,
    l: &std::ffi::OsStr,
    b: &[u8],
) -> Result<fleet_core::win_fs::StableFileId, ServerError> {
    write_atomic_in_dir_mode(d, p, l, b, crate::win_fs::ReplaceMode::Any)
}

#[cfg(windows)]
pub(super) fn write_atomic_in_dir_mode(
    dir: &File,
    path: &Path,
    leaf: &std::ffi::OsStr,
    bytes: &[u8],
    mode: crate::win_fs::ReplaceMode,
) -> Result<fleet_core::win_fs::StableFileId, ServerError> {
    let err = |e| ServerError::io("write file", path, e);
    crate::win_fs::reject_existing_reserved_alias(dir, leaf).map_err(err)?;
    let mut staged = crate::win_fs::StagedPrivateFile::create_temp_in(dir).map_err(err)?;
    staged.write_all(bytes).map_err(err)?;
    staged.sync_all().map_err(err)?;
    let id = staged.stable_id().map_err(err)?;
    staged.publish_into_mode(dir, leaf, mode).map_err(err)?;
    Ok(id)
}

/// A fresh 256-bit token as 64 lowercase hex characters.
pub(super) fn new_token() -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

/// Owns the daemon's on-disk presence: removes the socket (Unix) and discovery
/// files when dropped (also when the `run` future is cancelled or panics) and
/// holds the single-instance lock until then.
#[derive(Debug)]
pub(super) struct FilesGuard {
    pub(super) socket: PathBuf,
    pub(super) discovery: PathBuf,
    pub(super) mcp_token: PathBuf,
    #[cfg(windows)]
    pub(super) discovery_id: Option<fleet_core::win_fs::StableFileId>,
    pub(super) lock: super::InstanceLock,
}

impl Drop for FilesGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        for path in [&self.socket, &self.discovery, &self.mcp_token] {
            if let Err(e) = fs::remove_file(path)
                && e.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(path = %path.display(), error = %e, "failed to remove runtime file");
            }
        }
        #[cfg(windows)]
        {
            let run_dir = self.lock.run_dir();
            if let Some(id) = self.discovery_id
                && let Err(e) =
                    crate::win_fs::delete_private_child_in_dir(run_dir, "daemon.json", id)
            {
                tracing::warn!(path = %self.discovery.display(), error = %e, "failed to remove runtime file");
            }
            if let Some(&id) = self.lock.mcp_token_id.get()
                && let Err(e) = crate::win_fs::delete_private_child_in_dir(run_dir, "mcp.token", id)
            {
                tracing::warn!(path = %self.mcp_token.display(), error = %e, "failed to remove runtime file");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Paths;
    use crate::server::InstanceLock;

    #[tokio::test]
    async fn instance_lock_and_write_atomic_contract() {
        let dir = crate::test_tempdir::tempdir().expect("tempdir");
        let paths = Paths::new(dir.path());
        let mut first = InstanceLock::acquire(&paths).await.expect("first lock");
        let children = fleet_proc::OrphanRegistry::in_run_dir(&paths.run_dir).expect("list");
        first.children = Some(children.clone());
        let marker = paths.run_dir.join("starting.json");
        assert!(marker.is_file());
        let second = InstanceLock::acquire(&paths).await.expect_err("second");
        assert!(matches!(second, ServerError::AlreadyRunning { .. }));
        drop(first);
        assert!(!marker.exists());
        // The child list belongs to the next daemon now.
        children.flush().await;
        assert!(!children.path().exists());
        drop(InstanceLock::acquire(&paths).await.expect("reacquire"));
        let path = &paths.discovery;
        for b in [&b"first"[..], &b"second"[..]] {
            write_atomic(path, b, 0o600).expect("write");
            assert_eq!(fs::read(path).expect("read"), b);
        }
        #[cfg(windows)]
        {
            crate::win_fs::verify_private_handle(&File::open(path).unwrap(), false, true).unwrap();
            assert!(write_atomic(path, b"bad", 0o644).is_err());
            assert!(write_atomic(&dir.path().join("daemon.json"), b"bad", 0o600).is_err());
            // Reject invalid paths/leaf names BEFORE opening parent or staging any temp file.
            let missing = paths.run_dir.join("absent-parent");
            let bad_cases = [
                paths.run_dir.join("sub\\..\\daemon.json"),
                paths.run_dir.join("."),
                PathBuf::from(format!("{}\\", path.display())),
                missing.join("trailing-dot."),
                missing.join("trailing-space "),
                missing.join("CON"),
                missing.join("ads:stream"),
                missing.join(".fleet-stage-reserved"),
                PathBuf::from(format!(r"\\?\{}", path.display())),
                PathBuf::from(format!(r"\\.\{}", path.display())),
                PathBuf::from(r"\\?\C:\foo"),
                PathBuf::from("//?/C:/foo"),
                PathBuf::from(r"\\.\C:\foo"),
                PathBuf::from("//./C:/foo"),
                PathBuf::from(r"/\?/C:/foo"),
                PathBuf::from(r"\/.\C:\foo"),
                PathBuf::from("bare-file.tmp"),
                PathBuf::from("C:bare-file.tmp"),
                PathBuf::from(r"C:sub\file.tmp"),
            ];
            for bad in &bad_cases {
                let err = write_atomic(bad, b"bad", 0o600).unwrap_err();
                assert!(
                    matches!(err, ServerError::Io { ref source, .. } if source.kind() == io::ErrorKind::InvalidInput),
                    "{}: {err}",
                    bad.display()
                );
            }
            assert!(!Path::new("bare-file.tmp").exists());
            assert!(!Path::new("C:bare-file.tmp").exists());
            // No `.fleet-stage-*` files were created in `run_dir`.
            let run_h = crate::win_fs::open_existing_private_dir(&paths.run_dir).unwrap();
            let leftovers: Vec<_> = crate::win_fs::enumerate_dir_children(&run_h)
                .unwrap()
                .into_iter()
                .filter(|(n, _)| crate::win_fs::is_reserved_prefix(n))
                .collect();
            assert!(leftovers.is_empty(), "{leftovers:?}");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn startup_sweeps_staging_leftovers_only_after_lock() {
        let dir = crate::test_tempdir::tempdir().expect("tempdir");
        let paths = Paths::new(dir.path());
        let first = InstanceLock::acquire(&paths).await.expect("first lock");

        // While the first daemon holds the lock, a competing acquire must fail and leave staged files alone.
        let stage_f = paths.run_dir.join(".fleet-stage-live");
        let move_d = paths.run_dir.join(".fleet-move-live");
        let keep_f = paths.run_dir.join("keep.txt");
        fs::write(&stage_f, b"in-flight").unwrap();
        fs::create_dir(&move_d).unwrap();
        fs::write(move_d.join("child"), b"x").unwrap();
        fs::write(&keep_f, b"keep").unwrap();

        let second = InstanceLock::acquire(&paths).await.expect_err("second");
        assert!(matches!(second, ServerError::AlreadyRunning { .. }));
        assert!(stage_f.exists() && move_d.exists() && keep_f.exists());

        // After the first daemon releases the lock, the next startup acquires and sweeps leftovers.
        drop(first);
        let third = InstanceLock::acquire(&paths).await.expect("third lock");
        assert!(!stage_f.exists());
        assert!(!move_d.exists());
        assert_eq!(fs::read(&keep_f).unwrap(), b"keep");
        drop(third);

        // Cancelling `InstanceLock::acquire` during the blocking sweep must keep the lock held
        // until the blocking sweep finishes.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let p_cancel = paths.clone();
        let handle = tokio::spawn(async move {
            InstanceLock::acquire_with_sweep_hook(&p_cancel, move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("sweep entered timeout")
            .expect("sweep entered");
        handle.abort();
        let _ = handle.await;
        let blocked = InstanceLock::acquire(&paths)
            .await
            .expect_err("lock stays held while blocking sweep runs");
        assert!(matches!(blocked, ServerError::AlreadyRunning { .. }));
        let marker = paths.run_dir.join("starting.json");
        write_atomic(&marker, b"{\"state\":\"starting\"}", 0o600).unwrap();
        assert!(marker.exists());
        let _ = release_tx.send(());
        let lp = paths.run_dir.join(LOCK_FILE);
        tokio::task::spawn_blocking(move || {
            let f = fleet_core::win_ipc_acl::open_private_file(&lp, false).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                match f.try_lock() {
                    Ok(()) => break,
                    Err(std::fs::TryLockError::WouldBlock) => {
                        assert!(std::time::Instant::now() < deadline, "lock wait timed out");
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(std::fs::TryLockError::Error(e)) => panic!("lock error: {e}"),
                }
            }
            assert!(!marker.exists());
        })
        .await
        .unwrap();
        drop(InstanceLock::acquire(&paths).await.unwrap());

        // Mismatched `home` and `run_dir` must fail closed before locking or sweeping.
        let other = crate::test_tempdir::tempdir().expect("other tempdir");
        let mut mismatched = Paths::new(dir.path());
        mismatched.run_dir = other.path().join("run");
        let mismatch_err = InstanceLock::acquire(&mismatched)
            .await
            .expect_err("mismatched run_dir must be refused");
        assert!(
            matches!(mismatch_err, ServerError::Io { ref source, .. } if source.kind() == io::ErrorKind::PermissionDenied),
            "{mismatch_err}"
        );
    }

    #[cfg(windows)]
    #[test]
    fn write_atomic_refuses_ancestor_junction_and_short_alias_reserved_entry() {
        use std::ffi::OsStr;
        use std::os::windows::ffi::OsStringExt as _;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetShortPathNameW(long: *const u16, short: *mut u16, len: u32) -> u32;
        }

        let base = crate::test_tempdir::tempdir().unwrap();
        let target = base.path().join("target");
        let target_sub = target.join("sub");
        let _ = crate::win_fs::create_private_dir(&target).unwrap();
        let _ = crate::win_fs::create_private_dir(&target_sub).unwrap();

        let junc = base.path().join("junc");
        crate::win_fs::create_test_junction(&junc, &target);

        // `write_atomic` refuses direct and nested paths under an NTFS ancestor junction.
        for bad in [
            junc.join("daemon.json"),
            junc.join("sub").join("daemon.json"),
        ] {
            let err = write_atomic(&bad, b"payload", 0o600).unwrap_err();
            assert!(
                matches!(err, ServerError::Io { ref source, .. } if source.kind() == io::ErrorKind::PermissionDenied),
                "{}: {err}",
                bad.display()
            );
        }
        assert!(!target.join("daemon.json").exists());
        assert!(!target_sub.join("daemon.json").exists());
        fs::remove_dir(&junc).unwrap();

        // Reserved staging entry long-name check and 8.3 short alias refusal.
        let stage_path = target.join(".fleet-stage-short-alias-test");
        fs::write(&stage_path, b"in-flight-data").unwrap();
        let target_h = crate::win_fs::open_existing_private_dir(&target).unwrap();
        assert_eq!(
            crate::win_fs::reject_existing_reserved_alias(
                &target_h,
                OsStr::new(".fleet-stage-short-alias-test"),
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::InvalidInput
        );
        // If this volume generates NTFS 8.3 short names, verify the actual short alias is refused
        // by both `write_atomic` and `StagedPrivateFile::publish_into`.
        let long_w = fleet_core::win_ipc_acl::encode_wide_nul(stage_path.as_os_str()).unwrap();
        let mut short_buf = vec![0u16; 512];
        // SAFETY: `long_w` is NUL-terminated UTF-16 and `short_buf` is writable.
        let n = unsafe {
            GetShortPathNameW(
                long_w.as_ptr(),
                short_buf.as_mut_ptr(),
                u32::try_from(short_buf.len()).unwrap(),
            )
        };
        if n > 0 && (n as usize) < short_buf.len() {
            let short_path = PathBuf::from(std::ffi::OsString::from_wide(&short_buf[..n as usize]));
            if let Some(short_leaf) = short_path.file_name()
                && short_leaf != OsStr::new(".fleet-stage-short-alias-test")
            {
                let err = write_atomic(&target.join(short_leaf), b"overwrite", 0o600).unwrap_err();
                assert!(
                    matches!(err, ServerError::Io { ref source, .. } if source.kind() == io::ErrorKind::InvalidInput),
                    "{}: {err}",
                    short_leaf.to_string_lossy()
                );
                let mut stg = crate::win_fs::StagedPrivateFile::create_temp_in(&target_h).unwrap();
                stg.write_all(b"overwrite").unwrap();
                assert_eq!(
                    stg.publish_into(&target_h, short_leaf, true)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(fs::read(&stage_path).unwrap(), b"in-flight-data");
            }
        }
        fs::remove_file(&stage_path).unwrap();

        let (ld, ll) = (
            target.join("long-ancestor-alias-dir"),
            "long-regular-file-name.txt",
        );
        let _ = crate::win_fs::create_private_dir(&ld).unwrap();
        let lf = ld.join(ll);
        write_atomic(&lf, b"keep-long", 0o600).unwrap();
        let w = fleet_core::win_ipc_acl::encode_wide_nul(lf.as_os_str()).unwrap();
        // SAFETY: `w` is NUL-terminated UTF-16 and `short_buf` is writable.
        let n2 = unsafe { GetShortPathNameW(w.as_ptr(), short_buf.as_mut_ptr(), 512) } as usize;
        let inv = |e: ServerError| matches!(e, ServerError::Io { ref source, .. } if source.kind() == io::ErrorKind::InvalidInput);
        if n2 > 0 && n2 < short_buf.len() {
            let sp = PathBuf::from(std::ffi::OsString::from_wide(&short_buf[..n2]));
            if let Some(sd) = sp.parent().filter(|p| p.file_name() != ld.file_name()) {
                let wk = fleet_core::win_fs::open_dir_walk_no_follow(sd).unwrap_err();
                assert_eq!(wk.kind(), io::ErrorKind::InvalidInput);
                assert!(inv(
                    write_atomic(&sd.join("a.txt"), b"x", 0o600).unwrap_err()
                ));
            }
            if let Some(sf) = sp.file_name().filter(|f| *f != OsStr::new(ll)) {
                assert!(inv(write_atomic(&ld.join(sf), b"bad", 0o600).unwrap_err()));
                assert_eq!(fs::read(&lf).unwrap(), b"keep-long");
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn write_atomic_allows_literal_tilde_and_rejects_leaf_alias() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let dir = base.path().join("run");
        let _ = crate::win_fs::create_private_dir(&dir).unwrap();
        let literal = dir.join("notes~1.txt");
        write_atomic(&literal, b"ok", 0o600).unwrap();
        assert_eq!(fs::read(&literal).unwrap(), b"ok");
        assert_eq!(
            crate::win_fs::check_existing_leaf("NOTES~1.TXT".as_ref(), "notes-long.txt".as_ref())
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn files_guard_skips_swapped_discovery_file() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = Paths::new(base.path());
        let (d, l) = (&paths.discovery, "daemon.json".as_ref());
        let st = paths.run_dir.join("starting.json");
        let lock0 = InstanceLock::acquire(&paths).await.unwrap();
        assert!(st.exists());
        lock0.startup_complete();
        let id0 = write_atomic_in_dir(lock0.run_dir(), d, l, b"orig").unwrap();
        lock0.write_mcp_token(&paths.mcp_token, b"m1").unwrap();
        drop(FilesGuard {
            socket: lock0.pipe_path().to_path_buf(),
            discovery: d.clone(),
            mcp_token: paths.mcp_token.clone(),
            discovery_id: Some(id0),
            lock: lock0,
        });
        assert!(!st.exists() && !d.exists() && !paths.mcp_token.exists());
        let lock = InstanceLock::acquire(&paths).await.unwrap();
        fs::remove_file(&st).unwrap();
        write_atomic(&st, b"sw-start", 0o600).unwrap();
        lock.startup_complete();
        let id = write_atomic_in_dir(lock.run_dir(), d, l, b"orig").unwrap();
        lock.write_mcp_token(&paths.mcp_token, b"m1").unwrap();
        let guard = FilesGuard {
            socket: lock.pipe_path().to_path_buf(),
            discovery: d.clone(),
            mcp_token: paths.mcp_token.clone(),
            discovery_id: Some(id),
            lock,
        };
        fs::remove_file(d).unwrap();
        write_atomic(d, b"swapped", 0o600).unwrap();
        fs::remove_file(&paths.mcp_token).unwrap();
        write_atomic(&paths.mcp_token, b"m2", 0o600).unwrap();
        drop(guard);
        assert!(st.exists());
        assert!(d.exists());
        assert!(paths.mcp_token.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn concurrent_client_shared_probes_do_not_cause_false_already_running() {
        use fleet_core::win_ipc_acl::{
            FULL_LOCK_PROBE_LEN, FULL_LOCK_PROBE_OFFSET, INSTANCE_MARKER_LEN,
            INSTANCE_MARKER_OFFSET, LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET, LOCK_MARKER_LEN,
            LOCK_MARKER_OFFSET, LockHolder, SHARING_RETRY_BUDGET,
            is_private_file_write_exclusive_checked, open_private_read_until,
            read_lock_holder_bytes, try_lock_range, unlock_range,
        };
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        struct ProberGuard {
            stop: Arc<AtomicBool>,
            handle: Option<std::thread::JoinHandle<()>>,
        }
        impl Drop for ProberGuard {
            fn drop(&mut self) {
                self.stop.store(true, Ordering::Release);
                if let Some(handle) = self.handle.take() {
                    let _ = handle.join();
                }
            }
        }

        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = Paths::new(base.path());
        drop(InstanceLock::acquire(&paths).await.unwrap());

        let lp = paths.run_dir.join(LOCK_FILE);

        // Exhausted record-lock contention after byte 4097 ownership returns a retryable busy error,
        // never ServerError::AlreadyRunning.
        let run_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let owner_f = acquire_instance_lock_file(&run_h, &paths.run_dir, LOCK_RETRY_BUDGET)
            .await
            .unwrap();
        let rd_hold =
            open_private_read_until(&lp, std::time::Instant::now() + SHARING_RETRY_BUDGET).unwrap();
        assert!(try_lock_range(&rd_hold, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap());
        let busy_err = lock_holder_write_guard(&paths.run_dir, &owner_f, Duration::ZERO)
            .err()
            .expect("exhausted record lock must fail");
        assert!(matches!(
            busy_err,
            ServerError::Io {
                context: "lock record busy",
                ref source,
                ..
            } if source.kind() == io::ErrorKind::WouldBlock
        ));
        assert!(
            !busy_err
                .to_string()
                .to_ascii_lowercase()
                .contains("already running")
        );
        unlock_range(&rd_hold, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        let uncontended_guard = lock_holder_write_guard(&paths.run_dir, &owner_f, Duration::ZERO)
            .expect("zero retry budget must still attempt and acquire an uncontended record lock");
        drop(uncontended_guard);
        drop((rd_hold, owner_f, run_h));

        // Synchronized contention: prober holds the shared record lock and also runs the
        // write-exclusive probe; cleanup is guaranteed via ProberGuard even on panic.
        let stop = Arc::new(AtomicBool::new(false));
        let locked_probes = Arc::new(AtomicUsize::new(0));
        let rw_probes = Arc::new(AtomicUsize::new(0));
        let (st, cnt, rw_cnt, p_lp) = (
            Arc::clone(&stop),
            Arc::clone(&locked_probes),
            Arc::clone(&rw_probes),
            lp.clone(),
        );
        let handle = std::thread::spawn(move || {
            let worker_deadline = std::time::Instant::now() + Duration::from_secs(30);
            while !st.load(Ordering::Acquire) && std::time::Instant::now() < worker_deadline {
                let dl = worker_deadline.min(std::time::Instant::now() + SHARING_RETRY_BUDGET);
                if let Ok(f) = open_private_read_until(&p_lp, dl)
                    && let Ok(true) = try_lock_range(&f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false)
                {
                    cnt.fetch_add(1, Ordering::Release);
                    let ready = try_lock_range(&f, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false)
                        .is_ok_and(|free| {
                            if free {
                                let _ = unlock_range(&f, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN);
                            }
                            !free
                        });
                    if ready {
                        let _ = read_lock_holder_bytes(&f);
                    }
                    let _ = unlock_range(&f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN);
                    drop(f);
                    if st.load(Ordering::Acquire) || std::time::Instant::now() >= worker_deadline {
                        break;
                    }
                    if !ready && is_private_file_write_exclusive_checked(&p_lp, None).is_ok() {
                        rw_cnt.fetch_add(1, Ordering::Release);
                    }
                }
            }
        });
        let guard = ProberGuard {
            stop: Arc::clone(&stop),
            handle: Some(handle),
        };
        let ready_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while locked_probes.load(Ordering::Acquire) == 0 || rw_probes.load(Ordering::Acquire) == 0 {
            if std::time::Instant::now() >= ready_deadline {
                let locked = locked_probes.load(Ordering::Acquire);
                let rw = rw_probes.load(Ordering::Acquire);
                let missing = match (locked == 0, rw == 0) {
                    (true, true) => "locked_probes and rw_probes",
                    (true, false) => "locked_probes",
                    (false, true) => "rw_probes",
                    (false, false) => "none",
                };
                drop(guard);
                panic!(
                    "prober readiness timed out waiting for {missing} \
                     (locked_probes={locked}, rw_probes={rw})"
                );
            }
            tokio::task::yield_now().await;
        }
        let loop_deadline = std::time::Instant::now() + Duration::from_secs(20);
        for _ in 0..5 {
            let remaining = loop_deadline
                .checked_duration_since(std::time::Instant::now())
                .expect("acquire loop timed out");
            let lock = tokio::time::timeout(remaining, InstanceLock::acquire(&paths))
                .await
                .expect("InstanceLock::acquire timed out under contention")
                .expect("client shared probes must not trigger AlreadyRunning");
            // `run/pipe-name` stays pinned against overwrite and delete while running.
            assert_eq!(
                fs::write(&paths.pipe_name, b"other")
                    .unwrap_err()
                    .raw_os_error(),
                Some(32)
            );
            assert_eq!(
                fs::remove_file(&paths.pipe_name)
                    .unwrap_err()
                    .raw_os_error(),
                Some(32)
            );
            let rd = open_private_read_until(&lp, std::time::Instant::now() + SHARING_RETRY_BUDGET)
                .unwrap();
            assert!(
                !try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap()
            );
            assert!(!try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
            assert!(
                try_lock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN, false).unwrap()
            );
            unlock_range(&rd, FULL_LOCK_PROBE_OFFSET, FULL_LOCK_PROBE_LEN).unwrap();
            let raw = read_lock_holder_bytes(&rd).unwrap().unwrap();
            let holder = LockHolder::parse(&raw).expect("valid lock holder");
            assert_eq!(holder.pid, std::process::id());
            assert_eq!(Path::new(&holder.pipe), lock.pipe_path());
            assert_eq!(
                holder.instance_id_bytes(),
                Some(*lock.instance_id().as_bytes())
            );
            drop((rd, lock));
        }
        drop(guard);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_lock_stages_accept_late_success_and_exhaust_real_contention() {
        use std::cell::Cell;

        use fleet_core::win_ipc_acl::{
            INSTANCE_MARKER_LEN, INSTANCE_MARKER_OFFSET, LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET,
            SHARING_RETRY_BUDGET, open_exclusive_lock_file_in_dir, open_private_read_until,
            try_lock_range, unlock_range,
        };

        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = Paths::new(base.path());
        drop(InstanceLock::acquire(&paths).await.unwrap());
        let lp = paths.run_dir.join(LOCK_FILE);
        let run_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();

        // Zero retry budget attempts once and succeeds when no other holder owns fleetd.lock.
        let zero_owner = acquire_instance_lock_file(&run_h, &paths.run_dir, Duration::ZERO)
            .await
            .expect("uncontended zero-budget acquire must succeed");
        drop(zero_owner);

        // Late successful byte-4097 lock acquisition after owner_deadline must return Ok(file)
        // with byte 4097 held exclusively, never ServerError::AlreadyRunning.
        let async_clock = Cell::new(tokio::time::Instant::now());
        let open_attempts = Cell::new(0usize);
        let owner_attempts = Cell::new(0usize);
        let sleeps = Cell::new(0usize);
        let late_owner = acquire_instance_lock_file_with(
            &run_h,
            &paths.run_dir,
            LOCK_RETRY_BUDGET,
            || async_clock.get(),
            || {
                open_attempts.set(open_attempts.get() + 1);
                let file = open_exclusive_lock_file_in_dir(
                    &run_h,
                    LOCK_FILE.as_ref(),
                    std::time::Instant::now(),
                )?;
                async_clock.set(async_clock.get() + LOCK_RETRY_BUDGET + Duration::from_millis(50));
                Ok(file)
            },
            |file| {
                owner_attempts.set(owner_attempts.get() + 1);
                let acquired =
                    try_lock_range(file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true)?;
                async_clock.set(async_clock.get() + LOCK_RETRY_BUDGET + Duration::from_millis(50));
                Ok(acquired)
            },
            |target| {
                sleeps.set(sleeps.get() + 1);
                async_clock.set(target);
                std::future::ready(())
            },
        )
        .await
        .expect("late successful instance lock must not report AlreadyRunning");
        assert_eq!(open_attempts.get(), 1);
        assert_eq!(owner_attempts.get(), 1);
        assert_eq!(sleeps.get(), 0);
        let rd =
            open_private_read_until(&lp, std::time::Instant::now() + SHARING_RETRY_BUDGET).unwrap();
        assert!(
            !try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap(),
            "byte 4097 must remain locked exclusively after late success"
        );

        // Real Stage 1 sharing contention retries across its budget before returning AlreadyRunning.
        let stage1_attempts = Cell::new(0usize);
        let stage1_sleeps = Cell::new(0usize);
        let stage1_start = async_clock.get();
        let stage1_err = acquire_instance_lock_file_with(
            &run_h,
            &paths.run_dir,
            LOCK_RETRY_BUDGET,
            || async_clock.get(),
            || {
                stage1_attempts.set(stage1_attempts.get() + 1);
                open_exclusive_lock_file_in_dir(
                    &run_h,
                    LOCK_FILE.as_ref(),
                    std::time::Instant::now(),
                )
            },
            |file| try_lock_range(file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true),
            |target| {
                stage1_sleeps.set(stage1_sleeps.get() + 1);
                async_clock.set(target);
                std::future::ready(())
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(stage1_err, ServerError::AlreadyRunning { .. }));
        assert!(stage1_attempts.get() >= 2);
        assert!(stage1_sleeps.get() >= 1);
        assert!(async_clock.get() >= stage1_start + LOCK_RETRY_BUDGET);
        drop(late_owner);

        // Real Stage 2 byte-4097 contention retries across its budget before returning AlreadyRunning.
        assert!(try_lock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, false).unwrap());
        let stage2_attempts = Cell::new(0usize);
        let stage2_sleeps = Cell::new(0usize);
        let stage2_start = async_clock.get();
        let stage2_err = acquire_instance_lock_file_with(
            &run_h,
            &paths.run_dir,
            LOCK_RETRY_BUDGET,
            || async_clock.get(),
            || {
                open_exclusive_lock_file_in_dir(
                    &run_h,
                    LOCK_FILE.as_ref(),
                    std::time::Instant::now(),
                )
            },
            |file| {
                stage2_attempts.set(stage2_attempts.get() + 1);
                try_lock_range(file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true)
            },
            |target| {
                stage2_sleeps.set(stage2_sleeps.get() + 1);
                async_clock.set(target);
                std::future::ready(())
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(stage2_err, ServerError::AlreadyRunning { .. }));
        assert!(stage2_attempts.get() >= 2);
        assert!(stage2_sleeps.get() >= 1);
        assert!(async_clock.get() >= stage2_start + LOCK_RETRY_BUDGET);
        unlock_range(&rd, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN).unwrap();

        // Real shared payload-lock contention must execute try_lock on zero budget and retry
        // across a positive budget before returning WouldBlock.
        let owner_f = acquire_instance_lock_file(&run_h, &paths.run_dir, LOCK_RETRY_BUDGET)
            .await
            .unwrap();
        assert!(try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap());

        let t0 = std::time::Instant::now();
        let zero_attempts = Cell::new(0usize);
        let zero_err = lock_range_exclusive_with(
            &lp,
            t0,
            || t0,
            || {
                zero_attempts.set(zero_attempts.get() + 1);
                try_lock_range(&owner_f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true)
            },
            |_| panic!("zero budget must not wait after a contended attempt"),
        )
        .unwrap_err();
        assert!(matches!(
            zero_err,
            ServerError::Io {
                context: "lock record busy",
                ref source,
                ..
            } if source.kind() == io::ErrorKind::WouldBlock
        ));
        assert_eq!(zero_attempts.get(), 1);

        let clock = Cell::new(t0);
        let retry_deadline = t0 + LOCK_RETRY_BUDGET;
        let retry_attempts = Cell::new(0usize);
        let retry_waits = Cell::new(0usize);
        let retry_err = lock_range_exclusive_with(
            &lp,
            retry_deadline,
            || clock.get(),
            || {
                retry_attempts.set(retry_attempts.get() + 1);
                try_lock_range(&owner_f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true)
            },
            |d| {
                retry_waits.set(retry_waits.get() + 1);
                clock.set(clock.get() + d.max(Duration::from_millis(1)));
            },
        )
        .unwrap_err();
        assert!(matches!(
            retry_err,
            ServerError::Io {
                context: "lock record busy",
                ref source,
                ..
            } if source.kind() == io::ErrorKind::WouldBlock
        ));
        assert!(retry_attempts.get() >= 3);
        assert!(retry_waits.get() >= 2);
        assert!(clock.get() >= retry_deadline);
        unlock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();

        // Late successful record-lock acquisition past the deadline must accept the acquired lock.
        let late_clock = Cell::new(t0);
        let late_deadline = t0 + LOCK_RETRY_BUDGET;
        let late_attempts = Cell::new(0usize);
        lock_range_exclusive_with(
            &lp,
            late_deadline,
            || late_clock.get(),
            || {
                late_attempts.set(late_attempts.get() + 1);
                let acquired = try_lock_range(&owner_f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, true)?;
                late_clock.set(late_deadline + Duration::from_millis(1));
                Ok(acquired)
            },
            |_| panic!("late success must not wait"),
        )
        .expect("late successful record lock must succeed");
        assert_eq!(late_attempts.get(), 1);
        assert!(
            !try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap(),
            "payload record lock must remain held after late success"
        );
        unlock_range(&owner_f, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        drop((rd, owner_f, run_h));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_lock_stages_receive_independent_budgets() {
        use std::cell::Cell;

        use fleet_core::win_ipc_acl::{
            LOCK_HOLDER_LEN, LOCK_HOLDER_OFFSET, LOCK_MARKER_LEN, LOCK_MARKER_OFFSET,
            SHARING_RETRY_BUDGET, open_private_read_until, try_lock_range, unlock_range,
        };

        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = Paths::new(base.path());
        drop(InstanceLock::acquire(&paths).await.unwrap());
        let lp = paths.run_dir.join(LOCK_FILE);

        let run_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let owner_f = acquire_instance_lock_file(&run_h, &paths.run_dir, LOCK_RETRY_BUDGET)
            .await
            .unwrap();

        // Advance the simulated clock past the payload stage's full 250 ms budget during
        // payload write; the readiness marker stage must still get its own fresh budget.
        let clock = Cell::new(std::time::Instant::now());
        lock_and_publish_holder_with_clock(
            &paths.run_dir,
            &owner_f,
            LOCK_RETRY_BUDGET,
            || clock.get(),
            |d| clock.set(clock.get() + d.max(Duration::from_millis(1))),
            || {
                clock.set(clock.get() + LOCK_RETRY_BUDGET + Duration::from_millis(50));
                Ok(())
            },
        )
        .expect("readiness stage must receive its own budget");

        let rd =
            open_private_read_until(&lp, std::time::Instant::now() + SHARING_RETRY_BUDGET).unwrap();
        assert!(
            !try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap(),
            "readiness marker must be held exclusively"
        );
        assert!(
            try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap(),
            "payload write guard must release after readiness succeeds"
        );
        unlock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        unlock_range(&owner_f, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();

        // When the readiness byte stays held by a reader after the payload write exceeds
        // the payload deadline, Stage 3 still retries across its own full budget before
        // returning WouldBlock, truncating the payload, and releasing [0, 4096).
        assert!(try_lock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, false).unwrap());
        let waits = Cell::new(0usize);
        let readiness_start = Cell::new(None);
        let stage_err = lock_and_publish_holder_with_clock(
            &paths.run_dir,
            &owner_f,
            LOCK_RETRY_BUDGET,
            || clock.get(),
            |d| {
                waits.set(waits.get() + 1);
                clock.set(clock.get() + d.max(Duration::from_millis(1)));
            },
            || {
                (&owner_f)
                    .write_all(b"partial-holder")
                    .map_err(|e| ServerError::io("write lock holder", &paths.run_dir, e))?;
                let after_payload = clock.get() + LOCK_RETRY_BUDGET + Duration::from_millis(50);
                clock.set(after_payload);
                readiness_start.set(Some(after_payload));
                Ok(())
            },
        )
        .unwrap_err();
        assert!(matches!(
            stage_err,
            ServerError::Io {
                context: "lock record busy",
                ref source,
                ..
            } if source.kind() == io::ErrorKind::WouldBlock
        ));
        let readiness_start = readiness_start.get().expect("payload write must run");
        assert!(
            waits.get() >= 2,
            "readiness stage must retry across its own budget"
        );
        assert!(
            clock.get() >= readiness_start + LOCK_RETRY_BUDGET,
            "readiness stage must exhaust its own full independent budget"
        );
        assert_eq!(fs::read(&lp).unwrap().len(), 0);
        assert!(try_lock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN, false).unwrap());
        unlock_range(&rd, LOCK_HOLDER_OFFSET, LOCK_HOLDER_LEN).unwrap();
        unlock_range(&rd, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN).unwrap();
        drop((rd, owner_f, run_h));
    }
}
