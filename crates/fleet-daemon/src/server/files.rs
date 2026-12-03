//! Run-directory plumbing: permissions, the single-instance lock, the auth
//! token, stale-socket detection and atomic file writes.
//!
//! Everything here is startup/shutdown-only, so it uses plain `std::fs` (a
//! handful of tiny syscalls) rather than bouncing through `spawn_blocking`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rand::RngExt as _;
use rustix::fs::{FlockOperation, flock};
use tokio::net::UnixStream;

use super::ServerError;

/// Name of the single-instance lock file inside the run directory.
const LOCK_FILE: &str = "fleetd.lock";

/// How long a probe connect may take before the socket counts as live (a
/// wedged daemon that does not `accept` still owns the socket).
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Creates `dir` (and parents) and forces mode 0700 on it.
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

/// Takes the exclusive, advisory single-instance lock for `dir`. The lock is
/// released when the returned file is dropped (or the process dies), so a
/// crashed daemon never leaves a stale lock behind.
pub(super) async fn acquire_lock(dir: &Path, socket: &Path) -> Result<File, ServerError> {
    let path = dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| ServerError::io("open lock file", &path, e))?;
    // Clients briefly take this flock to observe whether an owner exists.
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
            Err(e) => return Err(ServerError::io("lock run dir", &path, e.into())),
        }
    }
}

/// Whether something is accepting connections on the socket at `path`.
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

/// Owns the daemon's on-disk presence: removes the socket and discovery
/// files when dropped (also when the `run` future is cancelled or panics) and
/// holds the single-instance lock until then.
#[derive(Debug)]
pub(super) struct FilesGuard {
    pub(super) socket: PathBuf,
    pub(super) discovery: PathBuf,
    pub(super) mcp_token: PathBuf,
    pub(super) lock: super::InstanceLock,
}

impl Drop for FilesGuard {
    fn drop(&mut self) {
        for path in [&self.socket, &self.discovery, &self.mcp_token] {
            if let Err(e) = fs::remove_file(path)
                && e.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(path = %path.display(), error = %e, "failed to remove runtime file");
            }
        }
    }
}
