//! Run-directory plumbing: permissions, the single-instance lock, the auth
//! token, stale-socket detection and atomic file writes.
//!
//! Everything here is startup/shutdown-only, so it uses plain `std::fs` (a
//! handful of tiny syscalls) rather than bouncing through `spawn_blocking`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::sync::atomic::{AtomicU64, Ordering};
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

/// Creates `dir` (and parents) with owner-only permissions (mode 0700 on Unix,
/// protected owner-only DACL on Windows).
pub(super) fn ensure_run_dir(dir: &Path) -> Result<(), ServerError> {
    let io = |source| ServerError::io("prepare run dir", dir, source);
    #[cfg(unix)]
    {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(io)?;
        // `recursive` leaves an existing directory untouched, so tighten it.
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(io)
    }
    #[cfg(windows)]
    {
        let abs = std::path::absolute(dir).map_err(io)?;
        crate::win_fs::create_private_dir(&abs)
            .map(|_| ())
            .map_err(io)
    }
}

/// Takes the exclusive, advisory single-instance lock for `dir`. The lock is
/// released when the returned file is dropped (or the process dies), so a
/// crashed daemon never leaves a stale lock behind.
pub(super) async fn acquire_lock(dir: &Path, socket: &Path) -> Result<File, ServerError> {
    let path = dir.join(LOCK_FILE);
    #[cfg(unix)]
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| ServerError::io("open lock file", &path, e))?;
    #[cfg(windows)]
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| ServerError::io("open lock file", &path, e))?;
    // Clients briefly take this lock to observe whether an owner exists.
    // A probe must not reject the actual starter. Keep the retry bounded for
    // real competing daemons, and yield instead of blocking a runtime worker.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
    loop {
        #[cfg(unix)]
        let attempt = match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(()),
            Err(rustix::io::Errno::WOULDBLOCK) => Err(None),
            Err(e) => Err(Some(io::Error::from(e))),
        };
        #[cfg(windows)]
        let attempt = match file.try_lock() {
            Ok(()) => Ok(()),
            Err(std::fs::TryLockError::WouldBlock) => Err(None),
            Err(std::fs::TryLockError::Error(e)) => Err(Some(e)),
        };
        match attempt {
            Ok(()) => return Ok(file),
            Err(None) => {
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
            Err(Some(e)) => return Err(ServerError::io("lock run dir", &path, e)),
        }
    }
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

/// Whether a same-user server is accepting connections on the Windows named pipe at `path`.
#[cfg(windows)]
pub(super) async fn socket_is_live(path: &Path) -> Result<bool, ServerError> {
    let owned = path.to_owned();
    let res =
        tokio::task::spawn_blocking(move || super::win_pipe::probe_pipe_is_live(&owned, true))
            .await
            .map_err(|e| ServerError::io("probe named pipe", path, io::Error::other(e)))?;
    res.map_err(|e| ServerError::io("probe named pipe", path, e))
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
/// created with `mode` on Unix, then renamed/replaced over the target).
pub(super) fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ServerError> {
    let io = |source| ServerError::io("write file", path, source);
    let mut tmp = path.as_os_str().to_owned();
    #[cfg(unix)]
    tmp.push(format!(".{}.tmp", std::process::id()));
    #[cfg(windows)]
    {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        tmp.push(format!(".{}.{seq}.tmp", std::process::id()));
    }
    let tmp = PathBuf::from(tmp);
    #[cfg(unix)]
    // A leftover from a crashed run with the same pid.
    let _ = fs::remove_file(&tmp);
    let result = (|| {
        #[cfg(unix)]
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(mode)
                .open(&tmp)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            fs::rename(&tmp, path)
        }
        #[cfg(windows)]
        {
            use fleet_core::win_fs as wfs;
            let (parent, leaf) = wfs::open_parent_and_leaf_no_follow(&std::path::absolute(path)?)?;
            let tmp_name = tmp
                .file_name()
                .ok_or_else(|| io::Error::other("tmp name"))?;
            let mut file = if mode.trailing_zeros() >= 6 {
                crate::win_fs::create_private_file_new_in(&parent, tmp_name)?
            } else {
                let acc = 0xC000_0000 | wfs::DELETE | wfs::SYNCHRONIZE;
                wfs::open_child_no_follow(
                    &parent,
                    tmp_name,
                    acc,
                    wfs::SHARE_ALL,
                    wfs::FILE_CREATE,
                    wfs::FILE_NON_DIRECTORY_FILE,
                )?
            };
            let res = file
                .write_all(bytes)
                .and_then(|()| file.sync_all())
                .and_then(|()| crate::win_fs::replace_handle_into(&file, &parent, &leaf, true));
            if res.is_err() {
                let _ = wfs::delete_handle(&file);
            }
            res
        }
    })();
    #[cfg(unix)]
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

/// Owns the daemon's on-disk presence: removes the socket (Unix) and discovery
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
        #[cfg(unix)]
        let paths = [&self.socket, &self.discovery, &self.mcp_token];
        // On Windows `self.socket` is a kernel named pipe (`\\.\pipe\...`), not
        // a filesystem path.
        #[cfg(windows)]
        let paths = [&self.discovery, &self.mcp_token];
        for path in paths {
            if let Err(e) = fs::remove_file(path)
                && e.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(path = %path.display(), error = %e, "failed to remove runtime file");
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
    async fn instance_lock_is_exclusive_and_released_on_drop() {
        let dir = crate::test_tempdir::tempdir().expect("tempdir");
        let paths = Paths::new(dir.path());
        let first = InstanceLock::acquire(&paths)
            .await
            .expect("acquire first lock");
        assert!(paths.run_dir.join("starting.json").is_file());

        let second = InstanceLock::acquire(&paths)
            .await
            .expect_err("second lock must fail");
        assert!(matches!(second, ServerError::AlreadyRunning { .. }));

        drop(first);
        assert!(!paths.run_dir.join("starting.json").exists());

        let third = InstanceLock::acquire(&paths)
            .await
            .expect("reacquire after drop");
        drop(third);
    }

    #[test]
    fn write_atomic_creates_and_replaces_file() {
        let dir = crate::test_tempdir::tempdir().expect("tempdir");
        let path = dir.path().join("daemon.json");
        write_atomic(&path, b"first", 0o600).expect("write first");
        assert_eq!(fs::read(&path).expect("read first"), b"first");
        write_atomic(&path, b"second", 0o600).expect("write second");
        assert_eq!(fs::read(&path).expect("read second"), b"second");
    }

    #[cfg(windows)]
    #[test]
    fn windows_run_dir_and_private_files_enforce_protected_owner_dacls() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let run_dir = dir.path().join("run");
        ensure_run_dir(&run_dir).unwrap();
        ensure_run_dir(&run_dir).unwrap();
        let token = run_dir.join("token");
        write_atomic(&token, b"secret", 0o600).unwrap();
        let handle = File::open(&token).unwrap();
        crate::win_fs::verify_private_handle(&handle, false, true).unwrap();
        let unhardened = dir.path().join("unhardened");
        fs::create_dir(&unhardened).unwrap();
        ensure_run_dir(&unhardened).unwrap();
        crate::win_fs::open_existing_private_dir(&unhardened).unwrap();
    }
}
