//! Run-directory plumbing: permissions, the single-instance lock, the auth
//! token, stale-socket detection and atomic file writes.
//!
//! Everything here is startup/shutdown-only, so it uses plain `std::fs` (a
//! handful of tiny syscalls) rather than bouncing through `spawn_blocking`.

#[cfg(unix)]
use std::fs::OpenOptions;
use std::fs::{self, File};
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
#[cfg(windows)]
pub(super) fn ensure_run_dir(dir: &Path) -> Result<(), ServerError> {
    std::path::absolute(dir)
        .and_then(|abs| crate::win_fs::create_private_dir(&abs))
        .map(|_| ())
        .map_err(|source| ServerError::io("prepare run dir", dir, source))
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
    let file = fleet_core::win_ipc_acl::open_private_file(&path, true)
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
    let p = path.to_owned();
    tokio::task::spawn_blocking(move || super::win_pipe::probe_pipe_is_live(&p))
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)))
        .map_err(|e| ServerError::io("probe named pipe", path, e))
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
    let err = |source| ServerError::io("write file", path, source);
    if (mode & 0o077) != 0 {
        return Err(err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "non-private file mode refused",
        )));
    }
    let raw = path.as_os_str().as_encoded_bytes();
    let bad_tail = [b"\\".as_slice(), b"/", b"\\.", b"/.", b"\\..", b"/.."]
        .into_iter()
        .any(|s| raw.ends_with(s))
        || matches!(raw, b"." | b"..");
    let bad_comp = path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
        || matches!(
            path.components().next_back(),
            Some(std::path::Component::CurDir)
        );
    if bad_tail || bad_comp {
        return Err(err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid file path component",
        )));
    }
    let abs = std::path::absolute(path).map_err(err)?;
    let (Some(parent), Some(leaf)) = (abs.parent(), abs.file_name()) else {
        return Err(err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path has no parent or leaf",
        )));
    };
    let parent_dir = crate::win_fs::open_existing_private_dir(parent).map_err(err)?;
    let mut staged = crate::win_fs::StagedPrivateFile::create_temp_in(&parent_dir).map_err(err)?;
    staged.write_all(bytes).map_err(err)?;
    staged.sync_all().map_err(err)?;
    staged.publish_into(&parent_dir, leaf, true).map_err(err)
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
    async fn instance_lock_and_write_atomic_contract() {
        let dir = crate::test_tempdir::tempdir().expect("tempdir");
        let paths = Paths::new(dir.path());
        let first = InstanceLock::acquire(&paths).await.expect("first lock");
        let marker = paths.run_dir.join("starting.json");
        assert!(marker.is_file());
        let second = InstanceLock::acquire(&paths).await.expect_err("second");
        assert!(matches!(second, ServerError::AlreadyRunning { .. }));
        drop(first);
        assert!(!marker.exists());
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
            assert!(
                write_atomic(&paths.run_dir.join("sub\\..\\daemon.json"), b"bad", 0o600).is_err()
            );
            assert!(write_atomic(&paths.run_dir.join("."), b"bad", 0o600).is_err());
            assert!(
                write_atomic(Path::new(&format!("{}\\", path.display())), b"bad", 0o600).is_err()
            );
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
    }
}
