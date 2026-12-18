//! Windows named-pipe listener, peer/job verification, and console membership.

use std::ffi::OsStr;
use std::io::Read as _;
use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::time::Duration;
use std::{io, mem::size_of, ptr};

use fleet_core::win_fs::{
    ChildDisposition, ChildKind, FILE_GENERIC_READ, READ_CONTROL, SHARE_ALL, open_child_no_follow,
    retry_sharing_with,
};
use fleet_core::win_ipc_acl::{
    OwnerOnlySd, encode_wide_nul, verify_pipe_server_same_user, verify_process_same_user_access,
};
use rand::RngExt as _;
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{GetLastError, INVALID_HANDLE_VALUE, SetLastError};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::CreateFileW;
use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{GetNamedPipeClientProcessId, WaitNamedPipeW};

/// File inside `run/` persisting the home's random 128-bit Windows named-pipe path.
pub(crate) const PIPE_NAME_FILE: &str = "pipe-name";
const PIPE_PREFIX: &[u8] = br"\\.\pipe\fleetd-";
const PIPE_HEX_LEN: usize = 32;
const PIPE_PATH_LEN: usize = PIPE_PREFIX.len() + PIPE_HEX_LEN;

/// Generates a random 128-bit Windows named-pipe path (`\\.\pipe\fleetd-<32-lowercase-hex>`).
pub(crate) fn generate_pipe_path() -> PathBuf {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = [0u8; 16];
    rand::rng().fill(&mut bytes);
    let mut out = String::with_capacity(PIPE_PATH_LEN);
    out.push_str(r"\\.\pipe\fleetd-");
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    PathBuf::from(out)
}

/// Validates that `raw` is an exact `\\.\pipe\fleetd-<32-lowercase-hex>` named-pipe path.
pub(crate) fn validate_pipe_path(raw: &[u8]) -> io::Result<PathBuf> {
    if raw.len() != PIPE_PATH_LEN
        || !raw.starts_with(PIPE_PREFIX)
        || !raw[PIPE_PREFIX.len()..]
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid persisted named pipe path",
        ));
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-utf8 named pipe path"))?;
    Ok(PathBuf::from(text))
}

/// Reads and validates the persisted pipe path from owner-only `run/pipe-name`.
/// Returns `Ok(None)` only when `run/pipe-name` does not exist.
pub(crate) fn read_pipe_name_in_dir(dir: &std::fs::File) -> io::Result<Option<PathBuf>> {
    crate::win_fs::verify_private_handle(dir, true, true)?;
    let file = match retry_sharing_with(
        || {
            open_child_no_follow(
                dir,
                OsStr::new(PIPE_NAME_FILE),
                FILE_GENERIC_READ | READ_CONTROL,
                SHARE_ALL,
                ChildDisposition::OpenExisting,
                ChildKind::Any,
            )
        },
        |_| {},
    ) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) if e.kind() == io::ErrorKind::IsADirectory => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "path is a directory",
            ));
        }
        Err(e) => return Err(e),
    };
    crate::win_fs::verify_private_handle(&file, false, true)?;
    let mut buf = Vec::with_capacity(PIPE_PATH_LEN + 1);
    file.take((PIPE_PATH_LEN + 1) as u64)
        .read_to_end(&mut buf)?;
    validate_pipe_path(&buf).map(Some)
}
/// Listens on a local Windows named pipe for the current user account.
#[derive(Debug)]
pub(super) struct WinPipeListener(PathBuf, OwnerOnlySd, Option<NamedPipeServer>);
impl WinPipeListener {
    pub(super) fn bind(pipe: PathBuf) -> io::Result<Self> {
        let sd = OwnerOnlySd::for_user_ace("A;;GA")?;
        let next = Some(mk_pipe(&pipe, &sd, true)?);
        Ok(Self(pipe, sd, next))
    }
    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        let srv = match &mut self.2 {
            Some(s) => s,
            None => self.2.insert(mk_pipe(&self.0, &self.1, false)?),
        };
        if let Err(err) = srv.connect().await {
            self.2 = mk_pipe(&self.0, &self.1, false).ok();
            return Err(err);
        }
        let conn = self.2.take().ok_or_else(|| io::Error::other("no pipe"))?;
        if let Err(error) = mk_pipe(&self.0, &self.1, false).map(|r| self.2 = Some(r)) {
            tracing::debug!(%error, "deferred next named-pipe instance");
        }
        Ok(conn)
    }
}
fn mk_pipe(pipe: &Path, sd: &OwnerOnlySd, first: bool) -> io::Result<NamedPipeServer> {
    let mut sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: sd.raw_descriptor(),
        bInheritHandle: 0,
    };
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first).reject_remote_clients(true);
    // SAFETY: `sa` points to a valid `SECURITY_ATTRIBUTES` for the synchronous `CreateNamedPipeW` call.
    unsafe { opts.create_with_security_attributes_raw(pipe, (&raw mut sa).cast()) }
}

/// Reads the client process ID connected to `pipe`.
pub(super) fn pipe_client_pid(pipe: &NamedPipeServer) -> io::Result<u32> {
    let mut pid = 0u32;
    // SAFETY: `pipe` is a valid connected named-pipe server handle and `pid` is writable.
    let ok = unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle().cast(), &raw mut pid) };
    (ok != 0)
        .then_some(pid)
        .ok_or_else(io::Error::last_os_error)
}
/// Verifies `peer_pid` runs under the current user's SID and checks `agents_job` membership.
pub(super) fn verify_peer_and_job(
    peer_pid: u32,
    job: Option<&OwnedHandle>,
) -> io::Result<(bool, OwnedHandle)> {
    let ph = verify_process_same_user_access(peer_pid, 0x0010_1000)?;
    let Some(job) = job else {
        return Ok((false, ph));
    };
    let (mut in_job, p, j) = (0i32, ph.as_raw_handle().cast(), job.as_raw_handle().cast());
    // SAFETY: Both handles are valid kernel handles and `in_job` is writable.
    let ok = unsafe { IsProcessInJob(p, j, &raw mut in_job) } != 0;
    ok.then_some((in_job != 0, ph))
        .ok_or_else(io::Error::last_os_error)
}
/// Returns PIDs attached to the current console (`Some(vec![])` only when verified headless).
pub(super) fn console_process_ids() -> Option<Vec<u32>> {
    let mut buf = vec![0u32; 32];
    for _ in 0..4 {
        let cap = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: Clears thread-local last error before querying `buf` (`cap` `u32` entries).
        let count = unsafe {
            SetLastError(0);
            GetConsoleProcessList(buf.as_mut_ptr(), cap)
        };
        if count == 0 {
            // SAFETY: Reads thread-local error (`ERROR_INVALID_HANDLE` = 6) and console window handle.
            return unsafe { GetLastError() == 6 && GetConsoleWindow().is_null() }.then(Vec::new);
        }
        let n = usize::try_from(count).ok()?;
        if n <= buf.len() {
            buf.truncate(n);
            return Some(buf);
        }
        buf.resize(n.saturating_add(8), 0);
    }
    None
}
/// Probes whether a same-user server owns `path`, retrying `ERROR_PIPE_BUSY` briefly.
pub(super) fn probe_pipe_is_live(path: &Path) -> io::Result<bool> {
    let wide = encode_wide_nul(path.as_os_str())?;
    let busy = || io::Error::new(io::ErrorKind::WouldBlock, "pipe busy; owner unverified");
    let (wp, nul, z) = (wide.as_ptr(), ptr::null(), ptr::null_mut());
    for attempt in 0..5 {
        // SAFETY: `wp` is NUL-terminated UTF-16 (`FILE_READ_ATTRIBUTES` = 0x80, `IDENTIFICATION`).
        let raw = unsafe { CreateFileW(wp, 0x80, 0, nul, 3, 0x0011_0000, z) };
        if raw != INVALID_HANDLE_VALUE {
            // SAFETY: `CreateFileW` succeeded and returned an owned pipe handle.
            let h = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
            return verify_pipe_server_same_user(h.as_handle(), None).map(|_| true);
        }
        // SAFETY: Reads thread-local Win32 error (`NOT_FOUND` = 2, `DENIED` = 5, `PIPE_BUSY` = 231).
        match unsafe { GetLastError() } {
            2 => return Ok(false),
            5 => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "named pipe belongs to another user",
                ));
            }
            231 if attempt < 4 => {
                // SAFETY: `wp` is a valid NUL-terminated UTF-16 pipe name; next loop re-opens.
                let _ = unsafe { WaitNamedPipeW(wp, 20) };
            }
            231 => return Err(busy()),
            e => return Err(io::Error::from_raw_os_error(i32::try_from(e).unwrap_or(0))),
        }
    }
    Err(busy())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Paths;
    use crate::server::{InstanceLock, ServerError};
    use io::ErrorKind as K;
    use std::fs::OpenOptions;
    use std::os::windows::{fs::OpenOptionsExt as _, io::IntoRawHandle as _};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn named_pipe_path_console_exclusivity_busy_recovery_and_peer_sid() {
        let (dir, dir_b) = (
            crate::test_tempdir::tempdir().unwrap(),
            crate::test_tempdir::tempdir().unwrap(),
        );
        let paths_a = Paths::new(dir.path());
        let paths_b = Paths::new(dir_b.path());
        let lock_a = InstanceLock::acquire(&paths_a).await.unwrap();
        let pipe = lock_a.pipe_path().to_path_buf();
        let ps = pipe.to_string_lossy();
        assert!(
            ps.starts_with(r"\\.\pipe\fleetd-")
                && ps.len() == PIPE_PATH_LEN
                && ps[16..]
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "{ps}"
        );
        drop(lock_a);

        // Distinct homes receive distinct random pipe names.
        let lock_b = InstanceLock::acquire(&paths_b).await.unwrap();
        assert_ne!(pipe, lock_b.pipe_path());
        drop(lock_b);

        // Same home keeps its persisted pipe name across restarts and path aliases.
        let lock_a2 = InstanceLock::acquire(&paths_a).await.unwrap();
        assert_eq!(pipe, lock_a2.pipe_path());
        drop(lock_a2);
        let verb = PathBuf::from(format!(r"\\?\{}", dir.path().display()));
        let lock_verb = InstanceLock::acquire(&Paths::new(&verb)).await.unwrap();
        assert_eq!(pipe, lock_verb.pipe_path());
        drop(lock_verb);

        // Strict pipe-name validation rejects malformed, uppercase, short, and traversal values.
        for bad in [
            &b""[..],
            br"\\.\pipe\fleetd-0123456789abcdef",
            br"\\.\pipe\fleetd-0123456789ABCDEF0123456789abcdef",
            b"\\\\.\\pipe\\fleetd-0123456789abcdef0123456789abcdef\n",
            br"\\.\pipe\..\fleetd-0123456789abcdef0123456789abcdef",
            br"\\server\pipe\fleetd-0123456789abcdef0123456789abcdef",
        ] {
            assert_eq!(validate_pipe_path(bad).unwrap_err().kind(), K::InvalidData);
        }

        // Held persisted pipe refuses startup and leaves `run/pipe-name` unchanged.
        let pipe_file = paths_a.run_dir.join(PIPE_NAME_FILE);
        let stored_before = std::fs::read(&pipe_file).unwrap();
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();
        let held_err = InstanceLock::acquire(&paths_a).await.unwrap_err();
        assert!(matches!(held_err, ServerError::AlreadyRunning { ref socket } if socket == &pipe));
        assert_eq!(std::fs::read(&pipe_file).unwrap(), stored_before);
        let _ = listener.accept().await;
        // Binding a second instance on the same stored pipe fails with `PermissionDenied` and leaves `run/pipe-name` unchanged.
        let dup = WinPipeListener::bind(pipe.clone()).unwrap_err();
        assert_eq!(dup.kind(), K::PermissionDenied);
        assert_eq!(std::fs::read(&pipe_file).unwrap(), stored_before);

        // Malformed, weak-DACL, and hard-linked `run/pipe-name` files are refused and left unchanged.
        let bad_dir = crate::test_tempdir::tempdir().unwrap();
        let bad_paths = Paths::new(bad_dir.path());
        let l_init = InstanceLock::acquire(&bad_paths).await.unwrap();
        let orig_pipe = l_init.pipe_path().to_path_buf();
        drop(l_init);
        let bad_file = bad_paths.run_dir.join(PIPE_NAME_FILE);
        let peer_hl = bad_paths.run_dir.join("pipe-name-hl");
        std::fs::hard_link(&bad_file, &peer_hl).unwrap();
        let hl_err = InstanceLock::acquire(&bad_paths).await.unwrap_err();
        assert!(
            matches!(hl_err, ServerError::Io { ref source, .. } if source.kind() == K::PermissionDenied)
        );
        assert_eq!(
            std::fs::read(&bad_file).unwrap(),
            orig_pipe.to_string_lossy().as_bytes()
        );
        std::fs::remove_file(&peer_hl).unwrap();
        crate::server::files::write_atomic(&bad_file, br"\\.\pipe\fleetd-bad", 0o600).unwrap();
        let bad_content_err = InstanceLock::acquire(&bad_paths).await.unwrap_err();
        assert!(
            matches!(bad_content_err, ServerError::Io { ref source, .. } if source.kind() == K::InvalidData)
        );
        assert_eq!(std::fs::read(&bad_file).unwrap(), br"\\.\pipe\fleetd-bad");
        // Weak DACL on `run/pipe-name` is refused.
        let weak_dir = crate::test_tempdir::tempdir().unwrap();
        let weak_paths = Paths::new(weak_dir.path());
        std::fs::create_dir_all(&weak_paths.run_dir).unwrap();
        crate::win_fs::create_private_dir(&weak_paths.run_dir).unwrap();
        let weak_file = weak_paths.run_dir.join(PIPE_NAME_FILE);
        let valid_bytes = generate_pipe_path().to_string_lossy().into_owned();
        std::fs::write(&weak_file, valid_bytes.as_bytes()).unwrap();
        let weak_sd = fleet_core::win_ipc_acl::OwnerOnlySd::from_dacl_body(&format!(
            "(A;;FA;;;{})(A;;FR;;;WD)",
            fleet_core::win_ipc_acl::current_user_sid_string().unwrap()
        ))
        .unwrap();
        let wf_h = fleet_core::win_fs::open_file_walk_no_follow(
            &weak_file,
            0x0006_0080,
            fleet_core::win_fs::SHARE_ALL,
        )
        .unwrap();
        // SAFETY: `wf_h` has `WRITE_DAC` and `weak_sd` holds a valid self-relative SD.
        let ok = unsafe {
            windows_sys::Win32::Security::SetKernelObjectSecurity(
                wf_h.as_raw_handle().cast(),
                windows_sys::Win32::Security::DACL_SECURITY_INFORMATION,
                weak_sd.raw_descriptor().cast(),
            )
        };
        assert_ne!(ok, 0);
        drop(wf_h);
        let weak_err = InstanceLock::acquire(&weak_paths).await.unwrap_err();
        assert!(
            matches!(weak_err, ServerError::Io { ref source, .. } if source.kind() == K::PermissionDenied)
        );
        assert_eq!(std::fs::read(&weak_file).unwrap(), valid_bytes.as_bytes());

        let pids = console_process_ids().expect("determinate console");
        assert!(pids.is_empty() || pids.contains(&std::process::id()));
        assert!(probe_pipe_is_live(&pipe).unwrap());
        let _ = listener.accept().await;
        let busy = ClientOptions::new().open(&pipe).unwrap();
        assert_eq!(probe_pipe_is_live(&pipe).unwrap_err().kind(), K::WouldBlock);
        let pp = pipe.clone();
        let probe = tokio::task::spawn_blocking(move || probe_pipe_is_live(&pp));
        tokio::time::sleep(Duration::from_millis(15)).await;
        drop(busy);
        let _ = listener.accept().await;
        assert!(probe.await.unwrap().unwrap());
        let _ = listener.accept().await;
        let mut o = OpenOptions::new();
        o.create(true).read(true).write(true).truncate(true);
        let dummy = o
            .custom_flags(0x4000_0000)
            .open(dir.path().join("x"))
            .unwrap();
        // SAFETY: Valid overlapped handle used solely to trigger a deterministic connect error.
        let brk = unsafe { NamedPipeServer::from_raw_handle(dummy.into_raw_handle()) }.unwrap();
        let keep = listener.2.replace(brk);
        let err = listener.accept().await.unwrap_err();
        assert!(err.raw_os_error().is_some());
        drop(keep);
        let srv = tokio::spawn(async move {
            let (mut s, mut buf) = (listener.accept().await.unwrap(), [0u8; 4]);
            s.read_exact(&mut buf).await.unwrap();
            s.write_all(b"pong").await.unwrap();
            (pipe_client_pid(&s).unwrap(), buf)
        });
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        let z_err = verify_pipe_server_same_user(cli.as_handle(), Some(0)).unwrap_err();
        assert_eq!(z_err.kind(), K::PermissionDenied);
        cli.write_all(b"ping").await.unwrap();
        let mut resp = [0u8; 4];
        cli.read_exact(&mut resp).await.unwrap();
        let (pid, got) = srv.await.unwrap();
        assert_eq!((pid, &got, &resp), (std::process::id(), b"ping", b"pong"));
        let res = tokio::task::spawn_blocking(move || verify_peer_and_job(pid, None)).await;
        assert!(!res.unwrap().unwrap().0);
    }

    #[tokio::test]
    async fn relative_home_matches_absolute_pipe_name() {
        use std::os::windows::process::CommandExt as _;
        const CHILD_ENV: &str = "FLEET_TEST_REL_HOME_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            let rel_home = PathBuf::from("rel-home");
            assert!(!rel_home.is_absolute());
            let abs_home = std::path::absolute(&rel_home).unwrap();
            let l_rel = InstanceLock::acquire(&Paths::new(&rel_home)).await.unwrap();
            let rel_pipe = l_rel.pipe_path().to_path_buf();
            drop(l_rel);
            let l_abs = InstanceLock::acquire(&Paths::new(&abs_home)).await.unwrap();
            assert_eq!(rel_pipe, l_abs.pipe_path());
            return;
        }
        let work = crate::test_tempdir::tempdir().unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "server::win_pipe::tests::relative_home_matches_absolute_pipe_name",
                "--exact",
                "--nocapture",
            ])
            .current_dir(work.path())
            .env(CHILD_ENV, "1")
            .creation_flags(0x0800_0000)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "child failed: {}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
