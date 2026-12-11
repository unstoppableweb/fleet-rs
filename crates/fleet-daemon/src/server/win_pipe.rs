//! Windows named-pipe listener, peer/job verification, console membership, and
//! atomic file replacement for `fleetd`.

use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

use fleet_core::win_ipc_acl::{
    OwnerOnlySd, current_user_sid_string, encode_wide_nul, verify_pipe_server_same_user,
    verify_process_same_user,
};
use sha2::{Digest, Sha256};
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_INVALID_HANDLE, ERROR_PIPE_BUSY,
    ERROR_SEM_TIMEOUT, ERROR_SHARING_VIOLATION, GetLastError, INVALID_HANDLE_VALUE, SetLastError,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_READ_ATTRIBUTES, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    MoveFileExW, OPEN_EXISTING, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{GetNamedPipeClientProcessId, WaitNamedPipeW};

fn os_err(code: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(code).unwrap_or(0))
}

fn denied(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}

/// Deterministic Windows named-pipe path for `home`:
/// `\\.\pipe\fleetd-<16-hex-sha256(user_sid || 0x00 || canonical_home)>`.
pub(crate) fn pipe_path_for_home(home: &Path) -> PathBuf {
    static SID: OnceLock<Option<String>> = OnceLock::new();
    let sid = SID
        .get_or_init(|| current_user_sid_string().ok())
        .as_deref()
        .unwrap_or("unknown");
    let resolved = canonicalize_best_effort(home);
    let text = resolved.to_string_lossy();
    let norm = text
        .strip_prefix(r"\\?\UNC\")
        .map_or_else(
            || text.strip_prefix(r"\\?\").unwrap_or(&text).to_owned(),
            |r| format!(r"\\{r}"),
        )
        .to_ascii_lowercase();
    let mut h = Sha256::new();
    for chunk in [sid.as_bytes(), &[0u8], norm.as_bytes()] {
        h.update(chunk);
    }
    let prefix: [u8; 8] = h.finalize()[..8].try_into().unwrap_or([0; 8]);
    PathBuf::from(format!(
        r"\\.\pipe\fleetd-{:016x}",
        u64::from_be_bytes(prefix)
    ))
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let (mut tail, mut cur) = (Vec::new(), path);
    loop {
        if !cur.as_os_str().is_empty()
            && let Ok(mut base) = std::fs::canonicalize(cur)
        {
            tail.into_iter().rev().for_each(|p| base.push(p));
            return base;
        }
        let (Some(name), Some(parent)) = (cur.file_name(), cur.parent()) else {
            return path.to_path_buf();
        };
        tail.push(name.to_os_string());
        cur = parent;
    }
}

/// Listens on a local Windows named pipe for the current user account.
#[derive(Debug)]
pub(super) struct WinPipeListener {
    pipe_name: PathBuf,
    sd: OwnerOnlySd,
    next: Option<NamedPipeServer>,
}

impl WinPipeListener {
    pub(super) fn bind(pipe_name: PathBuf) -> io::Result<Self> {
        let sd = OwnerOnlySd::for_user_ace("A;;GA")?;
        let next = Some(create_server_instance(&pipe_name, &sd, true)?);
        Ok(Self {
            pipe_name,
            sd,
            next,
        })
    }

    /// Accepts one client connection and pre-creates the next waiting pipe instance.
    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        let server = match &mut self.next {
            Some(s) => s,
            None => self
                .next
                .insert(create_server_instance(&self.pipe_name, &self.sd, false)?),
        };
        if let Err(error) = server.connect().await {
            self.next = create_server_instance(&self.pipe_name, &self.sd, false).ok();
            return Err(error);
        }
        let connected = self
            .next
            .take()
            .ok_or_else(|| io::Error::other("pipe server missing"))?;
        match create_server_instance(&self.pipe_name, &self.sd, false) {
            Ok(replacement) => self.next = Some(replacement),
            Err(error) => tracing::debug!(%error, "deferred next named-pipe instance creation"),
        }
        Ok(connected)
    }
}

fn create_server_instance(
    pipe_name: &Path,
    sd: &OwnerOnlySd,
    first: bool,
) -> io::Result<NamedPipeServer> {
    let mut sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: sd.raw_descriptor(),
        bInheritHandle: 0,
    };
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first).reject_remote_clients(true);
    // SAFETY: `sa` points to a valid `SECURITY_ATTRIBUTES` for the synchronous `CreateNamedPipeW` call.
    unsafe { opts.create_with_security_attributes_raw(pipe_name, (&raw mut sa).cast()) }
}

/// Reads the client process ID connected to `pipe`.
pub(super) fn pipe_client_pid(pipe: &NamedPipeServer) -> io::Result<u32> {
    let mut pid = 0u32;
    // SAFETY: `pipe` is a valid connected named-pipe server handle and `pid` is writable.
    if unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle().cast(), &raw mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pid)
}

/// Verifies that `peer_pid` runs under the current user's SID and checks `agents_job` membership.
pub(super) fn verify_peer_and_job(
    peer_pid: u32,
    agents_job: Option<&OwnedHandle>,
) -> io::Result<(bool, OwnedHandle)> {
    let proc_handle = verify_process_same_user(peer_pid)?;
    let Some(job) = agents_job else {
        return Ok((false, proc_handle));
    };
    let mut in_job = 0i32;
    let (p, j) = (
        proc_handle.as_raw_handle().cast(),
        job.as_raw_handle().cast(),
    );
    // SAFETY: Both handles are valid kernel handles and `in_job` is writable.
    if unsafe { IsProcessInJob(p, j, &raw mut in_job) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((in_job != 0, proc_handle))
}

/// Returns PIDs attached to the current console (`Some(vec![])` only when verified headless,
/// `None` when indeterminate).
pub(super) fn console_process_ids() -> Option<Vec<u32>> {
    let mut buf = vec![0u32; 32];
    for _ in 0..4 {
        let cap = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: Clears thread-local last error before querying the console.
        unsafe { SetLastError(0) };
        // SAFETY: `buf` is writable for `cap` `u32` entries.
        let count = unsafe { GetConsoleProcessList(buf.as_mut_ptr(), cap) };
        if count == 0 {
            // SAFETY: Reads thread-local error and console window handle.
            let headless =
                unsafe { GetLastError() == ERROR_INVALID_HANDLE && GetConsoleWindow().is_null() };
            return headless.then(Vec::new);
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

/// Probes whether `path` has a live server; when `verify_owner` is true, retries
/// `ERROR_PIPE_BUSY` briefly to open and verify the server `TokenUser` SID,
/// failing closed with `WouldBlock` if contention prevents verification.
pub(super) fn probe_pipe_is_live(path: &Path, verify_owner: bool) -> io::Result<bool> {
    let wide = encode_wide_nul(path.as_os_str())?;
    if !verify_owner {
        // SAFETY: `wide` is a valid NUL-terminated UTF-16 pipe name.
        if unsafe { WaitNamedPipeW(wide.as_ptr(), 1) } != 0 {
            return Ok(true);
        }
        // SAFETY: Reads thread-local Win32 error set by `WaitNamedPipeW`.
        return match unsafe { GetLastError() } {
            ERROR_FILE_NOT_FOUND => Ok(false),
            ERROR_SEM_TIMEOUT => Ok(true),
            ERROR_ACCESS_DENIED => Err(denied("named pipe belongs to another user")),
            err => Err(os_err(err)),
        };
    }
    let busy = || {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "named pipe busy; owner unverified",
        )
    };
    let (w, sqos, z) = (
        wide.as_ptr(),
        SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
        ptr::null_mut(),
    );
    for attempt in 0..5 {
        // SAFETY: `w` is NUL-terminated UTF-16; `SECURITY_IDENTIFICATION` blocks impersonation.
        let raw = unsafe {
            CreateFileW(
                w,
                FILE_READ_ATTRIBUTES,
                0,
                ptr::null(),
                OPEN_EXISTING,
                sqos,
                z,
            )
        };
        if raw != INVALID_HANDLE_VALUE {
            // SAFETY: `CreateFileW` succeeded and returned an owned pipe handle.
            let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
            return verify_pipe_server_same_user(handle.as_handle(), None).map(|_| true);
        }
        // SAFETY: Reads thread-local Win32 error set by `CreateFileW`.
        match unsafe { GetLastError() } {
            ERROR_FILE_NOT_FOUND => return Ok(false),
            ERROR_ACCESS_DENIED => return Err(denied("named pipe belongs to another user")),
            ERROR_PIPE_BUSY if attempt < 4 => {
                // SAFETY: `w` is a valid NUL-terminated UTF-16 pipe name; next loop re-opens.
                let _ = unsafe { WaitNamedPipeW(w, 20) };
            }
            ERROR_PIPE_BUSY => return Err(busy()),
            err => return Err(os_err(err)),
        }
    }
    Err(busy())
}

/// Atomically replaces `dst` with `src` using `MoveFileExW` with bounded retry.
pub(super) fn atomic_replace_file(src: &Path, dst: &Path) -> io::Result<()> {
    let src_w = encode_wide_nul(src.as_os_str())?;
    let dst_w = encode_wide_nul(dst.as_os_str())?;
    let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        if unsafe { MoveFileExW(src_w.as_ptr(), dst_w.as_ptr(), flags) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        let code = err.raw_os_error().map(i32::cast_unsigned);
        if attempt < 9 && matches!(code, Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)) {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("atomic replace retries exhausted"))
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::IntoRawHandle as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

    use super::*;

    #[test]
    fn pipe_path_and_console_membership_are_determinate() {
        let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a1 = pipe_path_for_home(dir_a.path());
        let verbatim = PathBuf::from(format!(r"\\?\{}", dir_a.path().display()));
        assert_eq!(a1, pipe_path_for_home(&verbatim));
        assert_ne!(a1, pipe_path_for_home(dir_b.path()));
        let text = a1.to_string_lossy();
        assert!(text.starts_with(r"\\.\pipe\fleetd-") && text.len() == 32);
        let pids = console_process_ids().expect("console membership should be determinate");
        assert!(
            pids.is_empty() || pids.contains(&std::process::id()),
            "{pids:?}"
        );
    }

    #[tokio::test]
    async fn named_pipe_listener_enforces_exclusivity_busy_probe_recovery_and_peer_sid() {
        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        assert!(!probe_pipe_is_live(&pipe, false).unwrap());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();
        assert!(probe_pipe_is_live(&pipe, false).unwrap());
        let dup_err = WinPipeListener::bind(pipe.clone()).unwrap_err();
        assert_eq!(dup_err.kind(), io::ErrorKind::PermissionDenied);
        let busy_client = ClientOptions::new().open(&pipe).unwrap();
        assert!(probe_pipe_is_live(&pipe, false).unwrap());
        let busy_err = probe_pipe_is_live(&pipe, true).unwrap_err();
        assert_eq!(busy_err.kind(), io::ErrorKind::WouldBlock);
        drop(busy_client);
        let _ = listener.accept().await;

        let mut dummy_opts = OpenOptions::new();
        dummy_opts
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_OVERLAPPED);
        let dummy = dummy_opts.open(dir.path().join("not-a-pipe")).unwrap();
        // SAFETY: Valid overlapped handle used solely to trigger a deterministic connect error.
        let broken = unsafe { NamedPipeServer::from_raw_handle(dummy.into_raw_handle()) }.unwrap();
        let keepalive = listener.next.replace(broken);
        assert!(
            listener
                .accept()
                .await
                .unwrap_err()
                .raw_os_error()
                .is_some()
        );
        drop(keepalive);
        assert!(probe_pipe_is_live(&pipe, false).unwrap());

        let accept_task = tokio::spawn(async move {
            let (mut s1, mut s2) = (
                listener.accept().await.unwrap(),
                listener.accept().await.unwrap(),
            );
            let (mut b1, mut b2) = ([0u8; 4], [0u8; 4]);
            s1.read_exact(&mut b1).await.unwrap();
            s2.read_exact(&mut b2).await.unwrap();
            s1.write_all(b"pong").await.unwrap();
            s2.write_all(b"pong").await.unwrap();
            (
                pipe_client_pid(&s1).unwrap(),
                pipe_client_pid(&s2).unwrap(),
                b1,
                b2,
            )
        });
        let dial = |target: PathBuf| async move {
            for _ in 0..50 {
                match ClientOptions::new().open(&target) {
                    Ok(c) => return c,
                    Err(e) if e.raw_os_error().map(i32::cast_unsigned) == Some(ERROR_PIPE_BUSY) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(e) => panic!("unexpected dial error: {e}"),
                }
            }
            panic!("pipe remained busy");
        };
        let (mut c1, mut c2) = (dial(pipe.clone()).await, dial(pipe.clone()).await);
        let (mut r1, mut r2) = ([0u8; 4], [0u8; 4]);
        c1.write_all(b"pin1").await.unwrap();
        c2.write_all(b"pin2").await.unwrap();
        c1.read_exact(&mut r1).await.unwrap();
        c2.read_exact(&mut r2).await.unwrap();
        let (p1, p2, b1, b2) = accept_task.await.unwrap();
        let me = std::process::id();
        assert_eq!((p1, p2), (me, me));
        assert_eq!((&b1, &b2, &r1, &r2), (b"pin1", b"pin2", b"pong", b"pong"));
        let (in_job, _) = tokio::task::spawn_blocking(move || verify_peer_and_job(p1, None))
            .await
            .unwrap()
            .unwrap();
        assert!(!in_job);
    }
}
