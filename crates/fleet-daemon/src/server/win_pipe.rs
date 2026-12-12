//! Windows named-pipe listener, peer/job verification, console membership, and atomic replace.

use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

use fleet_core::win_ipc_acl::{
    OwnerOnlySd, current_user_sid_string, encode_wide_nul, verify_pipe_server_same_user,
    verify_process_same_user_access,
};
use sha2::{Digest, Sha256};
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_INVALID_HANDLE, ERROR_PIPE_BUSY,
    ERROR_SHARING_VIOLATION, GetLastError, INVALID_HANDLE_VALUE, SetLastError,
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

/// Deterministic Windows named-pipe path: `\\.\pipe\fleetd-<16-hex-sha256(sid || 0 || home)>`.
pub(crate) fn pipe_path_for_home(home: &Path) -> PathBuf {
    static SID: OnceLock<Option<String>> = OnceLock::new();
    let s = SID.get_or_init(|| current_user_sid_string().ok());
    let sid = s.as_deref().unwrap_or("unknown");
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
    h.update(sid.as_bytes());
    h.update([0]);
    h.update(norm.as_bytes());
    let n = u64::from_be_bytes(h.finalize()[..8].try_into().unwrap_or([0; 8]));
    PathBuf::from(format!(r"\\.\pipe\fleetd-{n:016x}"))
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let (mut tail, mut cur) = (Vec::new(), abs.as_path());
    loop {
        if !cur.as_os_str().is_empty()
            && let Ok(mut base) = std::fs::canonicalize(cur)
        {
            tail.into_iter().rev().for_each(|p| base.push(p));
            return base;
        }
        let (Some(name), Some(parent)) = (cur.file_name(), cur.parent()) else {
            return abs;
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
        let next = Some(mk_pipe(&pipe_name, &sd, true)?);
        Ok(Self {
            pipe_name,
            sd,
            next,
        })
    }

    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        let server = match &mut self.next {
            Some(s) => s,
            None => self.next.insert(mk_pipe(&self.pipe_name, &self.sd, false)?),
        };
        if let Err(err) = server.connect().await {
            self.next = mk_pipe(&self.pipe_name, &self.sd, false).ok();
            return Err(err);
        }
        let conn = self
            .next
            .take()
            .ok_or_else(|| io::Error::other("pipe missing"))?;
        if let Err(error) = mk_pipe(&self.pipe_name, &self.sd, false).map(|r| self.next = Some(r)) {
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
    if unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle().cast(), &raw mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pid)
}

/// Verifies `peer_pid` runs under the current user's SID and checks `agents_job` membership.
pub(super) fn verify_peer_and_job(
    peer_pid: u32,
    agents_job: Option<&OwnedHandle>,
) -> io::Result<(bool, OwnedHandle)> {
    let proc_handle = verify_process_same_user_access(peer_pid, 0x0010_1000)?;
    let Some(job) = agents_job else {
        return Ok((false, proc_handle));
    };
    let (mut in_job, p, j) = (
        0i32,
        proc_handle.as_raw_handle().cast(),
        job.as_raw_handle().cast(),
    );
    // SAFETY: Both handles are valid kernel handles and `in_job` is writable.
    if unsafe { IsProcessInJob(p, j, &raw mut in_job) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((in_job != 0, proc_handle))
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
            // SAFETY: Reads thread-local error and console window handle.
            return unsafe {
                GetLastError() == ERROR_INVALID_HANDLE && GetConsoleWindow().is_null()
            }
            .then(Vec::new);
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

/// Probes whether a same-user server owns `path`, retrying `ERROR_PIPE_BUSY` briefly and
/// failing closed with `WouldBlock` if contention prevents verifying the server SID.
pub(super) fn probe_pipe_is_live(path: &Path) -> io::Result<bool> {
    let wide = encode_wide_nul(path.as_os_str())?;
    let busy = || io::Error::new(io::ErrorKind::WouldBlock, "pipe busy; owner unverified");
    let (wp, acc) = (wide.as_ptr(), FILE_READ_ATTRIBUTES);
    let (qos, nul, z) = (
        SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
        ptr::null(),
        ptr::null_mut(),
    );
    for attempt in 0..5 {
        // SAFETY: `wp` is NUL-terminated UTF-16; `SECURITY_IDENTIFICATION` blocks impersonation.
        let raw = unsafe { CreateFileW(wp, acc, 0, nul, OPEN_EXISTING, qos, z) };
        if raw != INVALID_HANDLE_VALUE {
            // SAFETY: `CreateFileW` succeeded and returned an owned pipe handle.
            let h = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
            return verify_pipe_server_same_user(h.as_handle(), None).map(|_| true);
        }
        // SAFETY: Reads thread-local Win32 error set by `CreateFileW`.
        match unsafe { GetLastError() } {
            ERROR_FILE_NOT_FOUND => return Ok(false),
            ERROR_ACCESS_DENIED => return Err(denied("named pipe belongs to another user")),
            ERROR_PIPE_BUSY if attempt < 4 => {
                // SAFETY: `wp` is a valid NUL-terminated UTF-16 pipe name; next loop re-opens.
                let _ = unsafe { WaitNamedPipeW(wp, 20) };
            }
            ERROR_PIPE_BUSY => return Err(busy()),
            err => return Err(os_err(err)),
        }
    }
    Err(busy())
}

/// Atomically replaces `dst` with `src` using `MoveFileExW` with bounded retry.
pub(super) fn atomic_replace_file(src: &Path, dst: &Path) -> io::Result<()> {
    let (sw, dw) = (
        encode_wide_nul(src.as_os_str())?,
        encode_wide_nul(dst.as_os_str())?,
    );
    let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        if unsafe { MoveFileExW(sw.as_ptr(), dw.as_ptr(), flags) } != 0 {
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
    use io::ErrorKind as K;
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::IntoRawHandle as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

    use super::*;

    #[tokio::test]
    async fn named_pipe_path_console_exclusivity_busy_recovery_and_peer_sid() {
        let (dir, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let pipe = pipe_path_for_home(dir.path());
        let verb = PathBuf::from(format!(r"\\?\{}", dir.path().display()));
        assert_eq!(pipe, pipe_path_for_home(&verb));
        assert_ne!(pipe, pipe_path_for_home(dir_b.path()));
        let rel = Path::new("nonexistent-fleet-home-rel");
        let abs = std::env::current_dir().unwrap().join(rel);
        assert_eq!(pipe_path_for_home(rel), pipe_path_for_home(&abs));
        let ps = pipe.to_string_lossy();
        assert!(ps.starts_with(r"\\.\pipe\fleetd-") && ps.len() == 32);
        let pids = console_process_ids().expect("determinate console");
        assert!(pids.is_empty() || pids.contains(&std::process::id()));

        assert!(!probe_pipe_is_live(&pipe).unwrap());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();
        assert!(probe_pipe_is_live(&pipe).unwrap());
        let _ = listener.accept().await;
        let dup_err = WinPipeListener::bind(pipe.clone()).unwrap_err();
        assert_eq!(dup_err.kind(), K::PermissionDenied);

        let busy = ClientOptions::new().open(&pipe).unwrap();
        assert_eq!(probe_pipe_is_live(&pipe).unwrap_err().kind(), K::WouldBlock);
        let pp = pipe.clone();
        let probe = tokio::task::spawn_blocking(move || probe_pipe_is_live(&pp));
        tokio::time::sleep(Duration::from_millis(15)).await;
        drop(busy);
        let _ = listener.accept().await;
        assert!(probe.await.unwrap().unwrap());
        let _ = listener.accept().await;

        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true).truncate(true);
        let dummy = opts
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(dir.path().join("x"))
            .unwrap();
        // SAFETY: Valid overlapped handle used solely to trigger a deterministic connect error.
        let broken = unsafe { NamedPipeServer::from_raw_handle(dummy.into_raw_handle()) }.unwrap();
        let keepalive = listener.next.replace(broken);
        let acc_err = listener.accept().await.unwrap_err();
        assert!(acc_err.raw_os_error().is_some());
        drop(keepalive);

        let srv = tokio::spawn(async move {
            let mut s = listener.accept().await.unwrap();
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.unwrap();
            s.write_all(b"pong").await.unwrap();
            (pipe_client_pid(&s).unwrap(), buf)
        });
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        cli.write_all(b"ping").await.unwrap();
        let mut resp = [0u8; 4];
        cli.read_exact(&mut resp).await.unwrap();
        let (pid, got) = srv.await.unwrap();
        assert_eq!((pid, &got, &resp), (std::process::id(), b"ping", b"pong"));
        let res = tokio::task::spawn_blocking(move || verify_peer_and_job(pid, None)).await;
        assert!(!res.unwrap().unwrap().0);
    }
}
