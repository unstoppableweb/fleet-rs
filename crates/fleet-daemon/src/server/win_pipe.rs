//! Windows named-pipe listener, peer/job verification, console membership, and atomic replace.

use std::mem::{MaybeUninit, size_of};
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::{io, ptr, sync::OnceLock, time::Duration};

#[cfg(test)]
use fleet_core::win_ipc_acl::verify_process_same_user_access;
use fleet_core::win_ipc_acl::{
    OwnerOnlySd, current_user_sid_string, encode_wide_nul, verify_pipe_server_same_user,
};
use sha2::{Digest, Sha256};
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{
    DUPLICATE_SAME_ACCESS, DuplicateHandle, ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER,
    FILETIME, GetLastError, INVALID_HANDLE_VALUE, SetLastError, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::{
    GetLengthSid, GetTokenInformation, IsValidSid, RevertToSelf, SECURITY_ATTRIBUTES, TOKEN_QUERY,
    TOKEN_STATISTICS, TOKEN_USER, TokenStatistics, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{CreateFileW, MoveFileExW, SYNCHRONIZE};
use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{
    GetNamedPipeClientProcessId, ImpersonateNamedPipeClient, WaitNamedPipeW,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetCurrentThread, GetProcessTimes, OpenProcess, OpenProcessToken,
    OpenThreadToken, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
};

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetSystemTimePreciseAsFileTime(ft: *mut FILETIME);
}

/// Deterministic Windows named-pipe path: `\\.\pipe\fleetd-<16-hex-sha256(sid || 0 || home)>`.
pub(crate) fn pipe_path_for_home(home: &Path) -> PathBuf {
    static SID: OnceLock<Option<String>> = OnceLock::new();
    let sid = SID
        .get_or_init(|| current_user_sid_string().ok())
        .as_deref()
        .unwrap_or("unknown");
    let norm = fleet_core::win_fs::normalize_pipe_home(home);
    let mut sha = Sha256::new();
    for chunk in [sid.as_bytes(), &[0], norm.as_bytes()] {
        sha.update(chunk);
    }
    let digest = u64::from_be_bytes(sha.finalize()[..8].try_into().unwrap_or([0; 8]));
    PathBuf::from(format!(r"\\.\pipe\fleetd-{digest:016x}"))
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

/// Process handle captured synchronously when a named-pipe client connects.
#[derive(Debug)]
pub(super) struct CapturedPeer {
    pub(super) pid: u32,
    pub(super) handle: OwnedHandle,
}

/// Reason a Windows named-pipe peer failed identity verification.
#[derive(Debug)]
pub(super) enum PeerReject {
    PidUnavailable(io::Error),
    InvalidPid,
    AccessDenied {
        pid: u32,
        error: io::Error,
    },
    SidMismatch,
    AuthIdMismatch,
    NotAlive,
    CreatedAfterAccept {
        pid: u32,
        created: u64,
        accepted: u64,
    },
    Io {
        pid: Option<u32>,
        error: io::Error,
    },
}

/// Token `TokenUser` SID bytes and `TokenStatistics` `AuthenticationId` LUID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TokenIdentity {
    pub(super) sid: Vec<u8>,
    pub(super) auth_id: (u32, i32),
}

/// Current UTC system time encoded as a 100-ns `FILETIME` `u64`.
pub(super) fn current_filetime() -> u64 {
    let mut ft = MaybeUninit::<FILETIME>::zeroed();
    // SAFETY: `ft` points to a valid local `FILETIME`.
    unsafe { GetSystemTimePreciseAsFileTime(ft.as_mut_ptr()) };
    // SAFETY: `GetSystemTimePreciseAsFileTime` initialized `ft`.
    let ft = unsafe { ft.assume_init() };
    (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime)
}

fn process_creation_time(handle: BorrowedHandle<'_>) -> io::Result<u64> {
    let mut creation = MaybeUninit::<FILETIME>::zeroed();
    let mut exit = MaybeUninit::<FILETIME>::zeroed();
    let mut kernel = MaybeUninit::<FILETIME>::zeroed();
    let mut user = MaybeUninit::<FILETIME>::zeroed();
    // SAFETY: `handle` is a valid process handle with
    // `PROCESS_QUERY_LIMITED_INFORMATION` and all four locals are writable.
    let ok = unsafe {
        GetProcessTimes(
            handle.as_raw_handle().cast(),
            creation.as_mut_ptr(),
            exit.as_mut_ptr(),
            kernel.as_mut_ptr(),
            user.as_mut_ptr(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetProcessTimes` succeeded and initialized `creation`.
    let creation = unsafe { creation.assume_init() };
    Ok((u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime))
}

/// Returns whether the process pinned by `handle` is still alive.
pub(super) fn handle_is_alive(handle: BorrowedHandle<'_>) -> bool {
    // SAFETY: `handle` is a valid process handle opened with `SYNCHRONIZE`.
    unsafe { WaitForSingleObject(handle.as_raw_handle().cast(), 0) == WAIT_TIMEOUT }
}

fn check_creation_time(pid: u32, created: u64, accepted: u64) -> Result<(), PeerReject> {
    if created == 0 {
        return Err(PeerReject::Io {
            pid: Some(pid),
            error: io::Error::other("zero process creation time"),
        });
    }
    if created > accepted {
        return Err(PeerReject::CreatedAfterAccept {
            pid,
            created,
            accepted,
        });
    }
    Ok(())
}

/// Synchronously captures the peer PID and process handle at accept time.
pub(super) fn capture_peer_process(pipe: &NamedPipeServer) -> Result<CapturedPeer, PeerReject> {
    let accepted_at = current_filetime();
    let pid = pipe_client_pid(pipe).map_err(PeerReject::PidUnavailable)?;
    if pid == 0 {
        return Err(PeerReject::InvalidPid);
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        let error = io::Error::last_os_error();
        return Err(
            if error.raw_os_error() == i32::try_from(ERROR_ACCESS_DENIED).ok() {
                PeerReject::AccessDenied { pid, error }
            } else {
                PeerReject::Io {
                    pid: Some(pid),
                    error,
                }
            },
        );
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let created = process_creation_time(handle.as_handle()).map_err(|error| PeerReject::Io {
        pid: Some(pid),
        error,
    })?;
    check_creation_time(pid, created, accepted_at)?;
    Ok(CapturedPeer { pid, handle })
}

pub(super) fn read_token_identity(token: BorrowedHandle<'_>) -> io::Result<TokenIdentity> {
    let th = token.as_raw_handle().cast();
    let mut words: Vec<usize> = vec![0; 32];
    let mut got = 0u32;
    for attempt in 0..2 {
        let cap = u32::try_from(words.len().saturating_mul(size_of::<usize>())).unwrap_or(u32::MAX);
        // SAFETY: `th` is a valid token handle with `TOKEN_QUERY`; `words` is
        // pointer-aligned and writable for `cap` bytes.
        let ok = unsafe {
            GetTokenInformation(th, TokenUser, words.as_mut_ptr().cast(), cap, &raw mut got)
        };
        if ok != 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if attempt == 0 && err.raw_os_error() == i32::try_from(ERROR_INSUFFICIENT_BUFFER).ok() {
            let needed = usize::try_from(got).unwrap_or(0);
            if needed == 0 || needed > 65_536 {
                return Err(io::Error::other("unexpected TOKEN_USER buffer size"));
            }
            words.resize(needed.div_ceil(size_of::<usize>()), 0);
            continue;
        }
        return Err(err);
    }
    let got_len = usize::try_from(got).unwrap_or(0);
    let buf_bytes = words.len().saturating_mul(size_of::<usize>());
    if got_len < size_of::<TOKEN_USER>() || got_len > buf_bytes {
        return Err(io::Error::other("invalid TOKEN_USER length"));
    }
    // SAFETY: `words` is pointer-aligned and initialized for at least `size_of::<TOKEN_USER>()` bytes.
    let sid_ptr = unsafe { (*words.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    // SAFETY: Checks non-null and SID validity inside `words`.
    if sid_ptr.is_null() || unsafe { IsValidSid(sid_ptr) } == 0 {
        return Err(io::Error::other("invalid TOKEN_USER SID"));
    }
    // SAFETY: `IsValidSid(sid_ptr)` succeeded.
    let sid_len = usize::try_from(unsafe { GetLengthSid(sid_ptr) }).unwrap_or(0);
    let buf_start = words.as_ptr() as usize;
    let buf_end = buf_start.saturating_add(got_len);
    let sid_addr = sid_ptr as usize;
    let Some(sid_end) = sid_addr.checked_add(sid_len) else {
        return Err(io::Error::other("SID length overflow"));
    };
    if sid_len == 0 || sid_addr < buf_start || sid_end > buf_end {
        return Err(io::Error::other("TOKEN_USER SID out of bounds"));
    }
    // SAFETY: `[sid_ptr, sid_ptr + sid_len)` lies inside `words[..got_len]`.
    let sid = unsafe { std::slice::from_raw_parts(sid_ptr.cast::<u8>(), sid_len) }.to_vec();

    let mut stats = MaybeUninit::<TOKEN_STATISTICS>::zeroed();
    let stats_cap = u32::try_from(size_of::<TOKEN_STATISTICS>()).unwrap_or(0);
    let mut stats_got = 0u32;
    // SAFETY: `th` is a valid token handle with `TOKEN_QUERY` and `stats` is writable.
    let ok = unsafe {
        GetTokenInformation(
            th,
            TokenStatistics,
            stats.as_mut_ptr().cast(),
            stats_cap,
            &raw mut stats_got,
        )
    };
    if ok == 0 || usize::try_from(stats_got).unwrap_or(0) < size_of::<TOKEN_STATISTICS>() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetTokenInformation(TokenStatistics)` succeeded and filled `stats`.
    let stats = unsafe { stats.assume_init() };
    let auth_id = (
        stats.AuthenticationId.LowPart,
        stats.AuthenticationId.HighPart,
    );
    Ok(TokenIdentity { sid, auth_id })
}

pub(super) fn current_process_token_identity() -> io::Result<TokenIdentity> {
    let mut raw = ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns the process pseudo-handle (`TOKEN_QUERY`).
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut raw) };
    if ok == 0 || raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    read_token_identity(tok.as_handle())
}

pub(super) fn process_token_identity(
    pid: u32,
    process: BorrowedHandle<'_>,
) -> Result<TokenIdentity, PeerReject> {
    let mut raw = ptr::null_mut();
    // SAFETY: `process` is a valid process handle (`TOKEN_QUERY`).
    let ok = unsafe { OpenProcessToken(process.as_raw_handle().cast(), TOKEN_QUERY, &raw mut raw) };
    if ok == 0 || raw.is_null() {
        let error = io::Error::last_os_error();
        return Err(
            if error.raw_os_error() == i32::try_from(ERROR_ACCESS_DENIED).ok() {
                PeerReject::AccessDenied { pid, error }
            } else {
                PeerReject::Io {
                    pid: Some(pid),
                    error,
                }
            },
        );
    }
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    read_token_identity(tok.as_handle()).map_err(|error| PeerReject::Io {
        pid: Some(pid),
        error,
    })
}

struct ImpersonationGuard;

impl Drop for ImpersonationGuard {
    fn drop(&mut self) {
        // SAFETY: Reverts active thread impersonation; aborts if revert fails.
        if unsafe { RevertToSelf() } == 0 {
            std::process::abort();
        }
    }
}

/// Duplicates a named-pipe server handle for safe ownership on a blocking thread.
pub(super) fn duplicate_pipe_handle(pipe: &NamedPipeServer) -> io::Result<OwnedHandle> {
    let mut dup = ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns the process pseudo-handle and `pipe` is a valid handle.
    let ok = unsafe {
        let cur = GetCurrentProcess();
        DuplicateHandle(
            cur,
            pipe.as_raw_handle().cast(),
            cur,
            &raw mut dup,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if ok == 0 || dup.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `DuplicateHandle` succeeded and returned a fresh owned handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(dup.cast()) })
}

/// Reads the pipe client's `TokenUser` SID and `AuthenticationId` via `ImpersonateNamedPipeClient`.
pub(super) fn pipe_client_token_identity(pipe: BorrowedHandle<'_>) -> io::Result<TokenIdentity> {
    let tok = {
        // SAFETY: `pipe` is a valid connected named-pipe handle after a client read.
        if unsafe { ImpersonateNamedPipeClient(pipe.as_raw_handle().cast()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let _revert = ImpersonationGuard;
        let mut raw = ptr::null_mut();
        // SAFETY: `GetCurrentThread` is the thread pseudo-handle; `open_as_self = 1`
        // opens the impersonation token using this process's own token.
        let ok = unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &raw mut raw) };
        if ok == 0 || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `OpenThreadToken` succeeded and returned an owned token handle.
        unsafe { OwnedHandle::from_raw_handle(raw.cast()) }
    };
    read_token_identity(tok.as_handle())
}

pub(super) fn verify_token_identities(
    own: &TokenIdentity,
    pipe: &TokenIdentity,
    proc: &TokenIdentity,
) -> Result<(), PeerReject> {
    if pipe.sid != own.sid || proc.sid != own.sid {
        return Err(PeerReject::SidMismatch);
    }
    if pipe.auth_id != proc.auth_id {
        return Err(PeerReject::AuthIdMismatch);
    }
    Ok(())
}

/// Verifies `captured` is alive, matches `pipe`'s token SID and `AuthenticationId`, and checks job membership.
pub(super) fn verify_captured_peer_binding(
    pipe: BorrowedHandle<'_>,
    captured: &CapturedPeer,
    job: Option<&OwnedHandle>,
) -> Result<bool, PeerReject> {
    if !handle_is_alive(captured.handle.as_handle()) {
        return Err(PeerReject::NotAlive);
    }
    let io_err = |error| PeerReject::Io {
        pid: Some(captured.pid),
        error,
    };
    let own = current_process_token_identity().map_err(io_err)?;
    let pipe_tok = pipe_client_token_identity(pipe).map_err(io_err)?;
    let proc_tok = process_token_identity(captured.pid, captured.handle.as_handle())?;
    verify_token_identities(&own, &pipe_tok, &proc_tok)?;
    let in_job = match job {
        None => false,
        Some(job) => {
            let mut flag = 0i32;
            // SAFETY: Both handles are valid kernel handles and `flag` is writable.
            let ok = unsafe {
                IsProcessInJob(
                    captured.handle.as_raw_handle().cast(),
                    job.as_raw_handle().cast(),
                    &raw mut flag,
                )
            };
            if ok == 0 {
                return Err(io_err(io::Error::last_os_error()));
            }
            flag != 0
        }
    };
    if !handle_is_alive(captured.handle.as_handle()) {
        return Err(PeerReject::NotAlive);
    }
    Ok(in_job)
}

/// Verifies `peer_pid` runs under the current user's SID and checks `agents_job` membership.
#[cfg(test)]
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
            // SAFETY: Reads thread-local error (`0` or `ERROR_INVALID_HANDLE` = 6) and console attachment.
            return unsafe {
                let err = GetLastError();
                (err == 0 || err == 6) && GetConsoleWindow().is_null()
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
/// Atomically replaces `dst` with `src` using `MoveFileExW` with bounded retry.
pub(super) fn atomic_replace_file(src: &Path, dst: &Path) -> io::Result<()> {
    let enc = |p: &Path| encode_wide_nul(p.as_os_str());
    let (sw, dw) = (enc(src)?, enc(dst)?);
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 (`REPLACE_EXISTING | WRITE_THROUGH` = 9).
        if unsafe { MoveFileExW(sw.as_ptr(), dw.as_ptr(), 9) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if attempt < 9 && matches!(err.raw_os_error(), Some(5 | 32)) {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("atomic replace retries exhausted"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use io::ErrorKind as K;
    use std::fs::OpenOptions;
    use std::os::windows::{fs::OpenOptionsExt as _, io::IntoRawHandle as _};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    #[tokio::test]
    async fn named_pipe_path_console_exclusivity_busy_recovery_and_peer_sid() {
        let (dir, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let pipe = pipe_path_for_home(dir.path());
        let verb = PathBuf::from(format!(r"\\?\{}", dir.path().display()));
        assert_eq!(pipe, pipe_path_for_home(&verb));
        assert_ne!(pipe, pipe_path_for_home(dir_b.path()));
        assert_eq!(
            Some(pipe.clone()),
            fleet_core::win_fs::home_pipe_path(dir.path())
        );
        let missing = dir.path().join("missing-leaf");
        assert_eq!(
            Some(pipe_path_for_home(&missing)),
            fleet_core::win_fs::home_pipe_path(&missing)
        );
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
        let dup = WinPipeListener::bind(pipe.clone()).unwrap_err();
        assert_eq!(dup.kind(), K::PermissionDenied);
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
        assert_eq!(z_err.kind(), K::InvalidData);
        cli.write_all(b"ping").await.unwrap();
        let mut resp = [0u8; 4];
        cli.read_exact(&mut resp).await.unwrap();
        let (pid, got) = srv.await.unwrap();
        assert_eq!((pid, &got, &resp), (std::process::id(), b"ping", b"pong"));
        let res = tokio::task::spawn_blocking(move || verify_peer_and_job(pid, None)).await;
        assert!(!res.unwrap().unwrap().0);
    }

    const HELPER_ENV: &str = "FLEET_WIN_PIPE_TEST_HELPER";
    const HELPER_PIPE_ENV: &str = "FLEET_TEST_PIPE_PATH";
    const HELPER_TEST: &str = "server::win_pipe::tests::win_pipe_test_helper";

    #[test]
    fn win_pipe_test_helper() {
        use std::io::{Read as _, Write as _};
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        match std::env::var(HELPER_ENV).as_deref() {
            Ok("detached-console") => {
                assert_eq!(console_process_ids(), Some(Vec::new()));
            }
            Ok("hidden-console") => {
                let pids = console_process_ids().expect("determinate console");
                assert!(pids.is_empty() || pids.contains(&std::process::id()));
            }
            Ok("hold-pipe-until-eof") => {
                let mut buf = Vec::new();
                let _ = std::io::stdin().read_to_end(&mut buf);
            }
            Ok("connect-and-dup-exit") => {
                let pipe_path = std::env::var_os(HELPER_PIPE_ENV).expect("pipe path");
                let mut pipe_file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&pipe_path)
                    .expect("open pipe");
                pipe_file.write_all(b"hi!!").expect("write bytes");
                pipe_file.flush().expect("flush");
                let gc = std::process::Command::new(std::env::current_exe().expect("current_exe"))
                    .args(["--exact", HELPER_TEST, "--nocapture"])
                    .env(HELPER_ENV, "hold-pipe-until-eof")
                    .stdin(std::process::Stdio::inherit())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::from(pipe_file))
                    .creation_flags(CREATE_NO_WINDOW)
                    .spawn()
                    .expect("spawn pipe holder");
                let mut out = std::io::stdout().lock();
                writeln!(out, "HOLDER_PID={}", gc.id()).expect("write pid");
                out.flush().expect("flush stdout");
                std::process::exit(0);
            }
            Ok("probe-open") => {
                let pipe_path = std::env::var_os(HELPER_PIPE_ENV).expect("pipe path");
                let wide = encode_wide_nul(&pipe_path).expect("wide path");
                // SAFETY: `wide` is NUL-terminated UTF-16 (`GENERIC_READ | GENERIC_WRITE`, `OPEN_EXISTING`).
                let raw = unsafe {
                    CreateFileW(
                        wide.as_ptr(),
                        0xC000_0000,
                        0,
                        ptr::null(),
                        3,
                        0,
                        ptr::null_mut(),
                    )
                };
                if raw != INVALID_HANDLE_VALUE {
                    // SAFETY: `CreateFileW` returned a valid owned handle.
                    let _h = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
                    std::process::exit(0);
                }
                // SAFETY: Reads Win32 error code from `CreateFileW`.
                let code = i32::try_from(unsafe { GetLastError() }).unwrap_or(1);
                std::process::exit(code);
            }
            _ => {}
        }
    }

    #[test]
    fn detached_process_console_ids_are_empty() {
        use std::os::windows::process::CommandExt as _;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let exe = std::env::current_exe().expect("current_exe");

        let detached = std::process::Command::new(&exe)
            .args(["--exact", HELPER_TEST])
            .env(HELPER_ENV, "detached-console")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(DETACHED_PROCESS)
            .status()
            .expect("run detached helper");
        assert!(detached.success());

        let hidden = std::process::Command::new(&exe)
            .args(["--exact", HELPER_TEST])
            .env(HELPER_ENV, "hidden-console")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .expect("run hidden-console helper");
        assert!(hidden.success());
    }

    #[tokio::test]
    async fn anonymous_token_dacl_denial_and_sid_mismatch_rejection() {
        use windows_sys::Win32::Foundation::HANDLE;
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn ImpersonateAnonymousToken(thread: HANDLE) -> i32;
        }

        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();

        // Isolate anonymous impersonation on a dedicated OS thread with an RAII revert guard.
        let pipe_for_anon = pipe.clone();
        let anon_id = std::thread::spawn(move || {
            // SAFETY: `GetCurrentThread` is the current thread pseudo-handle.
            assert_ne!(unsafe { ImpersonateAnonymousToken(GetCurrentThread()) }, 0);
            let _revert = ImpersonationGuard;
            let mut raw = ptr::null_mut();
            // SAFETY: Opens the active anonymous impersonation token (`open_as_self = 1`).
            let ok = unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &raw mut raw) };
            assert!(ok != 0 && !raw.is_null());
            // SAFETY: `OpenThreadToken` succeeded and returned an owned handle.
            let tok = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
            let anon = read_token_identity(tok.as_handle()).expect("read anonymous token");

            // S-1-5-7 (ANONYMOUS LOGON): rev=1, count=1, authority=5, subauth=7.
            assert_eq!(anon.sid, vec![1, 1, 0, 0, 0, 0, 0, 5, 7, 0, 0, 0]);

            let err = ClientOptions::new().open(&pipe_for_anon).unwrap_err();
            assert_eq!(err.kind(), K::PermissionDenied);
            assert_eq!(err.raw_os_error(), Some(5));
            anon
        })
        .join()
        .expect("anonymous thread");

        let own_id = current_process_token_identity().expect("own token identity");
        assert_ne!(own_id.sid, anon_id.sid);
        assert!(matches!(
            verify_token_identities(&own_id, &anon_id, &own_id),
            Err(PeerReject::SidMismatch)
        ));
        assert!(matches!(
            verify_token_identities(&own_id, &own_id, &anon_id),
            Err(PeerReject::SidMismatch)
        ));
        let other_auth = TokenIdentity {
            sid: own_id.sid.clone(),
            auth_id: (own_id.auth_id.0.wrapping_add(1), own_id.auth_id.1),
        };
        assert!(matches!(
            verify_token_identities(&own_id, &other_auth, &own_id),
            Err(PeerReject::AuthIdMismatch)
        ));
        assert!(verify_token_identities(&own_id, &own_id, &own_id).is_ok());
        assert!(matches!(
            check_creation_time(42, 200, 100),
            Err(PeerReject::CreatedAfterAccept {
                pid: 42,
                created: 200,
                accepted: 100
            })
        ));
        assert!(check_creation_time(42, 100, 100).is_ok());

        // Same-user live capture and ImpersonateNamedPipeClient token-binding round-trip.
        let srv = tokio::spawn(async move {
            let mut s = listener.accept().await.unwrap();
            let captured = capture_peer_process(&s).unwrap();
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.unwrap();
            let in_job = tokio::task::spawn_blocking(move || {
                verify_captured_peer_binding(s.as_handle(), &captured, None)
            })
            .await
            .unwrap()
            .unwrap();
            (buf, in_job)
        });
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        cli.write_all(b"ping").await.unwrap();
        let (buf, in_job) = srv.await.unwrap();
        assert_eq!((&buf, in_job), (b"ping", false));
    }

    #[tokio::test]
    async fn peer_exit_with_duplicated_handle_rejected_and_uncertain() {
        use std::io::{BufRead as _, BufReader};
        use std::os::windows::process::CommandExt as _;
        use windows_sys::Win32::System::Threading::TerminateProcess;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();

        let mut child = std::process::Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", HELPER_TEST, "--nocapture"])
            .env(HELPER_ENV, "connect-and-dup-exit")
            .env(HELPER_PIPE_ENV, &pipe)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .expect("spawn helper");
        let child_stdin = child.stdin.take().expect("child stdin");
        let child_stdout = child.stdout.take().expect("child stdout");

        let mut server = listener.accept().await.unwrap();
        let captured = capture_peer_process(&server).expect("capture connecting peer");
        assert_eq!(captured.pid, child.id());

        let gc_pid: u32 = BufReader::new(child_stdout)
            .lines()
            .map_while(Result::ok)
            .find_map(|line| {
                line.strip_prefix("HOLDER_PID=")
                    .and_then(|s| s.trim().parse().ok())
            })
            .expect("read holder pid");

        let status = child.wait().expect("wait connecting child");
        assert!(status.success());
        drop(child);

        let mut buf = [0u8; 4];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi!!");

        let me = std::process::id();
        let me_start = fleet_proc::process_start_time(me).unwrap();
        let sessions = super::super::peer::Sessions {
            daemon: super::super::peer::DaemonSession::Leads(me),
            shared_before: Vec::new(),
            shared_unknown: false,
            me_start,
            shared_console_members: Vec::new(),
            shared_console_unknown: false,
            shared_before_started: Vec::new(),
        };
        let (binding, class) = tokio::task::spawn_blocking(move || {
            let bind = verify_captured_peer_binding(server.as_handle(), &captured, None);
            let cls = super::super::peer::classify_windows_blocking(
                Some(captured.pid),
                Some(captured.handle.as_handle()),
                me,
                false,
                &sessions,
            );
            (bind, cls)
        })
        .await
        .unwrap();
        assert!(matches!(binding, Err(PeerReject::NotAlive)));
        assert_eq!(class, super::super::peer::PeerClass::Uncertain);

        // SAFETY: Opens grandchild handle for clean wait/termination after closing stdin.
        let raw_gc = unsafe { OpenProcess(SYNCHRONIZE | 0x0001, 0, gc_pid) };
        drop(child_stdin);
        if !raw_gc.is_null() {
            // SAFETY: `raw_gc` is non-null and owned.
            let gc_handle = unsafe { OwnedHandle::from_raw_handle(raw_gc.cast()) };
            // SAFETY: Waits for grandchild to exit on stdin EOF.
            let wait = unsafe { WaitForSingleObject(gc_handle.as_raw_handle().cast(), 5_000) };
            if wait != 0 {
                // SAFETY: Fallback termination if grandchild did not exit.
                let _ = unsafe { TerminateProcess(gc_handle.as_raw_handle().cast(), 1) };
                // SAFETY: Waits for termination completion.
                let _ = unsafe { WaitForSingleObject(gc_handle.as_raw_handle().cast(), 5_000) };
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires FLEET_TEST_OTHER_USER and FLEET_TEST_OTHER_PASSWORD"]
    async fn two_account_pipe_rejected() {
        use std::ffi::{OsStr, c_void};
        use std::os::windows::ffi::OsStrExt as _;
        use windows_sys::Win32::System::Threading::{
            CREATE_NO_WINDOW, CREATE_UNICODE_ENVIRONMENT, GetExitCodeProcess, PROCESS_INFORMATION,
            STARTUPINFOW,
        };
        const LOGON_WITH_PROFILE: u32 = 1;
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn CreateProcessWithLogonW(
                username: *const u16,
                domain: *const u16,
                password: *const u16,
                logon_flags: u32,
                application_name: *const u16,
                command_line: *mut u16,
                creation_flags: u32,
                environment: *const c_void,
                current_directory: *const u16,
                startup_info: *const STARTUPINFOW,
                process_info: *mut PROCESS_INFORMATION,
            ) -> i32;
        }

        let user = std::env::var("FLEET_TEST_OTHER_USER").expect("FLEET_TEST_OTHER_USER");
        let pass = std::env::var("FLEET_TEST_OTHER_PASSWORD").expect("FLEET_TEST_OTHER_PASSWORD");
        let domain = std::env::var("FLEET_TEST_OTHER_DOMAIN").unwrap_or_else(|_| ".".to_string());

        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        let _listener = WinPipeListener::bind(pipe.clone()).unwrap();

        let exe = std::env::current_exe().expect("current_exe");
        let cmd = format!("\"{}\" --exact {HELPER_TEST}", exe.display());
        let mut cmd_w = encode_wide_nul(OsStr::new(&cmd)).unwrap();
        let user_w = encode_wide_nul(OsStr::new(&user)).unwrap();
        let domain_w = encode_wide_nul(OsStr::new(&domain)).unwrap();
        let pass_w = encode_wide_nul(OsStr::new(&pass)).unwrap();

        let mut env_pairs = vec![
            format!("{HELPER_ENV}=probe-open"),
            format!("{HELPER_PIPE_ENV}={}", pipe.display()),
        ];
        if let Ok(sysroot) = std::env::var("SYSTEMROOT") {
            env_pairs.push(format!("SYSTEMROOT={sysroot}"));
        }
        env_pairs.sort_by_key(|entry| entry.to_ascii_uppercase());
        let mut env_block: Vec<u16> = Vec::new();
        for entry in env_pairs {
            env_block.extend(OsStr::new(&entry).encode_wide());
            env_block.push(0);
        }
        env_block.push(0);

        let si = STARTUPINFOW {
            cb: u32::try_from(size_of::<STARTUPINFOW>()).unwrap(),
            ..Default::default()
        };
        let mut pi = PROCESS_INFORMATION::default();
        // SAFETY: All strings, environment block, and structs are valid and NUL-terminated.
        let ok = unsafe {
            CreateProcessWithLogonW(
                user_w.as_ptr(),
                domain_w.as_ptr(),
                pass_w.as_ptr(),
                LOGON_WITH_PROFILE,
                ptr::null(),
                cmd_w.as_mut_ptr(),
                CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT,
                env_block.as_ptr().cast(),
                ptr::null(),
                &raw const si,
                &raw mut pi,
            )
        };
        assert_ne!(
            ok,
            0,
            "CreateProcessWithLogonW failed: {}",
            io::Error::last_os_error()
        );
        // SAFETY: `CreateProcessWithLogonW` succeeded and returned owned process and thread handles.
        let proc_h = unsafe { OwnedHandle::from_raw_handle(pi.hProcess.cast()) };
        // SAFETY: `pi.hThread` is owned and closed on drop.
        let _thread_h = unsafe { OwnedHandle::from_raw_handle(pi.hThread.cast()) };

        // SAFETY: Waits for the other-user helper to finish probing the pipe.
        let wait = unsafe { WaitForSingleObject(proc_h.as_raw_handle().cast(), 15_000) };
        assert_eq!(wait, 0);
        let mut exit_code = 0u32;
        // SAFETY: Reads exit status from the exited helper process.
        let exit_ok =
            unsafe { GetExitCodeProcess(proc_h.as_raw_handle().cast(), &raw mut exit_code) };
        assert_ne!(exit_ok, 0);
        assert_eq!(exit_code, ERROR_ACCESS_DENIED);
    }
}
