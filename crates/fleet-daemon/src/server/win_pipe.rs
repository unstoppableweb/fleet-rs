//! Windows named-pipe listener, peer/job verification, and console membership.

use std::ffi::OsStr;
use std::io::Read as _;
use std::mem::{MaybeUninit, size_of};
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use std::{io, ptr};

use fleet_core::win_fs::{
    ChildDisposition, ChildKind, FILE_GENERIC_READ, READ_CONTROL, SHARE_ALL, open_child_no_follow,
    retry_sharing_with,
};
use fleet_core::win_ipc_acl::{OwnerOnlySd, encode_wide_nul, verify_pipe_server_same_user};
use rand::RngExt as _;
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{
    DUPLICATE_SAME_ACCESS, DuplicateHandle, ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER,
    ERROR_PIPE_BUSY, FILETIME, GENERIC_READ, GENERIC_WRITE, GetLastError, INVALID_HANDLE_VALUE,
    SetLastError, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::{
    GetLengthSid, GetTokenInformation, IsValidSid, RevertToSelf, SECURITY_ATTRIBUTES, TOKEN_QUERY,
    TOKEN_STATISTICS, TOKEN_USER, TokenStatistics, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, OPEN_EXISTING, PIPE_ACCESS_DUPLEX,
    SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT, SYNCHRONIZE,
};
use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{
    CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId, ImpersonateNamedPipeClient,
    PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES,
    PIPE_WAIT, WaitNamedPipeW,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetCurrentThread, GetProcessTimes, OpenProcess, OpenProcessToken,
    OpenThreadToken, PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
};

/// File inside `run/` persisting the home's random 128-bit Windows named-pipe path.
pub(crate) const PIPE_NAME_FILE: &str = "pipe-name";
pub(super) const PIPE_IN_BUF_SIZE: u32 = 4096;
const PIPE_PREFIX: &[u8] = br"\\.\pipe\fleetd-";

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetSystemTimePreciseAsFileTime(ft: *mut FILETIME);
}

pub(super) fn system_time_precise_filetime() -> u64 {
    let mut ft = MaybeUninit::<FILETIME>::zeroed();
    // SAFETY: `ft` is a valid writable `FILETIME`.
    unsafe { GetSystemTimePreciseAsFileTime(ft.as_mut_ptr()) };
    // SAFETY: `GetSystemTimePreciseAsFileTime` initialized `ft`.
    let ft = unsafe { ft.assume_init() };
    (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime)
}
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
fn is_access_denied(err: &io::Error) -> bool {
    err.raw_os_error() == i32::try_from(ERROR_ACCESS_DENIED).ok()
}

/// Initialization step where [`WinPipeListener::bind`] failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BindStage {
    Descriptor,
    AnchorCreate,
    AnchorSelfConnect,
    AnchorDisconnect,
    StandbyCreate,
}
/// Error returned by [`WinPipeListener::bind`], retaining the failing stage.
#[derive(Debug)]
pub(super) struct BindError(pub(super) BindStage, pub(super) io::Error);
impl BindError {
    pub(super) fn is_first_instance_denied(&self) -> bool {
        self.0 == BindStage::AnchorCreate && is_access_denied(&self.1)
    }
    #[cfg(test)]
    pub(super) fn kind(&self) -> io::ErrorKind {
        self.1.kind()
    }
}

/// Listens on a local Windows named pipe for the current user account.
///
/// `anchor` stays open in the disconnected state for the listener's lifetime,
/// keeping the pipe name and owner-only DACL pinned while standby instances
/// rotate or retry. Explicit `Drop` calls `close_handles`, dropping `standby`
/// before `anchor`.
#[derive(Debug)]
pub(super) struct WinPipeListener {
    pipe: PathBuf,
    sd: OwnerOnlySd,
    standby: Option<NamedPipeServer>,
    anchor: Option<OwnedHandle>,
}

pub(super) type BindResult = Result<WinPipeListener, BindError>;

pub(super) const CLOSE_WAIT_LIMIT: Duration = Duration::from_millis(250);

impl WinPipeListener {
    pub(super) fn bind(pipe: PathBuf) -> BindResult {
        use BindStage as S;
        let sd = OwnerOnlySd::for_user_ace("A;;GA").map_err(|e| BindError(S::Descriptor, e))?;
        let anchor = Some(bind_anchor(&pipe, &sd)?);
        let standby = Some(mk_pipe(&pipe, &sd).map_err(|e| BindError(S::StandbyCreate, e))?);
        Ok(Self {
            pipe,
            sd,
            standby,
            anchor,
        })
    }

    pub(super) fn close_handles(&mut self) {
        if let Some(s) = self.standby.take() {
            let _ = s.disconnect();
        }
        self.anchor = None;
    }

    pub(super) fn close_blocking(&mut self, poll: bool) {
        self.close_handles();
        // Skip polling when inline or unwinding so drop cannot stall shutdown/panic.
        if !poll || std::thread::panicking() {
            return;
        }
        #[cfg(test)]
        let dl = Instant::now() + tests::close_wait();
        #[cfg(not(test))]
        let dl = Instant::now() + CLOSE_WAIT_LIMIT;
        loop {
            match probe_pipe_is_live_until(&self.pipe, Some(dl)) {
                Ok(false) => return,
                Ok(true) if Instant::now() < dl => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < dl => {}
                Ok(true) => {
                    return tracing::warn!(
                        pipe = %self.pipe.display(),
                        state = "live_at_deadline",
                        "pipe still live"
                    );
                }
                Err(e) => return tracing::warn!(kind = ?e.kind(), "named pipe close probe failed"),
            }
            let rem = dl.saturating_duration_since(Instant::now());
            if !rem.is_zero() {
                std::thread::sleep(rem.min(Duration::from_millis(5)));
            }
        }
    }

    fn ensure_standby(&mut self) -> io::Result<&mut NamedPipeServer> {
        if self.standby.is_none() {
            self.standby = Some(mk_pipe(&self.pipe, &self.sd)?);
        }
        self.standby
            .as_mut()
            .ok_or_else(|| io::Error::other("no pipe"))
    }
    pub(super) async fn accept(&mut self) -> io::Result<(NamedPipeServer, u64)> {
        let srv = self.ensure_standby()?;
        if let Err(err) = srv.connect().await {
            self.standby = mk_pipe(&self.pipe, &self.sd).ok();
            return Err(err);
        }
        let accepted_at = system_time_precise_filetime();
        let conn = self
            .standby
            .take()
            .ok_or_else(|| io::Error::other("no pipe"))?;
        match mk_pipe(&self.pipe, &self.sd) {
            Ok(next) => self.standby = Some(next),
            Err(error) => tracing::debug!(%error, "deferred next named-pipe instance"),
        }
        Ok((conn, accepted_at))
    }
}

impl Drop for WinPipeListener {
    fn drop(&mut self) {
        self.close_handles();
    }
}

fn bind_anchor(pipe: &Path, sd: &OwnerOnlySd) -> Result<OwnedHandle, BindError> {
    use BindStage as S;
    let wide = encode_wide_nul(pipe.as_os_str()).map_err(|e| BindError(S::AnchorCreate, e))?;
    let mut sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: sd.raw_descriptor(),
        bInheritHandle: 0,
    };
    let open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE;
    let pipe_mode = PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS;
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` points to a valid
    // `SECURITY_ATTRIBUTES` for the synchronous `CreateNamedPipeW` call.
    let raw = unsafe {
        CreateNamedPipeW(
            wide.as_ptr(),
            open_mode,
            pipe_mode,
            PIPE_UNLIMITED_INSTANCES,
            4096,
            PIPE_IN_BUF_SIZE,
            0,
            (&raw mut sa).cast(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(BindError(S::AnchorCreate, io::Error::last_os_error()));
    }
    // SAFETY: `CreateNamedPipeW` returned a fresh valid handle.
    let anchor = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let sqos = SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION;
    // SAFETY: `wide` is NUL-terminated UTF-16; null attribute and template pointers are valid.
    let cli_raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            0,
            ptr::null(),
            OPEN_EXISTING,
            sqos,
            ptr::null_mut(),
        )
    };
    if cli_raw == INVALID_HANDLE_VALUE {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != i32::try_from(ERROR_PIPE_BUSY).ok() {
            return Err(BindError(S::AnchorSelfConnect, err));
        }
    } else {
        // SAFETY: `CreateFileW` returned a fresh valid client handle; drop closes it.
        drop(unsafe { OwnedHandle::from_raw_handle(cli_raw.cast()) });
    }
    // SAFETY: `anchor` is a valid named-pipe server handle owned by this frame.
    if unsafe { DisconnectNamedPipe(anchor.as_raw_handle().cast()) } == 0 {
        return Err(BindError(S::AnchorDisconnect, io::Error::last_os_error()));
    }
    Ok(anchor)
}

fn mk_pipe(pipe: &Path, sd: &OwnerOnlySd) -> io::Result<NamedPipeServer> {
    let mut sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: sd.raw_descriptor(),
        bInheritHandle: 0,
    };
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(false)
        .reject_remote_clients(true)
        .in_buffer_size(PIPE_IN_BUF_SIZE);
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
    pub(super) created: u64,
    pub(super) created_after_accept: bool,
}

/// Reason a Windows named-pipe peer failed identity verification.
#[derive(Debug)]
pub(super) enum PeerReject {
    PidUnavailable(io::Error),
    InvalidPid,
    AccessDenied { pid: u32, error: io::Error },
    SidMismatch,
    AuthIdMismatch,
    NotAlive,
    Io { pid: Option<u32>, error: io::Error },
}

/// Token `TokenUser` SID bytes and `TokenStatistics` `AuthenticationId` LUID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TokenIdentity {
    pub(super) sid: Vec<u8>,
    pub(super) auth_id: (u32, i32),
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

pub(super) const fn peer_created_after_accept(created: u64, accepted_at: u64) -> bool {
    created > accepted_at
}

pub(super) fn effective_job_for_peer(
    in_job: Option<bool>,
    created_after_accept: bool,
) -> Option<bool> {
    (!created_after_accept).then_some(in_job).flatten()
}

// Peer liveness and identity use the pinned kernel handle and token state.
/// Synchronously captures the peer PID and process handle at accept time.
pub(super) fn capture_peer_process(
    pipe: &NamedPipeServer,
    accepted_at: u64,
) -> Result<CapturedPeer, PeerReject> {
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
    if !handle_is_alive(handle.as_handle()) {
        return Err(PeerReject::NotAlive);
    }
    let created = process_creation_time(handle.as_handle()).map_err(|error| PeerReject::Io {
        pid: Some(pid),
        error,
    })?;
    if created == 0 {
        return Err(PeerReject::Io {
            pid: Some(pid),
            error: io::Error::other("zero process creation time"),
        });
    }
    let created_after_accept = peer_created_after_accept(created, accepted_at);
    Ok(CapturedPeer {
        pid,
        handle,
        created,
        created_after_accept,
    })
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
) -> Result<Option<bool>, PeerReject> {
    if !handle_is_alive(captured.handle.as_handle()) {
        return Err(PeerReject::NotAlive);
    }
    let io_err = |error| PeerReject::Io {
        pid: Some(captured.pid),
        error,
    };
    if process_creation_time(captured.handle.as_handle()).map_err(io_err)? != captured.created {
        return Err(io_err(io::Error::other("peer creation time mismatch")));
    }
    let own = current_process_token_identity().map_err(io_err)?;
    let pipe_tok = pipe_client_token_identity(pipe).map_err(io_err)?;
    let proc_tok = process_token_identity(captured.pid, captured.handle.as_handle())?;
    verify_token_identities(&own, &pipe_tok, &proc_tok)?;
    let in_job = process_in_job(captured.handle.as_handle(), job).map_err(io_err)?;
    if !handle_is_alive(captured.handle.as_handle()) {
        return Err(PeerReject::NotAlive);
    }
    Ok(in_job)
}

pub(super) fn verify_and_classify_peer(
    pipe: BorrowedHandle<'_>,
    cap: &CapturedPeer,
    me: u32,
    job: Option<&OwnedHandle>,
    sess: &super::peer::Sessions,
    cancel: &std::sync::atomic::AtomicBool,
) -> Result<super::peer::PeerClass, PeerReject> {
    let in_job = verify_captured_peer_binding(pipe, cap, job)?;
    if cancel.load(std::sync::atomic::Ordering::Acquire) {
        return Err(PeerReject::NotAlive);
    }
    let (pid, h) = (Some(cap.pid), Some(cap.handle.as_handle()));
    let j = effective_job_for_peer(in_job, cap.created_after_accept);
    Ok(super::peer::classify_windows_blocking(
        pid, h, me, j, sess, cancel,
    ))
}

/// Checks whether the current daemon process belongs to any Windows job object.
pub(crate) fn current_process_in_job() -> bool {
    in_job_raw(None, None).unwrap_or(false)
}
fn in_job_raw(h: Option<BorrowedHandle<'_>>, job: Option<&OwnedHandle>) -> io::Result<bool> {
    let mut v = 0i32;
    let j = job.map_or(ptr::null_mut(), |j| j.as_raw_handle().cast());
    // SAFETY: `h` or `GetCurrentProcess()` is valid; `j` is null or a valid job handle.
    let ok = unsafe {
        let p = h.map_or_else(|| GetCurrentProcess(), |h| h.as_raw_handle().cast());
        IsProcessInJob(p, j, &raw mut v)
    };
    (ok != 0)
        .then_some(v != 0)
        .ok_or_else(io::Error::last_os_error)
}

/// Checks whether process `h` belongs to `job`.
pub(super) fn process_in_job(
    h: BorrowedHandle<'_>,
    job: Option<&OwnedHandle>,
) -> io::Result<Option<bool>> {
    job.map(|j| in_job_raw(Some(h), Some(j))).transpose()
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
    probe_pipe_is_live_until(path, None)
}

fn probe_pipe_is_live_until(path: &Path, deadline: Option<Instant>) -> io::Result<bool> {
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
                let wait_ms = match deadline {
                    Some(dl) => {
                        let rem = dl.saturating_duration_since(Instant::now());
                        if rem < Duration::from_millis(1) {
                            return Err(busy());
                        }
                        u32::try_from(rem.as_millis()).unwrap_or(20).min(20)
                    }
                    None => 20,
                };
                // SAFETY: `wp` is a valid NUL-terminated UTF-16 pipe name; next loop re-opens.
                let _ = unsafe { WaitNamedPipeW(wp, wait_ms) };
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
        let keep = listener.standby.replace(brk);
        let err = listener.accept().await.unwrap_err();
        assert!(err.raw_os_error().is_some());
        drop(keep);
        let srv = tokio::spawn(async move {
            let ((mut s, _), mut buf) = (listener.accept().await.unwrap(), [0u8; 4]);
            s.read_exact(&mut buf).await.unwrap();
            let skew = capture_peer_process(&s, 1).unwrap();
            assert!(skew.created_after_accept);
            assert_eq!(
                verify_captured_peer_binding(s.as_handle(), &skew, None).unwrap(),
                None
            );
            assert!(
                !capture_peer_process(&s, u64::MAX)
                    .unwrap()
                    .created_after_accept
            );
            s.write_all(b"pong").await.unwrap();
            (pipe_client_pid(&s).unwrap(), buf, skew)
        });
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        let z_err = verify_pipe_server_same_user(cli.as_handle(), Some(0)).unwrap_err();
        assert_eq!(z_err.kind(), K::PermissionDenied);
        cli.write_all(b"ping").await.unwrap();
        let mut resp = [0u8; 4];
        cli.read_exact(&mut resp).await.unwrap();
        let (pid, got, skew) = srv.await.unwrap();
        assert_eq!((pid, &got, &resp), (std::process::id(), b"ping", b"pong"));
        let ph =
            fleet_core::win_ipc_acl::verify_process_same_user_access(pid, 0x0010_1000).unwrap();
        assert_eq!(process_in_job(ph.as_handle(), None).unwrap(), None);
        assert_eq!(
            (
                effective_job_for_peer(Some(false), skew.created_after_accept),
                effective_job_for_peer(Some(true), true),
                effective_job_for_peer(Some(false), false),
            ),
            (None, None, Some(false))
        );
        let other = pid.wrapping_add(4);
        let sessions = super::super::peer::Sessions {
            daemon: super::super::peer::DaemonSession::Leads(other),
            shared_before: Vec::new(),
            shared_unknown: false,
            me_start: 1,
            shared_console_members: Vec::new(),
            shared_console_unknown: false,
            shared_before_started: Vec::new(),
        };
        let cls = super::super::peer::classify_windows_blocking(
            Some(skew.pid),
            Some(skew.handle.as_handle()),
            other,
            effective_job_for_peer(Some(false), skew.created_after_accept),
            &sessions,
            &std::sync::atomic::AtomicBool::new(false),
        );
        assert_eq!(cls, super::super::peer::PeerClass::Uncertain);
    }

    const HELPER_ENV: &str = "FLEET_WIN_PIPE_TEST_HELPER";
    const HELPER_PIPE_ENV: &str = "FLEET_TEST_PIPE_PATH";
    const HELPER_TEST: &str = "server::win_pipe::tests::win_pipe_test_helper";

    #[test]
    fn win_pipe_test_helper() {
        use std::io::{Read as _, Write as _};
        match std::env::var(HELPER_ENV).as_deref() {
            Ok("detached-console") => {
                assert_eq!(console_process_ids(), Some(Vec::new()));
            }
            Ok("hidden-console") => {
                let pids = console_process_ids().expect("determinate console");
                assert!(pids.is_empty() || pids.contains(&std::process::id()));
            }
            Ok("connect-ping") => {
                let p = std::env::var_os(HELPER_PIPE_ENV).unwrap();
                let mut f = OpenOptions::new().read(true).write(true).open(p).unwrap();
                f.write_all(b"ping").unwrap();
                let h = f.as_raw_handle() as usize;
                let _ = writeln!(io::stdout(), "\nPIPE_HANDLE={h}");
                let _ = io::stdout().flush();
                let _ = std::io::stdin().read_to_end(&mut Vec::new());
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

        let pipe = generate_pipe_path();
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

        // Production binding checks creation-time match and real agents_job (negative + positive).
        let job = fleet_proc::create_anonymous_job().unwrap();
        let j_srv = std::sync::Arc::clone(&job);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let srv = tokio::spawn(async move {
            let (mut s, t1) = listener.accept().await.unwrap();
            assert!(listener.standby.is_some());
            let _ = ready_tx.send(());
            let mut captured = capture_peer_process(&s, t1).unwrap();
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.unwrap();
            let j1 = std::sync::Arc::clone(&j_srv);
            let in_job = tokio::task::spawn_blocking(move || {
                captured.created = captured.created.wrapping_add(1);
                assert!(verify_captured_peer_binding(s.as_handle(), &captured, Some(&j1)).is_err());
                captured.created = captured.created.wrapping_sub(1);
                verify_captured_peer_binding(s.as_handle(), &captured, Some(&j1))
            })
            .await
            .unwrap()
            .unwrap();
            let s2 = tokio::time::timeout(Duration::from_secs(10), listener.accept());
            let (mut s2, t2) = s2.await.unwrap().unwrap();
            let c2 = capture_peer_process(&s2, t2).unwrap();
            let c2_skew = capture_peer_process(&s2, 1).unwrap();
            assert!(!c2.created_after_accept && c2_skew.created_after_accept);
            let mut b2 = [0u8; 4];
            s2.read_exact(&mut b2).await.unwrap();
            let pos = tokio::task::spawn_blocking(move || {
                use super::super::peer::{DaemonSession, PeerClass as P, Sessions};
                let me = std::process::id();
                let z = std::sync::atomic::AtomicBool::new(false);
                let s = Sessions {
                    daemon: DaemonSession::Leads(me),
                    me_start: fleet_proc::process_start_time(me).unwrap(),
                    shared_before: vec![],
                    shared_unknown: false,
                    shared_console_members: vec![],
                    shared_console_unknown: false,
                    shared_before_started: vec![],
                };
                let run = |c| verify_and_classify_peer(s2.as_handle(), c, me, Some(&j_srv), &s, &z);
                assert!(matches!(run(&c2)?, P::Agent { .. }) && run(&c2_skew)? == P::Uncertain);
                verify_captured_peer_binding(s2.as_handle(), &c2, Some(&j_srv))
            })
            .await
            .unwrap()
            .unwrap();
            (buf, in_job, b2, pos)
        });
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        cli.write_all(b"ping").await.unwrap();
        ready_rx.await.unwrap();
        let sup = fleet_proc::Supervisor::with_outer_job(
            fleet_proc::SupervisorConfig::default(),
            std::sync::Arc::clone(&job),
        );
        let child = sup
            .spawn(
                fleet_proc::SpawnSpec::new(std::env::current_exe().unwrap())
                    .args(["--exact", HELPER_TEST, "--nocapture"])
                    .set_env(HELPER_ENV, "connect-ping")
                    .set_env(HELPER_PIPE_ENV, pipe.to_string_lossy().as_ref())
                    .stdout(fleet_proc::StdioMode::Null),
            )
            .unwrap();
        let (buf, in_job, b2, pos) = srv.await.unwrap();
        assert_eq!(
            (&buf, in_job, &b2, pos),
            (b"ping", Some(false), b"ping", Some(true))
        );
        drop(cli);
        child.kill_tree().unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    }

    #[tokio::test]
    async fn peer_exit_with_duplicated_handle_rejected_and_uncertain() {
        use std::io::{BufRead as _, BufReader, Write as _};
        use std::os::windows::process::CommandExt as _;
        use std::process::{Child, ChildStdin};
        use tokio::time::timeout;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        struct ChildGuard(Option<ChildStdin>, Option<Child>);
        impl ChildGuard {
            fn wait_exit(&mut self, ms: u32) -> std::process::ExitStatus {
                let (_, c) = (self.0.take(), self.1.as_mut().expect("child"));
                let h = c.as_raw_handle().cast();
                // SAFETY: `c` owns a live process handle while `self.1` holds it.
                assert_eq!(unsafe { WaitForSingleObject(h, ms) }, 0);
                self.1.take().unwrap().wait().unwrap()
            }
        }
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.take();
                let _ = self.1.take().map(|mut c| (c.kill(), c.wait()));
            }
        }

        let pipe = generate_pipe_path();
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();

        let mut child = std::process::Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", HELPER_TEST, "--nocapture"])
            .env(HELPER_ENV, "connect-ping")
            .env(HELPER_PIPE_ENV, &pipe)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
            .expect("spawn helper");
        let lim = Duration::from_secs(10);
        let mut cg = ChildGuard(child.stdin.take(), Some(child));

        let (mut server, accepted_at) = timeout(lim, listener.accept()).await.unwrap().unwrap();
        let captured = capture_peer_process(&server, accepted_at).expect("capture connecting peer");
        assert_eq!(captured.pid, cg.1.as_ref().unwrap().id());

        let mut buf = [0u8; 4];
        let rx = server.read_exact(&mut buf);
        timeout(lim, rx).await.unwrap().unwrap();
        assert_eq!(&buf, b"ping");

        let mut ls = BufReader::new(cg.1.as_mut().unwrap().stdout.take().unwrap()).lines();
        let read_h = move || {
            let h = ls.find_map(|l| l.ok()?.strip_prefix("PIPE_HANDLE=")?.parse().ok())?;
            Some((h, ls))
        };
        let tk = tokio::task::spawn_blocking(read_h);
        let (r, _out): (usize, _) = timeout(lim, tk).await.unwrap().unwrap().unwrap();
        let (mut d, f) = (ptr::null_mut(), DUPLICATE_SAME_ACCESS);
        let ch = cg.1.as_ref().unwrap().as_raw_handle().cast();
        // SAFETY: Duplicates the live helper client handle into this process.
        let ok = unsafe { DuplicateHandle(ch, r as _, GetCurrentProcess(), &raw mut d, 0, 0, f) };
        assert_ne!(ok, 0, "DuplicateHandle: {}", io::Error::last_os_error());
        // SAFETY: `d` is an owned handle returned by `DuplicateHandle`.
        let mut dup_client = unsafe { std::fs::File::from_raw_handle(d.cast()) };
        assert!(cg.wait_exit(10_000).success());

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
        let (binding, class, mut server) = tokio::task::spawn_blocking(move || {
            let bind = verify_captured_peer_binding(server.as_handle(), &captured, None);
            let cls = super::super::peer::classify_windows_blocking(
                Some(captured.pid),
                Some(captured.handle.as_handle()),
                me,
                Some(false),
                &sessions,
                &std::sync::atomic::AtomicBool::new(false),
            );
            (bind, cls, server)
        })
        .await
        .unwrap();
        assert!(matches!(binding, Err(PeerReject::NotAlive)));
        assert_eq!(class, super::super::peer::PeerClass::Uncertain);
        dup_client.write_all(b"!").unwrap();
        assert_eq!(server.read_u8().await.unwrap(), b'!');
    }

    #[cfg(feature = "live")]
    #[tokio::test]
    #[ignore = "requires FLEET_LIVE_TESTS=1, FLEET_TEST_OTHER_USER, and FLEET_TEST_OTHER_PASSWORD"]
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
        if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
            eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
            return;
        }

        let user = std::env::var("FLEET_TEST_OTHER_USER").expect("FLEET_TEST_OTHER_USER");
        let pass = std::env::var("FLEET_TEST_OTHER_PASSWORD").expect("FLEET_TEST_OTHER_PASSWORD");
        let domain = std::env::var("FLEET_TEST_OTHER_DOMAIN").unwrap_or_else(|_| ".".to_string());

        let pipe = generate_pipe_path();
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

    async fn assert_round_trip(listener: &mut WinPipeListener, pipe: &Path) {
        let mut client = ClientOptions::new().open(pipe).unwrap();
        let (mut srv, _) = listener.accept().await.unwrap();
        client.write_all(b"ok").await.unwrap();
        let mut buf = [0u8; 2];
        srv.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, *b"ok");
    }

    #[tokio::test]
    async fn listener_anchor_blocks_rival_and_does_not_listen() {
        let pipe = generate_pipe_path();
        let mut l1 = WinPipeListener::bind(pipe.clone()).unwrap();
        assert_eq!(
            WinPipeListener::bind(pipe.clone()).unwrap_err().kind(),
            K::PermissionDenied
        );
        l1.standby = None;
        assert_eq!(
            WinPipeListener::bind(pipe.clone()).unwrap_err().kind(),
            K::PermissionDenied
        );
        assert_eq!(
            ClientOptions::new().open(&pipe).unwrap_err().raw_os_error(),
            Some(231)
        );
        l1.ensure_standby().unwrap();
        assert_round_trip(&mut l1, &pipe).await;
    }

    #[tokio::test]
    async fn listener_replenishes_standby_while_duplicated_handle_is_open() {
        let pipe = generate_pipe_path();
        let mut l1 = WinPipeListener::bind(pipe.clone()).unwrap();
        let c1 = ClientOptions::new().open(&pipe).unwrap();
        let (s1, _) = l1.accept().await.unwrap();
        let dup = duplicate_pipe_handle(&s1).unwrap();
        l1.standby = None;
        drop((s1, c1));
        l1.ensure_standby().unwrap();
        assert_round_trip(&mut l1, &pipe).await;
        drop(dup);
    }

    #[tokio::test]
    async fn listener_replenishes_standby_after_cancelled_overlapped_read() {
        use std::future::Future as _;
        use std::task::{Context, Poll, Waker};

        let pipe = generate_pipe_path();
        let mut l1 = WinPipeListener::bind(pipe.clone()).unwrap();
        let c1 = ClientOptions::new().open(&pipe).unwrap();
        let (mut s1, _) = l1.accept().await.unwrap();
        let mut buf = [0u8; 8];
        {
            let mut cx = Context::from_waker(Waker::noop());
            let poll = std::pin::pin!(s1.read(&mut buf)).poll(&mut cx);
            assert!(matches!(poll, Poll::Pending));
        }
        drop(s1);
        l1.standby = None;
        l1.ensure_standby().unwrap();
        assert_round_trip(&mut l1, &pipe).await;
        drop(c1);
    }

    #[test]
    fn listener_drop_releases_pipe_name() {
        let pipe = generate_pipe_path();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let l0 = WinPipeListener::bind(pipe.clone()).unwrap();
            drop(l0);
            let mut l1 = WinPipeListener::bind(pipe.clone()).unwrap();
            let c1 = ClientOptions::new().open(&pipe).unwrap();
            let (s1, _) = l1.accept().await.unwrap();
            drop((s1, c1, l1));
        });
        drop(rt);
        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _enter = rt2.enter();
        let _rebound = WinPipeListener::bind(pipe).unwrap();
    }

    thread_local! {
        static CLOSE_WAIT: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
    }
    pub(super) fn close_wait() -> Duration {
        CLOSE_WAIT
            .with(std::cell::Cell::get)
            .unwrap_or(CLOSE_WAIT_LIMIT)
    }

    #[tokio::test]
    async fn close_blocking_disconnects_early_reader_and_warns_at_deadline() {
        let wait = Duration::from_secs(5);
        let pipe = generate_pipe_path();
        let mut l1 = WinPipeListener::bind(pipe.clone()).unwrap();
        let mut acc = Box::pin(l1.accept());
        tokio::select! {
            _ = &mut acc => panic!("accept should wait for client"),
            () = tokio::task::yield_now() => {}
        }
        let mut cli = ClientOptions::new().open(&pipe).unwrap();
        let rd = tokio::spawn(async move { cli.read(&mut [0u8; 8]).await });
        tokio::task::yield_now().await;
        drop(acc);
        let tr = l1.standby.as_ref().unwrap().try_read(&mut [0u8; 1]);
        assert!(
            matches!(tr, Err(ref e) if e.kind() == K::WouldBlock),
            "got {tr:?}"
        );
        tokio::time::timeout(
            wait,
            tokio::task::spawn_blocking(move || l1.close_blocking(true)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!probe_pipe_is_live(&pipe).unwrap());
        let r = tokio::time::timeout(Duration::from_secs(2), rd)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(r, Ok(0)) || r.is_err());

        let pipe2 = generate_pipe_path();
        let mut l2 = WinPipeListener::bind(pipe2.clone()).unwrap();
        let extra = mk_pipe(&pipe2, &l2.sd).unwrap();
        let t0 = Instant::now();
        let text = tokio::time::timeout(
            wait,
            tokio::task::spawn_blocking(move || {
                let logs = crate::secrets::log_capture::logs();
                CLOSE_WAIT.with(|c| c.set(Some(Duration::ZERO)));
                l2.close_blocking(true);
                CLOSE_WAIT.with(|c| c.set(None));
                logs.text()
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(t0.elapsed() < Duration::from_secs(1) && text.contains("live_at_deadline"));
        drop(extra);
        assert!(!probe_pipe_is_live(&pipe2).unwrap());

        let pipe3 = generate_pipe_path();
        let sd3 = OwnerOnlySd::for_user_ace("A;;GA").unwrap();
        let _srv3 = mk_pipe(&pipe3, &sd3).unwrap();
        let _cli3 = ClientOptions::new().open(&pipe3).unwrap();
        for off in [Duration::ZERO, Duration::from_micros(500)] {
            let tb = Instant::now();
            let busy_err = probe_pipe_is_live_until(&pipe3, Some(tb + off)).unwrap_err();
            assert_eq!(busy_err.kind(), K::WouldBlock);
            assert!(tb.elapsed() < Duration::from_millis(50));
        }
    }
}
