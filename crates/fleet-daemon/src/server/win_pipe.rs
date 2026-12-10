//! Windows named-pipe listener, owner-only SID DACL, peer verification, and
//! atomic file replacement for `fleetd`.

use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::mem::size_of;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

use sha2::{Digest, Sha256};
#[cfg(test)]
use tokio::net::windows::named_pipe::ClientOptions;
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER, ERROR_SHARING_VIOLATION,
    GetLastError, HANDLE, HLOCAL, LocalFree,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows_sys::Win32::Security::{
    EqualSid, GetTokenInformation, PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES, TOKEN_OWNER,
    TOKEN_QUERY, TOKEN_USER, TokenOwner, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
};
use windows_sys::Win32::System::Console::GetConsoleProcessList;
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{GetNamedPipeClientProcessId, WaitNamedPipeW};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_NAME_WIN32,
    PROCESS_QUERY_LIMITED_INFORMATION, QueryFullProcessImageNameW,
};

/// Owned buffer storing a Win32 `TOKEN_USER` structure and its trailing SID.
pub(crate) struct UserSid {
    buf: Vec<usize>,
}

impl UserSid {
    fn from_token(token: BorrowedHandle<'_>) -> io::Result<Self> {
        let mut needed: u32 = 0;
        // SAFETY: Querying the required byte count with a null buffer.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                ptr::null_mut(),
                0,
                &raw mut needed,
            )
        };
        if ok == 0 {
            // SAFETY: Reads thread-local Win32 error set by `GetTokenInformation`.
            let err = unsafe { GetLastError() };
            if err != ERROR_INSUFFICIENT_BUFFER {
                return Err(io::Error::from_raw_os_error(
                    i32::try_from(err).unwrap_or(0),
                ));
            }
        }
        let needed_usize =
            usize::try_from(needed).map_err(|_| io::Error::other("token user size overflow"))?;
        if needed_usize < size_of::<TOKEN_USER>() {
            return Err(io::Error::other("token user buffer too small"));
        }
        let words = needed_usize.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let buf_len = u32::try_from(words * size_of::<usize>())
            .map_err(|_| io::Error::other("token user buffer length overflow"))?;
        let mut actual: u32 = 0;
        // SAFETY: `buf` is properly aligned for `TOKEN_USER` and writable for
        // `buf_len` bytes.
        let ok = unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                buf.as_mut_ptr().cast(),
                buf_len,
                &raw mut actual,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        if usize::try_from(actual).unwrap_or(0) < size_of::<TOKEN_USER>() {
            return Err(io::Error::other("short TOKEN_USER response"));
        }
        Ok(Self { buf })
    }

    pub(crate) fn psid(&self) -> PSID {
        // SAFETY: `self.buf` is aligned to `align_of::<usize>()` and holds an
        // initialized `TOKEN_USER` whose `User.Sid` points inside `self.buf`.
        let user = unsafe { &*self.buf.as_ptr().cast::<TOKEN_USER>() };
        user.User.Sid
    }

    pub(super) fn equals(&self, other: &Self) -> bool {
        // SAFETY: Both `PSID` pointers remain valid for the duration of the call.
        unsafe { EqualSid(self.psid(), other.psid()) != 0 }
    }

    pub(crate) fn to_sid_string(&self) -> io::Result<String> {
        let mut wide_ptr: *mut u16 = ptr::null_mut();
        // SAFETY: `self.psid()` is a valid SID; Windows allocates `wide_ptr`
        // via `LocalAlloc` which we free with `LocalMem`.
        let ok = unsafe { ConvertSidToStringSidW(self.psid(), &raw mut wide_ptr) };
        if ok == 0 || wide_ptr.is_null() {
            return Err(io::Error::last_os_error());
        }
        let _guard = LocalMem(wide_ptr.cast());
        let mut len = 0usize;
        // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
        while unsafe { *wide_ptr.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: `wide_ptr` points to `len` initialized `u16` code units.
        let slice = unsafe { std::slice::from_raw_parts(wide_ptr, len) };
        Ok(String::from_utf16_lossy(slice))
    }
}

/// RAII wrapper for memory allocated by Win32 `LocalAlloc` (freed with `LocalFree`).
pub(crate) struct LocalMem(pub(crate) HLOCAL);

impl Drop for LocalMem {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by a Win32 API requiring `LocalFree`.
            unsafe { LocalFree(self.0) };
            self.0 = ptr::null_mut();
        }
    }
}

/// Returns the `TokenUser` SID of the current process.
pub(crate) fn current_user_sid() -> io::Result<UserSid> {
    let mut raw_token: HANDLE = ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process;
    // `raw_token` is a valid local receiving an owned token handle.
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut raw_token) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned a fresh owned handle.
    let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };
    UserSid::from_token(token.as_handle())
}

/// Owned buffer storing a Win32 `TOKEN_OWNER` structure and its trailing SID.
pub(crate) struct OwnerSid(Vec<usize>);

impl OwnerSid {
    pub(crate) fn psid(&self) -> PSID {
        // SAFETY: `self.0` holds an initialized `TOKEN_OWNER` with a non-null `Owner`.
        unsafe { (*self.0.as_ptr().cast::<TOKEN_OWNER>()).Owner }
    }
}

/// Returns the `TokenOwner` SID of the current process (filesystem checks only;
/// named-pipe peer authentication remains `TokenUser`-only).
pub(crate) fn current_owner_sid() -> io::Result<OwnerSid> {
    let mut raw: HANDLE = ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut raw) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    let tok = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let (h, mut need) = (tok.as_raw_handle().cast(), 0u32);
    // SAFETY: Querying required byte length with a null buffer.
    if unsafe { GetTokenInformation(h, TokenOwner, ptr::null_mut(), 0, &raw mut need) } == 0 {
        // SAFETY: Reads thread-local Win32 error set by `GetTokenInformation`.
        let err = unsafe { GetLastError() };
        if err != ERROR_INSUFFICIENT_BUFFER {
            return Err(io::Error::from_raw_os_error(
                i32::try_from(err).unwrap_or(0),
            ));
        }
    }
    let min = size_of::<TOKEN_OWNER>();
    let n = usize::try_from(need).map_err(|_| io::Error::other("token owner overflow"))?;
    if n < min {
        return Err(io::Error::other("token owner buffer too small"));
    }
    let mut buf = vec![0usize; n.div_ceil(size_of::<usize>())];
    let len =
        u32::try_from(buf.len() * size_of::<usize>()).map_err(|_| io::Error::other("overflow"))?;
    let mut got = 0u32;
    // SAFETY: `buf` is aligned for `TOKEN_OWNER` and writable for `len` bytes.
    if unsafe { GetTokenInformation(h, TokenOwner, buf.as_mut_ptr().cast(), len, &raw mut got) }
        == 0
    {
        return Err(io::Error::last_os_error());
    }
    if usize::try_from(got).unwrap_or(0) < min {
        return Err(io::Error::other("short TOKEN_OWNER response"));
    }
    // SAFETY: `got >= size_of::<TOKEN_OWNER>()` and `buf` is aligned for `TOKEN_OWNER`.
    let owner = unsafe { (*buf.as_ptr().cast::<TOKEN_OWNER>()).Owner };
    if owner.is_null() {
        return Err(io::Error::other("null TOKEN_OWNER SID"));
    }
    Ok(OwnerSid(buf))
}

fn process_user_sid(process: BorrowedHandle<'_>) -> io::Result<UserSid> {
    let mut raw_token: HANDLE = ptr::null_mut();
    // SAFETY: `process` is a valid handle opened with
    // `PROCESS_QUERY_LIMITED_INFORMATION`.
    let ok = unsafe {
        OpenProcessToken(
            process.as_raw_handle().cast(),
            TOKEN_QUERY,
            &raw mut raw_token,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned a fresh owned handle.
    let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };
    UserSid::from_token(token.as_handle())
}

fn cached_current_sid_string() -> Option<&'static str> {
    static SID: OnceLock<Option<String>> = OnceLock::new();
    SID.get_or_init(|| current_user_sid().ok().and_then(|s| s.to_sid_string().ok()))
        .as_deref()
}

/// Deterministic Windows named-pipe path for `home`:
/// `\\.\pipe\fleetd-<16-hex-sha256(user_sid || 0x00 || canonical_home)>`.
pub(crate) fn pipe_path_for_home(home: &Path) -> PathBuf {
    let sid = cached_current_sid_string().unwrap_or("unknown");
    let normalized = normalize_home_path(home);
    let mut hasher = Sha256::new();
    hasher.update(sid.as_bytes());
    hasher.update([0u8]);
    hasher.update(normalized.as_bytes());
    let digest = hasher.finalize();
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&digest[..8]);
    PathBuf::from(format!(
        r"\\.\pipe\fleetd-{:016x}",
        u64::from_be_bytes(prefix)
    ))
}

fn normalize_home_path(path: &Path) -> String {
    let resolved = canonicalize_best_effort(path);
    let text = resolved.to_string_lossy();
    let stripped = text.strip_prefix(r"\\?\UNC\").map_or_else(
        || text.strip_prefix(r"\\?\").unwrap_or(&text).to_owned(),
        |rest| format!(r"\\{rest}"),
    );
    stripped.to_ascii_lowercase()
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let mut tail = Vec::new();
    let mut current = path;
    while let Some(name) = current.file_name() {
        tail.push(name.to_os_string());
        let Some(parent) = current.parent() else {
            break;
        };
        if !parent.as_os_str().is_empty()
            && let Ok(mut base) = std::fs::canonicalize(parent)
        {
            for part in tail.into_iter().rev() {
                base.push(part);
            }
            return base;
        }
        current = parent;
    }
    path.to_path_buf()
}

/// Owned self-relative Win32 security descriptor granting access strictly to
/// the current user SID (`D:P(A;;GA;;;<USER_SID>)`).
pub(crate) struct OwnerOnlySd {
    raw: PSECURITY_DESCRIPTOR,
}

// SAFETY: A self-relative Win32 security descriptor returned by
// `ConvertStringSecurityDescriptorToSecurityDescriptorW` is an immutable heap
// buffer safe to read from any thread and freed once on drop.
unsafe impl Send for OwnerOnlySd {}
// SAFETY: `OwnerOnlySd` is immutable after construction.
unsafe impl Sync for OwnerOnlySd {}

impl fmt::Debug for OwnerOnlySd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerOnlySd(..)")
    }
}

impl OwnerOnlySd {
    pub(super) fn for_current_user() -> io::Result<Self> {
        let sid = current_user_sid()?.to_sid_string()?;
        Self::for_sid_string(&sid)
    }

    pub(crate) fn from_sddl(sddl: &str) -> io::Result<Self> {
        let wide = encode_wide_nul_os(OsStr::new(sddl))?;
        let mut raw: PSECURITY_DESCRIPTOR = ptr::null_mut();
        // SAFETY: `wide` is a NUL-terminated UTF-16 SDDL string; on success
        // Windows allocates a self-relative security descriptor freed by
        // `LocalFree` in `Drop`.
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                SDDL_REVISION_1,
                &raw mut raw,
                ptr::null_mut(),
            )
        };
        if ok == 0 || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { raw })
    }

    pub(super) fn for_sid_string(sid: &str) -> io::Result<Self> {
        // Protected DACL (`P`) blocking inherited ACEs, granting full pipe
        // access exclusively to the current user's SID (needed for creating
        // additional server instances and client read/write under that SID).
        Self::from_sddl(&format!("D:P(A;;GA;;;{sid})"))
    }

    pub(crate) fn raw(&self) -> PSECURITY_DESCRIPTOR {
        self.raw
    }

    pub(crate) fn security_attributes(&self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
            lpSecurityDescriptor: self.raw,
            bInheritHandle: 0,
        }
    }
}

impl Drop for OwnerOnlySd {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            // SAFETY: `self.raw` was allocated by
            // `ConvertStringSecurityDescriptorToSecurityDescriptorW`.
            unsafe { LocalFree(self.raw) };
            self.raw = ptr::null_mut();
        }
    }
}

/// Listens on a local Windows named pipe for the current user account. The
/// initial bind requires a new pipe name.
#[derive(Debug)]
pub(super) struct WinPipeListener {
    pipe_name: PathBuf,
    sd: OwnerOnlySd,
    next: Option<NamedPipeServer>,
}

impl WinPipeListener {
    pub(super) fn bind(pipe_name: PathBuf) -> io::Result<Self> {
        let sd = OwnerOnlySd::for_current_user()?;
        let first = create_server_instance(&pipe_name, &sd, true)?;
        Ok(Self {
            pipe_name,
            sd,
            next: Some(first),
        })
    }

    /// Accepts one client connection and pre-creates the next waiting pipe
    /// instance so concurrent clients do not observe `ERROR_FILE_NOT_FOUND`.
    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        if self.next.is_none() {
            self.next = Some(create_server_instance(&self.pipe_name, &self.sd, false)?);
        }
        let server = self
            .next
            .as_mut()
            .ok_or_else(|| io::Error::other("pipe server instance missing"))?;
        if let Err(error) = server.connect().await {
            // Create a fresh replacement before dropping the failed handle so
            // the pipe name stays owned continuously and cannot enter a broken
            // loop on subsequent accepts.
            let replacement = create_server_instance(&self.pipe_name, &self.sd, false).ok();
            self.next = replacement;
            return Err(error);
        }
        let connected = self
            .next
            .take()
            .ok_or_else(|| io::Error::other("pipe server instance missing"))?;
        match create_server_instance(&self.pipe_name, &self.sd, false) {
            Ok(replacement) => self.next = Some(replacement),
            Err(error) => {
                tracing::debug!(%error, "deferred next named-pipe instance creation");
            }
        }
        Ok(connected)
    }
}

fn create_server_instance(
    pipe_name: &Path,
    sd: &OwnerOnlySd,
    first_instance: bool,
) -> io::Result<NamedPipeServer> {
    let mut sa = sd.security_attributes();
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first_instance)
        .reject_remote_clients(true);
    // SAFETY: `sa` points to a valid `SECURITY_ATTRIBUTES` whose
    // `lpSecurityDescriptor` remains valid for the synchronous
    // `CreateNamedPipeW` call inside `create_with_security_attributes_raw`.
    unsafe { opts.create_with_security_attributes_raw(pipe_name, (&raw mut sa).cast()) }
}

/// Reads the client process ID connected to `pipe`.
pub(super) fn pipe_client_pid(pipe: &NamedPipeServer) -> io::Result<u32> {
    let mut pid: u32 = 0;
    // SAFETY: `pipe` is a valid connected named-pipe server handle and `pid`
    // is a valid stack local.
    let ok = unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle().cast(), &raw mut pid) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pid)
}

/// Verifies that `peer_pid` runs under the current user's SID (failing closed
/// on `ERROR_ACCESS_DENIED`, such as an elevated client connecting to a
/// medium-integrity daemon) and checks membership in `agents_job` if provided.
///
/// Returns `(in_agents_job, proc_handle)`. Keeping `proc_handle` open while
/// classifying prevents Windows from recycling `peer_pid` between SID/job
/// verification and the process-tree snapshot walk.
///
/// Blocking: must be called from `tokio::task::spawn_blocking`.
pub(super) fn verify_peer_and_job(
    peer_pid: u32,
    agents_job: Option<&OwnedHandle>,
) -> io::Result<(bool, OwnedHandle)> {
    if peer_pid == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid peer pid 0",
        ));
    }
    let own_sid = current_user_sid()?;
    // SAFETY: `OpenProcess` takes integer arguments and returns either null or
    // a fresh owned process handle.
    let raw_proc = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, peer_pid) };
    if raw_proc.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let proc_handle = unsafe { OwnedHandle::from_raw_handle(raw_proc.cast()) };
    let peer_sid = process_user_sid(proc_handle.as_handle())?;
    if !peer_sid.equals(&own_sid) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "peer user SID does not match daemon user SID",
        ));
    }
    let Some(job) = agents_job else {
        return Ok((false, proc_handle));
    };
    let mut in_job: i32 = 0;
    // SAFETY: Both handles are valid kernel handles and `in_job` is a local `BOOL`.
    let ok = unsafe {
        IsProcessInJob(
            proc_handle.as_raw_handle().cast(),
            job.as_raw_handle().cast(),
            &raw mut in_job,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((in_job != 0, proc_handle))
}

/// Returns the PIDs attached to the current process's console (empty when
/// running headless with `CREATE_NO_WINDOW`).
pub(super) fn console_process_ids() -> Vec<u32> {
    let mut buf = vec![0u32; 32];
    for _ in 0..4 {
        let cap = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `buf` is writable for `cap` `u32` entries.
        let count = unsafe { GetConsoleProcessList(buf.as_mut_ptr(), cap) };
        if count == 0 {
            return Vec::new();
        }
        let count_usize = usize::try_from(count).unwrap_or(0);
        if count_usize <= buf.len() {
            buf.truncate(count_usize);
            return buf;
        }
        buf.resize(count_usize.saturating_add(8), 0);
    }
    Vec::new()
}

/// Returns the lowercase executable filename (e.g. `"fleet.exe"`) of `pid`,
/// or `None` if it cannot be queried.
pub(super) fn process_image_basename(pid: u32) -> Option<String> {
    if pid == 0 {
        return None;
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if raw.is_null() {
        return None;
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let mut buf = vec![0u16; 1024];
    let mut len = u32::try_from(buf.len()).ok()?;
    // SAFETY: `handle` is valid and `buf` is writable for `len` `u16` elements.
    let ok = unsafe {
        QueryFullProcessImageNameW(
            handle.as_raw_handle().cast(),
            PROCESS_NAME_WIN32,
            buf.as_mut_ptr(),
            &raw mut len,
        )
    };
    if ok == 0 {
        return None;
    }
    let len_usize = usize::try_from(len).ok()?;
    let full = String::from_utf16_lossy(&buf[..len_usize.min(buf.len())]);
    Path::new(&full)
        .file_name()
        .map(|n| n.to_string_lossy().to_ascii_lowercase())
}

/// Whether a Windows named pipe at `path` currently has a live server,
/// without consuming a waiting pipe instance.
pub(super) fn probe_pipe_is_live(path: &Path) -> bool {
    let Ok(wide) = encode_wide_nul_os(path.as_os_str()) else {
        return true;
    };
    // `ntimeout = 1` (`NMPWAIT_NOWAIT` / 1 ms) probes existence without
    // connecting or blocking on a wedged server.
    // SAFETY: `wide` is a valid NUL-terminated UTF-16 pipe name.
    let ok = unsafe { WaitNamedPipeW(wide.as_ptr(), 1) };
    if ok != 0 {
        return true;
    }
    // SAFETY: Reads thread-local Win32 error set by `WaitNamedPipeW`.
    let err = unsafe { GetLastError() };
    err != ERROR_FILE_NOT_FOUND
}

/// Atomically replaces `dst` with `src` using `MoveFileExW` with bounded retry
/// on transient Windows sharing violations.
pub(crate) fn atomic_replace_file(src: &Path, dst: &Path) -> io::Result<()> {
    let src_wide = encode_wide_nul_os(src.as_os_str())?;
    let dst_wide = encode_wide_nul_os(dst.as_os_str())?;
    let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        let ok = unsafe { MoveFileExW(src_wide.as_ptr(), dst_wide.as_ptr(), flags) };
        if ok != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        let raw = err.raw_os_error().map(i32::cast_unsigned);
        if attempt < 9 && matches!(raw, Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)) {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("atomic replace retries exhausted"))
}

pub(crate) fn encode_wide_nul_os(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut out = Vec::with_capacity(s.len() + 1);
    for unit in s.encode_wide() {
        if unit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path contains embedded NUL",
            ));
        }
        out.push(unit);
    }
    out.push(0);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[test]
    fn pipe_path_is_deterministic_and_scoped_by_home() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a1 = pipe_path_for_home(dir_a.path());
        let a2 = pipe_path_for_home(&PathBuf::from(format!(r"\\?\{}", dir_a.path().display())));
        let b = pipe_path_for_home(dir_b.path());
        assert_eq!(a1, a2);
        assert_ne!(a1, b);
        let text = a1.to_string_lossy();
        assert!(text.starts_with(r"\\.\pipe\fleetd-"), "{text}");
        assert_eq!(text.len(), r"\\.\pipe\fleetd-".len() + 16);
    }

    #[tokio::test]
    async fn named_pipe_listener_refuses_a_second_bind_and_verifies_same_user_peer() {
        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        assert!(!probe_pipe_is_live(&pipe));

        let mut listener = WinPipeListener::bind(pipe.clone()).expect("bind first pipe");
        assert!(probe_pipe_is_live(&pipe));

        // Second listener on the same pipe name must fail atomically via
        // `first_pipe_instance(true)`.
        let dup = WinPipeListener::bind(pipe.clone()).expect_err("duplicate bind must fail");
        assert_eq!(dup.kind(), io::ErrorKind::PermissionDenied);

        // Two simultaneous clients connect and exchange framed bytes cleanly.
        let pipe_for_c1 = pipe.clone();
        let pipe_for_c2 = pipe.clone();
        let accept_task = tokio::spawn(async move {
            let mut s1 = listener.accept().await.expect("accept 1");
            let p1 = pipe_client_pid(&s1).expect("client pid 1");
            let mut s2 = listener.accept().await.expect("accept 2");
            let p2 = pipe_client_pid(&s2).expect("client pid 2");
            let mut b1 = [0u8; 4];
            let mut b2 = [0u8; 4];
            s1.read_exact(&mut b1).await.expect("read 1");
            s2.read_exact(&mut b2).await.expect("read 2");
            s1.write_all(b"pong").await.expect("write 1");
            s2.write_all(b"pong").await.expect("write 2");
            (p1, p2, b1, b2)
        });

        let dial_with_busy_retry = |target: PathBuf| async move {
            use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
            for _ in 0..50 {
                match ClientOptions::new().open(&target) {
                    Ok(client) => return client,
                    Err(err)
                        if err.raw_os_error().map(i32::cast_unsigned) == Some(ERROR_PIPE_BUSY) =>
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(err) => panic!("unexpected dial error: {err}"),
                }
            }
            panic!("pipe remained busy");
        };

        let mut c1 = dial_with_busy_retry(pipe_for_c1).await;
        let mut c2 = dial_with_busy_retry(pipe_for_c2).await;
        c1.write_all(b"pin1").await.expect("send 1");
        c2.write_all(b"pin2").await.expect("send 2");
        let mut r1 = [0u8; 4];
        let mut r2 = [0u8; 4];
        c1.read_exact(&mut r1).await.expect("recv 1");
        c2.read_exact(&mut r2).await.expect("recv 2");

        let (p1, p2, b1, b2) = accept_task.await.expect("join accept");
        assert_eq!(p1, std::process::id());
        assert_eq!(p2, std::process::id());
        assert_eq!(&b1, b"pin1");
        assert_eq!(&b2, b"pin2");
        assert_eq!(&r1, b"pong");
        assert_eq!(&r2, b"pong");

        let (in_job, _handle) = tokio::task::spawn_blocking(move || verify_peer_and_job(p1, None))
            .await
            .expect("join verify")
            .expect("same-user peer verifies");
        assert!(!in_job);
    }

    #[test]
    fn owner_only_sd_grants_only_current_user_sid() {
        use windows_sys::Win32::Security::Authorization::ConvertSecurityDescriptorToStringSecurityDescriptorW;
        use windows_sys::Win32::Security::DACL_SECURITY_INFORMATION;

        let sid = current_user_sid()
            .expect("current user sid")
            .to_sid_string()
            .expect("sid string");
        let sd = OwnerOnlySd::for_current_user().expect("owner-only sd");
        let mut sddl_ptr: *mut u16 = ptr::null_mut();
        let mut sddl_len: u32 = 0;
        // SAFETY: `sd.raw` is a valid self-relative security descriptor;
        // Windows allocates `sddl_ptr` via `LocalAlloc`, freed by `LocalMem`.
        let ok = unsafe {
            ConvertSecurityDescriptorToStringSecurityDescriptorW(
                sd.raw,
                SDDL_REVISION_1,
                DACL_SECURITY_INFORMATION,
                &raw mut sddl_ptr,
                &raw mut sddl_len,
            )
        };
        assert_ne!(ok, 0, "round-trip SD to SDDL failed");
        assert!(!sddl_ptr.is_null());
        let _guard = LocalMem(sddl_ptr.cast());
        let mut len = 0usize;
        // SAFETY: `ConvertSecurityDescriptorToStringSecurityDescriptorW` returns a NUL-terminated string.
        while unsafe { *sddl_ptr.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: `sddl_ptr` points to `len` initialized `u16` units.
        let sddl = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(sddl_ptr, len) });
        assert_eq!(sddl, format!("D:P(A;;GA;;;{sid})"));
    }

    #[tokio::test]
    async fn accept_recovers_with_fresh_instance_after_connect_error() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::os::windows::io::IntoRawHandle as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        let mut listener = WinPipeListener::bind(pipe.clone()).expect("bind pipe");

        // Register a non-pipe overlapped handle as `next` so `server.connect().await`
        // deterministically returns an OS error (`ERROR_INVALID_FUNCTION`).
        let dummy = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(dir.path().join("not-a-pipe"))
            .expect("open dummy file");
        // SAFETY: Transferring ownership of a valid overlapped handle created above
        // solely to trigger a deterministic `ConnectNamedPipe` error on `accept()`.
        let broken = unsafe { NamedPipeServer::from_raw_handle(dummy.into_raw_handle()) }
            .expect("register dummy overlapped handle");

        // Keep one real server handle alive alongside `broken` so the pipe name
        // stays created while `accept()` replaces `broken` on error.
        let keepalive = listener.next.replace(broken);
        let err = listener
            .accept()
            .await
            .expect_err("connect on non-pipe handle must error");
        assert!(err.raw_os_error().is_some(), "expected Win32 error: {err}");
        drop(keepalive);
        assert!(probe_pipe_is_live(&pipe));

        let pipe_c2 = pipe.clone();
        let accept_task = tokio::spawn(async move {
            let mut s2 = listener.accept().await.expect("accept after recovery");
            let mut buf = [0u8; 4];
            s2.read_exact(&mut buf).await.expect("read");
            s2.write_all(b"pong").await.expect("write");
            buf
        });
        let mut c2 = ClientOptions::new().open(&pipe_c2).expect("dial 2");
        c2.write_all(b"ping").await.expect("send");
        let mut reply = [0u8; 4];
        c2.read_exact(&mut reply).await.expect("recv");
        assert_eq!(&accept_task.await.expect("join accept"), b"ping");
        assert_eq!(&reply, b"pong");
    }
}
