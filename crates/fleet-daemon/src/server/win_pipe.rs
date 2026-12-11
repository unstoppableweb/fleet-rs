//! Windows named-pipe listener, owner-only SID DACL, peer verification, and
//! atomic file replacement for `fleetd`.

use std::ffi::{OsStr, c_void};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, offset_of, size_of};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt as _;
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
    ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER,
    ERROR_INVALID_HANDLE, ERROR_PIPE_BUSY, ERROR_SEM_TIMEOUT, ERROR_SHARING_VIOLATION,
    ERROR_SUCCESS, GENERIC_ALL, GENERIC_WRITE, GetLastError, HANDLE, HLOCAL, INVALID_HANDLE_VALUE,
    LocalFree, SetLastError,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SDDL_REVISION_1, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACE_HEADER, ACL_SIZE_INFORMATION, AclSizeInformation,
    DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetAclInformation, GetLengthSid,
    GetSecurityDescriptorControl, GetTokenInformation, IsValidSid, OWNER_SECURITY_INFORMATION,
    PSECURITY_DESCRIPTOR, PSID, SE_DACL_PROTECTED, SECURITY_ATTRIBUTES, TOKEN_INFORMATION_CLASS,
    TOKEN_OWNER, TOKEN_QUERY, TOKEN_USER, TokenOwner, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CREATE_NEW, CreateDirectoryW, CreateFileW, FILE_ALL_ACCESS,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    GetFileInformationByHandle, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    OPEN_EXISTING, READ_CONTROL, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::{
    GetNamedPipeClientProcessId, GetNamedPipeServerProcessId, WaitNamedPipeW,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
};

fn os_err(code: u32) -> io::Error {
    io::Error::from_raw_os_error(i32::try_from(code).unwrap_or(0))
}

fn denied(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, msg)
}

/// Owned buffer storing a Win32 `TOKEN_USER` or `TOKEN_OWNER` structure and its trailing SID.
pub(crate) struct UserSid {
    buf: Vec<usize>,
}

/// Queries a Win32 token information class into an aligned buffer.
pub(crate) fn token_info(
    token: BorrowedHandle<'_>,
    class: TOKEN_INFORMATION_CLASS,
    min: usize,
) -> io::Result<Vec<usize>> {
    let (h, mut need, mut got) = (token.as_raw_handle().cast(), 0u32, 0u32);
    // SAFETY: Querying required byte length with a null buffer.
    if unsafe { GetTokenInformation(h, class, ptr::null_mut(), 0, &raw mut need) } == 0 {
        // SAFETY: Reads thread-local Win32 error set by `GetTokenInformation`.
        let err = unsafe { GetLastError() };
        if err != ERROR_INSUFFICIENT_BUFFER {
            return Err(os_err(err));
        }
    }
    let n = usize::try_from(need).map_err(|_| io::Error::other("token size overflow"))?;
    let mut buf = vec![0usize; n.max(min).div_ceil(size_of::<usize>())];
    let len = u32::try_from(buf.len() * size_of::<usize>())
        .map_err(|_| io::Error::other("token len overflow"))?;
    // SAFETY: `buf` is word-aligned and writable for `len` bytes.
    if unsafe { GetTokenInformation(h, class, buf.as_mut_ptr().cast(), len, &raw mut got) } == 0 {
        return Err(io::Error::last_os_error());
    }
    (usize::try_from(got).unwrap_or(0) >= min)
        .then_some(buf)
        .ok_or_else(|| io::Error::other("short token info response"))
}

impl UserSid {
    fn from_token(token: BorrowedHandle<'_>) -> io::Result<Self> {
        let buf = token_info(token, TokenUser, size_of::<TOKEN_USER>())?;
        // SAFETY: `token_info` verified `TOKEN_USER` bytes in word-aligned `buf`.
        if unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid }.is_null() {
            return Err(io::Error::other("null TOKEN_USER SID"));
        }
        Ok(Self { buf })
    }

    pub(crate) fn psid(&self) -> PSID {
        // SAFETY: `self.buf` is word-aligned and holds an initialized `TOKEN_USER` or
        // `TOKEN_OWNER` (`#[repr(C)]`, `PSID` at offset 0).
        unsafe { (*self.buf.as_ptr().cast::<TOKEN_USER>()).User.Sid }
    }

    pub(super) fn equals(&self, other: &Self) -> bool {
        // SAFETY: Both `PSID` pointers remain valid for the duration of the call.
        unsafe { EqualSid(self.psid(), other.psid()) != 0 }
    }

    pub(crate) fn to_sid_string(&self) -> io::Result<String> {
        let mut wide_ptr: *mut u16 = ptr::null_mut();
        // SAFETY: `self.psid()` is a valid SID; Windows allocates `wide_ptr`
        // via `LocalAlloc` which we free with `LocalMem`.
        if unsafe { ConvertSidToStringSidW(self.psid(), &raw mut wide_ptr) } == 0
            || wide_ptr.is_null()
        {
            return Err(io::Error::last_os_error());
        }
        let _guard = LocalMem(wide_ptr.cast());
        // SAFETY: `ConvertSidToStringSidW` returns a NUL-terminated UTF-16 string.
        Ok(unsafe { decode_wide_nul(wide_ptr) })
    }
}

/// Decodes a NUL-terminated UTF-16 string allocated by a Win32 API.
///
/// # Safety
/// `wide_ptr` must be a valid non-null pointer to a NUL-terminated UTF-16 string.
unsafe fn decode_wide_nul(wide_ptr: *const u16) -> String {
    let mut len = 0usize;
    // SAFETY: Caller guarantees `wide_ptr` is NUL-terminated.
    while unsafe { *wide_ptr.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `wide_ptr` points to `len` initialized `u16` code units.
    String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(wide_ptr, len) })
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

fn open_process_token(proc_handle: HANDLE) -> io::Result<OwnedHandle> {
    let mut raw: HANDLE = ptr::null_mut();
    // SAFETY: `proc_handle` is a valid process handle and `raw` receives an owned token.
    if unsafe { OpenProcessToken(proc_handle, TOKEN_QUERY, &raw mut raw) } == 0 || raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned an owned handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
}

/// Returns the `TokenUser` SID of the current process.
pub(crate) fn current_user_sid() -> io::Result<UserSid> {
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
    let tok = open_process_token(unsafe { GetCurrentProcess() })?;
    UserSid::from_token(tok.as_handle())
}

/// Returns the `TokenOwner` SID of the current process.
pub(crate) fn current_owner_sid() -> io::Result<UserSid> {
    // SAFETY: `GetCurrentProcess` returns the pseudo-handle for this process.
    let tok = open_process_token(unsafe { GetCurrentProcess() })?;
    let min = size_of::<TOKEN_OWNER>().max(size_of::<usize>());
    let buf = token_info(tok.as_handle(), TokenOwner, min)?;
    if buf.first().copied().unwrap_or(0) == 0 {
        return Err(io::Error::other("missing TOKEN_OWNER SID"));
    }
    Ok(UserSid { buf })
}

fn process_user_sid(process: BorrowedHandle<'_>) -> io::Result<UserSid> {
    let tok = open_process_token(process.as_raw_handle().cast())?;
    UserSid::from_token(tok.as_handle())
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
    let mut hasher = Sha256::new();
    hasher.update(sid.as_bytes());
    hasher.update([0u8]);
    hasher.update(normalize_home_path(home).as_bytes());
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

/// Owned self-relative Win32 security descriptor (`D:P(...)`).
pub(crate) struct OwnerOnlySd {
    raw: PSECURITY_DESCRIPTOR,
}

// SAFETY: Self-relative security descriptors are immutable heap buffers freed once on drop.
unsafe impl Send for OwnerOnlySd {}
// SAFETY: `OwnerOnlySd` is immutable after construction.
unsafe impl Sync for OwnerOnlySd {}

impl fmt::Debug for OwnerOnlySd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerOnlySd(..)")
    }
}

impl OwnerOnlySd {
    pub(super) fn for_user_ace(ace_prefix: &str) -> io::Result<Self> {
        let sid = current_user_sid()?.to_sid_string()?;
        Self::from_sddl(&format!("O:{sid}D:P({ace_prefix};;;{sid})"))
    }

    pub(crate) fn from_sddl(sddl: &str) -> io::Result<Self> {
        let wide = encode_wide_nul_os(OsStr::new(sddl))?;
        let mut raw: PSECURITY_DESCRIPTOR = ptr::null_mut();
        // SAFETY: `wide` is NUL-terminated UTF-16; `raw` is allocated via `LocalAlloc` and freed in `Drop`.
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

    pub(crate) fn raw(&self) -> PSECURITY_DESCRIPTOR {
        self.raw
    }

    fn security_attributes(&self) -> SECURITY_ATTRIBUTES {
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
            // SAFETY: `self.raw` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW`.
            unsafe { LocalFree(self.raw) };
            self.raw = ptr::null_mut();
        }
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
        let first = create_server_instance(&pipe_name, &sd, true)?;
        Ok(Self {
            pipe_name,
            sd,
            next: Some(first),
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
    first_instance: bool,
) -> io::Result<NamedPipeServer> {
    let mut sa = sd.security_attributes();
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first_instance)
        .reject_remote_clients(true);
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
/// Keeping the returned `OwnedHandle` open pins `peer_pid` against recycling during classification.
pub(super) fn verify_peer_and_job(
    peer_pid: u32,
    agents_job: Option<&OwnedHandle>,
) -> io::Result<(bool, OwnedHandle)> {
    if peer_pid == 0 {
        return Err(denied("invalid peer pid 0"));
    }
    let own_sid = current_user_sid()?;
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw_proc = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, peer_pid) };
    if raw_proc.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcess` succeeded and returned a non-null owned handle.
    let proc_handle = unsafe { OwnedHandle::from_raw_handle(raw_proc.cast()) };
    if !process_user_sid(proc_handle.as_handle())?.equals(&own_sid) {
        return Err(denied("peer user SID does not match daemon user SID"));
    }
    let Some(job) = agents_job else {
        return Ok((false, proc_handle));
    };
    let mut in_job = 0i32;
    // SAFETY: Both handles are valid kernel handles and `in_job` is writable.
    if unsafe {
        IsProcessInJob(
            proc_handle.as_raw_handle().cast(),
            job.as_raw_handle().cast(),
            &raw mut in_job,
        )
    } == 0
    {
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

pub(super) fn verify_private_handle(file: &File, expect_dir: bool) -> io::Result<()> {
    let mut fi = MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
    // SAFETY: `file` owns a valid handle and `fi` is writable storage.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle().cast(), fi.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandle` succeeded and initialized `fi`.
    let attrs = unsafe { fi.assume_init() }.dwFileAttributes;
    if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0
        || ((attrs & FILE_ATTRIBUTE_DIRECTORY) != 0) != expect_dir
    {
        return Err(denied("reparse point or unexpected file type"));
    }
    let user = current_user_sid()?;
    let (mut owner_sid, mut dacl, mut sd) = (ptr::null_mut(), ptr::null_mut(), ptr::null_mut());
    // SAFETY: `file` owns a valid handle; `sd` is allocated by Windows and freed by `LocalMem`.
    let st = unsafe {
        GetSecurityInfo(
            file.as_raw_handle().cast(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &raw mut owner_sid,
            ptr::null_mut(),
            &raw mut dacl,
            ptr::null_mut(),
            &raw mut sd,
        )
    };
    if st != ERROR_SUCCESS {
        return Err(os_err(st));
    }
    let _guard = LocalMem(sd);
    // SAFETY: `owner_sid` and `user.psid()` are valid SIDs when `owner_sid` is non-null.
    let owner_ok = !owner_sid.is_null() && unsafe { EqualSid(owner_sid, user.psid()) != 0 };
    let (mut ctrl, mut rev) = (0u16, 0u32);
    // SAFETY: `sd` is a valid security descriptor inside `_guard`.
    let protected = unsafe { GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } != 0
        && (ctrl & SE_DACL_PROTECTED) != 0;
    if !owner_ok || !protected || dacl.is_null() {
        return Err(denied("non-owner, unprotected, or null DACL"));
    }
    let mut info = MaybeUninit::<ACL_SIZE_INFORMATION>::zeroed();
    let info_len = u32::try_from(size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(0);
    // SAFETY: `dacl` points inside `_guard` and `info` is writable.
    if unsafe { GetAclInformation(dacl, info.as_mut_ptr().cast(), info_len, AclSizeInformation) }
        == 0
    {
        return Err(io::Error::last_os_error());
    }
    let mut has_user_allow = false;
    // SAFETY: `GetAclInformation` succeeded and initialized `info`.
    for i in 0..unsafe { info.assume_init() }.AceCount {
        let mut ace: *mut c_void = ptr::null_mut();
        // SAFETY: `i < AceCount` and `dacl` is valid inside `_guard`.
        if unsafe { GetAce(dacl, i, &raw mut ace) } == 0 || ace.is_null() {
            return Err(denied("unreadable ACE in DACL"));
        }
        // SAFETY: Every ACE starts with `ACE_HEADER`.
        let h = unsafe { *ace.cast::<ACE_HEADER>() };
        match h.AceType {
            1 | 6 => {}
            0 => {
                let (off, sz) = (
                    offset_of!(ACCESS_ALLOWED_ACE, SidStart),
                    usize::from(h.AceSize),
                );
                if sz < size_of::<ACCESS_ALLOWED_ACE>() || sz < off.saturating_add(8) {
                    return Err(denied("truncated ACCESS_ALLOWED_ACE"));
                }
                // SAFETY: `ace` holds an `ACCESS_ALLOWED_ACE` with an 8-byte SID header;
                // `GetLengthSid` is called only after `IsValidSid` succeeds.
                let (mask, sid, sid_ok) = unsafe {
                    let allowed = &*ace.cast::<ACCESS_ALLOWED_ACE>();
                    let sid: PSID = (&raw const allowed.SidStart).cast_mut().cast();
                    let ok = IsValidSid(sid) != 0
                        && off
                            .checked_add(usize::try_from(GetLengthSid(sid)).unwrap_or(usize::MAX))
                            .is_some_and(|end| end <= sz);
                    (allowed.Mask, sid, ok)
                };
                if !sid_ok {
                    return Err(denied("invalid or out-of-bounds SID in DACL ACE"));
                }
                // SAFETY: `sid` and `user.psid()` are valid SIDs.
                if unsafe { EqualSid(sid, user.psid()) == 0 } {
                    return Err(denied("DACL grants access to another principal"));
                }
                let full = (mask & FILE_ALL_ACCESS) == FILE_ALL_ACCESS || (mask & GENERIC_ALL) != 0;
                let active = (h.AceFlags & 0x08) == 0;
                has_user_allow |= if expect_dir {
                    full && active && (h.AceFlags & 0x03) == 0x03 && (h.AceFlags & 0x04) == 0
                } else {
                    full && active
                };
            }
            _ => return Err(denied("unsupported ACE type in DACL")),
        }
    }
    has_user_allow
        .then_some(())
        .ok_or_else(|| denied("DACL does not grant required full owner access"))
}

/// Creates `dir` with an owner-only protected DACL (`O:{sid}D:P(A;OICI;FA;;;{sid})`),
/// or verifies ownership and protected owner-only DACL if `dir` already exists.
pub(super) fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let sd = OwnerOnlySd::for_user_ace("A;OICI;FA")?;
    let (wide, sa) = (
        encode_wide_nul_os(dir.as_os_str())?,
        sd.security_attributes(),
    );
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the call.
    if unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) } != 0 {
        return Ok(());
    }
    // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
    match unsafe { GetLastError() } {
        ERROR_ALREADY_EXISTS => {
            let h = OpenOptions::new()
                .read(true)
                .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(dir)?;
            verify_private_handle(&h, true)
        }
        err => Err(os_err(err)),
    }
}

/// Atomically creates a new file with an owner-only protected DACL (`O:{sid}D:P(A;;FA;;;{sid})`).
pub(super) fn create_private_file_new(path: &Path) -> io::Result<File> {
    let sd = OwnerOnlySd::for_user_ace("A;;FA")?;
    let (wide, sa) = (
        encode_wide_nul_os(path.as_os_str())?,
        sd.security_attributes(),
    );
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the call.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_WRITE,
            0,
            &raw const sa,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned a fresh owned handle.
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

/// Probes whether `path` has a live server; when `verify_owner` is true, also
/// confirms the server process belongs to the current user SID.
pub(super) fn probe_pipe_is_live(path: &Path, verify_owner: bool) -> io::Result<bool> {
    let wide = encode_wide_nul_os(path.as_os_str())?;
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
    // SAFETY: `wide` is NUL-terminated UTF-16; `SECURITY_IDENTIFICATION` blocks impersonation.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            0,
            ptr::null(),
            OPEN_EXISTING,
            SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        // SAFETY: Reads thread-local Win32 error set by `CreateFileW`.
        return match unsafe { GetLastError() } {
            ERROR_FILE_NOT_FOUND => Ok(false),
            ERROR_PIPE_BUSY => Ok(true),
            ERROR_ACCESS_DENIED => Err(denied("named pipe belongs to another user")),
            err => Err(os_err(err)),
        };
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned pipe handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let mut pid = 0u32;
    // SAFETY: `handle` is an open pipe handle and `pid` is writable.
    if unsafe { GetNamedPipeServerProcessId(handle.as_raw_handle().cast(), &raw mut pid) } == 0
        || pid == 0
    {
        return Err(denied("could not verify named pipe server owner"));
    }
    verify_peer_and_job(pid, None)
        .map(|_| true)
        .map_err(|_| denied("named pipe server belongs to another user"))
}

/// Atomically replaces `dst` with `src` using `MoveFileExW` with bounded retry.
pub(super) fn atomic_replace_file(src: &Path, dst: &Path) -> io::Result<()> {
    let (src_w, dst_w) = (
        encode_wide_nul_os(src.as_os_str())?,
        encode_wide_nul_os(dst.as_os_str())?,
    );
    let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
    for attempt in 0..10 {
        // SAFETY: Both path buffers are valid NUL-terminated UTF-16 strings.
        if unsafe { MoveFileExW(src_w.as_ptr(), dst_w.as_ptr(), flags) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if attempt < 9
            && matches!(
                err.raw_os_error().map(i32::cast_unsigned),
                Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)
            )
        {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("atomic replace retries exhausted"))
}

fn encode_wide_nul_os(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut out: Vec<u16> = s
        .encode_wide()
        .map(|u| {
            (u != 0)
                .then_some(u)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "embedded NUL"))
        })
        .collect::<io::Result<_>>()?;
    out.push(0);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[test]
    fn pipe_path_is_deterministic_and_scoped_by_home() {
        let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a1 = pipe_path_for_home(dir_a.path());
        let a2 = pipe_path_for_home(&PathBuf::from(format!(r"\\?\{}", dir_a.path().display())));
        assert_eq!(a1, a2);
        assert_ne!(a1, pipe_path_for_home(dir_b.path()));
        let text = a1.to_string_lossy();
        assert!(
            text.starts_with(r"\\.\pipe\fleetd-") && text.len() == r"\\.\pipe\fleetd-".len() + 16
        );
    }

    #[tokio::test]
    async fn named_pipe_listener_refuses_a_second_bind_and_verifies_same_user_peer() {
        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        assert!(!probe_pipe_is_live(&pipe, false).unwrap());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();
        assert!(probe_pipe_is_live(&pipe, false).unwrap());
        assert_eq!(
            WinPipeListener::bind(pipe.clone()).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let accept_task = tokio::spawn(async move {
            let (mut s1, mut s2) = (
                listener.accept().await.unwrap(),
                listener.accept().await.unwrap(),
            );
            let (p1, p2) = (pipe_client_pid(&s1).unwrap(), pipe_client_pid(&s2).unwrap());
            let (mut b1, mut b2) = ([0u8; 4], [0u8; 4]);
            s1.read_exact(&mut b1).await.unwrap();
            s2.read_exact(&mut b2).await.unwrap();
            s1.write_all(b"pong").await.unwrap();
            s2.write_all(b"pong").await.unwrap();
            (p1, p2, b1, b2)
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
        assert_eq!(
            (p1, p2, &b1, &b2),
            (std::process::id(), std::process::id(), b"pin1", b"pin2")
        );
        assert_eq!((&r1, &r2), (b"pong", b"pong"));
        let (in_job, _) = tokio::task::spawn_blocking(move || verify_peer_and_job(p1, None))
            .await
            .unwrap()
            .unwrap();
        assert!(!in_job);
    }

    #[test]
    fn owner_only_sd_grants_only_current_user_sid() {
        use windows_sys::Win32::Security::Authorization::ConvertSecurityDescriptorToStringSecurityDescriptorW;

        let sid = current_user_sid().unwrap().to_sid_string().unwrap();
        let sd = OwnerOnlySd::for_user_ace("A;;GA").unwrap();
        let (mut sddl_ptr, mut sddl_len) = (ptr::null_mut::<u16>(), 0u32);
        // SAFETY: `sd.raw` is a valid self-relative security descriptor freed via `LocalMem`.
        let ok = unsafe {
            ConvertSecurityDescriptorToStringSecurityDescriptorW(
                sd.raw,
                SDDL_REVISION_1,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &raw mut sddl_ptr,
                &raw mut sddl_len,
            )
        };
        assert_ne!(ok, 0);
        assert!(!sddl_ptr.is_null());
        let _guard = LocalMem(sddl_ptr.cast());
        // SAFETY: `ConvertSecurityDescriptorToStringSecurityDescriptorW` returns NUL-terminated UTF-16.
        let sddl = unsafe { decode_wide_nul(sddl_ptr) };
        assert_eq!(sddl, format!("O:{sid}D:P(A;;GA;;;{sid})"));
    }

    #[tokio::test]
    async fn accept_recovers_with_fresh_instance_after_connect_error() {
        use std::os::windows::io::IntoRawHandle as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

        let dir = tempfile::tempdir().unwrap();
        let pipe = pipe_path_for_home(dir.path());
        let mut listener = WinPipeListener::bind(pipe.clone()).unwrap();
        let dummy = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(dir.path().join("not-a-pipe"))
            .unwrap();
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
            let (mut s2, mut buf) = (listener.accept().await.unwrap(), [0u8; 4]);
            s2.read_exact(&mut buf).await.unwrap();
            s2.write_all(b"pong").await.unwrap();
            buf
        });
        let (mut c2, mut reply) = (ClientOptions::new().open(&pipe).unwrap(), [0u8; 4]);
        c2.write_all(b"ping").await.unwrap();
        c2.read_exact(&mut reply).await.unwrap();
        assert_eq!((&accept_task.await.unwrap(), &reply), (b"ping", b"pong"));
    }

    #[test]
    fn console_process_ids_reports_determinate_membership() {
        let pids = console_process_ids().expect("console membership should be determinate");
        assert!(
            pids.is_empty() || pids.contains(&std::process::id()),
            "{pids:?}"
        );
    }
}
