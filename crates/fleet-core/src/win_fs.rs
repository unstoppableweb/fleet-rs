//! Isolated Windows filesystem identity, owner-only private file creation, and
//! no-follow open helpers.
//!
//! Uses direct Win32 `kernel32` / `advapi32` FFI (no extra crate dependency)
//! plus standard library `OpenOptionsExt` / `FileExt`.
#![expect(
    unsafe_code,
    reason = "isolated Win32 kernel32/advapi32 FFI for handle identity, owner-only DACLs, and process helpers"
)]

use std::ffi::{OsStr, c_void};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, size_of};
use std::os::windows::ffi::OsStrExt as _;
use std::os::windows::fs::{FileExt as _, OpenOptionsExt as _};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

/// Win32 `FILE_ATTRIBUTE_DIRECTORY`.
pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
/// Win32 `FILE_ATTRIBUTE_REPARSE_POINT`.
pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
/// Win32 `FILE_FLAG_OPEN_REPARSE_POINT`.
pub const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
/// Win32 `FILE_FLAG_BACKUP_SEMANTICS` (required to open directory handles).
pub const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

#[repr(C)]
#[derive(Clone, Copy)]
struct FileTime {
    low_date_time: u32,
    high_date_time: u32,
}

#[repr(C)]
struct ByHandleFileInformation {
    file_attributes: u32,
    creation_time: FileTime,
    last_access_time: FileTime,
    last_write_time: FileTime,
    volume_serial_number: u32,
    file_size_high: u32,
    file_size_low: u32,
    number_of_links: u32,
    file_index_high: u32,
    file_index_low: u32,
}

#[repr(C)]
struct SecurityAttributes {
    length: u32,
    security_descriptor: *mut c_void,
    inherit_handle: i32,
}

#[repr(C)]
struct SidAndAttributes {
    sid: *mut c_void,
    attributes: u32,
}

#[repr(C)]
struct TokenUser {
    user: SidAndAttributes,
}

const TOKEN_QUERY: u32 = 0x0008;
const TOKEN_USER_CLASS: u32 = 1;
const SDDL_REVISION_1: u32 = 1;
const ERROR_INVALID_PARAMETER: u32 = 87;
const ERROR_ALREADY_EXISTS: u32 = 183;
const ERROR_INSUFFICIENT_BUFFER: u32 = 122;
const ERROR_SUCCESS: u32 = 0;
const SE_FILE_OBJECT: u32 = 1;
const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;
const PROTECTED_DACL_SECURITY_INFORMATION: u32 = 0x8000_0000;
const GENERIC_READ: u32 = 0x8000_0000;
const GENERIC_WRITE: u32 = 0x4000_0000;
const READ_CONTROL: u32 = 0x0002_0000;
const WRITE_DAC: u32 = 0x0004_0000;
const FILE_READ_ATTRIBUTES: u32 = 0x0080;
const FILE_SHARE_READ: u32 = 0x0000_0001;
const FILE_SHARE_DELETE: u32 = 0x0000_0004;
const CREATE_NEW: u32 = 1;
const OPEN_EXISTING: u32 = 3;
const FILE_ATTRIBUTE_NORMAL: u32 = 0x0000_0080;
const SECURITY_SQOS_PRESENT: u32 = 0x0010_0000;
const SECURITY_IDENTIFICATION: u32 = 0x0001_0000;
const PROCESS_TERMINATE: u32 = 0x0001;
const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
const SYNCHRONIZE: u32 = 0x0010_0000;
const WAIT_OBJECT_0: u32 = 0;
const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetFileInformationByHandle(file: *mut c_void, info: *mut ByHandleFileInformation) -> i32;
    fn GetCurrentProcess() -> *mut c_void;
    fn GetLastError() -> u32;
    fn LocalFree(mem: *mut c_void) -> *mut c_void;
    fn CreateDirectoryW(path: *const u16, sa: *const SecurityAttributes) -> i32;
    fn CreateFileW(
        name: *const u16,
        desired_access: u32,
        share_mode: u32,
        sa: *const SecurityAttributes,
        creation_disposition: u32,
        flags_and_attributes: u32,
        template_file: *mut c_void,
    ) -> *mut c_void;
    fn GetNamedPipeServerProcessId(pipe: *mut c_void, server_pid: *mut u32) -> i32;
    fn OpenProcess(desired_access: u32, inherit_handle: i32, process_id: u32) -> *mut c_void;
    fn TerminateProcess(process: *mut c_void, exit_code: u32) -> i32;
    fn WaitForSingleObject(handle: *mut c_void, milliseconds: u32) -> u32;
    fn GetSystemTimeAsFileTime(file_time: *mut FileTime);
    fn GetProcessTimes(
        process: *mut c_void,
        creation_time: *mut FileTime,
        exit_time: *mut FileTime,
        kernel_time: *mut FileTime,
        user_time: *mut FileTime,
    ) -> i32;
    fn QueryFullProcessImageNameW(
        process: *mut c_void,
        flags: u32,
        exe_name: *mut u16,
        size: *mut u32,
    ) -> i32;
}

#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(
        process_handle: *mut c_void,
        desired_access: u32,
        token_handle: *mut *mut c_void,
    ) -> i32;
    fn GetTokenInformation(
        token_handle: *mut c_void,
        token_info_class: u32,
        token_info: *mut c_void,
        token_info_len: u32,
        return_length: *mut u32,
    ) -> i32;
    fn ConvertSidToStringSidW(sid: *mut c_void, string_sid: *mut *mut u16) -> i32;
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        string_sd: *const u16,
        revision: u32,
        sd: *mut *mut c_void,
        sd_size: *mut u32,
    ) -> i32;
    fn GetSecurityDescriptorDacl(
        sd: *mut c_void,
        dacl_present: *mut i32,
        dacl: *mut *mut c_void,
        dacl_defaulted: *mut i32,
    ) -> i32;
    fn SetSecurityInfo(
        handle: *mut c_void,
        object_type: u32,
        security_info: u32,
        owner: *mut c_void,
        group: *mut c_void,
        dacl: *mut c_void,
        sacl: *mut c_void,
    ) -> u32;
}

/// Stable handle-level identity reported by `GetFileInformationByHandle`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    /// Volume serial number (`dwVolumeSerialNumber`).
    pub volume_serial: u32,
    /// 64-bit NTFS/ReFS file index (`nFileIndexHigh << 32 | nFileIndexLow`).
    pub file_index: u64,
    /// Hard-link count (`nNumberOfLinks`).
    pub links: u32,
    /// Win32 `dwFileAttributes`.
    pub attributes: u32,
    /// 64-bit byte size (`nFileSizeHigh << 32 | nFileSizeLow`).
    pub size: u64,
}

impl FileIdentity {
    /// Comparable `(volume_serial, file_index)` pair analogous to Unix `(dev, ino)`.
    #[must_use]
    pub const fn id(&self) -> (u64, u64) {
        (self.volume_serial as u64, self.file_index)
    }

    /// Whether the handle refers to a reparse point (symlink, junction, mount point).
    #[must_use]
    pub const fn is_reparse_point(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }

    /// Whether the handle refers to a directory.
    #[must_use]
    pub const fn is_dir(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_DIRECTORY) != 0
    }
}

/// Queries handle-level identity for an already-open file or directory handle.
///
/// # Errors
/// Returns an OS error if `GetFileInformationByHandle` fails.
pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let mut info = MaybeUninit::<ByHandleFileInformation>::zeroed();
    // SAFETY: `file` owns a valid kernel handle for the duration of the call,
    // and `info` points to properly aligned writable storage for
    // `ByHandleFileInformation`.
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandle` returned non-zero and initialized `info`.
    let info = unsafe { info.assume_init() };
    Ok(FileIdentity {
        volume_serial: info.volume_serial_number,
        file_index: (u64::from(info.file_index_high) << 32) | u64::from(info.file_index_low),
        links: info.number_of_links,
        attributes: info.file_attributes,
        size: (u64::from(info.file_size_high) << 32) | u64::from(info.file_size_low),
    })
}

/// Opens a regular file for reading without following a reparse point on the
/// final component, refusing reparse points and directories on the opened handle.
///
/// # Errors
/// Returns `PermissionDenied` for reparse points, `IsADirectory` for
/// directories, or the underlying OS error.
pub fn open_file_no_follow(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let id = file_identity(&file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "path is a reparse point",
        ));
    }
    if id.is_dir() {
        return Err(io::ErrorKind::IsADirectory.into());
    }
    Ok(file)
}

/// Opens a directory handle without following a reparse point on the final
/// component, refusing reparse points and non-directories on the opened handle.
///
/// # Errors
/// Returns `PermissionDenied` for reparse points, `NotADirectory` for
/// non-directories, or the underlying OS error.
pub fn open_dir_no_follow(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let id = file_identity(&file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is a reparse point",
        ));
    }
    if !id.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(file)
}

/// Reads exactly `buf.len()` bytes starting at `offset` without moving the
/// file's cursor.
///
/// # Errors
/// Returns `UnexpectedEof` if EOF is reached before filling `buf`.
pub fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            ));
        }
        buf = &mut buf[n..];
        offset = offset.saturating_add(n as u64);
    }
    Ok(())
}

/// Strips `\\?\` / `\\?\UNC\` from a canonical Windows path.
#[must_use]
pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let Some(s) = path.to_str() else {
        return path.to_path_buf();
    };
    PathBuf::from(crate::file_uri::strip_verbatim(s))
}

/// Canonicalizes `path` and strips any Windows verbatim prefix (`\\?\` or
/// `\\?\UNC\`) so the returned path works with `git.exe` and matches
/// non-verbatim paths consistently.
///
/// # Errors
/// Propagates errors from [`std::fs::canonicalize`].
pub fn canonicalize(path: &Path) -> io::Result<PathBuf> {
    let canon = std::fs::canonicalize(path)?;
    Ok(strip_verbatim_prefix(&canon))
}

/// Normalizes a Windows path for case-insensitive containment checks by
/// stripping verbatim prefixes, folding `/` to `\`, and lowercasing ASCII.
#[must_use]
fn normalize_ci(path: &Path) -> String {
    crate::file_uri::strip_verbatim(&path.to_string_lossy())
        .replace('/', r"\")
        .to_ascii_lowercase()
}

/// Whether `path` is equal to or inside `root` on Windows, ignoring ASCII case,
/// forward/backslash separator differences, and `\\?\` verbatim prefixes.
#[must_use]
pub fn path_starts_with_ci(path: &Path, root: &Path) -> bool {
    let p = normalize_ci(path);
    let r = normalize_ci(root);
    let r = r.trim_end_matches('\\');
    if r.is_empty() || !p.starts_with(r) {
        return false;
    }
    matches!(p.as_bytes().get(r.len()), None | Some(b'\\'))
}

/// Whether two Windows paths refer to the same normalized path (ignoring ASCII
/// case, separator differences, and `\\?\` verbatim prefixes).
#[must_use]
pub fn path_eq_ci(a: &Path, b: &Path) -> bool {
    let a = normalize_ci(a);
    let b = normalize_ci(b);
    a.trim_end_matches('\\') == b.trim_end_matches('\\')
}

/// Strips `root` from `path` on Windows ignoring ASCII case, separator
/// differences, and `\\?\` verbatim prefixes, returning the relative suffix
/// with its original casing preserved.
#[must_use]
pub fn strip_prefix_ci(path: &Path, root: &Path) -> Option<PathBuf> {
    let clean_p = crate::file_uri::strip_verbatim(&path.to_string_lossy()).replace('/', r"\");
    let p_lower = clean_p.to_ascii_lowercase();
    let r = normalize_ci(root);
    let r = r.trim_end_matches('\\');
    if r.is_empty() || !p_lower.starts_with(r) {
        return None;
    }
    // `to_ascii_lowercase` is 1:1 byte-aligned with `clean_p`.
    match p_lower.as_bytes().get(r.len()) {
        None => Some(PathBuf::new()),
        Some(b'\\') => Some(PathBuf::from(&clean_p[r.len() + 1..])),
        Some(_) => None,
    }
}

struct LocalMem(*mut c_void);

impl Drop for LocalMem {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by a Win32 API documented to be
            // released with `LocalFree` and is freed at most once on drop.
            let _ = unsafe { LocalFree(self.0) };
        }
    }
}

fn encode_wide_nul(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut wide: Vec<u16> = s.encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path contains an embedded NUL character",
        ));
    }
    wide.push(0);
    Ok(wide)
}

/// Returns the current process user's SID in SDDL string form (cached once).
///
/// # Errors
/// Returns an OS error if querying the process token or formatting the SID fails.
pub fn current_user_sid_string() -> io::Result<&'static str> {
    static SID: OnceLock<String> = OnceLock::new();
    if let Some(sid) = SID.get() {
        return Ok(sid.as_str());
    }
    let sid = query_current_user_sid_string()?;
    Ok(SID.get_or_init(|| sid).as_str())
}

fn query_current_user_sid_string() -> io::Result<String> {
    let mut raw_token: *mut c_void = ptr::null_mut();
    // SAFETY: `GetCurrentProcess` returns a pseudo-handle valid for the
    // lifetime of this process; `OpenProcessToken` writes an owned token handle.
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut raw_token) };
    if ok == 0 || raw_token.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded and returned an owned kernel handle.
    let token = unsafe { OwnedHandle::from_raw_handle(raw_token) };

    let mut needed: u32 = 0;
    // SAFETY: Passing a null buffer queries the required byte length.
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TOKEN_USER_CLASS,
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
    if needed_usize < size_of::<TokenUser>() {
        return Err(io::Error::other("token user buffer too small"));
    }
    let words = needed_usize.div_ceil(size_of::<usize>());
    let mut buf = vec![0usize; words];
    let buf_len = u32::try_from(words * size_of::<usize>())
        .map_err(|_| io::Error::other("token user buffer length overflow"))?;
    let mut actual: u32 = 0;
    // SAFETY: `buf` is word-aligned (sufficient for `TokenUser`) and writable
    // for `buf_len` bytes.
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TOKEN_USER_CLASS,
            buf.as_mut_ptr().cast(),
            buf_len,
            &raw mut actual,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if usize::try_from(actual).unwrap_or(0) < size_of::<TokenUser>() {
        return Err(io::Error::other("token user payload too small"));
    }
    // SAFETY: `GetTokenInformation` populated at least `size_of::<TokenUser>()`
    // bytes at the start of `buf`.
    let sid_ptr = unsafe { (*buf.as_ptr().cast::<TokenUser>()).user.sid };
    if sid_ptr.is_null() {
        return Err(io::Error::other("token user SID is null"));
    }

    let mut wide_sid: *mut u16 = ptr::null_mut();
    // SAFETY: `sid_ptr` points into live `buf`; `ConvertSidToStringSidW`
    // allocates a NUL-terminated UTF-16 string freed via `LocalFree`.
    let ok = unsafe { ConvertSidToStringSidW(sid_ptr, &raw mut wide_sid) };
    if ok == 0 || wide_sid.is_null() {
        return Err(io::Error::last_os_error());
    }
    let _guard = LocalMem(wide_sid.cast());
    let mut len = 0usize;
    // SAFETY: `wide_sid` is NUL-terminated by `ConvertSidToStringSidW`.
    while unsafe { *wide_sid.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `wide_sid` is valid for `len` `u16` elements while `_guard` lives.
    let slice = unsafe { std::slice::from_raw_parts(wide_sid, len) };
    String::from_utf16(slice).map_err(|_| io::Error::other("SID string is not valid UTF-16"))
}

fn sddl_sd(sddl: &str) -> io::Result<LocalMem> {
    let wide = encode_wide_nul(OsStr::new(sddl))?;
    let mut raw: *mut c_void = ptr::null_mut();
    // SAFETY: `wide` is NUL-terminated UTF-16; on success Windows allocates a
    // self-relative security descriptor freed with `LocalFree`.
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
    Ok(LocalMem(raw))
}

fn security_attributes(sd: &LocalMem) -> SecurityAttributes {
    SecurityAttributes {
        length: u32::try_from(size_of::<SecurityAttributes>()).unwrap_or(0),
        security_descriptor: sd.0,
        inherit_handle: 0,
    }
}

/// Creates `dir` (and missing parent directories) with a protected owner-only
/// DACL (`D:P(A;OICI;FA;;;<USER_SID>)`) atomically at creation time; if `dir`
/// already exists, opens its non-reparse handle and tightens its DACL.
///
/// # Errors
/// Returns an OS error if creation, reparse validation, or ACL hardening fails.
pub fn create_private_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let sid = current_user_sid_string()?;
    let sd = sddl_sd(&format!("D:P(A;OICI;FA;;;{sid})"))?;
    let wide = encode_wide_nul(dir.as_os_str())?;
    let sa = security_attributes(&sd);
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the
    // synchronous `CreateDirectoryW` call.
    let ok = unsafe { CreateDirectoryW(wide.as_ptr(), &raw const sa) };
    if ok != 0 {
        return Ok(());
    }
    // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
    let err = unsafe { GetLastError() };
    if err != ERROR_ALREADY_EXISTS {
        return Err(io::Error::from_raw_os_error(
            i32::try_from(err).unwrap_or(0),
        ));
    }
    let handle = OpenOptions::new()
        .read(true)
        .access_mode(WRITE_DAC | READ_CONTROL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    let id = file_identity(&handle)?;
    if id.is_reparse_point() || !id.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is a reparse point or not a directory",
        ));
    }
    let mut present: i32 = 0;
    let mut dacl: *mut c_void = ptr::null_mut();
    let mut defaulted: i32 = 0;
    // SAFETY: `sd.0` is a valid self-relative security descriptor.
    let ok = unsafe {
        GetSecurityDescriptorDacl(sd.0, &raw mut present, &raw mut dacl, &raw mut defaulted)
    };
    if ok == 0 || present == 0 || dacl.is_null() {
        return Err(io::Error::other("security descriptor lacks a DACL"));
    }
    // SAFETY: `handle` is open with `WRITE_DAC`, and `dacl` points inside `sd`
    // for the duration of the synchronous `SetSecurityInfo` call.
    let status = unsafe {
        SetSecurityInfo(
            handle.as_raw_handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            dacl,
            ptr::null_mut(),
        )
    };
    if status != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(
            i32::try_from(status).unwrap_or(0),
        ));
    }
    Ok(())
}

/// Atomically creates a brand-new regular file at `path` (`CREATE_NEW`) with a
/// protected owner-only DACL (`D:P(A;;FA;;;<USER_SID>)`).
///
/// # Errors
/// Returns `AlreadyExists` if `path` already exists, or the underlying OS error.
pub fn create_private_file_new(path: &Path) -> io::Result<File> {
    let sid = current_user_sid_string()?;
    let sd = sddl_sd(&format!("D:P(A;;FA;;;{sid})"))?;
    let wide = encode_wide_nul(path.as_os_str())?;
    let sa = security_attributes(&sd);
    // SAFETY: `wide` is NUL-terminated UTF-16 and `sa` stays valid for the
    // synchronous `CreateFileW` call; returned handle is owned on success.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_DELETE,
            &raw const sa,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned kernel file handle.
    Ok(unsafe { File::from_raw_handle(raw) })
}

/// Queries the server process id of an active local named pipe without
/// inspecting process command lines.
///
/// Returns `None` if the pipe does not exist, refuses connection, or does not
/// report a server PID.
#[must_use]
pub fn pipe_server_pid(pipe_name: &str) -> Option<u32> {
    if !pipe_name.starts_with(r"\\.\pipe\") {
        return None;
    }
    let wide = encode_wide_nul(OsStr::new(pipe_name)).ok()?;
    // SAFETY: `wide` is NUL-terminated UTF-16; `SECURITY_IDENTIFICATION` keeps
    // the server from impersonating the caller while we read only the server PID.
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
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return None;
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned pipe client handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut pid: u32 = 0;
    // SAFETY: `handle` is an open named-pipe client handle and `pid` is writable.
    let ok = unsafe { GetNamedPipeServerProcessId(handle.as_raw_handle(), &raw mut pid) };
    (ok != 0 && pid != 0).then_some(pid)
}

/// Terminates `pid` and waits up to `timeout` for the process handle to signal.
///
/// Returns `true` if the process exited (or was already absent) within `timeout`.
#[must_use]
pub fn terminate_and_wait(pid: u32, timeout: Duration) -> bool {
    if pid == 0 {
        return true;
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(PROCESS_TERMINATE | SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        return unsafe { GetLastError() } == ERROR_INVALID_PARAMETER;
    }
    // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    // SAFETY: `handle` has `PROCESS_TERMINATE`.
    let _ = unsafe { TerminateProcess(handle.as_raw_handle(), 1) };
    let ms = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX - 1);
    // SAFETY: `handle` has `SYNCHRONIZE`.
    unsafe { WaitForSingleObject(handle.as_raw_handle(), ms) == WAIT_OBJECT_0 }
}

/// Returns the current system time as a 64-bit Win32 `FILETIME` (100-nanosecond
/// intervals since 1601-01-01 UTC), matching the clock used by `GetProcessTimes`.
#[must_use]
pub fn current_filetime() -> u64 {
    let mut ft = FileTime {
        low_date_time: 0,
        high_date_time: 0,
    };
    // SAFETY: `ft` is valid writable storage for `FileTime`.
    unsafe { GetSystemTimeAsFileTime(&raw mut ft) };
    (u64::from(ft.high_date_time) << 32) | u64::from(ft.low_date_time)
}

fn process_image_name(handle: *mut c_void) -> Option<String> {
    let mut len: usize = 512;
    while len <= 32_768 {
        let mut buf = vec![0u16; len];
        let mut out_len = u32::try_from(buf.len()).ok()?;
        // SAFETY: `handle` is open with `PROCESS_QUERY_LIMITED_INFORMATION`,
        // `buf` is writable for `out_len` `u16` elements, and flags=0 queries
        // the Win32 image path only (never command lines).
        let ok =
            unsafe { QueryFullProcessImageNameW(handle, 0, buf.as_mut_ptr(), &raw mut out_len) };
        if ok != 0 {
            let used = usize::try_from(out_len).ok()?.min(buf.len());
            return String::from_utf16(&buf[..used]).ok();
        }
        // SAFETY: Reads thread-local Win32 error set by `QueryFullProcessImageNameW`.
        if unsafe { GetLastError() } != ERROR_INSUFFICIENT_BUFFER {
            return None;
        }
        len = len.saturating_mul(2);
    }
    None
}

fn process_creation_filetime(handle: *mut c_void) -> Option<u64> {
    let zero = FileTime {
        low_date_time: 0,
        high_date_time: 0,
    };
    let (mut creation, mut exit, mut kernel, mut user) = (zero, zero, zero, zero);
    // SAFETY: `handle` is open with `PROCESS_QUERY_LIMITED_INFORMATION` and all
    // four output pointers reference valid writable `FileTime` values.
    let ok = unsafe {
        GetProcessTimes(
            handle,
            &raw mut creation,
            &raw mut exit,
            &raw mut kernel,
            &raw mut user,
        )
    };
    if ok == 0 {
        return None;
    }
    Some((u64::from(creation.high_date_time) << 32) | u64::from(creation.low_date_time))
}

/// Terminates `pid` ONLY if its live open process handle has an executable
/// basename matching `image_name_ci` (ASCII case-insensitive) and a creation
/// `FILETIME` at or after `min_creation_filetime`, then waits up to `timeout`.
#[must_use]
pub fn terminate_matching_process_and_wait(
    pid: u32,
    image_name_ci: &str,
    min_creation_filetime: u64,
    timeout: Duration,
) -> bool {
    if pid == 0 {
        return true;
    }
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE | SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        return unsafe { GetLastError() } == ERROR_INVALID_PARAMETER;
    }
    // SAFETY: `OpenProcess` succeeded and returned an owned process handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let Some(image) = process_image_name(handle.as_raw_handle()) else {
        return false;
    };
    let matches_image = Path::new(&image)
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| name.eq_ignore_ascii_case(image_name_ci));
    if !matches_image {
        return false;
    }
    let Some(created) = process_creation_filetime(handle.as_raw_handle()) else {
        return false;
    };
    if created < min_creation_filetime {
        return false;
    }
    // SAFETY: `handle` was opened with `PROCESS_TERMINATE` and verified above.
    let _ = unsafe { TerminateProcess(handle.as_raw_handle(), 1) };
    let ms = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX - 1);
    // SAFETY: `handle` has `SYNCHRONIZE`.
    unsafe { WaitForSingleObject(handle.as_raw_handle(), ms) == WAIT_OBJECT_0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    #[test]
    fn file_identity_tracks_regular_files_hardlinks_and_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let file_a = dir.path().join("a.txt");
        let file_b = dir.path().join("b.txt");
        std::fs::write(&file_a, b"hello world").unwrap();
        std::fs::hard_link(&file_a, &file_b).unwrap();

        let fa = open_file_no_follow(&file_a).unwrap();
        let fb = open_file_no_follow(&file_b).unwrap();
        let ia = file_identity(&fa).unwrap();
        let ib = file_identity(&fb).unwrap();
        assert_eq!(ia.id(), ib.id());
        assert_eq!(ia.links, 2);
        assert_eq!(ia.size, 11);
        assert!(!ia.is_reparse_point());
        assert!(!ia.is_dir());

        let mut head = [0u8; 5];
        read_exact_at(&fa, &mut head, 6).unwrap();
        assert_eq!(&head, b"world");

        let d = open_dir_no_follow(dir.path()).unwrap();
        let id = file_identity(&d).unwrap();
        assert!(id.is_dir());
        assert!(!id.is_reparse_point());
        assert!(open_dir_no_follow(&file_a).is_err());
    }

    #[test]
    fn private_dir_and_file_create_and_refuse_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let private = dir.path().join("nested").join("private");
        create_private_dir(&private).unwrap();
        // Idempotent when already a real directory.
        create_private_dir(&private).unwrap();

        let file_path = private.join("secret.json");
        let mut f = create_private_file_new(&file_path).unwrap();
        f.write_all(b"{\"ok\":true}").unwrap();
        drop(f);

        assert_eq!(
            create_private_file_new(&file_path).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            std::fs::read_to_string(&file_path).unwrap(),
            "{\"ok\":true}"
        );
    }

    #[test]
    fn terminate_matching_process_refuses_mismatched_image_or_older_start_time() {
        let now = current_filetime();
        assert!(now > 0);
        let me = std::process::id();
        // Mismatched executable basename must never be terminated.
        assert!(!terminate_matching_process_and_wait(
            me,
            "definitely-not-this-binary.exe",
            0,
            Duration::from_millis(50),
        ));
        // A process created before `min_creation_filetime` must never be terminated.
        let own_name = std::env::current_exe()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert!(!terminate_matching_process_and_wait(
            me,
            &own_name,
            u64::MAX,
            Duration::from_millis(50),
        ));
    }
}
