//! Isolated Windows filesystem identity, no-follow open, and process helpers.
#![expect(
    unsafe_code,
    reason = "isolated Win32 kernel32 FFI for open-handle identity and process verification"
)]

use std::ffi::{OsStr, OsString, c_void};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::MaybeUninit;
use std::os::windows::ffi::OsStringExt as _;
use std::os::windows::fs::{FileExt as _, OpenOptionsExt as _};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
pub const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
pub const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
const DIR_FLAGS: u32 = FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT;
const WAIT_OBJECT_0: u32 = 0;
const ERROR_INVALID_PARAMETER: u32 = 87;

type FileTime = [u32; 2];

#[repr(C)]
struct ByHandleFileInformation {
    attrs: u32,
    _t: [FileTime; 3],
    vol: u32,
    size_hi: u32,
    size_lo: u32,
    links: u32,
    idx_hi: u32,
    idx_lo: u32,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetFileInformationByHandle(f: *mut c_void, i: *mut ByHandleFileInformation) -> i32;
    fn GetLastError() -> u32;
    fn GetSystemTimeAsFileTime(ft: *mut FileTime);
    fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut c_void;
    fn QueryFullProcessImageNameW(p: *mut c_void, f: u32, s: *mut u16, n: *mut u32) -> i32;
    fn GetProcessTimes(
        p: *mut c_void,
        c: *mut FileTime,
        e: *mut FileTime,
        k: *mut FileTime,
        u: *mut FileTime,
    ) -> i32;
    fn TerminateProcess(p: *mut c_void, code: u32) -> i32;
    fn WaitForSingleObject(h: *mut c_void, ms: u32) -> u32;
}

/// Stable handle-level identity reported by `GetFileInformationByHandle`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    pub volume_serial: u32,
    pub file_index: u64,
    pub links: u32,
    pub attributes: u32,
    pub size: u64,
}

impl FileIdentity {
    #[must_use]
    pub const fn id(&self) -> (u64, u64) {
        (self.volume_serial as u64, self.file_index)
    }
    #[must_use]
    pub const fn is_reparse_point(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }
    #[must_use]
    pub const fn is_dir(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_DIRECTORY) != 0
    }
}

/// Queries handle-level identity for an open file or directory handle.
/// # Errors
/// Returns an OS error if `GetFileInformationByHandle` fails.
pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let mut info = MaybeUninit::<ByHandleFileInformation>::zeroed();
    // SAFETY: `file` owns a valid handle and `info` is writable aligned storage.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandle` succeeded and initialized `info`.
    let i = unsafe { info.assume_init() };
    Ok(FileIdentity {
        volume_serial: i.vol,
        file_index: (u64::from(i.idx_hi) << 32) | u64::from(i.idx_lo),
        links: i.links,
        attributes: i.attrs,
        size: (u64::from(i.size_hi) << 32) | u64::from(i.size_lo),
    })
}

fn check_opened(file: File, want_dir: bool) -> io::Result<File> {
    let id = file_identity(&file)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "reparse point",
        ));
    }
    if id.is_dir() != want_dir {
        return Err(if want_dir {
            io::ErrorKind::NotADirectory
        } else {
            io::ErrorKind::IsADirectory
        }
        .into());
    }
    Ok(file)
}

fn open_dir_share(path: &Path, share: u32) -> io::Result<File> {
    check_opened(
        OpenOptions::new()
            .access_mode(0x0080 | 0x0002_0000)
            .share_mode(share)
            .custom_flags(DIR_FLAGS)
            .open(path)?,
        true,
    )
}

/// Opens a regular file without following a reparse point.
/// # Errors
/// Returns `PermissionDenied`, `IsADirectory`, or an OS error.
pub fn open_file_no_follow(path: &Path) -> io::Result<File> {
    check_opened(
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?,
        false,
    )
}

/// Opens a directory handle without following a reparse point.
/// # Errors
/// Returns `PermissionDenied`, `NotADirectory`, or an OS error.
pub fn open_dir_no_follow(path: &Path) -> io::Result<File> {
    check_opened(
        OpenOptions::new()
            .read(true)
            .custom_flags(DIR_FLAGS)
            .open(path)?,
        true,
    )
}

/// Opens a directory handle without `FILE_SHARE_DELETE`.
/// # Errors
/// Returns `PermissionDenied`, `NotADirectory`, or an OS error.
pub fn open_dir_pinned_no_follow(path: &Path) -> io::Result<File> {
    open_dir_share(path, 0x0001 | 0x0002)
}

/// Opens a directory metadata handle with full sharing without following reparse points.
/// # Errors
/// Returns `PermissionDenied`, `NotADirectory`, or an OS error.
pub fn open_dir_metadata_no_follow(path: &Path) -> io::Result<File> {
    open_dir_share(path, 0x0001 | 0x0002 | 0x0004)
}

const fn ft_u64([lo, hi]: FileTime) -> u64 {
    ((hi as u64) << 32) | (lo as u64)
}

/// Returns the current system time as a Windows 64-bit `FILETIME`.
#[must_use]
pub fn current_filetime() -> u64 {
    let mut ft: FileTime = [0; 2];
    // SAFETY: `ft` is valid writable storage for `GetSystemTimeAsFileTime`.
    unsafe { GetSystemTimeAsFileTime(&raw mut ft) };
    ft_u64(ft)
}

fn open_proc(access: u32, pid: u32) -> Result<OwnedHandle, bool> {
    // SAFETY: `OpenProcess` takes integer arguments and returns null or an owned handle.
    let raw = unsafe { OpenProcess(access, 0, pid) };
    if raw.is_null() {
        // SAFETY: Reads thread-local Win32 error set by `OpenProcess`.
        return Err(unsafe { GetLastError() } == ERROR_INVALID_PARAMETER);
    }
    // SAFETY: `OpenProcess` succeeded and returned an owned handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// Terminates `pid` if its executable basename matches `image_name_ci` and its
/// creation time is at or after `min_creation_filetime`, then waits up to `timeout`.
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
    let proc = match open_proc(0x0001 | 0x1000 | 0x0010_0000, pid) {
        Ok(h) => h,
        Err(gone) => return gone,
    };
    let (mut buf, mut len) = (vec![0u16; 1024], 1024u32);
    // SAFETY: `proc` has `PROCESS_QUERY_LIMITED_INFORMATION` and `buf` holds `len` u16s.
    let ok = unsafe {
        QueryFullProcessImageNameW(proc.as_raw_handle(), 0, buf.as_mut_ptr(), &raw mut len)
    };
    if ok == 0 {
        return false;
    }
    let end = usize::try_from(len).unwrap_or(0).min(buf.len());
    let image = OsString::from_wide(&buf[..end]);
    let name_ok = Path::new(&image)
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|n| n.eq_ignore_ascii_case(image_name_ci));
    let mut ft: [FileTime; 4] = [[0; 2]; 4];
    // SAFETY: `proc` has `PROCESS_QUERY_LIMITED_INFORMATION` and `ft` holds 4 valid `FileTime`s.
    let times_ok = unsafe {
        let p = ft.as_mut_ptr();
        GetProcessTimes(proc.as_raw_handle(), p, p.add(1), p.add(2), p.add(3))
    } != 0;
    if !name_ok || !times_ok || ft_u64(ft[0]) < min_creation_filetime {
        return false;
    }
    // SAFETY: `proc` has `PROCESS_TERMINATE` and identity checks succeeded above.
    let _ = unsafe { TerminateProcess(proc.as_raw_handle(), 1) };
    let ms = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX - 1);
    // SAFETY: `proc` has `SYNCHRONIZE`.
    unsafe { WaitForSingleObject(proc.as_raw_handle(), ms) == WAIT_OBJECT_0 }
}

/// Reports whether a Windows process `pid` still exists and has not exited.
#[must_use]
pub fn process_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    match open_proc(0x1000 | 0x0010_0000, pid) {
        // SAFETY: `proc` is a valid process handle with `SYNCHRONIZE`.
        Ok(proc) => unsafe { WaitForSingleObject(proc.as_raw_handle(), 0) != WAIT_OBJECT_0 },
        Err(gone) => !gone,
    }
}

/// Reads exactly `buf.len()` bytes starting at `offset` without moving the file's cursor.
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
    path.to_str().map_or_else(
        || path.to_path_buf(),
        |s| PathBuf::from(crate::file_uri::strip_verbatim(s)),
    )
}

fn normalize_ci(path: &Path) -> String {
    crate::file_uri::strip_verbatim(&path.to_string_lossy())
        .replace('/', r"\")
        .to_ascii_lowercase()
}

/// Whether `path` is equal to or inside `root` on Windows.
#[must_use]
pub fn path_starts_with_ci(path: &Path, root: &Path) -> bool {
    strip_prefix_ci(path, root).is_some()
}

/// Whether two Windows paths refer to the same normalized path.
#[must_use]
pub fn path_eq_ci(a: &Path, b: &Path) -> bool {
    normalize_ci(a).trim_end_matches('\\') == normalize_ci(b).trim_end_matches('\\')
}

/// Strips `root` from `path` on Windows ignoring ASCII case, separators, and `\\?\`.
#[must_use]
pub fn strip_prefix_ci(path: &Path, root: &Path) -> Option<PathBuf> {
    let (p, r_own) = (normalize_ci(path), normalize_ci(root));
    let r = r_own.trim_end_matches('\\');
    let tail = (!r.is_empty()).then(|| p.strip_prefix(r))??;
    if tail.is_empty() {
        Some(PathBuf::new())
    } else {
        tail.strip_prefix('\\').map(PathBuf::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_identity_tracks_regular_files_hardlinks_and_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a.txt"), dir.path().join("b.txt"));
        std::fs::write(&a, b"hello world").unwrap();
        std::fs::hard_link(&a, &b).unwrap();
        let (fa, fb) = (
            open_file_no_follow(&a).unwrap(),
            open_file_no_follow(&b).unwrap(),
        );
        let (ia, ib) = (file_identity(&fa).unwrap(), file_identity(&fb).unwrap());
        assert_eq!(ia.id(), ib.id());
        assert_eq!(
            (ia.links, ia.size, ia.is_reparse_point(), ia.is_dir()),
            (2, 11, false, false)
        );
        let mut head = [0u8; 5];
        read_exact_at(&fa, &mut head, 6).unwrap();
        assert_eq!(&head, b"world");
        let id = file_identity(&open_dir_no_follow(dir.path()).unwrap()).unwrap();
        assert!(id.is_dir() && !id.is_reparse_point() && open_dir_no_follow(&a).is_err());
    }
}
