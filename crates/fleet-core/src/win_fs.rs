//! Isolated Windows filesystem identity, no-follow open, and process helpers.
#![expect(
    unsafe_code,
    reason = "isolated Win32 kernel32/advapi32/bcrypt FFI for handle identity and process helpers"
)]

use std::ffi::{OsStr, OsString, c_void};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{MaybeUninit, size_of, size_of_val};
use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::windows::fs::{FileExt as _, OpenOptionsExt as _};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::time::Duration;

pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
pub const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
pub const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
const SHARE_ALL: u32 = 0x0007;
const INVALID_H: *mut c_void = (-1isize) as *mut c_void;
type Ft = [u32; 2];
type H = *mut c_void;

#[repr(C)]
struct ByHandleFileInfo {
    attrs: u32,
    _t: [u32; 6],
    vol: u32,
    sz: [u32; 2],
    links: u32,
    idx: [u32; 2],
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateFileW(n: *const u16, a: u32, s: u32, sa: H, d: u32, f: u32, t: H) -> H;
    fn GetCurrentProcess() -> H;
    fn GetFileInformationByHandle(f: H, i: *mut ByHandleFileInfo) -> i32;
    fn GetLastError() -> u32;
    fn GetNamedPipeServerProcessId(p: H, pid: *mut u32) -> i32;
    fn GetProcessTimes(p: H, c: *mut Ft, e: *mut Ft, k: *mut Ft, u: *mut Ft) -> i32;
    fn GetSystemTimeAsFileTime(ft: *mut Ft);
    fn LocalFree(m: H) -> H;
    fn OpenProcess(a: u32, inh: i32, pid: u32) -> H;
    fn QueryFullProcessImageNameW(p: H, f: u32, s: *mut u16, n: *mut u32) -> i32;
    fn ReOpenFile(h: H, a: u32, s: u32, f: u32) -> H;
    fn TerminateProcess(p: H, code: u32) -> i32;
    fn WaitForSingleObject(h: H, ms: u32) -> u32;
}
#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(p: H, a: u32, o: *mut H) -> i32;
    fn GetTokenInformation(t: H, c: u32, b: H, l: u32, r: *mut u32) -> i32;
    fn ConvertSidToStringSidW(s: H, o: *mut *mut u16) -> i32;
}
#[link(name = "bcrypt")]
unsafe extern "system" {
    fn BCryptOpenAlgorithmProvider(a: *mut H, id: *const u16, i: *const u16, f: u32) -> i32;
    fn BCryptHash(a: H, s: *mut u8, sl: u32, i: *const u8, il: u32, o: *mut u8, ol: u32) -> i32;
    fn BCryptCloseAlgorithmProvider(a: H, f: u32) -> i32;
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
    /// Returns `(volume_serial, file_index)` or fails closed when either is zero.
    /// # Errors
    /// Returns `PermissionDenied` when the volume serial or file index is zero.
    pub fn stable_id(&self) -> io::Result<(u64, u64)> {
        (self.volume_serial != 0 && self.file_index != 0)
            .then_some((u64::from(self.volume_serial), self.file_index))
            .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "no file id"))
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
    let mut info = MaybeUninit::<ByHandleFileInfo>::zeroed();
    // SAFETY: `file` owns a valid handle and `info` is writable aligned storage.
    let i = unsafe {
        if GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) == 0 {
            return Err(io::Error::last_os_error());
        }
        info.assume_init()
    };
    Ok(FileIdentity {
        volume_serial: i.vol,
        file_index: (u64::from(i.idx[0]) << 32) | u64::from(i.idx[1]),
        links: i.links,
        attributes: i.attrs,
        size: (u64::from(i.sz[0]) << 32) | u64::from(i.sz[1]),
    })
}
fn open_nf(path: &Path, acc: u32, sh: u32, dir: bool) -> io::Result<File> {
    let fl = FILE_FLAG_OPEN_REPARSE_POINT | if dir { FILE_FLAG_BACKUP_SEMANTICS } else { 0 };
    let f = OpenOptions::new()
        .access_mode(acc)
        .share_mode(sh)
        .custom_flags(fl)
        .open(path)?;
    let id = file_identity(&f)?;
    if id.is_reparse_point() {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "reparse"));
    }
    if id.is_dir() == dir {
        return Ok(f);
    }
    Err(if dir {
        io::ErrorKind::NotADirectory
    } else {
        io::ErrorKind::IsADirectory
    }
    .into())
}
/// # Errors
/// Fails on reparse points, wrong type, or OS errors.
pub fn open_file_no_follow(path: &Path) -> io::Result<File> {
    open_nf(path, 0x8000_0000, SHARE_ALL, false)
}
/// # Errors
/// Fails on reparse points, wrong type, or OS errors.
pub fn open_dir_pinned_no_follow(path: &Path) -> io::Result<File> {
    open_nf(path, 0x0002_0080, 0x0003, true)
}
/// # Errors
/// Fails on reparse points, wrong type, or OS errors.
pub fn open_dir_metadata_no_follow(path: &Path) -> io::Result<File> {
    open_nf(path, 0x0002_0080, SHARE_ALL, true)
}
const fn ft_u64([lo, hi]: Ft) -> u64 {
    ((hi as u64) << 32) | (lo as u64)
}
#[must_use]
pub fn current_filetime() -> u64 {
    let mut ft: Ft = [0; 2];
    // SAFETY: `ft` is writable storage for `GetSystemTimeAsFileTime`.
    unsafe { GetSystemTimeAsFileTime(&raw mut ft) };
    ft_u64(ft)
}
fn open_proc(access: u32, pid: u32) -> Result<OwnedHandle, bool> {
    // SAFETY: `OpenProcess` returns null or an owned handle; `GetLastError` is thread-local.
    unsafe {
        let raw = OpenProcess(access, 0, pid);
        if raw.is_null() {
            Err(GetLastError() == 87)
        } else {
            Ok(OwnedHandle::from_raw_handle(raw))
        }
    }
}
/// Terminates `pid` if its image matches `name` and creation time >= `min_ft`.
#[must_use]
pub fn terminate_matching_process_and_wait(pid: u32, name: &str, min_ft: u64, t: Duration) -> bool {
    if pid == 0 {
        return true;
    }
    let proc = match open_proc(0x0010_1001, pid) {
        Ok(h) => h,
        Err(gone) => return gone,
    };
    let (h, mut buf, mut len) = (proc.as_raw_handle(), vec![0u16; 1024], 1024u32);
    // SAFETY: `h` has `PROCESS_QUERY_LIMITED_INFORMATION` and `buf` holds `len` u16s.
    if unsafe { QueryFullProcessImageNameW(h, 0, buf.as_mut_ptr(), &raw mut len) } == 0 {
        return false;
    }
    let n = usize::try_from(len).unwrap_or(0).min(buf.len());
    let img = OsString::from_wide(&buf[..n]);
    let ok = Path::new(&img)
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|s| s.eq_ignore_ascii_case(name));
    let mut ft: [Ft; 4] = [[0; 2]; 4];
    let p = ft.as_mut_ptr();
    // SAFETY: `h` has `PROCESS_QUERY_LIMITED_INFORMATION` and `ft` holds 4 `Ft`s.
    let t_ok = unsafe { GetProcessTimes(h, p, p.add(1), p.add(2), p.add(3)) } != 0;
    if !ok || !t_ok || ft_u64(ft[0]) < min_ft {
        return false;
    }
    let ms = u32::try_from(t.as_millis()).unwrap_or(u32::MAX - 1);
    // SAFETY: `h` has `PROCESS_TERMINATE | SYNCHRONIZE` and identity checks succeeded.
    unsafe {
        let _ = TerminateProcess(h, 1);
        WaitForSingleObject(h, ms) == 0
    }
}
/// Reports whether a Windows process `pid` still exists and has not exited.
#[must_use]
pub fn process_is_alive(pid: u32) -> bool {
    pid != 0
        && match open_proc(0x0010_1000, pid) {
            // SAFETY: `p` is a valid process handle with `SYNCHRONIZE`.
            Ok(p) => unsafe { WaitForSingleObject(p.as_raw_handle(), 0) != 0 },
            Err(gone) => !gone,
        }
}
/// Reads `buf.len()` bytes at `offset` on a reopened handle so `file`'s cursor never moves.
/// # Errors
/// Returns `UnexpectedEof` or an OS error.
pub fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    // SAFETY: `file` owns a valid handle; `ReOpenFile` returns an independent handle or invalid.
    let reopened = unsafe {
        let raw = ReOpenFile(file.as_raw_handle(), 0x0012_0089, SHARE_ALL, 0);
        if raw == INVALID_H {
            return Err(io::Error::last_os_error());
        }
        File::from_raw_handle(raw)
    };
    while !buf.is_empty() {
        let n = reopened.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        buf = &mut buf[n..];
        offset = offset.saturating_add(n as u64);
    }
    Ok(())
}
/// Queries the server PID of a local Windows named pipe (`\\.\pipe\...`).
#[must_use]
pub fn named_pipe_server_pid(pipe: &Path) -> Option<u32> {
    let t = pipe
        .to_str()
        .filter(|t| t.starts_with(r"\\.\pipe\") && !t.contains('\0'))?;
    let w: Vec<u16> = OsStr::new(t).encode_wide().chain(Some(0)).collect();
    let mut pid = 0u32;
    // SAFETY: `w` is NUL-terminated UTF-16; `FILE_READ_ATTRIBUTES` + identification SQOS.
    let ok = unsafe {
        let r = CreateFileW(w.as_ptr(), 0x80, 0, null_mut(), 3, 0x0011_0000, null_mut());
        if r == INVALID_H {
            return None;
        }
        let h = OwnedHandle::from_raw_handle(r);
        GetNamedPipeServerProcessId(h.as_raw_handle(), &raw mut pid)
    };
    (ok != 0 && pid > 0).then_some(pid)
}
/// Probes the server PID of the deterministic daemon named pipe for `home`.
#[must_use]
pub fn home_pipe_server_pid(home: &Path) -> Option<u32> {
    const W: usize = 128usize.div_ceil(size_of::<usize>());
    let (mut raw, mut buf, mut need, mut wide) = (null_mut(), [0usize; W], 0u32, null_mut::<u16>());
    let cap = u32::try_from(size_of_val(&buf)).unwrap_or(0);
    // SAFETY: `GetCurrentProcess` is valid; `buf` (`cap` bytes >= 128) holds `TOKEN_USER` + SID.
    let sid = unsafe {
        if OpenProcessToken(GetCurrentProcess(), 0x0008, &raw mut raw) == 0 {
            return None;
        }
        let tok = OwnedHandle::from_raw_handle(raw);
        let (th, bp) = (tok.as_raw_handle(), buf.as_mut_ptr().cast());
        let ok = GetTokenInformation(th, 1, bp, cap, &raw mut need);
        let bad = ok == 0 || usize::try_from(need).unwrap_or(0) < size_of::<usize>() || buf[0] == 0;
        if bad || ConvertSidToStringSidW(buf[0] as H, &raw mut wide) == 0 || wide.is_null() {
            return None;
        }
        let mut n = 0;
        while *wide.add(n) != 0 {
            n += 1;
        }
        let s = String::from_utf16_lossy(std::slice::from_raw_parts(wide, n));
        LocalFree(wide.cast());
        s
    };
    let c = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    let norm = crate::file_uri::strip_verbatim(&c.to_string_lossy()).to_ascii_lowercase();
    let data = [sid.as_bytes(), &[0], norm.as_bytes()].concat();
    let (mut alg, sha, mut out) = (null_mut(), [83u16, 72, 65, 50, 53, 54, 0], [0u8; 32]);
    // SAFETY: `sha` is NUL-terminated `"SHA256"`; `BCryptOpen/Hash/Close` use valid buffers.
    let st = unsafe {
        if BCryptOpenAlgorithmProvider(&raw mut alg, sha.as_ptr(), null_mut(), 0) != 0 {
            return None;
        }
        let r = u32::try_from(data.len()).map_or(-1, |l| {
            BCryptHash(alg, null_mut(), 0, data.as_ptr(), l, out.as_mut_ptr(), 32)
        });
        BCryptCloseAlgorithmProvider(alg, 0);
        r
    };
    let p: [u8; 8] = out[..8].try_into().ok()?;
    let pipe = (st == 0)
        .then(|| PathBuf::from(format!(r"\\.\pipe\fleetd-{:016x}", u64::from_be_bytes(p))))?;
    named_pipe_server_pid(&pipe)
}
#[must_use]
pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    path.to_str().map_or_else(
        || path.to_path_buf(),
        |s| PathBuf::from(crate::file_uri::strip_verbatim(s)),
    )
}
fn norm_ci(path: &Path) -> String {
    crate::file_uri::strip_verbatim(&path.to_string_lossy())
        .replace('/', r"\")
        .to_ascii_lowercase()
}
#[must_use]
pub fn path_starts_with_ci(path: &Path, root: &Path) -> bool {
    strip_prefix_ci(path, root).is_some()
}
#[must_use]
pub fn path_eq_ci(a: &Path, b: &Path) -> bool {
    norm_ci(a).trim_end_matches('\\') == norm_ci(b).trim_end_matches('\\')
}
#[must_use]
pub fn strip_prefix_ci(path: &Path, root: &Path) -> Option<PathBuf> {
    let (p, r_own) = (norm_ci(path), norm_ci(root));
    let r = r_own.trim_end_matches('\\');
    let t = (!r.is_empty()).then(|| p.strip_prefix(r))??;
    t.is_empty()
        .then(PathBuf::new)
        .or_else(|| t.strip_prefix('\\').map(PathBuf::from))
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Seek as _, SeekFrom};

    use super::*;

    #[test]
    fn handle_identity_stable_id_and_cursor_free_read_contract() {
        for (volume_serial, file_index) in [(0, 0), (0, 1), (1, 0)] {
            let s = FileIdentity {
                volume_serial,
                file_index,
                links: 1,
                attributes: 0,
                size: 0,
            };
            assert_eq!(
                s.stable_id().unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a.txt"), dir.path().join("b.txt"));
        std::fs::write(&a, b"hello world").unwrap();
        std::fs::hard_link(&a, &b).unwrap();
        let mut fa = open_file_no_follow(&a).unwrap();
        let fb = open_file_no_follow(&b).unwrap();
        let (ia, ib) = (file_identity(&fa).unwrap(), file_identity(&fb).unwrap());
        assert_eq!(ia.stable_id().unwrap(), ib.stable_id().unwrap());
        assert_eq!(
            (ia.links, ia.size, ia.is_reparse_point(), ia.is_dir()),
            (2, 11, false, false)
        );
        fa.seek(SeekFrom::Start(2)).unwrap();
        let (mut head, mut next, mut ro_buf) = ([0u8; 5], [0u8; 1], [0u8; 5]);
        read_exact_at(&fa, &mut head, 6).unwrap();
        assert_eq!((&head, fa.stream_position().unwrap()), (b"world", 2));
        fa.read_exact(&mut next).unwrap();
        let ro = OpenOptions::new()
            .read(true)
            .share_mode(1)
            .open(&a)
            .unwrap();
        read_exact_at(&ro, &mut ro_buf, 0).unwrap();
        let id = file_identity(&open_dir_metadata_no_follow(dir.path()).unwrap()).unwrap();
        assert_eq!(
            (&next, &ro_buf, id.is_dir(), id.is_reparse_point()),
            (b"l", b"hello", true, false)
        );
        assert!(open_dir_metadata_no_follow(&a).is_err());
    }
}
