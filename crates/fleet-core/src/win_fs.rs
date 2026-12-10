//! Isolated Windows filesystem identity and no-follow open helpers.
//!
//! Uses only `kernel32!GetFileInformationByHandle` (no extra crate dependency)
//! plus standard library `OpenOptionsExt` / `FileExt`.
#![expect(
    unsafe_code,
    reason = "isolated Win32 GetFileInformationByHandle FFI for open-handle identity and link count"
)]

use std::ffi::c_void;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::MaybeUninit;
use std::os::windows::fs::{FileExt as _, OpenOptionsExt as _};
use std::os::windows::io::AsRawHandle as _;
use std::path::{Path, PathBuf};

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

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetFileInformationByHandle(file: *mut c_void, info: *mut ByHandleFileInformation) -> i32;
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
