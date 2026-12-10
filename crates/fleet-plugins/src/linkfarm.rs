//! A session's *link farm*: stable plugin paths that can be re-pointed.
//!
//! Published roots are immutable, so a path to one never changes content. A
//! harness that can re-read plugin directories while it runs (Claude Code:
//! `reload_plugins` re-scans every `--plugin-dir`; verified live against
//! 2.1.316) is therefore launched with paths *inside the farm* instead:
//!
//! ```text
//! <store>/live/<owner-digest>/<plugin-name>  ->  ../../roots/<sha256>
//! ```
//!
//! Switching the plugin on, off or to a different skill selection is an
//! atomic swap of one symlink (create beside it, `rename` over it), followed
//! by the harness's own reload. Nothing under `roots/` is touched, and two
//! sessions never share a farm.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

/// Directory (under the store base) holding every farm.
const LIVE_DIR: &str = "live";

/// One owner's directory of re-pointable plugin links. Removes itself on drop.
#[derive(Debug)]
pub struct LinkFarm {
    dir: PathBuf,
}

impl LinkFarm {
    /// Creates (or reuses) the farm of `owner` under `store_base`.
    pub fn create(store_base: &Path, owner: &str) -> io::Result<Self> {
        let digest = Sha256::digest(owner.as_bytes());
        let dir = store_base
            .join(LIVE_DIR)
            .join(HEXLOWER.encode(&digest[..12]));
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    /// Removes every farm under `store_base`: crash leftovers, since farms
    /// only matter while the harness that loaded them runs. Call at startup,
    /// before any session is opened.
    pub fn sweep_all(store_base: &Path) {
        let live = store_base.join(LIVE_DIR);
        if let Err(e) = remove_farm_dir(&live)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(dir = %live.display(), error = %e, "could not sweep stale plugin links");
        }
    }

    /// The farm directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The path of the link called `name` (whether or not it exists yet).
    #[must_use]
    pub fn path_of(&self, name: &str) -> PathBuf {
        self.dir.join(link_name(name))
    }

    /// Points the link `name` at `root`, creating or atomically replacing it,
    /// and returns the link's path.
    pub fn point(&self, name: &str, root: &Path) -> io::Result<PathBuf> {
        let link = self.path_of(name);
        #[cfg(windows)]
        {
            win_junction::set_junction(root, &link)?;
            Ok(link)
        }
        #[cfg(not(windows))]
        {
            let tmp = self.dir.join(format!(
                ".{}.{}.{}",
                link_name(name),
                std::process::id(),
                unique()
            ));
            match fs::remove_file(&tmp) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            symlink(root, &tmp)?;
            if let Err(e) = fs::rename(&tmp, &link) {
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
            Ok(link)
        }
    }

    /// What the link `name` points at, if it exists.
    #[must_use]
    pub fn target_of(&self, name: &str) -> Option<PathBuf> {
        let target = fs::read_link(self.path_of(name)).ok()?;
        #[cfg(windows)]
        {
            Some(win_junction::strip_verbatim(&target))
        }
        #[cfg(not(windows))]
        {
            Some(target)
        }
    }
}

impl Drop for LinkFarm {
    fn drop(&mut self) {
        if let Err(e) = remove_farm_dir(&self.dir)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::debug!(dir = %self.dir.display(), error = %e, "could not remove plugin link directory");
        }
    }
}

#[cfg(not(windows))]
fn remove_farm_dir(dir: &Path) -> io::Result<()> {
    fs::remove_dir_all(dir)
}

#[cfg(windows)]
fn remove_farm_dir(dir: &Path) -> io::Result<()> {
    win_junction::remove_farm_dir(dir)
}

/// A file-system-safe, collision-free link name for a plugin name.
fn link_name(name: &str) -> String {
    let clean: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let clean = clean.trim_start_matches('.').trim_end_matches(['.', ' ']);
    if clean == name && !clean.is_empty() && !crate::path::is_windows_reserved_name(clean) {
        return clean.to_owned();
    }
    // Sanitizing changed the name (or it uses a Windows reserved device stem):
    // keep distinct names distinct and neutralize dotted reserved stems such
    // as `aux.ext`.
    let digest = Sha256::digest(name.as_bytes());
    let suffix = HEXLOWER.encode(&digest[..4]);
    let base = if clean.is_empty() {
        "plugin".to_owned()
    } else if crate::path::is_windows_reserved_name(clean) {
        clean.replace('.', "_")
    } else {
        clean.to_owned()
    };
    format!("{base}-{suffix}")
}

#[cfg(not(windows))]
fn unique() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(any(unix, windows)))]
fn symlink(_target: &Path, _link: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "live plugin links need symbolic links, which this platform build does not use",
    ))
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "isolated kernel32 FFI for unprivileged NTFS directory junctions (FSCTL_SET_REPARSE_POINT and RemoveDirectoryW)"
)]
mod win_junction {
    use std::ffi::{OsStr, c_void};
    use std::fs;
    use std::io;
    use std::mem::MaybeUninit;
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::fs::MetadataExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::path::{Path, PathBuf};
    use std::ptr;

    const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
    const FSCTL_SET_REPARSE_POINT: u32 = 0x0009_00A4;
    const MAXIMUM_REPARSE_DATA_BUFFER_SIZE: usize = 16 * 1024;
    const ERROR_ALREADY_EXISTS: u32 = 183;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    const FILE_SHARE_DELETE: u32 = 0x0000_0004;
    const OPEN_EXISTING: u32 = 3;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct FileTime {
        low: u32,
        high: u32,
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
        fn CreateDirectoryW(path: *const u16, sa: *const c_void) -> i32;
        fn RemoveDirectoryW(path: *const u16) -> i32;
        fn CreateFileW(
            name: *const u16,
            desired_access: u32,
            share_mode: u32,
            sa: *const c_void,
            creation_disposition: u32,
            flags_and_attributes: u32,
            template_file: *mut c_void,
        ) -> *mut c_void;
        fn GetFileInformationByHandle(file: *mut c_void, info: *mut ByHandleFileInformation)
        -> i32;
        fn DeviceIoControl(
            device: *mut c_void,
            io_control_code: u32,
            in_buffer: *const c_void,
            in_buffer_size: u32,
            out_buffer: *mut c_void,
            out_buffer_size: u32,
            bytes_returned: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
        fn GetLastError() -> u32;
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

    pub(super) fn strip_verbatim(path: &Path) -> PathBuf {
        let Some(text) = path.to_str() else {
            return path.to_path_buf();
        };
        if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
            PathBuf::from(format!(r"\\{rest}"))
        } else if let Some(rest) = text.strip_prefix(r"\\?\") {
            PathBuf::from(rest)
        } else {
            path.to_path_buf()
        }
    }

    fn normalize_target(target: &Path) -> io::Result<(Vec<u16>, Vec<u16>)> {
        let resolved = fs::canonicalize(target).or_else(|_| std::path::absolute(target))?;
        let stripped = strip_verbatim(&resolved);
        if stripped
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "junction target path contains unresolved parent directory segments",
            ));
        }
        let text = stripped
            .to_str()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "junction target path is not valid UTF-8",
                )
            })?
            .replace('/', r"\");
        if text.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "junction target path contains an embedded NUL character",
            ));
        }
        let substitute = if let Some(rest) = text.strip_prefix(r"\\") {
            format!(r"\??\UNC\{rest}")
        } else {
            format!(r"\??\{text}")
        };
        Ok((
            substitute.encode_utf16().collect(),
            text.encode_utf16().collect(),
        ))
    }

    fn build_mount_point_reparse_buffer(target: &Path) -> io::Result<Vec<u8>> {
        let (sub_units, print_units) = normalize_target(target)?;
        let sub_bytes = sub_units
            .len()
            .checked_mul(2)
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "junction target path too long")
            })?;
        let print_bytes = print_units
            .len()
            .checked_mul(2)
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "junction target path too long")
            })?;
        let print_offset = sub_bytes.checked_add(2).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "junction target path too long")
        })?;
        let data_len = 8u16
            .checked_add(print_offset)
            .and_then(|n| n.checked_add(print_bytes))
            .and_then(|n| n.checked_add(2))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "junction target path too long")
            })?;
        let total_len = 8usize + usize::from(data_len);
        if total_len > MAXIMUM_REPARSE_DATA_BUFFER_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "junction reparse buffer exceeds 16 KiB Win32 limit",
            ));
        }

        let mut buf = Vec::with_capacity(total_len);
        // REPARSE_DATA_BUFFER header (8 bytes).
        buf.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_ne_bytes());
        buf.extend_from_slice(&data_len.to_ne_bytes());
        buf.extend_from_slice(&0u16.to_ne_bytes());
        // MountPointReparseBuffer header (8 bytes).
        buf.extend_from_slice(&0u16.to_ne_bytes()); // SubstituteNameOffset
        buf.extend_from_slice(&sub_bytes.to_ne_bytes());
        buf.extend_from_slice(&print_offset.to_ne_bytes());
        buf.extend_from_slice(&print_bytes.to_ne_bytes());
        // PathBuffer: substitute + NUL, print + NUL.
        for unit in sub_units {
            buf.extend_from_slice(&unit.to_ne_bytes());
        }
        buf.extend_from_slice(&0u16.to_ne_bytes());
        for unit in print_units {
            buf.extend_from_slice(&unit.to_ne_bytes());
        }
        buf.extend_from_slice(&0u16.to_ne_bytes());
        debug_assert_eq!(buf.len(), total_len);
        Ok(buf)
    }

    fn open_reparse_dir(wide: &[u16], access: u32) -> io::Result<OwnedHandle> {
        // SAFETY: `wide` is NUL-terminated UTF-16; returns an owned handle or
        // `INVALID_HANDLE_VALUE`.
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                access,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                ptr::null_mut(),
            )
        };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `CreateFileW` succeeded and returned an owned kernel handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }

    fn apply_reparse_point(handle: &OwnedHandle, buf: &[u8]) -> io::Result<()> {
        let len = u32::try_from(buf.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "reparse buffer length overflow",
            )
        })?;
        let mut returned: u32 = 0;
        // SAFETY: `handle` is an open reparse-point directory handle with
        // `GENERIC_WRITE`, `buf` is valid for `len` bytes, and `returned` is
        // writable for this synchronous `DeviceIoControl` call.
        let ok = unsafe {
            DeviceIoControl(
                handle.as_raw_handle(),
                FSCTL_SET_REPARSE_POINT,
                buf.as_ptr().cast(),
                len,
                ptr::null_mut(),
                0,
                &raw mut returned,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Creates a new NTFS directory junction at `link` pointing to `target`, or
    /// atomically updates an existing junction in place via
    /// `FSCTL_SET_REPARSE_POINT`. Refuses to overwrite a non-reparse directory
    /// or regular file.
    pub(super) fn set_junction(target: &Path, link: &Path) -> io::Result<()> {
        let buf = build_mount_point_reparse_buffer(target)?;
        let wide = encode_wide_nul(link.as_os_str())?;

        // SAFETY: `wide` is NUL-terminated UTF-16.
        let created = unsafe { CreateDirectoryW(wide.as_ptr(), ptr::null()) } != 0;
        if created {
            let result = open_reparse_dir(&wide, GENERIC_WRITE)
                .and_then(|handle| apply_reparse_point(&handle, &buf));
            if let Err(error) = result {
                // Roll back the empty directory so we never leave a real directory behind.
                // SAFETY: `wide` is NUL-terminated UTF-16.
                let _ = unsafe { RemoveDirectoryW(wide.as_ptr()) };
                return Err(error);
            }
            return Ok(());
        }

        // SAFETY: Reads thread-local Win32 error set by `CreateDirectoryW`.
        let err = unsafe { GetLastError() };
        if err != ERROR_ALREADY_EXISTS {
            return Err(io::Error::from_raw_os_error(
                i32::try_from(err).unwrap_or(0),
            ));
        }

        let handle = open_reparse_dir(&wide, GENERIC_WRITE | FILE_READ_ATTRIBUTES)?;
        let mut info = MaybeUninit::<ByHandleFileInformation>::zeroed();
        // SAFETY: `handle` is an open handle with `FILE_READ_ATTRIBUTES` and
        // `info` is valid writable storage for `ByHandleFileInformation`.
        let ok = unsafe { GetFileInformationByHandle(handle.as_raw_handle(), info.as_mut_ptr()) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `GetFileInformationByHandle` succeeded and initialized `info`.
        let attrs = unsafe { info.assume_init() }.file_attributes;
        let is_dir_reparse =
            (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 && (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        if !is_dir_reparse {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "existing path is not an NTFS directory junction",
            ));
        }
        apply_reparse_point(&handle, &buf)
    }

    fn remove_dir_only(path: &Path) -> io::Result<()> {
        let wide = encode_wide_nul(path.as_os_str())?;
        // SAFETY: `wide` is NUL-terminated UTF-16. `RemoveDirectoryW` deletes
        // a junction entry itself without traversing into its target.
        if unsafe { RemoveDirectoryW(wide.as_ptr()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Removes a link-farm directory tree without ever descending into NTFS
    /// directory junctions or touching target roots.
    pub(super) fn remove_farm_dir(dir: &Path) -> io::Result<()> {
        let meta = match fs::symlink_metadata(dir) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let attrs = meta.file_attributes();
        if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                remove_dir_only(dir)
            } else {
                fs::remove_file(dir)
            };
        }
        if (attrs & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return fs::remove_file(dir);
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let entry_meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let entry_attrs = entry_meta.file_attributes();
            if (entry_attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                if (entry_attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                    remove_dir_only(&path)?;
                } else {
                    fs::remove_file(&path)?;
                }
            } else if (entry_attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                remove_farm_dir(&path)?;
            } else {
                fs::remove_file(&path)?;
            }
        }
        remove_dir_only(dir)
    }
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;

    #[test]
    fn points_replaces_and_cleans_up() {
        let base = tempfile::tempdir().unwrap();
        let a = base.path().join("roots/a");
        let b = base.path().join("roots/b");
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        fs::write(a.join("keep.txt"), b"root-a").unwrap();
        fs::write(b.join("keep.txt"), b"root-b").unwrap();
        let farm_dir;
        {
            let farm = LinkFarm::create(base.path(), "session:1").unwrap();
            farm_dir = farm.dir().to_path_buf();
            let link = farm.point("demo", &a).unwrap();
            assert_eq!(farm.target_of("demo").unwrap(), a);
            assert_eq!(fs::read_to_string(link.join("keep.txt")).unwrap(), "root-a");
            let again = farm.point("demo", &b).unwrap();
            assert_eq!(link, again, "same stable path");
            assert_eq!(farm.target_of("demo").unwrap(), b);
            assert_eq!(fs::read_to_string(link.join("keep.txt")).unwrap(), "root-b");
            // Only the link itself is left behind (no temp files).
            assert_eq!(fs::read_dir(farm.dir()).unwrap().count(), 1);
        }
        assert!(!farm_dir.exists(), "dropping the farm removes its links");
        assert_eq!(fs::read_to_string(a.join("keep.txt")).unwrap(), "root-a");
        assert_eq!(fs::read_to_string(b.join("keep.txt")).unwrap(), "root-b");
    }

    #[cfg(windows)]
    #[test]
    fn refuses_to_overwrite_non_reparse_directory() {
        let base = tempfile::tempdir().unwrap();
        let target = base.path().join("roots").join("a");
        fs::create_dir_all(&target).unwrap();
        let farm = LinkFarm::create(base.path(), "session:2").unwrap();
        let real_dir = farm.path_of("demo");
        fs::create_dir_all(&real_dir).unwrap();
        fs::write(real_dir.join("sentinel.txt"), b"untouched").unwrap();

        let err = farm.point("demo", &target).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(
            fs::read_to_string(real_dir.join("sentinel.txt")).unwrap(),
            "untouched"
        );
    }

    #[cfg(windows)]
    #[test]
    fn junction_normalizes_dot_and_parent_segments_in_target() {
        let base = tempfile::tempdir().unwrap();
        let target = base.path().join("roots").join("a");
        let sibling = base.path().join("roots").join("sub");
        fs::create_dir_all(&target).unwrap();
        fs::create_dir_all(&sibling).unwrap();
        fs::write(target.join("payload.txt"), b"normalized").unwrap();

        let dotdot_target = sibling.join("..").join(".").join("a");
        let farm = LinkFarm::create(base.path(), "session:3").unwrap();
        let link = farm.point("demo", &dotdot_target).unwrap();
        assert_eq!(
            fs::read_to_string(link.join("payload.txt")).unwrap(),
            "normalized"
        );
    }

    #[test]
    fn names_are_sanitized_without_collisions() {
        assert_eq!(link_name("ud-perf"), "ud-perf");
        let a = link_name("a/b");
        let b = link_name("a_b");
        assert_ne!(a, b);
        assert!(!a.contains('/'));
        assert!(!link_name("..").starts_with('.'));
        for bad in ["CON", "aux.ext", "NUL.", "com1", "foo.", "foo "] {
            let out = link_name(bad);
            assert!(
                !crate::path::is_windows_reserved_name(&out),
                "{bad} -> {out}"
            );
            assert!(!out.ends_with(['.', ' ']), "{bad} -> {out}");
            assert_ne!(out, bad, "{bad}");
        }
        assert_ne!(link_name("foo."), link_name("foo"));
        assert_ne!(link_name("CON"), link_name("con"));
    }

    #[test]
    fn farms_of_different_owners_do_not_overlap_and_sweep_clears_all() {
        let base = tempfile::tempdir().unwrap();
        let one = LinkFarm::create(base.path(), "a").unwrap();
        let two = LinkFarm::create(base.path(), "b").unwrap();
        assert_ne!(one.dir(), two.dir());
        LinkFarm::sweep_all(base.path());
        assert!(!one.dir().exists() && !two.dir().exists());
    }
}
