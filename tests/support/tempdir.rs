//! Temporary test roots that can contain read-only plugin trees.
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the shared guard owns and cleans up the raw temporary directory"
)]

use std::ffi::OsStr;
use std::io;
use std::path::Path;

pub use tempfile::NamedTempFile;

#[cfg(unix)]
use rustix::fd::{AsFd as _, BorrowedFd};
#[cfg(unix)]
use rustix::fs::{Dir, Mode, OFlags, fchmod, fstat, open, openat};
#[cfg(unix)]
use std::{fs, os::unix::fs::MetadataExt as _, path::PathBuf};

#[cfg(unix)]
const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

#[cfg(unix)]
#[derive(Debug)]
pub struct TempDir {
    path: PathBuf,
    root: fs::File,
    identity: (u64, u64),
}

#[cfg(windows)]
#[derive(Debug)]
pub struct TempDir {
    path: std::path::PathBuf,
    identity: (u64, u128),
}

#[cfg(not(any(unix, windows)))]
#[derive(Debug)]
pub struct TempDir(::tempfile::TempDir);

impl TempDir {
    fn wrap(temp: io::Result<::tempfile::TempDir>) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let temp = temp?;
            let path = temp.path();
            let created = fs::symlink_metadata(path)?;
            let root = fs::File::from(open(path, DIRECTORY_FLAGS, Mode::empty())?);
            let opened = root.metadata()?;
            let identity = (opened.dev(), opened.ino());
            if !created.is_dir() || identity != (created.dev(), created.ino()) {
                return Err(io::Error::other("temporary root changed while opening it"));
            }
            Ok(Self {
                path: temp.keep(),
                root,
                identity,
            })
        }
        #[cfg(windows)]
        {
            let temp = temp?;
            let abs = std::path::absolute(temp.path())?;
            let root = win::open_dir_no_follow(&abs, win::DIR_READ)?;
            let identity = win::stable_id(&root)?;
            Ok(Self {
                path: temp.keep(),
                identity,
            })
        }
        #[cfg(not(any(unix, windows)))]
        temp.map(Self)
    }

    pub fn new() -> io::Result<Self> {
        tempdir()
    }

    pub fn path(&self) -> &Path {
        #[cfg(any(unix, windows))]
        {
            &self.path
        }
        #[cfg(not(any(unix, windows)))]
        self.0.path()
    }

    #[cfg(unix)]
    fn check_root(&self) -> io::Result<()> {
        let current = fs::symlink_metadata(self.path())?;
        if !current.is_dir() || (current.dev(), current.ino()) != self.identity {
            return Err(io::Error::other("temporary root identity changed"));
        }
        Ok(())
    }

    #[cfg(unix)]
    fn remove(&self) -> io::Result<()> {
        self.check_root()?;
        repair_directory(self.root.as_fd());
        self.check_root()?;
        fs::remove_dir_all(self.path())
    }
}

impl AsRef<Path> for TempDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

#[cfg(windows)]
impl Drop for TempDir {
    fn drop(&mut self) {
        win::drop_tree(&self.path, self.identity);
    }
}

#[cfg(windows)]
pub use win::create_junction as create_ntfs_junction;

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "handle-relative Windows TempDir teardown pins 128-bit FileIdInfo and unlinks without following reparse points"
)]
mod win {
    use std::ffi::{OsStr, c_void};
    use std::fs::{File, OpenOptions};
    use std::io::{self, ErrorKind};
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _};
    use std::path::Path;
    use std::ptr::null_mut;

    pub(super) const DIR_READ: u32 = 0x0010_00A1;
    const DIR_DEL: u32 = DIR_READ | 0x0001_0100;
    const INVALID_H: *mut c_void = (-1isize) as *mut c_void;
    type H = *mut c_void;
    type U = u32;
    type I = i32;

    #[repr(C)]
    struct Us(u16, u16, *mut u16);
    #[repr(C)]
    struct Oa(U, H, *mut Us, U, H, H);

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(h: H, c: U, ib: H, il: U, ob: H, ol: U, br: *mut U, ov: H) -> I;
        fn GetFileInformationByHandleEx(f: H, cls: I, buf: H, len: U) -> I;
        fn SetFileInformationByHandle(f: H, cls: I, buf: H, len: U) -> I;
    }
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            h: *mut H,
            a: U,
            oa: *mut Oa,
            io: *mut [usize; 2],
            al: H,
            at: U,
            sh: U,
            dp: U,
            op: U,
            ea: H,
            el: U,
        ) -> I;
    }

    pub(super) fn stable_id(f: &File) -> io::Result<(u64, u128)> {
        let mut r = [0u64; 3];
        let p = r.as_mut_ptr().cast();
        // SAFETY: `r` is 24-byte aligned storage for `FILE_ID_INFO` (class 18).
        if unsafe { GetFileInformationByHandleEx(f.as_raw_handle(), 18, p, 24) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let id = u128::from(r[1]) | (u128::from(r[2]) << 64);
        (r[0] != 0 && id != 0)
            .then_some((r[0], id))
            .ok_or_else(|| ErrorKind::PermissionDenied.into())
    }
    fn attrs_of(f: &File, clear_ro: bool) -> io::Result<u32> {
        let (mut bi, h) = ([0u64; 5], f.as_raw_handle());
        // SAFETY: `bi` is 40-byte storage for `FILE_BASIC_INFO` (class 0); `bi[4]` has attributes.
        if unsafe { GetFileInformationByHandleEx(h, 0, bi.as_mut_ptr().cast(), 40) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let a = (bi[4] & 0xFFFF_FFFF) as u32;
        if clear_ro && (a & 1) != 0 && (a & 0x0400) == 0 {
            let mut set = [0u64; 5];
            set[4] = u64::from(if (a & !1) == 0 { 0x80 } else { a & !1 });
            // SAFETY: `set` matches `FILE_BASIC_INFO` (class 0); `f` has `FILE_WRITE_ATTRIBUTES`.
            let _ = unsafe { SetFileInformationByHandle(h, 0, set.as_mut_ptr().cast(), 40) };
        }
        Ok(a)
    }
    fn open_raw(path: &Path, acc: u32) -> io::Result<File> {
        let mut o = OpenOptions::new();
        o.access_mode(acc).share_mode(7).custom_flags(0x0220_0000);
        o.open(path)
    }
    fn delete_handle(f: &File) -> io::Result<()> {
        let (h, mut ex, mut leg) = (f.as_raw_handle(), 3u32, 1u8);
        let (ep, lp) = ((&raw mut ex).cast(), (&raw mut leg).cast());
        // SAFETY: `ex` matches `FILE_DISPOSITION_INFO_EX` (21); `leg` matches `FILE_DISPOSITION_INFO` (4).
        let ok = unsafe {
            SetFileInformationByHandle(h, 21, ep, 4) != 0
                || SetFileInformationByHandle(h, 4, lp, 1) != 0
        };
        ok.then_some(()).ok_or_else(io::Error::last_os_error)
    }
    fn open_child_raw(dir: &File, name: &OsStr, acc: u32) -> io::Result<File> {
        let mut w: Vec<u16> = name.encode_wide().collect();
        let n = u16::try_from(w.len() * 2).map_err(|_| io::Error::from(ErrorKind::InvalidInput))?;
        let (mut us, len) = (
            Us(n, n, w.as_mut_ptr()),
            u32::try_from(size_of::<Oa>()).unwrap_or(0),
        );
        let (mut io, mut h, n0): ([usize; 2], H, H) = ([0; 2], null_mut(), null_mut());
        let mut oa = Oa(len, dir.as_raw_handle(), &raw mut us, 0x40, n0, n0);
        let (hp, op, ip) = (&raw mut h, &raw mut oa, &raw mut io);
        // SAFETY: `dir`, `oa`, `us` stay alive across `NtCreateFile`.
        let st = unsafe { NtCreateFile(hp, acc, op, ip, n0, 0, 7, 1, 0x0020_0020, n0, 0) };
        if st < 0 {
            return Err(match st.cast_unsigned() {
                0xC000_0034 | 0xC000_003A => ErrorKind::NotFound.into(),
                0xC000_0022 => ErrorKind::PermissionDenied.into(),
                u => io::Error::other(format!("NTSTATUS 0x{u:08x}")),
            });
        }
        // SAFETY: `NtCreateFile` succeeded with a valid handle.
        (!h.is_null() && h != INVALID_H)
            .then(|| unsafe { File::from_raw_handle(h) })
            .ok_or_else(|| io::Error::other("invalid handle"))
    }
    pub(super) fn open_dir_no_follow(path: &Path, acc: u32) -> io::Result<File> {
        let f = open_raw(path, acc)?;
        let a = attrs_of(&f, false)?;
        ((a & 0x0400) == 0 && (a & 0x0010) != 0)
            .then_some(f)
            .ok_or_else(|| ErrorKind::PermissionDenied.into())
    }
    fn remove_children(dir: &File, dir_path: &Path) -> io::Result<()> {
        for entry in std::fs::read_dir(dir_path)? {
            let Ok(entry) = entry else { continue };
            let name = entry.file_name();
            let child = match open_child_raw(dir, &name, DIR_DEL) {
                Ok(c) => c,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let a = attrs_of(&child, true)?;
            if (a & 0x0400) == 0 && (a & 0x0010) != 0 {
                remove_children(&child, &dir_path.join(&name))?;
            }
            delete_handle(&child)?;
        }
        Ok(())
    }
    pub(super) fn drop_tree(path: &Path, expected: (u64, u128)) {
        let Ok(abs) = std::path::absolute(path) else {
            return;
        };
        for i in 0..10 {
            let res = open_dir_no_follow(&abs, DIR_DEL).and_then(|root| {
                if stable_id(&root)? != expected {
                    return Err(ErrorKind::PermissionDenied.into());
                }
                let _ = attrs_of(&root, true)?;
                remove_children(&root, &abs)?;
                delete_handle(&root)
            });
            match res {
                Ok(()) => return,
                Err(e) if e.kind() == ErrorKind::NotFound => return,
                Err(e) if (e.kind() == ErrorKind::PermissionDenied && i == 0) || i == 9 => {
                    return eprintln!("cannot remove test directory {}: {e}", path.display());
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(20)),
            }
        }
    }
    pub fn create_junction(junction: &Path, target: &Path) -> io::Result<()> {
        std::fs::create_dir(junction)?;
        let can = target.canonicalize()?;
        let bad = |_| io::Error::from(ErrorKind::InvalidInput);
        let s = can.to_string_lossy();
        let pr = s.strip_prefix(r"\\?\").unwrap_or(&s);
        let sw: Vec<u16> = OsStr::new(&format!(r"\??\{pr}")).encode_wide().collect();
        let pw: Vec<u16> = OsStr::new(pr).encode_wide().collect();
        let sb = u16::try_from(sw.len() * 2).map_err(bad)?;
        let pb = u16::try_from(pw.len() * 2).map_err(bad)?;
        let mut buf = 0xA000_0003u32.to_le_bytes().to_vec();
        for u in [8 + sb + 2 + pb + 2, 0, 0, sb, sb + 2, pb]
            .into_iter()
            .chain(sw)
            .chain([0])
            .chain(pw)
            .chain([0])
        {
            buf.extend_from_slice(&u.to_le_bytes());
        }
        let (h, mut ret, n0) = (open_raw(junction, 0x4000_0000)?, 0u32, null_mut());
        let len = u32::try_from(buf.len()).map_err(bad)?;
        let bp = buf.as_mut_ptr().cast();
        // SAFETY: `h` is open for write on the junction directory; `buf` holds the reparse buffer.
        let ok = unsafe {
            DeviceIoControl(
                h.as_raw_handle(),
                0x0009_00A4,
                bp,
                len,
                n0,
                0,
                &raw mut ret,
                n0,
            )
        };
        (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
    }

    #[cfg(test)]
    mod tests {
        #[test]
        fn junction_inside_tempdir_does_not_delete_external_target() {
            let (out, inner) = (crate::tempdir().unwrap(), crate::tempdir().unwrap());
            let (sec, ip) = (out.path().join("keep.txt"), inner.path().to_path_buf());
            for p in [&sec, &ip.join("ro.txt")] {
                std::fs::write(p, b"x").unwrap();
                let mut perm = std::fs::metadata(p).unwrap().permissions();
                perm.set_readonly(true);
                std::fs::set_permissions(p, perm).unwrap();
            }
            crate::create_ntfs_junction(&ip.join("ext_link"), out.path()).unwrap();
            drop(inner);
            assert!(!ip.exists() && sec.exists());
            assert!(std::fs::metadata(&sec).unwrap().permissions().readonly());
        }
    }
}

#[cfg(unix)]
impl Drop for TempDir {
    fn drop(&mut self) {
        if let Err(error) = self.remove() {
            eprintln!(
                "cannot remove test directory {}: {error}",
                self.path().display()
            );
        }
    }
}

#[cfg(unix)]
fn repair_directory(directory: BorrowedFd<'_>) {
    let Ok(stat) = fstat(directory) else {
        return;
    };
    let mode = Mode::from_raw_mode(stat.st_mode);
    if !mode.contains(Mode::RWXU) && fchmod(directory, mode | Mode::RWXU).is_err() {
        return;
    }
    let Ok(entries) = Dir::read_from(directory) else {
        return;
    };
    for entry in entries.map_while(Result::ok) {
        let name = entry.file_name();
        if name != c"."
            && name != c".."
            && let Ok(child) = openat(directory, name, DIRECTORY_FLAGS, Mode::empty())
        {
            repair_directory(child.as_fd());
        }
    }
}

pub fn tempdir() -> io::Result<TempDir> {
    TempDir::wrap(::tempfile::tempdir())
}

pub fn tempdir_in(path: impl AsRef<Path>) -> io::Result<TempDir> {
    TempDir::wrap(::tempfile::tempdir_in(path))
}

#[derive(Debug, Default)]
pub struct Builder<'a>(::tempfile::Builder<'a, 'static>);

impl<'a> Builder<'a> {
    pub fn new() -> Self {
        Self(::tempfile::Builder::new())
    }

    pub fn prefix<S: AsRef<OsStr> + ?Sized>(&mut self, prefix: &'a S) -> &mut Self {
        self.0.prefix(prefix);
        self
    }

    pub fn tempdir(&self) -> io::Result<TempDir> {
        TempDir::wrap(self.0.tempdir())
    }

    pub fn tempdir_in(&self, path: impl AsRef<Path>) -> io::Result<TempDir> {
        TempDir::wrap(self.0.tempdir_in(path))
    }
}
