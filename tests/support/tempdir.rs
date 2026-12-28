//! Temporary test roots that can contain read-only plugin trees.
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the shared guard owns and cleans up the raw temporary directory"
)]

use std::ffi::OsStr;
use std::io;
use std::path::Path;

mod log_capture;
pub use log_capture::keep_log_lines;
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
    _raw: ::tempfile::TempDir,
    path: std::path::PathBuf,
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
            let raw = temp?;
            let p = std::fs::canonicalize(raw.path())?;
            let s = p.to_str().and_then(|s| s.strip_prefix(r"\\?\"));
            let ok = |b: &[u8]| matches!(b, [c, b':', b'\\', ..] if c.is_ascii_alphabetic());
            let out = s.filter(|s| ok(s.as_bytes())).map(Into::into);
            let path = out.unwrap_or(p);
            Ok(Self { _raw: raw, path })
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
    #[cfg(windows)]
    win::ensure_owner()?;
    TempDir::wrap(::tempfile::tempdir())
}

pub fn tempdir_in(path: impl AsRef<Path>) -> io::Result<TempDir> {
    #[cfg(windows)]
    win::ensure_owner()?;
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
        #[cfg(windows)]
        win::ensure_owner()?;
        TempDir::wrap(self.0.tempdir())
    }

    pub fn tempdir_in(&self, path: impl AsRef<Path>) -> io::Result<TempDir> {
        #[cfg(windows)]
        win::ensure_owner()?;
        TempDir::wrap(self.0.tempdir_in(path))
    }
}
#[cfg(windows)]
#[allow(unsafe_code, reason = "set Windows test token owner to TokenUser")]
mod win {
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle as H};
    use std::{ffi::c_void, io, ptr, sync::OnceLock};
    type Raw = *mut c_void;
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> Raw;
        fn OpenProcessToken(proc_h: Raw, access: u32, tok: *mut Raw) -> i32;
        fn GetTokenInformation(tok: Raw, cls: u32, info: Raw, len: u32, ret: *mut u32) -> i32;
        fn SetTokenInformation(tok: Raw, cls: u32, info: *const c_void, len: u32) -> i32;
        #[cfg(test)]
        fn EqualSid(lhs: Raw, rhs: Raw) -> i32;
        #[cfg(test)]
        fn GetShortPathNameW(long: *const u16, short: *mut u16, len: u32) -> u32;
    }
    static OWNER_INIT: OnceLock<Result<(), String>> = OnceLock::new();
    fn tok_sid(acc: u32, cls: u32, buf: &mut [u64; 32]) -> io::Result<(H, Raw)> {
        let (mut r, mut got, bp) = (ptr::null_mut(), 0u32, buf.as_mut_ptr().cast());
        let err = io::Error::last_os_error;
        // SAFETY: `GetCurrentProcess` is the pseudo-handle; `buf` is 256 B (8-byte aligned).
        unsafe {
            let ok = OpenProcessToken(GetCurrentProcess(), acc, &raw mut r) != 0 && !r.is_null();
            let tok = ok.then(|| H::from_raw_handle(r)).ok_or_else(err)?;
            let ok = GetTokenInformation(tok.as_raw_handle(), cls, bp, 256, &raw mut got) != 0;
            let sid = *buf.as_ptr().cast::<Raw>();
            (ok && !sid.is_null()).then_some((tok, sid)).ok_or_else(err)
        }
    }
    pub(super) fn ensure_owner() -> io::Result<()> {
        let res = OWNER_INIT.get_or_init(|| {
            let (mut buf, sz) = ([0u64; 32], u32::try_from(size_of::<Raw>()).unwrap_or(0));
            let (tok, sid) = tok_sid(0x0088, 1, &mut buf).map_err(|e| e.to_string())?;
            let (th, sp) = (tok.as_raw_handle(), (&raw const sid).cast());
            // SAFETY: `sid` stays valid in `buf` during `SetTokenInformation` (`TokenOwner` = 4).
            let ok = (unsafe { SetTokenInformation(th, 4, sp, sz) } != 0).then_some(());
            ok.ok_or_else(|| format!("token owner: {}", io::Error::last_os_error()))
        });
        res.clone().map_err(io::Error::other)
    }
    #[test]
    fn windows_owner_and_long_path() -> io::Result<()> {
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
        let (root, mut ub, mut ob) = (super::tempdir()?, [0u64; 32], [0u64; 32]);
        let ((_, us), (_, os)) = (tok_sid(0x0008, 1, &mut ub)?, tok_sid(0x0008, 4, &mut ob)?);
        let (long, mut sb) = (root.path().join("long dir name alias"), [0u16; 512]);
        std::fs::create_dir(&long)?;
        let wide: Vec<u16> = long.as_os_str().encode_wide().chain(Some(0)).collect();
        let (wp, sp) = (wide.as_ptr(), sb.as_mut_ptr());
        // SAFETY: `us`/`os` live in `ub`/`ob`; `wp` is NUL-terminated; `sb` holds 512 `u16`s.
        let (eq, len) = unsafe { (EqualSid(us, os), GetShortPathNameW(wp, sp, 512) as usize) };
        assert!(eq != 0 && len > 0 && len < sb.len());
        let sub = super::tempdir_in(std::ffi::OsString::from_wide(&sb[..len]))?;
        assert_eq!(sub.path().parent(), Some(long.as_path()));
        Ok(())
    }
}
