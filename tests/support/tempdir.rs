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

#[cfg(not(unix))]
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
        #[cfg(not(unix))]
        temp.map(Self)
    }

    pub fn new() -> io::Result<Self> {
        tempdir()
    }

    pub fn path(&self) -> &Path {
        #[cfg(unix)]
        {
            &self.path
        }
        #[cfg(not(unix))]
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
