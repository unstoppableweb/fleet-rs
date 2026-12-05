//! Operations relative to a pinned attachment directory.

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, mkdirat, openat, statat, unlinkat};

#[derive(Debug, Clone)]
pub(super) struct Directory {
    pub(super) path: PathBuf,
    fd: Arc<File>,
    #[cfg(feature = "test-support")]
    pub(super) claim_hook: Option<fn(&Path, bool)>,
}

impl Directory {
    pub(super) fn session(home: &Path, owner: fleet_core::SessionId) -> io::Result<Self> {
        let path = home.canonicalize()?;
        let fd = fleet_core::attachment::paths::open_directory(&path)?.into();
        Self {
            path,
            fd,
            #[cfg(feature = "test-support")]
            claim_hook: None,
        }
        .child("attachments")?
        .child(&owner.to_string())
    }

    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        match mkdirat(&*self.fd, name, Mode::RWXU) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = File::from(openat(&*self.fd, name, flags, Mode::empty())?).into();
        Ok(Self {
            path: self.path.join(name),
            fd,
            #[cfg(feature = "test-support")]
            claim_hook: None,
        })
    }

    pub(super) fn count(&self) -> io::Result<usize> {
        let mut count = 0;
        for entry in Dir::read_from(&*self.fd)? {
            if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
                count += 1;
            }
        }
        Ok(count)
    }

    pub(super) fn entry(&self, name: &OsStr) -> io::Result<File> {
        let stat = statat(&*self.fd, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_nlink != 1 {
            return Err(io::Error::other("not a stored attachment"));
        }
        let flags =
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY;
        let file = File::from(openat(&*self.fd, name, flags, Mode::empty())?);
        let opened = rustix::fs::fstat(&file)?;
        if opened.st_dev != stat.st_dev || opened.st_ino != stat.st_ino {
            return Err(io::Error::other("stored attachment changed"));
        }
        Ok(file)
    }

    pub(super) fn create(&self, name: &str) -> io::Result<File> {
        let flags =
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        Ok(openat(&*self.fd, name, flags, Mode::RUSR | Mode::WUSR)?.into())
    }

    fn discard(&self, name: &OsStr) -> io::Result<()> {
        Ok(unlinkat(&*self.fd, name, AtFlags::empty())?)
    }

    fn move_to(&self, name: &OsStr, to: &Self, new_name: &OsStr) -> io::Result<()> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            use rustix::fs::{RenameFlags, renameat_with};
            renameat_with(&*self.fd, name, &*to.fd, new_name, RenameFlags::NOREPLACE)?;
            Ok(())
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (name, to, new_name);
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    pub(super) fn with_claim<T>(
        &self,
        name: &OsStr,
        expected: &File,
        session: &Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let private = session.child(".operations")?;
        self.claim_in(name, expected, private, action)
    }

    fn require_private(&self) -> io::Result<()> {
        let info = rustix::fs::fstat(&*self.fd)?;
        if info.st_mode & 0o077 != 0
            || info.st_uid != rustix::process::geteuid().as_raw()
            || has_acl(&self.fd)?
        {
            return Err(io::Error::other("attachment workspace is not private"));
        }
        Ok(())
    }

    pub(super) fn claim_in<T>(
        &self,
        name: &OsStr,
        expected: &File,
        private: Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let opened = rustix::fs::fstat(expected)?;
        private.require_private()?;
        let claim = Claim::new(private);
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), false);
        }
        self.move_to(name, &claim.private, claim.key.as_ref())?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), true);
        }
        let entry = statat(
            &*claim.private.fd,
            claim.key.as_str(),
            AtFlags::SYMLINK_NOFOLLOW,
        );
        let result = if entry.is_ok_and(|entry| {
            entry.st_dev == opened.st_dev
                && entry.st_ino == opened.st_ino
                && entry.st_nlink == 1
                && FileType::from_raw_mode(entry.st_mode) == FileType::RegularFile
        }) {
            action(&claim)
        } else {
            Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "attachment entry changed",
            ))
        };
        if result.is_err() {
            claim.move_to(self, name).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "attachment entry retained after a conflict",
                )
            })?;
        }
        result
    }
}

#[cfg(target_os = "macos")]
use fleet_core::macos_acl::has_extended_acl as has_acl;

#[cfg(target_os = "linux")]
fn has_acl(file: &File) -> io::Result<bool> {
    for name in [c"system.posix_acl_access", c"system.posix_acl_default"] {
        match rustix::fs::fgetxattr_query(file, name) {
            Ok(_) => return Ok(true),
            Err(rustix::io::Errno::NODATA) => (),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(false)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn has_acl(_: &File) -> io::Result<bool> {
    Err(io::ErrorKind::Unsupported.into())
}

pub(super) struct Claim {
    private: Directory,
    key: String,
}

impl Claim {
    fn new(private: Directory) -> Self {
        Self {
            private,
            key: uuid::Uuid::now_v7().to_string(),
        }
    }

    pub(super) fn create(session: &Directory) -> io::Result<(Self, File)> {
        let private = session.child(".operations")?;
        private.require_private()?;
        let entry = Self::new(private);
        let file = entry.private.create(&entry.key)?;
        Ok((entry, file))
    }

    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }

    pub(super) fn move_to(&self, to: &Directory, name: &OsStr) -> io::Result<()> {
        self.private.move_to(self.key.as_ref(), to, name)
    }

    pub(super) fn discard(&self) -> io::Result<()> {
        self.private.discard(self.key.as_ref())
    }
}
