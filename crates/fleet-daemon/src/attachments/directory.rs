//! Operations relative to a pinned attachment directory.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(unix)]
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, mkdirat, openat, statat, unlinkat};

#[cfg(unix)]
pub(super) fn file_ino(file: &File) -> Option<u64> {
    use std::os::unix::fs::MetadataExt as _;
    file.metadata().ok().map(|meta| meta.ino())
}

#[cfg(windows)]
pub(super) fn file_ino(file: &File) -> Option<u64> {
    fleet_core::win_fs::file_identity(file)
        .ok()
        .map(|id| id.file_index)
}

#[cfg(not(any(unix, windows)))]
pub(super) fn file_ino(_file: &File) -> Option<u64> {
    None
}

#[cfg(not(any(unix, windows)))]
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "attachment workspace is not implemented on this platform",
    )
}

#[derive(Debug, Clone)]
pub(crate) struct Directory {
    pub(super) path: PathBuf,
    pub(super) fd: Arc<File>,
    #[cfg(feature = "test-support")]
    pub(super) claim_hook: Option<fn(&Path, bool)>,
}

#[cfg(unix)]
impl Directory {
    pub(super) fn session(home: &Path, owner: fleet_core::SessionId) -> io::Result<Self> {
        Self::prepare_root(home)?.child(&owner.to_string())
    }

    pub(crate) fn prepare_root(home: &Path) -> io::Result<Self> {
        let root = Self::home(home)?.child("attachments")?;
        root.child(".operations")?;
        Ok(root)
    }

    pub(super) fn home(home: &Path) -> io::Result<Self> {
        let path = home.canonicalize()?;
        let fd = fleet_core::attachment::paths::open_directory(&path)?.into();
        Ok(Self {
            path,
            fd,
            #[cfg(feature = "test-support")]
            claim_hook: None,
        })
    }

    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        match mkdirat(&*self.fd, name, Mode::RWXU) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        self.existing(name.as_ref())
    }

    pub(super) fn existing(&self, name: &OsStr) -> io::Result<Self> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = File::from(openat(&*self.fd, name, flags, Mode::empty())?).into();
        Ok(Self {
            path: self.path.join(name),
            fd,
            #[cfg(feature = "test-support")]
            claim_hook: None,
        })
    }

    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, u64)>> {
        let mut entries = Vec::new();
        for entry in Dir::read_from(&*self.fd)? {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if !matches!(name, b"." | b"..") {
                entries.push((OsStr::from_bytes(name).to_owned(), entry.ino()));
            }
        }
        Ok(entries)
    }

    pub(super) fn verify_child(&self, name: &OsStr, child: &Self) -> io::Result<()> {
        let named = statat(&*self.fd, name, AtFlags::SYMLINK_NOFOLLOW)?;
        let pinned = rustix::fs::fstat(&*child.fd)?;
        if named.st_dev == pinned.st_dev
            && named.st_ino == pinned.st_ino
            && named.st_dev == rustix::fs::fstat(&*self.fd)?.st_dev
        {
            Ok(())
        } else {
            Err(io::Error::other("attachment directory changed"))
        }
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
        let key = claim.key.as_ref();
        let entry = match FileType::from_raw_mode(opened.st_mode) {
            FileType::Directory => claim.private.existing(key).map(|dir| dir.fd),
            FileType::RegularFile => claim.private.entry(key).map(Arc::new),
            _ => Err(io::ErrorKind::InvalidInput.into()),
        };
        let result = if entry.is_ok_and(|fd| {
            rustix::fs::fstat(&*fd).is_ok_and(|entry| {
                entry.st_dev == opened.st_dev
                    && entry.st_ino == opened.st_ino
                    && (FileType::from_raw_mode(entry.st_mode) == FileType::Directory
                        || entry.st_nlink == 1)
            })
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

#[cfg(windows)]
impl Directory {
    fn from_open(path: PathBuf, fd: File) -> Self {
        Self {
            path,
            fd: fd.into(),
            #[cfg(feature = "test-support")]
            claim_hook: None,
        }
    }

    pub(super) fn session(home: &Path, owner: fleet_core::SessionId) -> io::Result<Self> {
        Self::prepare_root(home)?.child(&owner.to_string())
    }

    pub(crate) fn prepare_root(home: &Path) -> io::Result<Self> {
        let root = Self::home(home)?.child("attachments")?;
        root.child(".operations")?;
        Ok(root)
    }

    pub(super) fn home(home: &Path) -> io::Result<Self> {
        let path = home.canonicalize()?;
        let fd = crate::win_fs::open_dir_metadata_no_follow(&path)?;
        Ok(Self::from_open(path, fd))
    }

    fn live_join(&self, name: &OsStr) -> io::Result<PathBuf> {
        Ok(crate::win_fs::handle_path(&self.fd)?.join(name))
    }

    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        crate::win_fs::create_private_dir_strict(&self.live_join(name.as_ref())?)?;
        self.existing(name.as_ref())
    }

    pub(super) fn existing(&self, name: &OsStr) -> io::Result<Self> {
        let fd = crate::win_fs::open_dir_metadata_no_follow(&self.live_join(name)?)?;
        Ok(Self::from_open(self.path.join(name), fd))
    }

    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, u64)>> {
        use crate::win_fs::open_dir_metadata_no_follow as open_dir;
        use fleet_core::win_fs::{file_identity, open_file_no_follow as open_file};
        let mut out = Vec::new();
        for e in std::fs::read_dir(crate::win_fs::handle_path(&self.fd)?)? {
            let e = e?;
            let p = e.path();
            if let Ok(id) = open_dir(&p)
                .or_else(|_| open_file(&p))
                .and_then(|f| file_identity(&f))
            {
                out.push((e.file_name(), id.file_index));
            }
        }
        Ok(out)
    }

    pub(super) fn verify_child(&self, name: &OsStr, child: &Self) -> io::Result<()> {
        use fleet_core::win_fs::file_identity as fid;
        let named = fid(&crate::win_fs::open_dir_metadata_no_follow(
            &self.live_join(name)?,
        )?)?;
        let (pinned, parent) = (fid(&child.fd)?, fid(&self.fd)?);
        if named.id() == pinned.id() && named.volume_serial == parent.volume_serial {
            Ok(())
        } else {
            Err(io::Error::other("attachment directory changed"))
        }
    }

    pub(super) fn count(&self) -> io::Result<usize> {
        std::fs::read_dir(crate::win_fs::handle_path(&self.fd)?)?
            .try_fold(0, |n, e| e.map(|_| n + 1))
    }

    pub(super) fn entry(&self, name: &OsStr) -> io::Result<File> {
        let file = fleet_core::win_fs::open_file_no_follow(&self.live_join(name)?)?;
        let id = fleet_core::win_fs::file_identity(&file)?;
        if id.is_dir() || id.is_reparse_point() || id.links != 1 {
            return Err(io::Error::other("not a stored attachment"));
        }
        Ok(file)
    }

    pub(super) fn create(&self, name: &str) -> io::Result<File> {
        crate::win_fs::create_private_file_new(&self.live_join(name.as_ref())?)
    }

    fn discard(&self, name: &OsStr) -> io::Result<()> {
        crate::win_fs::unlink_no_follow(&self.live_join(name)?, false, None)
    }

    fn move_to(&self, name: &OsStr, to: &Self, new_name: &OsStr) -> io::Result<()> {
        crate::win_fs::move_no_replace(&self.live_join(name)?, &to.live_join(new_name)?)
    }

    pub(super) fn with_claim<T>(
        &self,
        name: &OsStr,
        expected: &File,
        session: &Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        self.claim_in(name, expected, session.child(".operations")?, action)
    }

    fn require_private(&self) -> io::Result<()> {
        crate::win_fs::verify_private_handle(&self.fd, true, true)
            .map_err(|_| io::Error::other("attachment workspace is not private"))
    }

    pub(super) fn claim_in<T>(
        &self,
        name: &OsStr,
        expected: &File,
        private: Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        use fleet_core::win_fs::file_identity as fid;
        let busy = |m| io::Error::new(io::ErrorKind::ResourceBusy, m);
        let opened = fid(expected)?;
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
        let key = claim.key.as_ref();
        let entry = if opened.is_dir() {
            claim.private.existing(key).map(|d| d.fd)
        } else {
            claim.private.entry(key).map(Arc::new)
        };
        let ok = entry.is_ok_and(|fd| {
            fid(&fd).is_ok_and(|e| e.id() == opened.id() && (e.is_dir() || e.links == 1))
        });
        let result = if ok {
            action(&claim)
        } else {
            Err(busy("attachment entry changed"))
        };
        if result.is_err() {
            claim
                .move_to(self, name)
                .map_err(|_| busy("attachment entry retained after a conflict"))?;
        }
        result
    }
}

#[cfg(not(any(unix, windows)))]
impl Directory {
    pub(super) fn session(_home: &Path, _owner: fleet_core::SessionId) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(crate) fn prepare_root(_home: &Path) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(super) fn home(_home: &Path) -> io::Result<Self> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn child(&self, _name: &str) -> io::Result<Self> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn existing(&self, _name: &OsStr) -> io::Result<Self> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, u64)>> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn verify_child(&self, _name: &OsStr, _child: &Self) -> io::Result<()> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn count(&self) -> io::Result<usize> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn entry(&self, _name: &OsStr) -> io::Result<File> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn create(&self, _name: &str) -> io::Result<File> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn with_claim<T>(
        &self,
        _name: &OsStr,
        _expected: &File,
        _session: &Self,
        _action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn claim_in<T>(
        &self,
        _name: &OsStr,
        _expected: &File,
        _private: Self,
        _action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        Err(unsupported())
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

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn has_acl(_: &File) -> io::Result<bool> {
    Err(io::ErrorKind::Unsupported.into())
}

pub(super) struct Claim {
    private: Directory,
    #[cfg(any(unix, windows))]
    key: String,
    #[cfg(windows)]
    created_id: Option<(u64, u64)>,
}

#[cfg(any(unix, windows))]
impl Claim {
    fn new(private: Directory) -> Self {
        Self {
            private,
            key: format!(".claim-{}", uuid::Uuid::now_v7()),
            #[cfg(windows)]
            created_id: None,
        }
    }

    pub(super) fn create(session: &Directory) -> io::Result<(Self, File)> {
        let private = session.child(".operations")?;
        private.require_private()?;
        #[cfg(windows)]
        let mut entry = Self::new(private);
        #[cfg(not(windows))]
        let entry = Self::new(private);
        let file = entry.private.create(&entry.key)?;
        #[cfg(windows)]
        {
            entry.created_id = Some(fleet_core::win_fs::file_identity(&file)?.id());
        }
        Ok((entry, file))
    }

    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }

    pub(super) fn move_to(&self, to: &Directory, name: &OsStr) -> io::Result<()> {
        self.private.move_to(self.key.as_ref(), to, name)
    }

    pub(super) fn discard(&self) -> io::Result<()> {
        #[cfg(windows)]
        if let Some(expected_id) = self.created_id {
            return crate::win_fs::unlink_no_follow(
                &self.private.live_join(self.key.as_ref())?,
                false,
                Some(expected_id),
            );
        }
        self.private.discard(self.key.as_ref())
    }

    pub(super) fn dispose(&self, expected: &File) -> io::Result<()> {
        let private = self.private.existing(".operations".as_ref())?;
        #[cfg(unix)]
        let flags = if expected.metadata()?.is_dir() {
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        };
        #[cfg(windows)]
        let expected_id = fleet_core::win_fs::file_identity(expected)?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.private.claim_hook {
            hook(&self.private.path.join(&self.key), true);
        }
        self.private
            .claim_in(self.key.as_ref(), expected, private, |isolated| {
                #[cfg(unix)]
                {
                    Ok(unlinkat(
                        &*isolated.private.fd,
                        isolated.key.as_str(),
                        flags,
                    )?)
                }
                #[cfg(windows)]
                {
                    crate::win_fs::unlink_no_follow(
                        &isolated.private.live_join(isolated.key.as_ref())?,
                        expected_id.is_dir(),
                        Some(expected_id.id()),
                    )
                }
            })
    }
}

#[cfg(not(any(unix, windows)))]
impl Claim {
    pub(super) fn create(_session: &Directory) -> io::Result<(Self, File)> {
        Err(unsupported())
    }

    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn move_to(&self, _to: &Directory, _name: &OsStr) -> io::Result<()> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn discard(&self) -> io::Result<()> {
        Err(unsupported())
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix attachment workspaces are unimplemented"
    )]
    pub(super) fn dispose(&self, _expected: &File) -> io::Result<()> {
        Err(unsupported())
    }
}
