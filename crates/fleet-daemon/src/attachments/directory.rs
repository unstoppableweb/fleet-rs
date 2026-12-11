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
pub(super) type EntryId = u64;
#[cfg(windows)]
pub(super) type EntryId = fleet_core::win_fs::StableFileId;
#[cfg(not(any(unix, windows)))]
pub(super) type EntryId = u64;

#[cfg(unix)]
pub(super) fn file_ino(file: &File) -> Option<EntryId> {
    use std::os::unix::fs::MetadataExt as _;
    file.metadata().ok().map(|meta| meta.ino())
}

#[cfg(windows)]
pub(super) fn file_ino(file: &File) -> Option<EntryId> {
    fleet_core::win_fs::file_identity(file)
        .ok()
        .and_then(|id| id.stable_id().ok())
}

#[cfg(not(any(unix, windows)))]
pub(super) fn file_ino(_file: &File) -> Option<EntryId> {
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
    fn open_rel(&self, name: &OsStr, acc: u32, opts: u32) -> io::Result<File> {
        use fleet_core::win_fs as wfs;
        wfs::open_child_no_follow(&self.fd, name, acc, wfs::SHARE_ALL, wfs::FILE_OPEN, opts)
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
        let p = home.canonicalize()?;
        let fd = fleet_core::win_fs::open_dir_walk_no_follow(&p)?;
        Ok(Self::from_open(p, fd))
    }
    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        let n = OsStr::new(name);
        let fd = match crate::win_fs::open_existing_private_child_dir(&self.fd, n) {
            Ok(fd) => fd,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                crate::win_fs::create_private_child_dir(&self.fd, n)?
            }
            Err(e) => return Err(e),
        };
        Ok(Self::from_open(self.path.join(name), fd))
    }
    pub(super) fn existing(&self, name: &OsStr) -> io::Result<Self> {
        let fd = crate::win_fs::open_existing_private_child_dir(&self.fd, name)?;
        Ok(Self::from_open(self.path.join(name), fd))
    }
    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, EntryId)>> {
        use fleet_core::win_fs as wfs;
        let mut out = Vec::new();
        for e in std::fs::read_dir(wfs::handle_final_path(&self.fd)?)? {
            let name = e?.file_name();
            match self.open_rel(&name, wfs::FILE_READ_ATTRIBUTES, 0) {
                Ok(f) => out.push((name, wfs::file_identity(&f)?.stable_id()?)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        Ok(out)
    }
    pub(super) fn verify_child(&self, name: &OsStr, child: &Self) -> io::Result<()> {
        use fleet_core::win_fs as wfs;
        let nf = self.open_rel(name, wfs::DIR_READ_ACCESS, wfs::FILE_DIRECTORY_FILE)?;
        let nid = wfs::file_identity(&nf)?.stable_id()?;
        let ok = nid == wfs::file_identity(&child.fd)?.stable_id()?
            && nid.0 == wfs::file_identity(&self.fd)?.stable_id()?.0;
        ok.then_some(())
            .ok_or_else(|| io::Error::other("attachment dir changed"))
    }
    pub(super) fn count(&self) -> io::Result<usize> {
        std::fs::read_dir(fleet_core::win_fs::handle_final_path(&self.fd)?)?
            .try_fold(0, |n, e| e.map(|_| n + 1))
    }
    pub(super) fn entry(&self, name: &OsStr) -> io::Result<File> {
        use fleet_core::win_fs as wfs;
        let acc = wfs::FILE_GENERIC_READ | wfs::READ_CONTROL;
        let f = self.open_rel(name, acc, wfs::FILE_NON_DIRECTORY_FILE)?;
        let id = wfs::file_identity(&f)?;
        id.stable_id()?;
        (!id.is_dir() && !id.is_reparse_point() && id.links == 1)
            .then_some(f)
            .ok_or_else(|| io::Error::other("not a stored attachment"))
    }
    pub(super) fn create(&self, name: &str) -> io::Result<File> {
        crate::win_fs::create_private_file_new_in(&self.fd, name.as_ref())
    }
    fn move_child_verified(
        &self,
        name: &OsStr,
        is_dir: bool,
        expected: EntryId,
        to: &Self,
        new_name: &OsStr,
    ) -> io::Result<()> {
        use fleet_core::win_fs as wfs;
        let opts = if is_dir {
            wfs::FILE_DIRECTORY_FILE
        } else {
            wfs::FILE_NON_DIRECTORY_FILE
        };
        let h = self.open_rel(
            name,
            wfs::DELETE | wfs::FILE_READ_ATTRIBUTES | wfs::SYNCHRONIZE,
            opts,
        )?;
        let id = wfs::file_identity(&h)?;
        if id.is_reparse_point() || id.is_dir() != is_dir || id.stable_id()? != expected {
            return Err(io::Error::from(io::ErrorKind::ResourceBusy));
        }
        crate::win_fs::replace_handle_into(&h, &to.fd, new_name, false)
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
        let opened = fid(expected)?;
        let expected_id = opened.stable_id()?;
        private.require_private()?;
        let claim = Claim {
            private,
            key: format!(".claim-{}", uuid::Uuid::now_v7()),
            expected_id,
            is_dir: opened.is_dir(),
        };
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), false);
        }
        let key = claim.key.as_ref();
        self.move_child_verified(name, opened.is_dir(), expected_id, &claim.private, key)?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), true);
        }
        let fd = if opened.is_dir() {
            claim.private.existing(key).map(|d| d.fd)
        } else {
            claim.private.entry(key).map(Arc::new)
        };
        let ok = fd.is_ok_and(|f| {
            fid(&f).is_ok_and(|e| {
                e.stable_id().ok() == Some(expected_id) && (e.is_dir() || e.links == 1)
            })
        });
        let result = if ok {
            action(&claim)
        } else {
            Err(io::Error::from(io::ErrorKind::ResourceBusy))
        };
        if result.is_err() {
            claim
                .move_to(self, name)
                .map_err(|_| io::Error::from(io::ErrorKind::ResourceBusy))?;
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
    expected_id: EntryId,
    #[cfg(windows)]
    is_dir: bool,
}

#[cfg(any(unix, windows))]
impl Claim {
    pub(super) fn create(session: &Directory) -> io::Result<(Self, File)> {
        let private = session.child(".operations")?;
        private.require_private()?;
        let key = format!(".claim-{}", uuid::Uuid::now_v7());
        let file = private.create(&key)?;
        #[cfg(windows)]
        let expected_id = fleet_core::win_fs::file_identity(&file)?.stable_id()?;
        Ok((
            Self {
                private,
                key,
                #[cfg(windows)]
                expected_id,
                #[cfg(windows)]
                is_dir: false,
            },
            file,
        ))
    }
    #[cfg(unix)]
    fn new(private: Directory) -> Self {
        Self {
            private,
            key: format!(".claim-{}", uuid::Uuid::now_v7()),
        }
    }
    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }
    pub(super) fn move_to(&self, to: &Directory, name: &OsStr) -> io::Result<()> {
        let k = self.key.as_ref();
        #[cfg(windows)]
        {
            self.private
                .move_child_verified(k, self.is_dir, self.expected_id, to, name)
        }
        #[cfg(unix)]
        self.private.move_to(k, to, name)
    }
    pub(super) fn discard(&self) -> io::Result<()> {
        let k = self.key.as_ref();
        #[cfg(windows)]
        {
            crate::win_fs::unlink_child_verified(&self.private.fd, k, self.is_dir, self.expected_id)
        }
        #[cfg(unix)]
        self.private.discard(k)
    }
    pub(super) fn dispose(&self, expected: &File) -> io::Result<()> {
        #[cfg(unix)]
        let flags = if expected.metadata()?.is_dir() {
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        };
        #[cfg(windows)]
        {
            let m = fleet_core::win_fs::file_identity(expected)?;
            if m.stable_id()? != self.expected_id || m.is_dir() != self.is_dir {
                return Err(io::Error::from(io::ErrorKind::ResourceBusy));
            }
        }
        let private = self.private.existing(".operations".as_ref())?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.private.claim_hook {
            hook(&self.private.path.join(&self.key), true);
        }
        self.private
            .claim_in(self.key.as_ref(), expected, private, |iso| {
                #[cfg(unix)]
                {
                    Ok(unlinkat(&*iso.private.fd, iso.key.as_str(), flags)?)
                }
                #[cfg(windows)]
                {
                    crate::win_fs::unlink_child_verified(
                        &iso.private.fd,
                        iso.key.as_ref(),
                        self.is_dir,
                        self.expected_id,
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

#[cfg(all(test, windows))]
mod win_tests {
    use super::*;

    #[test]
    fn claim_enforces_identity_on_move_discard_and_dispose() {
        let (root, busy) = (tempfile::tempdir().unwrap(), io::ErrorKind::ResourceBusy);
        let sess = Directory::session(root.path(), fleet_core::SessionId::new()).unwrap();
        let (claim, f) = Claim::create(&sess).unwrap();
        let staged = claim.private.path.join(&claim.key);
        drop(f);
        std::fs::remove_file(&staged).unwrap();
        std::fs::write(&staged, b"replacement").unwrap();
        let acc = fleet_core::win_fs::FILE_GENERIC_READ;
        let other = fleet_core::win_fs::open_file_walk_no_follow(&staged, acc, 7).unwrap();
        assert_eq!(
            claim.move_to(&sess, "out".as_ref()).unwrap_err().kind(),
            busy
        );
        assert_eq!(claim.discard().unwrap_err().kind(), busy);
        assert_eq!(claim.dispose(&other).unwrap_err().kind(), busy);
        assert!(staged.exists());
        let (src, ops) = (
            sess.create("live.bin").unwrap(),
            sess.child(".operations").unwrap(),
        );
        let err = sess.claim_in("live.bin".as_ref(), &src, ops, |c| {
            let (p, sv) = (c.private.path.join(&c.key), c.private.path.join("orig"));
            std::fs::rename(&p, &sv).unwrap();
            std::fs::write(&p, b"swapped").unwrap();
            assert_eq!(c.discard().unwrap_err().kind(), busy);
            assert_eq!(c.move_to(&sess, "x".as_ref()).unwrap_err().kind(), busy);
            std::fs::remove_file(&p).unwrap();
            std::fs::rename(&sv, &p).unwrap();
            Err::<(), _>(io::Error::other("abort"))
        });
        assert!(
            err.unwrap_err().kind() == io::ErrorKind::Other && sess.path.join("live.bin").exists()
        );
        let bad = tempfile::tempdir().unwrap();
        std::fs::create_dir(bad.path().join("attachments")).unwrap();
        assert!(Directory::prepare_root(bad.path()).is_err());
        assert!(crate::win_fs::open_existing_private_dir(&bad.path().join("attachments")).is_err());
    }
}
