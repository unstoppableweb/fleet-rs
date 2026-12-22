//! Operations relative to a pinned attachment directory.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_core::file_lock::FileLock;
#[cfg(windows)]
use fleet_core::win_fs as w;
#[cfg(unix)]
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, mkdirat, openat, statat, unlinkat};

#[cfg(windows)]
const STAGED_LOCK: &str = ".staged.lock";
#[cfg(windows)]
const LOCK_ACCESS: u32 = w::FILE_GENERIC_READ
    | windows_sys::Win32::Storage::FileSystem::FILE_GENERIC_WRITE
    | w::READ_CONTROL
    | w::SYNCHRONIZE;

#[cfg(any(unix, windows))]
fn busy(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::ResourceBusy, msg)
}

#[cfg(not(windows))]
pub(super) type EntryId = u64;
#[cfg(windows)]
pub(super) type EntryId = w::StableFileId;

#[cfg(not(windows))]
pub(super) type StagedEntryId = (u64, u64);
#[cfg(windows)]
pub(super) type StagedEntryId = w::StableFileId;

#[cfg(unix)]
pub(super) fn file_ino(file: &File) -> io::Result<EntryId> {
    use std::os::unix::fs::MetadataExt as _;
    Ok(file.metadata()?.ino())
}

#[cfg(windows)]
pub(super) fn file_ino(file: &File) -> io::Result<EntryId> {
    w::file_identity(file)?.stable_id()
}

#[cfg(not(any(unix, windows)))]
pub(super) fn file_ino(_file: &File) -> io::Result<EntryId> {
    Err(unsupported())
}

#[cfg(unix)]
pub(super) fn staged_entry_id(file: &File) -> io::Result<StagedEntryId> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = file.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(windows)]
pub(super) fn staged_entry_id(file: &File) -> io::Result<StagedEntryId> {
    w::file_identity(file)?.stable_id()
}

#[cfg(not(any(unix, windows)))]
pub(super) fn staged_entry_id(_file: &File) -> io::Result<StagedEntryId> {
    Err(unsupported())
}

#[cfg(unix)]
#[derive(Debug, Clone)]
pub(super) struct EntryToken(Arc<File>);

#[cfg(unix)]
impl EntryToken {
    pub(super) fn from_file(file: &File) -> io::Result<Self> {
        Ok(Self(Arc::new(file.try_clone()?)))
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "Windows reads the file identity here"
    )]
    pub(super) fn from_owned(file: File) -> io::Result<Self> {
        Ok(Self(Arc::new(file)))
    }

    pub(super) fn from_arc(file: &Arc<File>) -> Self {
        Self(Arc::clone(file))
    }

    pub(super) fn matches(&self, file: &File) -> io::Result<bool> {
        let expected = rustix::fs::fstat(&*self.0)?;
        let actual = rustix::fs::fstat(file)?;
        Ok(actual.st_dev == expected.st_dev && actual.st_ino == expected.st_ino)
    }

    fn as_file(&self) -> &File {
        &self.0
    }
}

#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
pub(super) struct EntryToken {
    id: EntryId,
    is_dir: bool,
}

#[cfg(windows)]
impl EntryToken {
    pub(super) fn from_file(file: &File) -> io::Result<Self> {
        let id = w::file_identity(file)?;
        Ok(Self {
            id: id.stable_id()?,
            is_dir: id.is_dir(),
        })
    }

    #[cfg(test)]
    pub(super) fn from_owned(file: File) -> io::Result<Self> {
        let token = Self::from_file(&file)?;
        drop(file);
        Ok(token)
    }

    pub(super) fn matches(&self, file: &File) -> io::Result<bool> {
        let actual = w::file_identity(file)?;
        Ok(actual.is_dir() == self.is_dir && actual.stable_id()? == self.id)
    }
}

#[cfg(not(any(unix, windows)))]
#[derive(Debug, Clone, Copy)]
pub(super) struct EntryToken;

#[cfg(not(any(unix, windows)))]
#[expect(
    clippy::unused_self,
    reason = "matches the Unix signature while other platforms have no attachment workspace"
)]
impl EntryToken {
    pub(super) fn from_file(_file: &File) -> io::Result<Self> {
        Err(unsupported())
    }

    #[cfg(test)]
    pub(super) fn from_owned(_file: File) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(super) fn matches(&self, _file: &File) -> io::Result<bool> {
        Err(unsupported())
    }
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

#[cfg(any(unix, windows))]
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

    #[cfg(any(unix, test))]
    pub(super) fn with_claim<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        session: &Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let private = session.child(".operations")?;
        self.claim_in(name, expected, private, action)
    }

    #[cfg(unix)]
    pub(super) fn claim_in<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        private: Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let opened = rustix::fs::fstat(expected.as_file())?;
        private.require_private()?;
        let key = format!(".claim-{}", uuid::Uuid::now_v7());
        let claim = Claim { private, key };
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), false);
        }
        self.move_to(name, &claim.private, claim.key.as_ref())?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), true);
        }
        let ok = match FileType::from_raw_mode(opened.st_mode) {
            FileType::Directory => claim.open_dir().map(|dir| dir.fd),
            FileType::RegularFile => claim.open_file().map(Arc::new),
            _ => Err(io::ErrorKind::InvalidInput.into()),
        }
        .is_ok_and(|fd| {
            rustix::fs::fstat(&*fd).is_ok_and(|entry| {
                entry.st_dev == opened.st_dev
                    && entry.st_ino == opened.st_ino
                    && (FileType::from_raw_mode(entry.st_mode) == FileType::Directory
                        || entry.st_nlink == 1)
            })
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

#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
pub(super) enum ClaimIntent {
    Unrecorded,
    Dispose {
        ops_dir: super::ops::OpDir,
    },
    Restore {
        home_dir: super::ops::OpDir,
        dst_dir: super::ops::OpDir,
    },
}

#[cfg(windows)]
enum ClaimMoveState {
    Unrecorded,
    CreatedDispose {
        stage_name: String,
        record: Option<super::ops::OpRecordFile>,
    },
    ClaimDispose {
        record: Option<super::ops::OpRecordFile>,
    },
    Restore {
        home_dir: super::ops::OpDir,
        home_name: String,
        dst_dir: super::ops::OpDir,
        move_a_record: Option<super::ops::OpRecordFile>,
    },
}

#[cfg(windows)]
impl Directory {
    pub(super) fn from_open_handle(fd: File) -> Self {
        Self::from_open(PathBuf::new(), fd)
    }

    pub(super) fn with_claim_dispose<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        session: &Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let private = session.child(".operations")?;
        self.claim_in_dispose(name, expected, private, action)
    }

    pub(super) fn claim_in_dispose<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        private: Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let intent = ClaimIntent::Dispose {
            ops_dir: super::ops::OpDir::SessionOps,
        };
        self.claim_in_with_intent(name, expected, private, intent, action)
    }

    pub(super) fn with_claim_restore<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        session: &Self,
        home_dir: super::ops::OpDir,
        dst_dir: super::ops::OpDir,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        let private = session.child(".operations")?;
        self.claim_in_with_intent(
            name,
            expected,
            private,
            ClaimIntent::Restore { home_dir, dst_dir },
            action,
        )
    }

    pub(super) fn claim_in<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        private: Self,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        self.claim_in_with_intent(name, expected, private, ClaimIntent::Unrecorded, action)
    }

    pub(super) fn claim_in_with_intent<T>(
        &self,
        name: &OsStr,
        expected: &EntryToken,
        private: Self,
        intent: ClaimIntent,
        action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        use super::ops::{OpDir, OpRecordFile, new_stage_name};
        private.require_private()?;
        let key = format!(".claim-{}", uuid::Uuid::now_v7());
        let (stage_name, move_state) = match intent {
            ClaimIntent::Unrecorded => (None, ClaimMoveState::Unrecorded),
            ClaimIntent::Dispose { ops_dir } => {
                let source = if ops_dir == OpDir::RootOps {
                    let src = name
                        .to_str()
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 leaf")
                        })?
                        .to_owned();
                    Some((OpDir::Root, src))
                } else {
                    None
                };
                let stage = new_stage_name();
                let rec = OpRecordFile::write_dispose(
                    &private,
                    expected.id,
                    expected.is_dir,
                    source,
                    (ops_dir, stage.clone()),
                    (ops_dir, key.clone()),
                )?;
                (
                    Some(stage),
                    ClaimMoveState::ClaimDispose { record: Some(rec) },
                )
            }
            ClaimIntent::Restore { home_dir, dst_dir } => {
                if expected.is_dir {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "restore requires file",
                    ));
                }
                let home_name = name
                    .to_str()
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 leaf"))?
                    .to_owned();
                let stage = new_stage_name();
                let rec = OpRecordFile::write_restore(
                    &private,
                    expected.id,
                    (home_dir, home_name.clone()),
                    (home_dir, home_name.clone()),
                    (OpDir::SessionOps, stage.clone()),
                    (OpDir::SessionOps, key.clone()),
                )?;
                (
                    Some(stage),
                    ClaimMoveState::Restore {
                        home_dir,
                        home_name,
                        dst_dir,
                        move_a_record: Some(rec),
                    },
                )
            }
        };
        let claim = Claim {
            private,
            key,
            expected_id: expected.id,
            is_dir: expected.is_dir,
            move_state: std::cell::RefCell::new(move_state),
        };
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), false);
        }
        let move_res = match &stage_name {
            Some(stage) => self.move_child_verified_staged(
                name,
                expected.is_dir,
                expected.id,
                &claim.private,
                claim.key.as_ref(),
                OsStr::new(stage),
            ),
            None => self.move_child_verified(
                name,
                expected.is_dir,
                expected.id,
                &claim.private,
                claim.key.as_ref(),
            ),
        };
        if let Err(err) = move_res {
            #[cfg(test)]
            if crate::win_fs::is_simulated_crash(&err) {
                return Err(err);
            }
            let src_ok = if expected.is_dir {
                self.existing(name)
                    .is_ok_and(|d| file_ino(&d.fd).ok() == Some(expected.id))
            } else {
                self.open_verified_entry(name)
                    .is_ok_and(|f| file_ino(&f).ok() == Some(expected.id))
            };
            let flushed = crate::win_fs::flush_dir_if_supported(&self.fd).is_ok()
                && crate::win_fs::flush_dir_if_supported(&claim.private.fd).is_ok();
            if src_ok && flushed {
                claim.clear_pending_record();
                return Err(err);
            }
            return Err(if err.kind() == io::ErrorKind::AlreadyExists {
                io::Error::other(err)
            } else {
                err
            });
        }
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.claim_hook {
            hook(&self.path.join(name), true);
        }
        let ok = if expected.is_dir {
            claim.open_dir().is_ok()
        } else {
            claim.open_file().is_ok()
        };
        let result = if ok {
            action(&claim)
        } else {
            Err(busy("attachment entry changed"))
        };
        if let Err(ref err) = result {
            #[cfg(test)]
            if crate::win_fs::is_simulated_crash(err) {
                return result;
            }
            let _ = err;
            let rb = claim.rollback_to(self, name);
            #[cfg(test)]
            if let Err(ref rbe) = rb
                && crate::win_fs::is_simulated_crash(rbe)
            {
                return Err(rb.unwrap_err());
            }
            rb.map_err(|_| busy("attachment entry retained after a conflict"))?;
        }
        claim.clear_pending_record();
        result
    }
}

#[cfg(unix)]
impl Directory {
    pub(super) fn home(home: &Path) -> io::Result<Self> {
        let path = home.canonicalize()?;
        let fd = fleet_core::attachment::paths::open_directory(&path)?;
        Ok(Self::from_open(path, fd))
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
        let fd = File::from(openat(&*self.fd, name, flags, Mode::empty())?);
        Ok(Self::from_open(self.path.join(name), fd))
    }

    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, EntryId)>> {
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

    fn reopen_for_lock(&self) -> io::Result<Arc<File>> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = File::from(openat(&*self.fd, ".", flags, Mode::empty())?);
        Ok(Arc::new(fd))
    }

    pub(super) fn try_lock_staged_shared(&self) -> io::Result<FileLock<Arc<File>>> {
        let fd = self.reopen_for_lock()?;
        fd.try_lock_shared()?;
        Ok(FileLock::adopt(fd))
    }

    pub(super) fn try_lock_staged_exclusive(&self) -> io::Result<FileLock<Arc<File>>> {
        let fd = self.reopen_for_lock()?;
        fd.try_lock()?;
        Ok(FileLock::adopt(fd))
    }
}

#[cfg(windows)]
impl Directory {
    fn open_child(&self, name: &OsStr, acc: u32, kind: w::ChildKind) -> io::Result<File> {
        let disp = w::ChildDisposition::OpenExisting;
        w::open_child_no_follow(&self.fd, name, acc, w::SHARE_ALL, disp, kind)
    }

    fn open_child_opt(
        &self,
        name: &OsStr,
        acc: u32,
        kind: w::ChildKind,
    ) -> io::Result<Option<File>> {
        match self.open_child(name, acc, kind) {
            Ok(file) => Ok(Some(file)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub(super) fn home(home: &Path) -> io::Result<Self> {
        let fd = w::open_dir_walk_no_follow(&std::path::absolute(home)?)?;
        Ok(Self::from_open(w::handle_final_path(&fd)?, fd))
    }

    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        let n = OsStr::new(name);
        let fd = match crate::win_fs::open_existing_private_child_dir(&self.fd, n) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let created = crate::win_fs::create_private_intermediate_dir(&self.fd, n)?;
                let created_id = w::file_identity(&created)?.stable_id()?;
                let ro =
                    w::reopen_dir_handle_no_follow(&created, w::DIR_READ_ACCESS, w::SHARE_ALL)?;
                if w::file_identity(&ro)?.stable_id()? != created_id {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "directory changed during reopen",
                    ));
                }
                drop(created);
                ro
            }
            other => other?,
        };
        Ok(Self::from_open(self.path.join(name), fd))
    }

    pub(super) fn existing(&self, name: &OsStr) -> io::Result<Self> {
        let fd = crate::win_fs::open_existing_private_child_dir(&self.fd, name)?;
        Ok(Self::from_open(self.path.join(name), fd))
    }

    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, EntryId)>> {
        self.entries_with(|_| {})
    }

    fn entries_with(
        &self,
        mut after_enum: impl FnMut(&OsStr),
    ) -> io::Result<Vec<(OsString, EntryId)>> {
        let acc = w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let spec = (
            acc,
            w::SHARE_ALL,
            w::ChildDisposition::OpenExisting,
            w::ChildKind::Any,
        );
        let mut out = Vec::new();
        crate::win_fs::for_each_dir_child_id(&self.fd, |name, _, enum_id| {
            if name.eq_ignore_ascii_case(STAGED_LOCK)
                || w::is_reserved_device_name(&name.to_string_lossy())
            {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            after_enum(name);
            // Skip vanished, delete-pending (OS error 5), or unsupported-spelling children.
            match w::open_child_no_follow_raw(&self.fd, name, spec) {
                Ok(file) => {
                    if enum_id != 0 && crate::win_fs::nt_file_index(&file)? == enum_id {
                        out.push((name.to_os_string(), w::file_identity(&file)?.stable_id()?));
                    }
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::InvalidInput
                    ) || err.raw_os_error() == Some(5) => {}
                Err(err) => return Err(err),
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(out)
    }

    pub(super) fn verify_child(&self, name: &OsStr, child: &Self) -> io::Result<()> {
        let acc = w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let nf = self.open_child(name, acc, w::ChildKind::Directory)?;
        let nid = w::file_identity(&nf)?.stable_id()?;
        let ok = nid == w::file_identity(&child.fd)?.stable_id()?
            && nid.0 == w::file_identity(&self.fd)?.stable_id()?.0;
        ok.then_some(())
            .ok_or_else(|| io::Error::other("attachment directory changed"))
    }

    pub(super) fn count(&self) -> io::Result<usize> {
        let mut count = 0usize;
        crate::win_fs::for_each_dir_child_id(&self.fd, |name, _, _| {
            if !name.eq_ignore_ascii_case(STAGED_LOCK) {
                count += 1;
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(count)
    }

    pub(super) fn entry(&self, name: &OsStr) -> io::Result<File> {
        if super::ops::is_reserved_user_name(name) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        self.open_verified_entry(name)
    }

    fn open_verified_entry(&self, name: &OsStr) -> io::Result<File> {
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
        let file = self.open_child(name, acc, w::ChildKind::File)?;
        if crate::win_fs::long_leaf_name_from_handle(&file)?.eq_ignore_ascii_case(STAGED_LOCK) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        crate::win_fs::verify_private_handle(&file, false, true)?;
        Ok(file)
    }

    #[cfg(test)]
    pub(super) fn create(&self, name: &str) -> io::Result<File> {
        if super::ops::is_reserved_user_name(OsStr::new(name)) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        crate::win_fs::create_private_file_new_in(&self.fd, OsStr::new(name))
    }

    fn create_claim(&self, name: &str) -> io::Result<File> {
        if name.eq_ignore_ascii_case(STAGED_LOCK) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        crate::win_fs::create_private_file_new_in(&self.fd, OsStr::new(name))
    }

    fn move_child_verified(
        &self,
        name: &OsStr,
        is_dir: bool,
        expected: EntryId,
        to: &Self,
        new_name: &OsStr,
    ) -> io::Result<()> {
        if new_name.eq_ignore_ascii_case(STAGED_LOCK) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        if is_dir {
            crate::win_fs::move_private_dir_into(&self.fd, name, Some(expected), &to.fd, new_name)
        } else {
            crate::win_fs::move_private_file_into(&self.fd, name, Some(expected), &to.fd, new_name)
        }
    }

    fn move_child_verified_staged(
        &self,
        name: &OsStr,
        is_dir: bool,
        expected: EntryId,
        to: &Self,
        new_name: &OsStr,
        stage_name: &OsStr,
    ) -> io::Result<()> {
        if new_name.eq_ignore_ascii_case(STAGED_LOCK) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        crate::win_fs::move_private_child_into_staged(
            &self.fd,
            name,
            is_dir,
            Some(expected),
            &to.fd,
            new_name,
            stage_name,
        )
    }

    fn require_private(&self) -> io::Result<()> {
        crate::win_fs::verify_private_handle(&self.fd, true, true)
    }

    fn open_staged_lock_file(&self, acc: u32, share: u32) -> io::Result<Option<File>> {
        let (n, d, k) = (
            OsStr::new(STAGED_LOCK),
            w::ChildDisposition::OpenExisting,
            w::ChildKind::File,
        );
        match w::open_child_no_follow(&self.fd, n, acc, share, d, k) {
            Ok(file) => Ok(Some(file)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) if err.raw_os_error() == Some(32) => Err(io::ErrorKind::WouldBlock.into()),
            Err(err) => Err(err),
        }
    }

    fn open_staged_lock(&self) -> io::Result<File> {
        let name = OsStr::new(STAGED_LOCK);
        for _ in 0..3 {
            if let Some(file) = self.open_staged_lock_file(LOCK_ACCESS, w::SHARE_NO_DELETE)? {
                crate::win_fs::verify_private_handle(&file, false, true)?;
                return Ok(file);
            }
            match crate::win_fs::create_private_file_new_in(&self.fd, name) {
                Ok(created) => drop(created),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::from(io::ErrorKind::WouldBlock))
    }

    fn recheck_staged_lock_id(&self, locked_id: EntryId) -> io::Result<()> {
        let acc = w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let Some(probe) = self.open_child_opt(OsStr::new(STAGED_LOCK), acc, w::ChildKind::File)?
        else {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        };
        let same = w::file_identity(&probe)?.stable_id()? == locked_id;
        drop(probe);
        same.then_some(())
            .ok_or_else(|| io::Error::from(io::ErrorKind::WouldBlock))
    }

    fn try_lock_staged(&self, exclusive: bool) -> io::Result<FileLock<Arc<File>>> {
        let file = self.open_staged_lock()?;
        let locked_id = w::file_identity(&file)?.stable_id()?;
        if exclusive {
            file.try_lock()?;
        } else {
            file.try_lock_shared()?;
        }
        let lock = FileLock::adopt(Arc::new(file));
        self.recheck_staged_lock_id(locked_id)?;
        Ok(lock)
    }

    pub(super) fn try_lock_staged_shared(&self) -> io::Result<FileLock<Arc<File>>> {
        self.try_lock_staged(false)
    }

    pub(super) fn try_lock_staged_exclusive(&self) -> io::Result<FileLock<Arc<File>>> {
        self.try_lock_staged(true)
    }

    pub(super) fn try_lock_staged_exclusive_if_present(
        &self,
    ) -> io::Result<Option<FileLock<Arc<File>>>> {
        let Some(file) = self.open_staged_lock_file(LOCK_ACCESS, w::SHARE_NO_DELETE)? else {
            return Ok(None);
        };
        crate::win_fs::verify_private_handle(&file, false, true)?;
        let locked_id = w::file_identity(&file)?.stable_id()?;
        file.try_lock()?;
        let lock = FileLock::adopt(Arc::new(file));
        self.recheck_staged_lock_id(locked_id)?;
        Ok(Some(lock))
    }

    pub(super) fn remove_staged_lock(&self) -> io::Result<()> {
        let Some(file) = self.open_staged_lock_file(w::DELETE | LOCK_ACCESS, 0)? else {
            return Ok(());
        };
        crate::win_fs::verify_private_handle(&file, false, true)?;
        let locked_id = w::file_identity(&file)?.stable_id()?;
        file.try_lock()?;
        let res = self
            .recheck_staged_lock_id(locked_id)
            .and_then(|()| w::delete_handle(&file));
        let _ = file.unlock();
        drop(file);
        res
    }
}

#[cfg(not(any(unix, windows)))]
#[expect(
    clippy::unused_self,
    reason = "matches the Unix signature while other platforms have no attachment workspace"
)]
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

    pub(super) fn child(&self, _name: &str) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(super) fn existing(&self, _name: &OsStr) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(super) fn entries(&self) -> io::Result<Vec<(OsString, EntryId)>> {
        Err(unsupported())
    }

    pub(super) fn verify_child(&self, _name: &OsStr, _child: &Self) -> io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn count(&self) -> io::Result<usize> {
        Err(unsupported())
    }

    pub(super) fn entry(&self, _name: &OsStr) -> io::Result<File> {
        Err(unsupported())
    }

    pub(super) fn create(&self, _name: &str) -> io::Result<File> {
        Err(unsupported())
    }

    pub(super) fn with_claim<T>(
        &self,
        _name: &OsStr,
        _expected: &EntryToken,
        _session: &Self,
        _action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        Err(unsupported())
    }

    pub(super) fn claim_in<T>(
        &self,
        _name: &OsStr,
        _expected: &EntryToken,
        _private: Self,
        _action: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        Err(unsupported())
    }

    pub(super) fn try_lock_staged_shared(&self) -> io::Result<FileLock<Arc<File>>> {
        Err(unsupported())
    }

    pub(super) fn try_lock_staged_exclusive(&self) -> io::Result<FileLock<Arc<File>>> {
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
    #[cfg(windows)]
    move_state: std::cell::RefCell<ClaimMoveState>,
}

#[cfg(any(unix, windows))]
impl Claim {
    pub(super) fn create(session: &Directory) -> io::Result<(Self, File)> {
        let private = session.child(".operations")?;
        private.require_private()?;
        let key = format!(".claim-{}", uuid::Uuid::now_v7());
        #[cfg(unix)]
        let file = private.create(&key)?;
        #[cfg(windows)]
        let file = private.create_claim(&key)?;
        #[cfg(windows)]
        let (expected_id, move_state) = {
            let expected_id = w::file_identity(&file)?.stable_id()?;
            let stage_name = super::ops::new_stage_name();
            let rec_file = match super::ops::OpRecordFile::write_dispose(
                &private,
                expected_id,
                false,
                None,
                (super::ops::OpDir::Session, stage_name.clone()),
                (super::ops::OpDir::SessionOps, key.clone()),
            ) {
                Ok(f) => f,
                Err(err) => {
                    let _ = w::delete_handle(&file);
                    return Err(err);
                }
            };
            (
                expected_id,
                std::cell::RefCell::new(ClaimMoveState::CreatedDispose {
                    stage_name,
                    record: Some(rec_file),
                }),
            )
        };
        Ok((
            Self {
                private,
                key,
                #[cfg(windows)]
                expected_id,
                #[cfg(windows)]
                is_dir: false,
                #[cfg(windows)]
                move_state,
            },
            file,
        ))
    }

    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }

    #[cfg(windows)]
    fn clear_pending_record(&self) {
        let rec = match &mut *self.move_state.borrow_mut() {
            ClaimMoveState::Unrecorded => None,
            ClaimMoveState::CreatedDispose { record, .. }
            | ClaimMoveState::ClaimDispose { record } => record.take(),
            ClaimMoveState::Restore { move_a_record, .. } => move_a_record.take(),
        };
        if let Some(rec) = rec {
            rec.remove_best_effort();
        }
    }

    #[cfg(windows)]
    fn check_claimed(&self, file: &File, is_dir: bool) -> io::Result<()> {
        if self.is_dir != is_dir {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        (file_ino(file)? == self.expected_id)
            .then_some(())
            .ok_or_else(|| busy("attachment entry changed"))
    }

    pub(super) fn open_file(&self) -> io::Result<File> {
        #[cfg(unix)]
        {
            self.private.entry(self.key.as_ref())
        }
        #[cfg(windows)]
        {
            let file = self.private.open_verified_entry(self.key.as_ref())?;
            self.check_claimed(&file, false)?;
            Ok(file)
        }
    }

    pub(super) fn open_dir(&self) -> io::Result<Directory> {
        #[cfg(unix)]
        {
            self.private.existing(self.key.as_ref())
        }
        #[cfg(windows)]
        {
            let dir = self.private.existing(self.key.as_ref())?;
            self.check_claimed(&dir.fd, true)?;
            Ok(dir)
        }
    }

    #[cfg(windows)]
    fn rollback_to(&self, to: &Directory, name: &OsStr) -> io::Result<()> {
        let restore_meta = match &*self.move_state.borrow() {
            ClaimMoveState::Restore {
                home_dir,
                home_name,
                ..
            } => Some((*home_dir, home_name.clone())),
            _ => None,
        };
        if let Some((home_dir, home_name)) = restore_meta {
            let stage_c = super::ops::new_stage_name();
            let rec_c_file = super::ops::OpRecordFile::write_restore(
                &self.private,
                self.expected_id,
                (home_dir, home_name.clone()),
                (super::ops::OpDir::SessionOps, self.key.clone()),
                (home_dir, stage_c.clone()),
                (home_dir, home_name),
            )?;
            self.private.move_child_verified_staged(
                self.key.as_ref(),
                false,
                self.expected_id,
                to,
                name,
                OsStr::new(&stage_c),
            )?;
            rec_c_file.remove_best_effort();
            return Ok(());
        }
        self.private.move_child_verified(
            self.key.as_ref(),
            self.is_dir,
            self.expected_id,
            to,
            name,
        )?;
        crate::win_fs::flush_dir_if_supported(&to.fd)?;
        crate::win_fs::flush_dir_if_supported(&self.private.fd)?;
        Ok(())
    }

    pub(super) fn move_to(&self, to: &Directory, name: &OsStr) -> io::Result<()> {
        let key = self.key.as_ref();
        #[cfg(windows)]
        {
            if super::ops::is_reserved_user_name(name) {
                return Err(io::Error::from(io::ErrorKind::InvalidInput));
            }
            let created_stage = match &*self.move_state.borrow() {
                ClaimMoveState::CreatedDispose { stage_name, .. } => Some(stage_name.clone()),
                _ => None,
            };
            if let Some(stage) = created_stage {
                let res = self.private.move_child_verified_staged(
                    key,
                    self.is_dir,
                    self.expected_id,
                    to,
                    name,
                    OsStr::new(&stage),
                );
                if let Err(err) = res {
                    #[cfg(test)]
                    if crate::win_fs::is_simulated_crash(&err) {
                        return Err(err);
                    }
                    let intact = self.open_file().is_ok()
                        && crate::win_fs::flush_dir_if_supported(&self.private.fd).is_ok()
                        && crate::win_fs::flush_dir_if_supported(&to.fd).is_ok();
                    return Err(if !intact && err.kind() == io::ErrorKind::AlreadyExists {
                        io::Error::other(err)
                    } else {
                        err
                    });
                }
                self.clear_pending_record();
                return Ok(());
            }
            let restore_meta = match &*self.move_state.borrow() {
                ClaimMoveState::Restore {
                    home_dir,
                    home_name,
                    dst_dir,
                    ..
                } => Some((*home_dir, home_name.clone(), *dst_dir)),
                _ => None,
            };
            if let Some((home_dir, home_name, dst_dir)) = restore_meta {
                let dst_name = name
                    .to_str()
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 leaf"))?
                    .to_owned();
                let stage_b = super::ops::new_stage_name();
                let rec_b_file = super::ops::OpRecordFile::write_restore(
                    &self.private,
                    self.expected_id,
                    (home_dir, home_name),
                    (super::ops::OpDir::SessionOps, self.key.clone()),
                    (dst_dir, stage_b.clone()),
                    (dst_dir, dst_name),
                )?;
                let res = self.private.move_child_verified_staged(
                    key,
                    false,
                    self.expected_id,
                    to,
                    name,
                    OsStr::new(&stage_b),
                );
                match res {
                    Ok(()) => {
                        rec_b_file.remove_best_effort();
                        self.clear_pending_record();
                        return Ok(());
                    }
                    Err(err) => {
                        #[cfg(test)]
                        if crate::win_fs::is_simulated_crash(&err) {
                            return Err(err);
                        }
                        let intact = self.open_file().is_ok()
                            && crate::win_fs::flush_dir_if_supported(&self.private.fd).is_ok()
                            && crate::win_fs::flush_dir_if_supported(&to.fd).is_ok();
                        if intact {
                            rec_b_file.remove_best_effort();
                            return Err(err);
                        }
                        return Err(if err.kind() == io::ErrorKind::AlreadyExists {
                            io::Error::other(err)
                        } else {
                            err
                        });
                    }
                }
            }
            self.private
                .move_child_verified(key, self.is_dir, self.expected_id, to, name)
        }
        #[cfg(unix)]
        {
            self.private.move_to(key, to, name)
        }
    }

    pub(super) fn discard(&self) -> io::Result<()> {
        let key = self.key.as_ref();
        #[cfg(windows)]
        {
            crate::win_fs::unlink_child_verified(
                &self.private.fd,
                key,
                self.is_dir,
                self.expected_id,
            )?;
            crate::win_fs::flush_dir_if_supported(&self.private.fd)?;
            self.clear_pending_record();
            Ok(())
        }
        #[cfg(unix)]
        {
            self.private.discard(key)
        }
    }

    pub(super) fn dispose(&self, expected: &EntryToken) -> io::Result<()> {
        #[cfg(unix)]
        let flags = if expected.as_file().metadata()?.is_dir() {
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        };
        #[cfg(windows)]
        if expected.id != self.expected_id || expected.is_dir != self.is_dir {
            return Err(busy("attachment entry changed"));
        }
        let private = self.private.existing(".operations".as_ref())?;
        #[cfg(feature = "test-support")]
        if let Some(hook) = self.private.claim_hook {
            hook(&self.private.path.join(&self.key), true);
        }
        #[cfg(unix)]
        {
            self.private
                .claim_in(self.key.as_ref(), expected, private, |isolated| {
                    Ok(unlinkat(
                        &*isolated.private.fd,
                        isolated.key.as_str(),
                        flags,
                    )?)
                })
        }
        #[cfg(windows)]
        {
            self.private.claim_in_with_intent(
                self.key.as_ref(),
                expected,
                private,
                ClaimIntent::Dispose {
                    ops_dir: super::ops::OpDir::RootOps,
                },
                Claim::discard,
            )
        }
    }
}

#[cfg(not(any(unix, windows)))]
#[expect(
    clippy::unused_self,
    reason = "matches the Unix signature while other platforms have no attachment workspace"
)]
impl Claim {
    pub(super) fn create(_session: &Directory) -> io::Result<(Self, File)> {
        Err(unsupported())
    }

    pub(super) fn into_workspace(self) -> Directory {
        self.private
    }

    pub(super) fn open_file(&self) -> io::Result<File> {
        Err(unsupported())
    }

    pub(super) fn open_dir(&self) -> io::Result<Directory> {
        Err(unsupported())
    }

    pub(super) fn move_to(&self, _to: &Directory, _name: &OsStr) -> io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn discard(&self) -> io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn dispose(&self, _expected: &EntryToken) -> io::Result<()> {
        Err(unsupported())
    }
}

#[cfg(test)]
#[cfg(windows)]
mod win_tests {
    use std::io::Write as _;

    use super::*;

    fn dir_sd_snapshot(path: &Path) -> String {
        let abs = std::path::absolute(path).unwrap();
        let h = w::open_dir_walk_no_follow(&abs).unwrap();
        crate::win_fs::test_sd_snapshot(&h)
    }

    #[test]
    fn open_read_handle_blocks_claim_until_dropped_then_move_succeeds() {
        let root = tempfile::tempdir().unwrap();
        let sess = Directory::session(root.path(), fleet_core::SessionId::new()).unwrap();
        let staged = sess.child("staged").unwrap();

        let mut src = staged.create("note.txt").unwrap();
        src.write_all(b"payload").unwrap();
        src.sync_all().unwrap();
        let token = EntryToken::from_file(&src).unwrap();
        let orig_id = file_ino(&src).unwrap();
        drop(src);

        let reader = staged.entry("note.txt".as_ref()).unwrap();
        let err = staged
            .with_claim("note.txt".as_ref(), &token, &sess, |claim| {
                claim.move_to(&sess, "moved.txt".as_ref())
            })
            .unwrap_err();
        let raw_os = err.raw_os_error().or_else(|| {
            err.get_ref()
                .and_then(std::error::Error::source)
                .and_then(|src| src.downcast_ref::<io::Error>())
                .and_then(io::Error::raw_os_error)
        });
        assert_eq!(raw_os, Some(32));
        assert!(staged.path.join("note.txt").exists());
        assert!(!sess.path.join("moved.txt").exists());
        assert_eq!(file_ino(&reader).unwrap(), orig_id);
        assert_eq!(
            sess.existing(".operations".as_ref())
                .unwrap()
                .count()
                .unwrap(),
            0
        );

        drop(reader);
        staged
            .with_claim("note.txt".as_ref(), &token, &sess, |claim| {
                claim.move_to(&sess, "moved.txt".as_ref())
            })
            .unwrap();

        assert!(!staged.path.join("note.txt").exists());
        let moved = sess.entry("moved.txt".as_ref()).unwrap();
        assert_eq!(file_ino(&moved).unwrap(), orig_id);
        let id = w::file_identity(&moved).unwrap();
        assert_eq!(id.links, 1);
        crate::win_fs::verify_private_handle(&moved, false, true).unwrap();
        drop(moved);
        assert_eq!(
            std::fs::read(sess.path.join("moved.txt")).unwrap(),
            b"payload"
        );
        assert_eq!(
            sess.existing(".operations".as_ref())
                .unwrap()
                .count()
                .unwrap(),
            0
        );
    }

    #[test]
    fn write_error_rollback_discards_after_drop_and_rejects_swapped_id() {
        let root = tempfile::tempdir().unwrap();
        let sess = Directory::session(root.path(), fleet_core::SessionId::new()).unwrap();
        let staged = sess.child("staged").unwrap();

        let mut upload = staged.create("upload.bin").unwrap();
        upload.write_all(b"partial").unwrap();
        let upload_tok = EntryToken::from_file(&upload).unwrap();
        drop(upload);
        staged
            .with_claim("upload.bin".as_ref(), &upload_tok, &sess, Claim::discard)
            .unwrap();
        assert!(!staged.path.join("upload.bin").exists());
        assert_eq!(staged.count().unwrap(), 0);
        assert_eq!(
            sess.existing(".operations".as_ref())
                .unwrap()
                .count()
                .unwrap(),
            0
        );

        let first = staged.create("swap.bin").unwrap();
        let first_tok = EntryToken::from_file(&first).unwrap();
        drop(first);
        std::fs::remove_file(staged.path.join("swap.bin")).unwrap();

        let mut second = staged.create("swap.bin").unwrap();
        second.write_all(b"replacement").unwrap();
        second.sync_all().unwrap();
        let second_id = file_ino(&second).unwrap();
        let second_tok = EntryToken::from_file(&second).unwrap();
        drop(second);
        assert_ne!(first_tok.id, second_id);

        let busy = staged
            .with_claim("swap.bin".as_ref(), &first_tok, &sess, Claim::discard)
            .unwrap_err();
        assert_eq!(busy.kind(), io::ErrorKind::ResourceBusy);
        let kept = staged.entry("swap.bin".as_ref()).unwrap();
        assert_eq!(file_ino(&kept).unwrap(), second_id);
        crate::win_fs::verify_private_handle(&kept, false, true).unwrap();
        drop(kept);

        let abort = staged
            .with_claim("swap.bin".as_ref(), &second_tok, &sess, |claim| {
                let opened = claim.open_file()?;
                assert_eq!(file_ino(&opened).unwrap(), second_id);
                drop(opened);
                Err::<(), _>(io::Error::other("abort"))
            })
            .unwrap_err();
        assert_eq!(abort.kind(), io::ErrorKind::Other);
        let back = staged.entry("swap.bin".as_ref()).unwrap();
        assert_eq!(file_ino(&back).unwrap(), second_id);
        crate::win_fs::verify_private_handle(&back, false, true).unwrap();
        drop(back);
        assert_eq!(
            std::fs::read(staged.path.join("swap.bin")).unwrap(),
            b"replacement"
        );
        assert_eq!(
            sess.existing(".operations".as_ref())
                .unwrap()
                .count()
                .unwrap(),
            0
        );
    }

    #[test]
    fn staged_lock_contention_filtering_dacl_and_reuse() {
        let root = tempfile::tempdir().unwrap();
        let sess = Directory::session(root.path(), fleet_core::SessionId::new()).unwrap();
        let lock_path = sess.path.join(STAGED_LOCK);

        let shared_a = sess.try_lock_staged_shared().unwrap();
        let shared_b = sess.try_lock_staged_shared().unwrap();
        let lock_file = sess
            .open_child(
                OsStr::new(STAGED_LOCK),
                w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE,
                w::ChildKind::File,
            )
            .unwrap();
        let lock_id = file_ino(&lock_file).unwrap();
        drop(lock_file);

        assert_eq!(
            sess.try_lock_staged_exclusive().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            sess.remove_staged_lock().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let os = |r: io::Result<()>| r.unwrap_err().raw_os_error();
        let moved = sess.path.join("m");
        assert_eq!(
            (
                os(std::fs::rename(&lock_path, &moved)),
                os(std::fs::remove_file(&lock_path))
            ),
            (Some(32), Some(32))
        );
        assert!(lock_path.exists());

        drop(sess.create("keep.txt").unwrap());
        let listed: Vec<_> = sess
            .entries()
            .unwrap()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert!(listed.iter().any(|n| n == "keep.txt"));
        assert!(!listed.iter().any(|n| n.eq_ignore_ascii_case(STAGED_LOCK)));
        assert_eq!(sess.count().unwrap(), listed.len());
        assert_eq!(
            sess.entry(OsStr::new(".STAGED.LOCK")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            sess.create(".STAGED.LOCK").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        drop((shared_a, shared_b));
        assert!(lock_path.exists());

        let exclusive = sess.try_lock_staged_exclusive().unwrap();
        let lock_file = sess
            .open_child(
                OsStr::new(STAGED_LOCK),
                w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE,
                w::ChildKind::File,
            )
            .unwrap();
        assert_eq!(file_ino(&lock_file).unwrap(), lock_id);
        drop(lock_file);
        assert_eq!(
            sess.try_lock_staged_shared().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            sess.try_lock_staged_exclusive().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            sess.remove_staged_lock().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(os(std::fs::rename(&lock_path, &moved)), Some(32));
        drop(exclusive);

        crate::win_fs::test_apply_sddl(&lock_path, "D:P(A;;FA;;;WD)", false);
        assert_eq!(
            sess.try_lock_staged_shared().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            sess.try_lock_staged_exclusive().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            sess.remove_staged_lock().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        std::fs::remove_file(&lock_path).unwrap();

        drop(sess.try_lock_staged_shared().unwrap());
        assert!(lock_path.exists());
        sess.remove_staged_lock().unwrap();
        assert!(!lock_path.exists());
        sess.remove_staged_lock().unwrap();

        let outside = tempfile::tempdir().unwrap();
        crate::win_fs::create_test_junction(&lock_path, outside.path());
        assert!(sess.try_lock_staged_shared().is_err());
        assert!(sess.try_lock_staged_exclusive().is_err());
        assert!(sess.remove_staged_lock().is_err());
        std::fs::remove_dir(&lock_path).unwrap();
    }

    #[test]
    fn non_private_dirs_fail_closed_without_tightening_dacl() {
        let base_att = tempfile::tempdir().unwrap();
        let att_path = base_att.path().join("attachments");
        std::fs::create_dir(&att_path).unwrap();
        let before_att = dir_sd_snapshot(&att_path);
        assert_eq!(
            Directory::prepare_root(base_att.path()).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(dir_sd_snapshot(&att_path), before_att);

        let base_ops = tempfile::tempdir().unwrap();
        let root_ops = Directory::prepare_root(base_ops.path()).unwrap();
        let ops_path = root_ops.path.join(".operations");
        crate::win_fs::test_apply_sddl(&ops_path, "D:P(A;OICI;FA;;;WD)", true);
        let before_world = dir_sd_snapshot(&ops_path);
        assert_eq!(
            root_ops.child(".operations").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            Directory::prepare_root(base_ops.path()).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(dir_sd_snapshot(&ops_path), before_world);

        std::fs::remove_dir(&ops_path).unwrap();
        std::fs::create_dir(&ops_path).unwrap();
        let before_unprotected = dir_sd_snapshot(&ops_path);
        assert_eq!(
            root_ops.child(".operations").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(dir_sd_snapshot(&ops_path), before_unprotected);

        let base_sess = tempfile::tempdir().unwrap();
        let root_sess = Directory::prepare_root(base_sess.path()).unwrap();
        let sid = fleet_core::SessionId::new();
        let sess_path = root_sess.path.join(sid.to_string());
        std::fs::create_dir(&sess_path).unwrap();
        let before_sess = dir_sd_snapshot(&sess_path);
        assert_eq!(
            Directory::session(base_sess.path(), sid)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            root_sess
                .existing(sid.to_string().as_ref())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(dir_sd_snapshot(&sess_path), before_sess);

        let base_file = tempfile::tempdir().unwrap();
        let live_sess = Directory::session(base_file.path(), fleet_core::SessionId::new()).unwrap();
        drop(live_sess.create("exposed.txt").unwrap());
        let exposed = live_sess.path.join("exposed.txt");
        crate::win_fs::test_apply_sddl(&exposed, "D:P(A;;FA;;;WD)", false);
        assert_eq!(
            live_sess.entry("exposed.txt".as_ref()).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn entries_skips_child_replaced_after_enumeration() {
        let root = tempfile::tempdir().unwrap();
        let sess = Directory::session(root.path(), fleet_core::SessionId::new()).unwrap();
        drop(sess.create("keep.txt").unwrap());
        drop(sess.create("swap.txt").unwrap());
        drop(sess.child("swap_dir").unwrap());
        let listed = sess
            .entries_with(|name| {
                if name == "swap.txt" {
                    std::fs::remove_file(sess.path.join("swap.txt")).unwrap();
                    drop(sess.create("swap.txt").unwrap());
                } else if name == "swap_dir" {
                    std::fs::remove_dir(sess.path.join("swap_dir")).unwrap();
                    drop(sess.child("swap_dir").unwrap());
                }
            })
            .unwrap();
        let names: Vec<_> = listed.into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, vec![OsString::from("keep.txt")]);
    }

    #[test]
    fn junctions_at_session_staged_and_entry_fail_closed() {
        let base = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let root = Directory::prepare_root(base.path()).unwrap();

        let sid_junc = fleet_core::SessionId::new();
        let sess_junc = root.path.join(sid_junc.to_string());
        crate::win_fs::create_test_junction(&sess_junc, outside.path());
        assert!(Directory::session(base.path(), sid_junc).is_err());
        assert!(root.existing(sid_junc.to_string().as_ref()).is_err());
        std::fs::remove_dir(&sess_junc).unwrap();

        let sid = fleet_core::SessionId::new();
        let sess = Directory::session(base.path(), sid).unwrap();
        let staged_junc = sess.path.join("staged");
        crate::win_fs::create_test_junction(&staged_junc, outside.path());
        assert!(sess.child("staged").is_err());
        assert!(sess.existing("staged".as_ref()).is_err());
        std::fs::remove_dir(&staged_junc).unwrap();

        let entry_junc = sess.path.join("note.txt");
        crate::win_fs::create_test_junction(&entry_junc, outside.path());
        assert!(sess.entry("note.txt".as_ref()).is_err());
        assert!(sess.create("note.txt").is_err());
        std::fs::remove_dir(&entry_junc).unwrap();
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
    }

    #[test]
    fn entries_skips_unsupported_sibling_names_without_aborting() {
        let base = tempfile::tempdir().unwrap();
        let sess = Directory::session(base.path(), fleet_core::SessionId::new()).unwrap();
        drop(sess.create("keep.txt").unwrap());
        let trailing = PathBuf::from(format!(r"{}\bad.", sess.path.display()));
        std::fs::write(&trailing, b"odd").unwrap();
        let listed = sess.entries().unwrap();
        let names: Vec<_> = listed.into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, vec![OsString::from("keep.txt")]);
        assert_eq!(std::fs::read(&trailing).unwrap(), b"odd");
        std::fs::remove_file(&trailing).unwrap();
    }

    #[test]
    fn claim_move_to_and_entry_refuse_staged_lock_names() {
        let base = tempfile::tempdir().unwrap();
        let sess = Directory::session(base.path(), fleet_core::SessionId::new()).unwrap();
        let (claim, mut file) = Claim::create(&sess).unwrap();
        std::io::Write::write_all(&mut file, b"data").unwrap();
        drop(file);
        for reserved in [STAGED_LOCK, ".STAGED.LOCK"] {
            assert_eq!(
                claim
                    .move_to(&sess, OsStr::new(reserved))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert!(!sess.path.join(STAGED_LOCK).exists());
        claim.discard().unwrap();

        let lock = sess.try_lock_staged_shared().unwrap();
        for reserved in [STAGED_LOCK, ".STAGED.LOCK"] {
            assert_eq!(
                sess.entry(OsStr::new(reserved)).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }
        // Exercise the post-open long-leaf check directly so it is verified
        // even on NTFS volumes where 8.3 short names are disabled.
        assert_eq!(
            sess.open_verified_entry(OsStr::new(STAGED_LOCK))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        let acc = w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let raw_lock = sess
            .open_child(OsStr::new(STAGED_LOCK), acc, w::ChildKind::File)
            .unwrap();
        let raw_id = w::file_identity(&raw_lock).unwrap().stable_id().unwrap();
        if let Ok(short_file) = sess.open_child(OsStr::new("STAGED~1.LOC"), acc, w::ChildKind::File)
        {
            assert_eq!(
                w::file_identity(&short_file).unwrap().stable_id().unwrap(),
                raw_id
            );
            drop(short_file);
            assert_eq!(
                sess.entry(OsStr::new("STAGED~1.LOC")).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }
        drop((raw_lock, lock));
    }
}
