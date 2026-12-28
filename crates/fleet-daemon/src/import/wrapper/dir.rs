use std::fs::File;
use std::io::{self, ErrorKind, Write as _};
use std::path::Path;
use std::sync::Arc;

#[cfg(windows)]
use fleet_core::win_fs::{self as win, ChildDisposition, ChildKind};
#[cfg(unix)]
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags};

#[derive(Debug)]
pub(super) struct Dir {
    pub(super) file: File,
    parent: Option<(Arc<Self>, String)>,
    #[cfg(unix)]
    home: Option<std::path::PathBuf>,
    #[cfg(windows)]
    _pins: Option<win::PinnedParent>,
}

impl Dir {
    pub(super) fn staging(home: &Path, create: bool) -> io::Result<Arc<Self>> {
        let home = std::path::absolute(home)?;
        #[cfg(unix)]
        let file = fleet_core::attachment::paths::open_directory(&home)?;
        #[cfg(windows)]
        let pins = win::open_dir_walk_pinned_no_follow(&home)?;
        #[cfg(windows)]
        win::ensure_handle_on_local_disk(pins.dir())?;
        let dir = Arc::new(Self {
            #[cfg(unix)]
            file,
            #[cfg(unix)]
            home: Some(home),
            #[cfg(windows)]
            file: pins.dir().try_clone()?,
            #[cfg(windows)]
            _pins: Some(pins),
            parent: None,
        });
        dir.child("imports", create)?.child("canopy", create)
    }

    pub(super) fn child(self: &Arc<Self>, name: &str, create: bool) -> io::Result<Arc<Self>> {
        match self.directory(name, false) {
            Err(error) if create && error.kind() == ErrorKind::NotFound => {
                self.directory(name, true)
            }
            result => result,
        }
    }

    pub(super) fn directory(
        self: &Arc<Self>,
        name: &str,
        exclusive: bool,
    ) -> io::Result<Arc<Self>> {
        if Path::new(name).file_name() != Some(name.as_ref()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let file = self.open(name, true, exclusive)?;
        let child = Self {
            file,
            parent: Some((self.clone(), name.to_owned())),
            #[cfg(unix)]
            home: None,
            #[cfg(windows)]
            _pins: None,
        };
        if let Err(error) = child.verify() {
            if exclusive {
                #[cfg(windows)]
                return Err(win::delete_handle_on_error(&child.file, error));
                #[cfg(unix)]
                if let (Ok(named), Ok(held)) = (
                    fs::statat(&self.file, name, AtFlags::SYMLINK_NOFOLLOW),
                    fs::fstat(&child.file),
                ) && named.st_dev == held.st_dev
                    && named.st_ino == held.st_ino
                {
                    let _ = fs::unlinkat(&self.file, name, AtFlags::REMOVEDIR);
                }
            }
            return Err(error);
        }
        #[cfg(windows)]
        if exclusive {
            return Ok(Arc::new(Self {
                file: self.repin(name, child.file, true)?,
                ..child
            }));
        }
        Ok(Arc::new(child))
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        #[cfg(unix)]
        if let Some(path) = &self.home {
            let named = fs::statat(fs::CWD, path, AtFlags::SYMLINK_NOFOLLOW)?;
            let held = fs::fstat(&self.file)?;
            if named.st_dev != held.st_dev || named.st_ino != held.st_ino {
                return Err(io::Error::other("import home changed"));
            }
        }
        if let Some((parent, name)) = &self.parent {
            #[cfg(unix)]
            {
                let named = fs::statat(&parent.file, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)?;
                let held = fs::fstat(&self.file)?;
                if named.st_dev != held.st_dev
                    || named.st_ino != held.st_ino
                    || held.st_dev != fs::fstat(&parent.file)?.st_dev
                {
                    return Err(io::Error::other("staging directory changed"));
                }
            }
            #[cfg(test)]
            if name == "fail-verify" {
                return Err(ErrorKind::InvalidData.into());
            }
            #[cfg(windows)]
            if !win::path_eq_ci(
                Path::new(name),
                Path::new(&crate::win_fs::long_leaf_name_from_handle(&self.file)?),
            ) {
                return Err(io::Error::other("short filename alias"));
            }
            parent.verify()?;
        }
        Ok(())
    }

    pub(super) fn walk(self: &Arc<Self>, remove: bool, depth: usize) -> io::Result<()> {
        if depth > 512 {
            return Err(io::Error::other("staged directory too deep"));
        }
        for name in self.names()? {
            #[cfg(test)]
            if name == "fail-cleanup" {
                return Err(ErrorKind::PermissionDenied.into());
            }
            let directory = self.is_dir(&name)?;
            if directory {
                self.child(&name, false)?.walk(remove, depth + 1)?;
            }
            if remove {
                self.unlink(&name, directory)?;
            }
        }
        Ok(())
    }

    pub(super) fn relocate(self: Arc<Self>, target: &str) -> io::Result<Arc<Self>> {
        self.verify()?;
        let dir = Arc::try_unwrap(self).map_err(|_| io::Error::other("wrapper still in use"))?;
        let (parent, name) = dir.parent.ok_or(ErrorKind::InvalidInput)?;
        #[cfg(unix)]
        let file = {
            if !cfg!(any(target_os = "macos", target_os = "linux")) {
                return Err(ErrorKind::Unsupported.into());
            }
            parent.publish(&name, &parent, target, true)?;
            dir.file
        };
        #[cfg(windows)]
        let file = {
            let pin = parent.repin(&name, dir.file, false)?;
            win::rename_handle_to(&pin, &parent.file, target.as_ref(), false)?;
            pin
        };
        let held = Arc::new(Self {
            file,
            parent: Some((parent.clone(), target.to_owned())),
            #[cfg(unix)]
            home: None,
            #[cfg(windows)]
            _pins: None,
        });
        if let Err(error) = held.verify() {
            #[cfg(unix)]
            parent.publish(target, &parent, &name, true)?;
            #[cfg(windows)]
            win::rename_handle_to(&held.file, &parent.file, name.as_ref(), false)?;
            return Err(error);
        }
        Ok(held)
    }

    pub(super) fn discard(self: Arc<Self>, scratch: &str) -> io::Result<()> {
        self.verify()?;
        self.walk(false, 0)?;
        let held = self.relocate(scratch)?;
        held.walk(true, 0)?;
        held.verify()?;
        #[cfg(unix)]
        {
            let (parent, name) = held.parent.as_ref().ok_or(ErrorKind::InvalidInput)?;
            parent.unlink(name, true)
        }
        #[cfg(windows)]
        win::delete_handle(&held.file)
    }

    pub(super) fn replace_file(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let scratch = super::scratch_name();
        let mut file = self.open(&scratch, false, true)?;
        let written = file.write_all(bytes);
        drop(file);
        let result = written.and_then(|()| self.publish(&scratch, self, name, false));
        if result.is_err() {
            self.unlink(&scratch, false)?;
        }
        result
    }

    pub(super) fn publish(
        &self,
        scratch: &str,
        dest: &Self,
        name: &str,
        directory: bool,
    ) -> io::Result<()> {
        self.verify()?;
        dest.verify()?;
        if self.is_dir(scratch)? != directory {
            return Err(io::Error::other("staging entry changed"));
        }
        #[cfg(test)]
        if name == "fail-publish"
            && let Some((_, from)) = &self.parent
            && (from == "skills" || from.starts_with(super::SCRATCH))
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        #[cfg(unix)]
        {
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            if directory {
                let flags = fs::RenameFlags::NOREPLACE;
                return Ok(fs::renameat_with(
                    &self.file, scratch, &dest.file, name, flags,
                )?);
            }
            Ok(fs::renameat(&self.file, scratch, &dest.file, name)?)
        }
        #[cfg(windows)]
        win::rename_handle_to(
            &self.movable(scratch, directory)?,
            &dest.file,
            name.as_ref(),
            !directory,
        )
    }

    pub(super) fn unlink(&self, name: &str, directory: bool) -> io::Result<()> {
        self.verify()?;
        #[cfg(unix)]
        {
            let flags = if directory {
                AtFlags::REMOVEDIR
            } else {
                AtFlags::empty()
            };
            Ok(fs::unlinkat(&self.file, name, flags)?)
        }
        #[cfg(windows)]
        win::delete_handle(&self.movable(name, directory)?)
    }
}

#[cfg(unix)]
impl Dir {
    pub(super) fn names(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::Dir::read_from(&self.file)? {
            let entry = entry?;
            let name = entry.file_name().to_str().map_err(io::Error::other)?;
            if !matches!(name, "." | "..") {
                names.push(name.to_owned());
            }
        }
        Ok(names)
    }

    pub(super) fn is_dir(&self, name: &str) -> io::Result<bool> {
        let stat = fs::statat(&self.file, name, AtFlags::SYMLINK_NOFOLLOW)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => Ok(true),
            FileType::RegularFile if stat.st_nlink == 1 => Ok(false),
            _ => Err(io::Error::other("expected a plain staging entry")),
        }
    }

    pub(super) fn open(&self, name: &str, directory: bool, create: bool) -> io::Result<File> {
        if create {
            self.verify()?;
        }
        let flags = OFlags::CLOEXEC
            | OFlags::NOFOLLOW
            | if directory {
                if create {
                    fs::mkdirat(&self.file, name, Mode::RWXU)?;
                }
                OFlags::RDONLY | OFlags::DIRECTORY
            } else if create {
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL
            } else {
                if self.is_dir(name)? {
                    return Err(ErrorKind::IsADirectory.into());
                }
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY
            };
        #[cfg(test)]
        let flags = if create && name == "fail-open" {
            OFlags::WRONLY | OFlags::NOFOLLOW
        } else {
            flags
        };
        let opened = fs::openat(&self.file, name, flags, Mode::RUSR | Mode::WUSR);
        if directory && create && opened.is_err() {
            let _ = fs::unlinkat(&self.file, name, AtFlags::REMOVEDIR);
        }
        Ok(opened?.into())
    }
}

#[cfg(windows)]
impl Dir {
    pub(super) fn names(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        win::visit_dir_entries(&self.file, |name, _| {
            names.push(
                name.into_string()
                    .map_err(|_| io::Error::from(ErrorKind::InvalidData)),
            );
            true
        })?;
        names.into_iter().collect()
    }

    pub(super) fn is_dir(&self, name: &str) -> io::Result<bool> {
        let file = self.existing(name, ChildKind::Any, 0)?;
        let id = win::file_identity(&file)?;
        if !id.is_dir() && id.links != 1 {
            return Err(io::Error::other("expected a plain staging file"));
        }
        Ok(id.is_dir())
    }

    fn movable(&self, name: &str, directory: bool) -> io::Result<File> {
        let kind = if directory {
            ChildKind::Directory
        } else {
            ChildKind::File
        };
        self.existing(name, kind, win::DELETE)
    }

    fn existing(&self, name: &str, kind: ChildKind, access: u32) -> io::Result<File> {
        win::open_child_no_follow(
            &self.file,
            name.as_ref(),
            access | win::FILE_READ_ATTRIBUTES | win::SYNCHRONIZE,
            win::SHARE_ALL,
            ChildDisposition::OpenExisting,
            kind,
        )
    }

    fn repin(&self, name: &str, file: File, created: bool) -> io::Result<File> {
        let reopen = |dir: &File, extra| {
            win::reopen_dir_handle_no_follow(dir, win::DIR_READ_ACCESS | extra, win::SHARE_ALL)
        };
        let anchor = reopen(&file, 0).inspect_err(|_| {
            if created {
                let _ = win::delete_handle(&file);
            }
        })?;
        drop(file);
        let extra = if created { 0 } else { win::DELETE };
        win::open_child_no_follow(
            &self.file,
            name.as_ref(),
            win::DIR_READ_ACCESS | extra,
            win::SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .and_then(|pin| {
            if win::file_identity(&pin)?.stable_id()? != win::file_identity(&anchor)?.stable_id()? {
                return Err(io::Error::other("staging directory changed"));
            }
            Ok(pin)
        })
        .inspect_err(|_| {
            if created && let Ok(held) = reopen(&anchor, win::DELETE) {
                let _ = win::delete_handle(&held);
            }
        })
    }

    pub(super) fn open(&self, name: &str, directory: bool, create: bool) -> io::Result<File> {
        use windows_sys::Win32::Storage::FileSystem::FILE_GENERIC_WRITE;
        let (kind, access) = if directory {
            (ChildKind::Directory, win::DIR_READ_ACCESS)
        } else if create {
            (
                ChildKind::File,
                FILE_GENERIC_WRITE | win::FILE_READ_ATTRIBUTES,
            )
        } else {
            (ChildKind::File, win::FILE_GENERIC_READ)
        };
        let (disposition, access) = if create {
            (ChildDisposition::CreateNew, access | win::DELETE)
        } else {
            (ChildDisposition::OpenExisting, access)
        };
        win::open_child_no_follow(
            &self.file,
            name.as_ref(),
            access,
            win::SHARE_NO_DELETE,
            disposition,
            kind,
        )
    }
}
