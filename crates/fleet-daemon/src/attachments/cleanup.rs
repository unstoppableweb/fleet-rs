use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use fleet_core::SessionId;
use fleet_core::file_lock::FileLock;

use super::{STAGED, directory::Directory};

pub(super) struct Root {
    home: Directory,
    pub(super) dir: Directory,
}

impl Root {
    pub(super) fn open(home: &Path) -> io::Result<Self> {
        let home = Directory::home(home)?;
        let dir = home.existing("attachments".as_ref())?;
        Ok(Self { home, dir })
    }

    fn verify(&self) -> io::Result<()> {
        self.home.verify_child("attachments".as_ref(), &self.dir)
    }

    pub(super) fn folder(self: &Arc<Self>, id: SessionId) -> io::Result<Folder> {
        self.pin_folder(id, false)
    }

    pub(super) fn folder_for_discard(self: &Arc<Self>, id: SessionId) -> io::Result<Folder> {
        self.pin_folder(id, true)
    }

    fn pin_folder(self: &Arc<Self>, id: SessionId, for_discard: bool) -> io::Result<Folder> {
        let name = id.to_string();
        let dir = self.dir.existing(name.as_ref())?;
        let lock = for_discard
            .then(|| dir.try_lock_staged_exclusive())
            .transpose()?;
        let staged = match optional_directory(&dir, STAGED) {
            #[cfg(windows)]
            Err(error)
                if error.kind() == io::ErrorKind::NotADirectory
                    && dir.entry(STAGED.as_ref()).is_ok() =>
            {
                None
            }
            Err(error)
                if for_discard
                    && error.kind() == io::ErrorKind::NotADirectory
                    && dir.entry(STAGED.as_ref()).is_ok() =>
            {
                None
            }
            result => result?,
        };
        Ok(Folder {
            root: Arc::clone(self),
            name,
            dir,
            staged,
            #[cfg(windows)]
            lock,
            #[cfg(not(windows))]
            _lock: lock,
        })
    }
}

pub(crate) struct Folder {
    root: Arc<Root>,
    name: String,
    pub(super) dir: Directory,
    staged: Option<Directory>,
    #[cfg(windows)]
    lock: Option<FileLock<Arc<File>>>,
    #[cfg(not(windows))]
    _lock: Option<FileLock<Arc<File>>>,
}

impl Folder {
    fn verify(&self) -> io::Result<()> {
        self.root.verify()?;
        self.root.dir.verify_child(self.name.as_ref(), &self.dir)
    }

    pub(super) fn expire(&self, before: SystemTime) -> io::Result<()> {
        #[cfg(windows)]
        let lock_guard = if self.staged.is_some() && self.lock.is_none() {
            Some(self.dir.try_lock_staged_exclusive()?)
        } else {
            None
        };
        #[cfg(windows)]
        if lock_guard.is_some() {
            self.verify()?;
            if let Some(staged) = &self.staged {
                self.dir.verify_child(STAGED.as_ref(), staged)?;
            }
        }
        self.staged_files(|file| Ok(file.metadata()?.modified()? < before))
    }

    pub(super) fn empty_staged(&self) -> io::Result<()> {
        self.verify()?;
        self.staged_files(|_| Ok(true))?;
        if let Some(staged) = &self.staged
            && staged.count()? != 0
        {
            return Err(io::ErrorKind::DirectoryNotEmpty.into());
        }
        Ok(())
    }

    fn staged_files(&self, eligible: impl Fn(&File) -> io::Result<bool>) -> io::Result<()> {
        let Some(staged) = &self.staged else {
            return Ok(());
        };
        let bound = || {
            self.verify()?;
            self.dir.verify_child(STAGED.as_ref(), staged)
        };
        bound()?;
        clean_files(staged, &self.root.dir, eligible, bound)
    }

    pub(super) fn stop(&mut self) -> io::Result<()> {
        #[cfg(windows)]
        let _lock_guard = if self.lock.is_none() {
            if self.staged.is_some() {
                Some(self.dir.try_lock_staged_exclusive()?)
            } else {
                self.dir.try_lock_staged_exclusive_if_present()?
            }
        } else {
            None
        };
        self.verify()?;
        #[cfg(windows)]
        if let Some(staged) = &self.staged {
            self.dir.verify_child(STAGED.as_ref(), staged)?;
        }
        let staged = self.staged.take();
        clear_staged_dir(&self.dir, &self.root.dir, staged, || self.verify())
    }

    pub(super) fn discard(mut self) -> io::Result<()> {
        #[cfg(windows)]
        if self.lock.is_none() {
            self.lock = Some(self.dir.try_lock_staged_exclusive()?);
        }
        self.verify()?;
        #[cfg(windows)]
        if let Some(staged) = &self.staged {
            self.dir.verify_child(STAGED.as_ref(), staged)?;
        } else {
            match optional_directory(&self.dir, STAGED) {
                Ok(None) => {}
                Ok(Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::ResourceBusy,
                        "attachment directory changed",
                    ));
                }
                Err(error)
                    if error.kind() == io::ErrorKind::NotADirectory
                        && self.dir.entry(STAGED.as_ref()).is_ok() => {}
                Err(error) => return Err(error),
            }
        }
        let expected = super::directory::EntryToken::from_file(&self.dir.fd)?;
        let staged_expected = self
            .staged
            .take()
            .map(|staged| super::directory::EntryToken::from_file(&staged.fd))
            .transpose()?;
        let Self {
            root,
            name,
            dir,
            staged: _,
            #[cfg(windows)]
            lock,
            #[cfg(not(windows))]
            _lock,
        } = self;
        drop(dir);
        #[cfg(windows)]
        drop(lock);
        root.dir
            .claim_in(name.as_ref(), &expected, root.dir.clone(), |claim| {
                let bound = || root.verify();
                bound()?;
                let claimed = open_claimed_dir(claim, &expected)?;
                let inner = (|| -> io::Result<()> {
                    #[cfg(windows)]
                    claimed.remove_staged_lock()?;
                    if let Some(staged_expected) = &staged_expected {
                        clear_staged_expected(&claimed, &root.dir, staged_expected, bound)
                            .or_else(keep_nonempty)?;
                    }
                    if let Some(operations) = optional_directory(&claimed, ".operations")? {
                        claimed.verify_child(".operations".as_ref(), &operations)?;
                        let ops_expected = super::directory::EntryToken::from_file(&operations.fd)?;
                        drop(operations);
                        claimed
                            .claim_in(
                                ".operations".as_ref(),
                                &ops_expected,
                                root.dir.clone(),
                                |empty| {
                                    bound()?;
                                    empty.dispose(&ops_expected)
                                },
                            )
                            .or_else(keep_nonempty)?;
                    }
                    clean_files(&claimed, &root.dir, |_| Ok(true), bound)?;
                    Ok(())
                })();
                drop(claimed);
                inner?;
                bound()?;
                claim.dispose(&expected)
            })
    }
}

fn clear_staged_dir(
    parent: &Directory,
    root_dir: &Directory,
    staged: Option<Directory>,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    let Some(staged) = staged else {
        return Ok(());
    };
    parent.verify_child(STAGED.as_ref(), &staged)?;
    let expected = super::directory::EntryToken::from_file(&staged.fd)?;
    drop(staged);
    clear_staged_expected(parent, root_dir, &expected, bound)
}

fn clear_staged_expected(
    parent: &Directory,
    root_dir: &Directory,
    expected: &super::directory::EntryToken,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    let Some(staged) = optional_directory(parent, STAGED)? else {
        return Ok(());
    };
    let same = expected.matches(&staged.fd)?;
    drop(staged);
    if !same {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "attachment directory changed",
        ));
    }
    parent.claim_in(STAGED.as_ref(), expected, root_dir.clone(), |claim| {
        bound()?;
        let claimed = open_claimed_dir(claim, expected)?;
        let inner = clean_files(&claimed, root_dir, |_| Ok(true), &bound);
        drop(claimed);
        inner?;
        bound()?;
        claim.dispose(expected)
    })
}

fn open_claimed_dir(
    claim: &super::directory::Claim,
    expected: &super::directory::EntryToken,
) -> io::Result<Directory> {
    let claimed = claim.open_dir()?;
    if !expected.matches(&claimed.fd)? {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "attachment directory changed",
        ));
    }
    Ok(claimed)
}

fn clean_files(
    dir: &Directory,
    root_dir: &Directory,
    eligible: impl Fn(&File) -> io::Result<bool>,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    clean_files_with(dir, root_dir, super::directory::file_ino, eligible, bound)
}

fn clean_files_with(
    dir: &Directory,
    root_dir: &Directory,
    read_id: impl Fn(&File) -> io::Result<super::directory::EntryId>,
    eligible: impl Fn(&File) -> io::Result<bool>,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    for (name, ino) in dir.entries()? {
        if !name.to_str().is_some_and(stored_name) {
            continue;
        }
        let Ok(file) = dir.entry(&name) else { continue };
        if read_id(&file)? != ino || !eligible(&file)? {
            continue;
        }
        bound()?;
        let expected = super::directory::EntryToken::from_file(&file)?;
        drop(file);
        dir.claim_in(&name, &expected, root_dir.clone(), |claim| {
            bound()?;
            let opened = claim.open_file()?;
            let ok = expected.matches(&opened)? && eligible(&opened)?;
            drop(opened);
            if !ok {
                return Err(io::Error::other("attachment changed"));
            }
            claim.dispose(&expected)
        })?;
    }
    Ok(())
}

fn keep_nonempty(error: io::Error) -> io::Result<()> {
    if error.kind() == io::ErrorKind::DirectoryNotEmpty {
        Ok(())
    } else {
        Err(error)
    }
}

fn stored_name(name: &str) -> bool {
    use fleet_core::attachment::disk_name;
    let (stem, ext) = name.rfind('.').map_or((name, ""), |at| name.split_at(at));
    let base_matches = |stem: &str| {
        let base = format!("{stem}{ext}");
        disk_name(&base) == base
            || (stem.ends_with('-') && disk_name(&format!("{stem}x{ext}")) == base)
    };
    base_matches(stem)
        || stem.rsplit_once('-').is_some_and(|(base, number)| {
            number.parse::<u32>().is_ok_and(|n| {
                (2..=super::MAX_SUFFIX).contains(&n)
                    && super::candidate(&format!("{base}{ext}"), n) == name
                    && base_matches(base)
            })
        })
}

fn optional_directory(dir: &Directory, name: &str) -> io::Result<Option<Directory>> {
    match dir.existing(name.as_ref()) {
        Ok(child) => Ok(Some(child)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_claimed_dir_rejects_mismatched_token() {
        let base = tempfile::tempdir().unwrap();
        let root = Directory::prepare_root(base.path()).unwrap();
        let sess_a = Directory::session(base.path(), SessionId::new()).unwrap();
        let sess_b = Directory::session(base.path(), SessionId::new()).unwrap();
        let dir_a = sess_a.child(STAGED).unwrap();
        let dir_b = sess_b.child(STAGED).unwrap();
        drop(dir_b.create("keep.txt").unwrap());
        let tok_a = super::super::directory::EntryToken::from_file(&dir_a.fd).unwrap();
        let tok_b = super::super::directory::EntryToken::from_file(&dir_b.fd).unwrap();
        drop((dir_a, dir_b));
        let err = sess_b
            .claim_in(STAGED.as_ref(), &tok_b, root, |claim| {
                open_claimed_dir(claim, &tok_a).map(|_| ())
            })
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
        assert!(sess_b.path.join(STAGED).join("keep.txt").exists());
    }

    #[test]
    fn clean_files_propagates_identity_error() {
        let base = tempfile::tempdir().unwrap();
        let root = Directory::prepare_root(base.path()).unwrap();
        let sess = Directory::session(base.path(), SessionId::new()).unwrap();
        let staged = sess.child(STAGED).unwrap();
        drop(staged.create("keep.txt").unwrap());
        let err = clean_files_with(
            &staged,
            &root,
            |_| Err(io::Error::new(io::ErrorKind::Interrupted, "metadata error")),
            |_| Ok(true),
            || Ok(()),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
        assert!(staged.path.join("keep.txt").exists());
    }

    #[cfg(windows)]
    #[test]
    fn orphan_with_regular_staged_file_is_swept() {
        let base = tempfile::tempdir().unwrap();
        let sid = SessionId::new();
        let sess = Directory::session(base.path(), sid).unwrap();
        let sess_path = sess.path.clone();
        let mut f = sess.create(STAGED).unwrap();
        std::io::Write::write_all(&mut f, b"sent").unwrap();
        drop((f, sess));

        let root = Arc::new(Root::open(base.path()).unwrap());
        let mut folder = root.folder(sid).unwrap();
        assert!(folder.staged.is_none());
        folder.expire(SystemTime::now()).unwrap();
        folder.stop().unwrap();
        assert!(!sess_path.join(".staged.lock").exists());
        folder.discard().unwrap();
        assert!(!sess_path.exists());
    }

    #[cfg(windows)]
    #[test]
    fn cleanup_routes_skip_while_shared_staging_lock_held() {
        let base = tempfile::tempdir().unwrap();
        let sid = SessionId::new();
        let sess = Directory::session(base.path(), sid).unwrap();
        let sess_path = sess.path.clone();
        let staged = sess.child(STAGED).unwrap();
        let mut f = staged.create("note.txt").unwrap();
        std::io::Write::write_all(&mut f, b"upload").unwrap();
        let note_path = staged.path.join("note.txt");
        drop((f, staged));

        let shared = sess.try_lock_staged_shared().unwrap();
        let root = Arc::new(Root::open(base.path()).unwrap());
        let future = SystemTime::now() + std::time::Duration::from_secs(60);

        let f_exp = root.folder(sid).unwrap();
        assert_eq!(
            f_exp.expire(future).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(f_exp);
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        let mut f_stop = root.folder(sid).unwrap();
        assert_eq!(f_stop.stop().unwrap_err().kind(), io::ErrorKind::WouldBlock);
        drop(f_stop);
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        let f_disc = root.folder(sid).unwrap();
        assert_eq!(
            f_disc.discard().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(sess_path.exists());
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        drop((shared, sess));
        root.folder(sid).unwrap().stop().unwrap();
        assert!(!note_path.exists());
        root.folder(sid).unwrap().discard().unwrap();
        assert!(!sess_path.exists());
    }
}
