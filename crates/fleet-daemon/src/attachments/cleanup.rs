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

    #[cfg(windows)]
    pub(super) fn home_id(&self) -> io::Result<super::directory::EntryId> {
        super::directory::file_ino(&self.home.fd)
    }

    #[cfg(windows)]
    pub(super) fn recover_move_leftovers(&self) -> io::Result<usize> {
        self.verify()?;
        let mut recovered = recover_dir_leftovers(&self.dir)?;
        if let Some(ops) = optional_directory(&self.dir, ".operations")? {
            self.dir.verify_child(".operations".as_ref(), &ops)?;
            recovered += recover_dir_leftovers(&ops)?;
        }
        for (name, _) in self.dir.entries()? {
            if name
                .to_str()
                .and_then(|s| s.parse::<SessionId>().ok())
                .is_none()
            {
                continue;
            }
            let Ok(sess) = self.dir.existing(&name) else {
                continue;
            };
            self.dir.verify_child(&name, &sess)?;
            recovered += recover_dir_leftovers(&sess)?;
            for sub in [".operations", STAGED] {
                if let Some(child) = optional_directory(&sess, sub)? {
                    sess.verify_child(sub.as_ref(), &child)?;
                    recovered += recover_dir_leftovers(&child)?;
                }
            }
        }
        Ok(recovered)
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
            _lock: lock,
        })
    }
}

pub(crate) struct Folder {
    root: Arc<Root>,
    name: String,
    pub(super) dir: Directory,
    staged: Option<Directory>,
    _lock: Option<FileLock<Arc<File>>>,
}

impl Folder {
    fn verify(&self) -> io::Result<()> {
        self.root.verify()?;
        self.root.dir.verify_child(self.name.as_ref(), &self.dir)
    }

    pub(super) fn expire(&self, before: SystemTime) -> io::Result<()> {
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
        self.verify()?;
        let staged = self.staged.take();
        clear_staged_dir(&self.dir, &self.root.dir, staged, || self.verify())
    }

    pub(super) fn discard(mut self) -> io::Result<()> {
        self.verify()?;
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
                _lock: lock,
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
                    #[cfg(windows)]
                    claimed.remove_staged_lock()?;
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

#[cfg(windows)]
fn recover_dir_leftovers(dir: &Directory) -> io::Result<usize> {
    // Startup recovery reconciles only entries backed by a verified recovery
    // record or step-1 move lock, leaving unrecorded `.fleet-stage-*`,
    // `.fleet-move-*`, and `.operations` leftovers on disk.
    let mut recovered = crate::win_fs::reconcile_move_recover_records_in(&dir.fd)?;
    recovered += crate::win_fs::recover_ow_locked_entries_in(&dir.fd)?;
    Ok(recovered)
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
}
