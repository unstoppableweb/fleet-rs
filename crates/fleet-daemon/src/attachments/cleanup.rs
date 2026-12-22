use std::fmt;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use fleet_core::SessionId;

use super::STAGED;
use super::directory::{self, Directory, EntryId, EntryToken, StagedEntryId};
use super::staging::{StagedLockGuard, StagingCoordinator};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FolderDiscardOutcome {
    Removed,
    Gone,
    RetryContended,
    RetryStagedChanged,
}

#[derive(Debug)]
struct StagedChanged;

impl fmt::Display for StagedChanged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("attachment directory changed")
    }
}

impl std::error::Error for StagedChanged {}

fn staged_changed_error() -> io::Error {
    io::Error::new(io::ErrorKind::ResourceBusy, StagedChanged)
}

fn is_staged_changed(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<StagedChanged>())
        .is_some()
}

fn is_discard_contention(error: &io::Error) -> bool {
    #[cfg(windows)]
    {
        if error.raw_os_error() == Some(32)
            || error
                .get_ref()
                .and_then(std::error::Error::source)
                .and_then(|src| src.downcast_ref::<io::Error>())
                .is_some_and(|src| src.raw_os_error() == Some(32))
        {
            return true;
        }
    }
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy
    )
}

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
        self.pin_folder(id, false, None)
    }

    pub(super) fn folder_for_discard(
        self: &Arc<Self>,
        id: SessionId,
        notify: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> io::Result<Folder> {
        self.pin_folder(id, true, notify)
    }

    fn pin_folder(
        self: &Arc<Self>,
        id: SessionId,
        for_discard: bool,
        notify: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> io::Result<Folder> {
        let name = id.to_string();
        let dir = self.dir.existing(name.as_ref())?;
        let lock = for_discard
            .then(|| dir.try_lock_staged_exclusive())
            .transpose()?
            .map(|guard| StagedLockGuard::adopt(guard, notify));
        let staged = optional_staged_directory(&dir)?;
        Ok(Folder {
            root: Arc::clone(self),
            name,
            dir,
            staged,
            lock,
        })
    }

    /// Lock-before-pin stop cleanup for entries whose epoch is at or below the
    /// caller's target cutoff. Removes `staged/` only when it is empty.
    pub(super) fn stop_up_to(
        self: &Arc<Self>,
        id: SessionId,
        is_eligible: impl Fn(StagedEntryId) -> bool,
        on_removed: impl Fn(StagedEntryId),
        notify: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> io::Result<()> {
        let name = id.to_string();
        let dir = self.dir.existing(name.as_ref())?;

        #[cfg(not(windows))]
        let (_lock, staged) = {
            let lock = StagedLockGuard::adopt(dir.try_lock_staged_exclusive()?, notify);
            self.verify()?;
            self.dir.verify_child(name.as_ref(), &dir)?;
            let staged = optional_staged_directory(&dir)?;
            (lock, staged)
        };

        #[cfg(windows)]
        let (_lock, staged) = {
            let mut lock = dir
                .try_lock_staged_exclusive_if_present()?
                .map(|guard| StagedLockGuard::adopt(guard, notify));
            self.verify()?;
            self.dir.verify_child(name.as_ref(), &dir)?;
            let staged = match optional_staged_directory(&dir)? {
                None => return Ok(()),
                Some(staged) if lock.is_some() => Some(staged),
                Some(staged) => {
                    drop(staged);
                    lock = Some(StagedLockGuard::adopt(
                        dir.try_lock_staged_exclusive()?,
                        notify,
                    ));
                    self.verify()?;
                    self.dir.verify_child(name.as_ref(), &dir)?;
                    optional_staged_directory(&dir)?
                }
            };
            (lock, staged)
        };

        let Some(staged) = staged else {
            return Ok(());
        };
        stop_staged_in_place(&dir, &self.dir, staged, &is_eligible, &on_removed, || {
            self.verify()?;
            self.dir.verify_child(name.as_ref(), &dir)
        })
    }
}

pub(crate) struct Folder {
    root: Arc<Root>,
    name: String,
    pub(super) dir: Directory,
    staged: Option<Directory>,
    lock: Option<StagedLockGuard>,
}

impl Folder {
    fn verify(&self) -> io::Result<()> {
        self.root.verify()?;
        self.root.dir.verify_child(self.name.as_ref(), &self.dir)
    }

    pub(super) fn expire(
        &self,
        before: SystemTime,
        notify: Option<(&Arc<StagingCoordinator>, SessionId)>,
        on_removed: impl Fn(StagedEntryId),
    ) -> io::Result<()> {
        let lock_guard = if self.staged.is_some() && self.lock.is_none() {
            Some(StagedLockGuard::adopt(
                self.dir.try_lock_staged_exclusive()?,
                notify,
            ))
        } else {
            None
        };
        if lock_guard.is_some() {
            self.verify()?;
            if let Some(staged) = &self.staged {
                self.dir.verify_child(STAGED.as_ref(), staged)?;
            }
        }
        let result = self.staged_files(
            |file| Ok(file.metadata()?.modified()? < before),
            &on_removed,
        );
        drop(lock_guard);
        result
    }

    pub(super) fn empty_staged(&self, on_removed: impl Fn(StagedEntryId)) -> io::Result<()> {
        self.verify()?;
        self.staged_files(|_| Ok(true), &on_removed)?;
        if let Some(staged) = &self.staged
            && staged.count()? != 0
        {
            return Err(io::ErrorKind::DirectoryNotEmpty.into());
        }
        Ok(())
    }

    fn staged_files(
        &self,
        eligible: impl Fn(&File) -> io::Result<bool>,
        on_removed: &impl Fn(StagedEntryId),
    ) -> io::Result<()> {
        let Some(staged) = &self.staged else {
            return Ok(());
        };
        let bound = || {
            self.verify()?;
            self.dir.verify_child(STAGED.as_ref(), staged)
        };
        bound()?;
        clean_files_with(
            staged,
            &self.root.dir,
            directory::file_ino,
            eligible,
            on_removed,
            bound,
        )
    }

    #[cfg(test)]
    pub(super) fn stop(&mut self) -> io::Result<()> {
        let _lock_guard = if self.lock.is_none() {
            #[cfg(windows)]
            let acquired = if self.staged.is_some() {
                Some(self.dir.try_lock_staged_exclusive()?)
            } else {
                self.dir.try_lock_staged_exclusive_if_present()?
            };
            #[cfg(not(windows))]
            let acquired = Some(self.dir.try_lock_staged_exclusive()?);
            acquired.map(|guard| StagedLockGuard::adopt(guard, None))
        } else {
            None
        };
        self.verify()?;
        if let Some(staged) = &self.staged {
            self.dir.verify_child(STAGED.as_ref(), staged)?;
        }
        let Some(staged) = self.staged.take() else {
            return Ok(());
        };
        stop_staged_in_place(
            &self.dir,
            &self.root.dir,
            staged,
            &|_| true,
            &|_| {},
            || self.verify(),
        )
    }

    pub(super) fn discard(
        mut self,
        notify: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> io::Result<FolderDiscardOutcome> {
        if self.lock.is_none() {
            match self.dir.try_lock_staged_exclusive() {
                Ok(lock) => self.lock = Some(StagedLockGuard::adopt(lock, notify)),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(FolderDiscardOutcome::RetryContended);
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok(FolderDiscardOutcome::Gone);
                }
                Err(error) => return Err(error),
            }
        }
        self.root.verify()?;
        match self.root.dir.verify_child(self.name.as_ref(), &self.dir) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(FolderDiscardOutcome::Gone);
            }
            Err(error) => return Err(error),
        }
        if let Some(staged) = &self.staged {
            let expected_id = directory::staged_entry_id(&staged.fd)?;
            match optional_staged_directory(&self.dir)? {
                Some(current) if directory::staged_entry_id(&current.fd)? == expected_id => {
                    drop(current);
                    if let Err(error) = self.dir.verify_child(STAGED.as_ref(), staged) {
                        if error.kind() == io::ErrorKind::NotFound {
                            return Ok(FolderDiscardOutcome::RetryStagedChanged);
                        }
                        return Err(error);
                    }
                }
                _ => return Ok(FolderDiscardOutcome::RetryStagedChanged),
            }
        } else if optional_staged_directory(&self.dir)?.is_some() {
            return Ok(FolderDiscardOutcome::RetryStagedChanged);
        }
        let expected = EntryToken::from_file(&self.dir.fd)?;
        let staged_expected = self
            .staged
            .take()
            .map(|staged| EntryToken::from_file(&staged.fd))
            .transpose()?;
        let Self {
            root,
            name,
            dir,
            staged: _,
            lock,
        } = self;
        drop(dir);
        #[cfg(windows)]
        drop(lock);
        #[cfg(not(windows))]
        let _keep_lock = lock;
        let claimed = root
            .dir
            .claim_in(name.as_ref(), &expected, root.dir.clone(), |claim| {
                let bound = || root.verify();
                bound()?;
                let claimed = open_claimed_dir(claim, &expected)?;
                let inner = (|| -> io::Result<()> {
                    #[cfg(windows)]
                    claimed.remove_staged_lock()?;
                    if let Some(staged_expected) = &staged_expected {
                        claim_staged_expected(&claimed, &root.dir, staged_expected, false, bound)
                            .or_else(keep_nonempty)?;
                    } else if optional_staged_directory(&claimed)?.is_some() {
                        return Err(staged_changed_error());
                    }
                    if let Some(operations) = optional_directory(&claimed, ".operations")? {
                        claimed.verify_child(".operations".as_ref(), &operations)?;
                        let ops_expected = EntryToken::from_file(&operations.fd)?;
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
            });
        match claimed {
            Ok(()) => Ok(FolderDiscardOutcome::Removed),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(FolderDiscardOutcome::Gone),
            Err(error) if is_staged_changed(&error) => Ok(FolderDiscardOutcome::RetryStagedChanged),
            Err(error) if is_discard_contention(&error) => Ok(FolderDiscardOutcome::RetryContended),
            Err(error) => Err(error),
        }
    }
}

fn stop_staged_in_place(
    parent: &Directory,
    root_dir: &Directory,
    staged: Directory,
    is_eligible: &impl Fn(StagedEntryId) -> bool,
    on_removed: &impl Fn(StagedEntryId),
    parent_bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    let staged_bound = || {
        parent_bound()?;
        parent.verify_child(STAGED.as_ref(), &staged)
    };
    staged_bound()?;
    clean_files_with(
        &staged,
        root_dir,
        directory::file_ino,
        |file| Ok(is_eligible(directory::staged_entry_id(file)?)),
        on_removed,
        staged_bound,
    )?;
    if staged.count()? != 0 {
        return Ok(());
    }
    let expected = EntryToken::from_file(&staged.fd)?;
    drop(staged);
    claim_staged_expected(parent, root_dir, &expected, true, parent_bound).or_else(keep_nonempty)
}

fn claim_staged_expected(
    parent: &Directory,
    root_dir: &Directory,
    expected: &EntryToken,
    empty_only: bool,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    let Some(staged) = optional_staged_directory(parent)? else {
        return Ok(());
    };
    let same = expected.matches(&staged.fd)?;
    let empty = !empty_only || (same && staged.count()? == 0);
    drop(staged);
    if !same {
        return Err(staged_changed_error());
    }
    if !empty {
        return Ok(());
    }
    parent.claim_in(STAGED.as_ref(), expected, root_dir.clone(), |claim| {
        bound()?;
        let claimed = open_claimed_dir(claim, expected)?;
        let inner = if empty_only {
            if claimed.count()? == 0 {
                Ok(())
            } else {
                Err(io::ErrorKind::DirectoryNotEmpty.into())
            }
        } else {
            clean_files(&claimed, root_dir, |_| Ok(true), &bound)
        };
        drop(claimed);
        inner?;
        bound()?;
        claim.dispose(expected)
    })
}

fn open_claimed_dir(claim: &directory::Claim, expected: &EntryToken) -> io::Result<Directory> {
    let claimed = claim.open_dir()?;
    if !expected.matches(&claimed.fd)? {
        return Err(staged_changed_error());
    }
    Ok(claimed)
}

fn clean_files(
    dir: &Directory,
    root_dir: &Directory,
    eligible: impl Fn(&File) -> io::Result<bool>,
    bound: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    clean_files_with(dir, root_dir, directory::file_ino, eligible, |_| {}, bound)
}

fn clean_files_with(
    dir: &Directory,
    root_dir: &Directory,
    read_id: impl Fn(&File) -> io::Result<EntryId>,
    eligible: impl Fn(&File) -> io::Result<bool>,
    on_removed: impl Fn(StagedEntryId),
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
        let entry_id = directory::staged_entry_id(&file)?;
        let expected = EntryToken::from_file(&file)?;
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
        on_removed(entry_id);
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

fn optional_staged_directory(dir: &Directory) -> io::Result<Option<Directory>> {
    match optional_directory(dir, STAGED) {
        Err(error)
            if error.kind() == io::ErrorKind::NotADirectory
                && dir.entry(STAGED.as_ref()).is_ok() =>
        {
            Ok(None)
        }
        result => result,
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
        let tok_a = EntryToken::from_file(&dir_a.fd).unwrap();
        let tok_b = EntryToken::from_file(&dir_b.fd).unwrap();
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
            |_| {},
            || Ok(()),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
        assert!(staged.path.join("keep.txt").exists());
    }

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
        folder.expire(SystemTime::now(), None, |_| {}).unwrap();
        folder.stop().unwrap();
        #[cfg(windows)]
        assert!(!sess_path.join(".staged.lock").exists());
        assert_eq!(folder.discard(None).unwrap(), FolderDiscardOutcome::Removed);
        assert!(!sess_path.exists());
    }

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
            f_exp.expire(future, None, |_| {}).unwrap_err().kind(),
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
            f_disc.discard(None).unwrap(),
            FolderDiscardOutcome::RetryContended
        );
        assert!(sess_path.exists());
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        drop((shared, sess));
        root.folder(sid).unwrap().stop().unwrap();
        assert!(!note_path.exists());
        assert_eq!(
            root.folder(sid).unwrap().discard(None).unwrap(),
            FolderDiscardOutcome::Removed
        );
        assert!(!sess_path.exists());
    }
}
