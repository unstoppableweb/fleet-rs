use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use fleet_core::SessionId;
use fleet_core::file_lock::FileLock;

use super::{STAGED, directory::Directory};

const STOP_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_LOCK_INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const STOP_LOCK_MAX_BACKOFF: Duration = Duration::from_millis(10);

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

    fn pin_folder(self: &Arc<Self>, id: SessionId, exclusive: bool) -> io::Result<Folder> {
        let name = id.to_string();
        let dir = self.dir.existing(name.as_ref())?;
        let lock = exclusive
            .then(|| dir.try_lock_staged_exclusive())
            .transpose()?;
        let staged = optional_staged_directory(&dir)?;
        Ok(Folder {
            root: Arc::clone(self),
            name,
            dir,
            staged,
            lock,
        })
    }
}

pub(crate) struct Folder {
    root: Arc<Root>,
    name: String,
    pub(super) dir: Directory,
    staged: Option<Directory>,
    lock: Option<FileLock<Arc<File>>>,
}

impl Folder {
    fn verify(&self) -> io::Result<()> {
        self.root.verify()?;
        self.root.dir.verify_child(self.name.as_ref(), &self.dir)
    }

    fn acquire_exclusive(&mut self) -> io::Result<()> {
        if self.lock.is_none() {
            self.lock = Some(self.dir.try_lock_staged_exclusive()?);
        }
        self.verify()?;
        match &self.staged {
            Some(staged) => self.dir.verify_child(STAGED.as_ref(), staged)?,
            None => {
                if optional_staged_directory(&self.dir)?.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::ResourceBusy,
                        "attachment directory changed",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn expire(&mut self, before: SystemTime) -> io::Result<()> {
        if self.staged.is_none() {
            return Ok(());
        }
        self.acquire_exclusive()?;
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

    fn try_stop(&mut self) -> io::Result<bool> {
        if self.staged.is_none() {
            if self.lock.is_none() {
                match self.dir.try_lock_staged_exclusive_if_present() {
                    Ok(Some(lock)) => self.lock = Some(lock),
                    Ok(None) => return Ok(true),
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(err) => return Err(err),
                }
            }
            self.verify()?;
            let Some(staged) = optional_staged_directory(&self.dir)? else {
                return Ok(true);
            };
            #[cfg(unix)]
            staged.require_private()?;
            clear_staged_dir(&self.dir, &self.root.dir, Some(staged), || self.verify())?;
            return Ok(true);
        }
        if self.lock.is_none() {
            match self.dir.try_lock_staged_exclusive() {
                Ok(lock) => self.lock = Some(lock),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(err) => return Err(err),
            }
        }
        self.verify()?;
        let Some(staged) = self.staged.take() else {
            return Ok(true);
        };
        match self.dir.verify_child(STAGED.as_ref(), &staged) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(true),
            Err(err) => {
                self.staged = Some(staged);
                return Err(err);
            }
        }
        clear_staged_dir(&self.dir, &self.root.dir, Some(staged), || self.verify())?;
        Ok(true)
    }

    pub(super) async fn stop(self) -> io::Result<Self> {
        self.stop_within(
            STOP_LOCK_TIMEOUT,
            #[cfg(test)]
            || {},
        )
        .await
    }

    async fn stop_within(
        mut self,
        timeout: Duration,
        #[cfg(test)] mut on_contended: impl FnMut(),
    ) -> io::Result<Self> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut delay = STOP_LOCK_INITIAL_BACKOFF;
        loop {
            let (next, result) = tokio::task::spawn_blocking(move || {
                let result = self.try_stop();
                (self, result)
            })
            .await
            .map_err(|err| io::Error::other(format!("attachment cleanup task: {err}")))?;
            self = next;
            if result? {
                return Ok(self);
            }
            #[cfg(test)]
            on_contended();
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "timed out waiting for staged attachment lock",
                ));
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(STOP_LOCK_MAX_BACKOFF);
        }
    }

    pub(super) fn discard(mut self) -> io::Result<()> {
        self.acquire_exclusive()?;
        #[cfg(unix)]
        let expected = super::directory::EntryToken::from_arc(&self.dir.fd);
        #[cfg(not(unix))]
        let expected = super::directory::EntryToken::from_file(&self.dir.fd)?;
        #[cfg(unix)]
        let staged_expected = self
            .staged
            .take()
            .map(|staged| super::directory::EntryToken::from_arc(&staged.fd));
        #[cfg(not(unix))]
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
                lock: _lock,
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
                        #[cfg(unix)]
                        let ops_expected = super::directory::EntryToken::from_arc(&operations.fd);
                        #[cfg(not(unix))]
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
    #[cfg(unix)]
    let expected = super::directory::EntryToken::from_arc(&staged.fd);
    #[cfg(not(unix))]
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
    for (name, ino) in dir.entries()? {
        if !name.to_str().is_some_and(stored_name) {
            continue;
        }
        let Ok(file) = dir.entry(&name) else { continue };
        if super::directory::file_ino(&file) != Some(ino) || !eligible(&file)? {
            continue;
        }
        bound()?;
        #[cfg(unix)]
        let expected = super::directory::EntryToken::from_owned(file);
        #[cfg(not(unix))]
        let expected = {
            let token = super::directory::EntryToken::from_file(&file)?;
            drop(file);
            token
        };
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
        #[cfg(unix)]
        let (tok_a, tok_b) = (
            super::super::directory::EntryToken::from_arc(&dir_a.fd),
            super::super::directory::EntryToken::from_arc(&dir_b.fd),
        );
        #[cfg(not(unix))]
        let (tok_a, tok_b) = (
            super::super::directory::EntryToken::from_file(&dir_a.fd).unwrap(),
            super::super::directory::EntryToken::from_file(&dir_b.fd).unwrap(),
        );
        drop((dir_a, dir_b));
        let err = sess_b
            .claim_in(STAGED.as_ref(), &tok_b, root, |claim| {
                open_claimed_dir(claim, &tok_a).map(|_| ())
            })
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
        assert!(sess_b.path.join(STAGED).join("keep.txt").exists());
    }

    #[tokio::test]
    async fn orphan_with_regular_staged_file_is_swept() {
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
        let folder = folder.stop().await.unwrap();
        #[cfg(windows)]
        assert!(!sess_path.join(".staged.lock").exists());
        folder.discard().unwrap();
        assert!(!sess_path.exists());
    }

    #[tokio::test]
    async fn cleanup_routes_skip_while_shared_staging_lock_held() {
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

        let mut f_exp = root.folder(sid).unwrap();
        assert_eq!(
            f_exp.expire(future).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(f_exp);
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        let f_disc = root.folder(sid).unwrap();
        assert_eq!(
            f_disc.discard().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(sess_path.exists());
        assert_eq!(std::fs::read(&note_path).unwrap(), b"upload");

        drop((shared, sess));
        root.folder(sid).unwrap().stop().await.unwrap();
        assert!(!note_path.exists());
        root.folder(sid).unwrap().discard().unwrap();
        assert!(!sess_path.exists());
    }

    #[test]
    fn stop_waits_for_shared_staging_lock_and_rechecks_staged_identity() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap();

        rt.block_on(async {
            // 1. Contended staged directory: stop releases the single blocking worker
            //    on contention, retries after release, and clears all staged files.
            let base = tempfile::tempdir().unwrap();
            let sid = SessionId::new();
            let sess = Directory::session(base.path(), sid).unwrap();
            let staged = sess.child(STAGED).unwrap();
            let mut f = staged.create("first.txt").unwrap();
            std::io::Write::write_all(&mut f, b"first").unwrap();
            let first_path = staged.path.join("first.txt");
            let second_path = staged.path.join("second.txt");
            let staged_path = staged.path.clone();
            drop(f);

            let shared = sess.try_lock_staged_shared().unwrap();
            let root = Arc::new(Root::open(base.path()).unwrap());
            let folder = root.folder(sid).unwrap();
            let contended = Arc::new(Notify::new());
            let seen = Arc::new(AtomicBool::new(false));
            let notify = Arc::clone(&contended);
            let flag = Arc::clone(&seen);
            let worker = tokio::spawn(async move {
                folder
                    .stop_within(STOP_LOCK_TIMEOUT, move || {
                        if !flag.swap(true, Ordering::SeqCst) {
                            notify.notify_one();
                        }
                    })
                    .await
            });
            contended.notified().await;
            assert!(seen.load(Ordering::SeqCst));
            tokio::task::spawn_blocking(move || {
                let mut f2 = staged.create("second.txt").unwrap();
                std::io::Write::write_all(&mut f2, b"second").unwrap();
                drop((f2, staged, shared, sess));
            })
            .await
            .unwrap();
            worker.await.unwrap().unwrap();
            assert!(!first_path.exists());
            assert!(!second_path.exists());
            assert!(!staged_path.exists());

            // 2. Swapped staged directory while stop waits: identity recheck fails
            //    with the specific directory-changed error and leaves replacement intact.
            let sid_swap = SessionId::new();
            let sess_swap = Directory::session(base.path(), sid_swap).unwrap();
            let orig_staged = sess_swap.child(STAGED).unwrap();
            let orig_path = orig_staged.path.clone();
            let aside_path = sess_swap.path.join("aside-staged");
            drop(orig_staged);

            let shared_swap = sess_swap.try_lock_staged_shared().unwrap();
            let folder_swap = root.folder(sid_swap).unwrap();
            let swap_contended = Arc::new(Notify::new());
            let swap_seen = Arc::new(AtomicBool::new(false));
            let swap_notify = Arc::clone(&swap_contended);
            let swap_flag = Arc::clone(&swap_seen);
            let swap_worker = tokio::spawn(async move {
                folder_swap
                    .stop_within(STOP_LOCK_TIMEOUT, move || {
                        if !swap_flag.swap(true, Ordering::SeqCst) {
                            swap_notify.notify_one();
                        }
                    })
                    .await
            });
            swap_contended.notified().await;
            assert!(swap_seen.load(Ordering::SeqCst));
            let keep_path = tokio::task::spawn_blocking(move || {
                std::fs::rename(&orig_path, &aside_path).unwrap();
                let replacement = sess_swap.child(STAGED).unwrap();
                let mut keep = replacement.create("keep.txt").unwrap();
                std::io::Write::write_all(&mut keep, b"swapped").unwrap();
                let keep_path = replacement.path.join("keep.txt");
                drop((keep, replacement, shared_swap, sess_swap));
                keep_path
            })
            .await
            .unwrap();
            let swap_err = swap_worker.await.unwrap().map(|_| ()).unwrap_err();
            assert_eq!(swap_err.kind(), io::ErrorKind::Other);
            assert_eq!(swap_err.to_string(), "attachment directory changed");
            assert_eq!(std::fs::read(&keep_path).unwrap(), b"swapped");

            // 3. Staged directory created while stop waits on a held shared lock is cleared.
            let sid_late = SessionId::new();
            let sess_late = Directory::session(base.path(), sid_late).unwrap();
            let shared_late = sess_late.try_lock_staged_shared().unwrap();
            let folder_late = root.folder(sid_late).unwrap();
            assert!(folder_late.staged.is_none());
            let late_contended = Arc::new(Notify::new());
            let late_seen = Arc::new(AtomicBool::new(false));
            let late_notify = Arc::clone(&late_contended);
            let late_flag = Arc::clone(&late_seen);
            let late_worker = tokio::spawn(async move {
                folder_late
                    .stop_within(STOP_LOCK_TIMEOUT, move || {
                        if !late_flag.swap(true, Ordering::SeqCst) {
                            late_notify.notify_one();
                        }
                    })
                    .await
            });
            late_contended.notified().await;
            assert!(late_seen.load(Ordering::SeqCst));
            let (late_path, late_dir) = tokio::task::spawn_blocking(move || {
                let late_staged = sess_late.child(STAGED).unwrap();
                let late_path = late_staged.path.join("late.txt");
                let late_dir = late_staged.path.clone();
                let mut late_file = late_staged.create("late.txt").unwrap();
                std::io::Write::write_all(&mut late_file, b"late").unwrap();
                drop((late_file, late_staged, shared_late, sess_late));
                (late_path, late_dir)
            })
            .await
            .unwrap();
            late_worker.await.unwrap().unwrap();
            assert!(!late_path.exists());
            assert!(!late_dir.exists());

            // 4. Bounded wait: returns WouldBlock when the shared lock does not release.
            let sid_bound = SessionId::new();
            let sess_bound = Directory::session(base.path(), sid_bound).unwrap();
            let bound_staged = sess_bound.child(STAGED).unwrap();
            let mut bound_file = bound_staged.create("still.txt").unwrap();
            std::io::Write::write_all(&mut bound_file, b"held").unwrap();
            let bound_path = bound_staged.path.join("still.txt");
            drop((bound_file, bound_staged));
            let _shared_bound = sess_bound.try_lock_staged_shared().unwrap();
            let folder_bound = root.folder(sid_bound).unwrap();
            let attempts = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&attempts);
            let bound_err = folder_bound
                .stop_within(Duration::from_millis(25), move || {
                    count.fetch_add(1, Ordering::SeqCst);
                })
                .await
                .map(|_| ())
                .unwrap_err();
            assert_eq!(bound_err.kind(), io::ErrorKind::WouldBlock);
            assert_eq!(
                bound_err.to_string(),
                "timed out waiting for staged attachment lock"
            );
            assert!(attempts.load(Ordering::SeqCst) >= 1);
            assert_eq!(std::fs::read(&bound_path).unwrap(), b"held");
        });
    }
}
