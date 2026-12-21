use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use fleet_core::SessionId;
use fleet_core::file_lock::FileLock;

use super::{
    STAGED,
    directory::{Directory, EntryToken},
};

pub(super) const STOP_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_LOCK_INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const STOP_LOCK_MAX_BACKOFF: Duration = Duration::from_millis(10);
pub(super) const RETRY_TOTAL_TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const RETRY_MAX_BACKOFF: Duration = Duration::from_secs(1);

pub(super) enum StopOutcome {
    Done(Folder),
    TimedOut(Folder),
}

enum StopAttempt {
    Done,
    Contended,
    Expired,
}

pub(super) enum DiscardOutcome {
    Done,
    Busy(Folder),
    Expired(Folder),
}

pub(super) struct StagedSnapshot {
    entries: Vec<(OsString, EntryToken)>,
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

    fn verify_staged_state(&mut self, allow_missing_staged: bool) -> io::Result<()> {
        self.verify()?;
        if let Some(staged) = &self.staged {
            match self.dir.verify_child(STAGED.as_ref(), staged) {
                Ok(()) => Ok(()),
                Err(err) if allow_missing_staged && err.kind() == io::ErrorKind::NotFound => {
                    self.staged = None;
                    Ok(())
                }
                Err(err) => Err(err),
            }
        } else {
            if optional_staged_directory(&self.dir)?.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "attachment directory changed",
                ));
            }
            Ok(())
        }
    }

    fn acquire_exclusive(&mut self) -> io::Result<()> {
        if self.lock.is_none() {
            self.lock = Some(self.dir.try_lock_staged_exclusive()?);
        }
        self.verify_staged_state(false)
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

    fn try_stop_before(
        &mut self,
        is_expired: &mut dyn FnMut() -> bool,
        #[cfg(test)] after_lock: &dyn Fn(),
    ) -> io::Result<StopAttempt> {
        if is_expired() {
            return Ok(StopAttempt::Expired);
        }
        if self.staged.is_none() {
            if self.lock.is_none() {
                match self.dir.try_lock_staged_exclusive_if_present() {
                    Ok(Some(lock)) => self.lock = Some(lock),
                    Ok(None) => return Ok(StopAttempt::Done),
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        return Ok(StopAttempt::Contended);
                    }
                    Err(err) => return Err(err),
                }
            }
            #[cfg(test)]
            after_lock();
            if is_expired() {
                self.lock = None;
                return Ok(StopAttempt::Expired);
            }
            self.verify()?;
            let Some(staged) = optional_staged_directory(&self.dir)? else {
                return Ok(StopAttempt::Done);
            };
            #[cfg(unix)]
            staged.require_private()?;
            clear_staged_dir(&self.dir, &self.root.dir, Some(staged), || self.verify())?;
            return Ok(StopAttempt::Done);
        }
        if self.lock.is_none() {
            match self.dir.try_lock_staged_exclusive() {
                Ok(lock) => self.lock = Some(lock),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(StopAttempt::Contended);
                }
                Err(err) => return Err(err),
            }
        }
        #[cfg(test)]
        after_lock();
        if is_expired() {
            self.lock = None;
            return Ok(StopAttempt::Expired);
        }
        self.verify()?;
        let Some(staged) = self.staged.take() else {
            return Ok(StopAttempt::Done);
        };
        match self.dir.verify_child(STAGED.as_ref(), &staged) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(StopAttempt::Done),
            Err(err) => {
                self.staged = Some(staged);
                return Err(err);
            }
        }
        clear_staged_dir(&self.dir, &self.root.dir, Some(staged), || self.verify())?;
        Ok(StopAttempt::Done)
    }

    pub(super) async fn stop_within(self, timeout: Duration) -> io::Result<StopOutcome> {
        self.stop_loop(
            timeout,
            #[cfg(test)]
            || {},
            #[cfg(test)]
            Arc::new(|| {}),
            #[cfg(test)]
            None,
        )
        .await
    }

    async fn stop_loop(
        mut self,
        timeout: Duration,
        #[cfg(test)] mut on_contended: impl FnMut(),
        #[cfg(test)] after_lock: Arc<dyn Fn() + Send + Sync>,
        #[cfg(test)] forced_expired: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> io::Result<StopOutcome> {
        let deadline = tokio::time::Instant::now() + timeout;
        let std_deadline = Instant::now() + timeout;
        let mut delay = STOP_LOCK_INITIAL_BACKOFF;
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Ok(StopOutcome::TimedOut(self));
            }
            #[cfg(test)]
            let hook = Arc::clone(&after_lock);
            #[cfg(test)]
            let expired_flag = forced_expired.clone();
            let (next, result) = tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                let mut is_expired = || {
                    Instant::now() >= std_deadline
                        || expired_flag
                            .as_ref()
                            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
                };
                #[cfg(not(test))]
                let mut is_expired = || Instant::now() >= std_deadline;
                let result = self.try_stop_before(
                    &mut is_expired,
                    #[cfg(test)]
                    hook.as_ref(),
                );
                (self, result)
            })
            .await
            .map_err(|err| io::Error::other(format!("attachment cleanup task: {err}")))?;
            self = next;
            match result? {
                StopAttempt::Done => return Ok(StopOutcome::Done(self)),
                StopAttempt::Expired => return Ok(StopOutcome::TimedOut(self)),
                StopAttempt::Contended => {}
            }
            #[cfg(test)]
            on_contended();
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(StopOutcome::TimedOut(self));
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(STOP_LOCK_MAX_BACKOFF);
        }
    }

    pub(super) fn snapshot_staged(&mut self) -> io::Result<Option<StagedSnapshot>> {
        self.verify()?;
        if self.staged.is_none() {
            let Some(staged) = optional_staged_directory(&self.dir)? else {
                return Ok(None);
            };
            #[cfg(unix)]
            staged.require_private()?;
            self.staged = Some(staged);
        }
        let Some(staged) = self.staged.as_ref() else {
            return Ok(None);
        };
        match self.dir.verify_child(STAGED.as_ref(), staged) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.staged = None;
                return Ok(None);
            }
            Err(err) => return Err(err),
        }
        let mut entries = Vec::new();
        for (name, ino) in staged.entries()? {
            if !name.to_str().is_some_and(stored_name) {
                continue;
            }
            let Ok(file) = staged.entry(&name) else {
                continue;
            };
            if super::directory::file_ino(&file) != Some(ino) {
                continue;
            }
            #[cfg(unix)]
            let token = EntryToken::from_owned(file);
            #[cfg(not(unix))]
            let token = {
                let token = EntryToken::from_file(&file)?;
                drop(file);
                token
            };
            entries.push((name, token));
        }
        Ok(Some(StagedSnapshot { entries }))
    }

    fn try_clean_snapshot_before(
        &mut self,
        snapshot: &StagedSnapshot,
        deadline: Instant,
    ) -> io::Result<StopAttempt> {
        if Instant::now() >= deadline {
            return Ok(StopAttempt::Expired);
        }
        if self.lock.is_none() {
            match self.dir.try_lock_staged_exclusive() {
                Ok(lock) => self.lock = Some(lock),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(StopAttempt::Contended);
                }
                Err(err) => return Err(err),
            }
        }
        if Instant::now() >= deadline {
            self.lock = None;
            return Ok(StopAttempt::Expired);
        }
        self.verify()?;
        let Some(staged) = self.staged.as_ref() else {
            return Ok(StopAttempt::Done);
        };
        match self.dir.verify_child(STAGED.as_ref(), staged) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.staged = None;
                return Ok(StopAttempt::Done);
            }
            Err(err) => return Err(err),
        }
        for (name, expected) in &snapshot.entries {
            let file = match staged.entry(name) {
                Ok(file) => file,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            let same = expected.matches(&file)?;
            drop(file);
            if !same {
                continue;
            }
            self.verify()?;
            self.dir.verify_child(STAGED.as_ref(), staged)?;
            let claim_res = staged.claim_in(name, expected, self.root.dir.clone(), |claim| {
                self.verify()?;
                self.dir.verify_child(STAGED.as_ref(), staged)?;
                let opened = claim.open_file()?;
                let ok = expected.matches(&opened)?;
                drop(opened);
                if !ok {
                    return Err(io::Error::other("attachment changed"));
                }
                claim.dispose(expected)
            });
            match claim_res {
                Ok(()) => {}
                Err(err)
                    if err.kind() == io::ErrorKind::NotFound
                        || err.to_string() == "attachment changed" => {}
                Err(err) => return Err(err),
            }
        }
        if staged.count()? == 0 {
            #[cfg(unix)]
            let staged_expected = EntryToken::from_arc(&staged.fd);
            #[cfg(not(unix))]
            let staged_expected = EntryToken::from_file(&staged.fd)?;
            let _ = self.staged.take();
            let res = self.dir.claim_in(
                STAGED.as_ref(),
                &staged_expected,
                self.root.dir.clone(),
                |claim| {
                    self.verify()?;
                    claim.dispose(&staged_expected)
                },
            );
            match res {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => keep_nonempty(err)?,
            }
        }
        Ok(StopAttempt::Done)
    }

    pub(super) async fn retry_staged_snapshot(
        mut self,
        session: SessionId,
        snapshot: StagedSnapshot,
        retry_timeout: Duration,
    ) {
        let snapshot = Arc::new(snapshot);
        let deadline = tokio::time::Instant::now() + retry_timeout;
        let std_deadline = Instant::now() + retry_timeout;
        let mut delay = RETRY_INITIAL_BACKOFF;
        loop {
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(%session, "staged attachment cleanup retry budget exhausted");
                return;
            }
            let snap = Arc::clone(&snapshot);
            let Ok((next, attempt)) = tokio::task::spawn_blocking(move || {
                let res = self.try_clean_snapshot_before(&snap, std_deadline);
                (self, res)
            })
            .await
            else {
                return;
            };
            self = next;
            match attempt {
                Ok(StopAttempt::Done) => return,
                Ok(StopAttempt::Expired) => {
                    tracing::warn!(%session, "staged attachment cleanup retry budget exhausted");
                    return;
                }
                Ok(StopAttempt::Contended) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => return,
                Err(err) => {
                    tracing::warn!(
                        %session,
                        kind = ?err.kind(),
                        %err,
                        "staged attachment background cleanup stopped"
                    );
                    return;
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                tracing::warn!(%session, "staged attachment cleanup retry budget exhausted");
                return;
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(RETRY_MAX_BACKOFF);
        }
    }

    pub(super) fn try_discard_before(
        mut self,
        deadline: Option<Instant>,
    ) -> io::Result<DiscardOutcome> {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Ok(DiscardOutcome::Expired(self));
        }
        if self.lock.is_none() {
            match self.dir.try_lock_staged_exclusive() {
                Ok(lock) => self.lock = Some(lock),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(DiscardOutcome::Busy(self));
                }
                Err(err) => return Err(err),
            }
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            self.lock = None;
            return Ok(DiscardOutcome::Expired(self));
        }
        self.verify_staged_state(true)?;
        self.discard_locked()?;
        Ok(DiscardOutcome::Done)
    }

    pub(super) async fn retry_orphan_discards(
        mut pending: Vec<(SessionId, Self)>,
        retry_timeout: Duration,
    ) {
        let deadline = tokio::time::Instant::now() + retry_timeout;
        let std_deadline = Instant::now() + retry_timeout;
        let mut delay = RETRY_INITIAL_BACKOFF;
        while !pending.is_empty() {
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(
                    remaining = pending.len(),
                    "orphan attachment cleanup retry budget exhausted"
                );
                return;
            }
            let batch = std::mem::take(&mut pending);
            let Ok((still_busy, expired)) = tokio::task::spawn_blocking(move || {
                let mut still_busy = Vec::new();
                let mut expired = 0usize;
                for (id, folder) in batch {
                    match folder.try_discard_before(Some(std_deadline)) {
                        Ok(DiscardOutcome::Done) => {}
                        Ok(DiscardOutcome::Busy(folder)) => still_busy.push((id, folder)),
                        Ok(DiscardOutcome::Expired(_)) => expired += 1,
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                        Err(err) => {
                            tracing::warn!(
                                %id,
                                kind = ?err.kind(),
                                %err,
                                "orphan attachment background cleanup stopped"
                            );
                        }
                    }
                }
                (still_busy, expired)
            })
            .await
            else {
                return;
            };
            if expired > 0 {
                tracing::warn!(
                    remaining = expired,
                    "orphan attachment cleanup retry budget exhausted"
                );
            }
            if still_busy.is_empty() {
                return;
            }
            pending = still_busy;
            let now = tokio::time::Instant::now();
            if now >= deadline {
                tracing::warn!(
                    remaining = pending.len(),
                    "orphan attachment cleanup retry budget exhausted"
                );
                return;
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(RETRY_MAX_BACKOFF);
        }
    }

    #[cfg(test)]
    pub(super) async fn stop(self) -> io::Result<Self> {
        match self.stop_within(STOP_LOCK_TIMEOUT).await? {
            StopOutcome::Done(folder) => Ok(folder),
            StopOutcome::TimedOut(_) => Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "timed out waiting for staged attachment lock",
            )),
        }
    }

    #[cfg(test)]
    pub(super) fn discard(self) -> io::Result<()> {
        match self.try_discard_before(None)? {
            DiscardOutcome::Done => Ok(()),
            DiscardOutcome::Busy(_) | DiscardOutcome::Expired(_) => {
                Err(io::ErrorKind::WouldBlock.into())
            }
        }
    }

    fn discard_locked(mut self) -> io::Result<()> {
        #[cfg(unix)]
        let expected = EntryToken::from_arc(&self.dir.fd);
        #[cfg(not(unix))]
        let expected = EntryToken::from_file(&self.dir.fd)?;
        #[cfg(unix)]
        let staged_expected = self
            .staged
            .take()
            .map(|staged| EntryToken::from_arc(&staged.fd));
        #[cfg(not(unix))]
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
    let expected = EntryToken::from_arc(&staged.fd);
    #[cfg(not(unix))]
    let expected = EntryToken::from_file(&staged.fd)?;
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
                    .stop_loop(
                        STOP_LOCK_TIMEOUT,
                        move || {
                            if !flag.swap(true, Ordering::SeqCst) {
                                notify.notify_one();
                            }
                        },
                        Arc::new(|| {}),
                        None,
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), contended.notified())
                .await
                .expect("timed out waiting for lock contention");
            assert!(seen.load(Ordering::SeqCst));
            tokio::task::spawn_blocking(move || {
                let mut f2 = staged.create("second.txt").unwrap();
                std::io::Write::write_all(&mut f2, b"second").unwrap();
                drop((f2, staged, sess));
            })
            .await
            .unwrap();
            drop(shared);
            assert!(matches!(
                worker.await.unwrap().unwrap(),
                StopOutcome::Done(_)
            ));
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
                    .stop_loop(
                        STOP_LOCK_TIMEOUT,
                        move || {
                            if !swap_flag.swap(true, Ordering::SeqCst) {
                                swap_notify.notify_one();
                            }
                        },
                        Arc::new(|| {}),
                        None,
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), swap_contended.notified())
                .await
                .expect("timed out waiting for lock contention");
            assert!(swap_seen.load(Ordering::SeqCst));
            let keep_path = tokio::task::spawn_blocking(move || {
                std::fs::rename(&orig_path, &aside_path).unwrap();
                let replacement = sess_swap.child(STAGED).unwrap();
                let mut keep = replacement.create("keep.txt").unwrap();
                std::io::Write::write_all(&mut keep, b"swapped").unwrap();
                let keep_path = replacement.path.join("keep.txt");
                drop((keep, replacement, sess_swap));
                keep_path
            })
            .await
            .unwrap();
            drop(shared_swap);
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
                    .stop_loop(
                        STOP_LOCK_TIMEOUT,
                        move || {
                            if !late_flag.swap(true, Ordering::SeqCst) {
                                late_notify.notify_one();
                            }
                        },
                        Arc::new(|| {}),
                        None,
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), late_contended.notified())
                .await
                .expect("timed out waiting for lock contention");
            assert!(late_seen.load(Ordering::SeqCst));
            let (late_path, late_dir) = tokio::task::spawn_blocking(move || {
                let late_staged = sess_late.child(STAGED).unwrap();
                let late_path = late_staged.path.join("late.txt");
                let late_dir = late_staged.path.clone();
                let mut late_file = late_staged.create("late.txt").unwrap();
                std::io::Write::write_all(&mut late_file, b"late").unwrap();
                drop((late_file, late_staged, sess_late));
                (late_path, late_dir)
            })
            .await
            .unwrap();
            drop(shared_late);
            assert!(matches!(
                late_worker.await.unwrap().unwrap(),
                StopOutcome::Done(_)
            ));
            assert!(!late_path.exists());
            assert!(!late_dir.exists());

            // 4. Bounded wait: returns TimedOut when the shared lock does not release.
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
            let outcome = folder_bound
                .stop_loop(
                    Duration::from_millis(25),
                    move || {
                        count.fetch_add(1, Ordering::SeqCst);
                    },
                    Arc::new(|| {}),
                    None,
                )
                .await
                .unwrap();
            assert!(matches!(outcome, StopOutcome::TimedOut(_)));
            assert!(attempts.load(Ordering::SeqCst) >= 1);
            assert_eq!(std::fs::read(&bound_path).unwrap(), b"held");
        });
    }

    #[tokio::test]
    async fn stop_within_enforces_deadline_before_spawn_and_after_lock_acquisition() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let base = tempfile::tempdir().unwrap();

        // 1. Expired before spawn: returns TimedOut with zero lock attempts and zero deletes.
        let sid_zero = SessionId::new();
        let sess_zero = Directory::session(base.path(), sid_zero).unwrap();
        let root = Arc::new(Root::open(base.path()).unwrap());
        let staged_zero = sess_zero.child(STAGED).unwrap();
        let mut f_zero = staged_zero.create("zero.txt").unwrap();
        std::io::Write::write_all(&mut f_zero, b"zero").unwrap();
        let zero_path = staged_zero.path.join("zero.txt");
        drop((f_zero, staged_zero));
        let lock_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&lock_calls);
        let zero_outcome = root
            .folder(sid_zero)
            .unwrap()
            .stop_loop(
                Duration::ZERO,
                || {},
                Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                }),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(zero_outcome, StopOutcome::TimedOut(_)));
        assert_eq!(lock_calls.load(Ordering::SeqCst), 0);
        assert_eq!(std::fs::read(&zero_path).unwrap(), b"zero");

        // 2. Late lock acquisition at deadline: drops exclusive lock immediately and leaves files intact.
        let sid_late = SessionId::new();
        let sess_late = Directory::session(base.path(), sid_late).unwrap();
        let staged_late = sess_late.child(STAGED).unwrap();
        let mut f_late = staged_late.create("kept.txt").unwrap();
        std::io::Write::write_all(&mut f_late, b"kept").unwrap();
        let late_path = staged_late.path.join("kept.txt");
        drop((f_late, staged_late));
        let expired = Arc::new(AtomicBool::new(false));
        let flip = Arc::clone(&expired);
        let late_outcome = root
            .folder(sid_late)
            .unwrap()
            .stop_loop(
                STOP_LOCK_TIMEOUT,
                || {},
                Arc::new(move || {
                    flip.store(true, Ordering::SeqCst);
                }),
                Some(Arc::clone(&expired)),
            )
            .await
            .unwrap();
        assert!(matches!(late_outcome, StopOutcome::TimedOut(_)));
        assert!(expired.load(Ordering::SeqCst));
        assert_eq!(std::fs::read(&late_path).unwrap(), b"kept");
        let shared = sess_late.try_lock_staged_shared().unwrap();
        drop(shared);
    }
}
