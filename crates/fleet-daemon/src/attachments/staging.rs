//! Per-session staging epoch coordination and bounded cleanup retries.
//!
//! Lock order: SQLite write txn / `creates` (`try_lock` in sweeps) ->
//! `cleanup_slots` (detached workers only, released before waiting) -> `L_fs`
//! (non-blocking `try_lock` / `try_lock_shared`) -> `StagingCoordinator::inner`
//! (leaf mutex, no I/O, no `.await`, no spawns).

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use std::{fmt, io};

use fleet_core::SessionId;
use fleet_core::file_lock::FileLock;
use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::Attachments;
use super::cleanup::FolderDiscardOutcome;
use super::directory::{self, StagedEntryId};

pub(super) const MAX_CONCURRENT_CLEANUP_WORKERS: usize = 8;
pub(super) const MAX_DETACHED_RETRIES: usize = 256;
pub(super) const MAX_QUEUED_DETACHED_RETRIES: usize = 8192;
pub(super) const STOP_INLINE_BUDGET: Duration = Duration::from_millis(250);
pub(super) const STOP_DETACHED_BUDGET: Duration = Duration::from_secs(30);
const INLINE_BACKOFF_MS: &[u64] = &[5, 10, 25];
const DETACHED_BACKOFF_MS: &[u64] = &[25, 50, 100, 250, 500, 1000, 2000];
const RESTORE_LOCK_BUDGET: Duration = Duration::from_millis(250);
const RESTORE_BACKOFF_MS: &[u64] = &[1, 2, 4, 8, 16];
#[cfg(test)]
pub(super) type StopAttemptHook =
    Arc<dyn Fn(SessionId, u64) -> Option<io::Result<()>> + Send + Sync>;
#[cfg(test)]
#[derive(Clone)]
pub(super) struct TestConfig {
    pub(super) inline_budget: Duration,
    pub(super) detached_budget: Duration,
    pub(super) max_detached_retries: usize,
    pub(super) max_queued_retries: usize,
    pub(super) cleanup_slots: Arc<Semaphore>,
    pub(super) stop_hook: Option<StopAttemptHook>,
    pub(super) detached_spawns: Arc<AtomicUsize>,
}
pub(super) struct StagingCoordinator {
    inner: Mutex<StagingState>,
    #[cfg(not(test))]
    cleanup_slots: Arc<Semaphore>,
    shutdown: CancellationToken,
    active_cleanup_tasks: Arc<AtomicUsize>,
    #[cfg(test)]
    pub(super) config: parking_lot::RwLock<TestConfig>,
}
impl fmt::Debug for StagingCoordinator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagingCoordinator").finish_non_exhaustive()
    }
}
#[derive(Default)]
struct StagingState {
    clock: u64,
    sessions: HashMap<SessionId, SessionStaging>,
    detached_count: usize,
    detached_queue: VecDeque<SessionId>,
    runtime: Option<tokio::runtime::Handle>,
}
impl StagingState {
    fn capture_runtime(&mut self) {
        if self.runtime.is_none() {
            self.runtime = tokio::runtime::Handle::try_current().ok();
        }
    }
}
#[derive(Default)]
struct SessionStaging {
    stop_cutoff: Option<u64>,
    completed_cutoff: u64,
    in_flight_uploads: usize,
    live_restores: usize,
    in_flight_restores: usize,
    pending_stops: usize,
    active_scans: usize,
    deferred_orphan_cutoff: Option<u64>,
    entries: HashMap<StagedEntryId, u64>,
    pending_orphan: Option<OrphanTarget>,
    lock_released: Arc<Notify>,
    cleanup_done: Arc<Notify>,
    retry: RetryOwner,
}
#[derive(Clone)]
pub(super) struct OrphanTarget {
    pub(super) expected_dir_id: StagedEntryId,
    pub(super) keep: Arc<dyn Fn(SessionId) -> bool + Send + Sync>,
}
#[derive(Default)]
enum RetryOwner {
    #[default]
    Idle,
    Inline(u64),
    Queued {
        target_cutoff: Option<u64>,
        task: CleanupTaskGuard,
    },
    Detached {
        target_cutoff: Option<u64>,
        wake: Arc<Notify>,
    },
}
/// Guard holding a session's staged lock and notifying waiters on release.
#[derive(Debug)]
pub(crate) struct StagedLockGuard {
    lock: Option<FileLock<Arc<File>>>,
    notifier: Option<(Arc<StagingCoordinator>, SessionId)>,
    shared: bool,
}
impl StagedLockGuard {
    pub(super) fn adopt(
        lock: FileLock<Arc<File>>,
        n: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> Self {
        Self {
            lock: Some(lock),
            notifier: n.map(|(s, id)| (Arc::clone(s), id)),
            shared: false,
        }
    }
    pub(super) fn adopt_shared(
        lock: FileLock<Arc<File>>,
        n: Option<(&Arc<StagingCoordinator>, SessionId)>,
    ) -> Self {
        Self {
            lock: Some(lock),
            notifier: n.map(|(s, id)| (Arc::clone(s), id)),
            shared: true,
        }
    }
    pub(super) fn is_shared_held(&self) -> bool {
        self.lock.is_some() && self.shared
    }
}
impl Drop for StagedLockGuard {
    fn drop(&mut self) {
        drop(self.lock.take());
        if let Some((staging, session)) = self.notifier.take() {
            staging.notify_lock_released(session);
        }
    }
}
/// Admission ticket assigned synchronously at upload entry.
#[derive(Debug)]
pub(crate) struct UploadTicket {
    staging: Arc<StagingCoordinator>,
    pub(super) session: SessionId,
    #[cfg(any(unix, test))]
    pub(super) epoch: u64,
}
impl Drop for UploadTicket {
    fn drop(&mut self) {
        self.staging.with_prune(self.session, |s| {
            s.in_flight_uploads = s.in_flight_uploads.saturating_sub(1);
        });
    }
}
/// Monotonic stop cutoff token captured when a session commits `Stopped`.
#[derive(Debug)]
pub(super) struct StopCutoff {
    staging: Arc<StagingCoordinator>,
    session: SessionId,
    epoch: u64,
}
impl Drop for StopCutoff {
    fn drop(&mut self) {
        self.staging.with_prune(self.session, |s| {
            s.pending_stops = s.pending_stops.saturating_sub(1);
        });
    }
}
/// Lease held by `Step::Restore` until the turn either commits or rolls back.
#[derive(Debug)]
pub(super) struct RestoreLease {
    staging: Arc<StagingCoordinator>,
    session: SessionId,
    entry_id: StagedEntryId,
    moved_back: bool,
}
impl Drop for RestoreLease {
    fn drop(&mut self) {
        let (eid, back) = (self.entry_id, self.moved_back);
        self.staging.with_prune(self.session, |s| {
            s.live_restores = s.live_restores.saturating_sub(1);
            if !back {
                s.entries.remove(&eid);
            }
        });
    }
}
struct CleanupTaskGuard(Arc<AtomicUsize>);
impl CleanupTaskGuard {
    fn acquire(active: &Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(active))
    }
}
impl Drop for CleanupTaskGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
/// Pins per-session staging state across a stop write and captures the
/// cutoff epoch on the store writer thread before `COMMIT`.
#[derive(Debug)]
pub(crate) struct StopCommitGuard {
    store: Attachments,
    session: SessionId,
    epoch: Arc<AtomicU64>,
    armed: bool,
}
impl StopCommitGuard {
    pub(crate) fn new(store: Attachments, session: SessionId) -> Self {
        {
            let mut st = store.staging.inner.lock();
            st.capture_runtime();
            st.sessions.entry(session).or_default().pending_stops += 1;
        }
        Self {
            store,
            session,
            epoch: Arc::new(AtomicU64::new(0)),
            armed: true,
        }
    }
    /// Returns a `Store::write_if` hook that runs on the store writer thread
    /// inside the write transaction before `COMMIT`.
    ///
    /// Leaf mutex only: this hook only increments the logical clock under
    /// `StagingCoordinator::inner` with no I/O, no `.await`, and no other lock
    /// (keeping `SQLite write txn -> StagingCoordinator::inner`).
    pub(crate) fn capture_hook(&self) -> Arc<dyn Fn() + Send + Sync> {
        let staging = Arc::clone(&self.store.staging);
        let epoch = Arc::clone(&self.epoch);
        Arc::new(move || {
            let mut st = staging.inner.lock();
            st.clock += 1;
            epoch.store(st.clock, Ordering::Release);
        })
    }
    pub(crate) fn into_ticket(mut self) -> DaemonCleanupTicket {
        self.armed = false;
        let staging = Arc::clone(&self.store.staging);
        let epoch = {
            let mut st = staging.inner.lock();
            st.capture_runtime();
            let c = match self.epoch.load(Ordering::Acquire) {
                0 => {
                    st.clock += 1;
                    st.clock
                }
                captured => captured,
            };
            let e = st.sessions.entry(self.session).or_default();
            e.stop_cutoff = Some(e.stop_cutoff.map_or(c, |p| p.max(c)));
            c
        };
        let cutoff = StopCutoff {
            staging,
            session: self.session,
            epoch,
        };
        DaemonCleanupTicket::new(self.store.clone(), cutoff)
    }
}
impl Drop for StopCommitGuard {
    fn drop(&mut self) {
        if self.armed {
            self.store.staging.with_prune(self.session, |s| {
                s.pending_stops = s.pending_stops.saturating_sub(1);
            });
        }
    }
}
/// Armed stop-cleanup handoff token; dropping it without running inline
/// cleanup enqueues detached cleanup synchronously under the leaf mutex.
#[derive(Debug)]
pub(crate) struct DaemonCleanupTicket {
    store: Attachments,
    cutoff: Option<StopCutoff>,
}
impl DaemonCleanupTicket {
    pub(super) fn new(store: Attachments, cutoff: StopCutoff) -> Self {
        Self {
            store,
            cutoff: Some(cutoff),
        }
    }
}
impl Drop for DaemonCleanupTicket {
    fn drop(&mut self) {
        if let Some(cutoff) = self.cutoff.take() {
            self.store
                .staging
                .enqueue_detached_stop(&self.store, cutoff.session, cutoff.epoch);
            drop(cutoff);
        }
    }
}
struct ScanGuard {
    staging: Arc<StagingCoordinator>,
    session: SessionId,
    cancel: Option<Arc<AtomicBool>>,
    task: Option<CleanupTaskGuard>,
}
impl Drop for ScanGuard {
    fn drop(&mut self) {
        let mut st = self.staging.inner.lock();
        if let Some(s) = st.sessions.get_mut(&self.session) {
            s.active_scans = s.active_scans.saturating_sub(1);
            if s.active_scans == 0 {
                let done = s
                    .completed_cutoff
                    .max(s.deferred_orphan_cutoff.take().unwrap_or(0));
                s.entries.retain(|_, &mut ep| ep > done);
            }
        }
        prune_if_idle(&mut st, self.session);
    }
}
struct CleanupGuard {
    store: Attachments,
    session: SessionId,
    detached: bool,
    armed: bool,
    inline_cancel: Option<Arc<AtomicBool>>,
    task: Option<CleanupTaskGuard>,
}
impl CleanupGuard {
    fn new(store: Attachments, session: SessionId, detached: bool, task: CleanupTaskGuard) -> Self {
        Self {
            store,
            session,
            detached,
            armed: true,
            inline_cancel: None,
            task: Some(task),
        }
    }
    fn finish_detached_locked(&mut self, st: &mut StagingState) -> Option<DetachedSpawn> {
        if !self.armed {
            return None;
        }
        self.armed = false;
        st.detached_count = st.detached_count.saturating_sub(1);
        if let Some(s) = st.sessions.get_mut(&self.session) {
            (s.pending_orphan, s.retry) = (None, RetryOwner::Idle);
            s.cleanup_done.notify_waiters();
        }
        prune_if_idle(st, self.session);
        self.store.staging.drain_next_queued_locked(st, &self.store)
    }
}
impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(cancel) = self.inline_cancel.take() {
            cancel.store(true, Ordering::Release);
        }
        let staging = Arc::clone(&self.store.staging);
        staging.lock_and_spawn(|st| {
            if self.detached {
                self.finish_detached_locked(st)
            } else if st
                .sessions
                .get(&self.session)
                .is_some_and(|s| matches!(s.retry, RetryOwner::Inline(_)))
            {
                staging.promote_to_detached_locked(st, &self.store, self.session, false)
            } else {
                None
            }
        });
    }
}
struct DetachedSpawn(
    tokio::runtime::Handle,
    Attachments,
    SessionId,
    Option<u64>,
    Arc<Notify>,
    CleanupGuard,
);
fn launch_detached(spawn: Option<DetachedSpawn>) {
    if let Some(DetachedSpawn(handle, store, id, target, wake, guard)) = spawn {
        handle.spawn(async move { run_detached_retry(store, id, target, wake, guard).await });
    }
}
enum EntryOutcome {
    AlreadySettled,
    OwnedInline(Arc<Notify>, CleanupTaskGuard),
    WaitExisting(Arc<Notify>),
}
enum OrphanAttempt {
    Done,
    Stop,
    Retry,
    Error(io::Error),
}
enum DetachedWork {
    Orphan(OrphanTarget),
    Stop(u64),
}
fn prune_if_idle(st: &mut StagingState, id: SessionId) {
    let idle = st.sessions.get(&id).is_some_and(|s| {
        let busy = s.in_flight_uploads
            + s.live_restores
            + s.in_flight_restores
            + s.pending_stops
            + s.active_scans;
        busy == 0 && matches!(s.retry, RetryOwner::Idle) && s.pending_orphan.is_none()
    });
    if idle && let Some(s) = st.sessions.remove(&id) {
        s.cleanup_done.notify_waiters();
    }
}
fn is_contention(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy
    )
}
fn finish_idle_locked(st: &mut StagingState, id: SessionId) {
    if let Some(s) = st.sessions.get_mut(&id) {
        s.retry = RetryOwner::Idle;
        s.cleanup_done.notify_waiters();
    }
    prune_if_idle(st, id);
}
fn mark_cutoff_complete(s: &mut SessionStaging, completed: u64) {
    s.completed_cutoff = s.completed_cutoff.max(completed);
    let done = s.completed_cutoff;
    if s.active_scans == 0 {
        s.entries.retain(|_, &mut ep| ep > done);
    }
    if let RetryOwner::Detached { target_cutoff, .. } | RetryOwner::Queued { target_cutoff, .. } =
        &mut s.retry
    {
        *target_cutoff = target_cutoff.filter(|&c| c > done);
    }
    s.cleanup_done.notify_waiters();
}
impl StagingCoordinator {
    pub(super) fn new() -> Self {
        let cleanup_slots = Arc::new(Semaphore::new(MAX_CONCURRENT_CLEANUP_WORKERS));
        Self {
            inner: Mutex::new(StagingState::default()),
            #[cfg(test)]
            config: parking_lot::RwLock::new(TestConfig {
                inline_budget: STOP_INLINE_BUDGET,
                detached_budget: STOP_DETACHED_BUDGET,
                max_detached_retries: MAX_DETACHED_RETRIES,
                max_queued_retries: MAX_QUEUED_DETACHED_RETRIES,
                cleanup_slots,
                stop_hook: None,
                detached_spawns: Arc::new(AtomicUsize::new(0)),
            }),
            #[cfg(not(test))]
            cleanup_slots,
            shutdown: CancellationToken::new(),
            active_cleanup_tasks: Arc::new(AtomicUsize::new(0)),
        }
    }
    pub(super) fn begin_shutdown(&self) {
        self.shutdown.cancel();
        let mut st = self.inner.lock();
        while let Some(id) = st.detached_queue.pop_front() {
            if let Some(s) = st.sessions.get_mut(&id)
                && matches!(s.retry, RetryOwner::Queued { .. })
            {
                (s.pending_orphan, s.retry) = (None, RetryOwner::Idle);
                s.cleanup_done.notify_waiters();
            }
            prune_if_idle(&mut st, id);
        }
    }
    pub(super) fn active_cleanup_count(&self) -> usize {
        self.active_cleanup_tasks.load(Ordering::Acquire)
    }
    #[cfg(test)]
    pub(super) fn session_count(&self) -> usize {
        self.inner.lock().sessions.len()
    }
    fn lock_and_spawn(&self, f: impl FnOnce(&mut StagingState) -> Option<DetachedSpawn>) {
        let spawn = f(&mut self.inner.lock());
        launch_detached(spawn);
    }
    fn with_prune(&self, id: SessionId, f: impl FnOnce(&mut SessionStaging)) {
        let mut st = self.inner.lock();
        if let Some(s) = st.sessions.get_mut(&id) {
            f(s);
        }
        prune_if_idle(&mut st, id);
    }
    fn budgets(&self) -> (Duration, Duration, usize, usize, Arc<Semaphore>) {
        #[cfg(test)]
        {
            let c = self.config.read();
            (
                c.inline_budget,
                c.detached_budget,
                c.max_detached_retries,
                c.max_queued_retries,
                Arc::clone(&c.cleanup_slots),
            )
        }
        #[cfg(not(test))]
        (
            STOP_INLINE_BUDGET,
            STOP_DETACHED_BUDGET,
            MAX_DETACHED_RETRIES,
            MAX_QUEUED_DETACHED_RETRIES,
            Arc::clone(&self.cleanup_slots),
        )
    }
    pub(super) fn notify_lock_released(&self, id: SessionId) {
        if let Some(s) = self.inner.lock().sessions.get(&id) {
            s.lock_released.notify_waiters();
        }
    }
    pub(super) fn admit_upload(self: &Arc<Self>, id: SessionId) -> UploadTicket {
        let mut st = self.inner.lock();
        st.clock += 1;
        #[cfg(any(unix, test))]
        let epoch = st.clock;
        st.sessions.entry(id).or_default().in_flight_uploads += 1;
        UploadTicket {
            staging: Arc::clone(self),
            session: id,
            #[cfg(any(unix, test))]
            epoch,
        }
    }
    pub(super) fn advance_stop_cutoff(self: &Arc<Self>, id: SessionId) -> StopCutoff {
        let mut st = self.inner.lock();
        st.capture_runtime();
        st.clock += 1;
        let epoch = st.clock;
        let e = st.sessions.entry(id).or_default();
        e.stop_cutoff = Some(e.stop_cutoff.map_or(epoch, |p| p.max(epoch)));
        e.pending_stops += 1;
        StopCutoff {
            staging: Arc::clone(self),
            session: id,
            epoch,
        }
    }
    pub(super) fn is_cut_off(&self, id: SessionId, epoch: u64) -> bool {
        self.inner
            .lock()
            .sessions
            .get(&id)
            .and_then(|s| s.stop_cutoff)
            .is_some_and(|c| epoch <= c)
    }
    #[cfg(any(unix, test))]
    fn assert_shared(lock: &StagedLockGuard) {
        debug_assert!(
            lock.is_shared_held(),
            "staging entry insert requires shared staging lock"
        );
    }
    #[cfg(any(unix, test))]
    pub(super) fn commit_or_abort_upload(
        &self,
        id: SessionId,
        eid: StagedEntryId,
        epoch: u64,
        shared_lock: &StagedLockGuard,
    ) -> bool {
        Self::assert_shared(shared_lock);
        let mut st = self.inner.lock();
        let e = st.sessions.entry(id).or_default();
        if e.stop_cutoff.is_some_and(|c| epoch <= c) {
            return false;
        }
        e.entries.insert(eid, epoch);
        true
    }
    #[cfg(any(unix, test))]
    pub(super) fn record_and_arm_stop_retry(
        &self,
        store: &Attachments,
        id: SessionId,
        eid: StagedEntryId,
        epoch: u64,
        shared_lock: &StagedLockGuard,
    ) {
        Self::assert_shared(shared_lock);
        self.lock_and_spawn(|st| {
            st.sessions
                .entry(id)
                .or_default()
                .entries
                .insert(eid, epoch);
            self.arm_or_wake_stop_locked(st, store, id)
        });
    }
    pub(super) fn is_entry_eligible(
        &self,
        id: SessionId,
        eid: StagedEntryId,
        cutoff: u64,
        cancel: Option<&AtomicBool>,
    ) -> bool {
        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            return false;
        }
        let st = self.inner.lock();
        st.sessions
            .get(&id)
            .is_some_and(|s| s.entries.get(&eid).is_none_or(|&ep| ep <= cutoff))
    }
    fn begin_scan(
        self: &Arc<Self>,
        id: SessionId,
        cancel: Option<Arc<AtomicBool>>,
        task: Option<CleanupTaskGuard>,
    ) -> ScanGuard {
        self.inner
            .lock()
            .sessions
            .entry(id)
            .or_default()
            .active_scans += 1;
        ScanGuard {
            staging: Arc::clone(self),
            session: id,
            cancel,
            task,
        }
    }
    pub(super) fn enqueue_detached_stop(
        &self,
        store: &Attachments,
        id: SessionId,
        target_epoch: u64,
    ) {
        self.lock_and_spawn(|st| {
            let e = st.sessions.entry(id).or_default();
            e.stop_cutoff = Some(e.stop_cutoff.map_or(target_epoch, |p| p.max(target_epoch)));
            if e.completed_cutoff >= target_epoch && matches!(e.retry, RetryOwner::Idle) {
                prune_if_idle(st, id);
                return None;
            }
            self.arm_or_wake_stop_locked(st, store, id)
        });
    }
    pub(super) fn remove_entry(&self, id: SessionId, eid: StagedEntryId) {
        if let Some(s) = self.inner.lock().sessions.get_mut(&id) {
            s.entries.remove(&eid);
        }
    }
    pub(super) fn begin_restore_lease(
        self: &Arc<Self>,
        id: SessionId,
        eid: StagedEntryId,
    ) -> (u64, RestoreLease) {
        let mut st = self.inner.lock();
        let e = st.sessions.entry(id).or_default();
        let ep = e.entries.get(&eid).copied().unwrap_or(0);
        e.live_restores += 1;
        (
            ep,
            RestoreLease {
                staging: Arc::clone(self),
                session: id,
                entry_id: eid,
                moved_back: false,
            },
        )
    }
    pub(super) fn lock_shared(
        self: &Arc<Self>,
        dir: &directory::Directory,
        (sid, ep): (SessionId, u64),
        budget: Duration,
    ) -> io::Result<Option<StagedLockGuard>> {
        let (dl, mut i) = (std::time::Instant::now() + budget, 0usize);
        loop {
            match dir.try_lock_staged_shared() {
                Ok(l) => {
                    let g = StagedLockGuard::adopt_shared(l, Some((self, sid)));
                    return Ok((!self.is_cut_off(sid, ep)).then_some(g));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if self.is_cut_off(sid, ep) {
                        return Ok(None);
                    }
                    let Some(r) = dl.checked_duration_since(std::time::Instant::now()) else {
                        return Err(e);
                    };
                    let ms = Duration::from_millis(RESTORE_BACKOFF_MS[i]);
                    i = (i + 1).min(RESTORE_BACKOFF_MS.len() - 1);
                    std::thread::sleep(ms.min(r));
                }
                Err(e) => return Err(e),
            }
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "internal rollback helper carries entry token, identity, and restore lease"
    )]
    pub(super) fn execute_restore(
        self: &Arc<Self>,
        store: &Attachments,
        dir: &directory::Directory,
        now: &std::ffi::OsStr,
        was: &std::ffi::OsStr,
        expected: &directory::EntryToken,
        entry_id: StagedEntryId,
        upload_epoch: u64,
        lease: &mut RestoreLease,
    ) -> io::Result<()> {
        let sid = lease.session;
        let discard = || {
            #[cfg(windows)]
            {
                dir.with_claim_dispose(now, expected, dir, directory::Claim::discard)
            }
            #[cfg(not(windows))]
            {
                dir.with_claim(now, expected, dir, directory::Claim::discard)
            }
        };
        if self.is_cut_off(sid, upload_epoch) {
            return discard();
        }
        let Some(shared) = self.lock_shared(dir, (sid, upload_epoch), RESTORE_LOCK_BUDGET)? else {
            return discard();
        };
        let cut_off = {
            let mut st = self.inner.lock();
            let e = st.sessions.entry(sid).or_default();
            if e.stop_cutoff.is_some_and(|c| upload_epoch <= c) {
                true
            } else {
                debug_assert!(shared.is_shared_held());
                e.in_flight_restores += 1;
                e.entries.insert(entry_id, upload_epoch);
                false
            }
        };
        if cut_off {
            drop(shared);
            return discard();
        }
        let res = dir.child(super::STAGED).and_then(|staged| {
            #[cfg(windows)]
            {
                dir.with_claim_restore(
                    now,
                    expected,
                    dir,
                    super::ops::OpDir::Session,
                    super::ops::OpDir::Staged,
                    |e| e.move_to(&staged, was),
                )
            }
            #[cfg(not(windows))]
            {
                dir.with_claim(now, expected, dir, |e| e.move_to(&staged, was))
            }
        });
        let spawn = {
            let mut st = self.inner.lock();
            let mut arm_stop = false;
            if let Some(s) = st.sessions.get_mut(&sid) {
                s.in_flight_restores = s.in_flight_restores.saturating_sub(1);
                if res.is_ok() {
                    lease.moved_back = true;
                    arm_stop = s.stop_cutoff.is_some_and(|c| upload_epoch <= c);
                } else {
                    s.entries.remove(&entry_id);
                }
            }
            if arm_stop {
                self.arm_or_wake_stop_locked(&mut st, store, sid)
            } else {
                prune_if_idle(&mut st, sid);
                None
            }
        };
        drop(shared);
        launch_detached(spawn);
        res
    }
    pub(super) fn enqueue_orphan(&self, store: &Attachments, id: SessionId, target: OrphanTarget) {
        self.lock_and_spawn(|st| {
            st.capture_runtime();
            let e = st.sessions.entry(id).or_default();
            e.pending_orphan = Some(target);
            match &e.retry {
                RetryOwner::Idle => self.promote_to_detached_locked(st, store, id, true),
                RetryOwner::Inline(_) | RetryOwner::Queued { .. } => None,
                RetryOwner::Detached { wake, .. } => {
                    wake.notify_one();
                    None
                }
            }
        });
    }
    #[must_use]
    fn arm_or_wake_stop_locked(
        &self,
        st: &mut StagingState,
        store: &Attachments,
        id: SessionId,
    ) -> Option<DetachedSpawn> {
        let e = st.sessions.get_mut(&id)?;
        let c = e.stop_cutoff?;
        match &mut e.retry {
            RetryOwner::Idle => self.promote_to_detached_locked(st, store, id, false),
            RetryOwner::Inline(target) => {
                *target = (*target).max(c);
                None
            }
            RetryOwner::Queued { target_cutoff, .. } => {
                *target_cutoff = Some(target_cutoff.map_or(c, |p| p.max(c)));
                None
            }
            RetryOwner::Detached {
                target_cutoff,
                wake,
            } => {
                *target_cutoff = Some(target_cutoff.map_or(c, |p| p.max(c)));
                wake.notify_one();
                None
            }
        }
    }
    #[must_use]
    fn promote_to_detached_locked(
        &self,
        st: &mut StagingState,
        store: &Attachments,
        id: SessionId,
        orphan_only: bool,
    ) -> Option<DetachedSpawn> {
        let e = st.sessions.get_mut(&id)?;
        let target = (!orphan_only)
            .then(|| e.stop_cutoff.filter(|&c| c > e.completed_cutoff))
            .flatten();
        if target.is_none() && e.pending_orphan.is_none() {
            finish_idle_locked(st, id);
            return None;
        }
        let (_, _, max_detached, max_queued, _) = self.budgets();
        let handle = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| st.runtime.clone());
        let Some(handle) = handle.filter(|_| !self.shutdown.is_cancelled() && max_detached > 0)
        else {
            e.pending_orphan = None;
            finish_idle_locked(st, id);
            return None;
        };
        if st.detached_count < max_detached {
            return self.start_detached_locked(st, store, id, target, handle, None);
        }
        if st.detached_queue.len() < max_queued {
            let task = CleanupTaskGuard::acquire(&self.active_cleanup_tasks);
            e.retry = RetryOwner::Queued {
                target_cutoff: target,
                task,
            };
            st.detached_queue.push_back(id);
            return None;
        }
        tracing::warn!(session = %id, kind = ?io::ErrorKind::WouldBlock, "detached attachment cleanup limit reached");
        e.pending_orphan = None;
        finish_idle_locked(st, id);
        None
    }
    #[must_use]
    fn start_detached_locked(
        &self,
        st: &mut StagingState,
        store: &Attachments,
        id: SessionId,
        target: Option<u64>,
        handle: tokio::runtime::Handle,
        existing_task: Option<CleanupTaskGuard>,
    ) -> Option<DetachedSpawn> {
        let e = st.sessions.get_mut(&id)?;
        let wake = Arc::new(Notify::new());
        st.detached_count += 1;
        let task =
            existing_task.unwrap_or_else(|| CleanupTaskGuard::acquire(&self.active_cleanup_tasks));
        #[cfg(test)]
        self.config
            .read()
            .detached_spawns
            .fetch_add(1, Ordering::AcqRel);
        e.retry = RetryOwner::Detached {
            target_cutoff: target,
            wake: Arc::clone(&wake),
        };
        let guard = CleanupGuard::new(store.clone(), id, true, task);
        Some(DetachedSpawn(
            handle,
            store.clone(),
            id,
            target,
            wake,
            guard,
        ))
    }
    #[must_use]
    fn drain_next_queued_locked(
        &self,
        st: &mut StagingState,
        store: &Attachments,
    ) -> Option<DetachedSpawn> {
        let max_detached = self.budgets().2;
        if self.shutdown.is_cancelled() || st.detached_count >= max_detached {
            return None;
        }
        let handle = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| st.runtime.clone())?;
        while let Some(next_id) = st.detached_queue.pop_front() {
            let Some(e) = st.sessions.get_mut(&next_id) else {
                continue;
            };
            if !matches!(e.retry, RetryOwner::Queued { .. }) {
                continue;
            }
            let old = std::mem::replace(&mut e.retry, RetryOwner::Idle);
            let RetryOwner::Queued {
                target_cutoff,
                task,
            } = old
            else {
                continue;
            };
            let target = target_cutoff.filter(|&c| c > e.completed_cutoff);
            if target.is_none() && e.pending_orphan.is_none() {
                drop(task);
                finish_idle_locked(st, next_id);
                continue;
            }
            return self.start_detached_locked(st, store, next_id, target, handle, Some(task));
        }
        None
    }
    pub(super) async fn discard_staged_batch(
        &self,
        store: &Attachments,
        tickets: Vec<DaemonCleanupTicket>,
    ) {
        if tickets.is_empty() {
            return;
        }
        let deadline = Instant::now() + self.budgets().0;
        for (idx, mut ticket) in tickets.into_iter().enumerate() {
            if idx == 0 || (!self.shutdown.is_cancelled() && Instant::now() < deadline) {
                if let Some(cutoff) = ticket.cutoff.take() {
                    let id = cutoff.session;
                    self.discard_staged_up_to(store, id, cutoff, Some(deadline))
                        .await;
                }
            } else {
                drop(ticket);
            }
        }
    }
    pub(super) async fn discard_staged_up_to(
        &self,
        store: &Attachments,
        id: SessionId,
        cutoff: StopCutoff,
        deadline: Option<Instant>,
    ) {
        let deadline = deadline.unwrap_or_else(|| Instant::now() + self.budgets().0);
        let target_epoch = cutoff.epoch;
        let outcome = {
            let mut st = self.inner.lock();
            st.capture_runtime();
            let e = st.sessions.entry(id).or_default();
            e.stop_cutoff = Some(e.stop_cutoff.map_or(target_epoch, |p| p.max(target_epoch)));
            if e.completed_cutoff >= target_epoch && matches!(e.retry, RetryOwner::Idle) {
                EntryOutcome::AlreadySettled
            } else {
                match &mut e.retry {
                    RetryOwner::Idle => {
                        let task = CleanupTaskGuard::acquire(&self.active_cleanup_tasks);
                        e.retry = RetryOwner::Inline(target_epoch);
                        EntryOutcome::OwnedInline(Arc::clone(&e.lock_released), task)
                    }
                    RetryOwner::Inline(target) => {
                        *target = (*target).max(target_epoch);
                        EntryOutcome::WaitExisting(Arc::clone(&e.cleanup_done))
                    }
                    RetryOwner::Queued { target_cutoff, .. } => {
                        *target_cutoff =
                            Some(target_cutoff.map_or(target_epoch, |p| p.max(target_epoch)));
                        EntryOutcome::WaitExisting(Arc::clone(&e.cleanup_done))
                    }
                    RetryOwner::Detached {
                        target_cutoff,
                        wake,
                    } => {
                        *target_cutoff =
                            Some(target_cutoff.map_or(target_epoch, |p| p.max(target_epoch)));
                        wake.notify_one();
                        EntryOutcome::WaitExisting(Arc::clone(&e.cleanup_done))
                    }
                }
            }
        };
        drop(cutoff);
        match outcome {
            EntryOutcome::AlreadySettled => {}
            EntryOutcome::WaitExisting(done) => {
                self.wait_for_existing(id, target_epoch, done, deadline)
                    .await;
            }
            EntryOutcome::OwnedInline(lr, task) => {
                self.run_inline_cleanup(store, id, target_epoch, lr, task, deadline)
                    .await;
            }
        }
    }
    async fn wait_for_existing(
        &self,
        id: SessionId,
        target: u64,
        done: Arc<Notify>,
        deadline: Instant,
    ) {
        loop {
            let notified = done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let settled = self.inner.lock().sessions.get(&id).is_none_or(|s| {
                s.completed_cutoff >= target || matches!(s.retry, RetryOwner::Idle)
            });
            if settled || self.shutdown.is_cancelled() || Instant::now() >= deadline {
                return;
            }
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return,
                () = &mut notified => {}
                () = tokio::time::sleep_until(deadline) => return,
            }
        }
    }
    async fn run_inline_cleanup(
        &self,
        store: &Attachments,
        id: SessionId,
        initial: u64,
        lock_released: Arc<Notify>,
        task: CleanupTaskGuard,
        deadline: Instant,
    ) {
        let mut guard = CleanupGuard::new(store.clone(), id, false, task);
        let race_deadline = !self.budgets().0.is_zero();
        let (mut target, mut idx) = (initial, 0usize);
        loop {
            if race_deadline && (self.shutdown.is_cancelled() || Instant::now() >= deadline) {
                return;
            }
            let lock_notified = lock_released.notified();
            tokio::pin!(lock_notified);
            lock_notified.as_mut().enable();
            let cancel = Arc::new(AtomicBool::new(false));
            guard.inline_cancel = Some(Arc::clone(&cancel));
            let mut scan = store
                .staging
                .begin_scan(id, Some(cancel), guard.task.take());
            let st_try = store.clone();
            let mut join = tokio::task::spawn_blocking(move || {
                (
                    run_stop_attempt(&st_try, id, target, &scan),
                    scan.task.take(),
                )
            });
            let joined = if race_deadline {
                tokio::select! {
                    biased;
                    res = &mut join => res,
                    () = self.shutdown.cancelled() => return,
                    () = tokio::time::sleep_until(deadline) => return,
                }
            } else {
                join.await
            };
            let (res, returned) = joined.unwrap_or_else(|_| {
                (
                    Err(io::Error::other("attachment cleanup task failed")),
                    None,
                )
            });
            (guard.task, guard.inline_cancel) = (returned, None);
            match res {
                Ok(()) => {
                    let spawn = {
                        let mut st = self.inner.lock();
                        let Some(s) = st.sessions.get_mut(&id) else {
                            break;
                        };
                        mark_cutoff_complete(s, target);
                        let more = s.stop_cutoff.filter(|&c| c > s.completed_cutoff);
                        if let Some(next) = more
                            && Instant::now() < deadline
                            && !self.shutdown.is_cancelled()
                        {
                            s.retry = RetryOwner::Inline(next);
                            (target, idx) = (next, 0);
                            continue;
                        }
                        if more.is_some() || s.pending_orphan.is_some() {
                            self.promote_to_detached_locked(&mut st, store, id, false)
                        } else {
                            finish_idle_locked(&mut st, id);
                            None
                        }
                    };
                    launch_detached(spawn);
                    break;
                }
                Err(err) if is_contention(&err) => {
                    if !self.shutdown.is_cancelled() && Instant::now() < deadline {
                        let wait = Duration::from_millis(INLINE_BACKOFF_MS[idx]);
                        idx = (idx + 1).min(INLINE_BACKOFF_MS.len() - 1);
                        let wake_at = (Instant::now() + wait).min(deadline);
                        tokio::select! {
                            biased;
                            () = self.shutdown.cancelled() => {}
                            () = &mut lock_notified => {}
                            () = tokio::time::sleep_until(wake_at) => {}
                        }
                    }
                    if self.shutdown.is_cancelled() || Instant::now() >= deadline {
                        self.lock_and_spawn(|st| {
                            self.promote_to_detached_locked(st, store, id, false)
                        });
                        break;
                    }
                    if let Some(s) = self.inner.lock().sessions.get_mut(&id) {
                        target = s.stop_cutoff.map_or(target, |c| target.max(c));
                        if let RetryOwner::Inline(t) = &mut s.retry {
                            *t = (*t).max(target);
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(session = %id, kind = ?err.kind(), "could not remove staged attachments");
                    self.lock_and_spawn(|st| {
                        if st
                            .sessions
                            .get(&id)
                            .is_some_and(|s| s.pending_orphan.is_some())
                        {
                            self.promote_to_detached_locked(st, store, id, true)
                        } else {
                            finish_idle_locked(st, id);
                            None
                        }
                    });
                    break;
                }
            }
        }
        guard.armed = false;
    }
}
fn run_stop_attempt(
    store: &Attachments,
    id: SessionId,
    cutoff: u64,
    scan: &ScanGuard,
) -> io::Result<()> {
    #[cfg(test)]
    {
        store
            .access_probes
            .stop_attempts
            .fetch_add(1, Ordering::SeqCst);
        super::pause_slot(&store.access_probes.scan_pause);
    }
    #[cfg(test)]
    if let Some(hook) = store.staging.config.read().stop_hook.clone()
        && let Some(injected) = hook(id, cutoff)
    {
        return injected;
    }
    let res = store.cleanup_root().and_then(|root| {
        let staging = &store.staging;
        root.stop_up_to(
            id,
            |eid| staging.is_entry_eligible(id, eid, cutoff, scan.cancel.as_deref()),
            |eid| staging.remove_entry(id, eid),
            Some((staging, id)),
        )
    });
    match res {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}
fn run_orphan_attempt(store: &Attachments, id: SessionId, orphan: &OrphanTarget) -> OrphanAttempt {
    let Some(_res) = store.creates.try_lock(id.to_string()) else {
        return OrphanAttempt::Stop;
    };
    if (orphan.keep)(id) {
        return OrphanAttempt::Stop;
    }
    let nf = |e: io::Error| {
        if e.kind() == io::ErrorKind::NotFound {
            OrphanAttempt::Done
        } else {
            OrphanAttempt::Error(e)
        }
    };
    let root = match store.cleanup_root() {
        Ok(r) => r,
        Err(e) => return nf(e),
    };
    let folder = match root.folder_for_discard(id, Some((&store.staging, id))) {
        Ok(f) => f,
        Err(e) if is_contention(&e) => return OrphanAttempt::Retry,
        Err(e) => return nf(e),
    };
    match directory::staged_entry_id(&folder.dir.fd) {
        Ok(did) if did == orphan.expected_dir_id => {}
        Ok(_) => return OrphanAttempt::Stop,
        Err(e) => return nf(e),
    }
    match folder.discard(Some((&store.staging, id))) {
        Ok(FolderDiscardOutcome::Removed | FolderDiscardOutcome::Gone) => OrphanAttempt::Done,
        Ok(FolderDiscardOutcome::RetryContended | FolderDiscardOutcome::RetryStagedChanged) => {
            OrphanAttempt::Retry
        }
        Err(e) => OrphanAttempt::Error(e),
    }
}
fn warn_timeout(id: SessionId) {
    tracing::warn!(session = %id, kind = ?io::ErrorKind::TimedOut, "attachment cleanup retry timed out");
}
async fn acquire_detached_slot(
    staging: &StagingCoordinator,
    id: SessionId,
    deadline: Instant,
    shutting_down: bool,
) -> Option<OwnedSemaphorePermit> {
    let slots = staging.budgets().4;
    if shutting_down {
        return slots.try_acquire_owned().ok();
    }
    let acquire = slots.acquire_owned();
    tokio::select! {
        biased;
        () = staging.shutdown.cancelled() => staging.budgets().4.try_acquire_owned().ok(),
        () = tokio::time::sleep_until(deadline) => { warn_timeout(id); None }
        acquired = acquire => acquired.ok(),
    }
}
async fn run_detached_retry(
    store: Attachments,
    id: SessionId,
    initial_cutoff: Option<u64>,
    wake: Arc<Notify>,
    mut guard: CleanupGuard,
) {
    let budget = store.staging.budgets().1;
    let (mut deadline, mut highest, mut reset, mut idx) =
        (Instant::now() + budget, initial_cutoff, false, 0usize);
    loop {
        let (work, lock_released) = {
            let mut st = store.staging.inner.lock();
            let Some(s) = st.sessions.get_mut(&id) else {
                let next = guard.finish_detached_locked(&mut st);
                drop(st);
                launch_detached(next);
                return;
            };
            let target = match &s.retry {
                RetryOwner::Detached { target_cutoff, .. } => {
                    target_cutoff.filter(|&c| c > s.completed_cutoff)
                }
                _ => None,
            };
            if let Some(c) = target
                && highest.is_some_and(|prev| c > prev)
            {
                highest = Some(c);
                if !reset {
                    (deadline, reset, idx) = (Instant::now() + budget, true, 0);
                }
            } else if target.is_some() && highest.is_none() {
                highest = target;
            }
            let work = match (s.pending_orphan.clone(), target) {
                (Some(orphan), _) => DetachedWork::Orphan(orphan),
                (None, Some(cutoff)) => DetachedWork::Stop(cutoff),
                (None, None) => {
                    let next = guard.finish_detached_locked(&mut st);
                    drop(st);
                    launch_detached(next);
                    return;
                }
            };
            (work, Arc::clone(&s.lock_released))
        };
        let shutting_down = store.staging.shutdown.is_cancelled();
        let Some(permit) = acquire_detached_slot(&store.staging, id, deadline, shutting_down).await
        else {
            return;
        };
        let (lock_notified, wake_notified) = (lock_released.notified(), wake.notified());
        tokio::pin!(lock_notified, wake_notified);
        lock_notified.as_mut().enable();
        wake_notified.as_mut().enable();
        let retry = match work {
            DetachedWork::Orphan(orphan) => {
                let (eid, st_try) = (orphan.expected_dir_id, store.clone());
                let out =
                    tokio::task::spawn_blocking(move || run_orphan_attempt(&st_try, id, &orphan))
                        .await
                        .unwrap_or_else(|_| OrphanAttempt::Error(io::Error::other("task failed")));
                drop(permit);
                apply_orphan_outcome(&store.staging, id, eid, &out)
            }
            DetachedWork::Stop(target) => {
                let (scan, st_try) = (store.staging.begin_scan(id, None, None), store.clone());
                let res = tokio::task::spawn_blocking(move || {
                    run_stop_attempt(&st_try, id, target, &scan)
                })
                .await
                .unwrap_or_else(|_| Err(io::Error::other("task failed")));
                drop(permit);
                apply_detached_stop(&store.staging, id, target, res)
            }
        };
        if !retry {
            continue;
        }
        if shutting_down || store.staging.shutdown.is_cancelled() {
            return;
        }
        if Instant::now() >= deadline {
            warn_timeout(id);
            return;
        }
        let wait = Duration::from_millis(DETACHED_BACKOFF_MS[idx]);
        idx = (idx + 1).min(DETACHED_BACKOFF_MS.len() - 1);
        let wake_at = (Instant::now() + wait).min(deadline);
        tokio::select! {
            biased;
            () = store.staging.shutdown.cancelled() => {}
            () = &mut lock_notified => {}
            () = &mut wake_notified => {}
            () = tokio::time::sleep_until(wake_at) => {}
        }
    }
}
fn apply_orphan_outcome(
    staging: &StagingCoordinator,
    id: SessionId,
    eid: StagedEntryId,
    out: &OrphanAttempt,
) -> bool {
    match out {
        OrphanAttempt::Retry => return true,
        OrphanAttempt::Error(e) => {
            tracing::warn!(session = %id, kind = ?e.kind(), "could not remove attachments");
        }
        OrphanAttempt::Done | OrphanAttempt::Stop => {}
    }
    let mut st = staging.inner.lock();
    let clock = st.clock;
    if let Some(s) = st.sessions.get_mut(&id) {
        if matches!(out, OrphanAttempt::Done) {
            s.pending_orphan = None;
            if s.active_scans == 0 {
                s.entries.clear();
            } else {
                s.deferred_orphan_cutoff =
                    Some(s.deferred_orphan_cutoff.map_or(clock, |p| p.max(clock)));
            }
            mark_cutoff_complete(s, s.stop_cutoff.unwrap_or(s.completed_cutoff));
        } else if matches!(out, OrphanAttempt::Error(_))
            || s.pending_orphan
                .as_ref()
                .is_some_and(|o| o.expected_dir_id == eid)
        {
            s.pending_orphan = None;
        }
    }
    false
}
fn apply_detached_stop(
    staging: &StagingCoordinator,
    id: SessionId,
    target: u64,
    res: io::Result<()>,
) -> bool {
    match res {
        Ok(()) => {
            if let Some(s) = staging.inner.lock().sessions.get_mut(&id) {
                mark_cutoff_complete(s, target);
            }
            false
        }
        Err(e) if is_contention(&e) => true,
        Err(e) => {
            tracing::warn!(session = %id, kind = ?e.kind(), "could not remove staged attachments");
            if let Some(s) = staging.inner.lock().sessions.get_mut(&id)
                && let RetryOwner::Detached { target_cutoff, .. } = &mut s.retry
            {
                *target_cutoff = None;
            }
            false
        }
    }
}
