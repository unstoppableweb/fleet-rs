//! A stat-only fallback for comparison ref changes missed by the watcher.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use compact_str::CompactString;
use fleet_core::ProjectId;
use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{Stream, StreamExt as _, future};
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore, oneshot};
use tokio::time::{Instant, MissedTickBehavior, timeout_at};

use super::Inner;
use super::index::PathMap;
use super::status::{TrackingScope, base_candidates};

const MAX_RETRY: Duration = Duration::from_mins(5);
const MAX_REFRESHES: usize = 4;
const MAX_METADATA_CHECKS: usize = 16;
const MAX_CHECKS_PER_DEVICE: usize = 4;
const METADATA_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
pub(super) struct BaseProbes {
    owned: HashMap<ProjectId, Arc<BaseProbe>>,
    attached: PathMap<(TrackingScope, Arc<BaseProbe>)>,
}

impl BaseProbes {
    pub(super) fn get(&self, scope: &TrackingScope) -> Option<&Arc<BaseProbe>> {
        match scope {
            TrackingScope::Owned(project) => self.owned.get(project),
            TrackingScope::Attached { common, .. } => {
                self.attached.get(common).map(|(_, probe)| probe)
            }
        }
    }

    pub(super) fn insert(&mut self, scope: TrackingScope, probe: Arc<BaseProbe>) {
        match &scope {
            TrackingScope::Owned(project) => {
                self.owned.insert(*project, probe);
            }
            TrackingScope::Attached { common, .. } => {
                let common = common.clone();
                self.attached.insert(&common, (scope, probe));
            }
        }
    }

    pub(super) fn remove(&mut self, scope: &TrackingScope) {
        match scope {
            TrackingScope::Owned(project) => {
                self.owned.remove(project);
            }
            TrackingScope::Attached { common, .. } => {
                self.attached.remove(common);
            }
        }
    }

    pub(super) fn entries(&self) -> Vec<(TrackingScope, Arc<BaseProbe>)> {
        let mut out = Vec::with_capacity(self.owned.len());
        for (project, probe) in &self.owned {
            out.push((TrackingScope::Owned(*project), Arc::clone(probe)));
        }
        for (scope, probe) in self.attached.values() {
            out.push((scope.clone(), Arc::clone(probe)));
        }
        out
    }
}

#[cfg(windows)]
type ActiveKey = super::identity::ExactNormPath;
#[cfg(not(windows))]
type ActiveKey = PathBuf;

fn active_key(repository: &Path) -> ActiveKey {
    #[cfg(windows)]
    {
        super::identity::ExactNormPath::from_path(repository)
    }
    #[cfg(not(windows))]
    {
        repository.to_owned()
    }
}

#[derive(Debug)]
pub(super) struct RefChecks {
    slots: Arc<Semaphore>,
    active: Mutex<HashMap<ActiveKey, Option<u64>>>,
    capacity: Notify,
}

impl Default for RefChecks {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_METADATA_CHECKS)),
            active: Mutex::default(),
            capacity: Notify::new(),
        }
    }
}

struct ActiveCheck {
    checks: Arc<RefChecks>,
    repository: ActiveKey,
}

impl Drop for ActiveCheck {
    fn drop(&mut self) {
        self.checks.active.lock().remove(&self.repository);
        self.checks.capacity.notify_waiters();
    }
}

impl RefChecks {
    async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        repository: &Path,
        device: Option<u64>,
        check: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        self.run_with_deadline(repository, device, METADATA_DEADLINE, check)
            .await
    }

    async fn run_with_deadline<T: Send + 'static>(
        self: &Arc<Self>,
        repository: &Path,
        device: Option<u64>,
        limit: Duration,
        check: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let key = active_key(repository);
        let deadline = Instant::now() + limit;
        let active = loop {
            let released = self.capacity.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            {
                let mut active = self.active.lock();
                if !active.contains_key(&key)
                    && device.is_none_or(|device| {
                        active
                            .values()
                            .filter(|&&other| other == Some(device))
                            .count()
                            < MAX_CHECKS_PER_DEVICE
                    })
                {
                    active.insert(key.clone(), device);
                    break ActiveCheck {
                        checks: Arc::clone(self),
                        repository: key,
                    };
                }
            }
            timeout_at(deadline, released).await.ok()?;
        };
        let slot = timeout_at(deadline, Arc::clone(&self.slots).acquire_owned())
            .await
            .ok()?
            .ok()?;
        let (send, receive) = oneshot::channel();
        std::thread::Builder::new()
            .name("fleet-ref-stat".into())
            .spawn(move || {
                let result = check();
                drop(active);
                drop(slot);
                let _ = send.send(result);
            })
            .map(drop)
            .ok()?;
        timeout_at(deadline, receive).await.ok()?.ok()
    }
}

#[derive(Debug)]
pub(super) struct BaseProbe {
    repository: PathBuf,
    device: Option<u64>,
    next: NextCheck,
}

#[derive(Debug)]
enum NextCheck {
    OnChange(Vec<(PathBuf, Option<RefStamp>)>),
    Retry { at: Instant, delay: Duration },
}

#[derive(Debug)]
pub(super) struct RefFiles {
    device: Option<u64>,
    stamps: Vec<(PathBuf, Option<RefStamp>)>,
}

#[derive(Debug, PartialEq, Eq)]
struct RefStamp {
    modified: Option<SystemTime>,
    len: u64,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
    #[cfg(windows)]
    identity: (Option<fleet_core::win_fs::StableFileId>, u64, u64),
}

#[cfg(windows)]
const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

#[cfg(windows)]
fn open_stat_handle(path: &Path) -> Option<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt as _;

    std::fs::OpenOptions::new()
        .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .ok()
}

#[cfg(windows)]
fn stamp(path: &Path) -> Option<RefStamp> {
    use std::os::windows::fs::MetadataExt as _;

    let file = open_stat_handle(path)?;
    let metadata = file.metadata().ok()?;
    let id = fleet_core::win_fs::file_identity(&file)
        .ok()
        .and_then(|identity| identity.stable_id().ok());
    Some(RefStamp {
        modified: metadata.modified().ok(),
        len: metadata.len(),
        identity: (id, metadata.creation_time(), metadata.last_write_time()),
    })
}

#[cfg(not(windows))]
fn stamp(path: &Path) -> Option<RefStamp> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;
    let metadata = std::fs::metadata(path).ok()?;
    Some(RefStamp {
        modified: metadata.modified().ok(),
        len: metadata.len(),
        #[cfg(unix)]
        identity: (
            metadata.dev(),
            metadata.ino(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        ),
    })
}

impl RefFiles {
    pub(super) async fn capture(
        checks: &Arc<RefChecks>,
        repository: &Path,
        device: Option<u64>,
        choices: &[CompactString],
    ) -> Option<Self> {
        let mut paths = BTreeSet::from([repository.join("packed-refs")]);
        for reference in choices
            .iter()
            .flat_map(|choice| base_candidates(choice))
            .flatten()
        {
            let relative = Path::new(reference.as_str());
            if relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            {
                paths.insert(repository.join(relative));
            }
        }
        #[cfg(any(unix, windows))]
        let root = repository.to_owned();
        checks
            .run(repository, device, move || {
                #[cfg(unix)]
                let device = {
                    use std::os::unix::fs::MetadataExt as _;
                    Some(root.metadata().ok()?.dev())
                };
                #[cfg(windows)]
                let device = {
                    let dir = open_stat_handle(&root)?;
                    fleet_core::win_fs::file_identity(&dir)
                        .ok()
                        .map(|identity| identity.volume_serial)
                        .filter(|&serial| serial != 0)
                };
                #[cfg(not(any(unix, windows)))]
                let device = None;
                Some(Self {
                    device,
                    stamps: paths
                        .into_iter()
                        .map(|path| {
                            let state = stamp(&path);
                            (path, state)
                        })
                        .collect(),
                })
            })
            .await
            .flatten()
    }
}

impl Inner {
    pub(super) fn base_probe_device(&self, scope: &TrackingScope) -> Option<u64> {
        self.base_probes
            .lock()
            .get(scope)
            .and_then(|probe| probe.device)
    }

    pub(super) fn forget_base_probe_if_unused(&self, scope: &TrackingScope) -> bool {
        let state = self.state.read();
        if has_probe_members(&state, scope) {
            return false;
        }
        self.base_probes.lock().remove(scope);
        true
    }

    pub(super) fn remember_base_probe(
        &self,
        scope: &TrackingScope,
        repository: &Path,
        files: Option<RefFiles>,
    ) {
        let state = self.state.read();
        if !has_probe_members(&state, scope) {
            return;
        }
        let mut probes = self.base_probes.lock();
        let previous = probes.get(scope);
        let (device, next) = if let Some(files) = files {
            (files.device, NextCheck::OnChange(files.stamps))
        } else {
            let delay = match previous.map(|probe| &probe.next) {
                Some(NextCheck::Retry { delay, .. }) => (*delay * 2).min(MAX_RETRY),
                _ => self.deps.watch_source.base_poll_interval().min(MAX_RETRY),
            };
            (
                previous.and_then(|probe| probe.device),
                NextCheck::Retry {
                    at: Instant::now() + delay,
                    delay,
                },
            )
        };
        probes.insert(
            scope.clone(),
            Arc::new(BaseProbe {
                repository: repository.to_owned(),
                device,
                next,
            }),
        );
    }
}

fn has_probe_members(state: &super::index::Index, scope: &TrackingScope) -> bool {
    match scope {
        TrackingScope::Owned(project) => state.has_live_owned(*project),
        TrackingScope::Attached { common, .. } => state.has_attached_in(common),
    }
}

pub(super) async fn run(inner: Arc<Inner>) {
    tokio::select! {
        () = inner.deps.shutdown.cancelled() => {},
        () = poll(&inner) => {},
    }
}

async fn poll(inner: &Inner) {
    let interval = inner.deps.watch_source.base_poll_interval();
    let mut ticks = tokio::time::interval_at(Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut checks: BoxStream<'static, _> = stream::empty().boxed();
    let mut checking = false;

    let mut pending = VecDeque::<(TrackingScope, Arc<BaseProbe>)>::new();
    let mut scheduled = HashSet::new();
    let mut active = FuturesUnordered::new();
    loop {
        while active.len() < MAX_REFRESHES {
            let Some((scope, probe)) = pending.pop_front() else {
                break;
            };
            active.push(async move {
                inner
                    .refresh_tracking_scope(scope.clone(), &probe.repository, true, Some(&probe))
                    .await;
                scope
            });
        }
        tokio::select! {
            _ = ticks.tick(), if !checking => {
                checks = due_probes(inner).boxed();
                checking = true;
            }
            due = checks.next(), if checking => {
                match due {
                    Some((scope, probe)) if scheduled.insert(scope.clone()) => {
                        pending.push_back((scope, probe));
                    }
                    Some(_) => {},
                    None => checking = false,
                }
            }
            Some(scope) = active.next(), if !active.is_empty() => {
                scheduled.remove(&scope);
            }
        }
    }
}

fn resolve_attached_scope(common: &Path) -> TrackingScope {
    TrackingScope::attached(common)
}

fn due_probes(inner: &Inner) -> impl Stream<Item = (TrackingScope, Arc<BaseProbe>)> + Send + use<> {
    let snapshot = inner.base_probes.lock().entries();
    due_probes_from(
        snapshot,
        Arc::clone(&inner.ref_checks),
        METADATA_DEADLINE,
        resolve_attached_scope,
    )
}

fn due_probes_from<F>(
    snapshot: Vec<(TrackingScope, Arc<BaseProbe>)>,
    checks: Arc<RefChecks>,
    limit: Duration,
    resolve_scope: F,
) -> impl Stream<Item = (TrackingScope, Arc<BaseProbe>)> + Send + use<F>
where
    F: Fn(&Path) -> TrackingScope + Clone + Send + Sync + 'static,
{
    let mut by_device = HashMap::<_, Vec<_>>::new();
    for (scope, probe) in snapshot {
        by_device
            .entry(probe.device)
            .or_default()
            .push((scope, probe));
    }
    stream::select_all(by_device.into_values().map(move |probes| {
        let checks = Arc::clone(&checks);
        let resolve_scope = resolve_scope.clone();
        stream::iter(probes)
            .map(move |(scope, probe)| {
                let checks = Arc::clone(&checks);
                let resolve_scope = resolve_scope.clone();
                async move {
                    match probe.next {
                        NextCheck::OnChange(_) => {
                            let checked = Arc::clone(&probe);
                            let resolved = checks
                                .run_with_deadline(
                                    &probe.repository,
                                    probe.device,
                                    limit,
                                    move || {
                                        let changed = matches!(
                                            &checked.next,
                                            NextCheck::OnChange(files)
                                                if files.iter().any(|(path, previous)| {
                                                    stamp(path) != *previous
                                                })
                                        );
                                        if !changed {
                                            return None;
                                        }
                                        Some(match scope {
                                            TrackingScope::Owned(project) => {
                                                TrackingScope::Owned(project)
                                            }
                                            TrackingScope::Attached { common, .. } => {
                                                resolve_scope(&common)
                                            }
                                        })
                                    },
                                )
                                .await
                                .flatten();
                            resolved.map(|scope| (scope, probe))
                        }
                        NextCheck::Retry { at, .. } => {
                            if Instant::now() < at {
                                return None;
                            }
                            match scope {
                                TrackingScope::Owned(project) => {
                                    Some((TrackingScope::Owned(project), probe))
                                }
                                TrackingScope::Attached { common, .. } => {
                                    let resolved = checks
                                        .run_with_deadline(
                                            &probe.repository,
                                            probe.device,
                                            limit,
                                            move || resolve_scope(&common),
                                        )
                                        .await?;
                                    Some((resolved, probe))
                                }
                            }
                        }
                    }
                }
            })
            .buffer_unordered(MAX_CHECKS_PER_DEVICE)
            .filter_map(future::ready)
            .boxed()
    }))
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[tokio::test]
    async fn ref_stamp_tracks_file_identity_and_capture_populates_volume_serial() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo.git");
        std::fs::create_dir_all(&repo).unwrap();
        let packed = repo.join("packed-refs");
        std::fs::write(
            &packed,
            b"0000000000000000000000000000000000000000 refs/heads/main\n",
        )
        .unwrap();

        let before = stamp(&packed).expect("initial ref stamp");
        let (before_id, _, _) = before.identity;
        assert!(before_id.is_some());

        let checks = Arc::new(RefChecks::default());
        let captured = RefFiles::capture(&checks, &repo, None, &[])
            .await
            .expect("capture ref files");
        assert!(captured.device.is_some_and(|serial| serial != 0));

        // Replace with a distinct file of identical length and equal mtime.
        let replacement = repo.join("packed-refs.new");
        std::fs::write(
            &replacement,
            b"1111111111111111111111111111111111111111 refs/heads/main\n",
        )
        .unwrap();
        if let Some(mtime) = before.modified {
            std::fs::File::options()
                .write(true)
                .open(&replacement)
                .unwrap()
                .set_modified(mtime)
                .unwrap();
        }
        std::fs::rename(&replacement, &packed).unwrap();

        let after = stamp(&packed).expect("replacement ref stamp");
        assert_eq!(after.len, before.len);
        assert_ne!(after.identity.0, before.identity.0);
        assert_ne!(after, before);
    }
}

#[cfg(test)]
mod poll_tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc as std_mpsc;

    use super::*;

    #[tokio::test]
    async fn due_probes_releases_mutex_before_resolve_and_bounds_slow_open() {
        let tmp = tempfile::tempdir().unwrap();
        let fast_common = tmp.path().join("fast.git");
        let slow_common = tmp.path().join("slow.git");
        std::fs::create_dir_all(&fast_common).unwrap();
        std::fs::create_dir_all(&slow_common).unwrap();

        let probes = Arc::new(Mutex::new(BaseProbes::default()));
        let due_now = Instant::now();
        {
            let mut guard = probes.lock();
            guard.insert(
                TrackingScope::attached(&fast_common),
                Arc::new(BaseProbe {
                    repository: fast_common.clone(),
                    device: Some(1),
                    next: NextCheck::Retry {
                        at: due_now,
                        delay: Duration::from_secs(1),
                    },
                }),
            );
            guard.insert(
                TrackingScope::attached(&slow_common),
                Arc::new(BaseProbe {
                    repository: slow_common.clone(),
                    device: Some(2),
                    next: NextCheck::Retry {
                        at: due_now,
                        delay: Duration::from_secs(1),
                    },
                }),
            );
        }

        let (release_tx, release_rx) = std_mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let mutex_was_free = Arc::new(AtomicBool::new(false));
        let slow_started = Arc::new(AtomicBool::new(false));

        let snapshot = probes.lock().entries();
        let checks = Arc::new(RefChecks::default());
        let probes_obs = Arc::clone(&probes);
        let fast_target = fast_common.clone();
        let slow_target = slow_common.clone();
        let free_obs = Arc::clone(&mutex_was_free);
        let slow_obs = Arc::clone(&slow_started);
        let rx_obs = Arc::clone(&release_rx);

        let started = Instant::now();
        let results: Vec<_> = due_probes_from(
            snapshot,
            checks,
            Duration::from_millis(120),
            move |common: &Path| {
                assert!(
                    probes_obs.try_lock().is_some(),
                    "base_probes mutex must be released before resolving scopes"
                );
                free_obs.store(true, Ordering::Release);
                if common == slow_target {
                    slow_obs.store(true, Ordering::Release);
                    let _ = rx_obs.lock().recv_timeout(Duration::from_secs(5));
                }
                TrackingScope::attached(common)
            },
        )
        .collect()
        .await;
        let elapsed = started.elapsed();
        let _ = release_tx.send(());

        assert!(mutex_was_free.load(Ordering::Acquire));
        assert!(slow_started.load(Ordering::Acquire));
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1.repository, fast_target);
        assert!(
            elapsed < Duration::from_millis(1_500),
            "slow scope resolution exceeded bounded metadata deadline: {elapsed:?}"
        );
    }
}
