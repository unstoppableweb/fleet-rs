//! Seams for the daemon's own integration tests (the `test-support` feature;
//! never part of a release).
//!
//! [`FakeWatchSource`] stands in for the OS file watcher: the test says which
//! worktrees "the watcher" reports, when, and whether the stream is even alive.
//! The daemon tests that check attach, restart and git-call counts use it so
//! they depend on the daemon's reaction to an event, not on how long
//! `FSEvents` takes (seconds on a loaded machine) or on what it chooses to
//! deliver. The real watcher has its own end-to-end tests in `fleet-git`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use compact_str::CompactString;
use fleet_git::{GitError, MAIN_CHECKOUT, Roots, WatchEvent};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::watch_source::{StartedWatch, SweepSchedule, WatchHandle, WatchSource};

#[must_use]
pub fn local_repair_ctx() -> crate::ctx::RequestCtx {
    let mut ctx = crate::ctx::RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    ctx.client.kind = fleet_protocol::handshake::ClientKind::Cli;
    ctx.local_repair = Some(Arc::new(crate::ctx::LocalRepair::new(71)));
    ctx
}

/// How the fake behaves; change it between kernel starts.
#[derive(Debug, Clone, Copy)]
struct Config {
    /// How long a start blocks (a slow `fseventsd`).
    start_delay: Duration,
    /// Streams started from now on never deliver anything, and say so.
    dead: bool,
    /// Streams started from now on work, but have not delivered anything yet
    /// (a stream is "proven", per root, by the first real event from under it,
    /// and until then the daemon re-reads the worktrees it covers on a
    /// schedule). By default a stream is proven from the start, as where
    /// watches are live as soon as they are added.
    unproven: bool,
    sweep: SweepSchedule,
    base_poll_interval: Duration,
}

#[derive(Debug)]
struct Stream {
    events: mpsc::Sender<WatchEvent>,
    delivered: Arc<Mutex<Roots>>,
    dead: bool,
}

/// A watcher source that is a channel per watched directory.
#[derive(Debug)]
pub struct FakeWatchSource {
    config: Mutex<Config>,
    /// The newest stream of each watched directory.
    streams: Mutex<HashMap<PathBuf, Stream>>,
    started: AtomicUsize,
    running: AtomicUsize,
    peak: AtomicUsize,
}

impl FakeWatchSource {
    /// A source whose watchers start at once and deliver what the test sends.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            config: Mutex::new(Config {
                start_delay: Duration::ZERO,
                dead: false,
                unproven: false,
                // Short, so a test of the re-read does not wait a minute.
                sweep: SweepSchedule {
                    first: Duration::from_millis(150),
                    second: Duration::from_millis(400),
                    every: Duration::from_millis(400),
                },
                base_poll_interval: Duration::from_secs(60),
            }),
            streams: Mutex::new(HashMap::new()),
            started: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    /// Each start from now on blocks this long.
    pub fn set_start_delay(&self, delay: Duration) {
        self.config.lock().start_delay = delay;
    }

    /// Sets the comparison ref poll interval before opening a kernel.
    pub fn set_base_poll_interval(&self, interval: Duration) {
        self.config.lock().base_poll_interval = interval;
    }

    /// Streams started from now on are dead: they deliver nothing, whatever
    /// [`Self::dirty`] is told, and report that they never have.
    pub fn set_dead(&self, dead: bool) {
        self.config.lock().dead = dead;
    }

    /// Streams started from now on deliver what the test sends, but count as
    /// not having delivered anything until it sends something.
    pub fn set_unproven(&self, unproven: bool) {
        self.config.lock().unproven = unproven;
    }

    /// How many watchers have been started.
    #[must_use]
    pub fn started(&self) -> usize {
        self.started.load(Ordering::Acquire)
    }

    /// The most starts that were in progress at once.
    #[must_use]
    pub fn peak_concurrent_starts(&self) -> usize {
        self.peak.load(Ordering::Acquire)
    }

    /// Whether the newest watcher on `dir` has delivered an event for any root
    /// (what the daemon sees, per root, through [`WatchHandle::has_delivered`]).
    #[must_use]
    pub fn delivered(&self, dir: &Path) -> bool {
        self.delivered_roots(dir).is_some_and(|r| !r.is_empty())
    }

    /// The roots the newest watcher on `dir` has delivered for.
    #[must_use]
    pub fn delivered_roots(&self, dir: &Path) -> Option<Roots> {
        self.streams
            .lock()
            .get(&key(dir))
            .filter(|s| !s.events.is_closed())
            .map(|s| *s.delivered.lock())
    }

    /// Reports these worktrees (admin dir names; `.` is a repository's main
    /// checkout) of the watcher on `dir` (a mirror, or a repository's common
    /// dir) as changed, once that watcher exists.
    ///
    /// # Panics
    ///
    /// If no watcher on `dir` is started within a minute.
    pub async fn dirty(&self, dir: &Path, names: &[&str]) {
        let mut names: Vec<CompactString> = names.iter().map(|n| CompactString::from(*n)).collect();
        names.sort_unstable();
        self.emit(dir, WatchEvent::WorktreesDirty(names)).await;
    }

    /// Reports that a remote-tracking ref (or `packed-refs`) changed.
    pub async fn refs_changed(&self, dir: &Path) {
        self.emit(dir, WatchEvent::RefsChanged).await;
    }

    /// Reports exact local ref updates, as a real watcher does on sibling commits.
    pub async fn local_refs_changed(&self, dir: &Path, refs: &[&str]) {
        self.emit(
            dir,
            WatchEvent::LocalRefsChanged(
                refs.iter()
                    .map(|reference| CompactString::from(*reference))
                    .collect(),
            ),
        )
        .await;
    }

    pub async fn emit(&self, dir: &Path, event: WatchEvent) {
        let key = key(dir);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let sender = loop {
            let found = {
                let streams = self.streams.lock();
                // Only a stream somebody still reads: the previous kernel's is
                // closed, and an event sent there would be lost.
                streams
                    .get(&key)
                    .filter(|s| !s.events.is_closed())
                    .map(|s| (s.events.clone(), Arc::clone(&s.delivered), s.dead))
            };
            if let Some(found) = found {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(
                tokio::time::Instant::now() < deadline,
                "no watcher on {}",
                key.display()
            );
        };
        let (events, delivered, dead) = sender;
        if !dead {
            // What a real event under the watched directory proves: a main
            // checkout's change is the common directory's, a linked
            // worktree's is `worktrees/`'s.
            let proves = match &event {
                WatchEvent::WorktreesDirty(names) => names.iter().fold(Roots::NONE, |r, n| {
                    r | if n.as_str() == MAIN_CHECKOUT {
                        Roots::COMMON
                    } else {
                        Roots::WORKTREES
                    }
                }),
                WatchEvent::RefsChanged | WatchEvent::LocalRefsChanged(_) => Roots::REFS,
                WatchEvent::Overflow => Roots::NONE,
            };
            {
                let mut roots = delivered.lock();
                *roots = *roots | proves;
            }
            // A watcher that was dropped (its kernel stopped) has no reader.
            let _ = events.send(event).await;
        }
    }

    fn start(&self, dir: &Path) -> StartedWatch {
        let config = *self.config.lock();
        let now = self.running.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak.fetch_max(now, Ordering::AcqRel);
        std::thread::sleep(config.start_delay);
        self.running.fetch_sub(1, Ordering::AcqRel);
        self.started.fetch_add(1, Ordering::AcqRel);
        let (events, rx) = mpsc::channel(64);
        let delivered = Arc::new(Mutex::new(if config.dead || config.unproven {
            Roots::NONE
        } else {
            Roots::ALL
        }));
        self.streams.lock().insert(
            key(dir),
            Stream {
                events,
                delivered: Arc::clone(&delivered),
                dead: config.dead,
            },
        );
        StartedWatch {
            handle: Arc::new(FakeHandle { delivered }),
            events: rx,
        }
    }
}

fn key(dir: &Path) -> PathBuf {
    std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_owned())
}

#[derive(Debug)]
struct FakeHandle {
    delivered: Arc<Mutex<Roots>>,
}

impl WatchHandle for FakeHandle {
    fn has_delivered(&self, roots: Roots) -> bool {
        self.delivered.lock().contains(roots)
    }
}

impl WatchSource for FakeWatchSource {
    fn start_mirror(&self, mirror: &Path, _control: &Path) -> Result<StartedWatch, GitError> {
        Ok(self.start(mirror))
    }

    fn start_repo(&self, common: &Path, _control: &Path) -> Result<StartedWatch, GitError> {
        Ok(self.start(common))
    }

    fn sweep_schedule(&self) -> SweepSchedule {
        self.config.lock().sweep
    }

    fn base_poll_interval(&self) -> Duration {
        self.config.lock().base_poll_interval
    }
}

/// [`Kernel::open`] with a stand-in watcher source that reports nothing and
/// starts at once. For the many daemon tests that create worktrees but are not
/// about watching them: a real watcher costs seconds to set up (and, in the
/// test process, to tear down) for nothing.
///
/// # Errors
///
/// As [`Kernel::open`].
pub async fn open(
    paths: crate::Paths,
    config: crate::DaemonConfig,
    drivers: crate::DriverRegistry,
    supervisor: fleet_proc::Supervisor,
) -> crate::ServiceResult<Arc<crate::Kernel>> {
    crate::Kernel::open_with_watch_source(
        paths,
        config,
        drivers,
        supervisor,
        FakeWatchSource::new(),
    )
    .await
}

pub async fn selection_project(
    kernel: &crate::Kernel,
) -> crate::ServiceResult<fleet_core::ProjectId> {
    use fleet_core::model::{Project, ProjectSource, ProjectState};

    let id = fleet_core::ProjectId::new();
    let project = Project {
        id,
        slug: fleet_core::Slug::generate(),
        name: id.to_string().into(),
        source: ProjectSource::Remote {
            url: format!("https://example.invalid/{id}.git"),
        },
        mirror_path: kernel.deps.paths.home.join(format!("{id}.git")),
        default_branch: "main".into(),
        local_repo: None,
        state: ProjectState::Ready,
        created_at: fleet_core::Timestamp::now(),
        rank: None,
        reuse: fleet_core::model::WorktreeReuse::default(),
    };
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertProject(project))
        .await?;
    Ok(id)
}

/// A clock a test moves by hand, for the scheduled-send timer
/// (`Kernel::open_with_clock`): nothing scheduled fires until the test moves
/// it past the due time.
#[derive(Debug)]
pub struct ManualClock {
    now: std::sync::atomic::AtomicI64,
    moved: tokio::sync::Notify,
}

impl ManualClock {
    /// A clock that reads `start` until moved.
    #[must_use]
    pub fn new(start: fleet_core::Timestamp) -> Arc<Self> {
        Arc::new(Self {
            now: std::sync::atomic::AtomicI64::new(start.as_millis()),
            moved: tokio::sync::Notify::new(),
        })
    }

    /// Moves the clock forward by `by`.
    pub fn advance(&self, by: Duration) {
        let ms = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        self.now.fetch_add(ms, Ordering::SeqCst);
        self.moved.notify_waiters();
    }
}

impl crate::scheduled::Clock for ManualClock {
    fn now(&self) -> fleet_core::Timestamp {
        fleet_core::Timestamp(self.now.load(Ordering::SeqCst))
    }

    fn sleep_until(&self, at: fleet_core::Timestamp) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                let moved = self.moved.notified();
                tokio::pin!(moved);
                moved.as_mut().enable();
                if self.now() >= at {
                    return;
                }
                moved.await;
            }
        })
    }
}
