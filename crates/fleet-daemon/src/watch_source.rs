//! Where the worktree service gets its filesystem watchers from.
//!
//! Production uses [`FsWatchSource`], a thin layer over
//! [`fleet_git::MirrorWatcher`] (`FSEvents` or `inotify`). The service only
//! sees the traits here, so a test can hand it a source that is a channel
//! (`crate::test_support`, behind the `test-support` feature): the daemon tests
//! that count git calls and check restart behaviour then feed events by hand
//! instead of waiting for the OS, which is slow on a loaded machine and not
//! something those tests are about. What the real watcher does is covered by
//! `fleet-git`'s own end-to-end tests.

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fleet_git::{GitError, MirrorWatcher, ProbeStop, Roots, WatchConfig, WatchEvent};
use tokio::sync::mpsc;

/// A running watcher. Dropping it (every clone) stops it.
pub trait WatchHandle: Send + Sync + fmt::Debug {
    /// Whether the stream is known to deliver for each of `roots`: an event of
    /// its own came from under it (or, for a mirror, its probe heard it). A
    /// stream for which this is not true may be dead for those directories (a
    /// user repository's cannot be probed, since that would write there; a
    /// mirror's probe may have given up); the service rescans on a schedule
    /// until it is. Always true where watches are live as soon as they are
    /// added.
    fn has_delivered(&self, roots: Roots) -> bool;
}

impl WatchHandle for MirrorWatcher {
    fn has_delivered(&self, roots: Roots) -> bool {
        MirrorWatcher::has_delivered(self, roots)
    }
}

/// A started watcher and the events it reports.
#[derive(Debug)]
pub struct StartedWatch {
    /// Keeps the watcher alive.
    pub handle: Arc<dyn WatchHandle>,
    /// What it reports, coalesced.
    pub events: mpsc::Receiver<WatchEvent>,
}

/// When the service re-reads a user repository's worktree fingerprints while
/// its stream has not delivered anything (stats only, no git process).
#[derive(Debug, Clone, Copy)]
pub struct SweepSchedule {
    /// The first re-read, counted from the stream being up.
    pub first: Duration,
    /// The second.
    pub second: Duration,
    /// Then every this long (plus jitter) until the stream has delivered.
    pub every: Duration,
}

impl Default for SweepSchedule {
    fn default() -> Self {
        Self {
            first: Duration::from_secs(5),
            second: Duration::from_secs(30),
            every: Duration::from_secs(60),
        }
    }
}

/// Starts watchers. Called where blocking is fine (`spawn_blocking`).
pub trait WatchSource: Send + Sync + fmt::Debug {
    /// Watches a mirror. `control` is a directory fleet owns outside it.
    ///
    /// # Errors
    ///
    /// The directory cannot be watched.
    fn start_mirror(&self, mirror: &Path, control: &Path) -> Result<StartedWatch, GitError>;

    /// Watches a user repository's common directory, never writing to it.
    ///
    /// # Errors
    ///
    /// The directory cannot be watched.
    fn start_repo(&self, common: &Path, control: &Path) -> Result<StartedWatch, GitError>;

    /// When a watcher whose stream is not known to deliver is re-read.
    fn sweep_schedule(&self) -> SweepSchedule {
        SweepSchedule::default()
    }

    /// How often the daemon checks comparison refs even when events work.
    fn base_poll_interval(&self) -> Duration {
        Duration::from_secs(60)
    }

    /// The daemon is shutting down: starts still proving their stream give up
    /// now instead of holding the shutdown for up to `probe_wait`.
    fn stop_probing(&self) {}
}

/// The real watcher.
#[derive(Debug, Default, Clone)]
pub struct FsWatchSource {
    stop: ProbeStop,
}

impl FsWatchSource {
    fn config(&self) -> WatchConfig {
        WatchConfig {
            stop: self.stop.clone(),
            ..WatchConfig::default()
        }
    }
}

impl WatchSource for FsWatchSource {
    fn stop_probing(&self) {
        self.stop.stop();
    }

    fn start_mirror(&self, mirror: &Path, control: &Path) -> Result<StartedWatch, GitError> {
        let (watcher, events) = MirrorWatcher::start(mirror, control, self.config())?;
        Ok(StartedWatch {
            handle: Arc::new(watcher),
            events,
        })
    }

    fn start_repo(&self, common: &Path, control: &Path) -> Result<StartedWatch, GitError> {
        let (watcher, events) = MirrorWatcher::start_repo(common, control, self.config())?;
        Ok(StartedWatch {
            handle: Arc::new(watcher),
            events,
        })
    }
}
