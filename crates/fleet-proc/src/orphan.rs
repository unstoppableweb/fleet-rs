//! Crash-safety registry: which process groups did a previous daemon run
//! leave behind?
//!
//! Every live child is recorded as `{pid, pgid, start_time, label,
//! spawned_at}` in a small JSON file (`<run_dir>/children.json`). The file is
//! always written atomically (temp file in the same directory + `rename`).
//!
//! # Write batching and its trade-off
//!
//! Writing the file per spawn would be O(live) work per spawn. Instead,
//! mutations only mark the registry dirty; a short-lived background task
//! wakes after a coalescing window (default 50 ms), writes one snapshot, and
//! exits when idle. At most one write per window regardless of spawn rate.
//!
//! The price: a child is in the file only after the first write that includes
//! it has succeeded. If the daemon crashes (or is killed) before that, the
//! child is **not** in the file and will not be swept. With no write under way
//! that is the window plus one write with its sync (measured on a busy Mac:
//! median 20 ms, 95 of 100 below 79 ms). It is longer when a write is under way
//! at the spawn, or when a write fails and is repeated. Likewise a stale entry
//! may survive as long after a reap; the start-time check makes stale entries
//! harmless.
//!
//! The content of each snapshot is synced before it replaces the file, so a
//! power loss leaves no empty or cut one. The folder is not synced, so the
//! replacement itself can be lost: then the file before it is there, or none if
//! there was none.
//! A missing file is "nothing to sweep"; an empty or damaged one is not.
//!
//! # Sweep
//!
//! [`OrphanRegistry::open`] loads whatever the previous run left behind as
//! *inherited* records. [`OrphanRegistry::sweep`] reports each one of them
//! and **never signals**: a saved pid is not a child of this process, so this
//! process cannot prove it still owns it, and a signal to it could hit an
//! unrelated process. A child of a crashed daemon gets EOF on its stdin when
//! the daemon dies (every agent fleet runs exits on it); what remains is
//! logged and left alone.
//!
//! - leader alive with the recorded start time: a survivor;
//! - leader alive with a *different* start time: the pid was recycled, the
//!   record is stale;
//! - leader gone, but members of its group that started at or after the
//!   recorded leader start time remain (grandchildren such as MCP servers):
//!   a survivor (Windows `job_owned` records judge by leader only, because the
//!   kill-on-close job ends the tree with its owner);
//! - otherwise: stale, if nothing of it ran at the start of the check.
//!
//! The file also names the boot of the computer in which it was written. No
//! process outlives its boot, but a group id can name another program after
//! it. So [`OrphanRegistry::in_boot`] takes each record of another boot as gone.
//!
//! `sweep` keeps the survivor records and replaces exact gone records with
//! their cessation proofs. A crash before owner recovery commits does not
//! lose those proofs. Callers acknowledge the proofs only after recovery.
//! The proofs are not survivors and do not block the Codex quarantine.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::{ProcError, Result};
use crate::identity::{StartTime, process_start_time};
use crate::sys;

const FILE_VERSION: u32 = 1;
/// Default write-coalescing window.
pub const DEFAULT_COALESCE: Duration = Duration::from_millis(50);

/// One recorded child.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanRecord {
    /// Process id of the group leader.
    pub pid: u32,
    /// Process group id (equals `pid` for supervisor-spawned children).
    pub pgid: u32,
    /// Start time of `pid` when recorded (`None` if unobtainable; such
    /// records are always stale because identity cannot be proven).
    pub start_time: Option<StartTime>,
    /// Log label.
    pub label: String,
    /// The program that was started, as given to the spawn (empty in files
    /// written before this field existed).
    #[serde(default)]
    pub program: String,
    /// Wall-clock spawn time, milliseconds since the Unix epoch.
    pub spawned_at: u64,
    /// Whether the OS terminates the child tree on owner death (Windows Job
    /// Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`). Honored only on
    /// Windows, where the daemon releases its lock after `shutdown_all`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub job_owned: bool,
}

impl OrphanRecord {
    /// Build a record for a live `pid`, sampling its start time now.
    #[must_use]
    pub fn for_pid(pid: u32, pgid: u32, label: impl Into<String>) -> Self {
        Self {
            pid,
            pgid,
            start_time: process_start_time(pid),
            label: label.into(),
            program: String::new(),
            spawned_at: now_ms(),
            job_owned: false,
        }
    }

    /// The same record with the program that was started.
    #[must_use]
    pub fn with_program(mut self, program: impl Into<String>) -> Self {
        self.program = program.into();
        self
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[derive(Serialize)]
struct FileOut<'a> {
    version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    boot: Option<String>,
    children: &'a [OrphanRecord],
    #[serde(skip_serializing_if = "HashSet::is_empty")]
    gone: &'a HashSet<(u32, StartTime)>,
}

#[derive(Deserialize)]
struct FileIn {
    // No `default`: a file without its record list (`{}`) is damaged, not
    // empty.
    children: Vec<OrphanRecord>,
    #[serde(default)]
    gone: HashSet<(u32, StartTime)>,
    /// Missing in files written before this field existed.
    #[serde(default)]
    boot: Option<String>,
}

/// Outcome of [`OrphanRegistry::sweep`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Records whose leader, or members of whose group, are still running.
    /// They were left alone: nothing is signalled from a saved record.
    pub survivors: Vec<OrphanRecord>,
    /// The processes of the survivors that run now: the leader when it runs,
    /// and each running member of its group (a launcher's real program runs
    /// there and may outlive it). Read only; for callers that
    /// must wait for them or deny them, never to signal them.
    pub running: Vec<RunningProcess>,
    /// Records whose state could not be proven either way (no recorded
    /// start time, an unreadable leader or member, a failed enumeration of
    /// its group), with why. They count as unknown, never as gone: they stay
    /// in the file and the log, and keep [`SweepReport::may_be_alive`] true.
    pub incomplete: Vec<Incomplete>,
    /// The registry file itself could not be read or parsed, so what the
    /// earlier run left is unknown. The file is left as it is (never
    /// written over).
    pub registry_problem: Option<String>,
    /// Records proven gone: the leader pid is absent or names another
    /// process, and the record's own group is proven empty (Windows `job_owned`
    /// records are judged by their leader only).
    pub stale: usize,
    /// Exact identities proven gone, including earlier unacknowledged proofs.
    pub gone: HashSet<(u32, StartTime)>,
}

/// A process of an earlier run's survivor that runs now (see
/// [`SweepReport::running`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningProcess {
    /// Its pid.
    pub pid: u32,
    /// Its start time, read at the sweep.
    pub start_time: StartTime,
    /// The recorded process group it runs in.
    pub pgid: u32,
    /// Its Unix session, when it could be read.
    pub sid: Option<u32>,
    /// The label of the record it belongs to.
    pub label: String,
    /// The program of the record it belongs to.
    pub program: String,
}

/// A record the sweep could not prove either way (see
/// [`SweepReport::incomplete`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incomplete {
    /// The record.
    pub record: OrphanRecord,
    /// Why it could not be proven.
    pub why: &'static str,
}

impl SweepReport {
    /// Whether some process of an earlier run may still be alive: a
    /// survivor, a record not proven gone, or an unreadable registry. Fail
    /// closed: only when every recorded identity is proven gone is this
    /// false.
    #[must_use]
    pub fn may_be_alive(&self) -> bool {
        !self.survivors.is_empty() || !self.incomplete.is_empty() || self.registry_problem.is_some()
    }
}

#[derive(Default)]
struct Inherited {
    children: Vec<OrphanRecord>,
    gone: HashSet<(u32, StartTime)>,
    boot: Option<String>,
}

static NEXT_REGISTRY_ID: AtomicU64 = AtomicU64::new(1);

/// Opaque token identifying one tracked live registration in [`OrphanRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RegistrationToken {
    registry: u64,
    seq: u64,
}

struct Inner {
    path: PathBuf,
    /// The file could not be read or parsed at open: it is never written
    /// over (see [`SweepReport::registry_problem`]).
    problem: Option<String>,
    coalesce: Duration,
    registry: u64,
    next_token: AtomicU64,
    live: Mutex<HashMap<u32, (Option<RegistrationToken>, OrphanRecord)>>,
    inherited: Mutex<Inherited>,
    dirty: AtomicBool,
    flusher_running: AtomicBool,
    closed: AtomicBool,
    changed: tokio::sync::Notify,
    flushes: AtomicU64,
    /// The last finished flush: the flushes asked for when it began, its result.
    last_flush: Arc<tokio::sync::Mutex<(u64, bool)>>,
    /// Held for one write: whether the log already names a failure to write.
    write_lock: Mutex<bool>,
}

/// Handle to the on-disk orphan registry. Cheap to clone.
#[derive(Clone)]
pub struct OrphanRegistry {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for OrphanRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrphanRegistry")
            .field("path", &self.inner.path)
            .field("live", &self.inner.live.lock().len())
            .field("inherited", &self.inner.inherited.lock().children.len())
            .finish()
    }
}

impl OrphanRegistry {
    /// Open (creating parent directories) the registry file at `path`,
    /// loading any records left by a previous run as *inherited*.
    ///
    /// A missing file is fine. An unreadable, empty or corrupt one is logged,
    /// and what it left is unknown ([`SweepReport::registry_problem`]).
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with(path, DEFAULT_COALESCE)
    }

    /// [`open`](Self::open) with a custom coalescing window.
    pub fn open_with(path: impl Into<PathBuf>, coalesce: Duration) -> Result<Self> {
        let path = path.into();
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(|source| ProcError::Registry {
                path: path.clone(),
                source,
            })?;
        }
        let (inherited, problem) = match std::fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice::<FileIn>(&bytes) {
                Ok(f) => (
                    Inherited {
                        #[cfg(not(windows))]
                        children: f
                            .children
                            .into_iter()
                            .map(|c| OrphanRecord {
                                job_owned: false,
                                ..c
                            })
                            .collect(),
                        #[cfg(windows)]
                        children: f.children,
                        gone: f.gone,
                        boot: f.boot,
                    },
                    None,
                ),
                Err(error) => (
                    Inherited::default(),
                    Some(format!("it cannot be parsed ({error})")),
                ),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Inherited::default(), None),
            Err(error) => (
                Inherited::default(),
                Some(format!("it cannot be read ({error})")),
            ),
        };
        if let Some(why) = &problem {
            tracing::error!(
                path = %path.display(),
                why,
                "the child registry of an earlier run is damaged: what that run left is unknown, \
                 so no caller outside fleetd's own tree is treated as the person"
            );
        }
        Ok(Self {
            inner: Arc::new(Inner {
                path,
                problem,
                coalesce,
                registry: NEXT_REGISTRY_ID.fetch_add(1, Ordering::Relaxed),
                next_token: AtomicU64::new(1),
                live: Mutex::new(HashMap::new()),
                inherited: Mutex::new(inherited),
                dirty: AtomicBool::new(false),
                flusher_running: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                changed: tokio::sync::Notify::new(),
                flushes: AtomicU64::new(0),
                last_flush: Arc::default(),
                write_lock: Mutex::new(false),
            }),
        })
    }

    /// Open `<run_dir>/children.json`.
    /// Only for its next owner: it removes temporary files of earlier runs.
    pub fn in_run_dir(run_dir: impl AsRef<Path>) -> Result<Self> {
        // Before the read: a late rename of an earlier run is in it, or fails.
        for old in std::fs::read_dir(&run_dir).into_iter().flatten().flatten() {
            let name = old.file_name();
            let pid = name.to_str().and_then(|n| n.strip_prefix("children.tmp."));
            // Only a pid as this file writes it: not `+1`, `001` or `0`.
            let ours = |p: &str| p != "0" && p.parse::<u32>().is_ok_and(|n| n.to_string() == p);
            if name == "children.json.tmp" || pid.is_some_and(ours) {
                let _ = std::fs::remove_file(old.path());
            }
        }
        Self::open(run_dir.as_ref().join("children.json"))
    }

    /// Names the present boot of the computer: call it before [`Self::sweep`].
    /// When the file names another boot, all its records are proven gone. When
    /// one of the two is not known, the sweep looks at each record.
    pub fn in_boot(&self, boot: Option<String>) {
        let is_id =
            |id: &String| id.len() == 36 && id.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit());
        let mut inherited = self.inner.inherited.lock();
        inherited.boot = inherited.boot.take().filter(is_id);
        if inherited.boot.is_some() && boot.is_some() && inherited.boot != boot {
            let ended = std::mem::take(&mut inherited.children);
            tracing::info!(
                records = ended.len(),
                "the computer restarted: no child of the previous run is left"
            );
            let gone = ended.iter().filter_map(|r| Some((r.pid, r.start_time?)));
            inherited.gone.extend(gone);
        }
        inherited.boot = boot;
    }

    /// Path of the registry file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Records inherited from a previous run and not yet swept.
    #[must_use]
    pub fn inherited(&self) -> Vec<OrphanRecord> {
        self.inner.inherited.lock().children.clone()
    }

    /// Whether startup or a later read-only check has yet to prove all
    /// recorded children of the previous run gone.
    #[must_use]
    pub fn has_unproven_inherited(&self) -> bool {
        self.has_unproven_inherited_matching(|_| true)
    }

    /// Whether an inherited record selected by the caller lacks exit proof.
    /// An unreadable registry always blocks, regardless of the filter.
    #[must_use]
    pub fn has_unproven_inherited_matching(
        &self,
        matches: impl FnMut(&OrphanRecord) -> bool,
    ) -> bool {
        self.inner.problem.is_some() || self.inner.inherited.lock().children.iter().any(matches)
    }

    /// Retire exact cessation proofs after the owner's recovery commits.
    pub fn acknowledge_gone(&self, recovered: &HashSet<(u32, StartTime)>) {
        let changed = {
            let mut inherited = self.inner.inherited.lock();
            let before = inherited.gone.len();
            inherited
                .gone
                .retain(|identity| !recovered.contains(identity));
            inherited.gone.len() != before
        };
        if changed {
            self.flush_now();
        }
    }

    /// Number of records for children of the current run.
    #[must_use]
    pub fn live_len(&self) -> usize {
        self.inner.live.lock().len()
    }

    /// Record an untracked live child. Persisted within one coalescing window.
    ///
    /// Leaves an existing tracked registration for the same pid untouched.
    pub fn record(&self, rec: OrphanRecord) {
        let mut live = self.inner.live.lock();
        if live.get(&rec.pid).is_some_and(|(token, _)| token.is_some()) {
            tracing::debug!(
                pid = rec.pid,
                "skipping untracked orphan record over tracked entry"
            );
            return;
        }
        live.insert(rec.pid, (None, rec));
        drop(live);
        self.mark_dirty();
    }

    /// Record a tracked live child and return its removal token.
    ///
    /// Crate-internal: callers must record under the child's open gate so any
    /// overwritten entry for a reused pid is already obsolete.
    #[must_use]
    pub(crate) fn record_with_token(&self, rec: OrphanRecord) -> RegistrationToken {
        let token = RegistrationToken {
            registry: self.inner.registry,
            seq: self.inner.next_token.fetch_add(1, Ordering::Relaxed),
        };
        self.inner.live.lock().insert(rec.pid, (Some(token), rec));
        self.mark_dirty();
        token
    }

    /// Forget an untracked reaped child.
    ///
    /// Tracked registrations (recorded internally by the supervisor) are ignored here.
    pub fn remove(&self, pid: u32) {
        let mut live = self.inner.live.lock();
        if live.get(&pid).is_some_and(|(token, _)| token.is_none()) {
            live.remove(&pid);
            drop(live);
            self.mark_dirty();
        }
    }

    /// Forget a tracked child if `token` still owns `pid`'s live entry.
    pub(crate) fn remove_with_token(&self, pid: u32, token: RegistrationToken) -> bool {
        if token.registry != self.inner.registry {
            return false;
        }
        let mut live = self.inner.live.lock();
        if live
            .get(&pid)
            .is_some_and(|&(stored, _)| stored == Some(token))
        {
            live.remove(&pid);
            drop(live);
            self.mark_dirty();
            true
        } else {
            false
        }
    }

    fn mark_dirty(&self) {
        let inner = &self.inner;
        inner.dirty.store(true, Ordering::Release);
        if inner
            .flusher_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            inner.changed.notify_one();
            return; // a flusher is already scheduled; it will see `dirty`.
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let inner = Arc::clone(inner);
            handle.spawn(flush_loop(inner));
        } else {
            // No runtime: write inline rather than silently never persisting.
            inner.flusher_running.store(false, Ordering::Release);
            inner.dirty.store(false, Ordering::Release);
            inner.write_snapshot();
        }
    }

    /// Write a snapshot now (blocking). Used by tests, `sweep` and shutdown.
    /// Returns whether it was written; a failed write is repeated later.
    pub fn flush_now(&self) -> bool {
        self.inner.dirty.store(false, Ordering::Release);
        let written = self.inner.write_snapshot();
        if !written {
            self.mark_dirty();
        }
        written
    }

    /// [`Self::flush_now`] on one blocking thread. Callers share a write that began after them.
    pub async fn flush(&self) -> bool {
        let asked = self.inner.flushes.fetch_add(1, Ordering::AcqRel) + 1;
        let mut last = Arc::clone(&self.inner.last_flush).lock_owned().await;
        if last.0 >= asked {
            return last.1;
        }
        let registry = self.clone();
        let written = tokio::task::spawn_blocking(move || {
            let began = registry.inner.flushes.load(Ordering::Acquire);
            *last = (began, registry.flush_now());
            last.1
        });
        written.await.unwrap_or(false)
    }

    /// No write replaces the file any more: the next daemon may own it. The
    /// instance lock does this before it is given up.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    /// Looks again, read only, at what the earlier run left (the records
    /// [`Self::sweep`] kept): moves records now proven gone to the pending
    /// proof set and returns both survivors and proofs. No signal, no log line
    /// per record. Blocking.
    pub fn recheck(&self) -> SweepReport {
        self.check(false)
    }

    /// Report the process groups a previous run left behind; keep the
    /// survivors and exact cessation proofs in the file. Call once at daemon start, before spawning. Blocking
    /// (small file I/O plus a few syscalls per record). Sends no signal (see
    /// the module docs).
    ///
    /// A record counts as a survivor only if it carries a start time and is
    /// not us, and something of it still runs: the leader (the recorded start
    /// time, not a zombie), or a member of its group that started no earlier
    /// than the leader and is not a zombie. A zombie runs nothing and holds
    /// nothing, so a zombie-only record is stale.
    pub fn sweep(&self) -> SweepReport {
        self.check(true)
    }

    fn check(&self, log: bool) -> SweepReport {
        self.check_with(log, &Os)
    }

    /// [`Self::check`] over `os`. It scans a copy: writers keep seeing the
    /// last complete set until the scan is over, and it is replaced (and
    /// flushed) only when it changed.
    fn check_with(&self, log: bool, os: &impl Reads) -> SweepReport {
        let records = self.inherited();
        let mut kept = Vec::with_capacity(records.len());
        let mut report = SweepReport {
            registry_problem: self.inner.problem.clone(),
            ..SweepReport::default()
        };
        let own_pid = std::process::id();
        for rec in records.iter().cloned() {
            // The record's pid is now this daemon's own: the recorded process
            // is gone (it cannot be fleetd itself). Its group being this
            // daemon's own proves nothing about the record's other members.
            let discovery = if rec.pid == own_pid {
                Discovery::Stale
            } else if sys::is_own_group(rec.pgid) {
                Discovery::Unknown("the record names this daemon's own process group")
            } else {
                discover(&rec, os)
            };
            if !matches!(discovery, Discovery::Stale) {
                kept.push(rec.clone());
            }
            let (running, unknown) = match discovery {
                Discovery::Stale => {
                    report.stale += 1;
                    if rec.pid != own_pid
                        && let Some(start) = rec.start_time
                    {
                        report.gone.insert((rec.pid, start));
                    }
                    continue;
                }
                Discovery::Survivor(running) => (running, None),
                Discovery::Unknown(why) => (Vec::new(), Some(why)),
            };
            report
                .running
                .extend(running.into_iter().map(|(pid, start_time)| RunningProcess {
                    pid,
                    start_time,
                    pgid: rec.pgid,
                    sid: crate::identity::session_id(pid),
                    label: rec.label.clone(),
                    program: rec.program.clone(),
                }));
            // The pid is shown as text for a person to read; nothing here
            // acts on it. Names from the file are escaped for the log.
            if let Some(why) = unknown {
                if !log {
                    report.incomplete.push(Incomplete { record: rec, why });
                    continue;
                }
                tracing::error!(
                    pid = %rec.pid,
                    program = %rec.program.escape_debug(),
                    label = %rec.label.escape_debug(),
                    start_time = ?rec.start_time,
                    why,
                    "a previous run's child could not be proven gone; treated as running: not \
                     signalled, its ids denied, no caller outside fleetd's tree passes for the \
                     person and Codex thread loads wait, until a restart proves it gone"
                );
                report.incomplete.push(Incomplete { record: rec, why });
            } else {
                if !log {
                    report.survivors.push(rec);
                    continue;
                }
                tracing::warn!(
                    pid = %rec.pid,
                    program = %rec.program.escape_debug(),
                    label = %rec.label.escape_debug(),
                    start_time = ?rec.start_time,
                    spawned_at_ms = rec.spawned_at,
                    "a previous run's child is still running; not signalled (not this daemon's child)"
                );
                report.survivors.push(rec);
            }
        }
        // Transfer exact proofs and prune the corresponding records in one
        // snapshot, so a crash cannot lose both the record and its proof.
        let changed = {
            let mut inherited = self.inner.inherited.lock();
            let gone_before = inherited.gone.len();
            inherited.gone.extend(report.gone.iter().copied());
            report.gone.clone_from(&inherited.gone);
            let records_changed = inherited.children != kept;
            inherited.children = kept;
            records_changed || inherited.gone.len() != gone_before
        };
        if changed {
            self.flush_now();
        }
        report
    }
}

/// What the system says about one recorded process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessLook {
    /// Proven gone, with its whole process group.
    Gone,
    /// This one runs: the recorded process, or a member of its group.
    Runs(u32),
    /// Not provable either way.
    Unknown,
}

/// The check of [`OrphanRegistry::sweep`] for a child that no list names any
/// more. Reads only. Blocking: on Linux it can read the process table twice.
#[must_use]
pub fn look_at_process(pid: u32, start_time: StartTime) -> ProcessLook {
    if sys::is_own_group(pid) {
        return ProcessLook::Unknown;
    }
    let mut record = OrphanRecord::for_pid(pid, pid, "");
    (record.start_time, record.job_owned) = (Some(start_time), cfg!(windows));
    match discover(&record, &Os) {
        Discovery::Stale => ProcessLook::Gone,
        Discovery::Survivor(running) => running
            .first()
            .map_or(ProcessLook::Unknown, |&(pid, _)| ProcessLook::Runs(pid)),
        Discovery::Unknown(_) => ProcessLook::Unknown,
    }
}

/// What [`OrphanRegistry::sweep`] learned about one record.
#[derive(Debug, PartialEq, Eq)]
enum Discovery {
    /// Proven gone.
    Stale,
    /// These of its processes run (never empty): each one read with the same
    /// pid and start time in both passes, and read as not a zombie.
    Survivor(Vec<(u32, StartTime)>),
    /// Not provable either way. No process of it is listed as running: only
    /// a confirmed survivor is.
    Unknown(&'static str),
}

/// The OS reads [`discover`] needs, so its decision can be tested with fake
/// process state. Reads only: nothing here can signal.
trait Reads {
    fn start_time(&self, pid: u32) -> Option<StartTime>;
    fn exists(&self, pid: u32) -> Option<bool>;
    fn zombie(&self, pid: u32) -> Option<bool>;
    fn group_members(&self, pgid: u32) -> Option<Vec<u32>>;
}

/// The real process table.
struct Os;

impl Reads for Os {
    fn start_time(&self, pid: u32) -> Option<StartTime> {
        process_start_time(pid)
    }
    fn exists(&self, pid: u32) -> Option<bool> {
        crate::identity::process_exists(pid)
    }
    fn zombie(&self, pid: u32) -> Option<bool> {
        crate::identity::process_is_zombie(pid)
    }
    fn group_members(&self, pgid: u32) -> Option<Vec<u32>> {
        crate::identity::group_members(pgid)
    }
}

/// Classifies one record from reads only. Anything that cannot be proven is
/// [`Discovery::Unknown`], never gone. Identity is pid plus start time: a pid
/// that now names a process with another start time is gone for the record.
/// A process is a survivor only when the same identity is read before and
/// after the group listings and its state reads as not a zombie.
/// A process that ends during the check may have started another one that no
/// list shows. Then this looks again at once: some callers ask only one time.
fn discover(rec: &OrphanRecord, os: &impl Reads) -> Discovery {
    let mut looks = (0..3).map(|_| look_once(rec, os));
    looks.find(|found| *found != ENDED).unwrap_or(ENDED)
}

const ENDED: Discovery = Discovery::Unknown("a process of it ended during the check");

fn look_once(rec: &OrphanRecord, os: &impl Reads) -> Discovery {
    let own_group = rec.pgid == rec.pid && !rec.job_owned;
    let Some(recorded) = rec.start_time else {
        // Without a start time the leader's identity cannot be proven; only
        // proof that nothing of it can still exist makes it stale.
        let leader_gone = os.exists(rec.pid) == Some(false);
        // Nothing of the group may run: proven by the same two-pass check.
        let group_empty = !own_group || group_running(rec, 0, os) == Some((Vec::new(), false));
        return if leader_gone && group_empty {
            Discovery::Stale
        } else {
            Discovery::Unknown("no recorded start time")
        };
    };
    let leader_runs = match os.start_time(rec.pid) {
        Some(current) if current == recorded => match liveness(os, rec.pid) {
            Some(live) => live,
            None => return Discovery::Unknown("the leader's state cannot be read"),
        },
        // The pid names another process: while the record's group had
        // members the pid could not be reused, so none are left.
        Some(_) => return Discovery::Stale,
        None => match os.exists(rec.pid) {
            Some(false) => false,
            _ => return Discovery::Unknown("the leader's state cannot be read"),
        },
    };
    let (mut running, mut ran) = (Vec::new(), leader_runs);
    if own_group {
        // A launcher's real program runs in its group and may outlive it,
        // so callers that wait (the Codex quarantine) must know each one.
        match group_running(rec, recorded, os) {
            Some((members, any)) => (running, ran) = (members, ran || any),
            None => return Discovery::Unknown("its group's members cannot be read"),
        }
    }
    if leader_runs {
        // The second read: the same identity again, or proven gone since.
        match os.start_time(rec.pid) {
            Some(current) if current == recorded => running.insert(0, (rec.pid, recorded)),
            None if os.exists(rec.pid) == Some(false) => {}
            _ => return Discovery::Unknown("the leader changed during the check"),
        }
    }
    if running.is_empty() && ran {
        ENDED
    } else if running.is_empty() {
        Discovery::Stale
    } else {
        Discovery::Survivor(running)
    }
}

/// The running members of `rec`'s group that started no earlier than its
/// leader, with their start times. Members that started before the leader
/// cannot be its descendants. A member is running only when the second pass
/// reads the same (pid, start time) pair as the first, and the first read
/// its state as not a zombie. `None` when the list is incomplete: the group
/// cannot be enumerated, a member that still exists cannot be read, or the
/// second pass finds a pair the first did not. Also whether any ran at all.
fn group_running(
    rec: &OrphanRecord,
    leader_start: StartTime,
    os: &impl Reads,
) -> Option<(Vec<(u32, StartTime)>, bool)> {
    let own_pid = std::process::id();
    // Every member seen in the first pass: its pid, its start time, and
    // whether it runs as a descendant of the leader.
    let mut seen = Vec::new();
    for member in os.group_members(rec.pgid)? {
        if member == own_pid || member == rec.pid {
            continue;
        }
        match os.start_time(member) {
            Some(started) => {
                let runs = started >= leader_start && liveness(os, member)?;
                seen.push((member, started, runs));
            }
            // Gone since the listing: not a member any more.
            None if os.exists(member) == Some(false) => {}
            None => return None,
        }
    }
    let mut ran = seen.iter().any(|&(_, _, runs)| runs);
    let mut running = Vec::new();
    for member in os.group_members(rec.pgid)? {
        if member == own_pid || member == rec.pid {
            continue;
        }
        match os.start_time(member) {
            // A pair checked in the first pass; a new member or a reused pid
            // is not, and makes the list incomplete.
            Some(started) => {
                let &(_, _, runs) = seen
                    .iter()
                    .find(|&&(pid, start, _)| (pid, start) == (member, started))?;
                if runs {
                    running.push((member, started));
                }
            }
            None if os.exists(member) == Some(false) => ran = true,
            None => return None,
        }
    }
    Some((running, ran))
}

/// Whether `pid` runs: `Some(true)` when it reads as not a zombie,
/// `Some(false)` for a zombie, `None` when its state cannot be read (then
/// nothing about it is confirmed).
fn liveness(os: &impl Reads, pid: u32) -> Option<bool> {
    os.zombie(pid).map(|zombie| !zombie)
}

async fn flush_loop(inner: Arc<Inner>) {
    let mut pause = Duration::ZERO;
    loop {
        tokio::time::sleep(inner.coalesce).await;
        if inner.dirty.swap(false, Ordering::AcqRel) {
            let job = Arc::clone(&inner);
            let written = tokio::task::spawn_blocking(move || job.write_snapshot()).await;
            if !written.unwrap_or(false) {
                inner.dirty.store(true, Ordering::Release);
                pause = (pause * 2).clamp(DEFAULT_COALESCE, Duration::from_secs(30));
                let _ = tokio::time::timeout(pause, inner.changed.notified()).await;
                continue;
            }
        }
        // Go idle, then re-check to close the race with a concurrent `record`.
        inner.flusher_running.store(false, Ordering::Release);
        if !inner.dirty.load(Ordering::Acquire)
            || inner
                .flusher_running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
    }
}

impl Inner {
    /// Atomically replace the file with `inherited ∪ live` and pending proofs.
    /// Returns false when that failed and must be repeated.
    fn write_snapshot(&self) -> bool {
        let done = || self.closed.load(Ordering::Acquire);
        if done() {
            return true;
        }
        let mut failed = self.write_lock.lock();
        // A damaged file is the only evidence of what an earlier run left:
        // never write over it.
        if let Some(why) = &self.problem {
            if !std::mem::replace(&mut *failed, true) {
                tracing::warn!(
                    path = %self.path.display(),
                    why,
                    "the child list is damaged and stays as it is: the children of this run are \
                     not saved. If Fleet crashes now, the next start does not know them"
                );
            }
            return true;
        }
        let (mut all, gone, boot) = {
            let inherited = self.inherited.lock();
            let boot = inherited.boot.clone();
            (inherited.children.clone(), inherited.gone.clone(), boot)
        };
        all.extend(self.live.lock().values().map(|(_, rec)| rec.clone()));
        let result = serde_json::to_vec(&FileOut {
            version: FILE_VERSION,
            boot,
            children: &all,
            gone: &gone,
        })
        .map_err(std::io::Error::other)
        .and_then(|bytes| {
            let own = format!("tmp.{}", std::process::id());
            let tmp = self.path.with_extension(own);
            let mut file = std::fs::File::create(&tmp)?;
            std::io::Write::write_all(&mut file, &bytes)?;
            file.sync_all()?;
            drop(file);
            if done() {
                return std::fs::remove_file(&tmp);
            }
            std::fs::rename(&tmp, &self.path)
        });
        // One line for the first failure and one for the recovery, none for a repeat.
        match &result {
            Err(error) if !*failed => {
                tracing::warn!(path = %self.path.display(), %error, "orphan registry write failed");
            }
            Ok(()) if *failed && !done() => {
                tracing::info!(path = %self.path.display(), "orphan registry is written again");
            }
            _ => {}
        }
        *failed = result.is_err();
        result.is_ok()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    /// Long enough for a SIGKILL, had one been sent, to kill and for init to
    /// reap an orphan; far shorter than the children's own lifetimes.
    const KILL_LANDS: Duration = Duration::from_millis(500);

    /// The level of each log line of one thread.
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<tracing::Level>>>);

    impl tracing::Subscriber for Lines {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            self.0.lock().push(*event.metadata().level());
        }
        fn enter(&self, _: &tracing::Id) {}
        fn exit(&self, _: &tracing::Id) {}
    }

    fn logged(run: impl FnOnce()) -> Vec<tracing::Level> {
        let lines = Lines::default();
        tempfile::keep_log_lines();
        tracing::subscriber::with_default(lines.clone(), run);
        std::mem::take(&mut *lines.0.lock())
    }

    #[allow(clippy::expect_used, reason = "test helper")]
    fn raw_sleeper() -> std::process::Child {
        Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn sleep")
    }

    /// A survivor is reported and left running: no signal from a record.
    #[tokio::test]
    async fn sweep_reports_a_live_group_across_restart_and_signals_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run/children.json");
        let mut child = raw_sleeper();
        let pid = child.id();

        let first = OrphanRegistry::open(&path).unwrap();
        first.record(OrphanRecord::for_pid(pid, pid, "raw-sleep"));
        first.flush().await;

        // "Restart": a brand-new registry over the same file.
        let second = OrphanRegistry::open(&path).unwrap();
        assert_eq!(second.inherited().len(), 1);
        let report = second.sweep();
        assert_eq!(report.survivors.len(), 1);
        assert_eq!(report.survivors[0].pid, pid);
        // A SIGKILL would have landed long before this: the child would be
        // a zombie and `try_wait` would return its status.
        std::thread::sleep(KILL_LANDS);
        assert!(
            child.try_wait().unwrap().is_none(),
            "the sweep signals nothing"
        );

        // The survivor stays on disk until a restart finds it gone.
        let third = OrphanRegistry::open(&path).unwrap();
        assert_eq!(third.inherited(), report.survivors);

        // Stopped through the test's own handle to its own child.
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// The launcher still runs and its program runs in its group: both are
    /// reported, so a caller that waits holds while either runs, also after
    /// the launcher exits. Read only: the leader exits when its stdin closes,
    /// the member sleeps briefly and exits on its own.
    #[tokio::test]
    async fn sweep_reports_a_running_launcher_and_its_running_members() {
        use std::io::{BufRead, BufReader};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let mut leader = Command::new("sh")
            .arg("-c")
            .arg("sleep 5 & echo $!; read x")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = leader.id();
        let mut line = String::new();
        BufReader::new(leader.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let member: u32 = line.trim().parse().unwrap();
        let first = OrphanRegistry::open(&path).unwrap();
        first.record(OrphanRecord::for_pid(pid, pid, "launcher"));
        first.flush().await;

        let report = OrphanRegistry::open(&path).unwrap().sweep();
        let mut running: Vec<u32> = report.running.iter().map(|p| p.pid).collect();
        running.sort_unstable();
        let mut expected = vec![pid, member];
        expected.sort_unstable();
        // The leader exits on its stdin EOF; nothing is signalled.
        drop(leader.stdin.take());
        leader.wait().unwrap();
        assert_eq!(running, expected, "{report:?}");
        assert!(report.running.iter().all(|p| p.label == "launcher"));
    }

    /// Leader exited, grandchild survives in the group: the post-crash case.
    /// It is reported and left alone; it exits on its own a little later.
    #[tokio::test]
    async fn sweep_reports_grandchildren_whose_leader_is_gone() {
        use std::io::{BufRead, BufReader, Write};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let mut leader = Command::new("sh")
            .arg("-c")
            .arg("sleep 5 & echo $!; read x")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = leader.id();
        let mut out = BufReader::new(leader.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        let grandchild: u32 = line.trim().parse().unwrap();

        // Record while the leader is alive, then let the leader exit.
        let first = OrphanRegistry::open(&path).unwrap();
        first.record(OrphanRecord::for_pid(pid, pid, "leaderless"));
        first.flush().await;
        writeln!(leader.stdin.take().unwrap()).unwrap();
        let status = tokio::task::spawn_blocking(move || leader.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success());
        assert!(process_start_time(pid).is_none(), "leader is reaped");
        assert!(
            crate::identity::group_members(pid).is_some_and(|m| m.contains(&grandchild)),
            "grandchild still holds the group"
        );
        assert_eq!(
            crate::identity::process_is_zombie(grandchild),
            Some(false),
            "and runs"
        );

        let second = OrphanRegistry::open(&path).unwrap();
        let report = second.sweep();
        assert_eq!(report.survivors.len(), 1, "{report:?}");
        assert_eq!(report.survivors[0].pid, pid);
        // What runs is the grandchild, not the exited leader: that is the
        // identity a caller must wait for, and the one to deny.
        let running: Vec<u32> = report.running.iter().map(|p| p.pid).collect();
        assert_eq!(running, [grandchild], "{report:?}");
        assert_eq!(report.running[0].pgid, pid);
        assert_eq!(report.running[0].label, "leaderless");
        assert!(report.may_be_alive());
        // A SIGKILLed grandchild would be dead within this wait: gone, or a
        // zombie until init reaps it. This one runs on for seconds more.
        std::thread::sleep(KILL_LANDS);
        assert!(
            crate::identity::process_is_zombie(grandchild) == Some(false),
            "the sweep signals nothing: the grandchild runs and is no zombie"
        );
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 1);

        // The same process table after a restart of the computer: the group
        // id names another program. (boot in the file, boot now, survivors)
        let named = |boot: &str| Some(format!("{boot}0000000-0000-4000-8000-000000000000"));
        for (written, now, left) in [
            (named("a"), named("a"), 1),
            (None, named("a"), 1),
            (Some("no ID".to_owned()), named("a"), 1),
            (named("a"), None, 1),
            (named("a"), named("b"), 0),
        ] {
            let case = format!("{written:?} {now:?}");
            second.in_boot(written);
            assert!(second.flush().await);
            let next = OrphanRegistry::open(&path).unwrap();
            next.in_boot(now.clone());
            let report = next.sweep();
            assert_eq!(report.survivors.len(), left, "{case}: {report:?}");
            assert_eq!(report.may_be_alive(), left == 1, "{case}");
            assert_eq!(next.has_unproven_inherited(), left == 1, "{case}");
            assert_eq!(report.gone.len(), 1 - left, "the proof stays: {case}");
            // The next file names the boot of its own run.
            assert!(next.flush().await);
            let file = OrphanRegistry::open(&path).unwrap();
            assert_eq!(file.inner.inherited.lock().boot, now, "{case}");
        }
    }

    /// A zombie runs nothing and holds no Codex thread: a record whose only
    /// trace is a zombie is stale, not a survivor. The child exits on its
    /// own; nothing is signalled.
    #[tokio::test]
    async fn sweep_counts_a_zombie_only_record_as_stale() {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let mut child = Command::new("true").process_group(0).spawn().unwrap();
        let pid = child.id();
        let first = OrphanRegistry::open(&path).unwrap();
        first.record(OrphanRecord::for_pid(pid, pid, "zombie"));
        first.flush().await;
        // Wait for the exit without reaping: the child is a zombie now.
        let raw = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        while matches!(
            waitid(
                WaitId::Pid(raw),
                WaitIdOptions::EXITED | WaitIdOptions::NOWAIT
            ),
            Err(rustix::io::Errno::INTR)
        ) {}
        assert_eq!(crate::identity::process_is_zombie(pid), Some(true));

        let report = OrphanRegistry::open(&path).unwrap().sweep();
        assert!(report.survivors.is_empty(), "{report:?}");
        assert_eq!(report.stale, 1, "{report:?}");
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 0);
        child.wait().unwrap();
    }

    /// A record that cannot be proven either way is unknown, never gone: it
    /// stays on disk, its ids are denied, and discovery is incomplete. The
    /// child is the test's own; nothing is signalled by the sweep.
    #[tokio::test]
    async fn sweep_counts_an_unprovable_record_as_incomplete_not_gone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let mut child = raw_sleeper();
        let pid = child.id();
        let mut rec = OrphanRecord::for_pid(pid, pid, "no-start-time");
        rec.start_time = None;
        let first = OrphanRegistry::open(&path).unwrap();
        first.record(rec);
        first.flush().await;

        let report = OrphanRegistry::open(&path).unwrap().sweep();
        assert!(report.may_be_alive(), "{report:?}");
        assert_eq!(report.incomplete.len(), 1);
        assert_eq!(report.survivors.len(), 0);
        assert_eq!(report.stale, 0);
        assert!(report.may_be_alive());
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 1);
        assert!(
            child.try_wait().unwrap().is_none(),
            "the sweep signals nothing"
        );
        // Stopped through the test's own handle to its own child.
        child.kill().unwrap();
        child.wait().unwrap();

        // Proof that nothing of it can exist makes such a record stale. The
        // pid is above every system's pid limit; it is only read, never
        // signalled (the sweep has no signal path).
        let gone = u32::try_from(i32::MAX - 7).unwrap();
        let mut rec = OrphanRecord::for_pid(gone, gone, "gone");
        rec.start_time = None;
        let reg = OrphanRegistry::open(dir.path().join("b.json")).unwrap();
        reg.record(rec);
        reg.flush().await;
        let report = OrphanRegistry::open(dir.path().join("b.json"))
            .unwrap()
            .sweep();
        assert!(!report.may_be_alive(), "{report:?}");
        assert_eq!(report.stale, 1);
    }

    /// A registry that parses but has no record list is damaged, not empty.
    #[test]
    fn a_registry_without_its_record_list_is_damaged_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        std::fs::write(&path, b"{}").unwrap();
        let registry = OrphanRegistry::open(&path).unwrap();
        let report = registry.sweep();
        assert!(report.registry_problem.is_some(), "{report:?}");
        assert!(report.may_be_alive());
        assert_eq!(std::fs::read(&path).unwrap(), b"{}", "never written over");
    }

    /// The limit's whole life with a real child of the test: it holds while
    /// the child runs, across rechecks, and lifts once the child exits on its
    /// own (end of input on its stdin). Nothing is signalled.
    #[tokio::test]
    async fn the_limit_holds_while_a_leftover_runs_and_lifts_when_it_exits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id();
        let first = OrphanRegistry::open(&path).unwrap();
        first.record(OrphanRecord::for_pid(pid, pid, "leftover"));
        first.flush().await;

        let registry = OrphanRegistry::open(&path).unwrap();
        assert!(registry.sweep().may_be_alive(), "a survivor at the sweep");
        let again = registry.recheck();
        assert!(again.may_be_alive(), "still running: the limit stays");
        assert_eq!(
            again.running.iter().map(|p| p.pid).collect::<Vec<_>>(),
            [pid]
        );

        // It exits on its own; the test reaps its own child.
        drop(child.stdin.take());
        child.wait().unwrap();
        let after = registry.recheck();
        assert!(!after.may_be_alive(), "{after:?}");
        assert_eq!(registry.inherited().len(), 0);
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 0);
    }

    #[tokio::test]
    async fn sweep_ignores_pid_reuse_start_time_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let me = std::process::id();
        let mut rec = OrphanRecord::for_pid(me, me, "impostor");
        rec.start_time = rec.start_time.map(|t| t + 1_000_000).or(Some(1));

        let first = OrphanRegistry::open(&path).unwrap();
        first.record(rec);
        first.flush().await;

        let second = OrphanRegistry::open(&path).unwrap();
        let report = second.sweep();
        assert_eq!(report.survivors.len(), 0);
        // The record's pid is now this daemon's own: the recorded process
        // cannot be fleetd itself, so it is gone.
        assert_eq!(report.stale, 1, "{report:?}");
        assert!(!report.may_be_alive());
        // Still alive, obviously; and the same check on a *different* live
        // process, so the own-pid guard is not what saved it:
        let mut other = raw_sleeper();
        let opid = other.id();
        let mut rec = OrphanRecord::for_pid(opid, opid, "impostor2");
        rec.start_time = rec.start_time.map(|t| t + 1_000_000).or(Some(1));
        let reg = OrphanRegistry::open(dir.path().join("b.json")).unwrap();
        reg.record(rec);
        reg.flush().await;
        let reg2 = OrphanRegistry::open(dir.path().join("b.json")).unwrap();
        let report = reg2.sweep();
        assert_eq!(report.survivors.len(), 0);
        assert_eq!(report.stale, 1);
        assert!(other.try_wait().unwrap().is_none(), "sleeper must survive");
        other.kill().unwrap();
        other.wait().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_write_is_repeated_and_a_closed_registry_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let reg = OrphanRegistry::open_with(&path, Duration::from_millis(1)).unwrap();
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        // A flush shares a write that began after it was asked for.
        *reg.inner.last_flush.lock().await = (1, true);
        assert!(reg.flush().await && !path.exists());
        std::fs::create_dir(&tmp).unwrap();
        reg.record(OrphanRecord::for_pid(std::process::id(), 0, "x"));
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::remove_dir(&tmp).unwrap();
        // No further change: the registry repeats the write by itself.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(path.exists());
        // After a minute of failures, a new child does not wait for the pause.
        std::fs::create_dir(&tmp).unwrap();
        reg.record(OrphanRecord::for_pid(100_000, 0, "x"));
        tokio::time::sleep(Duration::from_mins(1)).await;
        std::fs::remove_dir(&tmp).unwrap();
        reg.record(OrphanRecord::for_pid(100_001, 0, "x"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let last = std::fs::read(&path).unwrap();
        reg.close();
        reg.remove(std::process::id());
        reg.flush().await;
        assert_eq!(std::fs::read(&path).unwrap(), last);
        // Only a start removes such files, before it reads the list (a link to one here).
        std::fs::remove_file(&path).unwrap();
        for end in ["tmp.1", "json.tmp", "tmp.x", "tmp.+1", "tmp.001", "tmp.0"] {
            std::fs::write(path.with_extension(end), &last).unwrap();
        }
        std::os::unix::fs::symlink("children.tmp.1", &path).unwrap();
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 3);
        let started = OrphanRegistry::in_run_dir(dir.path()).unwrap();
        assert_eq!(started.inherited().len(), 0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 5);
    }

    /// The link gives a temporary file that takes each write and refuses the
    /// sync. Without a runtime each write runs on this thread.
    #[test]
    fn a_list_that_is_not_synced_does_not_replace_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let reg = OrphanRegistry::open(&path).unwrap();
        reg.record(OrphanRecord::for_pid(100_000, 0, "x"));
        let old = std::fs::read(&path).unwrap();
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        std::os::unix::fs::symlink("/dev/null", &tmp).unwrap();
        reg.record(OrphanRecord::for_pid(100_001, 0, "x"));
        assert!(!reg.flush_now());
        assert_eq!(std::fs::read(&path).unwrap(), old);
        std::fs::remove_file(&tmp).unwrap();
        assert!(reg.flush_now());
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 2);
    }

    /// Without a runtime each write runs, and logs, on this thread.
    #[test]
    fn repeated_write_failures_log_the_first_one_and_the_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let reg = OrphanRegistry::open(&path).unwrap();
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        let lines = logged(|| {
            for _ in 0..2 {
                std::fs::create_dir(&tmp).unwrap();
                assert_eq!([reg.flush_now(), reg.flush_now()], [false; 2]);
                std::fs::remove_dir(&tmp).unwrap();
                assert_eq!([reg.flush_now(), reg.flush_now()], [true; 2]);
            }
        });
        let once = [tracing::Level::WARN, tracing::Level::INFO];
        assert_eq!(lines, [once, once].concat());
    }

    #[tokio::test]
    async fn debounced_writes_coalesce_and_remove_persists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let reg = OrphanRegistry::open_with(&path, Duration::from_millis(30)).unwrap();
        for pid in 100_000..100_050 {
            reg.record(OrphanRecord {
                pid,
                pgid: pid,
                start_time: Some(1),
                label: "x".into(),
                program: String::new(),
                spawned_at: 0,
                job_owned: false,
            });
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 50);
        for pid in 100_000..100_050 {
            reg.remove(pid);
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(OrphanRegistry::open(&path).unwrap().inherited().len(), 0);
    }

    /// Each damaged list limits, and it stays as it is.
    #[test]
    fn a_damaged_file_limits_and_is_never_written_over() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let good = OrphanRegistry::open(&path).unwrap();
        good.record(OrphanRecord::for_pid(std::process::id(), 0, "x"));
        let list = std::fs::read(&path).unwrap();
        let cut = list[..list.len() / 2].to_vec();
        for bytes in [Vec::new(), vec![0; list.len()], cut] {
            std::fs::write(&path, &bytes).unwrap();
            let reg = OrphanRegistry::open(&path).unwrap();
            assert_eq!(reg.inherited().len(), 0);
            let report = reg.sweep();
            assert!(report.registry_problem.is_some(), "{bytes:?}");
            assert!(report.may_be_alive(), "{bytes:?}");
            let lines = logged(|| {
                reg.record(OrphanRecord::for_pid(std::process::id(), 0, "x"));
                assert_eq!([reg.flush_now(), reg.flush_now()], [true; 2]);
            });
            assert_eq!(lines, [tracing::Level::WARN]);
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
    }
}

#[cfg(test)]
mod decision_tests {
    //! The leftover decision with fake process state: no process is read,
    //! started or signalled.
    use std::collections::HashMap;

    use super::{Discovery, Incomplete, OrphanRecord, Reads, StartTime, SweepReport, discover};

    #[derive(Default)]
    struct Fake {
        start: HashMap<u32, StartTime>,
        exists: HashMap<u32, Option<bool>>,
        zombie: HashMap<u32, bool>,
        groups: HashMap<u32, Option<Vec<u32>>>,
        /// Successive group listings, used before `groups` while any remain.
        listings: std::cell::RefCell<std::collections::VecDeque<Option<Vec<u32>>>>,
        /// Successive start times per pid, used before `start` while any
        /// remain (a pid that names another process on a later read).
        starts: std::cell::RefCell<HashMap<u32, std::collections::VecDeque<StartTime>>>,
    }

    impl Reads for Fake {
        fn start_time(&self, pid: u32) -> Option<StartTime> {
            if let Some(next) = self
                .starts
                .borrow_mut()
                .get_mut(&pid)
                .and_then(std::collections::VecDeque::pop_front)
            {
                return Some(next);
            }
            self.start.get(&pid).copied()
        }
        fn exists(&self, pid: u32) -> Option<bool> {
            self.exists.get(&pid).copied().unwrap_or(Some(false))
        }
        fn zombie(&self, pid: u32) -> Option<bool> {
            self.zombie
                .get(&pid)
                .copied()
                .or(self.start.get(&pid).map(|_| false))
        }
        fn group_members(&self, pgid: u32) -> Option<Vec<u32>> {
            if let Some(listing) = self.listings.borrow_mut().pop_front() {
                return listing;
            }
            self.groups.get(&pgid).cloned().unwrap_or(Some(Vec::new()))
        }
    }

    fn record(start: Option<StartTime>) -> OrphanRecord {
        OrphanRecord {
            pid: 500,
            pgid: 500,
            start_time: start,
            label: "agent".into(),
            program: "agent".into(),
            spawned_at: 0,
            job_owned: false,
        }
    }

    #[test]
    fn a_running_leader_with_its_start_time_is_a_survivor() {
        let mut os = Fake::default();
        os.start.insert(500, 7);
        os.exists.insert(500, Some(true));
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Survivor(vec![(500, 7)])
        );
    }

    #[test]
    fn a_pid_reused_by_another_process_is_gone_for_the_record() {
        let mut os = Fake::default();
        os.start.insert(500, 9);
        os.exists.insert(500, Some(true));
        assert_eq!(discover(&record(Some(7)), &os), Discovery::Stale);
    }

    #[test]
    fn a_leader_and_group_proven_gone_are_gone() {
        assert_eq!(
            discover(&record(Some(7)), &Fake::default()),
            Discovery::Stale
        );
        assert_eq!(discover(&record(None), &Fake::default()), Discovery::Stale);
    }

    #[test]
    fn sweep_proves_only_exact_gone_identities_beside_a_survivor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let registry = super::OrphanRegistry::open(&path).unwrap();
        registry.record(record(Some(7)));
        registry.record(OrphanRecord {
            pid: 501,
            pgid: 501,
            ..record(Some(8))
        });
        registry.record(OrphanRecord {
            pid: 502,
            pgid: 502,
            ..record(None)
        });
        registry.flush_now();
        let registry = super::OrphanRegistry::open(&path).unwrap();
        let mut os = Fake::default();
        os.start.insert(501, 8);
        os.exists.insert(501, Some(true));
        let report = registry.check_with(false, &os);
        assert!(report.may_be_alive());
        assert_eq!(report.survivors[0].pid, 501);
        assert_eq!(report.gone, [(500, 7)].into_iter().collect());
    }

    #[test]
    fn sweep_keeps_exact_cessation_proof_across_registry_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("children.json");
        let registry = super::OrphanRegistry::open(&path).unwrap();
        registry.record(record(Some(7)));
        registry.flush_now();

        let registry = super::OrphanRegistry::open(&path).unwrap();
        let report = registry.check_with(false, &Fake::default());
        assert_eq!(report.gone, [(500, 7)].into_iter().collect());
        assert!(!report.may_be_alive());
        assert_eq!(registry.inherited(), []);

        let registry = super::OrphanRegistry::open(&path).unwrap();
        let mut reused = Fake::default();
        reused.start.insert(500, 8);
        reused.exists.insert(500, Some(true));
        let report = registry.check_with(false, &reused);
        assert_eq!(report.gone, [(500, 7)].into_iter().collect());
        assert!(!report.may_be_alive());
        registry.acknowledge_gone(&report.gone);
        let registry = super::OrphanRegistry::open(&path).unwrap();
        assert_eq!(
            registry.check_with(false, &reused).gone,
            std::collections::HashSet::new()
        );
    }

    #[test]
    fn a_running_member_of_a_gone_leaders_group_is_a_survivor() {
        let mut os = Fake::default();
        os.groups.insert(500, Some(vec![501]));
        os.start.insert(501, 8);
        os.exists.insert(501, Some(true));
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Survivor(vec![(501, 8)])
        );
    }

    #[test]
    fn what_cannot_be_read_is_unknown_never_gone() {
        // The leader exists, but its start time cannot be read.
        let mut os = Fake::default();
        os.exists.insert(500, Some(true));
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
        // Its existence cannot be read at all.
        let mut os = Fake::default();
        os.exists.insert(500, None);
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
        // The group cannot be listed.
        let mut os = Fake::default();
        os.groups.insert(500, None);
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
        // A member exists but cannot be read.
        let mut os = Fake::default();
        os.groups.insert(500, Some(vec![501]));
        os.exists.insert(501, Some(true));
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
        // No start time recorded, and the pid still names a process.
        let mut os = Fake::default();
        os.exists.insert(500, Some(true));
        assert!(matches!(
            discover(&record(None), &os),
            Discovery::Unknown(..)
        ));
    }

    /// A member that joins the group while the others are read was never
    /// checked: the group is not proven gone.
    #[test]
    fn a_member_that_appears_during_the_check_is_unknown_not_gone() {
        let mut os = Fake::default();
        os.start.insert(701, 8);
        os.exists.insert(701, Some(true));
        os.listings
            .borrow_mut()
            .extend([Some(Vec::new()), Some(vec![701])]);
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
        // The same group, stable across both listings: proven gone.
        let os = Fake::default();
        os.listings
            .borrow_mut()
            .extend([Some(Vec::new()), Some(Vec::new())]);
        assert_eq!(discover(&record(Some(7)), &os), Discovery::Stale);
    }

    /// What ended in the check may have started the worker 702 behind the lists.
    #[test]
    fn a_process_that_ends_during_the_check_proves_nothing() {
        // The leader ends, a member ends, or the second list names one that is gone.
        for (ran, lists) in [
            (500, [vec![], vec![]]),
            (701, [vec![701], vec![]]),
            (0, [vec![], vec![703]]),
        ] {
            let mut os = Fake::default();
            os.zombie.insert(ran, false);
            os.starts.borrow_mut().insert(ran, [8].into());
            os.listings.borrow_mut().extend(lists.map(Some));
            os.groups.insert(500, Some(vec![702]));
            os.start.insert(702, 8);
            let found = discover(&record(Some(8)), &os);
            assert_eq!(found, Discovery::Survivor(vec![(702, 8)]), "{ran}");
        }
        // The next look is the proof. When each look sees an end, there is none.
        for (start, looks, gone) in [(Some(8), 1, true), (Some(8), 3, false), (None, 1, false)] {
            let mut os = Fake::default();
            os.zombie.insert(701, false);
            os.starts.borrow_mut().insert(701, vec![8; looks].into());
            let lists = std::iter::repeat_n([Some(vec![701]), Some(Vec::new())], looks);
            os.listings.borrow_mut().extend(lists.flatten());
            assert_eq!(discover(&record(start), &os) == Discovery::Stale, gone);
        }
    }

    /// Between the two passes the member's pid came to name another
    /// process: the pair (pid, start time) differs, so nothing is proven.
    #[test]
    fn a_member_pid_reused_between_the_passes_is_unknown_not_gone() {
        let mut os = Fake::default();
        os.exists.insert(701, Some(true));
        os.zombie.insert(701, true); // first pass: an exited member
        os.starts.borrow_mut().insert(701, [8, 9].into());
        os.listings
            .borrow_mut()
            .extend([Some(vec![701]), Some(vec![701])]);
        assert!(matches!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown(..)
        ));
    }

    /// A replacement process (the same pid, another start time) between
    /// the two reads, or a state that cannot be read, is never listed as
    /// running: the record cannot be confirmed either way.
    #[test]
    fn a_replacement_process_or_an_unreadable_state_is_not_still_running() {
        // The leader's pid names another process on the second read.
        let mut os = Fake::default();
        os.exists.insert(500, Some(true));
        os.zombie.insert(500, false);
        os.starts.borrow_mut().insert(500, [7, 9].into());
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown("the leader changed during the check")
        );
        // A running member's pid names another process in the second pass.
        let mut os = Fake::default();
        os.exists.insert(501, Some(true));
        os.zombie.insert(501, false);
        os.starts.borrow_mut().insert(501, [8, 9].into());
        os.listings
            .borrow_mut()
            .extend([Some(vec![501]), Some(vec![501])]);
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown("its group's members cannot be read")
        );
        // The leader's identity matches, but its state cannot be read.
        let mut os = Fake::default();
        os.exists.insert(500, Some(true));
        os.starts.borrow_mut().insert(500, [7].into());
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown("the leader's state cannot be read")
        );
        // A member's identity matches, but its state cannot be read.
        let mut os = Fake::default();
        os.exists.insert(501, Some(true));
        os.starts.borrow_mut().insert(501, [8].into());
        os.listings.borrow_mut().extend([Some(vec![501])]);
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Unknown("its group's members cannot be read")
        );
        // The same identities in both reads: a survivor.
        let mut os = Fake::default();
        os.start.insert(500, 7);
        os.start.insert(501, 8);
        os.exists.insert(500, Some(true));
        os.exists.insert(501, Some(true));
        os.groups.insert(500, Some(vec![501]));
        assert_eq!(
            discover(&record(Some(7)), &os),
            Discovery::Survivor(vec![(500, 7), (501, 8)])
        );
    }

    /// Without a recorded start time, one empty listing is not proof: the
    /// group must stay empty across both passes.
    #[test]
    fn a_record_without_a_start_time_needs_the_two_pass_proof() {
        let mut os = Fake::default();
        os.start.insert(702, 3);
        os.exists.insert(702, Some(true));
        os.listings
            .borrow_mut()
            .extend([Some(Vec::new()), Some(vec![702])]);
        assert!(matches!(
            discover(&record(None), &os),
            Discovery::Unknown(..)
        ));
        let os = Fake::default();
        os.listings
            .borrow_mut()
            .extend([Some(Vec::new()), Some(Vec::new())]);
        assert_eq!(discover(&record(None), &os), Discovery::Stale);
    }

    /// A record whose pid is now fleetd's own is gone (it cannot be fleetd
    /// itself); one whose group is fleetd's own proves nothing.
    #[cfg(unix)]
    #[test]
    fn a_record_with_fleetds_own_pid_is_gone_and_its_own_group_is_unknown() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        let me = std::process::id();
        let own_group =
            u32::try_from(rustix::process::getpgrp().as_raw_nonzero().get()).expect("a group id");
        let first = super::OrphanRegistry::open(&path).expect("open");
        first.record(OrphanRecord {
            pid: me,
            pgid: me,
            ..record(Some(7))
        });
        first.flush_now();
        let registry = super::OrphanRegistry::open(&path).expect("reopen");
        let report = registry.check_with(false, &Fake::default());
        assert!(!report.may_be_alive(), "{report:?}");
        assert_eq!(report.stale, 1);

        let path = dir.path().join("group.json");
        let first = super::OrphanRegistry::open(&path).expect("open");
        first.record(OrphanRecord {
            pid: 4242,
            pgid: own_group,
            ..record(Some(7))
        });
        first.flush_now();
        let registry = super::OrphanRegistry::open(&path).expect("reopen");
        let report = registry.check_with(false, &Fake::default());
        assert_eq!(report.incomplete.len(), 1, "{report:?}");
    }

    #[test]
    fn a_zombie_only_record_is_gone() {
        let mut os = Fake::default();
        os.start.insert(500, 7);
        os.exists.insert(500, Some(true));
        os.zombie.insert(500, true);
        assert_eq!(discover(&record(Some(7)), &os), Discovery::Stale);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_stat_read_racing_a_reap_does_not_hide_a_zombie_only_record() {
        let proc_dir = tempfile::tempdir().unwrap();
        for pid in [500, 501] {
            std::fs::create_dir(proc_dir.path().join(pid.to_string())).unwrap();
        }
        std::fs::write(proc_dir.path().join("500/stat"), "500 (leader) Z 1 500 1").unwrap();

        let mut os = Fake::default();
        os.start.insert(500, 7);
        os.zombie.insert(500, true);
        let unknown = Discovery::Unknown("its group's members cannot be read");
        for (pgrp, expected) in [("-1", Discovery::Stale), ("bad", unknown)] {
            std::fs::write(
                proc_dir.path().join("501/stat"),
                format!("501 (other) Z 0 {pgrp} -1"),
            )
            .unwrap();
            let listing = crate::identity::group_members_in(500, proc_dir.path());
            os.groups.insert(500, listing);
            assert_eq!(discover(&record(Some(7)), &os), expected);
        }
    }

    #[test]
    fn the_limit_holds_while_anything_may_be_alive() {
        assert!(!SweepReport::default().may_be_alive(), "all gone");
        let survivor = SweepReport {
            survivors: vec![record(Some(7))],
            ..SweepReport::default()
        };
        assert!(survivor.may_be_alive());
        let unknown = SweepReport {
            incomplete: vec![Incomplete {
                record: record(None),
                why: "no recorded start time",
            }],
            ..SweepReport::default()
        };
        assert!(unknown.may_be_alive());
        let damaged = SweepReport {
            registry_problem: Some("it cannot be parsed".into()),
            ..SweepReport::default()
        };
        assert!(damaged.may_be_alive());
    }

    /// Reads that flush the registry in the middle of a scan, as a
    /// concurrent spawn or reap would, and look at the file right then.
    struct FlushMidScan {
        inner: Fake,
        registry: super::OrphanRegistry,
        seen_during_scan: std::cell::RefCell<Vec<usize>>,
    }

    impl Reads for FlushMidScan {
        fn start_time(&self, pid: u32) -> Option<StartTime> {
            self.registry.flush_now();
            let on_disk = super::OrphanRegistry::open(self.registry.path())
                .expect("reopen")
                .inherited()
                .len();
            self.seen_during_scan.borrow_mut().push(on_disk);
            self.inner.start_time(pid)
        }
        fn exists(&self, pid: u32) -> Option<bool> {
            self.inner.exists(pid)
        }
        fn zombie(&self, pid: u32) -> Option<bool> {
            self.inner.zombie(pid)
        }
        fn group_members(&self, pgid: u32) -> Option<Vec<u32>> {
            self.inner.group_members(pgid)
        }
    }

    /// The file never loses a record while a check runs, and a check that
    /// changes nothing writes nothing.
    #[test]
    fn a_check_keeps_the_last_complete_set_on_disk_and_writes_only_changes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        let first = super::OrphanRegistry::open(&path).expect("open");
        first.record(record(Some(7)));
        first.flush_now();
        let registry = super::OrphanRegistry::open(&path).expect("reopen");
        assert_eq!(registry.inherited().len(), 1);

        let mut fake = Fake::default();
        fake.start.insert(500, 7);
        fake.exists.insert(500, Some(true));
        let os = FlushMidScan {
            inner: fake,
            registry: registry.clone(),
            seen_during_scan: std::cell::RefCell::default(),
        };
        let report = registry.check_with(false, &os);
        assert!(report.may_be_alive());
        assert!(
            os.seen_during_scan.borrow().iter().all(|&n| n == 1),
            "a flush during the scan wrote {:?} records",
            os.seen_during_scan.borrow()
        );

        // Unchanged set: the file is not rewritten.
        let marker = std::fs::read_to_string(&path).expect("read") + "\n";
        std::fs::write(&path, &marker).expect("mark");
        let mut fake = Fake::default();
        fake.start.insert(500, 7);
        fake.exists.insert(500, Some(true));
        registry.check_with(false, &fake);
        assert_eq!(std::fs::read_to_string(&path).expect("read"), marker);

        // Proven gone: the set changes, and so does the file.
        registry.check_with(false, &Fake::default());
        assert_eq!(
            super::OrphanRegistry::open(&path)
                .expect("open")
                .inherited()
                .len(),
            0
        );
    }

    #[test]
    fn stale_deregister_token_does_not_erase_newer_record_for_same_pid() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        let reg = super::OrphanRegistry::open(&path).expect("open");
        let old = reg.record_with_token(record(Some(10)));
        let new = reg.record_with_token(OrphanRecord {
            label: "newer".into(),
            ..record(Some(20))
        });
        assert!(!reg.remove_with_token(500, old));
        reg.flush_now();
        let kept = super::OrphanRegistry::open(&path)
            .expect("reopen")
            .inherited();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].label, "newer");
        assert!(reg.remove_with_token(500, new));
        assert_eq!(reg.live_len(), 0);
    }

    #[test]
    fn untracked_record_and_remove_leave_tracked_entries_intact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        let reg = super::OrphanRegistry::open(&path).expect("open");
        let tracked = reg.record_with_token(OrphanRecord {
            label: "tracked".into(),
            ..record(Some(10))
        });
        let other = reg.record_with_token(OrphanRecord {
            pid: 501,
            pgid: 501,
            label: "other".into(),
            ..record(Some(11))
        });
        reg.record(OrphanRecord {
            label: "untracked".into(),
            ..record(Some(20))
        });
        reg.remove(500);
        assert!(!reg.remove_with_token(500, other));
        reg.flush_now();
        let kept = super::OrphanRegistry::open(&path)
            .expect("reopen")
            .inherited();
        assert_eq!(kept.len(), 2);
        let row = kept.iter().find(|r| r.pid == 500).expect("pid 500");
        assert_eq!((row.label.as_str(), row.start_time), ("tracked", Some(10)));

        assert!(reg.remove_with_token(500, tracked));
        assert!(!reg.remove_with_token(500, tracked));
        reg.record(OrphanRecord {
            label: "plain".into(),
            ..record(Some(30))
        });
        reg.record(OrphanRecord {
            label: "plain-next".into(),
            ..record(Some(31))
        });
        reg.flush_now();
        let kept = super::OrphanRegistry::open(&path)
            .expect("reopen")
            .inherited();
        let row = kept.iter().find(|r| r.pid == 500).expect("plain pid 500");
        assert_eq!(row.label, "plain-next");
        reg.remove(500);
        assert_eq!(reg.live_len(), 1);
        assert!(reg.remove_with_token(501, other));
        assert_eq!(reg.live_len(), 0);
    }

    #[test]
    fn legacy_json_defaults_job_owned_false_and_keeps_unknown_without_group_listing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        std::fs::write(
            &path,
            br#"{"version":1,"children":[{"pid":500,"pgid":500,"start_time":7,"label":"legacy","program":"agent","spawned_at":1}]}"#,
        )
        .expect("write legacy json");
        let reg = super::OrphanRegistry::open(&path).expect("open");
        let inherited = reg.inherited();
        assert_eq!(inherited.len(), 1);
        assert!(!inherited[0].job_owned);

        let mut os = Fake::default();
        os.groups.insert(500, None);
        let report = reg.check_with(false, &os);
        assert!(report.may_be_alive());
        assert_eq!(report.incomplete.len(), 1);
        assert_eq!(report.stale, 0);

        let out_path = dir.path().join("out.json");
        let out = super::OrphanRegistry::open(&out_path).expect("open out");
        out.record(record(Some(7)));
        out.flush_now();
        let raw = std::fs::read_to_string(&out_path).expect("read out");
        assert!(!raw.contains("job_owned"), "unexpected field in {raw}");
    }

    #[test]
    fn job_owned_record_classifies_leader_cessation_without_group_listing() {
        let mut os = Fake::default();
        os.groups.insert(500, None);
        let owned = |start| OrphanRecord {
            job_owned: true,
            ..record(start)
        };
        assert_eq!(discover(&owned(Some(7)), &os), Discovery::Stale);
        assert_eq!(discover(&owned(None), &os), Discovery::Stale);

        let mut alive = Fake::default();
        alive.groups.insert(500, None);
        alive.start.insert(500, 7);
        alive.exists.insert(500, Some(true));
        assert_eq!(
            discover(&owned(Some(7)), &alive),
            Discovery::Survivor(vec![(500, 7)])
        );
        assert!(matches!(
            discover(&owned(None), &alive),
            Discovery::Unknown("no recorded start time")
        ));

        let mut reused = Fake::default();
        reused.groups.insert(500, None);
        reused.start.insert(500, 9);
        reused.exists.insert(500, Some(true));
        assert_eq!(discover(&owned(Some(7)), &reused), Discovery::Stale);

        let mut unreadable = Fake::default();
        unreadable.groups.insert(500, None);
        unreadable.exists.insert(500, None);
        assert_eq!(
            discover(&owned(Some(7)), &unreadable),
            Discovery::Unknown("the leader's state cannot be read")
        );
    }

    #[test]
    fn token_from_another_or_reopened_registry_cannot_remove_live_entry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (path_a, path_b) = (dir.path().join("a.json"), dir.path().join("b.json"));
        let reg_a = super::OrphanRegistry::open(&path_a).expect("open a");
        let reg_b = super::OrphanRegistry::open(&path_b).expect("open b");
        let reg_a2 = super::OrphanRegistry::open(&path_a).expect("reopen a");
        let tok_a = reg_a.record_with_token(record(Some(10)));
        let tok_b = reg_b.record_with_token(record(Some(10)));
        let tok_a2 = reg_a2.record_with_token(record(Some(10)));
        assert_ne!(tok_a, tok_b);
        assert_ne!(tok_a, tok_a2);
        assert!(!reg_b.remove_with_token(500, tok_a));
        assert!(!reg_a2.remove_with_token(500, tok_a));
        assert_eq!((reg_b.live_len(), reg_a2.live_len()), (1, 1));
        assert!(reg_b.remove_with_token(500, tok_b));
        assert!(reg_a2.remove_with_token(500, tok_a2));
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_load_clears_job_owned_and_retains_surviving_group_member() {
        let (leader, child) = (u32::MAX - 2, u32::MAX - 1);
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("children.json");
        std::fs::write(
            &path,
            format!(
                r#"{{"version":1,"children":[{{"pid":{leader},"pgid":{leader},"start_time":7,"label":"a","program":"p","spawned_at":1,"job_owned":true}}]}}"#
            ),
        )
        .expect("write");
        let reg = super::OrphanRegistry::open(&path).expect("open");
        let inherited = reg.inherited();
        assert_eq!(inherited.len(), 1);
        assert!(!inherited[0].job_owned);
        let mut os = Fake::default();
        os.groups.insert(leader, Some(vec![child]));
        os.start.insert(child, 8);
        os.exists.insert(child, Some(true));
        let report = reg.check_with(false, &os);
        assert_eq!((report.survivors.len(), report.stale), (1, 0));
    }
}
