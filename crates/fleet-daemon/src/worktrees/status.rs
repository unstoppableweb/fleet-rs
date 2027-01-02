//! Status tracking: mirror watchers, the status-result consumer, and the
//! cheap per-mirror ahead/behind refresh.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::model::{WorktreeOrigin, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, Timestamp, WorktreeId};
use fleet_git::attach;
use fleet_git::{DiffBase, GitCall, GitError, Priority, Roots};
use fleet_git::{StatusUpdate, WatchEvent, worktree};
use fleet_protocol::event::EventBody;
use tokio::sync::{SemaphorePermit, mpsc, watch};

use super::base_poll::{BaseProbe, RefFiles};
use super::resume::Scope;
use super::{AbortOnDrop, Inner, Watch, snapshot};
use crate::bus::{Delivery, Subscription};
use crate::watch_source::{StartedWatch, WatchHandle};
use fleet_core::model::Project;

/// How long boot, a create or an attach waits for its watchers to come up
/// before going on without them: one deadline for a whole batch, not one per
/// watcher. Setting an OS watch up, and proving it live, can take tens of
/// seconds when the machine's file-event service is saturated (22-30 s
/// measured); the start then finishes in the background (it may take up to
/// `fleet_git::WatchConfig::probe_wait`, 30 s, to prove the stream) and the
/// watcher rescans what it may have missed.
const WATCH_START_WAIT: Duration = Duration::from_secs(2);

/// Bound Git's per-ref bitmap work when a repository tracks many distinct bases.
const MAX_AHEAD_BASES: usize = 16;

/// One branch's upstream and project-base tracking values from a single
/// repository-wide `for-each-ref` pass.
#[derive(Debug, Clone)]
struct BranchTracking {
    ahead: u32,
    behind: u32,
    head: CompactString,
    ahead_by_base: HashMap<CompactString, Option<u32>>,
}

/// Tracking for every local branch plus the project base selected from refs.
#[derive(Debug, Default)]
struct TrackingScan {
    bases: HashMap<CompactString, Option<DiffBase>>,
    base_refs: HashMap<CompactString, Option<CompactString>>,
    branches: HashMap<CompactString, BranchTracking>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum TrackingScope {
    Owned(ProjectId),
    Attached { common: PathBuf },
}

/// How many watchers are being set up at once. Each blocks a thread for as
/// long as the OS takes, and a daemon with hundreds of projects must not ask
/// the file-event service for hundreds of streams at the same moment.
pub(super) const WATCH_START_CONCURRENCY: usize = 8;

/// How many watchers a create, an attach or an attach's re-resolve may set up at
/// once, apart from boot's batch: a user waiting for a new worktree must not
/// queue behind hundreds of boot starts for a slot.
pub(super) const INTERACTIVE_WATCH_CONCURRENCY: usize = 4;

/// Who asks for a watcher to be started; decides which slots it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WatchUrgency {
    /// Boot (and the re-resolve of attached rows): a batch of any size.
    Boot,
    /// A create or an attach: one watcher somebody is waiting for.
    Interactive,
}

/// A watcher whose start is in flight.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum WatchKey {
    /// The mirror watcher of a project.
    Project(ProjectId),
    /// The watcher of a user repository (its common dir).
    Repo(PathBuf),
}

/// Something to watch.
#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "transient watcher setup batches keep Project inline to avoid an allocation per watcher"
)]
pub(super) enum WatchTarget {
    /// A project's mirror.
    Project(Project),
    /// A user repository, by its common dir.
    Repo(PathBuf),
}

impl WatchTarget {
    fn key(&self) -> WatchKey {
        match self {
            Self::Project(p) => WatchKey::Project(p.id),
            Self::Repo(c) => WatchKey::Repo(c.clone()),
        }
    }

    /// The worktrees a late watcher has to catch up on.
    fn scope(&self) -> Scope {
        match self {
            Self::Project(p) => Scope::Project(p.id),
            Self::Repo(c) => Scope::Repo(c.clone()),
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Project(p) => format!("mirror of project {}", p.id),
            Self::Repo(c) => format!("repository {}", c.display()),
        }
    }
}

/// Whether the caller starts a watcher or finds one being started.
enum StartSlot {
    /// This caller starts it; `send_replace(true)` when it is up (or failed).
    First(watch::Sender<bool>),
    /// Someone else is starting it.
    InFlight(watch::Receiver<bool>),
}

/// A start a batch waits for.
struct Awaiting {
    done: watch::Receiver<bool>,
    /// Set by the batch if it stops waiting; the start then catches up when it
    /// finishes. `None` when someone else's start is waited for (theirs to
    /// settle).
    given_up: Option<Arc<AtomicBool>>,
    scope: Scope,
    label: String,
}

/// Where a watcher's start-up probe writes: under `$FLEET_HOME/run`, never in
/// a user's repository.
fn control_dir(run_dir: &Path, key: &WatchKey) -> PathBuf {
    run_dir.join(PROBE_DIRS).join(control_leaf(key))
}

/// Where all the control directories live, under the run directory.
const PROBE_DIRS: &str = "watch-probe";

/// The name of a watcher's control directory.
fn control_leaf(key: &WatchKey) -> String {
    use sha2::{Digest as _, Sha256};
    match key {
        WatchKey::Project(id) => id.to_string(),
        WatchKey::Repo(common) => {
            let digest = Sha256::digest(common.as_os_str().as_encoded_bytes());
            data_encoding::HEXLOWER.encode(&digest[..8])
        }
    }
}

/// Git's format language closes an atom on `)`. Only embed a branch name in
/// `%(ahead-behind:<ref>)` when it cannot change that syntax; unusual but valid
/// ref names still get a base OID and use the conservative invalidation path.
fn atom_safe_branch(branch: &str) -> bool {
    !branch.is_empty()
        && branch
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-'))
}

fn tracking_choices(
    mut defaults: Vec<CompactString>,
    mut tracked: Vec<CompactString>,
) -> Vec<CompactString> {
    defaults.sort();
    defaults.dedup();
    tracked.sort();
    tracked.dedup();
    tracked.retain(|choice| defaults.binary_search(choice).is_err());
    defaults.extend(tracked);
    defaults
}

fn tracking_format(
    default_branches: &[CompactString],
    ahead_refs: &HashMap<CompactString, CompactString>,
) -> String {
    let mut format = String::from(
        "--format=%(refname)%00%(upstream)%00%(upstream:track,nobracket)%00%(objectname)",
    );
    for reference in ahead_columns(default_branches, ahead_refs) {
        format.push_str("%00%(ahead-behind:");
        format.push_str(reference);
        format.push(')');
    }
    format
}

fn usable_ahead_refs(
    default_branches: &[CompactString],
    selected: &HashMap<CompactString, Option<CompactString>>,
) -> HashMap<CompactString, CompactString> {
    let mut refs = HashSet::new();
    let mut choices = HashMap::new();
    for branch in default_branches {
        let Some(reference) = selected.get(branch).and_then(Option::as_ref) else {
            continue;
        };
        if !atom_safe_branch(reference)
            || (!refs.contains(reference) && refs.len() == MAX_AHEAD_BASES)
        {
            continue;
        }
        refs.insert(reference);
        choices.insert(branch.clone(), reference.clone());
    }
    choices
}

fn ahead_columns<'a>(
    choices: &[CompactString],
    refs: &'a HashMap<CompactString, CompactString>,
) -> Vec<&'a CompactString> {
    let mut seen = HashSet::new();
    choices
        .iter()
        .filter_map(|choice| refs.get(choice))
        .filter(|reference| seen.insert(*reference))
        .collect()
}

fn parse_git_version_supports_ahead_behind(version: &str) -> bool {
    let Some(version) = version.split_whitespace().nth(2) else {
        return false;
    };
    let mut parts = version.split('.');
    let Some(major) = parts.next().and_then(|part| part.parse::<u32>().ok()) else {
        return false;
    };
    let Some(minor) = parts.next().and_then(|part| part.parse::<u32>().ok()) else {
        return false;
    };
    (major, minor) >= (2, 41)
}

fn parse_tracking_scan(
    output: &[u8],
    default_branches: &[CompactString],
    ahead_refs: &HashMap<CompactString, CompactString>,
) -> Result<TrackingScan, GitError> {
    let columns = ahead_columns(default_branches, ahead_refs);
    let width = 4 + columns.len();
    let mut records = Vec::new();
    for line in output
        .split(|&byte| byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
        .filter(|line| !line.is_empty())
    {
        let fields: Vec<&[u8]> = line.split(|&byte| byte == 0).collect();
        if fields.len() != width || !fleet_git::parse::is_full_oid(fields[3]) {
            return Err(malformed_tracking(line));
        }
        records.push(fields);
    }

    let refs: HashMap<&[u8], &[u8]> = records
        .iter()
        .map(|fields| (fields[0], fields[3]))
        .collect();
    let selected: HashMap<CompactString, Option<(CompactString, DiffBase)>> = default_branches
        .iter()
        .map(|choice| {
            let base = base_candidates(choice)
                .into_iter()
                .flatten()
                .find_map(|reference| {
                    refs.get(reference.as_bytes()).map(|oid| {
                        let display = if choice.starts_with("refs/") {
                            choice.clone()
                        } else {
                            CompactString::from(
                                reference
                                    .strip_prefix("refs/remotes/")
                                    .or_else(|| reference.strip_prefix("refs/heads/"))
                                    .unwrap_or(reference.as_str()),
                            )
                        };
                        (
                            reference,
                            DiffBase {
                                reference: display,
                                oid: compact(oid),
                            },
                        )
                    })
                });
            (choice.clone(), base)
        })
        .collect();
    let mut bases: HashMap<_, _> = selected
        .iter()
        .map(|(branch, selected)| {
            (
                branch.clone(),
                selected.as_ref().map(|(_, base)| base.clone()),
            )
        })
        .collect();
    let mut base_refs: HashMap<_, _> = selected
        .iter()
        .map(|(branch, selected)| {
            (
                branch.clone(),
                selected.as_ref().map(|(reference, _)| reference.clone()),
            )
        })
        .collect();
    // A create during the tracking await can record the canonical selected
    // ref even when this pass requested only the project's short default.
    for (reference, base) in selected.values().flatten() {
        bases.entry(reference.clone()).or_insert_with(|| {
            Some(DiffBase {
                reference: reference.clone(),
                oid: base.oid.clone(),
            })
        });
        base_refs
            .entry(reference.clone())
            .or_insert_with(|| Some(reference.clone()));
    }
    let ref_indexes: HashMap<_, _> = columns
        .into_iter()
        .enumerate()
        .map(|(index, reference)| (reference, 4 + index))
        .collect();
    let ahead_indexes: HashMap<_, _> = ahead_refs
        .iter()
        .filter_map(|(choice, reference)| {
            ref_indexes
                .get(reference)
                .map(|index| (choice.clone(), *index))
        })
        .collect();
    let mut branches = HashMap::new();
    for fields in &records {
        let Some(branch) = fields[0].strip_prefix(b"refs/heads/") else {
            continue;
        };
        let (ahead, behind, _) =
            parse_upstream_track(fields[2]).ok_or_else(|| malformed_tracking(fields[0]))?;
        let ahead_by_base = ahead_indexes
            .keys()
            .map(|default_branch| {
                let ahead = ahead_indexes
                    .get(default_branch)
                    .filter(|_| {
                        ahead_refs.get(default_branch)
                            == selected
                                .get(default_branch)
                                .and_then(Option::as_ref)
                                .map(|v| &v.0)
                    })
                    .and_then(|index| parse_ahead_behind(fields[*index]));
                (default_branch.clone(), ahead)
            })
            .collect();
        branches.insert(
            compact(branch),
            BranchTracking {
                ahead,
                behind,
                head: compact(fields[3]),
                ahead_by_base,
            },
        );
    }

    Ok(TrackingScan {
        bases,
        base_refs,
        branches,
    })
}

/// Full refs are exact; short names preserve the project-default ordering.
pub(super) fn base_candidates(choice: &str) -> [Option<CompactString>; 2] {
    if choice.starts_with("refs/") {
        [Some(CompactString::from(choice)), None]
    } else {
        [
            Some(CompactString::from(format!("refs/remotes/origin/{choice}"))),
            Some(CompactString::from(format!("refs/heads/{choice}"))),
        ]
    }
}

fn comparison_choice<'a>(
    entry: &super::index::Entry,
    default: &'a CompactString,
    scan: &'a TrackingScan,
) -> Option<&'a CompactString> {
    match entry.row.base_branch.as_ref() {
        Some(choice) => {
            scan.bases.get_key_value(choice).map(
                |(choice, base)| {
                    if base.is_some() { choice } else { default }
                },
            )
        }
        None => Some(default),
    }
}

fn comparison_transitions<'a>(
    comparisons: impl IntoIterator<Item = (&'a DiffBase, &'a DiffBase)>,
) -> Vec<(CompactString, CompactString)> {
    comparisons
        .into_iter()
        .filter(|(old, new)| old.reference == new.reference && old.oid != new.oid)
        .map(|(old, new)| (&old.oid, &new.oid))
        .collect::<HashSet<_>>()
        .into_iter()
        .map(|(old, new)| (old.clone(), new.clone()))
        .collect()
}

/// Only comparisons with reusable provenance and an unchanged queried ahead
/// count can benefit from an ancestry proof. Choices outside the atom cap skip it.
fn promotion_transition<'a>(
    entry: &'a super::index::Entry,
    scan: &'a TrackingScan,
    choice: &CompactString,
) -> Option<(&'a DiffBase, &'a DiffBase)> {
    let new = scan.bases.get(choice)?.as_ref()?;
    let ahead = entry.base_ahead.as_ref()?;
    let status = entry.status.as_ref()?;
    let branch = status.branch.as_deref()?;
    let tracking = scan.branches.get(branch)?;
    let new_ahead = tracking.ahead_by_base.get(choice).copied().flatten()?;
    let cache = entry.diff_cache.committed.as_ref()?;
    (cache.reusable
        && cache.base.as_ref() == Some(&ahead.base)
        && cache.head == ahead.head
        && tracking.head == ahead.head
        && ahead.base.reference == new.reference
        && ahead.branch == branch
        && status.diff.is_some()
        && status.head.as_deref() == Some(ahead.head.as_str())
        && new_ahead == ahead.ahead)
        .then_some((&ahead.base, new))
}

fn tracked_local_probe(
    choice: &CompactString,
    scan: &TrackingScan,
) -> Option<(CompactString, Option<CompactString>)> {
    let selected = scan.base_refs.get(choice)?.as_ref();
    if selected.is_some_and(|reference| !reference.starts_with("refs/heads/")) {
        return None;
    }
    let reference = if choice.starts_with("refs/heads/") {
        choice.clone()
    } else if choice.starts_with("refs/") {
        return None;
    } else {
        CompactString::from(format!("refs/heads/{choice}"))
    };
    let oid = scan
        .bases
        .get(choice)
        .and_then(Option::as_ref)
        .map(|base| base.oid.clone());
    Some((reference, oid))
}

/// Remote and packed-ref notifications already refresh shared tracking.
/// Other named refs only participate while an explicit choice depends on them.
pub(super) fn tracked_dependency<'a>(
    choice: &'a CompactString,
    probe: Option<&'a (CompactString, Option<CompactString>)>,
) -> Option<&'a CompactString> {
    if choice.starts_with("refs/") && !choice.starts_with("refs/remotes/") {
        Some(choice)
    } else {
        probe.map(|(reference, _)| reference)
    }
}

fn parse_upstream_track(value: &[u8]) -> Option<(u32, u32, bool)> {
    if value.is_empty() {
        return Some((0, 0, false));
    }
    if value == b"gone" {
        return Some((0, 0, true));
    }
    let (mut ahead, mut behind) = (0, 0);
    for part in value.split(|&byte| byte == b',') {
        let part = part.trim_ascii();
        if let Some(count) = part.strip_prefix(b"ahead ") {
            ahead = parse_u32(count)?;
        } else {
            behind = parse_u32(part.strip_prefix(b"behind ")?)?;
        }
    }
    Some((ahead, behind, false))
}

fn parse_ahead_behind(value: &[u8]) -> Option<u32> {
    let value = std::str::from_utf8(value).ok()?;
    let mut counts = value.split_ascii_whitespace();
    let ahead = counts.next()?.parse().ok()?;
    counts.next()?.parse::<u32>().ok()?;
    counts.next().is_none().then_some(ahead)
}

fn parse_u32(value: &[u8]) -> Option<u32> {
    std::str::from_utf8(value).ok()?.parse().ok()
}

fn compact(value: &[u8]) -> CompactString {
    CompactString::from(String::from_utf8_lossy(value).as_ref())
}

fn malformed_tracking(line: &[u8]) -> GitError {
    fleet_git::parse::ParseError::Malformed {
        what: "git for-each-ref tracking",
        detail: String::from_utf8_lossy(line).chars().take(120).collect(),
    }
    .into()
}

impl Inner {
    /// Starts the watcher of `project` unless one is running (or starting).
    /// See [`Inner::ensure_watchers`].
    pub(super) async fn ensure_watcher(self: &Arc<Self>, project: &Project) {
        self.ensure_watchers(
            vec![WatchTarget::Project(project.clone())],
            WatchUrgency::Interactive,
        )
        .await;
    }

    /// Starts the watcher of the user repository `common` unless one runs (or
    /// is starting). See [`Inner::ensure_watchers`].
    pub(super) async fn ensure_repo_watcher(self: &Arc<Self>, common: &Path) {
        self.ensure_watchers(
            vec![WatchTarget::Repo(common.to_owned())],
            WatchUrgency::Interactive,
        )
        .await;
    }

    /// Starts these watchers, at most [`WATCH_START_CONCURRENCY`] at a time,
    /// and waits for them, all together, at most [`WATCH_START_WAIT`]: boot
    /// with hundreds of watchers must not wait that long for each in turn. A
    /// start that is not done by then finishes in the background and, once up,
    /// rescans the worktrees *it* covers (not every worktree) for what it may
    /// have missed.
    pub(super) async fn ensure_watchers(
        self: &Arc<Self>,
        targets: Vec<WatchTarget>,
        urgency: WatchUrgency,
    ) {
        let deadline = tokio::time::Instant::now() + WATCH_START_WAIT;
        let mut awaiting = Vec::with_capacity(targets.len());
        for target in targets {
            if let Some(a) = self.begin_watch(target, urgency).await {
                awaiting.push(a);
            }
        }
        let waits = awaiting.into_iter().map(|a| async move {
            let mut done = a.done.clone();
            let up = tokio::time::timeout_at(deadline, done.wait_for(|finished| *finished))
                .await
                .is_ok_and(|r| r.is_ok());
            (a, up)
        });
        let mut slow: Vec<String> = Vec::new();
        for (a, up) in futures::future::join_all(waits).await {
            let Some(given_up) = &a.given_up else {
                continue;
            };
            if up {
                continue;
            }
            given_up.store(true, Ordering::Release);
            // Finished between the timeout and the flag: catch up here.
            if *a.done.borrow() {
                self.catch_up_late(a.scope.clone()).await;
            }
            slow.push(a.label);
        }
        // One line for the batch, not one per watcher: a boot under load can
        // have hundreds.
        if !slow.is_empty() {
            let shown = slow.iter().take(3).map(String::as_str).collect::<Vec<_>>();
            tracing::warn!(
                slow = slow.len(),
                examples = ?shown,
                "watchers are slow to start; carrying on without them for now"
            );
        }
    }

    /// Begins the start of one watcher: `None` if it already runs, else what
    /// to wait for.
    async fn begin_watch(
        self: &Arc<Self>,
        target: WatchTarget,
        urgency: WatchUrgency,
    ) -> Option<Awaiting> {
        let already = match &target {
            WatchTarget::Project(p) => self.watchers.lock().await.contains_key(&p.id),
            WatchTarget::Repo(c) => self.repo_watchers.lock().await.contains_key(c),
        };
        if already {
            return None;
        }
        let key = target.key();
        let (scope, label) = (target.scope(), target.label());
        let done_tx = match self.claim_start(&key) {
            StartSlot::InFlight(done) => {
                return Some(Awaiting {
                    done,
                    given_up: None,
                    scope,
                    label,
                });
            }
            StartSlot::First(done_tx) => done_tx,
        };
        let done = done_tx.subscribe();
        let given_up = Arc::new(AtomicBool::new(false));
        tokio::spawn({
            let (inner, given_up, scope) = (Arc::clone(self), Arc::clone(&given_up), scope.clone());
            async move {
                let started = {
                    let slots = match urgency {
                        WatchUrgency::Boot => &inner.watch_slots,
                        WatchUrgency::Interactive => &inner.interactive_watch_slots,
                    };
                    let _slot = slots.acquire().await;
                    // Setting up the OS watch blocks, and walks the tree on
                    // Linux; keep it off the async workers.
                    let source = Arc::clone(&inner.deps.watch_source);
                    let control = control_dir(&inner.deps.paths.run_dir, &key);
                    let target = target.clone();
                    tokio::task::spawn_blocking(move || match &target {
                        WatchTarget::Project(p) => source.start_mirror(&p.mirror_path, &control),
                        WatchTarget::Repo(c) => source.start_repo(c, &control),
                    })
                    .await
                };
                match &target {
                    WatchTarget::Project(p) => inner.finish_watcher(p, started).await,
                    WatchTarget::Repo(c) => inner.finish_repo_watcher(c, started).await,
                }
                inner.watch_starting.lock().remove(&key);
                if given_up.load(Ordering::Acquire) {
                    inner.catch_up_late(scope).await;
                }
                done_tx.send_replace(true);
            }
        });
        Some(Awaiting {
            done,
            given_up: Some(given_up),
            scope,
            label,
        })
    }

    /// Registers the start of watcher `key`, or hands back the one already in
    /// flight.
    fn claim_start(&self, key: &WatchKey) -> StartSlot {
        let mut starting = self.watch_starting.lock();
        if let Some(done) = starting.get(key) {
            return StartSlot::InFlight(done.clone());
        }
        let (done_tx, done_rx) = watch::channel(false);
        starting.insert(key.clone(), done_rx);
        StartSlot::First(done_tx)
    }

    /// Puts a started mirror watcher to work (the tail of a project's start).
    async fn finish_watcher(
        self: &Arc<Self>,
        project: &Project,
        started: Result<Result<StartedWatch, GitError>, tokio::task::JoinError>,
    ) {
        let StartedWatch { handle, events } = match started {
            Ok(Ok(started)) => started,
            Ok(Err(e)) => {
                tracing::warn!(project = %project.id, error = %e, "could not watch mirror");
                return;
            }
            Err(e) => {
                tracing::warn!(project = %project.id, error = %e, "watcher start task failed");
                return;
            }
        };
        let task = tokio::spawn(watch_loop(
            Arc::clone(self),
            project.id,
            project.mirror_path.clone(),
            events,
        ));
        // A mirror whose start-up probe gave up (three dead streams, or nothing
        // heard in `probe_wait`) is a watcher that may be dead: the sweep
        // covers it until it has delivered, and costs nothing once it has.
        let sweep = tokio::spawn(unproven_sweep(
            Arc::clone(self),
            Scope::Project(project.id),
            Arc::clone(&handle),
        ));
        self.watchers.lock().await.insert(
            project.id,
            Watch {
                watcher: handle,
                _task: AbortOnDrop(task),
                _sweep: AbortOnDrop(sweep),
            },
        );
        // The project may have been removed while the watcher started (the
        // caller looked it up earlier): its `ProjectRemoved` event can already
        // have been handled, and nothing else would ever stop this watcher.
        // Checking after the insert closes the race from both sides.
        if matches!(
            self.project(project.id).await,
            Err(e) if e.code == fleet_protocol::error::ErrorCode::NotFound
        ) {
            self.drop_watcher(project.id).await;
        }
    }

    /// Stops the watcher of `project` (no worktrees left, or project gone).
    pub(super) async fn drop_watcher(&self, project: ProjectId) {
        let removed = {
            let mut watchers = self.watchers.lock().await;
            if !self.forget_base_probe_if_unused(&TrackingScope::Owned(project)) {
                return;
            }
            watchers.remove(&project)
        };
        drop(removed);
        self.tracking_bases
            .lock()
            .remove(&self.deps.paths.mirror(project));
        self.packed_refs
            .lock()
            .remove(&self.deps.paths.mirror(project));
        self.remove_control_dir(&WatchKey::Project(project)).await;
    }

    /// Re-reads (stats only) the worktrees of those repositories whose watcher
    /// has not yet delivered anything real; see [`unproven_sweep`].
    pub(super) async fn reread_unproven(
        self: &Arc<Self>,
        commons: impl IntoIterator<Item = PathBuf>,
    ) {
        for common in commons {
            let needed = self.needed_roots(&Scope::Repo(common.clone()));
            let unproven = self
                .repo_watchers
                .lock()
                .await
                .get(&common)
                .is_some_and(|w| !w.watcher.has_delivered(needed));
            if unproven {
                self.catch_up(Scope::Repo(common)).await;
            }
        }
    }

    /// Removes the start-up probe directory of a watcher that is gone.
    async fn remove_control_dir(&self, key: &WatchKey) {
        let dir = control_dir(&self.deps.paths.run_dir, key);
        let _ = tokio::fs::remove_dir_all(dir).await;
    }

    /// Whether this runner's Git supports the `ahead-behind` format atom.
    /// Git 2.41 added it; the version probe is shared by all repositories.
    async fn supports_ahead_behind(&self) -> bool {
        *self
            .git_ahead_behind
            .get_or_init(|| async {
                match self
                    .deps
                    .git
                    .run(GitCall::new(["--version"]).priority(Priority::Background))
                    .await
                {
                    Ok(output) => parse_git_version_supports_ahead_behind(
                        &String::from_utf8_lossy(&output.stdout),
                    ),
                    Err(error) => {
                        tracing::debug!(%error, "could not detect Git ahead-behind support");
                        false
                    }
                }
            })
            .await
    }

    /// One ref walk supplies the selected project base and branch tracking. On a
    /// cold repository, a second pass adds the atom for the resolved ref; cached
    /// repositories use one exact-ref pass. Missing-ref races fall back to a plain
    /// ref walk and never embed both preferred and fallback candidates.
    async fn tracking_scan(
        &self,
        repository: &Path,
        default_branches: &[CompactString],
    ) -> Result<TrackingScan, GitError> {
        let supports_ahead_behind = self.supports_ahead_behind().await;
        let cached = self
            .tracking_bases
            .lock()
            .get(repository)
            .cloned()
            .filter(|cached| {
                default_branches
                    .iter()
                    .all(|branch| cached.contains_key(branch))
            });

        if supports_ahead_behind && let Some(cached) = cached {
            let ahead_refs = usable_ahead_refs(default_branches, &cached);
            match self
                .query_tracking_scan(repository, default_branches, &ahead_refs)
                .await
            {
                Ok(scan) if scan.base_refs == cached => {
                    self.remember_tracking_bases(repository, &scan);
                    return Ok(scan);
                }
                Ok(scan) => {
                    // A preferred remote ref may have appeared, or the cached
                    // base may have disappeared. Resolve the new selected ref
                    // before asking Git for its ahead counts.
                    let current = scan.base_refs.clone();
                    let ahead_refs = usable_ahead_refs(default_branches, &current);
                    match self
                        .query_tracking_scan(repository, default_branches, &ahead_refs)
                        .await
                    {
                        Ok(scan) => {
                            self.remember_tracking_bases(repository, &scan);
                            return Ok(scan);
                        }
                        Err(error) => {
                            tracing::debug!(%error, "Git ahead-behind tracking atom failed after base change");
                            self.remember_tracking_bases(repository, &scan);
                            return Ok(scan);
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "cached Git ahead-behind ref disappeared; resolving refs again");
                }
            }
        }

        // shortcut: a cold repository needs two ref walks to discover the
        // preferred existing base before embedding it in an ahead-behind
        // atom, which Git rejects for a missing ref. Upgrade when selected-ref
        // provenance can be restored at repository scope; warm refreshes use
        // one walk, and no extra process is spawned per worktree.
        let plain = self
            .query_tracking_scan(repository, default_branches, &HashMap::new())
            .await?;
        if supports_ahead_behind {
            let ahead_refs = usable_ahead_refs(default_branches, &plain.base_refs);
            if ahead_refs.is_empty() {
                self.remember_tracking_bases(repository, &plain);
                return Ok(plain);
            }
            match self
                .query_tracking_scan(repository, default_branches, &ahead_refs)
                .await
            {
                Ok(scan) if scan.base_refs == plain.base_refs => {
                    self.remember_tracking_bases(repository, &scan);
                    return Ok(scan);
                }
                Ok(scan) => {
                    let current = scan.base_refs.clone();
                    let ahead_refs = usable_ahead_refs(default_branches, &current);
                    match self
                        .query_tracking_scan(repository, default_branches, &ahead_refs)
                        .await
                    {
                        Ok(scan) => {
                            self.remember_tracking_bases(repository, &scan);
                            return Ok(scan);
                        }
                        Err(error) => {
                            tracing::debug!(%error, "Git ahead-behind ref changed during resolution");
                            self.remember_tracking_bases(repository, &scan);
                            return Ok(scan);
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "Git ahead-behind tracking atom failed; using refs-only result");
                    let refreshed = self
                        .query_tracking_scan(repository, default_branches, &HashMap::new())
                        .await?;
                    self.remember_tracking_bases(repository, &refreshed);
                    return Ok(refreshed);
                }
            }
        }
        self.remember_tracking_bases(repository, &plain);
        Ok(plain)
    }

    async fn query_tracking_scan(
        &self,
        repository: &Path,
        default_branches: &[CompactString],
        ahead_refs: &HashMap<CompactString, CompactString>,
    ) -> Result<TrackingScan, GitError> {
        let output = self
            .run_tracking_query(repository, default_branches, ahead_refs)
            .await?;
        parse_tracking_scan(&output, default_branches, ahead_refs)
    }

    fn remember_tracking_bases(&self, repository: &Path, scan: &TrackingScan) {
        self.tracking_bases
            .lock()
            .insert(repository.to_owned(), scan.base_refs.clone());
    }

    async fn run_tracking_query(
        &self,
        repository: &Path,
        default_branches: &[CompactString],
        ahead_refs: &HashMap<CompactString, CompactString>,
    ) -> Result<Vec<u8>, GitError> {
        let format = tracking_format(default_branches, ahead_refs);
        let mut call = GitCall::new(["for-each-ref", format.as_str(), "refs/heads"]);
        for branch in default_branches {
            for reference in base_candidates(branch).into_iter().flatten() {
                call = call.arg(reference.as_str());
            }
        }
        let output = self
            .deps
            .git
            .run(call.git_dir(repository).priority(Priority::Background))
            .await?;
        Ok(output.stdout)
    }

    /// Resolves the project base only for the named watcher entries. A
    /// per-worktree watcher event stays O(names), even in a large mirror.
    async fn ensure_admin_diff_base(&self, project: ProjectId, names: &[CompactString]) {
        let needs_resolution = {
            let state = self.state.read();
            names.iter().any(|name| {
                state
                    .by_admin(project, name)
                    .and_then(|id| state.get(id))
                    .is_some_and(|entry| {
                        entry.row.origin == WorktreeOrigin::Owned && !entry.diff_base_ready
                    })
            })
        };
        if needs_resolution {
            self.refresh_tracking(project, &self.deps.paths.mirror(project), true)
                .await;
        }
    }

    /// Resolves the user-repository base only for named attached entries.
    async fn ensure_user_diff_base_for_admins(&self, common: &Path, names: &[CompactString]) {
        let needs_resolution = {
            let state = self.state.read();
            names.iter().any(|name| {
                state
                    .by_user_admin(common, name)
                    .and_then(|id| state.get(id))
                    .is_some_and(|entry| !entry.diff_base_ready)
            })
        };
        if needs_resolution {
            self.refresh_user_tracking(common, true).await;
        }
    }

    /// Marks the worktrees behind these admin directory names dirty.
    async fn mark_admin_dirty(&self, project: ProjectId, names: &[CompactString]) {
        self.ensure_admin_diff_base(project, names).await;
        let targets: Vec<(WorktreeId, PathBuf)> = {
            let st = self.state.read();
            names
                .iter()
                .filter_map(|name| {
                    let id = st.by_admin(project, name)?;
                    let e = st.get(id)?;
                    matches!(e.row.state, WorktreeState::Ready).then(|| (id, e.row.path.clone()))
                })
                .collect()
        };
        self.mark_group("names", 0, targets);
    }

    /// Every group of worktrees goes through here, whatever found it. The ones
    /// in use keep their priority. The others take the slow queue, so a group
    /// never fills the Git budget; a request for one worktree lifts it out.
    pub(super) fn mark_group(
        &self,
        cause: &str,
        ref_events: usize,
        mut idle: Vec<(WorktreeId, PathBuf)>,
    ) {
        let live: Vec<_> = {
            let state = self.state.read();
            idle.retain(|(id, _)| state.get(*id).is_some_and(|e| !e.refused));
            idle.extract_if(.., |(id, _)| {
                state.get(*id).is_some_and(|entry| entry.leases > 0)
            })
            .collect()
        };
        let (background, sweep) = (live.len(), idle.len());
        if background + sweep > 1 {
            tracing::info!(cause, background, sweep, ref_events, "status group");
        }
        for (id, path) in live {
            self.scheduler.mark_dirty(id, path, Priority::Background);
        }
        for (id, path) in idle {
            self.scheduler.mark_sweep(id, path);
        }
    }

    /// Marks every ready worktree of `project` dirty (lost watcher events).
    fn mark_project_dirty(&self, project: ProjectId) {
        let targets: Vec<(WorktreeId, PathBuf)> = {
            let st = self.state.read();
            st.members(project)
                .filter_map(|id| {
                    let e = st.get(id)?;
                    (e.row.origin == WorktreeOrigin::Owned
                        && matches!(e.row.state, WorktreeState::Ready))
                    .then(|| (id, e.row.path.clone()))
                })
                .collect()
        };
        self.mark_group("overflow", 0, targets);
    }

    /// Resolves a project's base only when this particular entry has not
    /// inherited the repository-wide result yet.
    pub(super) async fn ensure_project_diff_base_for_id(
        &self,
        project: ProjectId,
        id: WorktreeId,
        mirror: &Path,
    ) {
        let ready = {
            let mut state = self.state.write();
            state.inherit_diff_base(id);
            state.get(id).is_some_and(|entry| entry.diff_base_ready)
        };
        if !ready {
            self.refresh_tracking(project, mirror, true).await;
        }
    }

    /// Resolves a user-repository base only when this attached entry still
    /// needs the repository-wide tracking result.
    pub(super) async fn ensure_user_diff_base_for_id(&self, common: &Path, id: WorktreeId) {
        let ready = {
            let mut state = self.state.write();
            state.inherit_diff_base(id);
            state.get(id).is_some_and(|entry| entry.diff_base_ready)
        };
        if !ready {
            self.refresh_user_tracking(common, true).await;
        }
    }

    async fn tracking_permit(&self) -> Option<SemaphorePermit<'_>> {
        tokio::select! {
            biased;
            () = self.deps.shutdown.cancelled() => None,
            permit = async {
                #[cfg(feature = "test-support")]
                if self.tracking_slots.available_permits() == 0 {
                    self.tracking_waiting.notify_one();
                }
                self.tracking_slots.acquire().await
            } => permit.ok(),
        }
    }

    /// One `for-each-ref` for the whole mirror; folds new ahead/behind/head
    /// into every worktree that already has a cached status.
    pub(super) async fn refresh_tracking(
        &self,
        project: ProjectId,
        mirror: &std::path::Path,
        schedule_scans: bool,
    ) -> Vec<(WorktreeId, PathBuf)> {
        self.refresh_tracking_scope(TrackingScope::Owned(project), mirror, schedule_scans, None)
            .await
    }

    // ---- the user's repositories (attached worktrees) ---------------------

    /// Puts a started repository watcher to work (the tail of a repository's
    /// start), and the sweep that covers it while it has delivered nothing.
    async fn finish_repo_watcher(
        self: &Arc<Self>,
        common: &Path,
        started: Result<Result<StartedWatch, GitError>, tokio::task::JoinError>,
    ) {
        let StartedWatch { handle, events } = match started {
            Ok(Ok(started)) => started,
            Ok(Err(e)) => {
                tracing::warn!(repo = %common.display(), error = %e, "could not watch repository");
                return;
            }
            Err(e) => {
                tracing::warn!(error = %e, "repository watcher start task failed");
                return;
            }
        };
        let task = tokio::spawn(repo_watch_loop(Arc::clone(self), common.to_owned(), events));
        let sweep = tokio::spawn(unproven_sweep(
            Arc::clone(self),
            Scope::Repo(common.to_owned()),
            Arc::clone(&handle),
        ));
        self.repo_watchers.lock().await.insert(
            common.to_owned(),
            Watch {
                watcher: handle,
                _task: AbortOnDrop(task),
                _sweep: AbortOnDrop(sweep),
            },
        );
        // The last attached worktree may have been detached while the
        // watcher started.
        if !self.state.read().has_attached_in(common) {
            self.drop_repo_watcher(common).await;
        }
    }

    /// Stops the watcher of the user repository `common` if no attached
    /// worktree needs it any more.
    pub(super) async fn release_repo_watcher(&self, common: &Path) {
        if !self.state.read().has_attached_in(common) {
            self.drop_repo_watcher(common).await;
        }
    }

    async fn drop_repo_watcher(&self, common: &Path) {
        let removed = {
            let mut watchers = self.repo_watchers.lock().await;
            if !self.forget_base_probe_if_unused(&TrackingScope::Attached {
                common: common.to_owned(),
            }) {
                return;
            }
            watchers.remove(common)
        };
        drop(removed);
        self.tracking_bases.lock().remove(common);
        self.packed_refs.lock().remove(common);
        self.remove_control_dir(&WatchKey::Repo(common.to_owned()))
            .await;
    }

    /// Marks the attached worktrees behind these admin names dirty.
    async fn mark_user_dirty(&self, common: &std::path::Path, names: &[CompactString]) {
        self.ensure_user_diff_base_for_admins(common, names).await;
        let targets: Vec<(WorktreeId, PathBuf)> = {
            let st = self.state.read();
            names
                .iter()
                .filter_map(|name| {
                    let id = st.by_user_admin(common, name)?;
                    let e = st.get(id)?;
                    matches!(e.row.state, WorktreeState::Ready).then(|| (id, e.row.path.clone()))
                })
                .collect()
        };
        self.mark_group("names", 0, targets);
    }

    /// Marks every ready attached worktree of the repository dirty.
    fn mark_repo_dirty(&self, common: &std::path::Path) {
        let targets: Vec<(WorktreeId, PathBuf)> = {
            let st = self.state.read();
            st.attached_in(common)
                .filter_map(|id| {
                    let e = st.get(id)?;
                    matches!(e.row.state, WorktreeState::Ready).then(|| (id, e.row.path.clone()))
                })
                .collect()
        };
        self.mark_group("overflow", 0, targets);
    }

    /// One `for-each-ref` for the user's repository; folds ahead/behind/head
    /// into every attached worktree of it that already has a status.
    pub(super) async fn refresh_user_tracking(
        &self,
        common: &std::path::Path,
        schedule_scans: bool,
    ) -> Vec<(WorktreeId, PathBuf)> {
        self.refresh_tracking_scope(
            TrackingScope::Attached {
                common: common.to_owned(),
            },
            common,
            schedule_scans,
            None,
        )
        .await
    }

    fn is_live_ref_cache(&self, repository: &Path, expected: &RefCache) -> bool {
        matches!(self.packed_refs.lock().get(repository), Some(c) if Arc::ptr_eq(c, expected))
    }

    pub(super) async fn refresh_tracking_scope(
        &self,
        scope: TrackingScope,
        repository: &Path,
        schedule_scans: bool,
        expected: Option<&Arc<BaseProbe>>,
    ) -> Vec<(WorktreeId, PathBuf)> {
        self.refresh_tracking_checked(scope, repository, schedule_scans, expected, None)
            .await
    }

    async fn refresh_tracking_checked(
        &self,
        scope: TrackingScope,
        repository: &Path,
        schedule_scans: bool,
        expected: Option<&Arc<BaseProbe>>,
        expected_cache: Option<&RefCache>,
    ) -> Vec<(WorktreeId, PathBuf)> {
        let _tracking = self
            .locks
            .lock(format!("tracking:{}", repository.display()))
            .await;
        if expected_cache.is_some_and(|c| !self.is_live_ref_cache(repository, c)) {
            return Vec::new();
        }
        if let Some(expected) = expected
            && !self
                .base_probes
                .lock()
                .get(&scope)
                .is_some_and(|probe| Arc::ptr_eq(probe, expected))
        {
            return Vec::new();
        }
        let project_ids: Vec<_> = match &scope {
            TrackingScope::Owned(project) => vec![*project],
            TrackingScope::Attached { common } => {
                let state = self.state.read();
                state
                    .attached_in(common)
                    .filter_map(|id| state.get(id).map(|entry| entry.row.project_id))
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect()
            }
        };
        let mut contexts = HashMap::new();
        for project in project_ids {
            match self.project(project).await {
                Ok(project_row) => {
                    contexts.insert(project, project_row.default_branch);
                }
                Err(error) if error.code == fleet_protocol::error::ErrorCode::NotFound => {}
                Err(error) => {
                    tracing::warn!(%project, stage = "project", code = ?error.code, "tracking refresh failed");
                    tracing::debug!(%project, %error, "tracking refresh failure details");
                    self.remember_base_probe(&scope, repository, None);
                    return Vec::new();
                }
            }
        }
        if contexts.is_empty() {
            self.base_probes.lock().remove(&scope);
            return Vec::new();
        }
        let tracked = {
            let state = self.state.read();
            match &scope {
                TrackingScope::Owned(project) => state
                    .members(*project)
                    .filter_map(|id| {
                        let entry = state
                            .get(id)
                            .filter(|entry| entry.row.origin == WorktreeOrigin::Owned)?;
                        entry.row.base_branch.clone()
                    })
                    .collect(),
                TrackingScope::Attached { common } => state
                    .attached_in(common)
                    .filter_map(|id| state.get(id)?.row.base_branch.clone())
                    .collect(),
            }
        };
        let defaults = tracking_choices(contexts.values().cloned().collect(), tracked);
        let device = self.base_probe_device(&scope);
        let files = RefFiles::capture(&self.ref_checks, repository, device, &defaults).await;
        let Some(_permit) = self.tracking_permit().await else {
            return Vec::new();
        };
        let scan = match self.tracking_scan(repository, &defaults).await {
            Ok(scan) => scan,
            Err(error) => {
                match &scope {
                    TrackingScope::Owned(project) => {
                        tracing::warn!(%project, stage = "refs", scope = "owned", "tracking refresh failed");
                        tracing::debug!(%project, %error, "tracking refresh failure details");
                    }
                    TrackingScope::Attached { common } => {
                        tracing::warn!(
                            stage = "refs",
                            scope = "attached",
                            "tracking refresh failed"
                        );
                        tracing::debug!(repo = %common.display(), %error, "tracking refresh failure details");
                    }
                }
                self.remember_base_probe(&scope, repository, None);
                return Vec::new();
            }
        };
        let dirty = self
            .apply_tracking_scan(repository, scope.clone(), contexts, scan, schedule_scans)
            .await;
        if !self.deps.shutdown.is_cancelled() {
            self.remember_base_probe(&scope, repository, files);
        }
        dirty
    }

    async fn apply_tracking_scan(
        &self,
        repository: &Path,
        scope: TrackingScope,
        defaults: HashMap<ProjectId, CompactString>,
        scan: TrackingScan,
        schedule_scans: bool,
    ) -> Vec<(WorktreeId, PathBuf)> {
        // Only distinct oid pairs cross the ancestry awaits. Compare
        // each entry's current provenance under the write lock afterwards;
        // no per-worktree strings or caches need to be cloned for that proof.
        let transitions = {
            let state = self.state.read();
            let ids: Vec<_> = match &scope {
                TrackingScope::Owned(project) => state.members(*project).collect(),
                TrackingScope::Attached { common } => state.attached_in(common).collect(),
            };
            comparison_transitions(ids.iter().filter_map(|id| {
                let entry = state.get(*id)?;
                if !tracking_scope_contains(&scope, entry)
                    || entry.row.state != WorktreeState::Ready
                {
                    return None;
                }
                let default =
                    comparison_choice(entry, defaults.get(&entry.row.project_id)?, &scan)?;
                promotion_transition(entry, &scan, default)
            }))
        };
        let mut fast_forwards: HashMap<CompactString, HashMap<CompactString, bool>> =
            HashMap::new();
        for (old, new) in transitions {
            let proven = self.is_ancestor(repository, &old, &new).await == Some(true);
            fast_forwards.entry(old).or_default().insert(new, proven);
        }
        let local_refs: HashMap<_, _> = scan
            .bases
            .keys()
            .map(|default| {
                let reference = scan.base_refs.get(default).and_then(Option::as_ref);
                let local = match reference {
                    Some(reference) if reference.starts_with("refs/heads/") => {
                        Some(reference.clone())
                    }
                    None if !default.starts_with("refs/") => {
                        Some(CompactString::from(format!("refs/heads/{default}")))
                    }
                    Some(_) | None => None,
                };
                (default.clone(), local)
            })
            .collect();
        let tracked_local_probes: HashMap<_, _> = scan
            .bases
            .keys()
            .filter_map(|choice| tracked_local_probe(choice, &scan).map(|probe| (choice, probe)))
            .collect();
        let choices = scan
            .bases
            .iter()
            .map(|(choice, base)| {
                (
                    choice.clone(),
                    super::index::CachedDiffChoice {
                        base: base.clone(),
                        local_ref: local_refs.get(choice).cloned().flatten(),
                        tracked_local_ref: tracked_local_probes.get(choice).cloned(),
                    },
                )
            })
            .collect();

        // shortcut: promotion needs a proven fast-forward and each entry's
        // own HEAD/branch/ahead provenance. Unknown entries rescan themselves;
        // changed refs, unproven transitions, non-FF moves and older Git fall back
        // to bounded Background scans. Upgrade if Git exposes merge-base oids
        // in the same ref query without individual processes.
        let mut events = Vec::new();
        let mut dirty = Vec::new();
        let mut changed_projects = std::collections::HashSet::new();
        {
            let mut state = self.state.write();
            if self.deps.shutdown.is_cancelled() {
                return Vec::new();
            }
            let owned = match &scope {
                TrackingScope::Owned(project) => Some(*project),
                TrackingScope::Attached { .. } => None,
            };
            state.remember_diff_choices(repository, owned, choices);
            // A create during the ancestry await can inherit the old cached
            // base. Re-collect members while publishing the new base so that
            // it is reconciled by this pass too. Inserts after this lock copy
            // the newly published base instead. This stays O(repo members).
            let ids: Vec<_> = match &scope {
                TrackingScope::Owned(project) => state.members(*project).collect(),
                TrackingScope::Attached { common } => state.attached_in(common).collect(),
            };
            for (project, default) in &defaults {
                let base = scan.bases.get(default).and_then(Option::as_ref);
                let local = local_refs.get(default).and_then(Option::as_ref);
                match &scope {
                    TrackingScope::Owned(_) => {
                        state.remember_owned_diff_base(*project, base, local);
                    }
                    TrackingScope::Attached { common } => {
                        state.remember_user_diff_base(common, *project, base, local);
                    }
                }
            }
            for id in ids {
                if state
                    .get(id)
                    .is_none_or(|entry| !tracking_scope_contains(&scope, entry))
                {
                    continue;
                }
                let probe = state
                    .get(id)
                    .and_then(|entry| entry.row.base_branch.as_ref())
                    .and_then(|choice| tracked_local_probes.get(choice));
                let dependency = state
                    .get(id)
                    .and_then(|entry| entry.row.base_branch.as_ref())
                    .and_then(|choice| tracked_dependency(choice, probe))
                    .cloned();
                state.set_diff_dependency(id, repository, dependency.as_ref());
                let Some(entry) = state.get_mut(id) else {
                    continue;
                };
                let Some(default) = defaults.get(&entry.row.project_id) else {
                    continue;
                };
                let Some(default) = comparison_choice(entry, default, &scan) else {
                    continue;
                };
                if entry.diff_tracked_local_ref.as_ref() != probe {
                    entry.diff_tracked_local_ref = probe.cloned();
                }
                let new_base = scan.bases.get(default).and_then(Option::as_ref);
                if entry.diff_base.as_ref() != new_base {
                    entry.diff_base = new_base.cloned();
                }
                entry.diff_base_ready = true;
                let local = local_refs.get(default).and_then(Option::as_ref);
                if entry.diff_local_ref.as_ref() != local {
                    entry.diff_local_ref = local.cloned();
                }
                let branch = match &entry.status {
                    Some(status) => status.branch.as_deref(),
                    None => Some(entry.row.branch.as_str()),
                };
                let tracking = branch.and_then(|branch| scan.branches.get(branch));
                let current_head = tracking.map(|tracking| tracking.head.as_str());
                let status_head = entry
                    .status
                    .as_ref()
                    .and_then(|status| status.head.as_deref())
                    .unwrap_or_default();
                let has_scan_state = entry.status.is_some() || entry.diff_cache.committed.is_some();
                let base_changed = entry
                    .diff_cache
                    .committed
                    .as_ref()
                    .is_some_and(|cache| cache.base.as_ref() != new_base);
                let ready = entry.row.state == WorktreeState::Ready;
                let mut should_scan = ready
                    && has_scan_state
                    && (!has_current_diff(entry)
                        || current_head.is_some_and(|head| head != status_head));
                let new_ahead = tracking
                    .and_then(|tracking| tracking.ahead_by_base.get(default).copied().flatten());
                let mut promoted = false;
                if ready
                    && base_changed
                    && let Some((old, new)) = promotion_transition(entry, &scan, default)
                    && fast_forwards
                        .get(old.oid.as_str())
                        .and_then(|targets| targets.get(new.oid.as_str()))
                        == Some(&true)
                {
                    let base = new.clone();
                    if let Some(committed) = &mut entry.diff_cache.committed {
                        committed.base = Some(base);
                    }
                    promoted = true;
                    should_scan = entry.diff_stale;
                }
                if ready
                    && has_scan_state
                    && (base_changed && !promoted
                        || current_head.is_some_and(|head| {
                            entry
                                .diff_cache
                                .committed
                                .as_ref()
                                .is_none_or(|cache| cache.head != head)
                        }))
                {
                    should_scan = true;
                }
                // Compare borrowed fields before constructing new provenance.
                // Most steady-state entries do not allocate anything here.
                let ahead_changed = match (new_base, branch, tracking, new_ahead) {
                    (Some(base), Some(branch), Some(tracking), Some(ahead)) => {
                        let same = entry.base_ahead.as_ref().is_some_and(|old| {
                            old.base == *base
                                && old.branch == branch
                                && old.head == tracking.head
                                && old.ahead == ahead
                        });
                        if !same {
                            entry.base_ahead = Some(super::index::BaseAhead {
                                base: base.clone(),
                                branch: CompactString::from(branch),
                                head: tracking.head.clone(),
                                ahead,
                            });
                        }
                        !same
                    }
                    _ => entry.base_ahead.take().is_some(),
                };
                // Decide scans before folding HEAD: provenance describes the
                // previous observation while the ref query describes this pass.
                let tracking_changed = fold_tracking(entry, tracking, &mut events);
                if tracking_changed || ahead_changed || promoted {
                    changed_projects.insert(entry.row.project_id);
                }
                if should_scan && ready {
                    dirty.push((id, entry.row.path.clone()));
                }
            }
        }
        for project in changed_projects {
            self.snapshots.mark(project);
        }
        for (id, project, status) in events {
            self.deps.bus.publish(EventBody::WorktreeStatus {
                id,
                project,
                status,
            });
        }
        if schedule_scans {
            self.mark_group("refs", 0, dirty);
            Vec::new()
        } else {
            dirty
        }
    }

    async fn is_ancestor(&self, repository: &Path, old: &str, new: &str) -> Option<bool> {
        let output = self
            .deps
            .git
            .run(
                GitCall::new(["merge-base", "--is-ancestor", old, new])
                    .git_dir(repository)
                    .priority(Priority::Background)
                    .check(false),
            )
            .await;
        match output {
            Ok(output) if output.code == 0 => Some(true),
            Ok(output) if output.code == 1 => Some(false),
            Ok(output) => {
                tracing::debug!(code = output.code, "could not prove base fast-forward");
                None
            }
            Err(error) => {
                tracing::debug!(%error, "could not prove base fast-forward");
                None
            }
        }
    }

    /// Checks local fallback refs, including an absent base that may have
    /// been recreated, without git or repository-wide work.
    /// Remote bases retain the existing metadata-only status path.
    async fn refresh_scanned_local_base(self: &Arc<Self>, id: WorktreeId) {
        let target = {
            let state = self.state.read();
            let Some(entry) = state.get(id) else {
                return;
            };
            let local = entry.diff_local_ref.as_ref().map(|reference| {
                (
                    reference.clone(),
                    entry.diff_base.as_ref().map(|base| base.oid.clone()),
                )
            });
            let tracked = entry
                .diff_tracked_local_ref
                .as_ref()
                .filter(|(reference, _)| Some(reference) != entry.diff_local_ref.as_ref())
                .cloned();
            (local.is_some() || tracked.is_some()).then(|| {
                (
                    entry.row.project_id,
                    entry.attachment.is_some(),
                    entry.attachment.as_ref().map_or_else(
                        || self.deps.paths.mirror(entry.row.project_id),
                        |attachment| attachment.common.clone(),
                    ),
                    [local, tracked].into_iter().flatten().collect::<Vec<_>>(),
                )
            })
        };
        let Some((project, attached, repository, probes)) = target else {
            return;
        };
        if let Some((cache, wake)) = self
            .probe_local_refs(project, attached, repository.clone(), probes, None)
            .await
        {
            let (inner, tc) = (Arc::clone(self), Arc::clone(&cache));
            spawn_unknown_ref_retry(cache, self.deps.shutdown.clone(), wake, move || {
                let (i, r, tc) = (Arc::clone(&inner), repository.clone(), Arc::clone(&tc));
                async move {
                    if !i.is_live_ref_cache(&r, &tc) {
                        tc.retry.lock().prune_unknown(&HashSet::new());
                        return None;
                    }
                    let epoch = tc.retry.lock().unknown_epoch;
                    let set = {
                        let (st, mut set) = (i.state.read(), HashSet::new());
                        let mut add = |e: &super::index::Entry| {
                            if e.row.state != WorktreeState::Ready
                                || (!attached && e.row.origin != WorktreeOrigin::Owned)
                            {
                                return;
                            }
                            if let Some(k) = &e.diff_local_ref {
                                let oid = e.diff_base.as_ref().map(|b| b.oid.clone());
                                set.insert((k.clone(), oid));
                            }
                            if let Some(t) = &e.diff_tracked_local_ref
                                && Some(&t.0) != e.diff_local_ref.as_ref()
                            {
                                set.insert(t.clone());
                            }
                        };
                        if attached {
                            st.attached_in(&r)
                                .filter_map(|id| st.get(id))
                                .for_each(&mut add);
                        } else {
                            st.project_entries(project).for_each(&mut add);
                        }
                        set
                    };
                    {
                        let mut g = tc.retry.lock();
                        if i.deps.shutdown.is_cancelled() {
                            return None;
                        }
                        if g.unknown_epoch != epoch {
                            return g.unknown_wake(true);
                        }
                        if !g.prune_unknown(&set) {
                            return None;
                        }
                    }
                    i.probe_local_refs(project, attached, r, set.into_iter().collect(), Some(tc))
                        .await
                        .map(|x| x.1)
                }
            });
        }
    }

    async fn probe_local_refs(
        self: &Arc<Self>,
        project: ProjectId,
        attached: bool,
        repository: PathBuf,
        probes: Vec<LocalProbe>,
        expected: Option<RefCache>,
    ) -> Option<(RefCache, Wake)> {
        let live = || {
            expected
                .as_ref()
                .is_none_or(|c| self.is_live_ref_cache(&repository, c))
        };
        let cache = match &expected {
            Some(tc) if !self.is_live_ref_cache(&repository, tc) => return None,
            Some(tc) => Arc::clone(tc),
            None => Arc::clone(
                self.packed_refs
                    .lock()
                    .entry(repository.clone())
                    .or_default(),
            ),
        };
        let (common, retry_interval, now) = (
            repository.clone(),
            UNKNOWN_REF_RETRY,
            tokio::time::Instant::now(),
        );
        let (inner, probe_cache, is_retry) =
            (Arc::clone(self), Arc::clone(&cache), expected.is_some());
        let current = tokio::task::spawn_blocking(move || {
            let states: Vec<_> = {
                let mut packed = probe_cache.packed.lock();
                probes
                    .iter()
                    .map(|(r, _)| attach::read_local_ref_state(&common, r, &mut packed))
                    .collect()
            };
            if is_retry && !inner.is_live_ref_cache(&common, &probe_cache) {
                return None;
            }
            let mut retry = probe_cache.retry.lock();
            if inner.deps.shutdown.is_cancelled() {
                return None;
            }
            let (mut should_refresh, mut any_unknown) = (false, false);
            for ((reference, recorded), state) in probes.iter().zip(&states) {
                let out =
                    retry.evaluate_probe(reference, state, recorded.as_ref(), now, retry_interval);
                should_refresh |= out.should_refresh;
                any_unknown |= out.unknown;
            }
            Some((should_refresh, retry.unknown_wake(any_unknown)))
        })
        .await;
        let Ok(Some((refresh, wake))) = current else {
            return None;
        };
        if !live() {
            return None;
        }
        if refresh {
            let scope = if attached {
                TrackingScope::Attached {
                    common: repository.clone(),
                }
            } else {
                TrackingScope::Owned(project)
            };
            self.refresh_tracking_checked(scope, &repository, true, None, expected.as_ref())
                .await;
        }
        live().then_some(wake).flatten().map(|w| (cache, w))
        // Default-only local refs keep the existing stat-based scan check;
        // explicit local choices additionally receive targeted watcher refreshes.
    }

    /// Folds one finished `git status` into the cache and, when it changed
    /// what a restart could adopt, schedules a snapshot write.
    async fn apply_status(self: &Arc<Self>, update: StatusUpdate<WorktreeId>) {
        let id = update.key;
        let path = update.path;
        let mut diff_cache = update.diff_cache;
        let committed_collected = diff_cache.is_some();
        let diff_failed = update.diff_failed;
        let mut status = match update.result {
            Ok(status) => status,
            Err(error) => {
                tracing::debug!(worktree = %id, %error, "status refresh failed");
                self.note_scan_failed(id).await;
                return;
            }
        };
        if let Some((stale_path, why)) = self.stale_link(id).await {
            self.handle_stale_link(id, stale_path, why).await;
            return;
        }
        self.refresh_scanned_local_base(id).await;

        // Fingerprint first (blocking stats, off the workers): it must be read
        // after the scan and judged against the scan's start time.
        let target = {
            let state = self.state.read();
            state.get(id).and_then(|entry| {
                let admin_dir = if entry.row.origin.is_attached() {
                    let attachment = entry.attachment.as_ref()?;
                    attach::admin_dir(&attachment.common, &attachment.admin)
                } else {
                    let mirror = self.deps.paths.mirror(entry.row.project_id);
                    worktree::admin_dir(&mirror, entry.admin.as_ref()?)
                };
                Some((admin_dir, entry.row.path.clone()))
            })
        };
        let fingerprint = match target {
            Some((admin, checkout)) => snapshot::capture(admin, checkout, status.observed_at).await,
            None => None,
        };

        let (event, project, persist, moved, rerun, resolve) = {
            let mut state = self.state.write();
            let Some(entry) = state.get_mut(id) else {
                return;
            };
            if !matches!(entry.row.state, WorktreeState::Ready) {
                return;
            }
            let project = entry.row.project_id;
            let cache = diff_cache.take().filter(|cache| {
                entry.diff_base_ready
                    && cache
                        .committed
                        .as_ref()
                        .is_some_and(|committed| committed.base == entry.diff_base)
            });
            let committed_current = cache.is_some();
            let diff_current = diff_is_current(diff_failed, committed_current);
            let resolve = !entry.diff_base_ready;
            let rerun = !committed_current
                && (committed_collected || !diff_failed)
                && entry.diff_base_ready;
            let old_saved =
                snapshot::SavedDiffCache::from_parts(&entry.diff_cache, entry.base_ahead.as_ref());
            let stale_changed = entry.diff_stale == diff_current;
            entry.diff_stale = !diff_current;
            if let Some(cache) = cache {
                entry.diff_cache = cache;
            } else {
                entry.diff_cache.uncommitted = None;
                status.diff = entry.status.as_ref().and_then(|status| status.diff.clone());
            }
            if committed_current
                && entry.base_ahead.as_ref().is_some_and(|ahead| {
                    status.branch.as_deref() != Some(ahead.branch.as_str())
                        || status.head.as_deref() != Some(ahead.head.as_str())
                })
            {
                entry.base_ahead = None;
            }
            let persist_fp = std::mem::replace(&mut entry.fingerprint, fingerprint) != fingerprint;
            let changed = store_status(&mut entry.status, status);
            let event = changed.then(|| EventBody::WorktreeStatus {
                id,
                project,
                status: entry.status.clone().unwrap_or_default(),
            });
            let new_saved =
                snapshot::SavedDiffCache::from_parts(&entry.diff_cache, entry.base_ahead.as_ref());
            (
                event,
                project,
                changed || persist_fp || stale_changed || old_saved != new_saved,
                branch_moved(entry),
                rerun,
                resolve,
            )
        };
        if persist {
            self.snapshots.mark(project);
        }
        if let Some(event) = event {
            self.deps.bus.publish(event);
        }
        if moved {
            self.follow_branch(id).await;
        }
        if rerun {
            self.scheduler.mark_dirty(id, path, Priority::Background);
        }
        if resolve {
            self.queue_diff_base_resolution(id);
        }
    }

    /// Reconciles a persisted tracked choice before its setter/read returns.
    pub(super) async fn refresh_base(self: &Arc<Self>, id: WorktreeId) {
        let (target, invalidated) = {
            let mut state = self.state.write();
            let Some(entry) = state.get_mut(id) else {
                return;
            };
            entry.diff_base = None;
            entry.diff_base_ready = false;
            entry.diff_local_ref = None;
            entry.diff_tracked_local_ref = None;
            entry.diff_cache = fleet_git::DiffCache::default();
            entry.base_ahead = None;
            entry.fingerprint = None;
            entry.diff_stale = true;
            let invalidated = entry
                .status
                .as_mut()
                .and_then(|status| status.diff.take().map(|_| status.clone()));
            (
                (
                    entry.row.project_id,
                    entry.row.path.clone(),
                    entry.attachment.as_ref().map(|a| a.common.clone()),
                ),
                invalidated,
            )
        };
        self.snapshots.mark(target.0);
        if let Some(status) = invalidated {
            self.deps.bus.publish(EventBody::WorktreeStatus {
                id,
                project: target.0,
                status,
            });
        }
        if let Some(common) = target.2 {
            self.refresh_user_tracking(&common, true).await;
        } else {
            self.refresh_tracking(target.0, &self.deps.paths.mirror(target.0), true)
                .await;
        }
        self.scheduler
            .mark_dirty(id, target.1, Priority::Background);
    }

    /// Retry a failed or not-yet-run base lookup without blocking status
    /// publication. One lookup per repository is active, with no failure loop.
    fn queue_diff_base_resolution(self: &Arc<Self>, id: WorktreeId) {
        let key = {
            let state = self.state.read();
            let Some(entry) = state.get(id) else { return };
            entry
                .attachment
                .as_ref()
                .map_or(WatchKey::Project(entry.row.project_id), |attachment| {
                    WatchKey::Repo(attachment.common.clone())
                })
        };
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let Some(mut run) = inner.resolving_diff.enter(key.clone()) else {
                return;
            };
            if inner
                .state
                .read()
                .get(id)
                .is_none_or(|entry| entry.diff_base_ready)
            {
                return;
            }
            loop {
                match &key {
                    WatchKey::Project(project) => {
                        inner
                            .refresh_tracking(*project, &inner.deps.paths.mirror(*project), true)
                            .await;
                    }
                    WatchKey::Repo(common) => {
                        inner.refresh_user_tracking(common, true).await;
                    }
                }
                // A new checkout can arrive after the pass captured its
                // entries. Honor its coalesced request after success, but
                // never turn a failed lookup into a retry loop.
                let resolved = inner
                    .state
                    .read()
                    .get(id)
                    .is_some_and(|entry| entry.diff_base_ready);
                if !resolved || !run.again() {
                    break;
                }
            }
        });
    }

    /// Makes the row of `id` record the branch its checkout is on now (see
    /// [`branch_moved`]): the store first, then the index, then a
    /// `WorktreeUpserted`, as everywhere else in this service.
    ///
    /// A row only ever takes the branch observed in its *own* checkout, and
    /// no other row is touched. Fleet keeps no uniqueness of branches across
    /// rows (the store has no such constraint, nothing looks a worktree up by
    /// branch, and git already refuses to check one branch out in two
    /// worktrees), so a row that still names a branch another checkout has
    /// moved to cannot make this fail: it is a stale row that follows at its
    /// own next scan, or an archived one keeping the branch it last had.
    pub(super) async fn follow_branch(&self, id: WorktreeId) {
        // Serialised per worktree (boot's pass and the status consumer can
        // both get here), so the store and the index agree on the last write.
        let _one_at_a_time = self.locks.lock(format!("branch:{id}")).await;
        let (project, branch) = {
            let st = self.state.read();
            let Some(entry) = st.get(id) else { return };
            if !branch_moved(entry) {
                return;
            }
            match entry
                .status
                .as_ref()
                .and_then(WorktreeStatus::checked_out_branch)
            {
                Some(b) => (entry.row.project_id, b.to_owned()),
                None => return,
            }
        };
        // Only a real branch change takes the order lock (it publishes the
        // row), never every status scan.
        let _order = self.order_lock(project).await;
        if let Err(e) = self
            .deps
            .store
            .write(fleet_store::WriteCmd::SetWorktreeBranch {
                id,
                branch: branch.clone(),
            })
            .await
        {
            // The next scan that sees the branch tries again.
            tracing::warn!(worktree = %id, error = %e, "could not record the worktree's branch");
            return;
        }
        let row = {
            let mut st = self.state.write();
            let Some(entry) = st.get_mut(id) else { return };
            if entry.row.branch == branch {
                return;
            }
            tracing::info!(worktree = %id, from = %entry.row.branch, to = %branch, "worktree branch changed");
            entry.row.branch = CompactString::from(branch);
            entry.row.clone()
        };
        self.deps.bus.publish(EventBody::WorktreeUpserted(row));
    }
}

/// Whether the branch `entry`'s checkout is on (checked out, or being
/// rebased) differs from the one its row records, and the row may follow it:
/// a `Ready` row that no removal or recovery owns, with a status from a
/// checkout that is there. A detached `HEAD` outside a rebase says nothing
/// about the branch and leaves the row alone. One string comparison; no
/// allocation.
pub(super) fn branch_moved(entry: &super::index::Entry) -> bool {
    if entry.busy || !matches!(entry.row.state, WorktreeState::Ready) {
        return false;
    }
    entry
        .status
        .as_ref()
        .filter(|s| !s.missing)
        .and_then(WorktreeStatus::checked_out_branch)
        .is_some_and(|b| b != entry.row.branch)
}

fn tracking_scope_contains(scope: &TrackingScope, entry: &super::index::Entry) -> bool {
    match scope {
        TrackingScope::Owned(project) => {
            entry.row.project_id == *project && entry.row.origin == WorktreeOrigin::Owned
        }
        TrackingScope::Attached { common } => entry
            .attachment
            .as_ref()
            .is_some_and(|attachment| attachment.common == *common),
    }
}

/// Whether a stored status and committed diff cache describe the entry's
/// current comparison base and HEAD.
pub(super) fn has_current_diff(entry: &super::index::Entry) -> bool {
    let Some(status) = &entry.status else {
        return false;
    };
    status.diff.is_some()
        && !entry.diff_stale
        && entry.diff_base_ready
        && entry
            .diff_cache
            .committed
            .as_ref()
            .is_some_and(|committed| {
                committed.reusable
                    && committed.base == entry.diff_base
                    && committed.head.as_str() == status.head.as_deref().unwrap_or_default()
            })
}

/// Folds the branch tracking of the repository into one entry's cached
/// status; pushes `(id, status)` when something changed.
fn fold_tracking(
    entry: &mut super::index::Entry,
    tracking: Option<&BranchTracking>,
    events: &mut Vec<(WorktreeId, ProjectId, WorktreeStatus)>,
) -> bool {
    let (Some(status), WorktreeState::Ready) = (&mut entry.status, &entry.row.state) else {
        return false;
    };
    let Some(t) = tracking else {
        return false;
    };
    if status.ahead == t.ahead
        && status.behind == t.behind
        && status.head.as_deref() == Some(t.head.as_str())
    {
        return false;
    }
    status.ahead = t.ahead;
    status.behind = t.behind;
    status.head = Some(t.head.clone());
    status.observed_at = Some(Timestamp::now());
    events.push((entry.row.id, entry.row.project_id, status.clone()));
    true
}

/// Stores `new` in `slot`; reports whether anything other than `observed_at`
/// differs from what was there (the only case worth an event).
fn store_status(slot: &mut Option<WorktreeStatus>, mut new: WorktreeStatus) -> bool {
    if let Some(old) = slot {
        let observed = new.observed_at;
        new.observed_at = old.observed_at;
        let changed = new != *old;
        new.observed_at = observed;
        *old = new;
        changed
    } else {
        *slot = Some(new);
        true
    }
}

/// Drains one mirror watcher.
async fn watch_loop(
    inner: Arc<Inner>,
    project: ProjectId,
    mirror: PathBuf,
    mut rx: mpsc::Receiver<WatchEvent>,
) {
    loop {
        let event = tokio::select! {
            () = inner.deps.shutdown.cancelled() => return,
            ev = rx.recv() => match ev {
                Some(ev) => ev,
                None => return,
            },
        };
        match event {
            WatchEvent::WorktreesDirty(names) => inner.mark_admin_dirty(project, &names).await,
            WatchEvent::RefsChanged => {
                let dirty = inner.refresh_tracking(project, &mirror, false).await;
                inner.mark_group("refs", 1, dirty);
            }
            WatchEvent::LocalRefsChanged(refs) => {
                let needed = inner.state.read().has_diff_dependency(&mirror, &refs);
                if needed {
                    let dirty = inner.refresh_tracking(project, &mirror, false).await;
                    inner.mark_group("refs", 1, dirty);
                }
            }
            WatchEvent::Overflow => {
                inner.refresh_tracking(project, &mirror, false).await;
                inner.mark_project_dirty(project);
            }
        }
    }
}

/// While a watcher's stream is not known to deliver for the directories that
/// hold the worktrees `scope` covers, re-reads those worktrees' fingerprints
/// (stats only, no git process) once around 5 s and once around 30 s after the
/// stream is up, then about every minute (with jitter).
///
/// Two kinds of stream are in that state. A user repository's cannot be probed
/// per root (nothing may be written to it) and can be born dead for exactly the
/// directories that matter. A mirror's probe may have given up (three dead
/// streams, or nothing heard in `probe_wait`) and left a stream that may be
/// dead. A root counts as delivering once a real event came from under it (or
/// the mirror's probe heard it), per root: a commit in a repository's main
/// checkout says nothing about `worktrees/`.
///
/// The cost is about four `stat`s per worktree covered, per minute, while it
/// lasts. Once the stream has delivered each wake-up is one atomic read and a
/// look at which roots are needed (they change when worktrees are attached or
/// detached), so the task keeps running; a repository that stays idle on macOS
/// is therefore re-read about once a minute for as long as it is attached.
async fn unproven_sweep(inner: Arc<Inner>, scope: Scope, handle: Arc<dyn WatchHandle>) {
    let schedule = inner.deps.watch_source.sweep_schedule();
    let mut waited = Duration::ZERO;
    for at in [schedule.first, schedule.second] {
        tokio::time::sleep(at.saturating_sub(waited)).await;
        waited = at;
        inner.sweep_if_unproven(&scope, &handle).await;
    }
    loop {
        let jitter = schedule.every.mul_f64(rand::random::<f64>() * 0.25);
        tokio::time::sleep(schedule.every + jitter).await;
        inner.sweep_if_unproven(&scope, &handle).await;
    }
}

impl Inner {
    /// The roots of the stream that must deliver for `scope`'s worktrees to be
    /// watched: a mirror's `worktrees/`; for a repository, `worktrees/` if any
    /// linked worktree is attached and the common directory if the main
    /// checkout is.
    pub(super) fn needed_roots(&self, scope: &Scope) -> Roots {
        match scope {
            Scope::All => Roots::NONE,
            Scope::Project(_) => Roots::WORKTREES,
            Scope::Repo(common) => self.state.read().attached_roots(common),
        }
    }

    async fn sweep_if_unproven(self: &Arc<Self>, scope: &Scope, handle: &Arc<dyn WatchHandle>) {
        if !handle.has_delivered(self.needed_roots(scope)) {
            self.catch_up(scope.clone()).await;
        }
    }

    /// Removes the control directories under `run/watch-probe` that belong to
    /// no project and no repository the index knows (left by a project removed
    /// or a repository detached while the daemon was not running). Called at
    /// boot before anything is served, when no watcher is probing.
    pub(super) async fn sweep_stale_control_dirs(&self, keep: &[WatchKey]) {
        let keep: std::collections::HashSet<String> = keep.iter().map(control_leaf).collect();
        let root = self.deps.paths.run_dir.join(PROBE_DIRS);
        let Ok(mut entries) = tokio::fs::read_dir(&root).await else {
            return;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            if !keep.contains(entry.file_name().to_string_lossy().as_ref()) {
                let _ = tokio::fs::remove_dir_all(entry.path()).await;
            }
        }
    }
}

/// Drains one user-repository watcher.
async fn repo_watch_loop(inner: Arc<Inner>, common: PathBuf, mut rx: mpsc::Receiver<WatchEvent>) {
    loop {
        let event = tokio::select! {
            () = inner.deps.shutdown.cancelled() => return,
            ev = rx.recv() => match ev {
                Some(ev) => ev,
                None => return,
            },
        };
        match event {
            WatchEvent::WorktreesDirty(names) => inner.mark_user_dirty(&common, &names).await,
            WatchEvent::RefsChanged => {
                let dirty = inner.refresh_user_tracking(&common, false).await;
                inner.mark_group("refs", 1, dirty);
            }
            WatchEvent::LocalRefsChanged(refs) => {
                let needed = inner.state.read().has_diff_dependency(&common, &refs);
                if needed {
                    let dirty = inner.refresh_user_tracking(&common, false).await;
                    inner.mark_group("refs", 1, dirty);
                }
            }
            WatchEvent::Overflow => {
                inner.refresh_user_tracking(&common, false).await;
                inner.mark_repo_dirty(&common);
            }
        }
    }
}

/// Applies status results as they arrive.
pub(super) async fn status_consumer(
    inner: Arc<Inner>,
    mut rx: mpsc::Receiver<StatusUpdate<WorktreeId>>,
) {
    loop {
        tokio::select! {
            () = inner.deps.shutdown.cancelled() => return,
            update = rx.recv() => match update {
                Some(update) => inner.apply_status(update).await,
                None => return,
            },
        }
    }
}

const UNKNOWN_REF_RETRY: Duration = Duration::from_mins(15);
type RefCache = Arc<RepoRefCache>;
type LocalProbe = (CompactString, Option<CompactString>);
type Wake = tokio::time::Instant;

/// Per-repository cache splitting blocking packed-refs I/O from in-memory retry state.
#[derive(Debug, Default)]
pub(super) struct RepoRefCache {
    packed: parking_lot::Mutex<attach::PackedRefsCache>,
    retry: parking_lot::Mutex<LocalRefCache>,
}

/// Per-repository retry throttling state when a ref stays in `LocalRefState::Unknown`.
#[derive(Debug, Default)]
struct LocalRefCache {
    unknown_refreshed_at: Option<tokio::time::Instant>,
    unknown_refs: HashSet<CompactString>,
    unknown_epoch: u64,
    retry_armed: bool,
    #[cfg(test)]
    warnings: usize,
}

/// Outcome of probing one local branch ref against its recorded oid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalRefProbeOutcome {
    should_refresh: bool,
    unknown: bool,
}

impl LocalRefCache {
    fn unknown_wake(&self, unk: bool) -> Option<Wake> {
        self.unknown_refreshed_at
            .filter(|_| unk)
            .map(|t| t + UNKNOWN_REF_RETRY)
    }

    fn prune_unknown(&mut self, active: &HashSet<LocalProbe>) -> bool {
        self.unknown_refs
            .retain(|r| active.iter().any(|(p, _)| p == r));
        if self.unknown_refs.is_empty() {
            self.unknown_refreshed_at = None;
        }
        !self.unknown_refs.is_empty()
    }

    fn settle_known(&mut self, reference: &str, changed: bool, now: tokio::time::Instant) -> bool {
        let should_refresh = self.unknown_refs.remove(reference) || changed;
        if self.unknown_refs.is_empty() {
            self.unknown_refreshed_at = None;
        } else if should_refresh {
            self.unknown_refreshed_at = Some(now);
        }
        should_refresh
    }

    fn evaluate_probe(
        &mut self,
        reference: &str,
        state: &attach::LocalRefState,
        recorded: Option<&CompactString>,
        now: tokio::time::Instant,
        retry_interval: Duration,
    ) -> LocalRefProbeOutcome {
        match state {
            attach::LocalRefState::Present(oid) => LocalRefProbeOutcome {
                should_refresh: self.settle_known(reference, recorded != Some(oid), now),
                unknown: false,
            },
            attach::LocalRefState::Absent => LocalRefProbeOutcome {
                should_refresh: self.settle_known(reference, recorded.is_some(), now),
                unknown: false,
            },
            attach::LocalRefState::Unknown => {
                self.unknown_epoch = self.unknown_epoch.wrapping_add(1);
                if self.unknown_refs.insert(CompactString::from(reference)) {
                    tracing::warn!(
                        branch = reference,
                        "local branch ref could not be verified; keeping cached diffs"
                    );
                    #[cfg(test)]
                    {
                        self.warnings += 1;
                    }
                }
                let due = self
                    .unknown_refreshed_at
                    .is_none_or(|last| now.saturating_duration_since(last) >= retry_interval);
                if due {
                    self.unknown_refreshed_at = Some(now);
                }
                LocalRefProbeOutcome {
                    should_refresh: due,
                    unknown: true,
                }
            }
        }
    }
}

const fn diff_is_current(diff_failed: bool, committed_current: bool) -> bool {
    !diff_failed && committed_current
}

#[cfg(test)]
#[cfg(windows)]
fn local_ref_probe_changed(
    common: &Path,
    reference: &str,
    recorded: Option<&CompactString>,
    cache: &mut RepoRefCache,
    now: tokio::time::Instant,
    retry_interval: Duration,
) -> LocalRefProbeOutcome {
    let state = attach::read_local_ref_state(common, reference, &mut cache.packed.lock());
    cache
        .retry
        .lock()
        .evaluate_probe(reference, &state, recorded, now, retry_interval)
}

struct RetryGuard(RefCache, bool);
impl RetryGuard {
    fn disarm(&mut self) {
        self.1 = false;
    }
}
impl Drop for RetryGuard {
    fn drop(&mut self) {
        if self.1 {
            self.0.retry.lock().retry_armed = false;
        }
    }
}

fn spawn_unknown_ref_retry<F, Fut>(
    cache: RefCache,
    shutdown: tokio_util::sync::CancellationToken,
    mut wake_at: Wake,
    mut on_wake: F,
) -> bool
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Option<Wake>> + Send + 'static,
{
    {
        let mut g = cache.retry.lock();
        if shutdown.is_cancelled() || g.retry_armed || g.unknown_refs.is_empty() {
            return false;
        }
        g.retry_armed = true;
    }
    let mut guard = RetryGuard(cache, true);
    tokio::spawn(async move {
        while tokio::select! {
            biased;
            () = shutdown.cancelled() => false,
            () = tokio::time::sleep_until(wake_at) => true,
        } {
            let next = if let Some(next) = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                next = on_wake() => next,
            } {
                next
            } else {
                let mut g = guard.0.retry.lock();
                if shutdown.is_cancelled() || g.unknown_refs.is_empty() {
                    g.retry_armed = false;
                    drop(g);
                    guard.disarm();
                    break;
                }
                g.unknown_refreshed_at
                    .map_or_else(Wake::now, |t| t + UNKNOWN_REF_RETRY)
            };
            wake_at = next.max(Wake::now() + Duration::from_secs(1));
        }
    });
    true
}

/// Reacts to project lifecycle events: a removed project's watcher goes away.
pub(super) async fn project_events(inner: Arc<Inner>, mut sub: Subscription) {
    loop {
        let delivery = tokio::select! {
            () = inner.deps.shutdown.cancelled() => return,
            d = sub.next() => d,
        };
        match delivery {
            Some(Delivery::Event(journaled)) => {
                if let EventBody::ProjectRemoved { id } = &*journaled.body {
                    {
                        let _order = inner.order_lock(*id).await;
                        inner.state.write().evict_project_groups(*id);
                    }
                    inner.drop_watcher(*id).await;
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => {
                // Subscribe first so removals during reconciliation stay queued.
                match inner.deps.bus.subscribe(super::projects_only(), None) {
                    Ok(new) => sub = new,
                    Err(_) => return,
                }
                inner.reconcile_watchers().await;
            }
            None => return,
        }
    }
}

impl Inner {
    /// Drops watchers and cached groups whose project row is gone.
    async fn reconcile_watchers(&self) {
        let mut ids: HashSet<ProjectId> = self.watchers.lock().await.keys().copied().collect();
        ids.extend(self.state.read().group_project_ids());
        for id in ids {
            if matches!(self.project(id).await, Err(e) if e.code == fleet_protocol::error::ErrorCode::NotFound)
            {
                {
                    let _order = self.order_lock(id).await;
                    self.state.write().evict_project_groups(id);
                }
                self.drop_watcher(id).await;
            }
        }
    }
}

#[cfg(test)]
mod tracking_tests {
    use super::*;

    const LOCAL: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const REMOTE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const TOPIC: &str = "cccccccccccccccccccccccccccccccccccccccc";
    const TAG: &str = "dddddddddddddddddddddddddddddddddddddddd";
    const UPSTREAM: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";

    fn record(fields: &[&str]) -> Vec<u8> {
        let mut output = fields.join("\0").into_bytes();
        output.push(b'\n');
        output
    }

    #[test]
    fn tracking_accepts_only_full_object_ids_with_line_endings() {
        use fleet_git::parse::parse_tracking;

        let parse = |output: &[u8]| parse_tracking_scan(output, &[], &HashMap::new());
        for oid in ["aB".repeat(20), "cd".repeat(32)] {
            let line = record(&["refs/heads/main", "", "", &format!("{oid}\r")]);
            assert_eq!(parse(&line).unwrap().branches["main"].head, oid.as_str());
            assert_eq!(parse_tracking(&line).unwrap()["main"].head, oid.as_str());
        }
        for oid in [
            "abc".to_owned(),
            "z".repeat(40),
            format!("{} ", "a".repeat(40)),
        ] {
            let line = record(&["refs/heads/main", "", "", &oid]);
            assert!(parse(&line).is_err());
            assert!(parse_tracking(&line).is_err());
        }
    }

    #[test]
    fn local_base_uses_its_own_ahead_behind_field() {
        let main = CompactString::from("main");
        let refs = HashMap::from([(main.clone(), CompactString::from("refs/heads/main"))]);
        let mut output = record(&["refs/heads/main", "", "", LOCAL, "0 0"]);
        output.extend(record(&[
            "refs/heads/topic",
            "refs/remotes/origin/topic",
            "ahead 2, behind 1",
            TOPIC,
            "3 4",
        ]));

        let scan = parse_tracking_scan(&output, std::slice::from_ref(&main), &refs).expect("parse");
        assert_eq!(scan.bases[&main].as_ref().unwrap().reference, "main");
        let topic = &scan.branches["topic"];
        assert_eq!((topic.ahead, topic.behind), (2, 1));
        assert_eq!(topic.ahead_by_base[&main], Some(3));
    }

    #[test]
    fn preferred_remote_base_does_not_use_local_atom_count() {
        let main = CompactString::from("main");
        let refs = HashMap::from([(main.clone(), CompactString::from("refs/heads/main"))]);
        let mut output = record(&["refs/remotes/origin/main", "", "", REMOTE, "0 0"]);
        output.extend(record(&["refs/heads/main", "", "", LOCAL, "1 0"]));
        output.extend(record(&["refs/heads/topic", "", "", TOPIC, "3 4"]));

        let scan = parse_tracking_scan(&output, std::slice::from_ref(&main), &refs).expect("parse");
        assert_eq!(scan.bases[&main].as_ref().unwrap().reference, "origin/main");
        assert_eq!(scan.branches["topic"].ahead_by_base[&main], None);
    }

    #[test]
    fn ahead_atom_format_contains_only_the_resolved_candidate() {
        let main = CompactString::from("main");
        let selected =
            HashMap::from([(main.clone(), Some(CompactString::from("refs/heads/main")))]);
        let refs = usable_ahead_refs(std::slice::from_ref(&main), &selected);
        let format = tracking_format(std::slice::from_ref(&main), &refs);
        assert!(format.contains("%(ahead-behind:refs/heads/main)"));
        assert!(!format.contains("refs/remotes/origin/main"));
    }

    #[test]
    fn tracked_full_refs_resolve_exactly_and_short_refs_prefer_origin() {
        let choices = [
            "release",
            "refs/heads/release",
            "refs/tags/v1",
            "refs/remotes/upstream/release",
        ]
        .map(CompactString::from);
        let mut output = record(&["refs/remotes/origin/release", "", "", REMOTE]);
        output.extend(record(&["refs/heads/release", "", "", LOCAL]));
        output.extend(record(&["refs/tags/v1", "", "", TAG]));
        output.extend(record(&["refs/remotes/upstream/release", "", "", UPSTREAM]));
        let scan = parse_tracking_scan(&output, &choices, &HashMap::new()).expect("parse");
        for (choice, oid) in choices.iter().zip([REMOTE, LOCAL, TAG, UPSTREAM]) {
            assert_eq!(
                scan.bases[choice].as_ref().map(|base| base.oid.as_str()),
                Some(oid),
                "{choice}"
            );
        }
    }

    #[test]
    fn many_tracked_bases_bound_ahead_columns() {
        let main = CompactString::from("main");
        let mut tracked: Vec<_> = (0..1000)
            .map(|n| CompactString::from(format!("aaa-base-{n}")))
            .collect();
        tracked.push(main.clone());
        let choices = tracking_choices(vec![main.clone(), main.clone()], tracked);
        let selected = choices
            .iter()
            .map(|choice| {
                (
                    choice.clone(),
                    Some(CompactString::from(format!("refs/heads/{choice}"))),
                )
            })
            .collect();
        let ahead = usable_ahead_refs(&choices, &selected);
        assert!(ahead.len() <= 16);
        assert!(
            ahead.contains_key(&main),
            "tracked choices must not evict the project default"
        );
        assert_eq!(choices.iter().filter(|choice| **choice == main).count(), 1);
    }

    #[test]
    fn unknown_local_ref_throttles_refreshes_until_interval_or_state_change() {
        let mut cache = LocalRefCache::default();
        let retry = Duration::from_secs(60);
        let t0 = tokio::time::Instant::now();
        let oid = CompactString::from("f".repeat(40));
        let mut refreshes = 0usize;
        let mut step = |state: &attach::LocalRefState,
                        recorded: Option<&CompactString>,
                        at: tokio::time::Instant| {
            let outcome = cache.evaluate_probe("refs/heads/main", state, recorded, at, retry);
            refreshes += usize::from(outcome.should_refresh);
            (outcome, refreshes)
        };

        // First Unknown triggers one refresh and keeps cached diffs current.
        let (first, count) = step(&attach::LocalRefState::Unknown, None, t0);
        assert_eq!(count, 1);
        assert!(first.unknown);
        assert!(diff_is_current(false, true));

        // Second Unknown inside retry interval does not trigger another refresh,
        // while keeping cached diffs current.
        let (second, count) = step(
            &attach::LocalRefState::Unknown,
            None,
            t0 + Duration::from_secs(10),
        );
        assert_eq!(count, 1);
        assert!(second.unknown);
        assert!(diff_is_current(false, true));

        // Advancing past the retry interval triggers the next bounded refresh.
        let (after_retry, count) = step(&attach::LocalRefState::Unknown, None, t0 + retry);
        assert_eq!(count, 2);
        assert!(after_retry.unknown);
        assert!(diff_is_current(false, true));

        // Another Unknown inside the new window stays throttled.
        let (inside_next, count) = step(
            &attach::LocalRefState::Unknown,
            None,
            t0 + retry + Duration::from_secs(1),
        );
        assert_eq!(count, 2);
        assert!(inside_next.unknown);

        // Transitioning out of Unknown to Absent triggers a refresh and clears
        // the throttle so steady-state Absent no longer refreshes.
        let (recovered_absent, count) = step(
            &attach::LocalRefState::Absent,
            None,
            t0 + retry + Duration::from_secs(2),
        );
        assert_eq!(count, 3);
        assert!(!recovered_absent.unknown);
        assert!(diff_is_current(false, true));

        let (steady_absent, count) = step(
            &attach::LocalRefState::Absent,
            None,
            t0 + retry + Duration::from_secs(3),
        );
        assert_eq!(count, 3);
        assert!(!steady_absent.unknown);

        // Transitioning from Unknown to Present triggers a refresh even when
        // the oid matches the previously recorded value.
        let (unknown_again, count) = step(
            &attach::LocalRefState::Unknown,
            Some(&oid),
            t0 + retry + Duration::from_secs(4),
        );
        assert_eq!(count, 4);
        assert!(unknown_again.unknown);

        let (recovered_present, count) = step(
            &attach::LocalRefState::Present(oid.clone()),
            Some(&oid),
            t0 + retry + Duration::from_secs(5),
        );
        assert_eq!(count, 5);
        assert!(!recovered_present.unknown);
        assert!(diff_is_current(false, true));

        let (steady_present, count) = step(
            &attach::LocalRefState::Present(oid.clone()),
            Some(&oid),
            t0 + retry + Duration::from_secs(6),
        );
        assert_eq!(count, 5);
        assert!(!steady_present.unknown);
        assert!(cache.unknown_refreshed_at.is_none() && cache.warnings == 2);

        // Two distinct unknown refs share one per-repo throttle and warn once per transition.
        let (unk, abs, t1) = (
            &attach::LocalRefState::Unknown,
            &attach::LocalRefState::Absent,
            t0 + retry + Duration::from_secs(7),
        );
        let ev =
            |c: &mut LocalRefCache, r, s| c.evaluate_probe(r, s, None, t1, retry).should_refresh;
        assert!(ev(&mut cache, "refs/heads/main", unk) && !ev(&mut cache, "refs/heads/other", unk));
        assert!(!ev(&mut cache, "refs/heads/other", unk) && cache.warnings == 4);
        assert!(ev(&mut cache, "refs/heads/other", abs) && cache.unknown_refreshed_at == Some(t1));
        assert!(!cache.unknown_refs.is_empty() && ev(&mut cache, "refs/heads/main", abs));
        assert!(cache.unknown_refreshed_at.is_none() && cache.unknown_refs.is_empty());
    }

    #[tokio::test]
    async fn unknown_local_ref_1000_worktrees_avoids_rescan_storm_and_invalidates_on_recovery() {
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let k = crate::test_support::open(
            crate::config::Paths::new(tmp.path()),
            crate::config::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let pid = ProjectId::new();
        let mirror = k.deps.paths.mirror(pid);
        std::fs::create_dir_all(&mirror).unwrap();
        std::fs::write(
            mirror.join("packed-refs"),
            "not-a-valid-oid refs/heads/main\n",
        )
        .unwrap();

        let old_base = Some(DiffBase {
            reference: "main".into(),
            oid: LOCAL.into(),
        });
        let tpl: fleet_core::model::Worktree = serde_json::from_value(serde_json::json!({
            "id": WorktreeId::new(), "project_id": pid, "slug": "wt",
            "branch": "topic", "base_ref": "refs/heads/main", "path": "wt",
            "state": WorktreeState::Ready, "created_at": 1
        }))
        .unwrap();
        let st = WorktreeStatus {
            branch: Some("topic".into()),
            head: Some(TOPIC.into()),
            diff: Some(fleet_core::model::DiffStats::default()),
            ..WorktreeStatus::default()
        };
        let cc = fleet_git::CommittedCache {
            reusable: true,
            head: TOPIC.into(),
            base: old_base.clone(),
            delta: fleet_core::model::LineDelta::default(),
        };
        let mut ids = Vec::with_capacity(1000);
        {
            let mut idx = k.worktrees.inner.state.write();
            for _ in 0..1000 {
                let id = WorktreeId::new();
                idx.insert(fleet_core::model::Worktree { id, ..tpl.clone() }, None);
                let e = idx.get_mut(id).unwrap();
                e.status = Some(st.clone());
                e.diff_base = old_base.clone();
                e.diff_base_ready = true;
                e.diff_local_ref = Some("refs/heads/main".into());
                e.diff_cache.committed = Some(cc.clone());
                ids.push(id);
            }
        }
        // Feed real status updates under Unknown packed-refs through apply_status.
        for &id in &ids[..2] {
            k.worktrees
                .inner
                .apply_status(StatusUpdate {
                    key: id,
                    path: PathBuf::from("wt"),
                    result: Ok(st.clone()),
                    diff_cache: Some(fleet_git::DiffCache {
                        committed: Some(cc.clone()),
                        uncommitted: None,
                    }),
                    diff_failed: false,
                })
                .await;
        }
        {
            let caches = k.worktrees.inner.packed_refs.lock();
            let cache = caches.get(&mirror).unwrap().retry.lock();
            assert!(cache.unknown_refreshed_at.is_some() && cache.warnings == 1);
        }
        let mk_scan = |oid: &str| TrackingScan {
            bases: HashMap::from([(
                CompactString::from("main"),
                Some(DiffBase {
                    reference: "main".into(),
                    oid: oid.into(),
                }),
            )]),
            base_refs: HashMap::from([(
                CompactString::from("main"),
                Some(CompactString::from("refs/heads/main")),
            )]),
            branches: HashMap::from([(
                CompactString::from("topic"),
                BranchTracking {
                    ahead: 0,
                    behind: 0,
                    head: TOPIC.into(),
                    ahead_by_base: HashMap::new(),
                },
            )]),
        };
        let defaults = HashMap::from([(pid, CompactString::from("main"))]);
        let dirty_unknown = k
            .worktrees
            .inner
            .apply_tracking_scan(
                &mirror,
                TrackingScope::Owned(pid),
                defaults.clone(),
                mk_scan(LOCAL),
                false,
            )
            .await;
        assert_eq!(dirty_unknown.len(), 0);
        {
            let idx = k.worktrees.inner.state.read();
            assert!(ids.iter().all(|&id| has_current_diff(idx.get(id).unwrap())));
        }
        // Recover packed-refs to a changed base oid and verify diff invalidation.
        std::fs::write(
            mirror.join("packed-refs"),
            format!("{REMOTE} refs/heads/main\n"),
        )
        .unwrap();
        k.worktrees.inner.refresh_scanned_local_base(ids[0]).await;
        {
            let caches = k.worktrees.inner.packed_refs.lock();
            let cache = caches.get(&mirror).unwrap().retry.lock();
            assert!(cache.unknown_refreshed_at.is_none() && cache.unknown_refs.is_empty());
        }
        let dirty_recovered = k
            .worktrees
            .inner
            .apply_tracking_scan(
                &mirror,
                TrackingScope::Owned(pid),
                defaults,
                mk_scan(REMOTE),
                false,
            )
            .await;
        assert_eq!(dirty_recovered.len(), 1000);
        let idx = k.worktrees.inner.state.read();
        assert!(
            ids.iter()
                .all(|&id| !has_current_diff(idx.get(id).unwrap()))
        );
    }

    async fn wait_disarmed(c: &RefCache) {
        for _ in 0..200 {
            tokio::task::yield_now().await;
            if !c.retry.lock().retry_armed {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[tokio::test]
    async fn quiet_repo_unknown_ref_retry_timer_recovers() -> std::io::Result<()> {
        let tmp = crate::test_tempdir::tempdir()?;
        let p = crate::config::Paths::new(tmp.path());
        let dc = crate::config::DaemonConfig::default();
        let (dr, sup) = (crate::DriverRegistry::new(), fleet_proc::Supervisor::new());
        let k = crate::test_support::open(p, dc, dr, sup).await.unwrap();
        tokio::time::pause();
        let (pid, wt_id, att_id) = (ProjectId::new(), WorktreeId::new(), WorktreeId::new());
        let (mirror, att_dir) = (k.deps.paths.mirror(pid), tmp.path().join("att"));
        let packed = mirror.join("packed-refs");
        std::fs::create_dir_all(&mirror)?;
        std::fs::create_dir_all(&att_dir)?;
        let mk_wt = |id, slug: &str, origin| -> fleet_core::model::Worktree {
            let v = serde_json::json!({
                "id": id, "project_id": pid, "slug": slug, "branch": "topic",
                "base_ref": "refs/heads/main", "path": slug, "origin": origin,
                "state": WorktreeState::Ready, "created_at": 1
            });
            serde_json::from_value(v).unwrap()
        };
        {
            let mut st = k.worktrees.inner.state.write();
            st.insert(mk_wt(wt_id, "wt", WorktreeOrigin::Owned), None);
            let e = st.get_mut(wt_id).unwrap();
            let base = DiffBase {
                reference: "main".into(),
                oid: LOCAL.into(),
            };
            (e.diff_local_ref, e.diff_base) = (Some("refs/heads/main".into()), Some(base));
            st.insert(mk_wt(att_id, "att", WorktreeOrigin::Attached), None);
            let att = super::super::index::Attachment {
                common: att_dir,
                admin: "a".into(),
            };
            let ae = st.get_mut(att_id).unwrap();
            (ae.attachment, ae.diff_local_ref) = (Some(att), Some("refs/heads/att-only".into()));
        }
        let (inner, s1) = (&k.worktrees.inner, Duration::from_secs(1));
        let clean = |c: &RefCache| {
            let g = c.retry.lock();
            !g.retry_armed && g.unknown_refs.is_empty() && g.unknown_refreshed_at.is_none()
        };
        let rem = |c: &RefCache| {
            (c.retry.lock().unknown_refreshed_at.unwrap() + UNKNOWN_REF_RETRY)
                .saturating_duration_since(Wake::now())
        };
        std::fs::write(&packed, "bad refs/heads/main\nbad refs/heads/att-only\n")?;
        inner.refresh_scanned_local_base(wt_id).await;
        let cache = Arc::clone(inner.packed_refs.lock().get(&mirror).unwrap());
        let left = rem(&cache);
        assert!(left > s1 && cache.retry.lock().retry_armed);
        let ok = format!("{LOCAL} refs/heads/main\nbad refs/heads/att-only\n");
        std::fs::write(&packed, ok)?;
        tokio::time::advance(left.saturating_sub(s1)).await;
        tokio::task::yield_now().await;
        assert!(cache.retry.lock().retry_armed && !cache.retry.lock().unknown_refs.is_empty());
        tokio::time::advance(s1 + s1).await;
        wait_disarmed(&cache).await;
        assert!(clean(&cache), "{:?}", cache.retry.lock());
        std::fs::write(&packed, "bad refs/heads/main\n")?;
        inner.refresh_scanned_local_base(wt_id).await;
        let evicted = Arc::clone(inner.packed_refs.lock().get(&mirror).unwrap());
        let left2 = rem(&evicted);
        assert!(evicted.retry.lock().retry_armed);
        inner.state.write().remove(wt_id);
        inner.drop_watcher(pid).await;
        assert!(inner.packed_refs.lock().get(&mirror).is_none());
        tokio::time::advance(left2 + s1).await;
        wait_disarmed(&evicted).await;
        assert!(clean(&evicted) && inner.packed_refs.lock().get(&mirror).is_none());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_ref_retry_epoch_and_shutdown_invariants() {
        use tokio_util::sync::CancellationToken as Tok;
        let mut lrc = LocalRefCache::default();
        let (unk, t0) = (attach::LocalRefState::Unknown, Wake::now());
        lrc.evaluate_probe("refs/heads/m", &unk, None, t0, UNKNOWN_REF_RETRY);
        let e1 = lrc.unknown_epoch;
        lrc.evaluate_probe("refs/heads/m", &unk, None, t0, UNKNOWN_REF_RETRY);
        assert_ne!(lrc.unknown_epoch, e1);
        let cache: RefCache = Arc::new(RepoRefCache::default());
        cache.retry.lock().unknown_refs.insert("m".into());
        let (done, stop, hit) = (Tok::new(), Tok::new(), Arc::new(tokio::sync::Notify::new()));
        done.cancel();
        let h2 = Arc::clone(&hit);
        let blk = move || {
            let h = Arc::clone(&h2);
            async move {
                h.notify_one();
                std::future::pending::<Option<Wake>>().await
            }
        };
        let (c1, c2) = (Arc::clone(&cache), Arc::clone(&cache));
        assert!(!spawn_unknown_ref_retry(c1, done, t0, || async { None }));
        let ok = spawn_unknown_ref_retry(c2, stop.clone(), t0, blk);
        assert!(ok);
        tokio::time::advance(Duration::from_secs(1)).await;
        hit.notified().await;
        stop.cancel();
        wait_disarmed(&cache).await;
        assert!(!cache.retry.lock().retry_armed);
        cache.retry.lock().retry_armed = true;
        drop(RetryGuard(Arc::clone(&cache), true));
        assert!(!cache.retry.lock().retry_armed);
    }

    #[cfg(windows)]
    #[test]
    fn windows_unknown_packed_refs_triggers_refresh_when_recorded_absent() -> std::io::Result<()> {
        use std::os::windows::process::CommandExt as _;

        let tmp = tempfile::tempdir()?;
        let common = tmp.path().join("common");
        std::fs::create_dir_all(&common)?;
        let packed = common.join("packed-refs");
        let mut cache = RepoRefCache::default();
        let retry = Duration::from_secs(60);
        let now = tokio::time::Instant::now();
        let oid = CompactString::from("e".repeat(40));

        // Absent packed-refs does not trigger refresh when recorded oid is None.
        assert_eq!(
            local_ref_probe_changed(&common, "refs/heads/main", None, &mut cache, now, retry),
            LocalRefProbeOutcome {
                should_refresh: false,
                unknown: false,
            }
        );
        assert!(
            local_ref_probe_changed(
                &common,
                "refs/heads/main",
                Some(&oid),
                &mut cache,
                now,
                retry
            )
            .should_refresh
        );

        // Verified regular packed-refs matches recorded oid without refresh.
        std::fs::write(&packed, format!("{oid} refs/heads/main\n"))?;
        assert!(
            !local_ref_probe_changed(
                &common,
                "refs/heads/main",
                Some(&oid),
                &mut cache,
                now,
                retry
            )
            .should_refresh
        );
        assert!(
            local_ref_probe_changed(&common, "refs/heads/main", None, &mut cache, now, retry)
                .should_refresh
        );

        // Unverifiable packed-refs (directory) returns Unknown, triggers the
        // first refresh even when recorded oid is None, and throttles repeats.
        std::fs::remove_file(&packed)?;
        std::fs::create_dir(&packed)?;
        assert_eq!(
            local_ref_probe_changed(&common, "refs/heads/main", None, &mut cache, now, retry),
            LocalRefProbeOutcome {
                should_refresh: true,
                unknown: true,
            }
        );
        assert_eq!(
            local_ref_probe_changed(
                &common,
                "refs/heads/main",
                None,
                &mut cache,
                now + Duration::from_secs(1),
                retry
            ),
            LocalRefProbeOutcome {
                should_refresh: false,
                unknown: true,
            }
        );
        std::fs::remove_dir(&packed)?;
        let t2 = now + Duration::from_secs(2);
        assert!(
            local_ref_probe_changed(&common, "refs/heads/main", None, &mut cache, t2, retry)
                .should_refresh
        );

        // Ordinary directory at a former loose ref (`refs/heads/release` with
        // `release/v2`) resolves as Absent and does not trigger a refresh when
        // recorded oid is None.
        let nested_dir = common.join("refs").join("heads").join("release");
        std::fs::create_dir_all(&nested_dir)?;
        std::fs::write(nested_dir.join("v2"), format!("{oid}\n"))?;
        assert_eq!(
            local_ref_probe_changed(&common, "refs/heads/release", None, &mut cache, now, retry),
            LocalRefProbeOutcome {
                should_refresh: false,
                unknown: false,
            }
        );

        // Reparse point (junction) at the loose-ref path resolves as Unknown
        // and triggers a refresh when recorded oid is None.
        std::fs::remove_dir_all(&nested_dir)?;
        let loose_target = tmp.path().join("loose-target");
        std::fs::create_dir_all(&loose_target)?;
        let status = std::process::Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ])
            .env("FLEET_TEST_LINK", &nested_dir)
            .env("FLEET_TEST_TARGET", &loose_target)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(0x0800_0000)
            .status()?;
        assert!(status.success(), "loose junction creation failed: {status}");
        assert_eq!(
            local_ref_probe_changed(&common, "refs/heads/release", None, &mut cache, now, retry),
            LocalRefProbeOutcome {
                should_refresh: true,
                unknown: true,
            }
        );
        std::fs::remove_dir(&nested_dir)?;
        Ok(())
    }

    #[test]
    fn comparison_moves_share_ancestry_across_aliases_without_disabling_other_bases() {
        let base = |reference: &str, oid: &str| DiffBase {
            reference: reference.into(),
            oid: oid.into(),
        };
        let old = base("origin/main", "a");
        let new = base("origin/main", "b");
        let alias_old = base("refs/remotes/origin/main", "a");
        let alias_new = base("refs/remotes/origin/main", "b");
        let other_old = base("refs/heads/parent", "c");
        let other_new = base("refs/heads/parent", "d");
        let mut moves = comparison_transitions(
            std::iter::repeat_n((&old, &new), 1000)
                .chain([(&alias_old, &alias_new), (&other_old, &other_new)]),
        );
        moves.sort();
        assert_eq!(
            moves,
            [("a".into(), "b".into()), ("c".into(), "d".into())],
            "one ancestry proof per distinct oid pair, including independent bases"
        );
    }

    #[test]
    fn ahead_behind_requires_git_241() {
        assert!(!parse_git_version_supports_ahead_behind(
            "git version 2.40.9"
        ));
        assert!(parse_git_version_supports_ahead_behind(
            "git version 2.41.0"
        ));
        assert!(parse_git_version_supports_ahead_behind("git version 3.0.0"));
    }
}
