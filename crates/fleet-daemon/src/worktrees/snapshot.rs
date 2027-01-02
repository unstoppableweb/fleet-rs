//! Persisted status snapshot: lets a restart skip `git status` for every
//! worktree that provably did not change while the daemon was down.
//!
//! # Design
//!
//! * **What is stored.** Per project, one `kv` row (`worktrees.status.v1.<id>`)
//!   holding, per `Ready` worktree, its last [`WorktreeStatus`] and a
//!   [`Fingerprint`]: the mtimes of the worktree's admin-dir `index`, `HEAD`
//!   and `logs/HEAD` (every commit, checkout, stage and reset touches at
//!   least one) plus the checkout's `.git` file (so a deleted checkout is
//!   noticed). Four `stat`s per worktree, no git process. Owned and attached
//!   worktrees alike: an owned worktree's admin dir is found in the project's
//!   mirror, an attached one's in the user's repository, at the `(common dir,
//!   admin name)` recorded when it was attached (`resume.rs`), so no
//!   `rev-parse` is needed to find it.
//! * **When a fingerprint is trusted.** A scan reports the time it *started*
//!   (`observed_at`). The fingerprint is read after the scan and kept only if
//!   every mtime is older than that start by [`SETTLE`]: then the scan saw
//!   everything the files could have recorded, and a later mismatch means a
//!   real change. A worktree touched within [`SETTLE`] of a scan is stored
//!   without a fingerprint and is re-scanned at boot (conservative).
//! * **Boot.** For each `Ready` worktree: fingerprint equal and the status not
//!   older than [`MAX_AGE`] -> adopt the stored status, no scan; otherwise
//!   queue a background scan. One repository-wide tracking pass resolves the
//!   project base and refreshes ahead/behind (remote refs move on fetch while
//!   we were down, and they are not part of any fingerprint). On a cold
//!   repository it first discovers the selected ref, then asks Git for branch
//!   ahead counts against that exact ref. `refresh` / visibility still rescan
//!   unconditionally.
//! * **Known blind spot.** Edits to *work-tree contents* (unstaged and
//!   untracked files) do not touch the admin dir, so edits made while the
//!   daemon was down are only noticed by the [`MAX_AGE`] bound (checked at
//!   the next *start* only; a running daemon has no periodic rescan), by a
//!   `refresh`, or by the first turn in that worktree. That is the price of
//!   not running `git status` on 1,000 trees at every start; `MAX_AGE`
//!   bounds the staleness. Line counts are more exposed than file counts:
//!   editing an already-modified file changes its line delta without changing
//!   the status counts. It bites attached worktrees harder than owned ones
//!   (the user edits their own checkouts by hand while the daemon is down);
//!   the GUI refreshes an attached worktree when its page opens
//!   (`RefreshWorktreeStatus`).
//! * **Vanished checkouts.** A worktree whose checkout is gone is stored as
//!   `missing` with the fingerprint of what is left (all `None` if nothing),
//!   so a restart adopts that without a scan too; if the directory comes
//!   back its `.git` mtime differs and it is rescanned.
//! * **Writes.** Debounced per project ([`DEBOUNCE`]) by one background task,
//!   plus a final flush on shutdown. A lost write only costs a rescan.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use compact_str::CompactString;
use fleet_core::model::{LineDelta, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, Timestamp, WorktreeId};
use fleet_git::{CommittedCache, DiffBase, DiffCache};
use fleet_store::WriteCmd;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::Inner;
use super::index::BaseAhead;

/// `kv` key prefix of the per-project snapshot rows.
const KEY_PREFIX: &str = "worktrees.status.v1.";
/// Quiet period before dirty snapshots are written (bounds write volume
/// during a status storm to roughly one write per project per period).
const DEBOUNCE: Duration = Duration::from_secs(2);
/// A fingerprint mtime must be this much older than the scan start to be
/// trusted (filesystem timestamp granularity and clock slack).
const SETTLE: Duration = Duration::from_millis(100);
/// Snapshot statuses older than this are re-scanned at boot (work-tree edits
/// are invisible to the fingerprint). Checked at start-up only: a daemon that
/// stays up has no periodic rescan.
pub(super) const MAX_AGE: Duration = Duration::from_hours(6);

/// The `kv` key of a project's snapshot.
pub(crate) fn key(project: ProjectId) -> String {
    format!("{KEY_PREFIX}{project}")
}

/// Change detector of one worktree; see the module docs. Times are
/// nanoseconds since the epoch; `None` = file missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Fingerprint {
    index: Option<u64>,
    head: Option<u64>,
    log: Option<u64>,
    dot_git: Option<u64>,
    #[serde(skip)]
    refused: bool,
    #[serde(skip)]
    pub(super) non_local: bool,
}

impl Fingerprint {
    /// Reads the fingerprint (four `stat`s; blocking).
    pub(super) fn read(admin_dir: &Path, checkout: &Path) -> Self {
        #[cfg(windows)]
        let k = crate::projects::canonicalize_local_sync;
        #[cfg(windows)]
        let (a, c, refused) = match (k(admin_dir, true), k(checkout, true)) {
            (Err(e), _) | (_, Err(e)) if e.kind() != std::io::ErrorKind::NotFound => {
                (None, None, Some(e.kind()))
            }
            (a, c) => (a.ok(), c.ok(), None),
        };
        #[cfg(windows)]
        let (a, c) = (a.as_deref(), c.as_deref());
        #[cfg(not(windows))]
        let (a, c, refused) = (Some(admin_dir), Some(checkout), None);
        Self {
            index: a.and_then(|d| mtime_ns(&d.join("index"))),
            head: a.and_then(|d| mtime_ns(&d.join("HEAD"))),
            log: a.and_then(|d| mtime_ns(&d.join("logs").join("HEAD"))),
            dot_git: c.and_then(|d| mtime_ns(&d.join(".git"))),
            refused: refused.is_some(),
            non_local: refused == Some(std::io::ErrorKind::InvalidInput),
        }
    }

    /// The checkout's `.git` entry did not exist when this was read: the
    /// directory was deleted or moved away.
    pub(super) const fn checkout_gone(&self) -> bool {
        !self.refused && self.dot_git.is_none()
    }

    /// Whether every present mtime is safely older than `scan_started`.
    fn settled(&self, scan_started: Timestamp) -> bool {
        let limit_ns = u128::from(scan_started.as_millis().unsigned_abs())
            .saturating_sub(SETTLE.as_millis())
            .saturating_mul(1_000_000);
        let all = [self.index, self.head, self.log, self.dot_git];
        all.iter().any(Option::is_some) && all.iter().flatten().all(|ns| u128::from(*ns) < limit_ns)
    }
}

fn mtime_ns(path: &Path) -> Option<u64> {
    let modified = std::fs::metadata(path).ok()?.modified().ok()?;
    let since = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(since.as_nanos()).ok()
}

/// Reads the fingerprint of a worktree off the async workers and returns it
/// only if it is trustworthy for a scan that started at `scan_started`.
pub(super) async fn capture(
    admin_dir: PathBuf,
    checkout: PathBuf,
    scan_started: Option<Timestamp>,
) -> Option<Fingerprint> {
    let scan_started = scan_started?;
    let fp = tokio::task::spawn_blocking(move || Fingerprint::read(&admin_dir, &checkout))
        .await
        .ok()?;
    fp.settled(scan_started).then_some(fp)
}

/// One worktree's saved state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Saved {
    id: WorktreeId,
    fp: Fingerprint,
    status: WorktreeStatus,
    /// Serializable part of the daemon's git-side cache. Older snapshots have
    /// no provenance and get one background status refresh.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    diff_cache: Option<SavedDiffCache>,
    /// Retained display values need a fresh scan even if HEAD/base still match.
    #[serde(default)]
    diff_stale: bool,
}

/// Serializable provenance for the non-serializable `fleet_git::DiffCache`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SavedDiffCache {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    committed: Option<SavedCommitted>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_ahead: Option<SavedBaseAhead>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SavedCommitted {
    head: CompactString,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base: Option<SavedBase>,
    delta: LineDelta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SavedBase {
    reference: CompactString,
    oid: CompactString,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SavedBaseAhead {
    base: SavedBase,
    branch: CompactString,
    head: CompactString,
    ahead: u32,
}

impl SavedDiffCache {
    pub(super) fn from_parts(cache: &DiffCache, base_ahead: Option<&BaseAhead>) -> Option<Self> {
        let committed = cache
            .committed
            .as_ref()
            .filter(|cache| cache.reusable)
            .map(|committed| SavedCommitted {
                head: committed.head.clone(),
                base: committed.base.as_ref().map(SavedBase::from),
                delta: committed.delta,
            });
        let base_ahead = base_ahead.map(SavedBaseAhead::from);
        (committed.is_some() || base_ahead.is_some()).then_some(Self {
            committed,
            base_ahead,
        })
    }

    fn to_diff_cache(&self) -> DiffCache {
        DiffCache {
            committed: self.committed.as_ref().map(|committed| CommittedCache {
                head: committed.head.clone(),
                base: committed.base.as_ref().map(DiffBase::from),
                delta: committed.delta,
                reusable: true,
            }),
            ..DiffCache::default()
        }
    }

    fn to_base_ahead(&self) -> Option<BaseAhead> {
        self.base_ahead.as_ref().map(BaseAhead::from)
    }

    #[cfg(test)]
    fn has_committed(&self) -> bool {
        self.committed.is_some()
    }
}

impl From<&DiffBase> for SavedBase {
    fn from(base: &DiffBase) -> Self {
        Self {
            reference: base.reference.clone(),
            oid: base.oid.clone(),
        }
    }
}

impl From<&SavedBase> for DiffBase {
    fn from(base: &SavedBase) -> Self {
        Self {
            reference: base.reference.clone(),
            oid: base.oid.clone(),
        }
    }
}

impl From<&BaseAhead> for SavedBaseAhead {
    fn from(ahead: &BaseAhead) -> Self {
        Self {
            base: SavedBase::from(&ahead.base),
            branch: ahead.branch.clone(),
            head: ahead.head.clone(),
            ahead: ahead.ahead,
        }
    }
}

impl From<&SavedBaseAhead> for BaseAhead {
    fn from(ahead: &SavedBaseAhead) -> Self {
        Self {
            base: DiffBase::from(&ahead.base),
            branch: ahead.branch.clone(),
            head: ahead.head.clone(),
            ahead: ahead.ahead,
        }
    }
}

/// Saved states of one project, as stored.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct Snapshot {
    entries: Vec<Saved>,
}

impl Snapshot {
    /// Decodes a stored row; anything unreadable is "no snapshot".
    pub(super) fn decode(bytes: &[u8]) -> Self {
        serde_json::from_slice(bytes).unwrap_or_else(|e| {
            tracing::warn!(error = %e, "ignoring unreadable worktree status snapshot");
            Self::default()
        })
    }

    pub(super) fn into_map(self) -> std::collections::HashMap<WorktreeId, Saved> {
        self.entries.into_iter().map(|s| (s.id, s)).collect()
    }
}

impl Saved {
    /// The status to adopt if `current` still matches and the status is not
    /// too old at `now`.
    pub(super) fn adopt(
        &self,
        current: Option<Fingerprint>,
        now: Timestamp,
    ) -> Option<(Fingerprint, WorktreeStatus)> {
        let young = self
            .status
            .observed_at
            .is_some_and(|t| now.since(t) < MAX_AGE);
        (young && current == Some(self.fp)).then(|| (self.fp, self.status.clone()))
    }

    /// The saved status, whatever its age: what a vanished checkout was last
    /// known to look like.
    pub(super) fn into_status(self) -> WorktreeStatus {
        self.status
    }

    /// Whether the snapshot can seed diff-aware scans without a one-time
    /// refresh needed by snapshots written before diff stats existed.
    #[cfg(test)]
    pub(super) fn has_diff_provenance(&self) -> bool {
        self.status.diff.is_some()
            && self
                .diff_cache
                .as_ref()
                .is_some_and(SavedDiffCache::has_committed)
    }

    pub(super) fn diff_cache(&self) -> DiffCache {
        self.diff_cache
            .as_ref()
            .map_or_else(DiffCache::default, SavedDiffCache::to_diff_cache)
    }

    pub(super) fn diff_stale(&self) -> bool {
        self.diff_stale
    }

    pub(super) fn base_ahead(&self) -> Option<BaseAhead> {
        self.diff_cache
            .as_ref()
            .and_then(SavedDiffCache::to_base_ahead)
    }
}

/// Current fingerprints of `(id, admin dir, checkout)` triples, off the
/// async workers (one blocking task for the whole batch).
pub(super) async fn read_many(
    items: Vec<(WorktreeId, PathBuf, PathBuf)>,
) -> Vec<(WorktreeId, Fingerprint)> {
    tokio::task::spawn_blocking(move || {
        items
            .into_iter()
            .map(|(id, admin, checkout)| (id, Fingerprint::read(&admin, &checkout)))
            .collect()
    })
    .await
    .unwrap_or_default()
}

/// Which projects have unsaved snapshot changes.
#[derive(Debug, Default)]
pub(super) struct Dirty {
    projects: Mutex<HashSet<ProjectId>>,
    wake: Notify,
}

impl Dirty {
    /// Notes that `project`'s snapshot needs saving.
    pub(super) fn mark(&self, project: ProjectId) {
        self.projects.lock().insert(project);
        self.wake.notify_one();
    }

    fn take(&self) -> Vec<ProjectId> {
        self.projects.lock().drain().collect()
    }
}

impl Inner {
    /// Serialises the snapshot of `project` from the live index; `None` when
    /// the project has no worktrees left.
    fn snapshot_bytes(&self, project: ProjectId) -> Option<Vec<u8>> {
        let snapshot = {
            let st = self.state.read();
            let mut any = false;
            let entries: Vec<Saved> = st
                .members(project)
                .filter_map(|id| {
                    any = true;
                    let e = st.get(id)?;
                    if !matches!(e.row.state, WorktreeState::Ready) {
                        return None;
                    }
                    Some(Saved {
                        id,
                        fp: e.fingerprint?,
                        status: e.status.clone()?,
                        diff_stale: e.diff_stale,
                        diff_cache: SavedDiffCache::from_parts(
                            &e.diff_cache,
                            e.base_ahead.as_ref(),
                        ),
                    })
                })
                .collect();
            any.then_some(Snapshot { entries })?
        };
        serde_json::to_vec(&snapshot)
            .inspect_err(
                |e| tracing::warn!(%project, error = %e, "could not encode status snapshot"),
            )
            .ok()
    }

    async fn flush_snapshots(&self) {
        for project in self.snapshots.take() {
            let Some(value) = self.snapshot_bytes(project) else {
                continue;
            };
            let cmd = WriteCmd::PutKv {
                key: key(project),
                value,
            };
            if let Err(e) = self.deps.store.write(cmd).await {
                tracing::warn!(%project, error = %e, "could not save worktree status snapshot");
            }
        }
    }
}

/// Writes dirty snapshots, debounced, until shutdown (then once more).
pub(super) async fn writer(inner: Arc<Inner>) {
    loop {
        let stop = tokio::select! {
            () = inner.deps.shutdown.cancelled() => true,
            () = inner.snapshots.wake.notified() => false,
        };
        if !stop {
            tokio::select! {
                () = inner.deps.shutdown.cancelled() => {}
                () = tokio::time::sleep(DEBOUNCE) => {}
            }
        }
        inner.flush_snapshots().await;
        if stop || inner.deps.shutdown.is_cancelled() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::model::DiffStats;

    fn fp(ns: u64) -> Fingerprint {
        Fingerprint {
            index: Some(ns),
            head: Some(ns),
            log: None,
            dot_git: Some(ns),
            refused: false,
            non_local: false,
        }
    }

    #[test]
    fn fingerprints_older_than_the_scan_are_settled() {
        let scan = Timestamp(10_000);
        assert!(fp(5_000 * 1_000_000).settled(scan));
        assert!(!fp(9_950 * 1_000_000).settled(scan), "inside the margin");
        assert!(!fp(10_500 * 1_000_000).settled(scan), "after the scan");
        let none = Fingerprint {
            index: None,
            head: None,
            log: None,
            dot_git: None,
            refused: false,
            non_local: false,
        };
        assert!(!none.settled(scan), "nothing to compare is never trusted");
    }

    #[test]
    fn adoption_needs_equal_fingerprint_and_a_young_status() {
        let now = Timestamp(10_000_000_000);
        let status = |at| WorktreeStatus {
            observed_at: Some(Timestamp(at)),
            untracked: 3,
            ..WorktreeStatus::default()
        };
        let saved = |at| Saved {
            id: WorktreeId::new(),
            fp: fp(1),
            status: status(at),
            diff_cache: None,
            diff_stale: false,
        };
        let young = now.as_millis() - 1_000;
        let (f, s) = saved(young).adopt(Some(fp(1)), now).expect("adopted");
        assert_eq!((f, s.untracked), (fp(1), 3));
        assert!(saved(young).adopt(Some(fp(2)), now).is_none(), "changed");
        assert!(saved(young).adopt(None, now).is_none());
        let old = now.as_millis() - i64::try_from(MAX_AGE.as_millis()).unwrap_or(0) - 1;
        assert!(saved(old).adopt(Some(fp(1)), now).is_none(), "too old");
    }

    #[test]
    fn snapshot_roundtrip_and_garbage() {
        let snap = Snapshot {
            entries: vec![Saved {
                id: WorktreeId::new(),
                fp: fp(7),
                status: WorktreeStatus::default(),
                diff_cache: None,
                diff_stale: false,
            }],
        };
        let bytes = serde_json::to_vec(&snap).expect("encode");
        assert_eq!(Snapshot::decode(&bytes).entries.len(), 1);
        assert!(Snapshot::decode(b"not json").entries.is_empty());
    }

    #[test]
    fn pre_diff_snapshot_defaults_to_missing_provenance() {
        let snap = Snapshot {
            entries: vec![Saved {
                id: WorktreeId::new(),
                fp: fp(7),
                status: WorktreeStatus::default(),
                diff_cache: None,
                diff_stale: false,
            }],
        };
        let mut value = serde_json::to_value(snap).expect("encode");
        value["entries"][0]
            .as_object_mut()
            .expect("saved object")
            .remove("diff_cache");
        let bytes = serde_json::to_vec(&value).expect("encode old snapshot");
        let saved = Snapshot::decode(&bytes).entries.pop().expect("saved entry");
        assert!(!saved.has_diff_provenance());
    }

    #[test]
    fn diff_provenance_roundtrips_with_snapshot() {
        let base = DiffBase {
            reference: CompactString::from("origin/main"),
            oid: CompactString::from("base-oid"),
        };
        let mut cache = DiffCache {
            committed: Some(CommittedCache {
                reusable: true,
                head: CompactString::from("head-oid"),
                base: Some(base.clone()),
                delta: LineDelta {
                    files: 2,
                    added: 3,
                    removed: 1,
                },
            }),
            ..DiffCache::default()
        };
        let ahead = BaseAhead {
            base,
            branch: CompactString::from("topic"),
            head: CompactString::from("head-oid"),
            ahead: 4,
        };
        let saved = Saved {
            id: WorktreeId::new(),
            fp: fp(7),
            status: WorktreeStatus {
                diff: Some(DiffStats {
                    base: CompactString::from("origin/main"),
                    committed: LineDelta::default(),
                    uncommitted: LineDelta::default(),
                    untracked_capped: false,
                }),
                ..WorktreeStatus::default()
            },
            diff_cache: SavedDiffCache::from_parts(&cache, Some(&ahead)),
            diff_stale: false,
        };
        let bytes = serde_json::to_vec(&Snapshot {
            entries: vec![saved],
        })
        .expect("encode");
        let saved = Snapshot::decode(&bytes).entries.pop().expect("saved entry");

        assert!(saved.has_diff_provenance());
        assert_eq!(saved.diff_cache(), cache);
        assert_eq!(saved.base_ahead(), Some(ahead));
        cache.committed.as_mut().expect("committed cache").reusable = false;
        assert!(
            SavedDiffCache::from_parts(&cache, None).is_none(),
            "a shallow missing merge base must not survive restart"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_fingerprint_refuses_non_local_without_marking_gone() {
        use crate::win_fs::tests::{create_raw_ntfs_junction as rj, vol_guid_target as vg};
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let [adm, co, uj, vj] = ["a", "c", "u", "v"].map(|s| tmp.path().join(s));
        std::fs::create_dir_all(adm.join("logs")).unwrap();
        std::fs::create_dir_all(co.join(".git")).unwrap();
        std::fs::write(adm.join("index"), b"x").unwrap();
        rj(&uj, r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r").unwrap();
        rj(&vj, &vg(&co), &vg(&co)).unwrap();
        let ok = Fingerprint::read(&adm, &co);
        assert!(!ok.refused && !ok.checkout_gone() && ok.index.is_some() && ok.dot_git.is_some());
        for f in [Fingerprint::read(&adm, &uj), Fingerprint::read(&adm, &vj)] {
            assert!(f.refused && !f.checkout_gone() && f.index.is_none() && f.dot_git.is_none());
        }
        let gone = Fingerprint::read(&adm, &tmp.path().join("missing"));
        assert!(!gone.refused && gone.checkout_gone() && gone.index.is_some());
        assert!(!ok.non_local && !gone.non_local && Fingerprint::read(&adm, &vj).non_local);
        let (p, sa) = (co.join(".git"), crate::win_fs::test_apply_sddl);
        sa(&p, "D:P(A;;0x00170000;;;OW)", true);
        sa(&co, "D:P(A;;0x001700E0;;;OW)", true);
        let (pd, ()) = (Fingerprint::read(&adm, &p), sa(&co, "D:(A;;FA;;;OW)", true));
        assert!(std::fs::remove_dir(p).is_ok() && pd.refused && !pd.non_local);
    }
}
