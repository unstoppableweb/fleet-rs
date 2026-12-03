//! Names other tools gave worktrees, read when fleet starts tracking one.
//!
//! Canopy's user may have named a worktree (`worktrees.json`, `label`). When
//! the user attaches a checkout Canopy knows (`fleet wt attach`, `attach
//! --all`, the app's scan results, an import), the name comes along as the
//! new row's label.
//!
//! * **Read-only and bounded.** Only the files that hold worktree rows are
//!   opened (see `fleet_import`'s `worktree_labels`), never the secure
//!   directories, and nothing is written.
//! * **Cheap.** The answer is one in-memory map per Canopy root, kept for
//!   [`FRESH`] without looking at the disk at all and, after that, until a
//!   `stat` of the files it came from says they changed. An attach of a
//!   thousand paths looks the map up a thousand times; a machine without
//!   Canopy pays a handful of `stat`s every [`FRESH`] while attaching.
//! * **Best effort.** Nothing that goes wrong here fails an attach: no
//!   install, an unreadable file or a label that does not fit just means no
//!   label.
//! * **Only for new rows.** The caller uses it when it *creates* a row; a
//!   label the user set in fleet (or cleared on purpose) is never revisited.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_import::{DetectEnv, WorktreeLabels, all_sources};
use tokio::sync::Mutex;

/// How long what was read is trusted without looking at the files again.
const FRESH: Duration = Duration::from_secs(10);

/// Where the other tools' labels come from, and what was read last.
#[derive(Debug)]
pub(super) struct LabelHints {
    /// Data roots named in the configuration (`canopy_roots`); `None` looks
    /// in the standard places (`$HOME/.canopy*`, `$CANOPY_DATA_DIR`).
    configured: Option<Vec<PathBuf>>,
    /// How long what was read is trusted without a `stat` (see [`FRESH`]).
    fresh: Duration,
    cache: Mutex<Cache>,
}

/// Each root read and the fingerprint of its label files then.
type Parts = Vec<(PathBuf, Option<u64>)>;

#[derive(Debug, Default)]
struct Cache {
    /// When the files were last looked at (read or `stat`ed).
    checked: Option<Instant>,
    /// The roots read and the fingerprint each had.
    parts: Parts,
    labels: Arc<WorktreeLabels>,
}

impl LabelHints {
    pub(super) fn new(configured: Option<Vec<PathBuf>>) -> Self {
        Self {
            configured,
            fresh: FRESH,
            cache: Mutex::new(Cache::default()),
        }
    }

    /// The labels of every known install; at most [`FRESH`] old unless the
    /// files changed since.
    pub(super) async fn labels(&self) -> Arc<WorktreeLabels> {
        let mut cache = self.cache.lock().await;
        if cache.checked.is_some_and(|at| at.elapsed() < self.fresh) {
            return Arc::clone(&cache.labels);
        }
        let configured = self.configured.clone();
        let prior = cache.parts.clone();
        // The lock stays held across the read, so concurrent attaches share
        // one read instead of each doing their own.
        let read = tokio::task::spawn_blocking(move || refresh(configured, &prior)).await;
        match read {
            Ok(Some((parts, labels))) => {
                cache.parts = parts;
                cache.labels = Arc::new(labels);
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, "reading other tools' worktree labels failed"),
        }
        cache.checked = Some(Instant::now());
        Arc::clone(&cache.labels)
    }
}

/// What a read of every install gave.
type Read = (Parts, WorktreeLabels);

/// Reads the labels of every install again, unless none of the installs'
/// fingerprints differ from `prior` (then `None`: what is held is current).
fn refresh(configured: Option<Vec<PathBuf>>, prior: &[(PathBuf, Option<u64>)]) -> Option<Read> {
    let env = match configured {
        Some(roots) => DetectEnv {
            extra_roots: roots,
            ..DetectEnv::default()
        },
        None => DetectEnv::from_process(Vec::new()),
    };
    let sources = all_sources();
    let mut parts = Vec::new();
    let mut roots = Vec::new();
    for source in &sources {
        for root in source.roots(&env) {
            parts.push((root.clone(), source.labels_stamp(&root)));
            roots.push((*source, root));
        }
    }
    // A root that cannot be fingerprinted is read every time.
    if parts == prior && parts.iter().all(|(_, stamp)| stamp.is_some()) {
        return None;
    }
    let mut labels = WorktreeLabels::default();
    for (source, root) in roots {
        labels.merge(source.worktree_labels(&root));
    }
    Some((parts, labels))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::*;

    /// A Canopy root whose only worktree row, `hare`, has `label`.
    fn root_with(dir: &Path, label: &str) -> PathBuf {
        let root = dir.join(".canopy");
        let ws = root.join("workspaces/alpha");
        fs::create_dir_all(ws.join("worktrees/hare")).unwrap();
        fs::write(
            root.join("workspaces/index.json"),
            r#"{"version":1,"workspaces":[{"id":"alpha","name":"A","type":"single-repo"}]}"#,
        )
        .unwrap();
        write_label(&root, label);
        root
    }

    fn write_label(root: &Path, label: &str) {
        let rows = serde_json::json!({
            "version": 1,
            "worktrees": [{ "id": "hare", "branchName": "b", "label": label }],
        });
        fs::write(
            root.join("workspaces/alpha/worktrees.json"),
            rows.to_string(),
        )
        .unwrap();
    }

    async fn label_of(hints: &LabelHints, checkout: &Path) -> Option<String> {
        let key = fs::canonicalize(checkout).unwrap();
        hints
            .labels()
            .await
            .get(&key)
            .map(|l| l.as_str().to_owned())
    }

    #[tokio::test]
    async fn labels_are_read_for_the_configured_roots_and_only_those() {
        let dir = tempfile::tempdir().unwrap();
        let root = root_with(dir.path(), "Redesign");
        let checkout = root.join("workspaces/alpha/worktrees/hare");
        let on = LabelHints::new(Some(vec![root]));
        assert_eq!(label_of(&on, &checkout).await.as_deref(), Some("Redesign"));
        // An empty list is "off"; a directory that is not an install is nothing.
        let off = LabelHints::new(Some(Vec::new()));
        assert_eq!(label_of(&off, &checkout).await, None);
        let elsewhere = LabelHints::new(Some(vec![dir.path().to_path_buf()]));
        assert_eq!(label_of(&elsewhere, &checkout).await, None);
    }

    #[tokio::test]
    async fn what_was_read_is_kept_until_it_is_stale_and_changed() {
        let dir = tempfile::tempdir().unwrap();
        let root = root_with(dir.path(), "First");
        let checkout = root.join("workspaces/alpha/worktrees/hare");

        // Within the freshness window the disk is not looked at at all:
        // even a changed file is not seen.
        let hints = LabelHints::new(Some(vec![root.clone()]));
        assert_eq!(label_of(&hints, &checkout).await.as_deref(), Some("First"));
        write_label(&root, "Second, longer");
        assert_eq!(label_of(&hints, &checkout).await.as_deref(), Some("First"));

        // Once stale, a changed file is read again...
        let hints = LabelHints {
            fresh: Duration::ZERO,
            ..LabelHints::new(Some(vec![root.clone()]))
        };
        assert_eq!(
            label_of(&hints, &checkout).await.as_deref(),
            Some("Second, longer")
        );
        write_label(&root, "Third, longer still");
        assert_eq!(
            label_of(&hints, &checkout).await.as_deref(),
            Some("Third, longer still")
        );
        // ...and one that did not change is not read again (the same `Arc`).
        let before = hints.labels().await;
        assert!(Arc::ptr_eq(&before, &hints.labels().await));
    }
}
