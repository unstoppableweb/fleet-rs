//! Worktree diff stats and their tracking/snapshot invalidation.

use crate::test_tempdir as tempfile;

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::model::{Project, ProjectSource, WorktreeStatus};
use fleet_core::{ProjectId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::test_support::FakeWatchSource;
use fleet_daemon::watch_source::{StartedWatch, WatchSource};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_git::GitError;
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
const WAIT: Duration = common::EVENT_WAIT;
/// Snapshot writes debounce for 2 seconds; keep a complete persisted row
/// stable beyond that window before replacing it with a legacy snapshot.
const SNAPSHOT_STABILITY: Duration = Duration::from_millis(2_500);

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    paths: Paths,
    kernel: Arc<Kernel>,
    watch: Arc<FakeWatchSource>,
    log: common::GitLog,
}

impl Env {
    async fn new() -> TestResult<Self> {
        Self::with_watch(FakeWatchSource::new()).await
    }

    async fn with_watch(watch: Arc<FakeWatchSource>) -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let paths = Paths::new(root.join("fleet"));
        let log = common::GitLog::install(&root)?;
        let kernel = open(&paths, &log, Arc::clone(&watch)).await?;
        Ok(Self {
            _tmp: tmp,
            root,
            paths,
            kernel,
            watch,
            log,
        })
    }

    fn source_path(&self, name: &str) -> PathBuf {
        self.root.join("src").join(name)
    }

    async fn add_project(&self, source: &Path) -> TestResult<Project> {
        Ok(self
            .kernel
            .projects
            .add(
                &fleet_daemon::ctx::RequestCtx::internal(),
                None,
                ProjectSource::Local {
                    path: source.to_owned(),
                },
                None,
            )
            .await?)
    }

    async fn create_branch(&self, project: ProjectId, branch: &str) -> TestResult<WorktreeId> {
        let entry = self
            .kernel
            .worktrees
            .create(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project,
                None,
                None,
                Some(branch.into()),
            )
            .await?;
        Ok(entry.worktree.id)
    }

    fn subscribe(&self) -> TestResult<Subscription> {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .map_err(|error| format!("subscribe: {error:?}").into())
    }
}

async fn open(
    paths: &Paths,
    log: &common::GitLog,
    watch: Arc<FakeWatchSource>,
) -> fleet_daemon::ServiceResult<Arc<Kernel>> {
    Kernel::open_with_watch_source(
        paths.clone(),
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(log.wrapper.clone()),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        watch,
    )
    .await
}

/// Records completed watcher starts in the same log as git calls, without
/// changing production hooks or depending on OS watcher timing.
#[derive(Debug)]
struct LoggedWatchSource {
    source: Arc<FakeWatchSource>,
    log: PathBuf,
    gate: Option<Arc<WatchStartGate>>,
}

impl LoggedWatchSource {
    fn record_start(&self, repository: &Path) -> Result<(), GitError> {
        use std::io::Write as _;
        let error = |source| GitError::Io {
            context: "record watcher start".to_owned(),
            source,
        };
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.log)
            .map_err(error)?;
        log.write_all(format!("{}|watch-start\n", repository.display()).as_bytes())
            .map_err(error)
    }
}

impl WatchSource for LoggedWatchSource {
    fn start_mirror(&self, mirror: &Path, control: &Path) -> Result<StartedWatch, GitError> {
        if let Some(gate) = &self.gate {
            gate.wait();
        }
        let watch = self.source.start_mirror(mirror, control)?;
        self.record_start(mirror)?;
        Ok(watch)
    }

    fn start_repo(&self, common: &Path, control: &Path) -> Result<StartedWatch, GitError> {
        if let Some(gate) = &self.gate {
            gate.wait();
        }
        let watch = self.source.start_repo(common, control)?;
        self.record_start(common)?;
        Ok(watch)
    }
}

/// A gate in the blocking watcher-start callback. The test releases it only
/// after boot has timed out its wait and completed its refs pass.
#[derive(Debug, Default)]
struct WatchStartGate {
    released: parking_lot::Mutex<bool>,
    wake: parking_lot::Condvar,
    entered: tokio::sync::Notify,
}

impl WatchStartGate {
    fn wait(&self) {
        let mut released = self.released.lock();
        self.entered.notify_one();
        while !*released {
            self.wake.wait(&mut released);
        }
    }

    fn release(&self) {
        *self.released.lock() = true;
        self.wake.notify_all();
    }
}

// Release even if an assertion or a fallible test operation ends the test:
// a blocked spawn_blocking task must never pin runtime shutdown.
struct ReleaseWatchOnDrop(Arc<WatchStartGate>);

impl Drop for ReleaseWatchOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let output = Command::new("git")
        .args([
            "-c",
            "user.name=Diff test",
            "-c",
            "user.email=diff-test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn init_source(dir: &Path) -> TestResult<String> {
    std::fs::create_dir_all(dir)?;
    git(dir, &["init", "-q", "-b", "main"])?;
    std::fs::write(dir.join("root.txt"), "root\n")?;
    git(dir, &["add", "."])?;
    git(dir, &["commit", "-q", "-m", "root"])?;
    git(dir, &["rev-parse", "HEAD"])
}

fn commit_file(dir: &Path, file: &str, text: &str, message: &str) -> TestResult<String> {
    std::fs::write(dir.join(file), text)?;
    git(dir, &["add", file])?;
    git(dir, &["commit", "-q", "-m", message])?;
    git(dir, &["rev-parse", "HEAD"])
}

fn make_non_ff_graph(dir: &Path) -> TestResult<(String, String, String)> {
    let root = init_source(dir)?;
    let a = commit_file(dir, "a.txt", "a\n", "A")?;
    git(dir, &["checkout", "-q", "-b", "side", &root])?;
    let b = commit_file(dir, "b.txt", "b1\nb2\nb3\n", "B")?;
    git(dir, &["checkout", "-q", "main"])?;
    git(dir, &["merge", "--no-ff", "--no-edit", "side"])?;
    let head = git(dir, &["rev-parse", "HEAD"])?;
    git(dir, &["branch", "feature", &head])?;
    git(dir, &["reset", "--hard", &a])?;
    Ok((a, b, head))
}

fn make_fast_forward_graph(dir: &Path) -> TestResult<(String, String, String, String)> {
    let root = init_source(dir)?;
    let base = commit_file(dir, "base-a.txt", "a\n", "base A")?;
    git(dir, &["branch", "feature", &base])?;
    git(dir, &["checkout", "-q", "feature"])?;
    let feature = commit_file(dir, "feature.txt", "feature\n", "feature")?;
    git(dir, &["checkout", "-q", "main"])?;
    let advanced = commit_file(dir, "base-b.txt", "base b\n", "base B")?;
    git(dir, &["branch", "merged", &advanced])?;
    git(dir, &["reset", "--hard", &base])?;
    Ok((root, base, advanced, feature))
}

async fn wait_status(kernel: &Kernel, id: WorktreeId) -> TestResult<WorktreeStatus> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = kernel
            .worktrees
            .status(id)
            .filter(|status| status.diff.is_some())
        {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for diff status of {id}").into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_status_event(
    sub: &mut Subscription,
    id: WorktreeId,
    what: &str,
) -> TestResult<WorktreeStatus> {
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut trail = Vec::new();
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| format!("timed out waiting for {what}; saw {trail:?}"))?;
        match delivery {
            Some(Delivery::Event(event)) => match &*event.body {
                EventBody::WorktreeStatus {
                    id: event_id,
                    status,
                    ..
                } if *event_id == id => return Ok(status.clone()),
                EventBody::WorktreeStatus {
                    id: event_id,
                    status,
                    ..
                } => trail.push(format!("{event_id}: {status:?}")),
                _ => {}
            },
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("bus closed".into()),
        }
    }
}

async fn assert_no_status_event(
    sub: &mut Subscription,
    id: WorktreeId,
    duration: Duration,
) -> TestResult {
    let deadline = tokio::time::Instant::now() + duration;
    loop {
        match tokio::time::timeout_at(deadline, sub.next()).await {
            Err(_) => return Ok(()),
            Ok(Some(Delivery::Event(event))) if matches!(&*event.body, EventBody::WorktreeStatus { id: event_id, .. } if *event_id == id) =>
            {
                return Err(format!("unexpected duplicate status event for {id}").into());
            }
            Ok(Some(Delivery::Lagged)) => return Err("subscription lagged".into()),
            Ok(Some(_)) => {}
            Ok(None) => return Err("bus closed".into()),
        }
    }
}

async fn wait_git_quiet(env: &Env, after: usize) -> TestResult {
    wait_git_quiet_on(&env.log, &env.kernel, after).await
}

async fn wait_git_quiet_on(log: &common::GitLog, kernel: &Kernel, after: usize) -> TestResult {
    let deadline = Instant::now() + WAIT;
    loop {
        let stats = kernel.deps.git.stats();
        if log.entries().len() >= after
            && stats.in_flight == 0
            && stats.queued.iter().sum::<usize>() == 0
        {
            let before = log.entries().len();
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let stats = kernel.deps.git.stats();
            if before == log.entries().len()
                && stats.in_flight == 0
                && stats.queued.iter().sum::<usize>() == 0
            {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("git did not settle:\n{}", log.raw()).into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_snapshot(kernel: &Kernel, key: &str) -> TestResult<Vec<u8>> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(value) = kernel
            .deps
            .store
            .read({
                let key = key.to_owned();
                move |conn| fleet_store::kv::get(conn, &key)
            })
            .await?
            && serde_json::from_slice::<serde_json::Value>(&value)
                .ok()
                .and_then(|snapshot| snapshot["entries"].as_array().cloned())
                .is_some_and(|entries| {
                    !entries.is_empty()
                        && entries.iter().all(|entry| {
                            entry["status"]["diff"].is_object()
                                && entry["diff_cache"]["committed"].is_object()
                        })
                })
        {
            return Ok(value);
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for snapshot {key}").into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn snapshot_has_fresh_worktree(value: &[u8], worktree: &str) -> bool {
    serde_json::from_slice::<serde_json::Value>(value)
        .ok()
        .and_then(|snapshot| snapshot["entries"].as_array().cloned())
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry["id"].as_str() == Some(worktree)
                    && entry["fp"].is_object()
                    && entry["diff_stale"].as_bool() == Some(false)
            })
        })
}

/// A status scan can finish before its admin-dir fingerprint is settled. The
/// snapshot writer omits that row, so keep requesting scans until boot can
/// adopt the exact worktree from a complete snapshot.
async fn wait_snapshot_for_worktree(
    kernel: &Kernel,
    key: &str,
    worktree_id: WorktreeId,
) -> TestResult<Vec<u8>> {
    let deadline = Instant::now() + WAIT;
    let worktree = worktree_id.to_string();
    let mut retry_delay = Duration::from_millis(50);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("timed out waiting for complete snapshot {key}").into());
        }
        let wait = tokio::time::timeout(
            remaining.min(Duration::from_secs(3)),
            wait_snapshot(kernel, key),
        )
        .await;
        if let Ok(value) = wait {
            let value = value?;
            if snapshot_has_fresh_worktree(&value, &worktree) {
                // The saved row can become fresh while a coalesced refresh is
                // still queued. Drain scans before the caller shuts down.
                refresh_snapshot_with_deadline(deadline, key, async {
                    kernel.worktrees.wait_for_status_idle().await;
                    Ok(())
                })
                .await?;
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(format!("timed out waiting for complete snapshot {key}").into());
                }
                let latest = tokio::time::timeout(
                    remaining.min(Duration::from_secs(3)),
                    wait_snapshot(kernel, key),
                )
                .await;
                if let Ok(latest) = latest {
                    let latest = latest?;
                    if snapshot_has_fresh_worktree(&latest, &worktree) {
                        return Ok(latest);
                    }
                }
            }
        }
        refresh_snapshot_with_deadline(deadline, key, async {
            kernel.worktrees.refresh(vec![worktree_id]).await?;
            kernel.worktrees.wait_for_status_idle().await;
            Ok(())
        })
        .await?;
        // Snapshot writes are debounced, so pace retries while the row stays stale.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("timed out waiting for complete snapshot {key}").into());
        }
        tokio::time::sleep(retry_delay.min(remaining)).await;
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for complete snapshot {key}").into());
        }
        retry_delay = (retry_delay * 2).min(Duration::from_millis(500));
    }
}

async fn refresh_snapshot_with_deadline(
    deadline: Instant,
    key: &str,
    refresh: impl std::future::Future<Output = TestResult<()>>,
) -> TestResult<()> {
    let timeout_message = || format!("timed out waiting for complete snapshot {key}");
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(timeout_message().into());
    }
    match tokio::time::timeout(remaining, refresh).await {
        Ok(result) if Instant::now() < deadline => result,
        _ => Err(timeout_message().into()),
    }
}

async fn wait_complete_snapshot_stable(
    kernel: &Kernel,
    key: &str,
    worktree: WorktreeId,
) -> TestResult<Vec<u8>> {
    let deadline = Instant::now() + WAIT;
    let worktree = worktree.to_string();
    let mut stable: Option<(Vec<u8>, Instant)> = None;
    loop {
        let value = kernel
            .deps
            .store
            .read({
                let key = key.to_owned();
                move |conn| fleet_store::kv::get(conn, &key)
            })
            .await?;
        let complete = value.as_deref().is_some_and(|value| {
            serde_json::from_slice::<serde_json::Value>(value)
                .ok()
                .and_then(|snapshot| snapshot["entries"].as_array().cloned())
                .is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        entry["id"].as_str() == Some(worktree.as_str())
                            && entry["fp"].is_object()
                            && entry["status"]["diff"].is_object()
                            && entry["diff_cache"]["committed"].is_object()
                    })
                })
        });
        if complete {
            let value = value.ok_or("complete snapshot disappeared")?;
            match stable.as_ref() {
                Some((previous, since)) if previous == &value => {
                    if since.elapsed() >= SNAPSHOT_STABILITY {
                        return Ok(value);
                    }
                }
                _ => stable = Some((value, Instant::now())),
            }
        } else {
            stable = None;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for complete, stable snapshot {key} for {worktree}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn install_local_branch(project: &Project, name: &str, oid: &str) -> TestResult {
    git(
        &project.mirror_path,
        &["update-ref", &format!("refs/heads/{name}"), oid],
    )?;
    Ok(())
}

fn delta(status: &WorktreeStatus) -> TestResult<&fleet_core::model::LineDelta> {
    status
        .diff
        .as_ref()
        .map(|diff| &diff.committed)
        .ok_or_else(|| "diff status is missing".into())
}

async fn wait_base_upsert(
    sub: &mut Subscription,
    id: WorktreeId,
) -> TestResult<fleet_core::model::Worktree> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match tokio::time::timeout_at(deadline, sub.next()).await? {
            Some(Delivery::Event(event)) => {
                if let EventBody::WorktreeUpserted(row) = &*event.body
                    && row.id == id
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            Some(Delivery::Deltas { .. }) => {}
            None => return Err("bus closed".into()),
        }
    }
}

async fn wait_diff_base(
    kernel: &Kernel,
    id: WorktreeId,
    base: &str,
    added: u32,
) -> TestResult<WorktreeStatus> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = kernel.worktrees.status(id)
            && status
                .diff
                .as_ref()
                .is_some_and(|diff| diff.base == base && diff.committed.added == added)
        {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "diff base {base} with {added} additions did not arrive: {:?}",
                kernel.worktrees.status(id)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn tracked_base_changes_disappears_recovers_and_survives_restart() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("tracked-base");
    init_source(&source)?;
    git(&source, &["commit", "--allow-empty", "-m", "main tip"])?;
    let root = git(&source, &["rev-parse", "HEAD"])?;
    git(&source, &["checkout", "-b", "release"])?;
    let release = commit_file(
        &source,
        "release.txt",
        "release one\nrelease two\n",
        "release",
    )?;
    git(
        &source,
        &["tag", "-a", "release-tag", "-m", "annotated release"],
    )?;
    git(&source, &["checkout", "-b", "feature"])?;
    let head = commit_file(&source, "feature.txt", "one\ntwo\nthree\n", "feature")?;
    git(&source, &["checkout", "main"])?;
    assert_eq!(git(&source, &["rev-parse", "HEAD"])?, root);
    let project = env.add_project(&source).await?;
    install_local_branch(&project, "feature", &head)?;
    let id = env.create_branch(project.id, "feature").await?;
    wait_diff_base(&env.kernel, id, "origin/main", 5).await?;
    let mut snapshot_ids = vec![id];
    install_local_branch(&project, "unpushed-parent", &release)?;
    install_local_branch(&project, "main", &release)?;
    for (requested, expected, branch, added) in [
        (
            "unpushed-parent",
            Some("refs/heads/unpushed-parent"),
            "local-child",
            0,
        ),
        ("release-tag", Some("refs/tags/release-tag"), "tag-child", 0),
        (release.as_str(), None, "sha-child", 2),
        ("main~1", None, "revision-child", 0),
        (
            "refs/heads/main",
            Some("refs/heads/main"),
            "local-main-child",
            0,
        ),
    ] {
        let child = env
            .kernel
            .worktrees
            .create(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project.id,
                None,
                Some(requested.into()),
                Some(branch.into()),
            )
            .await?
            .worktree;
        assert_eq!(
            child.base_branch.as_deref(),
            expected,
            "creation base {requested}"
        );
        wait_diff_base(
            &env.kernel,
            child.id,
            expected.unwrap_or("origin/main"),
            added,
        )
        .await?;
        snapshot_ids.push(child.id);
    }
    let historical = env.kernel.worktrees.get(id).await?.base_ref;
    let cursor = env.kernel.bus().head();
    let mut live = env.subscribe()?;

    let answer = env
        .kernel
        .worktrees
        .set_base(id, Some("release".into()))
        .await?;
    assert_eq!(
        answer.effective_base.as_deref(),
        Some("refs/remotes/origin/release")
    );
    let changed = wait_base_upsert(&mut live, id).await?;
    assert_eq!(
        changed.base_branch.as_deref(),
        Some("refs/remotes/origin/release")
    );
    let persisted = env
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::worktrees::get(conn, id))
        .await?
        .ok_or("stored worktree")?;
    assert_eq!(
        persisted.base_branch, changed.base_branch,
        "publication follows persistence"
    );
    let mut replay = env
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), Some(cursor))
        .map_err(|error| format!("replay subscription: {error:?}"))?;
    assert_eq!(
        wait_base_upsert(&mut replay, id).await?.base_branch,
        changed.base_branch
    );
    wait_diff_base(&env.kernel, id, "refs/remotes/origin/release", 3).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let cursor = env.kernel.bus().head();
    env.kernel
        .worktrees
        .set_base(id, Some("release".into()))
        .await?;
    assert_eq!(
        env.kernel.bus().head(),
        cursor,
        "a no-op setter publishes no event"
    );
    let diffs = env.log.count("diff");
    let refs = env.log.count("for-each-ref");
    let next = env.log.entries().len() + 1;
    env.kernel.worktrees.refresh(vec![id]).await?;
    wait_git_quiet(&env, next).await?;
    assert_eq!(
        env.log.count("diff"),
        diffs,
        "unchanged tracked base reuses diff cache"
    );
    assert_eq!(
        env.log.count("for-each-ref"),
        refs,
        "steady refresh does not resolve refs"
    );
    let refs = env.log.count("for-each-ref");
    let child = env
        .kernel
        .worktrees
        .create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            None,
            Some("refs/remotes/origin/release".into()),
            Some("release-child".into()),
        )
        .await?
        .worktree
        .id;
    wait_diff_base(&env.kernel, child, "refs/remotes/origin/release", 0).await?;
    snapshot_ids.push(child);
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_eq!(
        env.log.count("for-each-ref"),
        refs,
        "known explicit creation bases inherit the shared resolution"
    );

    env.kernel
        .worktrees
        .set_base(id, Some("refs/tags/release-tag".into()))
        .await?;
    wait_diff_base(&env.kernel, id, "refs/tags/release-tag", 3).await?;
    env.kernel.worktrees.set_base(id, None).await?;
    wait_diff_base(&env.kernel, id, "origin/main", 5).await?;
    env.kernel
        .worktrees
        .set_base(id, Some("release".into()))
        .await?;
    wait_diff_base(&env.kernel, id, "refs/remotes/origin/release", 3).await?;

    git(
        &project.mirror_path,
        &["update-ref", "-d", "refs/remotes/origin/release"],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    wait_diff_base(&env.kernel, id, "origin/main", 5).await?;
    assert_eq!(
        env.kernel
            .worktrees
            .read_base(id)
            .await?
            .base_branch
            .as_deref(),
        Some("refs/remotes/origin/release")
    );
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/release", &head],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    wait_diff_base(&env.kernel, id, "refs/remotes/origin/release", 0).await?;
    assert_ne!(release, head);

    wait_git_quiet(&env, env.log.entries().len()).await?;
    let next = env.log.entries().len() + snapshot_ids.len();
    env.kernel.worktrees.refresh(snapshot_ids).await?;
    wait_git_quiet(&env, next).await?;
    wait_complete_snapshot_stable(
        &env.kernel,
        &format!("worktrees.status.v1.{}", project.id),
        id,
    )
    .await?;
    env.kernel.shutdown().await;
    let diffs = env.log.count("diff");
    let restored = open(&env.paths, &env.log, Arc::clone(&env.watch)).await?;
    assert_eq!(
        restored.worktrees.get(id).await?.base_branch.as_deref(),
        Some("refs/remotes/origin/release")
    );
    wait_diff_base(&restored, id, "refs/remotes/origin/release", 0).await?;
    wait_git_quiet_on(&env.log, &restored, env.log.entries().len()).await?;
    assert_eq!(
        env.log.count("diff"),
        diffs,
        "restart reuses matching tracked-base provenance"
    );
    restored.shutdown().await;
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/release", &release],
    )?;
    let moved = open(&env.paths, &env.log, Arc::clone(&env.watch)).await?;
    wait_diff_base(&moved, id, "refs/remotes/origin/release", 3).await?;
    assert_eq!(
        moved.worktrees.get(id).await?.base_ref,
        historical,
        "tracked choice never rewrites creation history"
    );
    assert!(
        env.log.count("diff") > diffs,
        "offline tracked-ref change invalidates persisted diff cache"
    );
    moved.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn tracked_local_base_commit_in_another_checkout_only_rescans_dependents() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("tracked-local");
    init_source(&source)?;
    git(&source, &["checkout", "-b", "release"])?;
    git(&source, &["checkout", "-b", "feature"])?;
    let head = commit_file(&source, "feature.txt", "one\ntwo\n", "feature")?;
    git(&source, &["checkout", "main"])?;
    let project = env.add_project(&source).await?;
    install_local_branch(&project, "feature", &head)?;
    let dependent = env.create_branch(project.id, "feature").await?;
    let unrelated = env.create_branch(project.id, "unrelated").await?;
    let release = env.create_branch(project.id, "release").await?;
    wait_status(&env.kernel, unrelated).await?;
    wait_status(&env.kernel, release).await?;
    env.kernel
        .worktrees
        .set_base(dependent, Some("refs/heads/release".into()))
        .await?;
    wait_diff_base(&env.kernel, dependent, "refs/heads/release", 2).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let before = env.log.dirs_of("status");
    let release_path = env.kernel.worktrees.get(release).await?.path;
    git(&release_path, &["merge", "--no-ff", "--no-edit", "feature"])?;
    env.watch
        .local_refs_changed(&project.mirror_path, &["refs/heads/release"])
        .await;
    wait_diff_base(&env.kernel, dependent, "refs/heads/release", 0).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let unrelated_path = env.kernel.worktrees.get(unrelated).await?.path;
    assert_eq!(
        env.log.dirs_of("status").get(&unrelated_path),
        before.get(&unrelated_path),
        "unrelated worktree must not rescan"
    );
    let refs = env.log.count("for-each-ref");
    env.watch
        .local_refs_changed(&project.mirror_path, &["refs/heads/unrelated"])
        .await;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_eq!(
        env.log.count("for-each-ref"),
        refs,
        "ordinary local commits do not walk repository refs"
    );
    let merged = git(&release_path, &["rev-parse", "HEAD"])?;
    git(
        &project.mirror_path,
        &["update-ref", "-d", "refs/heads/release"],
    )?;
    env.watch
        .local_refs_changed(&project.mirror_path, &["refs/heads/release"])
        .await;
    wait_diff_base(&env.kernel, dependent, "origin/main", 2).await?;
    assert_eq!(
        env.kernel
            .worktrees
            .read_base(dependent)
            .await?
            .base_branch
            .as_deref(),
        Some("refs/heads/release")
    );
    git(
        &project.mirror_path,
        &["update-ref", "refs/heads/release", &merged],
    )?;
    git(&project.mirror_path, &["pack-refs", "--all", "--prune"])?;
    env.watch
        .local_refs_changed(&project.mirror_path, &["refs/heads/release"])
        .await;
    wait_diff_base(&env.kernel, dependent, "refs/heads/release", 0).await?;
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn failed_base_resolution_still_publishes_plain_status_and_later_recovers() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("failed-tracking");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let marker = env.root.join("fail-tracking");
    let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
    let fault = format!(
        "for arg do if [ \"$arg\" = for-each-ref ] && [ -e '{}' ]; then echo 'forced tracking failure' >&2; exit 42; fi; done\n",
        marker.display()
    );
    std::fs::write(
        &env.log.wrapper,
        wrapper.replacen("exec ", &format!("{fault}exec "), 1),
    )?;
    std::fs::write(&marker, "")?;
    let mut sub = env.subscribe()?;
    let id = env.create_branch(project.id, "feature").await?;
    let initial = wait_status_event(&mut sub, id, "plain status without base inputs").await?;
    assert!(initial.head.is_some());
    assert!(initial.diff.is_none());
    let path = env.kernel.worktrees.get(id).await?.path;
    std::fs::write(path.join("new.txt"), "one\n")?;
    git(&path, &["add", "new.txt"])?;
    common::report(&env.watch, &path).await?;
    let plain = wait_status_event(&mut sub, id, "fresh counts while tracking fails").await?;
    assert_eq!(plain.staged, 1);
    assert!(plain.diff.is_none());
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let calls = env.log.entries().len();
    wait_git_quiet(&env, calls).await?;
    assert_eq!(
        env.log.entries().len(),
        calls,
        "failed resolution must not busy-loop"
    );
    std::fs::remove_file(marker)?;
    common::report(&env.watch, &path).await?;
    let recovered = wait_status_event(&mut sub, id, "diff after base resolution recovers").await?;
    assert_eq!(
        recovered.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(1)
    );
    env.kernel.shutdown().await;
    Ok(())
}

async fn retained_diff_is_replaced_after_resolution(restart_stale: bool) -> TestResult {
    let mut env = Env::new().await?;
    let source = env.source_path("retained-diff");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let id = env.create_branch(project.id, "feature").await?;
    wait_status(&env.kernel, id).await?;
    let path = env.kernel.worktrees.get(id).await?.path;
    let file = path.join("new.txt");
    std::fs::write(&file, "one\n")?;
    git(&path, &["add", "new.txt"])?;
    env.kernel.worktrees.refresh(vec![id]).await?;
    let deadline = Instant::now() + WAIT;
    loop {
        if env
            .kernel
            .worktrees
            .status(id)
            .and_then(|s| s.diff)
            .is_some_and(|d| d.uncommitted.added == 1)
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err("initial dirty diff did not arrive".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scan = env.log.entries().len() + 1;
    env.kernel.worktrees.refresh(vec![id]).await?;
    wait_git_quiet(&env, scan).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    wait_snapshot(&env.kernel, &key).await?;
    env.kernel.shutdown().await;

    let marker = env.root.join("unresolved-base");
    let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
    let fault = format!(
        "for arg do if [ \"$arg\" = for-each-ref ] && [ -e '{}' ]; then echo 'forced tracking failure' >&2; exit 42; fi; done\n",
        marker.display()
    );
    std::fs::write(
        &env.log.wrapper,
        wrapper.replacen("exec ", &format!("{fault}exec "), 1),
    )?;
    std::fs::write(&marker, "")?;
    env.watch = FakeWatchSource::new();
    let scan = env.log.entries().len() + 1;
    env.kernel = open(&env.paths, &env.log, Arc::clone(&env.watch)).await?;
    wait_git_quiet(&env, scan).await?;
    assert_eq!(
        env.kernel
            .worktrees
            .status(id)
            .and_then(|s| s.diff)
            .map(|d| d.uncommitted.added),
        Some(1),
        "retain the published diff while unresolved"
    );
    let mut sub = env.subscribe()?;
    std::fs::write(&file, "one\ntwo\nthree\n")?;
    common::report(&env.watch, &path).await?;
    let plain = wait_status_event(&mut sub, id, "counts with retained stale diff").await?;
    assert_eq!((plain.staged, plain.unstaged), (1, 1));
    assert_eq!(plain.diff.ok_or("retained diff")?.uncommitted.added, 1);

    // A settled fingerprint makes restart's decision depend on stale diff
    // provenance, rather than an incidental checkout/index timestamp change.
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scan = env.log.entries().len() + 1;
    env.kernel.worktrees.refresh(vec![id]).await?;
    wait_git_quiet(&env, scan).await?;
    let deadline = Instant::now() + WAIT;
    loop {
        let saved = wait_snapshot(&env.kernel, &key).await?;
        let snapshot: serde_json::Value = serde_json::from_slice(&saved)?;
        if snapshot["entries"][0]["diff_stale"] == true
            && snapshot["entries"][0]["status"]["unstaged"] == 1
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err("stale diff was not persisted".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if restart_stale {
        env.kernel.shutdown().await;
        std::fs::remove_file(&marker)?;
        std::fs::write(&env.log.log, "")?;
        env.watch = FakeWatchSource::new();
        env.kernel = open(&env.paths, &env.log, Arc::clone(&env.watch)).await?;
    } else {
        std::fs::remove_file(&marker)?;
        env.watch.refs_changed(&project.mirror_path).await;
    }
    let deadline = Instant::now() + WAIT;
    loop {
        if env
            .kernel
            .worktrees
            .status(id)
            .and_then(|s| s.diff)
            .is_some_and(|d| d.uncommitted.added == 3)
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "stale diff survived resolution (restart={restart_stale}): {:?}",
                env.kernel.worktrees.status(id)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(env.log.count("status") > 0);
    env.kernel.shutdown().await;
    let saved = wait_snapshot(&env.kernel, &key).await?;
    let snapshot: serde_json::Value = serde_json::from_slice(&saved)?;
    assert_eq!(
        snapshot["entries"][0]["diff_stale"], false,
        "successful diff clears persisted staleness"
    );
    Ok(())
}

#[tokio::test]
async fn resolving_a_base_replaces_a_retained_stale_uncommitted_diff() -> TestResult {
    retained_diff_is_replaced_after_resolution(false).await
}

#[tokio::test]
async fn restart_rescans_a_stale_diff_even_with_unchanged_head_base_and_fingerprint() -> TestResult
{
    retained_diff_is_replaced_after_resolution(true).await
}

#[tokio::test]
async fn boot_starts_mirror_and_repository_watchers_before_resolving_bases() -> TestResult {
    let mut env = Env::new().await?;
    let source = env.source_path("boot-order");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let owned = env.create_branch(project.id, "feature").await?;
    let attached = env
        .kernel
        .worktrees
        .attach(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            source.clone(),
            None,
        )
        .await?
        .worktree
        .id;
    wait_status(&env.kernel, owned).await?;
    wait_status(&env.kernel, attached).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scan = env.log.entries().len() + 2;
    env.kernel.worktrees.refresh(vec![owned, attached]).await?;
    wait_git_quiet(&env, scan).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    wait_snapshot(&env.kernel, &key).await?;
    env.kernel.shutdown().await;
    std::fs::write(&env.log.log, "")?;
    let watcher = Arc::new(LoggedWatchSource {
        source: FakeWatchSource::new(),
        log: env.log.log.clone(),
        gate: None,
    });
    env.kernel = Kernel::open_with_watch_source(
        env.paths.clone(),
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(env.log.wrapper.clone()),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        watcher,
    )
    .await?;
    // Kernel::open returns while boot continues in the background. Wait for
    // its first tracking query, then let the repository-wide passes settle.
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == 0 {
        if Instant::now() >= deadline {
            return Err("boot tracking did not run".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let entries = env.log.entries();
    let starts: Vec<_> = entries
        .iter()
        .enumerate()
        .filter(|(_, (_, call))| call == "watch-start")
        .collect();
    assert_eq!(starts.len(), 2, "one mirror and one repository watcher");
    for repository in [project.mirror_path, source.join(".git")] {
        let start = starts
            .iter()
            .find(|(_, (path, _))| *path == repository)
            .ok_or("watcher start missing")?
            .0;
        assert!(
            entries
                .iter()
                .enumerate()
                .any(|(position, (_, call))| position > start && call == "for-each-ref")
        );
    }
    let last_start = starts
        .iter()
        .map(|(position, _)| *position)
        .max()
        .ok_or("no watchers")?;
    let first_tracking = entries
        .iter()
        .position(|(_, call)| call == "for-each-ref")
        .ok_or("no boot tracking pass")?;
    assert!(
        last_start < first_tracking,
        "all watchers must precede boot tracking: {entries:?}"
    );
    assert_eq!(
        env.log.count("status"),
        0,
        "unchanged statuses retain cheap restart"
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn a_recreated_loose_or_packed_local_default_is_discovered_by_a_status_scan() -> TestResult {
    for packed in [false, true] {
        let env = Env::new().await?;
        let source = env.source_path("recreated-base");
        let root = init_source(&source)?;
        let project = env.add_project(&source).await?;
        assert_eq!(project.default_branch, "main");
        git(&source, &["branch", "-m", "main", "topic"])?;
        commit_file(&source, "topic.txt", "one\ntwo\n", "topic")?;
        let id = env
            .kernel
            .worktrees
            .attach(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project.id,
                source.clone(),
                None,
            )
            .await?
            .worktree
            .id;
        let initial = wait_status(&env.kernel, id).await?;
        let diff = initial.diff.ok_or("no-base diff")?;
        assert!(diff.base.is_empty());
        assert!(diff.committed.is_empty());
        wait_git_quiet(&env, env.log.entries().len()).await?;
        let calls = env.log.entries().len();
        env.kernel.worktrees.refresh(vec![id]).await?;
        wait_git_quiet(&env, calls + 1).await?;
        assert_eq!(
            env.log.entries().len() - calls,
            1,
            "a still-absent base needs only git status"
        );

        // This local branch has no tracked checkout and no watcher event.
        git(&source, &["branch", "main", &root])?;
        if packed {
            git(&source, &["pack-refs", "--all", "--prune"])?;
        }
        let mut sub = env.subscribe()?;
        env.kernel.worktrees.refresh(vec![id]).await?;
        let changed = wait_status_event(&mut sub, id, "recreated local base").await?;
        let diff = changed.diff.ok_or("recreated-base diff")?;
        assert_eq!(diff.base, "main", "packed={packed}");
        assert_eq!(diff.committed.added, 2, "packed={packed}");
        wait_git_quiet(&env, env.log.entries().len()).await?;
        let calls = env.log.entries().len();
        env.kernel.worktrees.refresh(vec![id]).await?;
        wait_git_quiet(&env, calls + 1).await?;
        assert_eq!(
            env.log.entries().len() - calls,
            1,
            "unchanged recreated base needs only git status"
        );
        env.kernel.shutdown().await;
    }
    Ok(())
}

async fn late_watcher_reloads_tracking_and_diff(attached: bool) -> TestResult {
    let mut env = Env::new().await?;
    let source = env.source_path("late-watcher");
    let (_root, base, upstream, head) = make_fast_forward_graph(&source)?;
    let project = env.add_project(&source).await?;
    let (id, repository) = if attached {
        git(
            &source,
            &[
                "remote",
                "add",
                "origin",
                &format!("file://{}", source.display()),
            ],
        )?;
        git(&source, &["update-ref", "refs/remotes/origin/main", &base])?;
        let checkout = env.root.join("feature-checkout");
        git(
            &source,
            &[
                "worktree",
                "add",
                checkout.to_str().ok_or("path")?,
                "feature",
            ],
        )?;
        (
            env.kernel
                .worktrees
                .attach(
                    &fleet_daemon::ctx::RequestCtx::internal(),
                    project.id,
                    checkout,
                    None,
                )
                .await?
                .worktree
                .id,
            source.join(".git"),
        )
    } else {
        install_local_branch(&project, "feature", &head)?;
        (
            env.create_branch(project.id, "feature").await?,
            project.mirror_path.clone(),
        )
    };
    let path = env.kernel.worktrees.get(id).await?.path;
    git(
        &repository,
        &["update-ref", "refs/remotes/origin/upstream", &base],
    )?;
    git(
        &path,
        &["branch", "--set-upstream-to=origin/upstream", "feature"],
    )?;
    wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scan = env.log.entries().len() + 1;
    env.kernel.worktrees.refresh(vec![id]).await?;
    wait_git_quiet(&env, scan).await?;
    let initial = env.kernel.worktrees.status(id).ok_or("initial status")?;
    assert_eq!(initial.behind, 0);
    assert_eq!(delta(&initial)?.added, 1);
    wait_snapshot(&env.kernel, &format!("worktrees.status.v1.{}", project.id)).await?;
    env.kernel.shutdown().await;
    std::fs::write(&env.log.log, "")?;

    let gate = Arc::new(WatchStartGate::default());
    let _release = ReleaseWatchOnDrop(Arc::clone(&gate));
    let fake = FakeWatchSource::new();
    let watcher = Arc::new(LoggedWatchSource {
        source: Arc::clone(&fake),
        log: env.log.log.clone(),
        gate: Some(Arc::clone(&gate)),
    });
    env.kernel = Kernel::open_with_watch_source(
        env.paths.clone(),
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(env.log.wrapper.clone()),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        watcher,
    )
    .await?;
    tokio::time::timeout(WAIT, gate.entered.notified()).await?;
    let restored_diff = env
        .kernel
        .worktrees
        .status(id)
        .ok_or("adopted snapshot")?
        .diff;
    assert!(restored_diff.is_some());
    let tracking_before_read = env.log.count("for-each-ref");
    let base = env.kernel.worktrees.read_base(id).await?;
    assert!(
        base.effective_base.is_none(),
        "watcher gate holds boot before base resolution"
    );
    assert_eq!(
        env.kernel
            .worktrees
            .status(id)
            .ok_or("status after read")?
            .diff,
        restored_diff,
        "reading unresolved base must preserve the adopted diff"
    );
    assert_eq!(
        env.log.count("for-each-ref"),
        tracking_before_read,
        "reading unresolved base must not start a ref walk"
    );
    // No sleep guesses: the boot tracking query cannot occur until the
    // watch-start wait expired, because the gate has not been released.
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == 0 {
        if Instant::now() >= deadline {
            return Err("boot did not proceed past held watcher".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_eq!(
        fake.started(),
        0,
        "watcher is still held past the boot wait"
    );
    assert_eq!(
        env.log.count("status"),
        0,
        "boot adopted the unchanged snapshot"
    );
    assert_eq!(
        env.kernel
            .worktrees
            .status(id)
            .ok_or("restored status")?
            .behind,
        0
    );
    let diffs = env.log.count("diff");
    let tracking = env.log.count("for-each-ref");
    // A fetch moves both refs while nobody is watching. HEAD and all
    // fingerprinted files stay unchanged, so fingerprint-only catch-up misses it.
    git(
        &repository,
        &["update-ref", "refs/remotes/origin/main", &head],
    )?;
    git(
        &repository,
        &["update-ref", "refs/remotes/origin/upstream", &upstream],
    )?;
    gate.release();
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = env.kernel.worktrees.status(id)
            && status.behind == 1
            && status.head.as_deref() == Some(head.as_str())
            && status
                .diff
                .as_ref()
                .is_some_and(|diff| diff.committed.is_empty())
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "late watcher kept stale refs (attached={attached}): {:?}",
                env.kernel.worktrees.status(id)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(fake.started(), 1);
    assert!(
        env.log.count("for-each-ref") > tracking,
        "catch-up re-read refs"
    );
    assert!(
        env.log.count("diff") > diffs,
        "catch-up recomputed committed stats"
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn a_late_mirror_watcher_catches_base_and_upstream_moves_without_refresh() -> TestResult {
    late_watcher_reloads_tracking_and_diff(false).await
}

#[tokio::test]
async fn a_late_repository_watcher_catches_base_and_upstream_moves_without_refresh() -> TestResult {
    late_watcher_reloads_tracking_and_diff(true).await
}

async fn restart_with_changed_refs(attached: bool, move_base: bool) -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("restart-refs");
    let root = init_source(&source)?;
    let a = commit_file(&source, "a.txt", "a\n", "base A")?;
    git(&source, &["checkout", "-b", "feature"])?;
    let head = commit_file(&source, "feature.txt", "one\ntwo\n", "feature")?;
    let next_head = commit_file(&source, "later.txt", "a\nb\nc\nd\n", "later head")?;
    git(&source, &["branch", "future", &next_head])?;
    git(&source, &["reset", "--hard", &head])?;
    git(&source, &["checkout", "-b", "side", &root])?;
    let b = commit_file(&source, "b.txt", "b\n", "base B")?;
    git(&source, &["checkout", "main"])?;
    let project = env.add_project(&source).await?;
    let (id, repository) = if attached {
        git(
            &source,
            &[
                "remote",
                "add",
                "origin",
                &format!("file://{}", source.display()),
            ],
        )?;
        git(&source, &["update-ref", "refs/remotes/origin/main", &a])?;
        git(&source, &["update-ref", "refs/remotes/origin/side", &b])?;
        let path = env.root.join("feature-checkout");
        git(
            &source,
            &["worktree", "add", path.to_str().ok_or("path")?, "feature"],
        )?;
        (
            env.kernel
                .worktrees
                .attach(
                    &fleet_daemon::ctx::RequestCtx::internal(),
                    project.id,
                    path,
                    None,
                )
                .await?
                .worktree
                .id,
            source.join(".git"),
        )
    } else {
        install_local_branch(&project, "feature", &head)?;
        (
            env.create_branch(project.id, "feature").await?,
            project.mirror_path.clone(),
        )
    };
    let path = env.kernel.worktrees.get(id).await?.path;
    git(
        &path,
        &["branch", "--set-upstream-to=origin/main", "feature"],
    )?;
    wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scan = env.log.entries().len() + 1;
    env.kernel.worktrees.refresh(vec![id]).await?;
    wait_git_quiet(&env, scan).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    wait_snapshot(&env.kernel, &key).await?;
    assert_eq!(
        delta(&env.kernel.worktrees.status(id).ok_or("status")?)?.added,
        2
    );
    env.kernel.shutdown().await;

    if move_base {
        git(&repository, &["update-ref", "refs/remotes/origin/main", &b])?;
        git(
            &path,
            &["branch", "--set-upstream-to=origin/side", "feature"],
        )?;
    } else {
        // Direct ref updates leave the checkout/admin fingerprint unchanged.
        git(
            &repository,
            &["update-ref", "refs/heads/feature", &next_head],
        )?;
    }
    std::fs::write(&env.log.log, "")?;
    let kernel = open(&env.paths, &env.log, FakeWatchSource::new()).await?;
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = kernel.worktrees.status(id)
            && status.behind == u32::from(move_base)
            && status.head.as_deref()
                == Some(if move_base {
                    head.as_str()
                } else {
                    next_head.as_str()
                })
            && status
                .diff
                .as_ref()
                .is_some_and(|diff| diff.committed.added == if move_base { 3 } else { 6 })
        {
            break;
        }
        if Instant::now() > deadline {
            return Err(format!("restart kept stale tracking/diff: attached={attached}, move_base={move_base}, status={:?}", kernel.worktrees.status(id)).into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        env.log.count("diff") > 0,
        "restart must recompute the invalid committed cache"
    );
    kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn restart_refreshes_non_ff_base_and_upstream_changes_without_manual_refresh() -> TestResult {
    for attached in [false, true] {
        restart_with_changed_refs(attached, true).await?;
    }
    Ok(())
}

#[tokio::test]
async fn restart_queues_tracking_only_head_changes_after_watchers_start() -> TestResult {
    for attached in [false, true] {
        restart_with_changed_refs(attached, false).await?;
    }
    Ok(())
}

#[tokio::test]
async fn scanning_another_checkout_notices_loose_and_packed_local_base_moves() -> TestResult {
    for packed in [false, true] {
        let env = Env::new().await?;
        let source = env.source_path("untracked-main");
        init_source(&source)?;
        let feature_path = env.root.join("feature-checkout");
        git(
            &source,
            &[
                "worktree",
                "add",
                "-b",
                "feature",
                feature_path.to_str().ok_or("path")?,
            ],
        )?;
        commit_file(&feature_path, "feature.txt", "one\ntwo\n", "feature")?;
        let project = env.add_project(&source).await?;
        let feature = env
            .kernel
            .worktrees
            .attach(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project.id,
                feature_path,
                None,
            )
            .await?
            .worktree
            .id;
        assert_eq!(delta(&wait_status(&env.kernel, feature).await?)?.added, 2);
        wait_git_quiet(&env, env.log.entries().len()).await?;
        let mut sub = env.subscribe()?;
        // Main has no attached row and sends no watcher event.
        git(&source, &["merge", "--no-ff", "--no-edit", "feature"])?;
        if packed {
            git(&source, &["pack-refs", "--all", "--prune"])?;
        }
        let tracking_before = env.log.count("for-each-ref");
        env.kernel.worktrees.refresh(vec![feature]).await?;
        let changed =
            wait_status_event(&mut sub, feature, "base moved in an untracked checkout").await?;
        assert!(delta(&changed)?.is_empty(), "packed={packed}");
        wait_git_quiet(&env, env.log.entries().len()).await?;
        assert_eq!(
            env.log.count("for-each-ref") - tracking_before,
            1,
            "packed={packed}"
        );
        let calls = env.log.entries().len();
        let status_before = env.log.count("status");
        env.kernel.worktrees.refresh(vec![feature]).await?;
        let deadline = Instant::now() + WAIT;
        while env.log.count("status") == status_before {
            if Instant::now() > deadline {
                return Err("unchanged local-base scan timed out".into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        wait_git_quiet(&env, calls).await?;
        assert_eq!(
            env.log.entries().len() - calls,
            1,
            "unchanged local base needs only git status"
        );
        env.kernel.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn reresolving_an_admin_in_the_same_repository_keeps_committed_cache() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("same-repository");
    init_source(&source)?;
    let checkout = env.root.join("feature-checkout");
    git(
        &source,
        &[
            "worktree",
            "add",
            "-b",
            "feature",
            checkout.to_str().ok_or("path")?,
        ],
    )?;
    commit_file(&checkout, "feature.txt", "feature\n", "feature")?;
    let project = env.add_project(&source).await?;
    let id = env
        .kernel
        .worktrees
        .attach(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            checkout.clone(),
            None,
        )
        .await?
        .worktree
        .id;
    let before = wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let gitfile = std::fs::read_to_string(checkout.join(".git"))?;
    let old_admin = PathBuf::from(gitfile.trim().strip_prefix("gitdir: ").ok_or("gitdir")?);
    let new_admin = old_admin
        .parent()
        .ok_or("admin parent")?
        .join("renamed-admin");
    std::fs::rename(&old_admin, &new_admin)?;
    std::fs::write(
        checkout.join(".git"),
        format!("gitdir: {}\n", new_admin.display()),
    )?;
    let status_before = env.log.count("status");
    let diff_before = env.log.count("diff");
    env.kernel.worktrees.refresh(vec![id]).await?;
    let deadline = Instant::now() + WAIT;
    // One scan detects the stale admin; the resolved attachment gets another.
    while env.log.count("status") - status_before < 2 {
        if Instant::now() > deadline {
            return Err("same-repository re-resolution timed out".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_eq!(env.log.count("diff"), diff_before);
    assert_eq!(
        env.kernel
            .worktrees
            .status(id)
            .and_then(|status| status.diff),
        before.diff
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn reresolving_an_attachment_to_a_new_repository_discards_diff_caches() -> TestResult {
    for changed_base in [false, true] {
        let env = Env::new().await?;
        let source = env.source_path("repository-source");
        init_source(&source)?;
        git(&source, &["checkout", "-b", "feature"])?;
        let head = commit_file(&source, "feature.txt", "one\ntwo\n", "feature")?;
        git(&source, &["checkout", "main"])?;
        let url = format!("file://{}", source.display());
        let project = env
            .kernel
            .projects
            .add(
                &fleet_daemon::ctx::RequestCtx::internal(),
                None,
                ProjectSource::Remote { url: url.clone() },
                None,
            )
            .await?;
        let old_repo = env.root.join("old-repo");
        let new_repo = env.root.join("new-repo");
        let tracked = env.root.join("tracked");
        let replacement = env.root.join("replacement");
        for (repo, checkout, branch) in [
            (&old_repo, &tracked, "old-feature"),
            (&new_repo, &replacement, "new-feature"),
        ] {
            git(
                &source,
                &["clone", "-q", &url, repo.to_str().ok_or("path")?],
            )?;
            git(
                repo,
                &[
                    "worktree",
                    "add",
                    "-b",
                    branch,
                    checkout.to_str().ok_or("path")?,
                    "origin/feature",
                ],
            )?;
        }
        if changed_base {
            git(
                &new_repo,
                &["update-ref", "refs/remotes/origin/main", &head],
            )?;
        }
        let id = env
            .kernel
            .worktrees
            .attach(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project.id,
                tracked.clone(),
                None,
            )
            .await?
            .worktree
            .id;
        assert_eq!(delta(&wait_status(&env.kernel, id).await?)?.added, 2);
        wait_git_quiet(&env, env.log.entries().len()).await?;
        let saved = env.root.join("saved-old-checkout");
        git(
            &old_repo,
            &[
                "worktree",
                "move",
                tracked.to_str().ok_or("path")?,
                saved.to_str().ok_or("path")?,
            ],
        )?;
        git(
            &new_repo,
            &[
                "worktree",
                "move",
                replacement.to_str().ok_or("path")?,
                tracked.to_str().ok_or("path")?,
            ],
        )?;
        let mut sub = env.subscribe()?;
        let diff_before = env.log.count("diff");
        env.kernel.worktrees.refresh(vec![id]).await?;
        let changed =
            wait_status_event(&mut sub, id, "status after repository replacement").await?;
        assert_eq!(changed.branch.as_deref(), Some("new-feature"));
        assert_eq!(delta(&changed)?.added, if changed_base { 0 } else { 2 });
        wait_git_quiet(&env, env.log.entries().len()).await?;
        assert!(
            env.log.count("diff") > diff_before,
            "a new common dir must recompute even with identical HEAD/base oids"
        );
        env.kernel.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn diff_failure_still_publishes_fresh_status_and_retries() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("diff-failure");
    init_source(&source)?;
    git(&source, &["tag", "comparison"])?;
    let project = env.add_project(&source).await?;
    let id = env.create_branch(project.id, "feature").await?;
    let previous = wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let marker = env.root.join("fail-diff");
    let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
    let fault = format!(
        "for arg do if [ \"$arg\" = diff ] && [ -e '{}' ]; then echo 'forced diff failure' >&2; exit 42; fi; done\n",
        marker.display()
    );
    std::fs::write(
        &env.log.wrapper,
        wrapper.replacen("exec ", &format!("{fault}exec "), 1),
    )?;
    std::fs::write(&marker, "")?;
    let path = env.kernel.worktrees.get(id).await?.path;
    let new_head = commit_file(&path, "new.txt", "new commit\n", "advance HEAD")?;
    let mut sub = env.subscribe()?;
    common::report(&env.watch, &path).await?;
    let fresh = wait_status_event(&mut sub, id, "plain status despite diff failure").await?;
    assert_eq!(fresh.head.as_deref(), Some(new_head.as_str()));
    assert_eq!(fresh.diff, previous.diff);
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let diff_calls = env.log.count("diff");
    assert_no_status_event(&mut sub, id, Duration::from_millis(1500)).await?;
    assert_eq!(
        env.log.count("diff"),
        diff_calls,
        "no immediate failure retry loop"
    );
    std::fs::remove_file(&marker)?;
    common::report(&env.watch, &path).await?;
    let recovered = wait_status_event(&mut sub, id, "diff retry recovered").await?;
    assert_eq!(delta(&recovered)?.added, 1);
    wait_git_quiet(&env, env.log.entries().len()).await?;
    std::fs::write(&marker, "")?;
    let mut changed_base = env.subscribe()?;
    env.kernel
        .worktrees
        .set_base(id, Some("refs/tags/comparison".into()))
        .await?;
    let cleared = tokio::time::timeout(
        Duration::from_secs(1),
        wait_status_event(
            &mut changed_base,
            id,
            "base-change invalidation despite diff failure",
        ),
    )
    .await
    .map_err(|_| "base change must publish diff invalidation even when the next diff fails")??;
    assert!(
        cleared.diff.is_none(),
        "clients must discard counts for the previous base"
    );
    assert_eq!(cleared.head, recovered.head);
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert!(
        env.kernel
            .worktrees
            .status(id)
            .ok_or("status")?
            .diff
            .is_none()
    );
    assert_no_status_event(&mut changed_base, id, Duration::from_millis(1500)).await?;
    std::fs::remove_file(&marker)?;
    env.kernel.worktrees.refresh(vec![id]).await?;
    let refreshed =
        wait_status_event(&mut changed_base, id, "new comparison diff recovered").await?;
    assert_eq!(
        refreshed.diff.as_ref().map(|diff| diff.base.as_str()),
        Some("refs/tags/comparison")
    );
    assert_eq!(delta(&refreshed)?.added, 1);
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn attached_main_commit_refreshes_the_local_fallback_base() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("local-fallback");
    init_source(&source)?;
    let feature_path = env.root.join("feature-checkout");
    git(
        &source,
        &[
            "worktree",
            "add",
            "-b",
            "feature",
            feature_path.to_str().ok_or("path")?,
        ],
    )?;
    commit_file(&feature_path, "feature.txt", "one\ntwo\n", "feature")?;
    let project = env.add_project(&source).await?;
    let main = env
        .kernel
        .worktrees
        .attach(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            source.clone(),
            None,
        )
        .await?
        .worktree
        .id;
    let feature = env
        .kernel
        .worktrees
        .attach(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            feature_path,
            None,
        )
        .await?
        .worktree
        .id;
    let initial = wait_status(&env.kernel, feature).await?;
    assert_eq!(
        initial.diff.as_ref().map(|diff| diff.base.as_str()),
        Some("main")
    );
    assert_eq!(delta(&initial)?.added, 2);
    wait_status(&env.kernel, main).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let mut sub = env.subscribe()?;
    let tracking_before = env.log.count("for-each-ref");
    let merge_base_before = env.log.count("merge-base");
    git(&source, &["merge", "--no-ff", "--no-edit", "feature"])?;
    // Only the committing checkout's metadata event is delivered: no remote
    // ref notification and no manual status/tracking refresh.
    common::report(&env.watch, &source).await?;
    let changed = wait_status_event(&mut sub, feature, "local main base advanced").await?;
    assert!(delta(&changed)?.is_empty());
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_eq!(env.log.count("for-each-ref") - tracking_before, 1);
    assert_eq!(
        env.log.count("merge-base") - merge_base_before,
        0,
        "changed ahead counts already require a rescan without an ancestry proof"
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn overflow_sweeps_idle_checkouts_and_prioritizes_the_lease() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("overflow");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let mut ids = Vec::new();
    for branch in ["one", "two", "three", "four", "live"] {
        let id = env.create_branch(project.id, branch).await?;
        wait_status(&env.kernel, id).await?;
        ids.push(id);
    }
    let service = &env.kernel.worktrees;
    let live = ids[4];
    let live_path = service.get(live).await?.path;
    let lease = service.lease(live)?;
    tokio::time::timeout(WAIT, service.wait_for_status_idle()).await?;
    let before = env.log.dirs_of("status");
    let calls = env.log.entries().len();
    let log = env.root.join("waves");
    let _trace = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(std::fs::File::create(&log)?))
            .finish(),
    );
    let mut sub = env.subscribe()?;
    let mut idle_events = env.subscribe()?;
    std::fs::write(service.get(ids[0]).await?.path.join("root.txt"), "edit")?;
    std::fs::write(live_path.join("root.txt"), "new")?;
    env.watch
        .emit(&project.mirror_path, fleet_git::WatchEvent::Overflow)
        .await;
    wait_status_event(&mut sub, live, "leased checkout").await?;
    let changed = wait_status_event(&mut idle_events, ids[0], "idle checkout").await?;
    assert_eq!(changed.unstaged, 1);
    tokio::time::timeout(WAIT, service.wait_for_status_idle()).await?;
    // It does not wait behind the idle checkouts: at most two of them start first.
    let entries = env.log.entries();
    let mut scans = entries[calls..].iter().filter(|(_, name)| name == "status");
    let place = scans.position(|(dir, _)| *dir == live_path);
    assert!(place.is_some_and(|place| place <= 2), "{place:?}");
    let after = env.log.dirs_of("status");
    assert_eq!(before.len(), ids.len());
    for (path, count) in before {
        assert_eq!(after[&path], count + 1);
    }
    // Changes that the watcher names take the same way, also beside an overflow.
    let mut names = Vec::new();
    for id in ids {
        let path = service.get(id).await?.path;
        names.push(path.file_name().ok_or("name")?.to_string_lossy().into());
    }
    env.watch
        .emit(
            &project.mirror_path,
            fleet_git::WatchEvent::WorktreesDirty(names),
        )
        .await;
    crate::wait::wait_for("the group of names", || async {
        let waves = std::fs::read_to_string(&log).ok()?;
        waves
            .contains("cause=\"names\" background=1 sweep=4")
            .then_some(())
    })
    .await;
    let waves = std::fs::read_to_string(log)?;
    assert!(
        waves.contains("cause=\"overflow\" background=1 sweep=4"),
        "{waves}"
    );
    drop(lease);
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn status_events_include_changed_diff_and_unchanged_rescans_are_silent() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("events");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let mut sub = env.subscribe()?;
    let id = env.create_branch(project.id, "feature").await?;

    let initial = wait_status_event(&mut sub, id, "initial diff status").await?;
    let initial_diff = initial.diff.expect("status event carries diff stats");
    assert!(initial_diff.committed.is_empty());
    assert!(initial_diff.uncommitted.is_empty());

    std::fs::write(
        env.kernel.worktrees.get(id).await?.path.join("new.txt"),
        "one\ntwo\n",
    )?;
    common::report(&env.watch, &env.kernel.worktrees.get(id).await?.path).await?;
    let changed = wait_status_event(&mut sub, id, "changed diff status").await?;
    let changed_diff = changed
        .diff
        .as_ref()
        .expect("changed event carries diff stats");
    assert_eq!(changed_diff.uncommitted.added, 2);
    assert_eq!(changed_diff.uncommitted.files, 1);

    let status_calls = env.log.count("status");
    env.kernel.worktrees.refresh(vec![id]).await?;
    let deadline = Instant::now() + WAIT;
    while env.log.count("status") == status_calls {
        if Instant::now() >= deadline {
            return Err("timed out waiting for unchanged status rescan".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_no_status_event(&mut sub, id, Duration::from_millis(1500)).await?;
    assert_eq!(
        env.kernel
            .worktrees
            .status(id)
            .and_then(|status| status.diff),
        Some(changed_diff.clone()),
        "an unchanged rescan preserves the same diff stats"
    );
    Ok(())
}

#[tokio::test]
async fn a_pre_diff_snapshot_gets_one_background_diff_refresh() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("legacy-snapshot");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let id = env.create_branch(project.id, "feature").await?;
    wait_status(&env.kernel, id).await?;

    // Wait for the initial status work to go quiet, then force a second scan
    // so the snapshot can safely be adopted after restart.
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let before = env.log.count("status");
    env.kernel.worktrees.refresh(vec![id]).await?;
    let deadline = Instant::now() + WAIT;
    while env.log.count("status") == before {
        if Instant::now() >= deadline {
            return Err("timed out waiting for fingerprinting status scan".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;

    let key = format!("worktrees.status.v1.{}", project.id);
    // Require this worktree's persisted fingerprint and diff cache, then wait
    // for that row to remain unchanged beyond the writer's debounce window.
    // Build the legacy fixture from the bytes the positive check observed.
    let saved = wait_complete_snapshot_stable(&env.kernel, &key, id).await?;
    let mut old: serde_json::Value = serde_json::from_slice(&saved)?;
    let entries = old["entries"]
        .as_array_mut()
        .ok_or("snapshot entries missing")?;
    assert_eq!(entries.len(), 1);
    let saved = entries.first_mut().ok_or("snapshot entry missing")?;
    saved
        .as_object_mut()
        .ok_or("snapshot entry is not an object")?
        .remove("diff_cache");
    saved["status"]
        .as_object_mut()
        .ok_or("saved status is not an object")?
        .remove("diff");
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::PutKv {
            key: key.clone(),
            value: serde_json::to_vec(&old)?,
        })
        .await?;

    env.kernel.shutdown().await;
    assert_eq!(
        env.kernel
            .deps
            .store
            .read({
                let key = key.clone();
                move |conn| fleet_store::kv::get(conn, &key)
            })
            .await?,
        Some(serde_json::to_vec(&old)?),
        "shutdown must not replace the deliberately old snapshot"
    );
    std::fs::write(&env.log.log, "")?;
    let kernel = open(&env.paths, &env.log, FakeWatchSource::new()).await?;
    let restored = wait_status(&kernel, id).await?;
    assert!(restored.diff.is_some(), "legacy snapshot is backfilled");
    let deadline = Instant::now() + WAIT;
    while env.log.count("status") == 0 || kernel.deps.git.stats().in_flight != 0 {
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for one refresh:\n{}", env.log.raw()).into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet_on(&env.log, &kernel, env.log.entries().len()).await?;
    assert_eq!(
        env.log.count("status"),
        1,
        "one background scan backfills diff"
    );
    kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn a_vanished_attached_checkout_drops_its_published_diff() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("vanished-diff");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let checkout = env.root.join("vanished-checkout");
    git(
        &source,
        &[
            "worktree",
            "add",
            "-b",
            "feature",
            checkout.to_str().ok_or("path")?,
        ],
    )?;
    commit_file(&checkout, "feature.txt", "one\ntwo\n", "feature")?;
    let id = env
        .kernel
        .worktrees
        .attach(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            checkout.clone(),
            None,
        )
        .await?
        .worktree
        .id;
    assert_eq!(delta(&wait_status(&env.kernel, id).await?)?.added, 2);
    std::fs::remove_dir_all(&checkout)?;
    env.kernel.worktrees.refresh(vec![id]).await?;
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = env.kernel.worktrees.status(id)
            && status.missing
        {
            assert!(status.diff.is_none());
            break;
        }
        if Instant::now() >= deadline {
            return Err("missing status did not arrive".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    env.kernel.shutdown().await;
    Ok(())
}

struct ReleaseGitOnDrop(PathBuf);

impl Drop for ReleaseGitOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "");
    }
}

#[tokio::test]
async fn boot_resolves_repository_bases_concurrently_with_a_bound_of_four() -> TestResult {
    let mut env = Env::new().await?;
    let mut projects = Vec::new();
    let mut ids = Vec::new();
    for n in 0..3 {
        let source = env.source_path(&format!("parallel-boot-{n}"));
        init_source(&source)?;
        let project = env.add_project(&source).await?;
        ids.push(env.create_branch(project.id, "feature").await?);
        projects.push(project);
    }
    for n in 0..5 {
        let source = env.source_path(&format!("parallel-boot-attached-{n}"));
        init_source(&source)?;
        let project = env.add_project(&source).await?;
        let attached = env
            .kernel
            .worktrees
            .attach(
                &fleet_daemon::ctx::RequestCtx::internal(),
                project.id,
                source,
                None,
            )
            .await?;
        ids.push(attached.worktree.id);
        projects.push(project);
    }
    let watcher_source = env.source_path("parallel-boot-watcher");
    init_source(&watcher_source)?;
    let watcher_project = env.add_project(&watcher_source).await?;
    for id in &ids {
        wait_status(&env.kernel, *id).await?;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scans = env.log.entries().len() + ids.len();
    env.kernel.worktrees.refresh(ids.clone()).await?;
    wait_git_quiet(&env, scans).await?;
    for (project, worktree) in projects.iter().zip(&ids) {
        wait_snapshot_for_worktree(
            &env.kernel,
            &format!("worktrees.status.v1.{}", project.id),
            *worktree,
        )
        .await?;
    }
    env.kernel.shutdown().await;
    let events = env.root.join("tracking-events");
    let attached_entered = env.root.join("tracking-attached-entered");
    let watcher_entered = env.root.join("tracking-watcher-entered");
    let release = env.root.join("tracking-release");
    std::fs::write(&events, "")?;
    let _release = ReleaseGitOnDrop(release.clone());
    let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
    let (setup, command) = wrapper
        .split_once("exec ")
        .ok_or("git wrapper has no exec")?;
    let gate = format!(
        r#"{setup}for arg do
    if [ "$arg" = for-each-ref ]; then
        printf '+\n' >> '{events}'
        case " $* " in
            *' --git-dir={attached_prefix}'*'/.git '*) : > '{attached_entered}' ;;
            *' --git-dir={watcher_mirror} '*) : > '{watcher_entered}' ;;
        esac
        while [ ! -e '{release}' ]; do sleep 0.01; done
        {command}
        result=$?
        printf '%s\n' '-' >> '{events}'
        exit "$result"
    fi
done
exec {command}
"#,
        command = command.trim_end(),
        events = events.display(),
        attached_prefix = env.source_path("parallel-boot-attached-").display(),
        attached_entered = attached_entered.display(),
        watcher_mirror = watcher_project.mirror_path.display(),
        watcher_entered = watcher_entered.display(),
        release = release.display(),
    );
    std::fs::write(&env.log.wrapper, gate)?;
    std::fs::write(&env.log.log, "")?;
    env.watch = FakeWatchSource::new();
    env.kernel = Kernel::open_with_watch_source(
        env.paths.clone(),
        DaemonConfig {
            git_budget: 8,
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(env.log.wrapper.clone()),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        Arc::clone(&env.watch) as Arc<dyn WatchSource>,
    )
    .await?;
    let deadline = Instant::now() + WAIT;
    loop {
        let active = std::fs::read_to_string(&events)?
            .lines()
            .filter(|line| *line == "+")
            .count();
        let attached_is_active = attached_entered.exists();
        if active >= 4 && attached_is_active {
            break;
        }
        if Instant::now() >= deadline {
            return Err(
                format!("boot queries: {active} active, attached: {attached_is_active}").into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    env.kernel.worktrees.watch_project(&watcher_project).await;
    env.watch.refs_changed(&watcher_project.mirror_path).await;
    let wait_for_watcher = || async {
        while !watcher_entered.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    tokio::time::timeout(WAIT, async {
        tokio::select! {
            () = wait_for_watcher() => {},
            () = env.kernel.worktrees.wait_for_tracking_slot_waiter() => {},
        }
    })
    .await?;
    std::fs::write(release, "")?;
    tokio::time::timeout(WAIT, async {
        wait_for_watcher().await;
        for id in ids {
            while env
                .kernel
                .worktrees
                .read_base(id)
                .await?
                .effective_base
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        Ok::<_, fleet_daemon::ServiceError>(())
    })
    .await??;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let mut active = 0i32;
    let mut peak = 0;
    for line in std::fs::read_to_string(&events)?.lines() {
        match line {
            "+" => active += 1,
            "-" => active -= 1,
            _ => return Err(format!("unexpected tracking event: {line}").into()),
        }
        assert!(active >= 0);
        peak = peak.max(active);
    }
    assert_eq!(active, 0, "all ref queries finished");
    assert_eq!(
        peak, 4,
        "owned and attached boot queries share the watcher query bound"
    );
    assert_eq!(
        env.log.count("status"),
        0,
        "unchanged snapshots remain cheap"
    );
    env.kernel.shutdown().await;
    Ok(())
}

fn install_refs(repository: &Path, refs: &[(String, String)]) -> TestResult {
    use std::io::Write as _;
    let mut child = Command::new("git")
        .args(["update-ref", "--stdin"])
        .current_dir(repository)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take().ok_or("git stdin")?;
    for (reference, oid) in refs {
        writeln!(input, "update {reference} {oid}")?;
    }
    drop(input);
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
    }
    Ok(())
}

#[tokio::test]
async fn tracking_reads_only_local_branches_and_exact_default_refs() -> TestResult {
    const ORIGIN_BRANCHES: usize = 1000;
    let env = Env::new().await?;
    let source = env.source_path("many-origin-branches");
    let head = init_source(&source)?;
    let project = env.add_project(&source).await?;
    let id = env.create_branch(project.id, "feature").await?;
    wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let refs: Vec<_> = (1..ORIGIN_BRANCHES)
        .map(|n| (format!("refs/remotes/origin/topic-{n}"), head.clone()))
        .collect();
    install_refs(&project.mirror_path, &refs)?;
    let old = git(
        &project.mirror_path,
        &[
            "for-each-ref",
            "--format=%(refname)%00%(ahead-behind:refs/remotes/origin/main)",
            "refs/heads",
            "refs/remotes/origin",
        ],
    )?;
    let old_rows = old.lines().count();
    let before = env.log.count("for-each-ref");
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == before {
        if Instant::now() >= deadline {
            return Err("tracking did not run".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let raw = env.log.raw();
    let query = raw
        .lines()
        .rev()
        .find(|line| line.contains(" for-each-ref "))
        .ok_or("no tracking query")?;
    let (_, args) = query.split_once('|').ok_or("git log separator")?;
    let args: Vec<_> = args
        .split_ascii_whitespace()
        .skip_while(|word| *word != "for-each-ref")
        .collect();
    let rows = git(&project.mirror_path, &args)?;
    let names: Vec<_> = rows
        .lines()
        .filter_map(|line| line.split_once('\0').map(|(name, _)| name))
        .collect();
    eprintln!(
        "phase01b refs: origin_branches={ORIGIN_BRANCHES}, before_rows={old_rows}, after_rows={}",
        names.len()
    );
    assert_eq!(names, ["refs/heads/feature", "refs/remotes/origin/main"]);
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn creating_with_a_ready_repository_base_does_not_walk_refs() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("ready-base-create");
    init_source(&source)?;
    let project = env.add_project(&source).await?;
    let first = env.create_branch(project.id, "warm").await?;
    wait_status(&env.kernel, first).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let before = env.log.calls();
    let spawned = env.kernel.deps.git.stats().spawned_total;
    let id = env.create_branch(project.id, "next").await?;
    wait_status(&env.kernel, id).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let after = env.log.calls();
    let calls: std::collections::BTreeMap<_, _> = after
        .into_iter()
        .filter_map(|(call, count)| {
            let delta = count - before.get(&call).copied().unwrap_or(0);
            (delta > 0).then_some((call, delta))
        })
        .collect();
    eprintln!(
        "phase01b create: git_spawns={}, calls={calls:?}",
        env.kernel.deps.git.stats().spawned_total - spawned
    );
    assert_eq!(
        calls.get("for-each-ref").copied().unwrap_or(0),
        0,
        "{calls:?}"
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn a_create_during_tracking_inherits_the_base_published_by_that_pass() -> TestResult {
    let mut env = Env::new().await?;
    env.kernel.shutdown().await;
    // One git slot is held by the ancestry check while the create and its
    // initial status use the other, including on single-core CI runners.
    env.kernel = Kernel::open_with_watch_source(
        env.paths.clone(),
        DaemonConfig {
            git_budget: 2,
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(env.log.wrapper.clone()),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        Arc::clone(&env.watch) as Arc<dyn WatchSource>,
    )
    .await?;
    let source = env.source_path("create-during-tracking");
    let (_root, _base, advanced, feature_head) = make_fast_forward_graph(&source)?;
    let project = env.add_project(&source).await?;
    install_local_branch(&project, "feature", &feature_head)?;
    let warm = env.create_branch(project.id, "feature").await?;
    wait_status(&env.kernel, warm).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;

    // Hold the ancestry await AFTER the ref query and member snapshot. A
    // create can finish here using the still-published, old repository base.
    let entered = env.root.join("ancestry-entered");
    let release = env.root.join("ancestry-release");
    let _release = ReleaseGitOnDrop(release.clone());
    let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
    let gate = format!(
        "for arg do if [ \"$arg\" = merge-base ]; then touch '{}'; while [ ! -e '{}' ]; do sleep 0.01; done; break; fi; done\n",
        entered.display(),
        release.display()
    );
    std::fs::write(
        &env.log.wrapper,
        wrapper.replacen("exec ", &format!("{gate}exec "), 1),
    )?;
    let tracking_before = env.log.count("for-each-ref");
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/main", &advanced],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while !entered.exists() {
        if Instant::now() >= deadline {
            return Err("tracking did not reach its ancestry await".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let late = tokio::time::timeout(
        WAIT,
        env.kernel.worktrees.create(
            &fleet_daemon::ctx::RequestCtx::internal(),
            project.id,
            None,
            Some("refs/remotes/origin/main".into()),
            Some("late".into()),
        ),
    )
    .await??
    .worktree
    .id;
    let initial = wait_status(&env.kernel, late).await?;
    assert_eq!(delta(&initial)?.added, 1, "create copied the old base");
    assert_eq!(
        env.kernel.worktrees.get(late).await?.base_branch.as_deref(),
        None
    );

    std::fs::write(&release, "")?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let status = env.kernel.worktrees.status(late).ok_or("late status")?;
    assert!(
        delta(&status)?.is_empty(),
        "the in-flight pass must reconcile its new member: {status:?}"
    );
    assert_eq!(
        env.log.count("for-each-ref") - tracking_before,
        1,
        "reconciliation must not need another tracking query"
    );
    env.kernel.shutdown().await;
    Ok(())
}

async fn selective_ff_with_one_new_commit(worktrees: usize) -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("selective-ff");
    let (_root, base, advanced, feature_head) = make_fast_forward_graph(&source)?;
    git(&source, &["checkout", "-b", "other-base"])?;
    let other_advanced = commit_file(
        &source,
        "other-base.txt",
        "other base\n",
        "other base advanced",
    )?;
    git(&source, &["checkout", "main"])?;
    let project = env.add_project(&source).await?;
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/other-base", &base],
    )?;
    let refs: Vec<_> = (0..worktrees)
        .map(|n| {
            (
                format!("refs/heads/w{n}"),
                if n == 1 {
                    advanced.clone()
                } else {
                    feature_head.clone()
                },
            )
        })
        .collect();
    install_refs(&project.mirror_path, &refs)?;
    let mut ids = Vec::new();
    for n in 0..worktrees {
        ids.push(env.create_branch(project.id, &format!("w{n}")).await?);
    }
    for id in &ids {
        wait_status(&env.kernel, *id).await?;
    }
    let alias = ids[0];
    let other = ids[2];
    env.kernel
        .worktrees
        .set_base(alias, Some("refs/remotes/origin/main".into()))
        .await?;
    wait_diff_base(&env.kernel, alias, "origin/main", 1).await?;
    env.kernel
        .worktrees
        .set_base(other, Some("refs/remotes/origin/other-base".into()))
        .await?;
    wait_diff_base(&env.kernel, other, "refs/remotes/origin/other-base", 1).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let tracking = env.log.count("for-each-ref");
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == tracking {
        if Instant::now() >= deadline {
            return Err("initial provenance pass did not run".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let active = *ids.last().ok_or("active worktree")?;
    let active_path = env.kernel.worktrees.get(active).await?.path;
    let new_head = commit_file(
        &active_path,
        "active.txt",
        "another commit\n",
        "active commit after tracking",
    )?;
    common::report(&env.watch, &active_path).await?;
    let deadline = Instant::now() + WAIT;
    while env
        .kernel
        .worktrees
        .status(active)
        .is_none_or(|status| status.head.as_deref() != Some(new_head.as_str()))
    {
        if Instant::now() >= deadline {
            return Err("active commit status did not arrive".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scans_before = env.log.dirs_of("status");
    let status_before = env.log.count("status");
    let diffs_before = env.log.count("diff");
    let tracking_before = env.log.count("for-each-ref");
    let ancestry_before = env.log.count("merge-base");
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/main", &advanced],
    )?;
    git(
        &project.mirror_path,
        &[
            "update-ref",
            "refs/remotes/origin/other-base",
            &other_advanced,
        ],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == tracking_before {
        if Instant::now() >= deadline {
            return Err("FF tracking did not run".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_git_quiet(&env, env.log.entries().len()).await?;
    let scans = env.log.count("status") - status_before;
    let diffs = env.log.count("diff") - diffs_before;
    eprintln!("phase01b FF: worktrees={worktrees}, status_spawns={scans}, diff_spawns={diffs}");
    let scans_after = env.log.dirs_of("status");
    for (n, id) in ids.into_iter().enumerate() {
        let path = env.kernel.worktrees.get(id).await?.path;
        let delta = scans_after.get(&path).copied().unwrap_or(0)
            - scans_before.get(&path).copied().unwrap_or(0);
        assert_eq!(
            delta,
            usize::from(n == 1 || id == active),
            "worktree {n}; status_spawns={scans}, diff_spawns={diffs}"
        );
    }
    assert_eq!((scans, diffs), (2, 2));
    assert_eq!(
        env.log.count("merge-base") - ancestry_before,
        2,
        "default aliases share one proof while the other moving base gets its own"
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn a_missing_provenance_entry_does_not_disable_other_fast_forward_promotions() -> TestResult {
    selective_ff_with_one_new_commit(5).await
}

#[tokio::test]
#[ignore = "100-worktree performance measurement; run explicitly with --ignored --nocapture"]
async fn measure_selective_fast_forward_at_100_worktrees() -> TestResult {
    selective_ff_with_one_new_commit(100).await
}

#[tokio::test]
async fn fast_forward_promotes_unchanged_diff_and_scans_a_branch_merged_into_base() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("fast-forward");
    let (_root, _base, advanced, feature_head) = make_fast_forward_graph(&source)?;
    let project = env.add_project(&source).await?;
    install_local_branch(&project, "feature", &feature_head)?;
    install_local_branch(&project, "merged", &advanced)?;
    let mut sub = env.subscribe()?;
    let feature = env.create_branch(project.id, "feature").await?;
    let merged = env.create_branch(project.id, "merged").await?;
    let feature_initial = wait_status_event(&mut sub, feature, "feature baseline").await?;
    let merged_initial = wait_status_event(&mut sub, merged, "merged baseline").await?;
    assert_eq!(delta(&feature_initial)?.added, 1);
    assert_eq!(delta(&merged_initial)?.added, 1);
    wait_status(&env.kernel, feature).await?;
    wait_status(&env.kernel, merged).await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;

    let status_before = env.log.count("status");
    let diff_before = env.log.count("diff");
    let tracking_before = env.log.count("for-each-ref");
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/main", &advanced],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while env.log.count("for-each-ref") == tracking_before {
        if Instant::now() >= deadline {
            return Err("timed out waiting for ref tracking refresh".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_status_event(&mut sub, merged, "committed diff after merge into base").await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;

    let promoted = env
        .kernel
        .worktrees
        .status(feature)
        .ok_or("feature status missing")?;
    let merged_now = env
        .kernel
        .worktrees
        .status(merged)
        .ok_or("merged status missing")?;
    assert_eq!(
        promoted.diff.as_ref().map(|diff| diff.base.as_str()),
        Some("origin/main")
    );
    assert_eq!(
        delta(&promoted)?.added,
        1,
        "same ahead count keeps the diff"
    );
    assert!(
        delta(&merged_now)?.is_empty(),
        "the new base is already in this branch"
    );
    assert_eq!(
        env.log.count("status") - status_before,
        1,
        "only the branch whose ahead count changed needs a status scan"
    );
    assert!(
        env.log.count("diff") > diff_before,
        "merged branch diff was recomputed"
    );
    assert_no_status_event(&mut sub, feature, Duration::from_millis(1500)).await?;
    Ok(())
}

#[tokio::test]
async fn non_fast_forward_base_change_recomputes_even_when_ahead_counts_match() -> TestResult {
    let env = Env::new().await?;
    let source = env.source_path("non-fast-forward");
    let (base_a, base_b, head) = make_non_ff_graph(&source)?;
    let project = env.add_project(&source).await?;
    install_local_branch(&project, "feature", &head)?;
    let mut sub = env.subscribe()?;
    let feature = env.create_branch(project.id, "feature").await?;
    let initial = wait_status_event(&mut sub, feature, "non-FF initial status").await?;
    assert_eq!(delta(&initial)?.added, 3);
    wait_git_quiet(&env, env.log.entries().len()).await?;

    let status_before = env.log.count("status");
    let diff_before = env.log.count("diff");
    git(
        &project.mirror_path,
        &["update-ref", "refs/remotes/origin/main", &base_b],
    )?;
    env.watch.refs_changed(&project.mirror_path).await;
    let deadline = Instant::now() + WAIT;
    while env.log.count("status") == status_before {
        if Instant::now() >= deadline {
            return Err("timed out waiting for non-fast-forward rescan".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let updated = wait_status_event(&mut sub, feature, "non-FF changed diff status").await?;
    wait_git_quiet(&env, env.log.entries().len()).await?;
    assert_ne!(base_a, base_b);
    assert_eq!(
        delta(&updated)?.added,
        1,
        "new base compares against A's change"
    );
    assert!(
        env.log.count("diff") > diff_before,
        "non-FF base change recomputed diff"
    );
    assert_eq!(env.log.count("status") - status_before, 1);
    Ok(())
}

#[tokio::test]
async fn periodic_base_check_repairs_missed_ref_events() -> TestResult {
    check_missed_base_event(false, false).await?;
    check_missed_base_event(true, false).await
}

#[tokio::test]
async fn periodic_base_check_retries_failed_tracking_until_it_succeeds() -> TestResult {
    check_missed_base_event(false, true).await
}

async fn check_missed_base_event(packed: bool, fail_tracking: bool) -> TestResult {
    let watch = FakeWatchSource::new();
    watch.set_base_poll_interval(Duration::from_millis(50));
    let env = Env::with_watch(watch).await?;
    let source = env.source_path("missed-base-event");
    let (old_base, new_base, head) = make_non_ff_graph(&source)?;
    let project = env.add_project(&source).await?;
    let mirror = &project.mirror_path;
    let reference = if packed {
        "refs/tags/comparison"
    } else {
        "refs/remotes/origin/main"
    };
    install_local_branch(&project, "feature", &head)?;
    if packed {
        git(mirror, &["update-ref", reference, &old_base])?;
        git(mirror, &["pack-refs", "--all"])?;
        assert!(!mirror.join(reference).exists());
    }
    let mut sub = env.subscribe()?;
    let id = env.create_branch(project.id, "feature").await?;
    if packed {
        env.kernel
            .worktrees
            .set_base(id, Some(reference.into()))
            .await?;
    }
    let old = wait_status(&env.kernel, id).await?;
    assert_eq!(delta(&old)?.added, 3);
    if packed {
        assert_eq!(
            old.diff.as_ref().map(|diff| diff.base.as_str()),
            Some(reference)
        );
    }

    let first_failure = env.root.join("first-tracking-failure");
    let second_failure = env.root.join("second-tracking-failure");
    if fail_tracking {
        let wrapper = std::fs::read_to_string(&env.log.wrapper)?;
        let fault = format!(
            "tracking=no\nplain=yes\nfor arg do\n  case \"$arg\" in\n    for-each-ref) tracking=yes ;;\n    *ahead-behind:*) plain=no ;;\n  esac\ndone\n\
             if [ \"$tracking\" = yes ] && [ -e '{}' ]; then\n\
               if [ \"$plain\" = yes ]; then mv '{}' '{}'; fi\n\
               exit 42\n\
             fi\n\
             if [ \"$tracking\" = yes ] && [ -e '{}' ]; then\n\
               if [ \"$plain\" = yes ]; then rm '{}'; fi\n\
               exit 42\n\
             fi\n",
            first_failure.display(),
            first_failure.display(),
            second_failure.display(),
            second_failure.display(),
            second_failure.display(),
        );
        let replacement = env.root.join("git-logged-replacement");
        std::fs::copy(&env.log.wrapper, &replacement)?;
        std::fs::write(
            &replacement,
            wrapper.replacen("exec ", &format!("{fault}exec "), 1),
        )?;
        std::fs::rename(replacement, &env.log.wrapper)?;
        std::fs::write(&first_failure, "")?;
    }
    if packed {
        let packed_refs = mirror.join("packed-refs");
        let contents = std::fs::read_to_string(&packed_refs)?;
        let old = format!("{old_base} {reference}\n");
        assert!(contents.contains(&old));
        let replacement = mirror.join("packed-refs.test");
        std::fs::write(
            &replacement,
            contents.replace(&old, &format!("{new_base} {reference}\n")),
        )?;
        std::fs::rename(replacement, packed_refs)?;
    } else {
        git(mirror, &["update-ref", reference, &new_base])?;
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = wait_status_event(&mut sub, id, "periodic base refresh").await?;
            if status.diff.is_some_and(|diff| diff.committed.added == 1) {
                return Ok::<_, Box<dyn std::error::Error>>(());
            }
        }
    })
    .await
    .map_err(|_| "committed diff did not adopt the new base without a refs event")??;
    assert!(!first_failure.exists() && !second_failure.exists());
    Ok(())
}
