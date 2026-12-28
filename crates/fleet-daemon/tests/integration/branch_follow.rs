//! A worktree row follows the branch its checkout is on, through a real
//! kernel and real git: a rename (`git branch -m`) in an owned or attached
//! checkout reaches the row, the store and a `WorktreeUpserted`; a rebase in
//! progress reports the branch it rewrites (`rebasing`) and keeps the row on
//! it; a detached HEAD outside a rebase leaves the row alone; and the
//! followed branch survives a restart.
//!
//! The changes are made with plain git and found by the daemon's watchers
//! (nothing here asks for a refresh), which is how an agent's rename reaches
//! the app.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::common;

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use fleet_core::model::{Project, ProjectSource, Worktree, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::test_support::FakeWatchSource;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::response::WorktreeEntry;
use parking_lot::Mutex;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Generous: macOS can take long to deliver file events on a busy machine.
const WAIT: Duration = Duration::from_secs(90);

/// What the agent in the bug report renamed its branch to.
const RENAMED: &str = "permission-mode-switching";

// ---- fixtures ---------------------------------------------------------------

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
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
    if !out.status.success() {
        return Err(format!(
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn config() -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        // Never the real `$HOME/.canopy`.
        canopy_roots: Some(Vec::new()),
        ..DaemonConfig::default()
    }
}

struct Env {
    paths: Paths,
    kernel: Arc<Kernel>,
    /// The user's repository (main checkout) and a linked worktree of it.
    repo: PathBuf,
    linked: PathBuf,
    _tmp: TempDir,
}

impl Env {
    async fn new() -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        #[cfg(windows)]
        let root = {
            let plain = root
                .to_str()
                .and_then(|s| s.strip_prefix(r"\\?\"))
                .filter(|s| s.as_bytes().get(1) == Some(&b':'))
                .map(PathBuf::from);
            plain.unwrap_or(root)
        };
        let repo = root.join("work").join("repo");
        std::fs::create_dir_all(&repo)?;
        git(&repo, &["init", "-q", "-b", "main"])?;
        std::fs::write(repo.join("README"), "hello\n")?;
        git(&repo, &["add", "."])?;
        git(&repo, &["commit", "-q", "-m", "initial"])?;
        let linked = root.join("work").join("repo-feature");
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feature",
                linked.to_str().unwrap(),
            ],
        )?;
        let paths = Paths::new(root.join("fleet"));
        let kernel = open(&paths).await?;
        Ok(Self {
            _tmp: tmp,
            paths,
            kernel,
            repo,
            linked,
        })
    }

    async fn restart(&mut self) -> TestResult {
        self.kernel.shutdown().await;
        self.kernel = open(&self.paths).await?;
        Ok(())
    }

    async fn add_project(&self) -> TestResult<Project> {
        Ok(self
            .kernel
            .projects
            .add(
                &RequestCtx::internal(),
                None,
                ProjectSource::Local {
                    path: self.repo.clone(),
                },
                None,
            )
            .await?)
    }

    /// A worktree fleet made itself, ready, with its first status in.
    async fn owned(&self, project: ProjectId) -> TestResult<Worktree> {
        let entry = self
            .kernel
            .worktrees
            .create(&RequestCtx::internal(), project, None, None, None)
            .await?;
        let id = entry.worktree.id;
        eventually("the checkout and its status", || async {
            self.kernel
                .worktrees
                .get(id)
                .await
                .is_ok_and(|w| w.state == WorktreeState::Ready)
                && self.kernel.worktrees.status(id).is_some()
        })
        .await?;
        Ok(self.kernel.worktrees.get(id).await?)
    }

    async fn attach(&self, project: ProjectId, path: &Path) -> TestResult<WorktreeEntry> {
        let entry = self
            .kernel
            .worktrees
            .attach(&RequestCtx::internal(), project, path.to_owned(), None)
            .await?;
        let id = entry.worktree.id;
        eventually("the attached status", || async {
            self.kernel.worktrees.status(id).is_some()
        })
        .await?;
        Ok(entry)
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    async fn stored(&self, id: WorktreeId) -> Worktree {
        // The row as the store has it, not the daemon's index.
        self.kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await
            .unwrap()
            .expect("the row is stored")
    }
}

/// The stand-in for the OS file watcher of the daemon at `paths`: one per
/// `$FLEET_HOME`, so a restarted daemon gets the same one. These tests check
/// what the daemon does with a watcher event, so they feed events by hand
/// (see `common::report`); the real watcher has its own tests in `fleet-git`.
fn fake(paths: &Paths) -> Arc<FakeWatchSource> {
    static SOURCES: LazyLock<Mutex<HashMap<PathBuf, Arc<FakeWatchSource>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    Arc::clone(
        SOURCES
            .lock()
            .entry(paths.home.clone())
            .or_insert_with(FakeWatchSource::new),
    )
}

/// Has the stand-in watcher report `checkout`'s worktree as changed, as the OS
/// watcher does when its `HEAD`, `index` or `logs/HEAD` changes.
async fn report(paths: &Paths, checkout: &Path) -> TestResult {
    common::report(&fake(paths), checkout).await
}

async fn open(paths: &Paths) -> TestResult<Arc<Kernel>> {
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
    Ok(Kernel::open_with_watch_source(
        paths.clone(),
        config(),
        drivers,
        Supervisor::default(),
        fake(paths),
    )
    .await?)
}

async fn eventually<F, Fut>(what: &str, mut f: F) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + WAIT;
    while !f().await {
        if Instant::now() > deadline {
            return Err(format!("timed out waiting for {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Ok(())
}

/// What the subscription saw of one worktree.
#[derive(Debug)]
enum Seen {
    Row(Worktree),
    Status(WorktreeStatus),
}

/// Reads events of `id` until `done` accepts one; returns everything of `id`
/// seen on the way (the accepted one last).
async fn until(
    sub: &mut Subscription,
    id: WorktreeId,
    what: &str,
    mut done: impl FnMut(&Seen) -> bool,
) -> TestResult<Vec<Seen>> {
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut seen = Vec::new();
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| format!("timed out waiting for {what}; saw {seen:?}"))?;
        let item = match delivery {
            Some(Delivery::Event(j)) => match &*j.body {
                EventBody::WorktreeUpserted(w) if w.id == id => Seen::Row(w.clone()),
                EventBody::WorktreeStatus { id: of, status, .. } if *of == id => {
                    Seen::Status(status.clone())
                }
                _ => continue,
            },
            Some(Delivery::Deltas { .. }) => continue,
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("bus closed".into()),
        };
        let stop = done(&item);
        seen.push(item);
        if stop {
            return Ok(seen);
        }
    }
}

/// Every row event in `seen` names `branch`.
fn rows_all_on(seen: &[Seen], branch: &str) -> bool {
    seen.iter().all(|s| match s {
        Seen::Row(w) => w.branch == branch,
        Seen::Status(_) => true,
    })
}

/// Commits a change to `README` in `dir`.
fn commit_readme(dir: &Path, text: &str) -> TestResult {
    std::fs::write(dir.join("README"), format!("{text}\n"))?;
    git(dir, &["commit", "-q", "-am", text])?;
    Ok(())
}

// ---- owned ----------------------------------------------------------------------

/// The bug report: an agent renamed the fleet branch, then rebased. The row
/// follows the rename, keeps the new name for the whole rebase (when HEAD is
/// detached and status has no branch), and still has it after a restart.
#[tokio::test]
async fn an_owned_row_follows_a_rename_and_keeps_it_through_a_rebase() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.owned(project.id).await?;
    let other = env.owned(project.id).await?;
    let id = wt.id;
    assert!(wt.branch.starts_with("fleet/"), "{}", wt.branch);
    // Something to rebase onto that conflicts, made in another checkout so
    // this one never leaves its branch except for the rebase itself.
    commit_readme(&other.path, "theirs")?;
    commit_readme(&wt.path, "mine")?;

    let mut sub = env.subscribe();
    git(&wt.path, &["branch", "-m", &wt.branch, RENAMED])?;
    report(&env.paths, &wt.path).await?;
    let seen = until(
        &mut sub,
        id,
        "the renamed row",
        |s| matches!(s, Seen::Row(w) if w.branch == RENAMED),
    )
    .await?;
    assert!(rows_all_on(&seen, RENAMED), "{seen:?}");
    assert_eq!(env.kernel.worktrees.get(id).await?.branch, RENAMED);
    assert_eq!(env.stored(id).await.branch, RENAMED);
    assert_eq!(
        env.kernel.worktrees.status(id).unwrap().branch.as_deref(),
        Some(RENAMED)
    );

    // The rebase stops on the conflict with HEAD detached.
    assert!(git(&wt.path, &["rebase", &other.branch]).is_err());
    report(&env.paths, &wt.path).await?;
    let seen = until(
        &mut sub,
        id,
        "the rebasing status",
        |s| matches!(s, Seen::Status(st) if st.rebasing.as_deref() == Some(RENAMED)),
    )
    .await?;
    assert!(rows_all_on(&seen, RENAMED), "{seen:?}");
    let st = env.kernel.worktrees.status(id).unwrap();
    assert_eq!((st.branch, st.conflicted), (None, 1));
    assert_eq!(env.kernel.worktrees.get(id).await?.branch, RENAMED);

    // Settled mid-rebase: the row is still on the branch, in the store too.
    env.restart().await?;
    eventually("the restarted index", || async {
        env.kernel.worktrees.get(id).await.is_ok()
    })
    .await?;
    assert_eq!(env.kernel.worktrees.get(id).await?.branch, RENAMED);
    assert_eq!(env.stored(id).await.branch, RENAMED);

    // The rebase ends (aborted here): back on the branch, nothing moved.
    let mut sub = env.subscribe();
    git(&wt.path, &["rebase", "--abort"])?;
    report(&env.paths, &wt.path).await?;
    let seen = until(
        &mut sub,
        id,
        "the status back on the branch",
        |s| matches!(s, Seen::Status(st) if st.branch.as_deref() == Some(RENAMED)),
    )
    .await?;
    assert!(rows_all_on(&seen, RENAMED), "{seen:?}");
    assert_eq!(env.kernel.worktrees.status(id).unwrap().rebasing, None);
    assert_eq!(env.stored(id).await.branch, RENAMED);
    Ok(())
}

/// The exact sequence from the report, too fast for the daemon to see the
/// renamed branch checked out: by the time it looks, the rebase has detached
/// HEAD. The row still takes the new name, from the rebase.
#[tokio::test]
async fn a_rename_seen_only_mid_rebase_reaches_the_row() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.owned(project.id).await?;
    let other = env.owned(project.id).await?;
    let id = wt.id;
    commit_readme(&other.path, "theirs")?;
    commit_readme(&wt.path, "mine")?;

    let mut sub = env.subscribe();
    git(&wt.path, &["branch", "-m", &wt.branch, RENAMED])?;
    assert!(git(&wt.path, &["rebase", &other.branch]).is_err());
    report(&env.paths, &wt.path).await?;
    until(
        &mut sub,
        id,
        "the renamed row",
        |s| matches!(s, Seen::Row(w) if w.branch == RENAMED),
    )
    .await?;
    assert_eq!(env.stored(id).await.branch, RENAMED);
    eventually("the rebasing status", || async {
        env.kernel
            .worktrees
            .status(id)
            .is_some_and(|s| s.rebasing.as_deref() == Some(RENAMED) && s.branch.is_none())
    })
    .await?;
    Ok(())
}

// ---- attached ---------------------------------------------------------------------

/// The user's own checkout: a rename follows (nothing is written in the
/// user's repository to do it), and a plain detached HEAD leaves the row
/// alone.
#[tokio::test]
async fn an_attached_row_follows_a_rename_and_ignores_a_detached_head() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.attach(project.id, &env.linked).await?.worktree;
    let id = wt.id;
    assert_eq!(wt.branch, "feature");

    let mut sub = env.subscribe();
    git(&env.linked, &["branch", "-m", "feature", RENAMED])?;
    report(&env.paths, &env.linked).await?;
    until(
        &mut sub,
        id,
        "the renamed row",
        |s| matches!(s, Seen::Row(w) if w.branch == RENAMED),
    )
    .await?;
    assert_eq!(env.stored(id).await.branch, RENAMED);
    let refs_after_rename = git(&env.repo, &["for-each-ref"])?;

    // Detached, not rebasing: the status says so, the row keeps the branch.
    git(&env.linked, &["checkout", "-q", "--detach"])?;
    report(&env.paths, &env.linked).await?;
    let seen = until(
        &mut sub,
        id,
        "the detached status",
        |s| matches!(s, Seen::Status(st) if st.branch.is_none()),
    )
    .await?;
    assert!(rows_all_on(&seen, RENAMED), "{seen:?}");
    let st = env.kernel.worktrees.status(id).unwrap();
    assert_eq!(st.rebasing, None);
    assert_eq!(env.kernel.worktrees.get(id).await?.branch, RENAMED);
    assert_eq!(env.stored(id).await.branch, RENAMED);
    // Fleet only read: the user's refs are as git left them.
    assert_eq!(git(&env.repo, &["for-each-ref"])?, refs_after_rename);
    Ok(())
}

// ---- restart ----------------------------------------------------------------------

/// A row that records another branch than its checkout is on (what every
/// row whose branch moved before rows followed looks like) follows at the
/// next start, even when the status is adopted from the snapshot and never
/// scanned.
#[tokio::test]
async fn a_drifted_row_follows_at_start_from_the_adopted_status() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.owned(project.id).await?;
    let id = wt.id;
    // Fingerprints are only trusted once their files are older than the scan:
    // rescan after a pause so the snapshot holds this worktree.
    tokio::time::sleep(Duration::from_millis(400)).await;
    env.kernel.worktrees.refresh(vec![id]).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    let wanted = id.to_string();
    eventually("the snapshot with the worktree", || async {
        let key = key.clone();
        env.kernel
            .deps
            .store
            .read(move |conn| fleet_store::kv::get(conn, &key))
            .await
            .ok()
            .flatten()
            .is_some_and(|v| String::from_utf8_lossy(&v).contains(&wanted))
    })
    .await?;
    // The stored row drifts (the index is not told).
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::SetWorktreeBranch {
            id,
            branch: "stale/name".into(),
        })
        .await?;
    assert_eq!(env.stored(id).await.branch, "stale/name");

    // Usually nothing is scanned: the status is adopted and the row follows
    // it at start-up. A watcher slow to start makes the daemon rescan instead
    // (it may have missed changes), and the scan must give the same answer.
    env.restart().await?;
    eventually("the row back on its branch", || async {
        env.kernel
            .worktrees
            .get(id)
            .await
            .is_ok_and(|w| w.branch == wt.branch)
    })
    .await?;
    assert_eq!(env.stored(id).await.branch, wt.branch);
    Ok(())
}
