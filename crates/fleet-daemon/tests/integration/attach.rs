//! Attached (existing) worktrees against real git, through a real kernel:
//! discovery, attach validation, watcher-driven status, sessions, detach.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use crate::common;

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::GitLog;
use fleet_core::event::{EventKind, TurnInput, TurnOutcome};
use fleet_core::model::{
    CreatedVia, CreationKind, HarnessKind, HarnessRef, Project, ProjectSource, SessionState,
    Worktree, WorktreeCreation, WorktreeOrigin, WorktreeState, WorktreeStatus,
};
use fleet_core::{ProjectId, Slug, Timestamp, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::test_support::FakeWatchSource;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::MAX_ATTACH_PATHS;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::handshake::{ClientInfo, ClientKind};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::{AttachOutcome, AttachResult, ResponseBody, WorktreeEntry};
use fleet_store::WriteCmd;
use fleet_store::worktrees::GitAttachment;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How long a test waits for the daemon. Generous on purpose: with many
/// daemons in one process (or several suites at once) macOS can take over 20 s
/// to set one `FSEvents` watcher up (22 s measured), and a watcher that was slow
/// to start catches up by rescanning when it is finally up, so an event check
/// after a change is only guaranteed to arrive within that time.
// A hang guard: a passing check returns as soon as its event lands, and on a
// host at load ~80 the full suite took over 90 s to resolve 12 legacy rows.
const WAIT: Duration = Duration::from_secs(300);

// ---- fixtures ---------------------------------------------------------------

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let out = crate::git_cmd()
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
        ])
        .args(args.iter().map(|a| crate::git_arg(a)))
        .current_dir(dir)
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

fn make_repo(dir: &Path) -> TestResult {
    std::fs::create_dir_all(dir)?;
    git(dir, &["init", "-q", "-b", "main"])?;
    std::fs::write(dir.join("README"), "hello\n")?;
    git(dir, &["add", "."])?;
    git(dir, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    paths: Paths,
    kernel: Arc<Kernel>,
    /// What stands in for the OS file watcher (see [`FakeWatchSource`]).
    watch: Arc<FakeWatchSource>,
    /// The user's repository (main checkout).
    repo: PathBuf,
    /// Its linked worktrees.
    wt_a: PathBuf,
    wt_b: PathBuf,
}

fn config() -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    }
}

fn drivers() -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())))
}

async fn open(paths: &Paths, watch: &Arc<FakeWatchSource>) -> TestResult<Arc<Kernel>> {
    Ok(Kernel::open_with_watch_source(
        paths.clone(),
        config(),
        drivers(),
        Supervisor::default(),
        watch.clone(),
    )
    .await?)
}

impl Env {
    async fn new() -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let repo = root.join("work").join("repo");
        make_repo(&repo)?;
        let wt_a = root.join("work").join("repo-feature-a");
        let wt_b = root.join("work").join("repo-feature-b");
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feature-a",
                wt_a.to_str().unwrap(),
            ],
        )?;
        git(
            &repo,
            &["worktree", "add", "-q", "--detach", wt_b.to_str().unwrap()],
        )?;
        let paths = Paths::new(root.join("fleet"));
        let watch = FakeWatchSource::new();
        let kernel = open(&paths, &watch).await?;
        Ok(Self {
            _tmp: tmp,
            root,
            paths,
            kernel,
            watch,
            repo,
            wt_a,
            wt_b,
        })
    }

    fn ctx() -> RequestCtx {
        RequestCtx::internal()
    }

    async fn add_project(&self) -> Result<Project, ServiceError> {
        self.kernel
            .projects
            .add(
                &Self::ctx(),
                None,
                ProjectSource::Local {
                    path: self.repo.clone(),
                },
                None,
            )
            .await
    }

    async fn attach(&self, project: ProjectId, path: &Path) -> Result<WorktreeEntry, ServiceError> {
        self.attach_as(&Self::ctx(), project, path).await
    }

    async fn attach_as(
        &self,
        ctx: &RequestCtx,
        project: ProjectId,
        path: &Path,
    ) -> Result<WorktreeEntry, ServiceError> {
        self.kernel
            .worktrees
            .attach(ctx, project, path.to_owned(), None)
            .await
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    fn worktree_list(&self) -> TestResult<String> {
        git(&self.repo, &["worktree", "list", "--porcelain"])
    }
}

fn client_ctx(kind: ClientKind, name: &str, version: &str) -> RequestCtx {
    let mut ctx = RequestCtx::internal();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    ctx.client = ClientInfo {
        kind,
        name: name.into(),
        version: version.into(),
    };
    ctx
}

async fn expect(
    sub: &mut Subscription,
    what: &str,
    pred: impl Fn(&EventBody) -> bool,
) -> TestResult<Arc<EventBody>> {
    let deadline = tokio::time::Instant::now() + WAIT;
    // What the status events that did not match said, for the failure message.
    let mut trail: Vec<String> = Vec::new();
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| format!("timed out waiting for {what}; status events seen: {trail:#?}"))?;
        match delivery {
            Some(Delivery::Event(j)) if pred(&j.body) => return Ok(j.body),
            Some(Delivery::Event(j)) => {
                if let EventBody::WorktreeStatus { id, status, .. } = &*j.body {
                    trail.push(format!(
                        "{id}: staged={} untracked={} ahead={} head={:?} missing={}",
                        status.staged, status.untracked, status.ahead, status.head, status.missing
                    ));
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("bus closed".into()),
        }
    }
}

/// Stages a new file in the checkout `dir` and has the stand-in watcher report
/// the worktree, as the real one does for an index change; waits for the status
/// event that follows.
async fn stage(
    watch: &FakeWatchSource,
    sub: &mut Subscription,
    dir: &Path,
    id: WorktreeId,
) -> TestResult {
    std::fs::write(dir.join("watcher.txt"), "x")?;
    git(dir, &["add", "watcher.txt"])?;
    common::report(watch, dir).await?;
    expect(sub, "staged", status_of(id, |s| s.staged >= 1))
        .await
        .map(drop)
}

/// Waits until the daemon's git calls have been quiet for longer than a sweep
/// interval (0.4 s plus jitter) and none is running: boot's own scans (a
/// worktree whose fingerprint was not trusted is scanned) and a sweep that woke
/// a moment ago are then over, and counting scans starts from a settled state.
async fn git_is_quiet(log: &GitLog, kernel: &Kernel) {
    let mut seen = log.entries().len();
    loop {
        tokio::time::sleep(Duration::from_millis(700)).await;
        let now = log.entries().len();
        if now == seen && kernel.deps.git.stats().in_flight == 0 {
            return;
        }
        seen = now;
    }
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

fn status_of(
    id: WorktreeId,
    pred: impl Fn(&fleet_core::model::WorktreeStatus) -> bool,
) -> impl Fn(&EventBody) -> bool {
    move |ev| matches!(ev, EventBody::WorktreeStatus { id: i, status, .. } if *i == id && pred(status))
}

fn code<T: std::fmt::Debug>(r: Result<T, ServiceError>) -> ErrorCode {
    match r {
        Ok(v) => panic!("expected an error, got {v:?}"),
        Err(e) => e.code,
    }
}

// ---- discovery --------------------------------------------------------------

#[tokio::test]
async fn local_project_remembers_its_repo_and_discovers_worktrees() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    assert_eq!(project.local_repo.as_deref(), Some(env.repo.as_path()));

    let found = env.kernel.worktrees.discover(project.id).await?;
    assert_eq!(found.len(), 3, "{found:?}");
    assert_eq!(found[0].path, env.repo);
    assert!(found[0].is_main_checkout);
    assert_eq!(found[0].branch.as_deref(), Some("main"));
    assert!(found.iter().skip(1).all(|c| !c.is_main_checkout));
    let a = found.iter().find(|c| c.path == env.wt_a).expect("wt_a");
    assert_eq!(a.branch.as_deref(), Some("feature-a"));
    assert!(!a.detached);
    let b = found.iter().find(|c| c.path == env.wt_b).expect("wt_b");
    assert!(b.detached && b.branch.is_none());
    assert!(
        found
            .iter()
            .all(|c| c.tracked.is_none() && c.head.is_some())
    );

    // Attached ones are flagged afterwards.
    let attached = env.attach(project.id, &env.wt_a).await?;
    let found = env.kernel.worktrees.discover(project.id).await?;
    let a = found.iter().find(|c| c.path == env.wt_a).expect("wt_a");
    assert_eq!(a.tracked, Some(attached.worktree.id));
    assert_eq!(found.iter().filter(|c| c.tracked.is_some()).count(), 1);
    Ok(())
}

/// Scanning is something a client asks for. Adding a project used to scan its
/// repository and answer `ProjectAdded`; it now answers a plain `Project` and
/// never runs `worktree list` (counted per subcommand, so a scan hidden
/// anywhere in the add path fails this test).
#[tokio::test]
async fn adding_a_project_does_not_scan_the_repository() -> TestResult {
    let (env, log) = Env::new().await?.stop().await.start_logged().await?;

    let resp = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::AddProject {
                name: None,
                source: ProjectSource::Local {
                    path: env.repo.clone(),
                },
                default_branch: None,
                background: false,
                seed_from: None,
            },
        )
        .await?;
    let ResponseBody::Project(project) = resp else {
        panic!("expected a plain Project, got {resp:?}");
    };
    assert_eq!(project.local_repo.as_deref(), Some(env.repo.as_path()));
    // The wrapper works (the add ran git), and none of it was a scan.
    assert!(
        log.count("clone") > 0,
        "the add ran no git at all: {:?}",
        log.calls()
    );
    assert_eq!(
        log.count("worktree list"),
        0,
        "AddProject must not look for worktrees: {:?}",
        log.calls()
    );
    let listed = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert!(listed.items.is_empty(), "nothing is tracked until asked");

    // Nor does anything else look on its own: give the daemon a moment.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(log.count("worktree list"), 0, "{:?}", log.calls());

    // The scan is the explicit request, and it does the work: one
    // `worktree list`.
    let resp = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::DiscoverWorktrees {
                project: project.id,
            },
        )
        .await?;
    assert_eq!(log.count("worktree list"), 1, "{:?}", log.calls());
    let ResponseBody::WorktreeCandidates(found) = resp else {
        panic!("unexpected {resp:?}");
    };
    assert_eq!(found.len(), 3);
    assert!(found.iter().all(|c| c.tracked.is_none()));

    // A restart that has attached worktrees to load does not scan either.
    env.attach(project.id, &env.wt_a).await?;
    let (env, log) = env.stop().await.start_logged().await?;
    eventually("loaded", || async {
        env.kernel.worktrees.status_count() == 1
    })
    .await?;
    assert_eq!(log.count("worktree list"), 0, "{:?}", log.calls());
    Ok(())
}

#[tokio::test]
async fn discovery_needs_a_local_repo() -> TestResult {
    let env = Env::new().await?;
    #[cfg(not(windows))]
    let remote_url = env.repo.to_string_lossy().into_owned();
    #[cfg(windows)]
    let remote_url = crate::file_url(&env.repo)?;
    let remote = env
        .kernel
        .projects
        .add(
            &Env::ctx(),
            None,
            ProjectSource::Remote {
                url: remote_url.clone(),
            },
            None,
        )
        .await?;
    assert_eq!(remote.local_repo, None);
    assert_eq!(
        code(env.kernel.worktrees.discover(remote.id).await),
        ErrorCode::InvalidRequest
    );
    // set-repo validates the repository against the project's source...
    let other = env.root.join("work").join("other");
    make_repo(&other)?;
    assert_eq!(
        code(env.kernel.projects.update(remote.id, Some(other)).await),
        ErrorCode::InvalidRequest
    );
    // ...and accepts a checkout whose origin is the project's URL.
    let clone = env.root.join("work").join("clone");
    git(
        &env.root,
        &["clone", "-q", &remote_url, clone.to_str().unwrap()],
    )?;
    let updated = env
        .kernel
        .projects
        .update(remote.id, Some(clone.clone()))
        .await?;
    assert_eq!(updated.local_repo.as_deref(), Some(clone.as_path()));
    assert_eq!(env.kernel.worktrees.discover(remote.id).await?.len(), 1);
    // The origin match also validates attach without going through local_repo.
    let attached = env.attach(remote.id, &clone).await?;
    assert_eq!(attached.worktree.origin, WorktreeOrigin::Attached);
    // Clearing works.
    let cleared = env.kernel.projects.update(remote.id, None).await?;
    assert_eq!(cleared.local_repo, None);
    Ok(())
}

// ---- attach -----------------------------------------------------------------

#[tokio::test]
async fn attach_main_checkout_and_linked_worktree_is_idempotent() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let mut sub = env.subscribe();

    let main = env.attach(project.id, &env.repo).await?;
    assert_eq!(main.worktree.path, env.repo);
    assert_eq!(main.worktree.origin, WorktreeOrigin::Attached);
    assert_eq!(main.worktree.state, WorktreeState::Ready);
    assert_eq!(main.worktree.branch, "main");
    expect(
        &mut sub,
        "upsert",
        |e| matches!(e, EventBody::WorktreeUpserted(w) if w.id == main.worktree.id),
    )
    .await?;

    let linked = env.attach(project.id, &env.wt_a).await?;
    assert_eq!(linked.worktree.branch, "feature-a");
    let detached = env.attach(project.id, &env.wt_b).await?;
    assert_eq!(detached.worktree.branch, "(detached)");

    // Same path (also through a symlink / trailing components) -> same row.
    let again = env.attach(project.id, &env.wt_a).await?;
    assert_eq!(again.worktree.id, linked.worktree.id);
    let link = env.root.join("link-to-a");
    crate::link_dir(&env.wt_a, &link)?;
    let via_link = env.attach(project.id, &link).await?;
    assert_eq!(via_link.worktree.id, linked.worktree.id);

    let listed = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(listed.items.len(), 3);
    // Statuses arrive for all of them.
    for w in [&main, &linked, &detached] {
        expect(&mut sub, "status", status_of(w.worktree.id, |_| true)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn single_and_batch_attach_record_and_preserve_first_attribution() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let mut sub = env.subscribe();

    let single_ctx = client_ctx(ClientKind::Cli, "fleet", "2.3.4");
    let single_origin = WorktreeCreation {
        via: CreatedVia::Cli,
        kind: CreationKind::Attach,
        client: Some("fleet 2.3.4".into()),
        session: None,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    };
    let single = env.attach_as(&single_ctx, project.id, &env.wt_a).await?;
    assert_eq!(single.worktree.created_by.as_ref(), Some(&single_origin));
    let event = expect(
        &mut sub,
        "single attach upsert",
        |event| matches!(event, EventBody::WorktreeUpserted(w) if w.id == single.worktree.id),
    )
    .await?;
    let EventBody::WorktreeUpserted(event_worktree) = &*event else {
        unreachable!()
    };
    assert_eq!(event_worktree, &single.worktree);

    // Reusing the path under another identity leaves first-write metadata.
    let repeat_ctx = client_ctx(ClientKind::Gui, "fleet-gui", "9.8.7");
    let repeated = env.attach_as(&repeat_ctx, project.id, &env.wt_a).await?;
    assert_eq!(repeated.worktree.id, single.worktree.id);
    assert_eq!(repeated.worktree.created_by.as_ref(), Some(&single_origin));

    let batch_ctx = client_ctx(ClientKind::McpHttp, "fleet-mcp-http", "3.4.5");
    let batch_origin = WorktreeCreation {
        via: CreatedVia::Mcp,
        kind: CreationKind::Attach,
        client: Some("fleet-mcp-http 3.4.5".into()),
        session: None,
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    };
    let batch = env
        .kernel
        .worktrees
        .attach_many(&batch_ctx, project.id, vec![env.wt_b.clone()])
        .await?;
    assert!(matches!(batch[0].outcome, AttachOutcome::Attached(_)));
    let batch_entry = batch[0].outcome.entry().expect("new batch attachment");
    assert_eq!(
        batch_entry.worktree.created_by.as_ref(),
        Some(&batch_origin)
    );
    let batch_event = expect(
        &mut sub,
        "batch attach upsert",
        |event| matches!(event, EventBody::WorktreeUpserted(w) if w.id == batch_entry.worktree.id),
    )
    .await?;
    let EventBody::WorktreeUpserted(batch_event_worktree) = &*batch_event else {
        unreachable!()
    };
    assert_eq!(batch_event_worktree, &batch_entry.worktree);

    let batch_repeat_ctx = client_ctx(ClientKind::Other, "another-client", "7.6.5");
    let repeated_batch = env
        .kernel
        .worktrees
        .attach_many(&batch_repeat_ctx, project.id, vec![env.wt_b.clone()])
        .await?;
    assert!(matches!(
        repeated_batch[0].outcome,
        AttachOutcome::AlreadyAttached(_)
    ));
    let repeated_entry = repeated_batch[0]
        .outcome
        .entry()
        .expect("existing batch attachment");
    assert_eq!(repeated_entry.worktree.id, batch_entry.worktree.id);
    assert_eq!(
        repeated_entry.worktree.created_by.as_ref(),
        Some(&batch_origin)
    );

    // Both the single and batch upserts persist the complete first-write row,
    // including after an attach from a different client reused each path.
    for expected in [&single.worktree, &batch_entry.worktree] {
        let id = expected.id;
        let stored = env
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await?
            .ok_or("attached worktree missing from persistent store")?;
        assert_eq!(&stored, expected);
    }
    Ok(())
}

#[tokio::test]
async fn attach_validates_the_path() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;

    // A different repository.
    let foreign = env.root.join("work").join("foreign");
    make_repo(&foreign)?;
    assert_eq!(
        code(env.attach(project.id, &foreign).await),
        ErrorCode::InvalidRequest
    );

    // Not a repository, a subdirectory of a worktree, a missing path.
    let plain = env.root.join("work").join("plain");
    std::fs::create_dir_all(&plain)?;
    assert_eq!(
        code(env.attach(project.id, &plain).await),
        ErrorCode::InvalidRequest
    );
    std::fs::create_dir_all(env.repo.join("sub"))?;
    assert_eq!(
        code(env.attach(project.id, &env.repo.join("sub")).await),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        code(env.attach(project.id, &env.root.join("nope")).await),
        ErrorCode::InvalidRequest
    );
    // The repository's .git directory is not a worktree either.
    assert_eq!(
        code(env.attach(project.id, &env.repo.join(".git")).await),
        ErrorCode::InvalidRequest
    );

    // Anything inside $FLEET_HOME, even a real worktree of the project.
    let inside = env
        .kernel
        .worktrees
        .create(&Env::ctx(), project.id, None, None, None)
        .await?;
    eventually("owned worktree ready", || async {
        env.kernel
            .worktrees
            .get(inside.worktree.id)
            .await
            .is_ok_and(|w| w.state == WorktreeState::Ready)
    })
    .await?;
    let err = env
        .attach(project.id, &inside.worktree.path)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("data directory"), "{}", err.message);

    // Nothing was tracked by the failures.
    let listed = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(listed.items.len(), 1, "only the owned worktree");
    Ok(())
}

#[tokio::test]
async fn a_checkout_belongs_to_one_project() -> TestResult {
    let env = Env::new().await?;
    let first = env.add_project().await?;
    // The same repository added a second time becomes a second project.
    let second = env.add_project().await?;
    assert_ne!(first.id, second.id);
    env.attach(first.id, &env.wt_a).await?;
    assert_eq!(
        code(env.attach(second.id, &env.wt_a).await),
        ErrorCode::Conflict
    );
    Ok(())
}

// ---- tracking ---------------------------------------------------------------

#[tokio::test]
async fn attached_worktrees_get_status_events_from_the_watcher() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let main = env.attach(project.id, &env.repo).await?.worktree;
    let linked = env.attach(project.id, &env.wt_a).await?.worktree;
    let mut sub = env.subscribe();

    for (wt, path) in [(&linked, &env.wt_a), (&main, &env.repo)] {
        eventually("initial status", || async {
            env.kernel
                .worktrees
                .status(wt.id)
                .is_some_and(|s| s.head.is_some())
        })
        .await?;
        let head0 = env.kernel.worktrees.status(wt.id).and_then(|s| s.head);

        // Stage: the index changes, the watcher notices.
        stage(&env.watch, &mut sub, path, wt.id).await?;

        // Commit: HEAD moves, the tree is clean again.
        git(path, &["commit", "-q", "-m", "change"])?;
        common::report(&env.watch, path).await?;
        let after = expect(
            &mut sub,
            "committed",
            status_of(wt.id, |s| !s.is_dirty() && s.head != head0),
        )
        .await?;
        let EventBody::WorktreeStatus { status, .. } = &*after else {
            unreachable!()
        };
        assert_ne!(status.head, head0);
    }
    Ok(())
}

#[tokio::test]
async fn refresh_picks_up_untracked_files() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.attach(project.id, &env.wt_a).await?.worktree;
    let mut sub = env.subscribe();
    expect(&mut sub, "clean", status_of(wt.id, |s| !s.is_dirty())).await?;
    std::fs::write(env.wt_a.join("new.txt"), "x")?;
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    expect(
        &mut sub,
        "untracked",
        status_of(wt.id, |s| s.untracked == 1),
    )
    .await?;
    Ok(())
}

// ---- sessions ---------------------------------------------------------------

fn session_in(worktree: WorktreeId) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: Some(worktree),
        cwd: None,
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

#[tokio::test]
async fn sessions_run_in_an_attached_worktree() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.attach(project.id, &env.wt_a).await?.worktree;
    let mut sub = env.subscribe();

    let session = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(wt.id))
        .await?;
    assert_eq!(session.cwd, env.wt_a);
    assert_eq!(session.worktree_id, Some(wt.id));
    assert_eq!(env.kernel.worktrees.lease_count(wt.id), 1);

    env.kernel
        .sessions
        .send_turn(&Env::ctx(), session.id, TurnInput::text("hi"))
        .await?;
    expect(&mut sub, "turn end", |e| {
        matches!(e, EventBody::Session { event, .. }
            if matches!(&event.kind, EventKind::TurnEnded { outcome: TurnOutcome::Completed, .. }))
    })
    .await?;
    Ok(())
}

// ---- detach / remove --------------------------------------------------------

#[tokio::test]
async fn detach_untracks_without_touching_files_or_the_user_repo() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let main = env.attach(project.id, &env.repo).await?.worktree;
    let linked = env.attach(project.id, &env.wt_a).await?.worktree;
    std::fs::write(env.wt_a.join("wip.txt"), "unsaved work")?;
    let before = env.worktree_list()?;
    let head_before = git(&env.wt_a, &["rev-parse", "HEAD"])?;
    let mut sub = env.subscribe();

    // Dirty trees detach fine: nothing is deleted.
    env.kernel
        .handle(
            &Env::ctx(),
            RequestBody::DetachWorktree {
                id: linked.id,
                force: false,
            },
        )
        .await?;
    expect(
        &mut sub,
        "removed event",
        |e| matches!(e, EventBody::WorktreeRemoved { id, .. } if *id == linked.id),
    )
    .await?;
    assert_eq!(
        code(env.kernel.worktrees.get(linked.id).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        std::fs::read_to_string(env.wt_a.join("wip.txt"))?,
        "unsaved work"
    );
    assert_eq!(env.worktree_list()?, before, "git worktree list unchanged");
    assert_eq!(git(&env.wt_a, &["rev-parse", "HEAD"])?, head_before);
    assert!(env.repo.join(".git/worktrees").is_dir());

    // The other one is still tracked; detaching twice is NotFound.
    assert!(env.kernel.worktrees.get(main.id).await.is_ok());
    assert_eq!(
        code(env.kernel.worktrees.detach(linked.id, false).await),
        ErrorCode::NotFound
    );
    // And it can be attached again (new row).
    let again = env.attach(project.id, &env.wt_a).await?;
    assert_ne!(again.worktree.id, linked.id);
    Ok(())
}

#[tokio::test]
async fn detach_refuses_owned_worktrees_and_remove_refuses_attached_ones() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let attached = env.attach(project.id, &env.wt_a).await?.worktree;
    let owned = env
        .kernel
        .worktrees
        .create(&Env::ctx(), project.id, None, None, None)
        .await?
        .worktree;
    eventually("owned ready", || async {
        env.kernel
            .worktrees
            .get(owned.id)
            .await
            .is_ok_and(|w| w.state == WorktreeState::Ready)
    })
    .await?;

    assert_eq!(
        code(env.kernel.worktrees.detach(owned.id, true).await),
        ErrorCode::InvalidRequest
    );
    for force in [false, true] {
        let err = env
            .kernel
            .handle(
                &Env::ctx(),
                RequestBody::RemoveWorktree {
                    id: attached.id,
                    force,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("detach"), "{}", err.message);
    }
    assert!(env.wt_a.join("README").exists());
    assert!(env.kernel.worktrees.get(attached.id).await.is_ok());
    Ok(())
}

/// Paths are resolved by the client; the daemon never guesses against its own
/// working directory.
#[tokio::test]
async fn the_daemon_refuses_relative_paths() -> TestResult {
    let env = Env::new().await?;
    let relative = PathBuf::from("work/repo");
    let err = env
        .kernel
        .projects
        .add(
            &Env::ctx(),
            None,
            ProjectSource::Local {
                path: relative.clone(),
            },
            None,
        )
        .await
        .unwrap_err();
    let win_rel = "absolute local Windows drive path";
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    crate::assert_msg(&err.message, "relative", win_rel);

    let project = env.add_project().await?;
    let err = env.attach(project.id, &relative).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    crate::assert_msg(&err.message, "relative", win_rel);

    let err = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::UpdateProject {
                source: None,
                allow_unrelated_history: false,
                id: project.id,
                local_repo: Some(relative),
                reuse: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    crate::assert_msg(&err.message, "relative", win_rel);
    Ok(())
}

/// Fleet's own mirrors live under `$FLEET_HOME` and carry the project's
/// `origin`: they must never be accepted as "the user's checkout".
#[tokio::test]
async fn update_project_refuses_paths_inside_fleet_home() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    for inside in [project.mirror_path.clone(), env.paths.home.join("repos")] {
        let err = env
            .kernel
            .handle(
                &Env::ctx(),
                RequestBody::UpdateProject {
                    source: None,
                    allow_unrelated_history: false,
                    id: project.id,
                    local_repo: Some(inside.clone()),
                    reuse: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest, "{}", inside.display());
        assert!(
            err.message.contains("data directory"),
            "{}: {}",
            inside.display(),
            err.message
        );
    }
    // The user's own checkout still works.
    let updated = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::UpdateProject {
                source: None,
                allow_unrelated_history: false,
                id: project.id,
                local_repo: Some(env.repo.clone()),
                reuse: None,
            },
        )
        .await?;
    let ResponseBody::Project(updated) = updated else {
        panic!("unexpected {updated:?}")
    };
    assert_eq!(updated.local_repo, Some(env.repo.clone()));
    Ok(())
}

#[tokio::test]
async fn forced_detach_of_an_owned_worktree_fails_without_stopping_its_sessions() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let owned = env
        .kernel
        .worktrees
        .create(&Env::ctx(), project.id, None, None, None)
        .await?
        .worktree;
    eventually("owned ready", || async {
        env.kernel
            .worktrees
            .get(owned.id)
            .await
            .is_ok_and(|w| w.state == WorktreeState::Ready)
    })
    .await?;
    let session = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(owned.id))
        .await?;
    assert_eq!(env.kernel.worktrees.lease_count(owned.id), 1);

    for force in [true, false] {
        let err = env
            .kernel
            .handle(
                &Env::ctx(),
                RequestBody::DetachWorktree {
                    id: owned.id,
                    force,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest, "force={force}");
    }
    // Nothing was drained or stopped: the session still holds its lease and
    // is not stopped, and the worktree still takes new sessions.
    assert_eq!(env.kernel.worktrees.lease_count(owned.id), 1);
    let state = env.kernel.sessions.get(session.id).await?.state;
    assert!(
        !matches!(state, SessionState::Stopped | SessionState::Failed { .. }),
        "{state:?}"
    );
    env.kernel
        .sessions
        .create(&Env::ctx(), session_in(owned.id))
        .await?;
    assert_eq!(env.kernel.worktrees.lease_count(owned.id), 2);
    Ok(())
}

#[tokio::test]
async fn detach_waits_for_sessions_unless_forced_then_stops_them() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let wt = env.attach(project.id, &env.wt_a).await?.worktree;
    let session = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(wt.id))
        .await?;
    assert_eq!(env.kernel.worktrees.lease_count(wt.id), 1);

    let err = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::DetachWorktree {
                id: wt.id,
                force: false,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(env.kernel.worktrees.get(wt.id).await.is_ok());
    // The refusal leaves the worktree usable.
    let second = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(wt.id))
        .await?;
    assert_eq!(env.kernel.worktrees.lease_count(wt.id), 2);
    let _ = second;

    env.kernel
        .handle(
            &Env::ctx(),
            RequestBody::DetachWorktree {
                id: wt.id,
                force: true,
            },
        )
        .await?;
    assert_eq!(
        code(env.kernel.worktrees.get(wt.id).await),
        ErrorCode::NotFound
    );
    eventually("sessions stopped", || async {
        env.kernel.sessions.counters().live == 0
    })
    .await?;
    let _ = session;
    assert!(env.wt_a.join("README").exists(), "checkout untouched");
    assert!(env.worktree_list()?.contains("repo-feature-a"));
    Ok(())
}

// ---- restart ----------------------------------------------------------------

#[tokio::test]
async fn attached_worktrees_survive_a_restart_and_keep_tracking() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let main = env.attach(project.id, &env.repo).await?.worktree;
    let linked = env.attach(project.id, &env.wt_a).await?.worktree;
    env.kernel.shutdown().await;
    let Env {
        _tmp,
        paths,
        kernel,
        watch,
        wt_a,
        repo,
        ..
    } = env;
    drop(kernel);

    let kernel = open(&paths, &watch).await?;
    let sub_kernel = Arc::clone(&kernel);
    let mut sub = sub_kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    let listed = kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(listed.items.len(), 2);
    for e in &listed.items {
        assert_eq!(e.worktree.origin, WorktreeOrigin::Attached);
        assert_eq!(e.worktree.state, WorktreeState::Ready);
    }
    let reloaded = kernel.projects.get(project.id).await?;
    assert_eq!(reloaded.local_repo.as_deref(), Some(repo.as_path()));
    // The initial pass computes statuses again...
    eventually("statuses", || async {
        kernel.worktrees.status(main.id).is_some() && kernel.worktrees.status(linked.id).is_some()
    })
    .await?;
    // ...and the watchers are back: a stage is noticed without a refresh.
    stage(&watch, &mut sub, &wt_a, linked.id).await?;
    // Detach works on a reloaded row too.
    kernel.worktrees.detach(main.id, false).await?;
    Ok(())
}

// ---- bulk attach ------------------------------------------------------------

#[tokio::test]
async fn bulk_attach_settles_each_path_on_its_own() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let ctx = Env::ctx();
    let foreign = env.root.join("work").join("foreign");
    make_repo(&foreign)?;
    let paths = vec![
        env.wt_a.clone(),                   // 0: attached
        foreign.clone(),                    // 1: another repository
        env.root.join("no-such-dir"),       // 2: does not exist
        PathBuf::from("relative/worktree"), // 3: not absolute
        env.wt_b.clone(),                   // 4: attached
        env.wt_a.clone(),                   // 5: the same checkout again
        env.repo.clone(),                   // 6: the main checkout
        env.repo.join(".git"),              // 7: not the root of a work tree
    ];
    let mut sub = env.subscribe();
    let results = env
        .kernel
        .worktrees
        .attach_many(&ctx, project.id, paths.clone())
        .await?;
    assert_eq!(results.len(), paths.len());
    for (result, path) in results.iter().zip(&paths) {
        let failed = matches!(result.outcome, AttachOutcome::Failed(_));
        let expected = if cfg!(windows) && failed {
            Path::new("")
        } else {
            path.as_path()
        };
        assert_eq!(result.path, expected, "results come back in request order");
    }
    let id_of = |r: &[AttachResult], i: usize| r[i].outcome.entry().map(|e| e.worktree.id);
    for i in [0, 4, 6] {
        assert!(
            matches!(results[i].outcome, AttachOutcome::Attached(_)),
            "{i}: {:?}",
            results[i]
        );
    }
    assert!(
        matches!(results[5].outcome, AttachOutcome::AlreadyAttached(_)),
        "{:?}",
        results[5]
    );
    assert_eq!(id_of(&results, 5), id_of(&results, 0));
    for (i, want) in [
        (1, "not a worktree of project"),
        (2, "no-such-dir"),
        (3, "absolute"),
        (7, "not the root of a git worktree"),
    ] {
        match &results[i].outcome {
            AttachOutcome::Failed(e) => {
                assert_eq!(e.code, ErrorCode::InvalidRequest, "{i}: {e:?}");
                assert!(e.message.contains(want), "{i}: {e:?}");
            }
            other => panic!("{i}: expected a refusal, got {other:?}"),
        }
    }

    // Three rows and three announcements; the refused paths left nothing.
    let listed = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(listed.items.len(), 3);
    for i in [0, 4, 6] {
        let id = id_of(&results, i).expect("attached");
        expect(
            &mut sub,
            "upsert",
            move |e| matches!(e, EventBody::WorktreeUpserted(w) if w.id == id),
        )
        .await?;
        eventually("status", || async {
            env.kernel.worktrees.status(id).is_some()
        })
        .await?;
    }

    // Doing it again changes nothing.
    let again = env
        .kernel
        .worktrees
        .attach_many(&ctx, project.id, paths.clone())
        .await?;
    for (i, first) in [(0, 0), (4, 4), (5, 0), (6, 6)] {
        assert!(
            matches!(again[i].outcome, AttachOutcome::AlreadyAttached(_)),
            "{i}: {:?}",
            again[i]
        );
        assert_eq!(id_of(&again, i), id_of(&results, first), "{i}");
    }
    for i in [1, 2, 3, 7] {
        assert!(matches!(again[i].outcome, AttachOutcome::Failed(_)), "{i}");
    }

    // A checkout belongs to one project.
    let second = env.add_project().await?;
    let taken = env
        .kernel
        .worktrees
        .attach_many(&ctx, second.id, vec![env.wt_a.clone()])
        .await?;
    match &taken[0].outcome {
        AttachOutcome::Failed(e) => assert_eq!(e.code, ErrorCode::Conflict, "{e:?}"),
        other => panic!("expected a conflict, got {other:?}"),
    }

    // The request is bounded, an empty one is fine, and an unknown project
    // fails as a whole.
    assert_eq!(
        code(
            env.kernel
                .worktrees
                .attach_many(
                    &ctx,
                    project.id,
                    vec![env.wt_a.clone(); MAX_ATTACH_PATHS + 1]
                )
                .await
        ),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        env.kernel
            .worktrees
            .attach_many(&ctx, project.id, Vec::new())
            .await?
            .len(),
        0
    );
    assert_eq!(
        code(
            env.kernel
                .worktrees
                .attach_many(&ctx, ProjectId::new(), vec![env.wt_a.clone()])
                .await
        ),
        ErrorCode::NotFound
    );

    // The same, through the request dispatcher.
    let resp = env
        .kernel
        .handle(
            &Env::ctx(),
            RequestBody::AttachWorktrees {
                project: project.id,
                paths: vec![env.wt_a.clone(), foreign],
            },
        )
        .await?;
    let ResponseBody::WorktreesAttached(over_the_wire) = resp else {
        panic!("unexpected {resp:?}");
    };
    assert!(matches!(
        over_the_wire[0].outcome,
        AttachOutcome::AlreadyAttached(_)
    ));
    assert!(matches!(over_the_wire[1].outcome, AttachOutcome::Failed(_)));
    Ok(())
}

/// Many paths in one request: every one is attached with its own slug (even
/// when directory names collide), and the git processes spent are a small
/// constant per path rather than the four the one-at-a-time path used.
#[tokio::test]
async fn bulk_attach_of_many_paths_is_cheap_in_git_processes() -> TestResult {
    const N: usize = 24;
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let ctx = Env::ctx();
    let mut paths = Vec::new();
    for i in 0..N {
        // Two parents, same leaf names: the slugs derived from them collide.
        let dir = env.root.join("work").join(format!("group{}", i % 2));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!("wt{}", i / 2));
        git(
            &env.repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                &format!("bulk-{i}"),
                path.to_str().unwrap(),
            ],
        )?;
        paths.push(path);
    }
    // Let the filesystem settle so no stray event rescans a fresh worktree.
    tokio::time::sleep(Duration::from_millis(800)).await;

    let before = env.kernel.deps.git.stats().spawned_total;
    let results = env
        .kernel
        .worktrees
        .attach_many(&ctx, project.id, paths.clone())
        .await?;
    assert_eq!(results.len(), N);
    assert!(
        results
            .iter()
            .all(|r| matches!(r.outcome, AttachOutcome::Attached(_))),
        "{results:?}"
    );
    let slugs: HashSet<_> = results
        .iter()
        .filter_map(|r| r.outcome.entry())
        .map(|e| e.worktree.slug.clone())
        .collect();
    assert_eq!(slugs.len(), N, "every worktree got its own slug");
    eventually("every status", || async {
        env.kernel.worktrees.status_count() == N
    })
    .await?;
    let spent = env.kernel.deps.git.stats().spawned_total - before;
    // `rev-parse` + `symbolic-ref` + `status` + one cached diff-stat call per
    // path, one shared lookup of the repository, and slack for a stray watcher
    // event and the first repository-wide base/probe refresh.
    let limit = (4 + u64::from(cfg!(windows))) * N as u64 + 12;
    assert!(spent <= limit, "{spent} git processes for {N} paths");
    Ok(())
}

// ---- restart: retention -------------------------------------------------------

/// A daemon that has been shut down, ready to start again on the same data.
struct Down {
    tmp: TempDir,
    root: PathBuf,
    paths: Paths,
    watch: Arc<FakeWatchSource>,
    repo: PathBuf,
    wt_a: PathBuf,
    wt_b: PathBuf,
}

impl Env {
    async fn stop(self) -> Down {
        self.kernel.shutdown().await;
        let Self {
            _tmp: tmp,
            root,
            paths,
            kernel,
            watch,
            repo,
            wt_a,
            wt_b,
        } = self;
        drop(kernel);
        Down {
            tmp,
            root,
            paths,
            watch,
            repo,
            wt_a,
            wt_b,
        }
    }
}

impl Down {
    async fn start(self) -> TestResult<Env> {
        self.start_with(config()).await
    }

    /// Starts again with every git call recorded (see [`GitLog`]).
    async fn start_logged(self) -> TestResult<(Env, GitLog)> {
        let log = GitLog::install(&self.root)?;
        let config = DaemonConfig {
            git_bin: Some(log.wrapper.clone()),
            git_budget: 8,
            ..config()
        };
        Ok((self.start_with(config).await?, log))
    }

    async fn start_with(self, config: DaemonConfig) -> TestResult<Env> {
        let kernel = Kernel::open_with_watch_source(
            self.paths.clone(),
            config,
            drivers(),
            Supervisor::default(),
            self.watch.clone(),
        )
        .await?;
        Ok(Env {
            _tmp: self.tmp,
            root: self.root,
            paths: self.paths,
            kernel,
            watch: self.watch,
            repo: self.repo,
            wt_a: self.wt_a,
            wt_b: self.wt_b,
        })
    }
}

async fn git_records(kernel: &Kernel, project: ProjectId) -> TestResult<Vec<GitAttachment>> {
    Ok(kernel
        .deps
        .store
        .read(move |conn| fleet_store::worktrees::git_attachments(conn, project))
        .await?)
}

/// Statuses without the clock, for before/after comparisons.
fn same_status(a: &WorktreeStatus, b: &WorktreeStatus) -> bool {
    let strip = |s: &WorktreeStatus| WorktreeStatus {
        observed_at: None,
        ..s.clone()
    };
    strip(a) == strip(b)
}

/// The main checkout and both linked worktrees, attached, with their statuses
/// saved in the snapshot the way a restart finds them. `wt_a` has an
/// untracked file.
async fn attached_trio(env: &Env) -> TestResult<(Project, [Worktree; 3])> {
    let project = env.add_project().await?;
    let main = env.attach(project.id, &env.repo).await?.worktree;
    let a = env.attach(project.id, &env.wt_a).await?.worktree;
    let b = env.attach(project.id, &env.wt_b).await?.worktree;
    std::fs::write(env.wt_a.join("untracked.txt"), "u")?;
    // Fingerprints are only trusted once their files are older than the scan.
    tokio::time::sleep(Duration::from_millis(400)).await;
    env.kernel
        .worktrees
        .refresh(vec![main.id, a.id, b.id])
        .await?;
    eventually("rescanned", || async {
        env.kernel
            .worktrees
            .status(a.id)
            .is_some_and(|s| s.untracked == 1)
            && env.kernel.worktrees.status(main.id).is_some()
            && env.kernel.worktrees.status(b.id).is_some()
    })
    .await?;
    // The debounced writer saves every worktree that has a fingerprint.
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually("snapshot saved", || async {
        env.kernel
            .deps
            .store
            .read({
                let key = key.clone();
                move |conn| fleet_store::kv::get(conn, &key)
            })
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == 3))
    })
    .await?;
    Ok((project, [main, a, b]))
}

#[tokio::test]
async fn restart_adopts_attached_statuses_without_running_git_per_worktree() -> TestResult {
    let env = Env::new().await?;
    let (project, wts) = attached_trio(&env).await?;
    let before: Vec<_> = wts
        .iter()
        .map(|w| env.kernel.worktrees.status(w.id).expect("status"))
        .collect();

    // Where each one keeps its git state was written when it was attached.
    let records = git_records(&env.kernel, project.id).await?;
    assert_eq!(records.len(), 3);
    assert!(
        records.iter().all(|r| r.common == env.repo.join(".git")),
        "{records:?}"
    );
    let admins: BTreeSet<&str> = records.iter().map(|r| r.admin.as_str()).collect();
    assert_eq!(
        admins,
        BTreeSet::from([".", "repo-feature-a", "repo-feature-b"])
    );

    let (env, log) = env.stop().await.start_logged().await?;
    eventually("statuses", || async {
        wts.iter()
            .all(|w| env.kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    // Nothing changed while the daemon was down: no `rev-parse` probe, no
    // `worktree list`, the one `for-each-ref` of the repository (a second is a
    // late ref event answered with another whole-repository read), and no
    // `status` for any of the three. (One stale event the OS can still hand
    // the new watcher is answered with one scan; a restart that rescans
    // instead of adopting scans all three.)
    let calls = log.settled("for-each-ref").await?;
    assert!(
        calls
            .keys()
            .all(|c| matches!(c.as_str(), "for-each-ref" | "status")),
        "git calls after a restart with nothing changed:\n{}",
        log.raw()
    );
    assert!(
        (1..=2).contains(calls.get("for-each-ref").unwrap_or(&0)),
        "git calls after a restart with nothing changed:\n{}",
        log.raw()
    );
    assert!(
        calls.get("status").copied().unwrap_or(0) <= 1,
        "git calls after a restart with nothing changed:\n{}",
        log.raw()
    );
    for (w, was) in wts.iter().zip(&before) {
        let now = env.kernel.worktrees.status(w.id).expect("status");
        assert!(same_status(was, &now), "{was:?} vs {now:?}");
    }

    // A change made right away is reported, whether or not the watcher is up
    // yet: statuses are adopted first, then the watchers start, and the
    // fingerprints are read again once they run.
    let mut sub = env.subscribe();
    stage(&env.watch, &mut sub, &env.wt_b, wts[2].id).await?;
    Ok(())
}

/// A watcher slow to start (the daemon waits two seconds for it and carries on)
/// catches up once it is up: a change made while it was being set up is
/// reported although no watcher event ever said so.
#[tokio::test]
async fn a_change_made_while_the_watcher_is_starting_is_still_reported() -> TestResult {
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    down.watch.set_start_delay(Duration::from_secs(3));
    let env = down.start().await?;
    let mut sub = env.subscribe();
    std::fs::write(env.wt_b.join("late.txt"), "x")?;
    git(&env.wt_b, &["add", "late.txt"])?;
    expect(
        &mut sub,
        "staged, found by the catch-up",
        status_of(wts[2].id, |s| s.staged >= 1),
    )
    .await?;
    Ok(())
}

/// A user repository's stream that has delivered nothing may be dead for the
/// repository's own directories, and no probe may check (it would have to
/// write there). The daemon re-reads such a repository's worktree
/// fingerprints (stats only) until the stream delivers something, so a change
/// there is still picked up.
#[tokio::test]
async fn a_change_in_a_repository_whose_stream_is_dead_is_picked_up_by_the_sweep() -> TestResult {
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    down.watch.set_dead(true);
    let (env, log) = down.start_logged().await?;
    eventually("statuses", || async {
        wts.iter()
            .all(|w| env.kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    git_is_quiet(&log, &env.kernel).await;
    let before = log.dirs_of("status");
    let mut sub = env.subscribe();
    // The dead stream reports nothing, however it is told.
    std::fs::write(env.wt_b.join("unseen.txt"), "x")?;
    git(&env.wt_b, &["add", "unseen.txt"])?;
    common::report(&env.watch, &env.wt_b).await?;
    expect(
        &mut sub,
        "staged, found by the sweep",
        status_of(wts[2].id, |s| s.staged >= 1),
    )
    .await?;
    // Only the worktree that moved was scanned for it.
    let after = log.dirs_of("status");
    for (dir, n) in &after {
        let was = before.get(dir).copied().unwrap_or(0);
        assert_eq!(
            *n > was,
            *dir == env.wt_b,
            "{} was scanned {was} -> {n} times:\n{}",
            dir.display(),
            log.raw()
        );
    }
    Ok(())
}

/// Once a repository's stream has delivered something real it is proven, and
/// the sweep stops: nothing re-reads the repository on a schedule any more.
#[tokio::test]
async fn a_proven_repository_stream_is_not_swept() -> TestResult {
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    // Alive, but not yet proven: the daemon sweeps until it delivers.
    down.watch.set_unproven(true);
    let (env, log) = down.start_logged().await?;
    eventually("statuses", || async {
        wts.iter()
            .all(|w| env.kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    let mut sub = env.subscribe();
    // Real events from under each root that holds an attached worktree (the
    // main checkout's, and the linked worktrees') prove the stream.
    env.watch.dirty(&env.repo.join(".git"), &["."]).await;
    stage(&env.watch, &mut sub, &env.wt_a, wts[1].id).await?;
    assert_eq!(
        env.watch.delivered_roots(&env.repo.join(".git")),
        Some(fleet_git::Roots::COMMON | fleet_git::Roots::WORKTREES),
        "the stream is proven: {:?}",
        env.watch
    );
    git_is_quiet(&log, &env.kernel).await;
    let scans_of_b = || log.dirs_of("status").get(&env.wt_b).copied().unwrap_or(0);
    let before = scans_of_b();
    // A change nobody reports: with the stream proven no sweep re-reads the
    // repository, however many sweep intervals pass.
    std::fs::write(env.wt_b.join("unreported.txt"), "x")?;
    git(&env.wt_b, &["add", "unreported.txt"])?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        scans_of_b(),
        before,
        "a proven stream is not polled:\n{}",
        log.raw()
    );
    Ok(())
}

/// Proof is per root: a commit in the main checkout (the repository's `.git`
/// itself) says nothing about `worktrees/`, where the linked worktrees' state
/// lives, so the sweep goes on until `worktrees/` has delivered too.
#[tokio::test]
async fn an_event_from_the_main_checkout_does_not_prove_the_linked_worktrees_stream() -> TestResult
{
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    down.watch.set_unproven(true);
    let (env, log) = down.start_logged().await?;
    eventually("statuses", || async {
        wts.iter()
            .all(|w| env.kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    let common = env.repo.join(".git");
    let mut sub = env.subscribe();
    // The main checkout is heard from (a commit there)...
    env.watch.dirty(&common, &["."]).await;
    git_is_quiet(&log, &env.kernel).await;
    assert_eq!(
        env.watch.delivered_roots(&common),
        Some(fleet_git::Roots::COMMON),
        "only the common directory has delivered"
    );
    // ... and a linked worktree changes without anyone being told.
    std::fs::write(env.wt_b.join("unseen.txt"), "x")?;
    git(&env.wt_b, &["add", "unseen.txt"])?;
    expect(
        &mut sub,
        "staged, found by the sweep",
        status_of(wts[2].id, |s| s.staged >= 1),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn restart_rescans_only_the_attached_worktree_that_changed() -> TestResult {
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    let changed = down.wt_b.clone();
    // While the daemon is down, one worktree's index moves.
    std::fs::write(down.wt_b.join("staged.txt"), "s")?;
    git(&down.wt_b, &["add", "staged.txt"])?;
    let (env, log) = down.start_logged().await?;

    eventually("changed worktree rescanned", || async {
        env.kernel
            .worktrees
            .status(wts[2].id)
            .is_some_and(|s| s.staged == 1)
    })
    .await?;
    // One `for-each-ref` for the repository, and `git status` for the changed
    // worktree and nothing else. The changed worktree itself may legitimately
    // be scanned twice: the restart scans it, and the watcher can report the
    // `git add` made a moment before it started (the OS reports a change made
    // just before a watcher exists). What must never happen is a scan of a
    // worktree that did not change, or any other kind of git call.
    let calls = log.settled("for-each-ref").await?;
    // (One read for the repository; a second is a late ref event the watcher
    // was handed and answered with another whole-repository read. Reading per
    // worktree would be three.)
    assert!(
        (1..=2).contains(calls.get("for-each-ref").unwrap_or(&0)),
        "one tracking read for the repository:\n{}",
        log.raw()
    );
    assert!(
        calls
            .keys()
            .all(|c| matches!(c.as_str(), "for-each-ref" | "status" | "diff")),
        "only status, diff stats and for-each-ref are expected:\n{}",
        log.raw()
    );
    assert_eq!(
        log.dirs_of("status").keys().collect::<Vec<_>>(),
        vec![&changed],
        "only the changed worktree is scanned:\n{}",
        log.raw()
    );
    assert_eq!(
        env.kernel.worktrees.status(wts[1].id).map(|s| s.untracked),
        Some(1),
        "the unchanged worktree kept its saved status"
    );
    Ok(())
}

#[tokio::test]
async fn a_checkout_that_vanished_while_down_is_marked_and_the_repo_is_left_alone() -> TestResult {
    let env = Env::new().await?;
    let (_project, wts) = attached_trio(&env).await?;
    let down = env.stop().await;
    crate::remove_dir_all_retry(&down.wt_a).await?;
    let list_before = git(&down.repo, &["worktree", "list", "--porcelain"])?;
    let admins_before = admin_dirs(&down.repo)?;
    let (env, log) = down.start_logged().await?;

    // It is marked, with what was last known; the others are fine.
    eventually("marked missing", || async {
        env.kernel
            .worktrees
            .status(wts[1].id)
            .is_some_and(|s| s.missing)
    })
    .await?;
    let gone = env.kernel.worktrees.status(wts[1].id).expect("status");
    assert_eq!(gone.branch.as_deref(), Some("feature-a"));
    assert_eq!(gone.untracked, 1, "the last known counts are kept");
    for other in [wts[0].id, wts[2].id] {
        assert!(!env.kernel.worktrees.status(other).expect("status").missing);
    }
    let calls = log.settled("for-each-ref").await?;
    assert!(
        (1..=2).contains(calls.get("for-each-ref").unwrap_or(&0))
            && calls.keys().all(|call| call == "for-each-ref"),
        "only the repository-wide base/tracking read is expected:\n{}",
        log.raw()
    );
    // The daemon refuses to start an agent in it.
    assert_eq!(
        env.kernel
            .worktrees
            .lease(wts[1].id)
            .map(|_| ())
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    // Fleet never tidied up the user's repository.
    assert_eq!(
        git(&env.repo, &["worktree", "list", "--porcelain"])?,
        list_before
    );
    assert_eq!(admin_dirs(&env.repo)?, admins_before);
    assert!(!env.wt_a.exists());

    // A checkout that goes away while the daemon runs is noticed on the
    // next scan, and the mark clears when it is back.
    let moved = env.root.join("work").join("moved-b");
    std::fs::rename(&env.wt_b, &moved)?;
    env.kernel.worktrees.refresh(vec![wts[2].id]).await?;
    eventually("moved checkout marked", || async {
        env.kernel
            .worktrees
            .status(wts[2].id)
            .is_some_and(|s| s.missing)
    })
    .await?;
    std::fs::rename(&moved, &env.wt_b)?;
    env.kernel.worktrees.refresh(vec![wts[2].id]).await?;
    eventually("mark cleared", || async {
        env.kernel
            .worktrees
            .status(wts[2].id)
            .is_some_and(|s| !s.missing && s.observed_at.is_some())
    })
    .await?;

    // The mark is part of what a restart restores, with no scan for it.
    let (env, log) = env.stop().await.start_logged().await?;
    eventually("still marked", || async {
        env.kernel
            .worktrees
            .status(wts[1].id)
            .is_some_and(|s| s.missing)
    })
    .await?;
    let calls = log.settled("for-each-ref").await?;
    assert!(
        (1..=2).contains(calls.get("for-each-ref").unwrap_or(&0))
            && calls.keys().all(|call| call == "for-each-ref"),
        "only the repository-wide base/tracking read is expected:\n{}",
        log.raw()
    );
    assert!(
        !env.kernel
            .worktrees
            .status(wts[2].id)
            .expect("status")
            .missing
    );

    // And the way out is detaching: the user's repository stays untouched.
    env.kernel.worktrees.detach(wts[1].id, false).await?;
    assert_eq!(
        git(&env.repo, &["worktree", "list", "--porcelain"])?,
        list_before
    );
    Ok(())
}

/// A start that the mark refuses looks at the checkout again, so the next one
/// works with no refresh. Another refusal looks at nothing.
#[tokio::test]
async fn a_start_refused_by_the_mark_looks_again() -> TestResult {
    let env = Env::new().await?;
    let (_project, [_, a, b]) = attached_trio(&env).await?;
    let (trees, mut sub) = (&env.kernel.worktrees, env.subscribe());
    let away = env.root.join("away");
    std::fs::rename(&env.wt_a, &away)?;
    trees.refresh(vec![a.id]).await?;
    expect(&mut sub, "the mark", status_of(a.id, |s| s.missing)).await?;
    trees.wait_for_status_idle().await;
    std::fs::rename(&away, &env.wt_a)?;
    trees.set_draining(a.id, true)?;
    assert_eq!(code(trees.lease(a.id)), ErrorCode::Conflict);
    trees.wait_for_status_idle().await;
    trees.set_draining(a.id, false)?;
    // Results land in order: after this mark, a look at `a` would have landed.
    std::fs::rename(&env.wt_b, &away)?;
    trees.refresh(vec![b.id]).await?;
    expect(&mut sub, "the other mark", status_of(b.id, |s| s.missing)).await?;
    assert_eq!(code(trees.lease(a.id)), ErrorCode::Conflict);
    expect(&mut sub, "no mark", status_of(a.id, |s| !s.missing)).await?;
    trees.lease(a.id)?;
    Ok(())
}

fn admin_dirs(repo: &Path) -> TestResult<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    for entry in std::fs::read_dir(repo.join(".git").join("worktrees"))? {
        out.insert(entry?.file_name().to_string_lossy().into_owned());
    }
    Ok(out)
}

/// Rows written before the location was recorded (or by a build that lost
/// the write) are resolved once, with git, at the next start and then
/// recorded: the cost is paid a single time.
#[tokio::test]
async fn an_attached_row_without_a_recorded_location_is_resolved_and_recorded() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let legacy = Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: project.id,
        slug: Slug::parse("legacy").expect("slug"),
        branch: "feature-a".into(),
        base_ref: "main".into(),
        path: env.wt_a.clone(),
        state: WorktreeState::Ready,
        created_at: Timestamp::now(),
        origin: WorktreeOrigin::Attached,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    };
    env.kernel
        .deps
        .store
        .write(WriteCmd::UpsertWorktree(legacy.clone()))
        .await?;
    assert_eq!(git_records(&env.kernel, project.id).await?.len(), 0);

    let env = env.stop().await.start().await?;
    eventually("scanned", || async {
        env.kernel.worktrees.status(legacy.id).is_some()
    })
    .await?;
    eventually("recorded", || async {
        git_records(&env.kernel, project.id)
            .await
            .is_ok_and(|r| r.len() == 1 && r[0].id == legacy.id && r[0].admin == "repo-feature-a")
    })
    .await?;
    // And it is watched like any other: its watcher started before its first
    // scan, so a change after that scan is reported.
    let mut sub = env.subscribe();
    stage(&env.watch, &mut sub, &env.wt_a, legacy.id).await?;
    Ok(())
}

/// A recorded location can go stale while the daemon is down. The lazy pass
/// after boot notices (from the checkout's own `.git`, without git) and
/// repairs the record.
#[tokio::test]
async fn a_stale_recorded_location_is_noticed_and_repaired() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let linked = env.attach(project.id, &env.wt_a).await?.worktree;
    let good = git_records(&env.kernel, project.id).await?;
    assert_eq!(good.len(), 1);
    env.kernel
        .deps
        .store
        .write(WriteCmd::SetWorktreeGit {
            id: linked.id,
            common: good[0].common.clone(),
            admin: "pruned-and-re-added".into(),
        })
        .await?;

    let env = env.stop().await.start().await?;
    eventually("record repaired", || async {
        git_records(&env.kernel, project.id)
            .await
            .is_ok_and(|r| r == good)
    })
    .await?;
    // After the repair the worktree is watched under its real admin name.
    let mut sub = env.subscribe();
    stage(&env.watch, &mut sub, &env.wt_a, linked.id).await?;
    Ok(())
}

// ---- re-resolution is vetted like an attach ---------------------------------

fn sorted(mut records: Vec<GitAttachment>) -> Vec<GitAttachment> {
    records.sort_by_key(|r| r.id.to_string());
    records
}

fn lease_code(kernel: &Kernel, id: WorktreeId) -> ErrorCode {
    kernel
        .worktrees
        .lease(id)
        .map(|_| ())
        .expect_err("a worktree whose checkout is not trusted cannot be leased")
        .code
}

/// The user deletes a tracked checkout and `git init`s something else at the
/// same path. The daemon must neither record the new repository under the old
/// project nor report its status: the worktree is marked missing and keeps its
/// old record, at boot and when a refresh scans it later.
#[tokio::test]
async fn an_unrelated_repository_at_a_tracked_path_is_never_adopted() -> TestResult {
    let env = Env::new().await?;
    let (project, wts) = attached_trio(&env).await?;
    let before = sorted(git_records(&env.kernel, project.id).await?);
    let down = env.stop().await;
    crate::remove_dir_all_retry(&down.wt_a).await?;
    make_repo(&down.wt_a)?;
    let (env, _log) = down.start_logged().await?;

    eventually("marked missing", || async {
        env.kernel
            .worktrees
            .status(wts[1].id)
            .is_some_and(|s| s.missing)
    })
    .await?;
    let not_adopted = |env: &Env| -> TestResult {
        let status = env.kernel.worktrees.status(wts[1].id).expect("status");
        assert!(status.missing, "{status:?}");
        assert_ne!(
            status.branch.as_deref(),
            Some("main"),
            "the other repository's status must not be taken"
        );
        assert_eq!(lease_code(&env.kernel, wts[1].id), ErrorCode::Conflict);
        Ok(())
    };
    not_adopted(&env)?;
    assert_eq!(
        sorted(git_records(&env.kernel, project.id).await?),
        before,
        "the old record is kept; nothing is repointed"
    );
    // The others are fine.
    for other in [wts[0].id, wts[2].id] {
        assert!(!env.kernel.worktrees.status(other).expect("status").missing);
    }

    // Scanning it later (a refresh) does not adopt it either.
    env.kernel.worktrees.refresh(vec![wts[1].id]).await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    not_adopted(&env)?;
    assert_eq!(
        sorted(git_records(&env.kernel, project.id).await?),
        before,
        "still the old record after a refresh"
    );
    Ok(())
}

/// Replacing a checkout with a symlink to a sibling checkout resolves (git and
/// `canonicalize` agree on the sibling), but the path is no longer the
/// canonical one and the git state is another row's: refused, and the
/// sibling's tracking is untouched.
#[tokio::test]
async fn a_checkout_replaced_by_a_symlink_to_a_sibling_is_never_adopted() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let a = env.attach(project.id, &env.wt_a).await?.worktree;
    let b = env.attach(project.id, &env.wt_b).await?.worktree;
    eventually("statuses", || async {
        env.kernel.worktrees.status(a.id).is_some() && env.kernel.worktrees.status(b.id).is_some()
    })
    .await?;
    let before = sorted(git_records(&env.kernel, project.id).await?);
    let down = env.stop().await;
    crate::remove_dir_all_retry(&down.wt_b).await?;
    crate::link_dir(&down.wt_a, &down.wt_b)?;
    let env = down.start().await?;

    eventually("replaced checkout marked", || async {
        env.kernel.worktrees.status(b.id).is_some_and(|s| s.missing)
    })
    .await?;
    assert_eq!(lease_code(&env.kernel, b.id), ErrorCode::Conflict);
    assert_eq!(sorted(git_records(&env.kernel, project.id).await?), before);
    // The sibling is still tracked under its own git state: its watcher
    // events still reach it.
    assert!(!env.kernel.worktrees.status(a.id).expect("status").missing);
    let mut sub = env.subscribe();
    stage(&env.watch, &mut sub, &env.wt_a, a.id).await?;
    Ok(())
}

/// A `.git` file that points into `$FLEET_HOME` must not make fleet watch its
/// own mirror as a "user repository".
#[tokio::test]
async fn a_git_file_into_fleet_home_is_never_adopted() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let a = env.attach(project.id, &env.wt_a).await?.worktree;
    eventually("status", || async {
        env.kernel.worktrees.status(a.id).is_some()
    })
    .await?;
    let before = sorted(git_records(&env.kernel, project.id).await?);
    let down = env.stop().await;
    let inside = down.paths.home.join("somebody-elses-repo");
    make_repo(&inside)?;
    crate::remove_dir_all_retry(&down.wt_a).await?;
    std::fs::create_dir_all(&down.wt_a)?;
    std::fs::write(
        down.wt_a.join(".git"),
        format!("gitdir: {}\n", crate::git_path(&inside.join(".git"))),
    )?;
    let env = down.start().await?;

    eventually("marked missing", || async {
        env.kernel.worktrees.status(a.id).is_some_and(|s| s.missing)
    })
    .await?;
    assert_eq!(
        sorted(git_records(&env.kernel, project.id).await?),
        before,
        "fleet's own directory was not recorded as the user's repository"
    );
    Ok(())
}

/// The same vetting applies to a row resolved for the first time (attached
/// before the location was recorded) whose path now holds an unrelated
/// repository.
#[tokio::test]
async fn a_legacy_row_at_the_path_of_an_unrelated_repository_is_refused() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let foreign = env.root.join("work").join("foreign");
    make_repo(&foreign)?;
    let legacy = Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: project.id,
        slug: Slug::parse("legacy").expect("slug"),
        branch: "main".into(),
        base_ref: "main".into(),
        path: foreign,
        state: WorktreeState::Ready,
        created_at: Timestamp::now(),
        origin: WorktreeOrigin::Attached,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    };
    env.kernel
        .deps
        .store
        .write(WriteCmd::UpsertWorktree(legacy.clone()))
        .await?;

    let env = env.stop().await.start().await?;
    eventually("marked missing", || async {
        env.kernel
            .worktrees
            .status(legacy.id)
            .is_some_and(|s| s.missing)
    })
    .await?;
    assert_eq!(git_records(&env.kernel, project.id).await?.len(), 0);
    assert_eq!(lease_code(&env.kernel, legacy.id), ErrorCode::Conflict);
    // A refresh scans it, which resolves it again: still refused.
    env.kernel.worktrees.refresh(vec![legacy.id]).await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let status = env.kernel.worktrees.status(legacy.id).expect("status");
    assert!(status.missing, "{status:?}");
    assert_eq!(git_records(&env.kernel, project.id).await?.len(), 0);
    Ok(())
}

/// First start after the upgrade: many legacy rows are resolved at once (the
/// runner's budget bounds the processes), not one after another.
#[tokio::test]
async fn legacy_rows_are_resolved_in_parallel() -> TestResult {
    const N: usize = 12;
    let env = Env::new().await?;
    let project = env.add_project().await?;
    for i in 0..N {
        let path = env.root.join("work").join(format!("legacy-wt{i}"));
        git(
            &env.repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                &format!("legacy-{i}"),
                path.to_str().unwrap(),
            ],
        )?;
        let row = Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: WorktreeId::new(),
            project_id: project.id,
            slug: Slug::parse(&format!("legacy-{i}")).expect("slug"),
            branch: format!("legacy-{i}").into(),
            base_ref: "main".into(),
            path,
            state: WorktreeState::Ready,
            created_at: Timestamp::now(),
            origin: WorktreeOrigin::Attached,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        };
        env.kernel
            .deps
            .store
            .write(WriteCmd::UpsertWorktree(row))
            .await?;
    }
    let (env, _log) = env.stop().await.start_logged().await?;
    eventually("every row resolved and recorded", || async {
        git_records(&env.kernel, project.id)
            .await
            .is_ok_and(|r| r.len() == N)
    })
    .await?;
    eventually("every status", || async {
        env.kernel.worktrees.status_count() == N
    })
    .await?;
    let peak = env.kernel.deps.git.stats().peak_in_flight;
    assert!(
        peak >= 2,
        "legacy rows were probed one at a time (peak {peak})"
    );
    Ok(())
}

/// A checkout whose `.git` is a FIFO (opening it for reading blocks until a
/// writer shows up) must not stall the daemon's start, the checks of the
/// other worktrees, or its own marking.
// Uses POSIX mkfifo to place a blocking FIFO at .git.
#[cfg(unix)]
#[tokio::test]
async fn a_fifo_named_dot_git_does_not_stall_the_daemon() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let a = env.attach(project.id, &env.wt_a).await?.worktree;
    let b = env.attach(project.id, &env.wt_b).await?.worktree;
    eventually("statuses", || async {
        env.kernel.worktrees.status(a.id).is_some() && env.kernel.worktrees.status(b.id).is_some()
    })
    .await?;
    let down = env.stop().await;
    std::fs::remove_file(down.wt_a.join(".git"))?;
    let made = Command::new("mkfifo")
        .arg(down.wt_a.join(".git"))
        .status()?;
    assert!(made.success());
    let env = down.start().await?;

    eventually("the FIFO checkout is marked", || async {
        env.kernel.worktrees.status(a.id).is_some_and(|s| s.missing)
    })
    .await?;
    // The other worktree is tracked as usual. Its status is re-established
    // after the restart on its own schedule, so wait for it rather than read it.
    eventually("the other checkout is tracked", || async {
        env.kernel
            .worktrees
            .status(b.id)
            .is_some_and(|s| !s.missing)
    })
    .await?;
    let mut sub = env.subscribe();
    stage(&env.watch, &mut sub, &env.wt_b, b.id).await?;
    // And the daemon still shuts down.
    env.stop().await;
    Ok(())
}
