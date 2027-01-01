//! Project and worktree services against real git, through a real kernel.
//!
//! Fixture repositories are built with plain `git` under an isolated config.
//! The daemon's own git calls inherit the developer's environment (the kernel
//! builds its runner), which is fine for clone/worktree/status.

use crate::test_tempdir as tempfile;

use crate::common;

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use fleet_core::model::{
    CreatedVia, CreationKind, HarnessKind, HarnessRef, Project, ProjectSource, Worktree,
    WorktreeCreation, WorktreeState,
};
use fleet_core::{ProjectId, Slug, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
use fleet_daemon::test_support::FakeWatchSource;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::handshake::{ClientInfo, ClientKind};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::WorktreeEntry;
use parking_lot::Mutex;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// How long a test waits for the daemon. Generous on purpose, like the same
/// constant in `tests/attach.rs`: setting a mirror watcher up took up to 30 s
/// on a loaded machine, `FSEvents` reports a change seconds late, and a
/// watcher that was slow to start only catches up (by rescanning) once it is
/// finally up. A wait that succeeds costs nothing; only a failure takes this
/// long.
const WAIT: Duration = common::EVENT_WAIT;
/// Worktrees in the concurrency test.
const N: usize = 100;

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

fn make_source(dir: &Path, files: usize) -> TestResult {
    std::fs::create_dir_all(dir)?;
    git(dir, &["init", "-q", "-b", "main"])?;
    for i in 0..files {
        std::fs::write(dir.join(format!("f{i}.txt")), format!("file {i}\n"))?;
    }
    std::fs::write(dir.join("README"), "hello\n")?;
    git(dir, &["add", "."])?;
    git(dir, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

struct Env {
    _tmp: TempDir,
    /// Canonical temp root (git and `FSEvents` report real paths).
    root: PathBuf,
    paths: Paths,
    kernel: Arc<Kernel>,
}

impl Env {
    async fn new() -> TestResult<Self> {
        Self::with_config(DaemonConfig {
            // Keep the periodic fetch out of tests that are not about it.
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        })
        .await
    }

    async fn with_config(config: DaemonConfig) -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let paths = Paths::new(root.join("fleet"));
        let kernel = open(&paths, config).await?;
        Ok(Self {
            _tmp: tmp,
            root,
            paths,
            kernel,
        })
    }

    async fn with_fake_driver() -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let paths = Paths::new(root.join("fleet"));
        let kernel = Kernel::open_with_watch_source(
            paths.clone(),
            DaemonConfig {
                fetch_interval: Duration::from_hours(24),
                ..DaemonConfig::default()
            },
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::default(),
            fake(&paths),
        )
        .await?;
        Ok(Self {
            _tmp: tmp,
            root,
            paths,
            kernel,
        })
    }

    fn source(&self, name: &str, files: usize) -> TestResult<PathBuf> {
        let dir = self.root.join("src").join(name);
        make_source(&dir, files)?;
        Ok(dir)
    }

    fn subscribe(&self) -> TestResult<Subscription> {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .map_err(|e| format!("subscribe: {e:?}").into())
    }

    fn ctx(key: Option<&str>) -> fleet_daemon::ctx::RequestCtx {
        let mut ctx = fleet_daemon::ctx::RequestCtx::internal();
        ctx.meta.idempotency_key = key.map(Into::into);
        ctx
    }

    async fn add_project(&self, source: &Path) -> Result<Project, ServiceError> {
        self.kernel
            .projects
            .add(
                &Self::ctx(None),
                None,
                ProjectSource::Local {
                    path: source.to_owned(),
                },
                None,
            )
            .await
            .inspect(|p| {
                #[cfg(not(windows))]
                let _ = p;
                #[cfg(windows)]
                let _ = git(&p.mirror_path, &["config", "core.autocrlf", "false"]);
            })
    }

    async fn create_wt(&self, project: ProjectId) -> Result<WorktreeEntry, ServiceError> {
        self.kernel
            .worktrees
            .create(&Self::ctx(None), project, None, None, None)
            .await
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

/// The stand-in for the OS file watcher of the daemon at `paths`: one per
/// `$FLEET_HOME`, so a restarted daemon gets the same one. The tests here
/// check what the daemon does with a watcher event (and how many git calls it
/// costs), not what `FSEvents` delivers or how soon: they feed events by hand.
/// The real watcher has its own end-to-end tests in `fleet-git`.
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

async fn open(paths: &Paths, config: DaemonConfig) -> TestResult<Arc<Kernel>> {
    Ok(Kernel::open_with_watch_source(
        paths.clone(),
        config,
        DriverRegistry::new(),
        Supervisor::default(),
        fake(paths),
    )
    .await?)
}

/// Next event matching `pred`, failing after [`WAIT`].
async fn expect(
    sub: &mut Subscription,
    what: &str,
    pred: impl Fn(&EventBody) -> bool,
) -> TestResult<Arc<EventBody>> {
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut project_states: Vec<String> = Vec::new();
    let mut last_worktree_status: Option<String> = None;
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| {
                let project_states = if project_states.is_empty() {
                    "none".to_owned()
                } else {
                    project_states.join(" -> ")
                };
                let last_worktree_status = last_worktree_status.as_deref().unwrap_or("none");
                format!(
                    "timed out waiting for {what}; project states: {project_states}; \
                     last worktree status: {last_worktree_status}"
                )
            })?;
        match delivery {
            Some(Delivery::Event(j)) if pred(&j.body) => return Ok(j.body),
            Some(Delivery::Event(j)) => match &*j.body {
                EventBody::ProjectUpserted(project) => {
                    project_states.push(project_state_label(&project.state));
                }
                EventBody::WorktreeStatus { id, status, .. } => {
                    last_worktree_status = Some(format!(
                        "{id}: ahead={} behind={} staged={} untracked={} obs={:?}",
                        status.ahead,
                        status.behind,
                        status.staged,
                        status.untracked,
                        status.observed_at
                    ));
                }
                _ => {}
            },
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("bus closed".into()),
        }
    }
}

fn project_state_label(state: &fleet_core::model::ProjectState) -> String {
    match state {
        fleet_core::model::ProjectState::Ready => "Ready".to_owned(),
        fleet_core::model::ProjectState::Preparing { step, .. } => {
            format!("Preparing({step:?})")
        }
        fleet_core::model::ProjectState::Failed { reason } => format!("Failed({reason})"),
        fleet_core::model::ProjectState::Unknown => "Unknown".to_owned(),
    }
}

/// Polls `f` until it returns true.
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

fn dir_is_empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|mut d| d.next().is_none())
}

fn is_status_for(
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

/// Has the stand-in watcher report `checkout`'s worktree as changed, as the OS
/// watcher does when its `HEAD`, `index` or `logs/HEAD` changes.
async fn report(env_paths: &Paths, checkout: &Path) -> TestResult {
    common::report(&fake(env_paths), checkout).await
}

/// Waits until the daemon's git calls have settled: nothing new for 300 ms and
/// none running. (With the stand-in watcher nothing arrives out of the blue,
/// so this only waits for the answer to what the test did.)
async fn git_is_quiet(log: &common::GitLog, kernel: &Kernel) -> TestResult {
    let deadline = Instant::now() + WAIT;
    loop {
        let seen = log.entries().len();
        tokio::time::sleep(Duration::from_millis(300)).await;
        if log.entries().len() == seen && kernel.deps.git.stats().in_flight == 0 {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("git never went quiet:\n{}", log.raw()).into());
        }
    }
}

// ---- projects ---------------------------------------------------------------

#[tokio::test]
async fn add_project_from_local_path() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("My Repo", 3)?;
    let mut sub = env.subscribe()?;

    let project = env.add_project(&src).await?;
    assert_eq!(project.name, "My Repo");
    assert_eq!(project.slug.as_str(), "my-repo");
    assert_eq!(project.default_branch, "main");
    assert_eq!(project.mirror_path, env.paths.mirror(project.id));
    assert_eq!(
        project.source,
        ProjectSource::Local {
            path: src.canonicalize()?
        }
    );
    assert!(project.mirror_path.join("HEAD").exists(), "mirror exists");
    git(
        &project.mirror_path,
        &["rev-parse", "--verify", "refs/remotes/origin/main"],
    )?;

    let ev = expect(&mut sub, "ProjectUpserted", |e| {
        matches!(e, EventBody::ProjectUpserted(_))
    })
    .await?;
    assert!(matches!(&*ev, EventBody::ProjectUpserted(p) if p.id == project.id));

    assert_eq!(env.kernel.projects.get(project.id).await?, project);
    let page = env.kernel.projects.list(PageRequest::default()).await?;
    assert_eq!(page.items, vec![project.clone()]);

    // The same repo again gets a distinct, generated-suffix slug.
    let second = env.add_project(&src).await?;
    assert_ne!(second.id, project.id);
    assert_ne!(second.slug, project.slug);
    assert!(
        second.slug.as_str().starts_with("my-repo-"),
        "{}",
        second.slug
    );

    // Explicit name and default branch.
    git(&src, &["branch", "develop"])?;
    let named = env
        .kernel
        .projects
        .add(
            &Env::ctx(None),
            Some("  Custom Name ".into()),
            ProjectSource::Local { path: src.clone() },
            Some("develop".into()),
        )
        .await?;
    assert_eq!(named.name, "Custom Name");
    assert_eq!(named.slug.as_str(), "custom-name");
    assert_eq!(named.default_branch, "develop");
    Ok(())
}

#[tokio::test]
async fn add_refuses_relative_remote_paths_before_registration() -> TestResult {
    let env = Env::new().await?;
    for url in ["repo", "../repo", "~/repo", "./dir/host:repo"] {
        let source = ProjectSource::Remote { url: url.into() };
        let err = env.add_in_background(source, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest, "{url}");
    }
    assert_eq!(count_projects(&env).await?, 0);
    Ok(())
}

#[tokio::test]
async fn add_refuses_sources_inside_fleet_home() -> TestResult {
    let env = Env::new().await?;
    let inside = env.paths.home.join("repo");
    make_source(&inside, 1)?;
    for source in [
        ProjectSource::Local {
            path: inside.clone(),
        },
        ProjectSource::Remote {
            url: crate::file_url(&inside)?,
        },
    ] {
        let err = env.add_in_background(source, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    assert_eq!(count_projects(&env).await?, 0);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn add_refuses_a_plain_remote_path_into_fleet_home_before_clone() -> TestResult {
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let inside = env.paths.home.join("repo");
    make_source(&inside, 1)?;
    let link = env.root.join("link");
    std::os::unix::fs::symlink(&inside, &link)?;
    for path in [inside, link] {
        let source = ProjectSource::Remote {
            url: path.display().to_string(),
        };
        let result = env
            .kernel
            .projects
            .add(&Env::ctx(None), None, source, None)
            .await;
        assert_eq!(log.count("clone"), 0);
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    assert_eq!(count_projects(&env).await?, 0);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn add_refuses_an_implicit_git_path_inside_fleet_home_before_clone() -> TestResult {
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let inside = env.paths.home.join("repo");
    git(&env.paths.home, &["init", "--bare", "repo.git"])?;
    assert!(!inside.exists());
    let outside = env.root.join("external");
    std::fs::create_dir(&outside)?;
    std::os::unix::fs::symlink(inside.with_extension("git"), outside.with_extension("git"))?;
    for url in [
        inside.display().to_string(),
        format!("file://{}/", outside.display()),
    ] {
        let result = env
            .kernel
            .projects
            .add(&Env::ctx(None), None, ProjectSource::Remote { url }, None)
            .await;
        assert_eq!(log.count("clone"), 0);
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    Ok(())
}

// Windows rejects bare local paths in ProjectSource::Remote.
#[cfg(unix)]
#[tokio::test]
async fn add_accepts_a_plain_remote_path_to_a_git_bundle() -> TestResult {
    let env = Env::new().await?;
    let repo = env.source("repo", 1)?;
    git(&repo, &["bundle", "create", "repo.bundle", "--all"])?;
    let source = ProjectSource::Remote {
        url: repo.join("repo.bundle").display().to_string(),
    };
    let project = env
        .kernel
        .projects
        .add(&Env::ctx(None), None, source, None)
        .await?;
    assert!(project.is_ready());
    assert_eq!(
        git(
            &project.mirror_path,
            &["rev-parse", "refs/remotes/origin/main"]
        )?,
        git(&repo, &["rev-parse", "main"])?
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn add_refuses_git_directories_inside_fleet_home_before_clone() -> TestResult {
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let repo = env.paths.home.join("repo");
    make_source(&repo, 1)?;
    let checkout = env.root.join("checkout");
    std::fs::create_dir(&checkout)?;
    let link = checkout.join(".git");
    let admin = env.root.join("admin");
    std::fs::create_dir(&admin)?;
    std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n")?;
    std::fs::write(admin.join("commondir"), "../fleet/repo/.git\n")?;
    for target in ["../fleet/repo/.git", "../admin"] {
        std::fs::write(&link, format!("gitdir: {target}\n"))?;
        let source = ProjectSource::Remote {
            url: checkout.display().to_string(),
        };
        let result = env
            .kernel
            .projects
            .add(&Env::ctx(None), None, source, None)
            .await;
        assert_eq!(log.count("clone"), 0);
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    Ok(())
}

#[tokio::test]
async fn add_refuses_an_admin_directory_with_a_protected_common_directory() -> TestResult {
    let env = Env::new().await?;
    let admin = env.root.join("admin");
    std::fs::create_dir(&admin)?;
    std::fs::write(admin.join("commondir"), "../fleet/common\n")?;
    let common = env.paths.home.join("common");
    std::fs::create_dir_all(common.join("objects"))?;
    std::fs::write(common.join("refs"), "ordinary file")?;
    for head in ["ref: refs/heads/main\n", "notes\n"] {
        std::fs::write(admin.join("HEAD"), head)?;
        #[cfg(not(windows))]
        let url = admin.display().to_string();
        #[cfg(windows)]
        let url = crate::file_url(&admin)?;
        let source = ProjectSource::Remote { url };
        let err = env.add_in_background(source, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn add_checks_the_git_suffix_even_when_the_plain_directory_exists() -> TestResult {
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let plain = env.root.join("plain");
    std::fs::create_dir(&plain)?;
    git(&env.paths.home, &["init", "--bare", "repo.git"])?;
    std::os::unix::fs::symlink(env.paths.home.join("repo.git"), plain.with_extension("git"))?;
    let source = ProjectSource::Remote {
        url: plain.display().to_string(),
    };
    let before = log.raw();
    let err = env.add_in_background(source, None).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert_eq!(log.raw(), before);
    Ok(())
}

#[tokio::test]
async fn add_accepts_ordinary_head_and_commondir_files_in_a_checkout() -> TestResult {
    let env = Env::new().await?;
    for (name, head, common) in [
        ("notes", "Heading\n", "one\ntwo\n"),
        ("sample", "ref: refs/heads/main\n", "../../src\n"),
    ] {
        let repo = env.source(name, 1)?;
        std::fs::write(repo.join("HEAD"), head)?;
        std::fs::write(repo.join("commondir"), common)?;
        assert!(env.add_project(&repo).await?.is_ready());
    }
    Ok(())
}

#[tokio::test]
async fn add_project_rejects_bad_sources_without_residue() -> TestResult {
    let env = Env::new().await?;
    let plain = env.root.join("plain");
    std::fs::create_dir_all(&plain)?;
    let file = env.root.join("a-file");
    std::fs::write(&file, "x")?;
    let src = env.source("ok", 1)?;

    for path in [env.root.join("missing"), plain, file] {
        let r = env
            .kernel
            .projects
            .add(&Env::ctx(None), None, ProjectSource::Local { path }, None)
            .await;
        assert_eq!(code(r), ErrorCode::InvalidRequest);
    }
    // Unknown default branch.
    let r = env
        .kernel
        .projects
        .add(
            &Env::ctx(None),
            None,
            ProjectSource::Local { path: src },
            Some("nope".into()),
        )
        .await;
    assert_eq!(code(r), ErrorCode::InvalidRequest);
    // A remote that cannot be cloned.
    let r = env
        .kernel
        .projects
        .add(
            &Env::ctx(None),
            None,
            ProjectSource::Remote {
                url: crate::file_url(&env.root.join("no-such-repo.git"))?,
            },
            None,
        )
        .await;
    let err = r.expect_err("clone must fail");
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("clone"), "{}", err.message);
    // Option-looking URL.
    let r = env
        .kernel
        .projects
        .add(
            &Env::ctx(None),
            None,
            ProjectSource::Remote {
                url: "--upload-pack=touch /tmp/pwned".into(),
            },
            None,
        )
        .await;
    assert_eq!(code(r), ErrorCode::InvalidRequest);

    let listed = env.kernel.projects.list(PageRequest::default()).await?;
    assert_eq!(listed.items.len(), 0);
    assert!(
        dir_is_empty(&env.paths.repos),
        "no partial mirror may remain"
    );
    Ok(())
}

#[tokio::test]
async fn add_project_is_idempotent() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let source = ProjectSource::Local { path: src };

    // Concurrent duplicates and a later retry all return the same project.
    let ctx = Env::ctx(Some("k1"));
    let (a, b) = tokio::join!(
        env.kernel.projects.add(&ctx, None, source.clone(), None),
        env.kernel.projects.add(&ctx, None, source.clone(), None),
    );
    let (a, b) = (a?, b?);
    assert_eq!(a.id, b.id);
    let c = env
        .kernel
        .projects
        .add(&Env::ctx(Some("k1")), None, source.clone(), None)
        .await?;
    assert_eq!(c, a);
    assert_eq!(
        env.kernel
            .projects
            .list(PageRequest::default())
            .await?
            .items
            .len(),
        1
    );
    assert_eq!(
        std::fs::read_dir(&env.paths.repos)?.count(),
        1,
        "cloned once"
    );

    // A different key is a different request.
    let d = env
        .kernel
        .projects
        .add(&Env::ctx(Some("k2")), None, source, None)
        .await?;
    assert_ne!(d.id, a.id);
    Ok(())
}

#[tokio::test]
async fn remove_project_refused_while_worktrees_exist() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;

    assert_eq!(
        code(env.kernel.projects.remove(project.id).await),
        ErrorCode::Conflict
    );
    assert!(env.kernel.projects.get(project.id).await.is_ok());
    assert!(project.mirror_path.exists());

    env.kernel.worktrees.remove(wt.id, false).await?;
    let mut sub = env.subscribe()?;
    env.kernel.projects.remove(project.id).await?;
    expect(
        &mut sub,
        "ProjectRemoved",
        |e| matches!(e, EventBody::ProjectRemoved { id } if *id == project.id),
    )
    .await?;
    assert_eq!(
        code(env.kernel.projects.get(project.id).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(env.kernel.projects.remove(project.id).await),
        ErrorCode::NotFound
    );
    // The mirror leaves immediately (renamed into the trash) and is reaped.
    assert!(!project.mirror_path.exists());
    eventually("trash reaped", || async { dir_is_empty(&env.paths.trash) }).await?;
    Ok(())
}

/// The mirror holds the only copy of what a removed worktree leaves behind.
#[tokio::test]
async fn project_removal_keeps_work_that_only_the_mirror_holds() -> TestResult {
    use fleet_core::model::LocalWorkKind as Kind;
    for (kind, commits) in [
        (Kind::Branch, 1),
        (Kind::Tag, 1),
        (Kind::Stash, 2),
        (Kind::DetachedCommit, 1),
        (Kind::StagedFile, 0),
    ] {
        let env = Env::new().await?;
        let project = env.add_project(&env.source("repo", 2)?).await?;
        let wt = env.create_wt(project.id).await?.worktree;
        std::fs::write(wt.path.join("README"), "mine")?;
        let steps: &[&[&str]] = match kind {
            Kind::Branch => &[&["commit", "-qam", "mine"]],
            Kind::Tag => &[
                &["checkout", "-q", "--detach"],
                &["commit", "-qam", "mine"],
                &["tag", "v9"],
            ],
            Kind::Stash => &[&["stash", "-q"]],
            Kind::DetachedCommit => &[&["checkout", "-q", "--detach"], &["commit", "-qam", "mine"]],
            _ => &[&["add", "README"]],
        };
        for step in steps {
            git(&wt.path, step)?;
        }
        // These two are only in the registration of a checkout that is offline.
        let offline = wt.path.with_extension("offline");
        let (dir, version) = match kind {
            Kind::Branch => (&project.mirror_path, format!("{}:README", wt.branch)),
            Kind::Tag => (&project.mirror_path, "v9:README".to_owned()),
            Kind::Stash => (&project.mirror_path, "refs/stash:README".to_owned()),
            Kind::DetachedCommit => (&offline, "HEAD:README".to_owned()),
            _ => (&offline, ":README".to_owned()),
        };
        if *dir == offline {
            std::fs::rename(&wt.path, &offline)?;
        }
        env.kernel.worktrees.remove(wt.id, false).await?;

        let id = project.id;
        let person = client_ctx(ClientKind::Cli, "fleet", "0");
        let mut agent = client_ctx(ClientKind::Cli, "fleet", "0");
        agent.caller = Caller::Session(SessionCaller {
            session: None,
            harness: None,
            evidence: Evidence::Tree,
        });
        for (ctx, force) in [(&person, false), (&agent, false), (&agent, true)] {
            let request = RequestBody::RemoveProject { id, force };
            let refused = env.kernel.handle(ctx, request).await.unwrap_err();
            assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
            let [work] = &refused.local_work[..] else {
                panic!("{kind:?}: {refused:?}");
            };
            assert_eq!((work.kind, work.commits), (kind, commits));
            assert!(refused.message.contains(&work.name), "{refused:?}");
            assert_eq!(git(dir, &["show", &version])?, "mine", "{kind:?}");
            assert!(env.kernel.projects.get(id).await.is_ok());
        }
        let request = RequestBody::RemoveProject { id, force: true };
        env.kernel.handle(&person, request).await?;
        assert!(!project.mirror_path.exists());
    }
    Ok(())
}

#[tokio::test]
async fn project_removal_takes_pushed_work_but_not_an_unreadable_mirror() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    std::fs::write(wt.path.join("README"), "mine")?;
    git(&wt.path, &["commit", "-qam", "mine"])?;
    git(
        &wt.path,
        &["push", "-q", "origin", "HEAD:refs/heads/pushed"],
    )?;
    env.kernel.worktrees.remove(wt.id, false).await?;

    let broken = project.mirror_path.join("refs/heads/broken");
    std::fs::write(&broken, "not a commit\n")?;
    let refused = env.kernel.projects.remove(project.id).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(refused.message.contains("could not check"), "{refused:?}");
    assert!(env.kernel.projects.get(project.id).await.is_ok());

    std::fs::remove_file(&broken)?;
    env.kernel.projects.remove(project.id).await?;
    assert!(!project.mirror_path.exists());
    Ok(())
}

/// A fetch can prune the branch that made the check pass.
#[tokio::test]
async fn project_removal_keeps_a_fetch_out_from_the_check_to_the_move() -> TestResult {
    let env = Env::new().await?;
    let id = env.add_project(&env.source("repo", 2)?).await?.id;
    let svc = &env.kernel.projects;
    let (order, waits) = svc.hold_order().await;
    let kernel = Arc::clone(&env.kernel);
    let removal = tokio::spawn(async move { kernel.projects.remove(id).await });
    eventually("the mirror is checked", || async { waits() }).await?;
    assert!(!svc.fetch_can_start(id));
    drop(order);
    removal.await??;
    Ok(())
}

#[tokio::test]
async fn project_removal_refuses_a_ready_project_whose_mirror_is_not_there() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let offline = project.mirror_path.with_extension("offline");
    std::fs::rename(&project.mirror_path, &offline)?;
    let refused = env.kernel.projects.remove(project.id).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(refused.message.contains("could not check"), "{refused:?}");
    assert!(refused.message.contains("--force"), "{refused:?}");
    std::fs::rename(&offline, &project.mirror_path)?;
    env.kernel.projects.remove(project.id).await?;
    Ok(())
}

/// Git does not list such a registration, and its `HEAD` can have commits.
#[tokio::test]
async fn project_removal_refuses_a_registration_without_a_gitdir() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    git(&wt.path, &["checkout", "-q", "--detach"])?;
    git(&wt.path, &["commit", "-q", "--allow-empty", "-m", "mine"])?;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    std::fs::rename(&wt.path, wt.path.with_extension("offline"))?;
    env.kernel.worktrees.remove(wt.id, false).await?;
    std::fs::remove_file(admin.join("gitdir"))?;
    let refused = env.kernel.projects.remove(project.id).await.unwrap_err();
    assert!(refused.message.contains("readable gitdir"), "{refused:?}");
    Ok(())
}

#[tokio::test]
async fn periodic_fetch_picks_up_new_upstream_commits() -> TestResult {
    let env = Env::with_config(DaemonConfig {
        fetch_interval: Duration::from_millis(300),
        ..DaemonConfig::default()
    })
    .await?;
    let src = env.source("repo", 1)?;
    let project = env.add_project(&src).await?;
    std::fs::write(src.join("new.txt"), "n")?;
    git(&src, &["add", "new.txt"])?;
    git(&src, &["commit", "-q", "-m", "new"])?;
    let head = git(&src, &["rev-parse", "HEAD"])?;
    eventually("mirror fetched", || async {
        git(
            &project.mirror_path,
            &["rev-parse", "refs/remotes/origin/main"],
        )
        .is_ok_and(|h| h == head)
    })
    .await
}

// ---- worktrees --------------------------------------------------------------

#[tokio::test]
async fn creation_attribution_is_recorded_once_and_survives_reuse_and_restart() -> TestResult {
    struct Case {
        slug: &'static str,
        identity: Option<(ClientKind, &'static str, &'static str)>,
        via: CreatedVia,
        client: Option<&'static str>,
    }

    let cases = [
        Case {
            slug: "origin-gui",
            identity: Some((ClientKind::Gui, "fleet-gui", "1.2.3")),
            via: CreatedVia::Gui,
            client: Some("fleet-gui 1.2.3"),
        },
        Case {
            slug: "origin-cli",
            identity: Some((ClientKind::Cli, "fleet", "2.3.4")),
            via: CreatedVia::Cli,
            client: Some("fleet 2.3.4"),
        },
        Case {
            slug: "origin-mcp-stdio",
            identity: Some((ClientKind::McpStdio, "fleet-mcp", "3.4.5")),
            via: CreatedVia::Mcp,
            client: Some("fleet-mcp 3.4.5"),
        },
        Case {
            slug: "origin-mcp-http",
            identity: Some((ClientKind::McpHttp, "fleet-mcp-http", "4.5.6")),
            via: CreatedVia::Mcp,
            client: Some("fleet-mcp-http 4.5.6"),
        },
        Case {
            slug: "origin-other",
            identity: Some((ClientKind::Other, "custom-client", "5.6.7")),
            via: CreatedVia::Daemon,
            client: Some("custom-client 5.6.7"),
        },
        // A client calling itself "internal" is still a client: only the
        // daemon's own requests are internal.
        Case {
            slug: "origin-named-internal",
            identity: Some((ClientKind::Gui, "internal", "6.7.8")),
            via: CreatedVia::Gui,
            client: Some("internal 6.7.8"),
        },
        Case {
            slug: "origin-internal",
            identity: None,
            via: CreatedVia::Daemon,
            client: None,
        },
    ];

    let env = Env::new().await?;
    let source = env.source("repo", 2)?;
    let project = env.add_project(&source).await?;
    let mut sub = env.subscribe()?;
    let mut expected_rows = Vec::<Worktree>::with_capacity(cases.len() + 1);

    for case in cases {
        let mut ctx = match case.identity {
            Some((kind, name, version)) => client_ctx(kind, name, version),
            None => RequestCtx::internal(),
        };
        ctx.meta.idempotency_key = Some(format!("creation:{}", case.slug).into());
        let expected = WorktreeCreation {
            via: case.via,
            kind: CreationKind::Create,
            client: case.client.map(Into::into),
            session: None,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        };
        let slug = Slug::parse(case.slug).ok_or("invalid test slug")?;
        let entry = env
            .kernel
            .worktrees
            .create(&ctx, project.id, Some(slug.clone()), None, None)
            .await?;

        let creating = expect(
            &mut sub,
            "Creating attribution",
            |event| matches!(event, EventBody::WorktreeUpserted(w) if w.id == entry.worktree.id),
        )
        .await?;
        let EventBody::WorktreeUpserted(creating) = &*creating else {
            unreachable!()
        };
        assert!(matches!(creating.state, WorktreeState::Creating { .. }));
        assert_eq!(
            creating.created_by.as_ref(),
            Some(&expected),
            "{}",
            case.slug
        );

        let ready = expect(
            &mut sub,
            "Ready attribution",
            |event| matches!(event, EventBody::WorktreeUpserted(w) if w.id == entry.worktree.id),
        )
        .await?;
        let EventBody::WorktreeUpserted(ready) = &*ready else {
            unreachable!()
        };
        assert_eq!(ready.state, WorktreeState::Ready);
        assert_eq!(ready.created_by.as_ref(), Some(&expected), "{}", case.slug);
        assert_eq!(ready, &entry.worktree, "event and response disagree");

        let id = entry.worktree.id;
        let persisted = env
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await?
            .ok_or("created worktree missing from persistent store")?;
        assert_eq!(persisted, *ready, "{}", case.slug);
        expected_rows.push(entry.worktree.clone());

        // A retry carrying a different client's identity still reuses the
        // original row and its first-write attribution.
        let mut retry_ctx = client_ctx(ClientKind::Cli, "retry-client", "9.8.7");
        retry_ctx.meta.idempotency_key = ctx.meta.idempotency_key.clone();
        let retry = env
            .kernel
            .worktrees
            .create(&retry_ctx, project.id, Some(slug), None, None)
            .await?;
        assert_eq!(retry.worktree.id, entry.worktree.id);
        assert_eq!(retry.worktree.created_by.as_ref(), Some(&expected));
    }

    // A real attached checkout represented by a legacy row has no attribution.
    let legacy = env
        .kernel
        .worktrees
        .attach(&RequestCtx::internal(), project.id, source.clone(), None)
        .await?
        .worktree;
    let legacy = Worktree {
        created_by: None,
        ..legacy
    };
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertWorktree(legacy.clone()))
        .await?;
    expected_rows.push(legacy.clone());

    let (kernel, _paths, _tmp) = restart(env).await?;
    for expected in &expected_rows {
        let got = kernel.worktrees.get(expected.id).await?;
        assert_eq!(&got, expected, "reopened {}", expected.slug);
    }
    let listed = kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    for expected in &expected_rows {
        let listed = listed
            .items
            .iter()
            .find(|item| item.worktree.id == expected.id)
            .ok_or("worktree missing from reopened list")?;
        assert_eq!(&listed.worktree, expected, "listed {}", expected.slug);
    }

    let legacy_reuse_ctx = client_ctx(ClientKind::Gui, "fleet-gui", "9.8.7");
    let reused = kernel
        .worktrees
        .attach(&legacy_reuse_ctx, project.id, source, None)
        .await?;
    assert_eq!(reused.worktree.id, legacy.id);
    assert_eq!(reused.worktree.created_by, None);
    let legacy_id = legacy.id;
    let persisted_legacy = kernel
        .deps
        .store
        .read(move |conn| fleet_store::worktrees::get(conn, legacy_id))
        .await?
        .ok_or("legacy worktree missing from persistent store")?;
    assert_eq!(persisted_legacy, legacy);
    kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn creation_attribution_uses_daemon_verified_session_caller() -> TestResult {
    let env = Env::with_fake_driver().await?;
    let source = env.source("caller-attribution", 1)?;
    let project = env.add_project(&source).await?;
    let worktree = env.create_wt(project.id).await?.worktree;
    let session = env
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                mcp_servers: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: Some(worktree.id),
                cwd: None,
                model: None,
                reasoning_effort: None,
                speed: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                initial_prompt: None,
                no_endpoint: false,
                plugins: None,
                disabled_skills: Vec::new(),
            },
        )
        .await?;

    let mut session_ctx = client_ctx(ClientKind::Cli, "fleet", "1.0.0");
    session_ctx.caller = Caller::Session(SessionCaller {
        session: Some(session.id),
        harness: None,
        evidence: Evidence::Credential,
    });
    let attributed = env
        .kernel
        .worktrees
        .create(
            &session_ctx,
            project.id,
            Slug::parse("session-attributed"),
            None,
            None,
        )
        .await?;
    let created_by = attributed
        .worktree
        .created_by
        .as_ref()
        .ok_or("missing attribution")?;
    assert_eq!(created_by.via, CreatedVia::Cli);
    assert!(!created_by.agent);
    assert_eq!(created_by.session, Some(session.id));
    assert_eq!(created_by.worktree, Some(worktree.id));

    let mut pooled_ctx = client_ctx(ClientKind::Cli, "fleet", "1.0.0");
    pooled_ctx.caller = Caller::Session(SessionCaller {
        session: None,
        harness: Some(fleet_daemon::ctx::ProcessIdentity {
            pid: 42,
            start_time: 0,
        }),
        evidence: Evidence::Tree,
    });
    let pooled = env
        .kernel
        .worktrees
        .create(
            &pooled_ctx,
            project.id,
            Slug::parse("pooled-agent"),
            None,
            None,
        )
        .await?;
    let pooled_origin = pooled
        .worktree
        .created_by
        .as_ref()
        .ok_or("missing pooled-agent attribution")?;
    assert!(pooled_origin.agent);
    assert_eq!(pooled_origin.session, None);
    assert_eq!(pooled_origin.worktree, None);

    let person = env
        .kernel
        .worktrees
        .create(
            &client_ctx(ClientKind::Cli, "fleet", "1.0.0"),
            project.id,
            Slug::parse("person-created"),
            None,
            None,
        )
        .await?;
    let person_origin = person
        .worktree
        .created_by
        .as_ref()
        .ok_or("missing person attribution")?;
    assert!(!person_origin.agent);
    assert_eq!(person_origin.session, None);
    assert_eq!(person_origin.worktree, None);

    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn create_worktree_lifecycle_events_and_checkout() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 3)?).await?;
    let mut sub = env.subscribe()?;

    let entry = env.create_wt(project.id).await?;
    let wt = entry.worktree;
    assert_eq!(wt.state, WorktreeState::Ready);
    assert_eq!(wt.project_id, project.id);
    assert_eq!(wt.branch, format!("fleet/{}", wt.slug));
    assert_eq!(wt.base_ref, "refs/remotes/origin/main");
    assert_eq!(
        wt.path,
        env.paths
            .worktrees
            .canonicalize()?
            .join(project.slug.as_str())
            .join(wt.slug.as_str())
    );
    assert!(wt.path.join("README").exists(), "checkout materialized");
    assert_eq!(
        git(&wt.path, &["rev-parse", "--abbrev-ref", "HEAD"])?,
        wt.branch.as_str()
    );

    let first = expect(
        &mut sub,
        "Creating",
        |e| matches!(e, EventBody::WorktreeUpserted(w) if w.id == wt.id),
    )
    .await?;
    assert!(
        matches!(&*first, EventBody::WorktreeUpserted(w) if matches!(w.state, WorktreeState::Creating { .. }))
    );
    let second = expect(
        &mut sub,
        "Ready",
        |e| matches!(e, EventBody::WorktreeUpserted(w) if w.id == wt.id),
    )
    .await?;
    assert!(matches!(&*second, EventBody::WorktreeUpserted(w) if w.state == WorktreeState::Ready));

    // The create kicks a status refresh.
    expect(
        &mut sub,
        "initial status",
        is_status_for(wt.id, |s| {
            s.branch.as_deref() == Some(wt.branch.as_str()) && !s.is_dirty()
        }),
    )
    .await?;
    let status = env.kernel.worktrees.status(wt.id).expect("cached status");
    assert_eq!(status.upstream.as_deref(), Some("origin/main"));

    assert_eq!(env.kernel.worktrees.get(wt.id).await?, wt);
    assert_eq!(env.kernel.worktrees.count(), 1);
    let page = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].worktree, wt);
    assert!(page.items[0].status.is_some(), "list joins cached status");

    // Explicit slug / branch / base.
    git(&env.root.join("src/repo"), &["tag", "v1"])?;
    let custom = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("feat-1"),
            Some("main".into()),
            Some("topic/x".into()),
        )
        .await?
        .worktree;
    assert_eq!(custom.slug.as_str(), "feat-1");
    assert_eq!(custom.branch, "topic/x");
    assert_eq!(custom.base_ref, "refs/remotes/origin/main");
    assert_eq!(
        git(&custom.path, &["rev-parse", "--abbrev-ref", "HEAD"])?,
        "topic/x"
    );

    // Request errors fail cleanly and leave no row or directory behind.
    let dup_slug = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("feat-1"),
            None,
            None,
        )
        .await;
    assert_eq!(code(dup_slug), ErrorCode::Conflict);
    let dup_branch = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("other"),
            None,
            Some("topic/x".into()),
        )
        .await;
    assert_eq!(code(dup_branch), ErrorCode::Conflict);
    let bad_base = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("other"),
            Some("nope".into()),
            None,
        )
        .await;
    assert_eq!(code(bad_base), ErrorCode::InvalidRequest);
    let bad_branch = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("other"),
            None,
            Some("a..b".into()),
        )
        .await;
    assert_eq!(code(bad_branch), ErrorCode::InvalidRequest);
    let no_project = env.create_wt(ProjectId::new()).await;
    assert_eq!(code(no_project), ErrorCode::NotFound);
    assert!(!wt.path.parent().expect("parent").join("other").exists());
    assert_eq!(env.kernel.worktrees.count(), 2);
    let all = env
        .kernel
        .worktrees
        .list(None, PageRequest::default())
        .await?;
    assert_eq!(all.items.len(), 2, "failed requests leave no rows");

    // Idempotent create.
    let ctx = Env::ctx(Some("w1"));
    let (a, b) = tokio::join!(
        env.kernel
            .worktrees
            .create(&ctx, project.id, None, None, None),
        env.kernel
            .worktrees
            .create(&ctx, project.id, None, None, None),
    );
    let (a, b) = (a?, b?);
    assert_eq!(a.worktree.id, b.worktree.id);
    assert_eq!(env.kernel.worktrees.count(), 3);
    Ok(())
}

#[tokio::test]
async fn status_events_follow_changes_and_only_when_changed() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let mut sub = env.subscribe()?;
    // Settle: wait for the first (clean) status before changing anything.
    eventually("initial status", || async {
        env.kernel.worktrees.status(wt.id).is_some()
    })
    .await?;

    // Explicit refresh finds an untracked file.
    std::fs::write(wt.path.join("new.txt"), "x")?;
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    expect(
        &mut sub,
        "untracked=1",
        is_status_for(wt.id, |s| s.untracked == 1),
    )
    .await?;
    assert_eq!(
        env.kernel.worktrees.status(wt.id).map(|s| s.untracked),
        Some(1)
    );

    // Nothing changed: a refresh must not publish again.
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    env.kernel.worktrees.touched(wt.id);
    let quiet = tokio::time::timeout(
        Duration::from_millis(800),
        expect(&mut sub, "spurious status", is_status_for(wt.id, |_| true)),
    )
    .await;
    assert!(quiet.is_err(), "unchanged status must not be republished");

    // `git add` touches the index: the mirror watcher notices without a refresh.
    git(&wt.path, &["add", "new.txt"])?;
    report(&env.paths, &wt.path).await?;
    expect(
        &mut sub,
        "staged via watcher",
        is_status_for(wt.id, |s| s.staged == 1 && s.untracked == 0),
    )
    .await?;

    // A commit moves ahead/behind.
    git(&wt.path, &["commit", "-q", "-m", "c"])?;
    report(&env.paths, &wt.path).await?;
    expect(
        &mut sub,
        "ahead=1 via watcher",
        is_status_for(wt.id, |s| s.ahead == 1 && s.staged == 0),
    )
    .await?;

    // Unknown ids are ignored.
    env.kernel
        .worktrees
        .refresh(vec![WorktreeId::new()])
        .await?;
    env.kernel.worktrees.touched(WorktreeId::new());
    Ok(())
}

#[tokio::test]
async fn fetch_updates_behind_for_all_worktrees_via_tracking() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let project = env.add_project(&src).await?;
    let a = env.create_wt(project.id).await?.worktree;
    let b = env.create_wt(project.id).await?.worktree;
    let mut sub = env.subscribe()?;
    eventually("initial statuses", || async {
        env.kernel.worktrees.status(a.id).is_some() && env.kernel.worktrees.status(b.id).is_some()
    })
    .await?;
    // Upstream moves and the mirror fetches; the mirror watcher reports the
    // ref change, and one tracking refresh covers both worktrees.
    std::fs::write(src.join("up.txt"), "u")?;
    git(&src, &["add", "up.txt"])?;
    git(&src, &["commit", "-q", "-m", "up"])?;
    fleet_git::mirror::fetch(
        &env.kernel.deps.git,
        &project.mirror_path,
        fleet_git::Priority::Interactive,
    )
    .await?;
    fake(&env.paths).refs_changed(&project.mirror_path).await;
    // Their events may arrive in any order.
    let mut waiting = vec![a.id, b.id];
    while !waiting.is_empty() {
        let ev = expect(
            &mut sub,
            "behind=1",
            |e| matches!(e, EventBody::WorktreeStatus { status, .. } if status.behind == 1),
        )
        .await?;
        if let EventBody::WorktreeStatus { id, .. } = &*ev {
            waiting.retain(|w| w != id);
        }
    }
    Ok(())
}

#[tokio::test]
async fn removed_trash_root_keeps_the_worktree_tracked() -> TestResult {
    tokio::time::timeout(WAIT, async {
        let env = Env::new().await?;
        let project = env.add_project(&env.source("repo", 2)?).await?;
        let wt = env.create_wt(project.id).await?.worktree;
        let trash = &env.paths.trash;
        std::fs::create_dir_all(trash)?;
        let shared = fleet_git::Reaper::shared(trash, 2);
        shared.sweep_existing().await?;
        std::fs::remove_dir(trash)?;
        std::fs::create_dir(trash)?;
        assert!(env.kernel.worktrees.remove(wt.id, true).await.is_err());
        assert!(wt.path.is_dir());
        assert_eq!(env.kernel.worktrees.get(wt.id).await?.path, wt.path);
        Ok(())
    })
    .await?
}

/// The rows of archived worktrees go with their project, but not while anything
/// is left at the path of one, even a link that leads nowhere.
#[tokio::test]
async fn project_removal_needs_empty_archived_paths() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let mut wt = env.create_wt(project.id).await?.worktree;
    wt.state = WorktreeState::Archived;
    let row = fleet_store::WriteCmd::UpsertWorktree(wt.clone());
    env.kernel.deps.store.write(row).await?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    let refused = || async {
        let err = kernel.projects.remove(project.id).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(err.message.contains(wt.slug.as_str()) && err.message.contains("fleet wt rm"));
    };
    refused().await;
    crate::remove_dir_all_retry(&wt.path).await?;
    crate::dangling_dir_link(&wt.path)?;
    refused().await;
    crate::unlink_dir(&wt.path)?;
    kernel.projects.remove(project.id).await?;
    Ok(())
}

/// Without force, a removal needs the clean checkout of this worktree, in
/// every state of the row, and also when a restart finishes the removal.
#[tokio::test]
async fn removal_without_force_checks_the_checkout_in_every_state() -> TestResult {
    const DIRTY: &str = "has uncommitted changes";
    const UNREADABLE: &str = "could not read git status";
    const REPLACED: &str = "not the checkout that fleet made";
    const UNNAMED: &str = "commits on no branch";
    let failed = || WorktreeState::Failed { reason: "x".into() };
    let removing = || WorktreeState::Removing {
        op: fleet_core::OperationId::new(),
    };
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let mut rows = Vec::new();
    for (state, problem) in [
        (WorktreeState::Ready, REPLACED),
        (WorktreeState::Archived, DIRTY),
        (failed(), DIRTY),
        (failed(), UNREADABLE),
        (failed(), ""),
        (removing(), DIRTY),
        (removing(), UNREADABLE),
        (removing(), REPLACED),
        (WorktreeState::Archived, UNNAMED),
        (removing(), UNNAMED),
    ] {
        let mut wt = env.create_wt(project.id).await?.worktree;
        let keep = wt.path.join("keep.txt");
        match problem {
            DIRTY => std::fs::write(keep, "work in progress")?,
            UNREADABLE => {
                let index = git(&wt.path, &["rev-parse", "--git-path", "index"])?;
                std::fs::write(wt.path.join(index), "corrupt index")?;
                std::fs::write(keep, "work in progress")?;
            }
            REPLACED => {
                std::fs::remove_dir_all(&wt.path)?;
                std::fs::create_dir(&wt.path)?;
                std::fs::write(keep, "other history")?;
                git(&wt.path, &["init", "-q"])?;
                git(&wt.path, &["add", "."])?;
                git(&wt.path, &["commit", "-q", "-m", "other"])?;
            }
            UNNAMED => {
                std::fs::write(keep, "mine")?;
                git(&wt.path, &["checkout", "-q", "--detach"])?;
                git(&wt.path, &["add", "."])?;
                git(&wt.path, &["commit", "-q", "-m", "mine"])?;
            }
            _ => {}
        }
        wt.state = state;
        let row = fleet_store::WriteCmd::UpsertWorktree(wt.clone());
        env.kernel.deps.store.write(row).await?;
        rows.push((wt, problem));
    }
    let (kernel, _paths, _tmp) = restart(env).await?;
    for (wt, problem) in rows {
        if matches!(wt.state, WorktreeState::Removing { .. }) {
            eventually("removal recovery settled", || async {
                matches!(
                    kernel.worktrees.get(wt.id).await.map(|w| w.state),
                    Ok(WorktreeState::Failed { reason }) if reason.contains(problem)
                )
            })
            .await?;
        } else if !problem.is_empty() {
            let refused = kernel.worktrees.remove(wt.id, false).await;
            let err = refused.expect_err("the checkout must survive");
            assert_eq!(err.code, ErrorCode::Conflict);
            assert!(err.message.contains(problem), "{}", err.message);
        }
        assert_eq!(wt.path.join("keep.txt").exists(), !problem.is_empty());
        let force = !problem.is_empty();
        kernel.worktrees.remove(wt.id, force).await?;
        assert!(!wt.path.exists());
    }
    Ok(())
}

/// Commits that only a detached `HEAD` has need a ref, or force.
#[tokio::test]
async fn removal_without_force_needs_a_ref_for_detached_commits() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let (svc, mirror) = (&env.kernel.worktrees, &project.mirror_path);
    // Only the remote branch has this commit.
    let pushed = env.create_wt(project.id).await?.worktree;
    git(&pushed.path, &["checkout", "-q", "--detach"])?;
    git(mirror, &["branch", "-D", &pushed.branch])?;
    svc.remove(pushed.id, false).await?;
    assert!(!pushed.path.exists());

    let wt = env.create_wt(project.id).await?.worktree;
    git(&wt.path, &["checkout", "-q", "--detach"])?;
    std::fs::write(wt.path.join("README"), "mine")?;
    git(&wt.path, &["commit", "-qam", "mine"])?;
    let head = git(&wt.path, &["rev-parse", "--short", "HEAD"])?;
    // The `HEAD` of another worktree does not keep it.
    let other = env.create_wt(project.id).await?.worktree;
    git(&other.path, &["checkout", "-q", "--detach", &head])?;
    let keep = format!("number: 1, newest: {head}). To keep them, run `git branch <name> {head}`");
    let broken = mirror.join("refs/heads/broken");
    for problem in [keep.as_str(), "could not check for commits"] {
        if problem != keep {
            std::fs::write(&broken, "not a commit\n")?;
        }
        let refused = svc.remove(wt.id, false).await.unwrap_err();
        assert_eq!(refused.code, ErrorCode::Conflict);
        assert!(refused.message.contains(problem), "{refused:?}");
        assert_eq!(svc.get(wt.id).await?.state, WorktreeState::Ready);
        assert_eq!(git(&wt.path, &["rev-parse", "--short", "HEAD"])?, head);
    }
    std::fs::remove_file(broken)?;
    git(mirror, &["branch", "keep", &head])?;
    svc.remove(wt.id, false).await?;
    assert!(!wt.path.exists());
    assert_eq!(git(mirror, &["show", "keep:README"])?, "mine");
    Ok(())
}

/// A checkout whose directory cannot be checked needs force, and teardown
/// never does more than the check decided.
#[tokio::test]
async fn removal_that_skipped_the_status_check_keeps_the_checkout() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let root = &env.paths.worktrees;
    let moved = root.with_extension("moved");
    std::fs::rename(root, &moved)?;
    crate::link_dir(&moved, root)?;
    let wt = env.create_wt(project.id).await?.worktree;
    let precious = wt.path.join("precious.txt");
    std::fs::write(&precious, "work in progress")?;

    crate::unlink_dir(root)?;
    let refused = env.kernel.worktrees.remove(wt.id, false).await;
    let err = refused.expect_err("the worktrees directory cannot be resolved");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("could not check its directory"));

    // The check finds another directory's row; teardown would find its own.
    let elsewhere = root.with_extension("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    crate::link_dir(&elsewhere, root)?;
    let (order, waits) = env.kernel.worktrees.hold_order(project.id).await;
    let kernel = Arc::clone(&env.kernel);
    let removal = tokio::spawn(async move { kernel.worktrees.remove(wt.id, false).await });
    eventually("the removal is checked", || async { waits() }).await?;
    crate::unlink_dir(root)?;
    crate::link_dir(&moved, root)?;
    drop(order);
    removal.await??;
    assert_eq!(std::fs::read_to_string(precious)?, "work in progress");
    Ok(())
}

#[tokio::test]
async fn unresolved_worktrees_root_keeps_allocated_checkouts() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let svc = &env.kernel.worktrees;
    let wt = env.create_wt(project.id).await?.worktree;
    svc.set_unresolved_worktrees_root(true);
    let err = svc
        .remove(wt.id, false)
        .await
        .expect_err("cannot resolve root");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("could not check its directory"));
    assert!(err.message.contains("or let the person decide"));
    assert!(wt.path.join("README").is_file());
    svc.remove(wt.id, true).await?;
    assert_eq!(code(svc.get(wt.id).await), ErrorCode::NotFound);
    assert!(wt.path.join("README").is_file());

    svc.set_unresolved_worktrees_root(false);
    let wt = env.create_wt(project.id).await?.worktree;
    let (order, waits) = svc.hold_order(project.id).await;
    let kernel = Arc::clone(&env.kernel);
    let id = wt.id;
    let removal = tokio::spawn(async move { kernel.worktrees.remove(id, false).await });
    eventually("the clean checkout is checked", || async { waits() }).await?;
    svc.set_unresolved_worktrees_root(true);
    drop(order);
    assert!(removal.await?.is_err());
    let state = svc.get(id).await?.state;
    assert!(matches!(state, WorktreeState::Failed { .. }));
    assert!(wt.path.join("README").is_file());
    Ok(())
}

#[tokio::test]
async fn removal_rechecks_status_before_moving_the_checkout() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    for expected in ["late.txt", "status", "submodule data", "on no branch"] {
        let wt = env.create_wt(project.id).await?.worktree;
        let index = git(&wt.path, &["rev-parse", "--git-path", "index"])?;
        let admin = git(&wt.path, &["rev-parse", "--absolute-git-dir"])?;
        let (order, waits) = env.kernel.worktrees.hold_order(project.id).await;
        let kernel = Arc::clone(&env.kernel);
        let removal = tokio::spawn(async move { kernel.worktrees.remove(wt.id, false).await });
        eventually("checkout checked", || async { waits() }).await?;
        let mut saved = wt.path.join("late.txt");
        if expected == "submodule data" {
            saved = Path::new(&admin).join("modules");
        }
        std::fs::write(&saved, "keep")?;
        if expected == "status" {
            std::fs::write(wt.path.join(index), "bad index")?;
        }
        if expected == "on no branch" {
            git(&wt.path, &["checkout", "-q", "--detach"])?;
            git(&wt.path, &["add", "."])?;
            git(&wt.path, &["commit", "-q", "-m", "late"])?;
        }
        drop(order);
        let err = removal.await?.expect_err("checkout must stay in place");
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(err.message.contains(expected), "{err:?}");
        assert_eq!(std::fs::read_to_string(saved)?, "keep");
        assert_eq!(env.kernel.worktrees.get(wt.id).await?.state, wt.state);
    }
    Ok(())
}

#[tokio::test]
async fn removal_respects_a_lock_created_after_proof() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let svc = &env.kernel.worktrees;
    let (order, waits) = svc.hold_order(project.id).await;
    let kernel = Arc::clone(&env.kernel);
    let id = wt.id;
    let removal = tokio::spawn(async move { kernel.worktrees.remove(id, false).await });
    eventually("checkout checked", || async { waits() }).await?;
    std::fs::write(admin.join("locked"), "portable disk")?;
    drop(order);
    let error = removal.await?.expect_err("locked checkout");
    assert!(error.message.contains("locked"), "{error:?}");
    assert!(wt.path.join("README").is_file());
    assert_eq!(
        std::fs::read_to_string(admin.join("locked"))?,
        "portable disk"
    );
    assert!(matches!(
        svc.get(id).await?.state,
        WorktreeState::Failed { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn removal_keeps_a_replacement_after_proof() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let other = env.create_wt(project.id).await?.worktree;
    let svc = &env.kernel.worktrees;
    let (order, waits) = svc.hold_order(project.id).await;
    let kernel = Arc::clone(&env.kernel);
    let id = wt.id;
    let removal = tokio::spawn(async move { kernel.worktrees.remove(id, false).await });
    eventually("checkout checked", || async { waits() }).await?;
    std::fs::rename(&wt.path, wt.path.with_extension("held"))?;
    std::fs::rename(other.path, &wt.path)?;
    let marker = wt.path.join("marker");
    std::fs::write(&marker, "keep")?;
    drop(order);
    assert!(removal.await?.is_err());
    assert_eq!(std::fs::read_to_string(marker)?, "keep");
    let state = svc.get(id).await?.state;
    assert!(matches!(state, WorktreeState::Failed { .. }));
    Ok(())
}

#[tokio::test]
async fn removal_retry_only_deletes_the_row_when_the_checkout_returns() -> TestResult {
    let env = Env::new().await?;
    let source = env.source("repo", 2)?;
    std::fs::write(source.join(".gitignore"), "marker\n")?;
    git(&source, &["add", ".gitignore"])?;
    git(&source, &["commit", "-qm", "ignore marker"])?;
    let project = env.add_project(&source).await?;
    let svc = &env.kernel.worktrees;
    let ctx = Env::ctx(Some("retry-row-delete"));
    let wt = svc
        .create(&ctx, project.id, None, None, None)
        .await?
        .worktree;
    let held = wt.path.with_extension("held");
    std::fs::rename(&wt.path, &held)?;
    let db = rusqlite::Connection::open(&env.paths.db)?;
    db.execute_batch(
        "CREATE TRIGGER refuse_delete BEFORE DELETE ON worktrees
         BEGIN SELECT RAISE(ABORT, 'test refused delete'); END;",
    )?;
    let error = svc
        .remove(wt.id, false)
        .await
        .expect_err("DELETE must fail");
    assert!(error.message.contains("test refused delete"), "{error:?}");
    assert!(matches!(
        svc.get(wt.id).await?.state,
        WorktreeState::Removing { .. }
    ));
    db.execute_batch("DROP TRIGGER refuse_delete")?;
    std::fs::rename(held, &wt.path)?;
    let marker = wt.path.join("marker");
    std::fs::write(&marker, "keep")?;
    assert_eq!(git(&wt.path, &["status", "--porcelain"])?, "");

    svc.create(&ctx, project.id, None, None, None).await?;
    assert_eq!(
        std::fs::read_to_string(marker).as_deref().ok(),
        Some("keep")
    );
    assert_eq!(code(svc.get(wt.id).await), ErrorCode::NotFound);
    Ok(())
}

/// A removal whose row could not be deleted, and whose checkout then came
/// back with an ignored file in it. Returns the row and that file.
async fn returned_after_removal(env: &Env) -> TestResult<(Worktree, PathBuf)> {
    let source = env.source("repo", 2)?;
    std::fs::write(source.join(".gitignore"), ".env\n")?;
    git(&source, &["add", ".gitignore"])?;
    git(&source, &["commit", "-qm", "ignore .env"])?;
    let project = env.add_project(&source).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let held = wt.path.with_extension("held");
    std::fs::rename(&wt.path, &held)?;
    let db = rusqlite::Connection::open(&env.paths.db)?;
    db.execute_batch(
        "CREATE TRIGGER refuse_delete BEFORE DELETE ON worktrees
         BEGIN SELECT RAISE(ABORT, 'test refused delete'); END;",
    )?;
    let refused = env.kernel.worktrees.remove(wt.id, false).await;
    let error = refused.err().ok_or("DELETE must fail")?;
    assert!(error.message.contains("test refused delete"), "{error:?}");
    db.execute_batch("DROP TRIGGER refuse_delete")?;
    std::fs::rename(held, &wt.path)?;
    let secret = wt.path.join(".env");
    std::fs::write(&secret, "mine")?;
    assert_eq!(git(&wt.path, &["status", "--porcelain"])?, "");
    Ok((wt, secret))
}

/// Waits until recovery has settled a row that was left in flight.
async fn settled(kernel: &Kernel, id: WorktreeId) -> TestResult {
    eventually("the row is settled", || async {
        !matches!(
            kernel.worktrees.get(id).await.map(|row| row.state),
            Ok(WorktreeState::Creating { .. } | WorktreeState::Removing { .. })
        )
    })
    .await
}

#[tokio::test]
async fn restart_keeps_a_checkout_that_returned_after_its_removal() -> TestResult {
    let env = Env::new().await?;
    let (wt, secret) = returned_after_removal(&env).await?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, wt.id).await?;
    assert_eq!(
        std::fs::read_to_string(&secret).ok().as_deref(),
        Some("mine"),
        "the returned checkout must stay after a restart"
    );
    let state = kernel.worktrees.get(wt.id).await?.state;
    let kept = format!("checkout kept at {}", wt.path.display());
    assert!(matches!(state, WorktreeState::Failed { reason } if reason.contains(&kept)));
    Ok(())
}

#[tokio::test]
async fn restart_keeps_a_removing_checkout_beside_an_unreadable_registration() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let mut wt = env.create_wt(project.id).await?.worktree;
    wt.state = WorktreeState::Removing {
        op: fleet_core::OperationId::new(),
    };
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertWorktree(wt.clone()))
        .await?;
    std::fs::create_dir_all(project.mirror_path.join("worktrees/other/gitdir"))?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, wt.id).await?;
    let state = kernel.worktrees.get(wt.id).await?.state;
    assert!(
        matches!(state, WorktreeState::Failed { reason } if reason.contains("removal interrupted"))
    );
    assert_eq!(std::fs::read_to_string(wt.path.join("README"))?, "hello\n");
    Ok(())
}

#[tokio::test]
async fn second_removal_finishes_the_row_cleanup() -> TestResult {
    for force in [false, true] {
        let env = Env::new().await?;
        let (wt, secret) = returned_after_removal(&env).await?;
        let svc = &env.kernel.worktrees;
        let second = svc.remove(wt.id, force).await;
        assert!(second.is_ok(), "the second removal is stuck: {second:?}");
        assert_eq!(code(svc.get(wt.id).await), ErrorCode::NotFound);
        assert_eq!(std::fs::read_to_string(secret)?, "mine");
    }
    Ok(())
}

#[tokio::test]
async fn removal_of_missing_checkout_stays_row_only() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    for unresolved in [false, true] {
        let wt = env.create_wt(project.id).await?.worktree;
        eventually("initial status", || async {
            env.kernel.worktrees.status(wt.id).is_some()
        })
        .await?;
        let held = wt.path.with_extension("held");
        std::fs::rename(&wt.path, &held)?;
        env.kernel
            .worktrees
            .set_unresolved_worktrees_root(unresolved);
        let (order, waits) = env.kernel.worktrees.hold_order(project.id).await;
        let failures = env.kernel.deps.git.stats().failed_total;
        let kernel = Arc::clone(&env.kernel);
        let id = wt.id;
        let removal = tokio::spawn(async move { kernel.worktrees.remove(id, false).await });
        eventually("the removal is checked", || async { waits() }).await?;
        let checked_failures = env.kernel.deps.git.stats().failed_total;
        std::fs::rename(held, &wt.path)?;
        drop(order);
        removal.await??;
        assert!(wt.path.join("README").is_file());
        assert_eq!(
            code(env.kernel.worktrees.get(id).await),
            ErrorCode::NotFound
        );
        // A Git status in a missing directory counts as a failed call.
        if unresolved {
            assert_eq!(checked_failures, failures);
        }
    }
    Ok(())
}

// Rewrites the Unix /bin/sh GitLog wrapper to inject removal races.
#[cfg(unix)]
#[tokio::test]
async fn clean_status_requires_proof_even_if_the_checkout_disappears() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let mut wt = env.create_wt(project.id).await?.worktree;
    wt.state = WorktreeState::Archived;
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertWorktree(wt.clone()))
        .await?;
    let (kernel, _paths, _tmp, log) = restart_logged(env).await?;
    let script = std::fs::read_to_string(&log.wrapper)?;
    let (setup, command) = script.split_once("exec ").expect("git wrapper");
    let held = wt.path.with_extension("held");
    let last = log.wrapper.with_extension("last");
    std::fs::write(
        &log.wrapper,
        format!(
            "{setup}if [ \"$PWD\" = '{path}' ]; then case \"$(cat '{last}') $*\" in\n  look*' -s -v '*) exit 1;;\n  fill*'=none'*) [ ! -e '{last}.2' ] || echo mine > child/note; : > '{last}.2';;\n  save*' -s -v '*) [ ! -e '{last}.1' ] || echo mine > late; : > '{last}.1';;\n  [lg]*'=none'*) {command} || exit $?; mv '{path}' '{held}'; exit $?;;\nesac; fi\nexec {command}\n",
            path = wt.path.display(),
            last = last.display(),
            held = held.display(),
            command = command.trim_end(),
        ),
    )?;
    // The last check looks, and a program saves a file.
    std::fs::write(&last, "save")?;
    let late = kernel.worktrees.remove(wt.id, false).await;
    let late = late.expect_err("a new file").message;
    assert!(late.contains("uncommitted changes"), "{late}");
    assert_eq!(std::fs::read(wt.path.join("late"))?, b"mine\n");
    std::fs::remove_file(wt.path.join("late"))?;
    // The same during the last status, which does not see it in a submodule folder.
    let link = format!("160000,{},child", git(&wt.path, &["rev-parse", "HEAD"])?);
    git(&wt.path, &["update-index", "--add", "--cacheinfo", &link])?;
    git(&wt.path, &["commit", "-qm", "add child"])?;
    std::fs::create_dir(wt.path.join("child"))?;
    std::fs::write(&last, "fill")?;
    let filled = kernel.worktrees.remove(wt.id, false).await;
    let filled = filled.expect_err("a file in a submodule folder").message;
    assert!(filled.contains("/child. Move its files out"), "{filled}");
    assert_eq!(std::fs::read(wt.path.join("child/note"))?, b"mine\n");
    // Gone directly after the status of the removal, not of a refresh. First, the
    // look before it also fails.
    std::fs::write(&last, "look")?;
    let early = kernel.worktrees.remove(wt.id, false).await;
    let early = early.expect_err("the check did not end");
    assert_eq!(early.code, ErrorCode::Conflict);
    assert!(early.message.contains("could not check"), "{early}");
    std::fs::rename(&held, &wt.path)?;
    std::fs::write(&last, "gone")?;
    let err = kernel
        .worktrees
        .remove(wt.id, false)
        .await
        .expect_err("ownership is unproved");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("not the checkout that fleet made"));
    assert!(err.message.contains("or let the person decide"));
    assert!(held.join("README").is_file());
    assert_eq!(
        kernel.worktrees.get(wt.id).await?.state,
        WorktreeState::Archived
    );
    Ok(())
}

#[tokio::test]
async fn removal_checks_ignored_changes_and_retained_submodule_data() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let source = env.source("child", 1)?;
    let child = wt.path.join("child");
    let svc = &env.kernel.worktrees;
    let url = source.to_str().ok_or("source path")?;
    let allow = "protocol.file.allow=always";
    git(&wt.path, &["-c", allow, "submodule", "add", url, "child"])?;
    git(&wt.path, &["commit", "-qm", "add child"])?;
    git(&wt.path, &["config", "submodule.child.ignore", "all"])?;
    std::fs::write(child.join("README"), "edit")?;
    assert_eq!(git(&wt.path, &["status", "--porcelain"])?, "");
    let dirty = svc.remove(wt.id, false).await.expect_err("ignored edit");
    assert!(dirty.message.contains("uncommitted changes"));
    assert!(dirty.message.contains("or let the person decide"));

    git(&child, &["commit", "-qam", "local"])?;
    let head = git(&child, &["rev-parse", "HEAD"])?;
    git(&wt.path, &["submodule", "deinit", "-f", "--", "child"])?;
    let modules = PathBuf::from(git(&wt.path, &["rev-parse", "--git-path", "modules"])?);
    let kept = svc.remove(wt.id, false).await.expect_err("local commit");
    assert!(kept.message.contains("submodule"));
    assert!(kept.message.contains("or let the person decide"));
    assert_eq!(git(&modules.join("child"), &["rev-parse", "HEAD"])?, head);
    std::fs::rename(modules, env.root.join("saved"))?;
    svc.remove(wt.id, false).await?;
    assert!(!wt.path.exists());
    Ok(())
}

/// Fleet fills no submodule, and no Git command names a file in its folder.
#[cfg(unix)]
#[tokio::test]
async fn removal_requires_force_for_files_in_an_unfilled_submodule() -> TestResult {
    use std::os::unix::fs::PermissionsExt as _;
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let svc = &env.kernel.worktrees;
    for case in ["empty", "missing", "file", "unreadable", "link"] {
        let wt = env.create_wt(project.id).await?.worktree;
        let child = wt.path.join("child");
        let link = format!("160000,{},child", git(&wt.path, &["rev-parse", "HEAD"])?);
        git(&wt.path, &["update-index", "--add", "--cacheinfo", &link])?;
        git(&wt.path, &["commit", "-qm", "add child"])?;
        let modules = git(&wt.path, &["rev-parse", "--git-path", "modules"])?;
        let mode = |mode| std::fs::set_permissions(&child, std::fs::Permissions::from_mode(mode));
        if case == "missing" {
            git(&wt.path, &["update-index", "--skip-worktree", "child"])?;
        } else {
            std::fs::create_dir(&child)?;
        }
        if case == "empty" {
            std::fs::create_dir(&modules)?;
        }
        if case == "link" {
            std::os::unix::fs::symlink("nowhere", &modules)?;
        }
        if case == "file" {
            // With a marked file, the look for changes in marked files goes on longer.
            git(&wt.path, &["update-index", "--assume-unchanged", "README"])?;
            std::fs::write(child.join("note"), "mine")?;
        }
        if case == "unreadable" {
            mode(0o000)?;
        }
        assert_eq!(git(&wt.path, &["status", "--porcelain", "--ignored"])?, "");
        let removal = svc.remove(wt.id, false).await;
        if case == "unreadable" {
            mode(0o755)?;
        }
        if ["file", "unreadable", "link"].contains(&case) {
            let kept = removal.expect_err(case).message;
            let folder = if case == "link" { "modules" } else { "child" };
            let text = format!("/{folder}. Move its files out");
            assert!(kept.contains(&text), "{case}: {kept}");
            assert!(kept.contains("or let the person decide"), "{case}: {kept}");
            assert_eq!(child.join("note").exists(), case == "file");
            svc.remove(wt.id, true).await?;
        } else {
            removal?;
        }
        assert!(!wt.path.exists(), "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn removal_requires_force_for_an_embedded_gitlink() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    make_source(&wt.path.join("child"), 1)?;
    git(&wt.path, &["add", "child"])?;
    git(&wt.path, &["commit", "-qm", "add child"])?;
    let svc = &env.kernel.worktrees;
    let err = svc.remove(wt.id, false).await.expect_err("gitlink");
    assert!(err.message.contains("submodule"));
    svc.remove(wt.id, true).await?;
    assert!(!wt.path.exists());
    Ok(())
}

#[tokio::test]
async fn removal_preserves_offline_staged_work() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let index = PathBuf::from(git(&wt.path, &["rev-parse", "--git-path", "index"])?);
    std::fs::write(wt.path.join("offline.txt"), "staged")?;
    git(&wt.path, &["add", "offline.txt"])?;
    std::fs::write(wt.path.join("offline.txt"), "unstaged")?;
    let (kernel, _, _tmp, log) = restart_logged(env).await?;
    git_is_quiet(&log, &kernel).await?;
    std::fs::rename(&wt.path, wt.path.with_extension("offline"))?;
    let svc = &kernel.worktrees;
    svc.remove(wt.id, false).await?;
    let slug = Slug::parse("fresh").expect("slug");
    let fresh = svc
        .create(&Env::ctx(None), project.id, Some(slug), None, None)
        .await?
        .worktree;
    git_is_quiet(&log, &kernel).await?;
    assert_eq!(log.count("worktree prune"), 0);
    assert!(index.is_file());
    let admin = git(&fresh.path, &["rev-parse", "--absolute-git-dir"])?;
    let before = log.entries().len();
    svc.remove(fresh.id, false).await?;
    let calls = log.entries().split_off(before);
    // Whatever the number of worktrees; no Git call is between the last status and the move.
    let local = calls.iter().filter(|(dir, _)| dir == &fresh.path);
    let commands: Vec<_> = local.map(|(_, cmd)| cmd.as_str()).collect();
    let all = "ls-files status check-ignore check-ignore ls-files status";
    assert_eq!(commands.join(" "), all);
    svc.create(&Env::ctx(None), project.id, Slug::parse("next"), None, None)
        .await?;
    std::fs::rename(wt.path.with_extension("offline"), &wt.path)?;
    assert_eq!(git(&wt.path, &["status", "--porcelain"])?, "AM offline.txt");
    assert_eq!(git(&wt.path, &["show", ":offline.txt"])?, "staged");
    assert!(!Path::new(&admin).try_exists()?);
    assert_eq!(log.count("worktree prune"), 0);
    Ok(())
}

#[tokio::test]
async fn removal_reports_unverified_registration_on_success() -> TestResult {
    use fleet_protocol::ResponseBody;

    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    for (opt_in, missing, force) in [
        (true, false, true),
        (false, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let wt = env.create_wt(project.id).await?.worktree;
        let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
        if missing {
            std::fs::rename(&wt.path, wt.path.with_extension("saved"))?;
        } else {
            std::fs::write(admin.join("locked"), "keep")?;
        }
        let mut ctx = Env::ctx(None);
        ctx.meta.include_removal_warning = opt_in;
        let request = RequestBody::RemoveWorktree { id: wt.id, force };
        let reply = env.kernel.handle(&ctx, request).await?;
        assert!(!wt.path.try_exists()?);
        assert!(admin.join("index").is_file());
        assert_eq!(
            code(env.kernel.worktrees.get(wt.id).await),
            ErrorCode::NotFound
        );
        let expected = if missing {
            ResponseBody::RemovalWarning(format!(
                "Get your files back before you use branch {} again. Fleet no longer tracks this worktree. Its files, if they exist: {}",
                wt.branch,
                wt.path.display()
            ))
        } else if opt_in {
            ResponseBody::RemovalWarning(format!(
                "Branch {} may still be in use by Git, and that Git can later clean up the same path. Use another name for a new worktree. Removed: {}",
                wt.branch, wt.slug
            ))
        } else {
            ResponseBody::Ok
        };
        assert_eq!(reply, expected);
    }
    Ok(())
}

#[tokio::test]
async fn remove_clean_worktree() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let mut sub = env.subscribe()?;

    assert!(env.kernel.worktrees.remove(wt.id, false).await?.is_none());
    let ev = expect(
        &mut sub,
        "Removing",
        |e| matches!(e, EventBody::WorktreeUpserted(w) if w.id == wt.id),
    )
    .await?;
    assert!(
        matches!(&*ev, EventBody::WorktreeUpserted(w) if matches!(w.state, WorktreeState::Removing { .. }))
    );
    expect(&mut sub, "WorktreeRemoved", |e| {
        matches!(e, EventBody::WorktreeRemoved { id, project: p } if *id == wt.id && *p == project.id)
    })
    .await?;

    assert!(!wt.path.exists());
    assert_eq!(
        code(env.kernel.worktrees.get(wt.id).await),
        ErrorCode::NotFound
    );
    assert_eq!(env.kernel.worktrees.count(), 0);
    assert_eq!(env.kernel.worktrees.status(wt.id), None);
    let listed = env
        .kernel
        .worktrees
        .list(None, PageRequest::default())
        .await?;
    assert_eq!(listed.items.len(), 0);
    assert_eq!(
        code(env.kernel.worktrees.remove(wt.id, false).await),
        ErrorCode::NotFound
    );
    eventually("trash reaped", || async { dir_is_empty(&env.paths.trash) }).await?;
    // The debounced prune drops the stale admin entry; the branch stays.
    eventually("admin entry pruned", || async {
        git(&project.mirror_path, &["worktree", "list", "--porcelain"])
            .is_ok_and(|o| !o.contains("worktree ") || o.matches("worktree ").count() == 1)
    })
    .await?;
    git(
        &project.mirror_path,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/heads/{}", wt.branch),
        ],
    )?;
    Ok(())
}

/// A `cat` that works in a checkout until this handle closes its input. A shell
/// starts it: as after a crash, it is no child of the daemon.
#[cfg(unix)]
struct Program {
    shell: std::process::Child,
    lines: std::io::Lines<std::io::BufReader<std::process::ChildStdout>>,
    pid: u32,
}

#[cfg(unix)]
impl Program {
    fn start(dir: &Path) -> TestResult<Self> {
        use std::io::BufRead as _;
        use std::os::unix::process::CommandExt as _;
        let script = "exec 3<&0; cd \"$1\" && { cat <&3 & echo $!; wait; }";
        let mut shell = Command::new("/bin/sh")
            .args(["-c", script, "sh"])
            .arg(dir)
            .process_group(0)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()?;
        let output = shell.stdout.take().ok_or("no output")?;
        let mut lines = std::io::BufReader::new(output).lines();
        let pid = lines.next().ok_or("no pid")??.parse()?;
        let mut program = Self { shell, lines, pid };
        program.answers()?;
        Ok(program)
    }

    fn answers(&mut self) -> TestResult {
        use std::io::Write as _;
        writeln!(self.shell.stdin.as_mut().ok_or("no input")?, "ready")?;
        assert_eq!(self.lines.next().ok_or("it ended")??, "ready");
        Ok(())
    }
}

#[cfg(unix)]
impl Drop for Program {
    fn drop(&mut self) {
        drop(self.shell.stdin.take());
        let _ = self.shell.wait();
    }
}

/// A program that a crashed fleetd left in a checkout refuses its removal. With
/// force it is named. So is a program without a true record, also without force.
// Uses /bin/sh and Unix process groups to hold an orphan process in the checkout.
#[cfg(unix)]
#[tokio::test]
async fn a_removal_sees_the_programs_in_its_checkout() -> TestResult {
    use fleet_proc::{OrphanRecord, OrphanRegistry, SupervisorConfig};
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let first = env.create_wt(project.id).await?.worktree;
    let second = env.create_wt(project.id).await?.worktree;
    let mut job = Program::start(&first.path)?;
    let mut reused = Program::start(&second.path)?;
    let mut person = Program::start(&second.path)?;
    // The second record names a process that ended. Its pid has a new process.
    let record = |program: &Program| OrphanRecord::for_pid(program.pid, program.pid, "job");
    let mut stale = record(&reused);
    stale.start_time = stale.start_time.map(|start| start - 1);
    let left = OrphanRegistry::in_run_dir(&env.paths.run_dir)?;
    left.record(record(&job));
    left.record(stale);
    assert!(left.flush().await);
    env.kernel.shutdown().await;
    drop(env.kernel);
    let paths = env.paths.clone();
    let supervisor = Supervisor::with_config(SupervisorConfig {
        orphans: Some(OrphanRegistry::in_run_dir(&paths.run_dir)?),
        ..SupervisorConfig::default()
    });
    let (config, drivers) = (DaemonConfig::default(), DriverRegistry::new());
    let (trash, watch) = (paths.trash.display().to_string(), fake(&paths));
    let kernel = Kernel::open_with_watch_source(paths, config, drivers, supervisor, watch).await?;
    let svc = &kernel.worktrees;
    let says = |text: &str, part: &str| assert!(text.contains(part), "{text}");
    let refused = svc.remove(first.id, false).await.expect_err("a job works");
    assert_eq!(refused.code, ErrorCode::Conflict);
    says(&refused.message, &format!("(pid {}). Wait", job.pid));
    says(&refused.message, "end, or let the person decide");
    assert!(first.path.join("README").exists());
    assert_eq!(svc.get(first.id).await?.state, WorktreeState::Ready);
    let forced = svc.remove(first.id, true).await?.unwrap_or_default();
    says(&forced, &format!("(pid {}, started by Fleet", job.pid));
    says(&forced, &format!("they go on. The folder is now {trash}"));
    let removed = svc.remove(second.id, false).await?.unwrap_or_default();
    for pid in [reused.pid, person.pid] {
        says(&removed, &format!("(pid {pid})"));
    }
    assert_eq!(removed.matches("(pid ").count(), 2, "no child: {removed}");
    assert!(!first.path.exists() && !second.path.exists());
    job.answers()?;
    reused.answers()?;
    person.answers()
}

#[tokio::test]
async fn remove_dirty_worktree_needs_force() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;

    std::fs::write(wt.path.join("precious.txt"), "work in progress")?;
    // No refresh: the check must use fresh git state, not the cache.
    let r = env.kernel.worktrees.remove(wt.id, false).await;
    assert_eq!(code(r), ErrorCode::Conflict);
    assert!(wt.path.join("precious.txt").exists(), "nothing was touched");
    assert_eq!(
        env.kernel.worktrees.get(wt.id).await?.state,
        WorktreeState::Ready
    );

    env.kernel.worktrees.remove(wt.id, true).await?;
    assert!(!wt.path.exists());
    assert_eq!(
        code(env.kernel.worktrees.get(wt.id).await),
        ErrorCode::NotFound
    );

    // Re-creating with the same slug right after removal works (the pending
    // prune is flushed before `git worktree add`).
    let again = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Some(wt.slug.clone()),
            None,
            Some("fleet/again".into()),
        )
        .await?;
    assert_eq!(again.worktree.path, wt.path);
    Ok(())
}

#[tokio::test]
async fn list_pages_across_projects() -> TestResult {
    let env = Env::new().await?;
    let p1 = env.add_project(&env.source("one", 1)?).await?;
    let p2 = env.add_project(&env.source("two", 1)?).await?;
    let mut expected = Vec::new();
    for p in [&p1, &p2, &p1, &p2, &p2] {
        expected.push(env.create_wt(p.id).await?.worktree.id);
    }
    let mut seen = Vec::new();
    let mut after = None;
    let mut pages = 0;
    loop {
        let page = env
            .kernel
            .worktrees
            .list(None, PageRequest { limit: 2, after })
            .await?;
        pages += 1;
        seen.extend(page.items.iter().map(|e| e.worktree.id));
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(pages, 3, "5 rows in pages of 2");
    expected.sort();
    seen.sort();
    assert_eq!(seen, expected, "every row exactly once");

    // Exactly-full last page ends cleanly.
    let page = env
        .kernel
        .worktrees
        .list(None, PageRequest::first(5))
        .await?;
    assert_eq!((page.items.len(), page.next), (5, None));
    let bad = env
        .kernel
        .worktrees
        .list(
            None,
            PageRequest {
                limit: 5,
                after: Some("garbage".into()),
            },
        )
        .await;
    assert_eq!(code(bad), ErrorCode::InvalidRequest);
    Ok(())
}

#[tokio::test]
async fn restart_recovers_create_under_a_linked_project_directory() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let root = &env.paths.worktrees;
    let storage = root.join("project-storage");
    std::fs::create_dir(&storage)?;
    crate::link_dir(&storage, &root.join(project.slug.as_str()))?;
    let ctx = Env::ctx(Some("linked"));
    let service = &env.kernel.worktrees;
    let entry = service.create(&ctx, project.id, None, None, None).await?;
    let wt = entry.worktree;
    rewind_create(&env.kernel, "linked", &wt).await?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, wt.id).await?;
    let recovered = kernel.worktrees.get(wt.id).await?;
    assert_eq!(recovered.state, WorktreeState::Ready);
    assert!(kernel.worktrees.observe_checkout(wt.id, || {}).await);
    Ok(())
}

#[tokio::test]
async fn restart_keeps_registrations_after_linking_a_moved_project_directory() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ready = env.create_wt(project.id).await?.worktree;
    let admin = PathBuf::from(git(&ready.path, &["rev-parse", "--absolute-git-dir"])?);
    let ctx = Env::ctx(Some("moved"));
    let service = &env.kernel.worktrees;
    let entry = service.create(&ctx, project.id, None, None, None).await?;
    let creating = entry.worktree;
    rewind_create(&env.kernel, "moved", &creating).await?;
    let relative_links = |row: &Worktree| -> TestResult<PathBuf> {
        let dir =
            PathBuf::from(git(&row.path, &["rev-parse", "--absolute-git-dir"])?).canonicalize()?;
        let forward = dir.strip_prefix(&env.paths.home)?;
        let back = row.path.strip_prefix(&env.paths.home)?;
        let link = format!("gitdir: ../../../{}\n", crate::git_path(forward));
        std::fs::write(row.path.join(".git"), link)?;
        let link = format!("../../../../{}/.git\n", crate::git_path(back));
        std::fs::write(dir.join("gitdir"), link)?;
        Ok(dir)
    };
    let interrupted = async |key: &str| -> TestResult<(Worktree, PathBuf)> {
        let ctx = Env::ctx(Some(key));
        let entry = service.create(&ctx, project.id, None, None, None).await?;
        let dir = relative_links(&entry.worktree)?;
        rewind_create(&env.kernel, key, &entry.worktree).await?;
        Ok((entry.worktree, dir))
    };
    let relative_ready = env.create_wt(project.id).await?.worktree;
    let ready_dir = relative_links(&relative_ready)?;
    let (relative, relative_dir) = interrupted("relative").await?;
    let (redirected, redirected_dir) = interrupted("redirected").await?;
    let folder = creating.path.parent().unwrap();
    let moved = folder.with_extension("moved");
    #[cfg(windows)]
    service.wait_for_status_idle().await;
    std::fs::rename(folder, &moved)?;
    crate::link_dir(&moved, folder)?;
    let other = folder.with_extension("other");
    std::fs::create_dir(&other)?;
    let target = other.join(redirected.path.file_name().unwrap());
    std::fs::rename(&redirected.path, &target)?;
    crate::link_dir(&target, &redirected.path)?;
    assert_eq!(
        fleet_git::attach::resolve_link(&redirected.path),
        fleet_git::attach::CheckoutLink::GitDir(redirected_dir)
    );
    std::fs::create_dir_all(project.mirror_path.join("worktrees/other/gitdir"))?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, creating.id).await?;
    let recovered = kernel.worktrees.get(creating.id).await?;
    assert_eq!(recovered.state, WorktreeState::Ready);
    let name = kernel.worktrees.indexed_admin(ready.id).await?;
    assert_eq!(name.as_deref(), admin.file_name().unwrap().to_str());
    settled(&kernel, redirected.id).await?;
    let state = kernel.worktrees.get(redirected.id).await?.state;
    assert!(matches!(state, WorktreeState::Failed { .. }), "{state:?}");
    settled(&kernel, relative.id).await?;
    let state = kernel.worktrees.get(relative.id).await?.state;
    assert_eq!(state, WorktreeState::Ready);
    for (row, dir) in [(relative, relative_dir), (relative_ready, ready_dir)] {
        let name = kernel.worktrees.indexed_admin(row.id).await?;
        assert_eq!(name.as_deref(), dir.file_name().unwrap().to_str());
    }
    Ok(())
}

#[tokio::test]
async fn restart_refuses_a_create_linked_to_another_mirror() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ctx = Env::ctx(Some("foreign"));
    let service = &env.kernel.worktrees;
    let entry = service.create(&ctx, project.id, None, None, None).await?;
    let wt = entry.worktree;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let name = admin.file_name().unwrap();
    let foreign = env.root.join("foreign/worktrees").join(name);
    std::fs::create_dir_all(&foreign)?;
    let link = format!("gitdir: {}\n", foreign.display());
    std::fs::write(wt.path.join(".git"), link)?;
    rewind_create(&env.kernel, "foreign", &wt).await?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, wt.id).await?;
    let state = kernel.worktrees.get(wt.id).await?.state;
    assert!(matches!(state, WorktreeState::Failed { .. }), "{state:?}");
    Ok(())
}

#[tokio::test]
async fn restart_adopts_complete_create_with_relative_registration() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let config = ["config", "worktree.useRelativePaths", "true"];
    git(&project.mirror_path, &config)?;
    let ctx = Env::ctx(Some("relative"));
    let service = &env.kernel.worktrees;
    let entry = service.create(&ctx, project.id, None, None, None).await?;
    let wt = entry.worktree;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let link = admin.join("gitdir");
    if Path::new(std::fs::read_to_string(&link)?.trim()).is_absolute() {
        let relative = wt.path.strip_prefix(&env.paths.home)?;
        std::fs::write(link, format!("../../../../{}/.git\n", relative.display()))?;
    }
    let edit = wt.path.join("later");
    std::fs::write(&edit, "keep")?;
    rewind_create(&env.kernel, "relative", &wt).await?;
    let name = admin.file_name().unwrap().to_str().unwrap();
    let stale = admin.with_file_name(format!("{name}-stale"));
    std::fs::create_dir(&stale)?;
    std::fs::copy(admin.join("gitdir"), stale.join("gitdir"))?;
    std::fs::create_dir_all(project.mirror_path.join("worktrees/other/gitdir"))?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("create settled", || async {
        let state = kernel.worktrees.get(wt.id).await.unwrap().state;
        !matches!(state, WorktreeState::Creating { .. })
    })
    .await?;
    assert_eq!(std::fs::read_to_string(edit)?, "keep");
    let recovered = kernel.worktrees.get(wt.id).await?;
    assert_eq!(recovered.state, WorktreeState::Ready);
    let indexed = kernel.worktrees.indexed_admin(wt.id).await?;
    assert_eq!(indexed.as_deref(), Some(name));
    Ok(())
}

#[tokio::test]
async fn restart_refuses_a_stale_registration_for_an_interrupted_create() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let service = &env.kernel.worktrees;
    let interrupted = async |key: &str| -> TestResult<Worktree> {
        let ctx = Env::ctx(Some(key));
        let entry = service.create(&ctx, project.id, None, None, None).await?;
        rewind_create(&env.kernel, key, &entry.worktree).await?;
        Ok(entry.worktree)
    };
    let wt = interrupted("creating").await?;
    let unlinked = interrupted("missing-link").await?;
    let missing = interrupted("missing-folder").await?;
    let wrong_file = interrupted("wrong-file").await?;
    let wrong_name = interrupted("wrong-name").await?;
    let wrong_parent = interrupted("wrong-parent").await?;
    let sibling = wrong_name.path.with_file_name("sibling");
    let outside = env.root.join(wrong_parent.path.file_name().unwrap());
    for (row, target) in [(&wrong_name, sibling), (&wrong_parent, outside)] {
        let dir = PathBuf::from(git(&row.path, &["rev-parse", "--absolute-git-dir"])?);
        let stale = dir.with_extension("stale");
        std::fs::create_dir(&stale)?;
        std::fs::copy(dir.join("gitdir"), stale.join("gitdir"))?;
        std::fs::create_dir(&target)?;
        std::fs::write(dir.join("gitdir"), format!("{}/.git\n", target.display()))?;
    }
    let dir = git(&wrong_file.path, &["rev-parse", "--absolute-git-dir"])?;
    let target = wrong_file.path.join("README");
    let backlink = Path::new(&dir).join("gitdir");
    std::fs::write(backlink, format!("{}\n", target.display()))?;
    std::fs::rename(&missing.path, env.root.join("offline"))?;
    std::fs::rename(unlinked.path.join(".git"), env.root.join("link"))?;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let stale = project.mirror_path.join("worktrees/stale");
    std::fs::create_dir(&stale)?;
    std::fs::rename(admin.join("gitdir"), stale.join("gitdir"))?;
    std::fs::create_dir(admin.join("gitdir"))?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    for row in [wt, unlinked, wrong_file, wrong_name, wrong_parent] {
        settled(&kernel, row.id).await?;
        let state = kernel.worktrees.get(row.id).await?.state;
        let WorktreeState::Failed { reason } = state else {
            panic!("expected a failed creation, got {state:?}");
        };
        assert!(
            reason.contains("cannot list worktree admin directories"),
            "{reason}"
        );
        assert!(row.path.join("README").exists());
    }
    settled(&kernel, missing.id).await?;
    let state = kernel.worktrees.get(missing.id).await?.state;
    let named = format!("registration kept for {}", missing.path.display());
    assert!(matches!(state, WorktreeState::Failed { reason } if reason.contains(&named)));
    Ok(())
}

// Uses a self-referential symlink (ELOOP) to induce read errors on file and dir paths.
#[cfg(unix)]
#[tokio::test]
async fn interrupted_create_preserves_checkout_on_read_error() -> TestResult {
    for admin in [false, true] {
        let env = Env::new().await?;
        let project = env.add_project(&env.source("repo", 2)?).await?;
        let ctx = Env::ctx(Some("creating"));
        let service = &env.kernel.worktrees;
        let entry = service.create(&ctx, project.id, None, None, None).await?;
        let wt = entry.worktree;
        rewind_create(&env.kernel, "creating", &wt).await?;
        let blocked = if admin {
            PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?).join("gitdir")
        } else {
            wt.path.clone()
        };
        let saved = env.root.join("saved");
        std::fs::rename(&blocked, &saved)?;
        std::os::unix::fs::symlink(&blocked, &blocked)?;
        let (kernel, _paths, _tmp) = restart(env).await?;
        eventually("create failed", || async {
            let state = kernel.worktrees.get(wt.id).await.unwrap().state;
            matches!(state, WorktreeState::Failed { .. })
        })
        .await?;
        std::fs::remove_file(&blocked)?;
        std::fs::rename(saved, blocked)?;
        assert!(wt.path.join("README").exists());
        let state = kernel.worktrees.get(wt.id).await?.state;
        let what = if admin { "registration" } else { ".git" };
        assert!(matches!(state, WorktreeState::Failed { reason } if reason.contains(what)));
    }
    Ok(())
}

#[tokio::test]
async fn crash_recovery_settles_interrupted_work_and_reaps_trash() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let keep = env.create_wt(project.id).await?.worktree;
    let finishing = env.create_wt(project.id).await?.worktree;
    let complete = env.create_wt(project.id).await?.worktree;
    std::fs::write(project.mirror_path.join("worktrees/.DS_Store"), "stray")?;
    eventually("statuses", || async {
        env.kernel.worktrees.status(complete.id).is_some()
    })
    .await?;

    // Simulate a crash: rows frozen mid-flight, written straight to the store.
    let wt_dir = env
        .paths
        .worktrees
        .canonicalize()?
        .join(project.slug.as_str());
    let ghost = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("ghost").expect("slug"),
        branch: "fleet/ghost".into(),
        path: wt_dir.join("ghost"),
        state: WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        },
        ..keep.clone()
    };
    let partial = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("partial").expect("slug"),
        branch: "fleet/partial".into(),
        path: wt_dir.join("partial"),
        state: WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        },
        ..keep.clone()
    };
    std::fs::create_dir_all(partial.path.join("sub"))?;
    std::fs::write(partial.path.join("sub/half.txt"), "half")?;
    let removing = fleet_core::model::Worktree {
        state: WorktreeState::Removing {
            op: fleet_core::OperationId::new(),
        },
        ..finishing.clone()
    };
    let completed = fleet_core::model::Worktree {
        state: WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        },
        ..complete.clone()
    };
    for w in [&ghost, &partial, &removing, &completed] {
        env.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertWorktree(w.clone()))
            .await?;
    }
    // Trash left behind by a crashed removal.
    let leftover = env.paths.trash.join("leftover-checkout");
    std::fs::create_dir_all(leftover.join("deep/er"))?;
    std::fs::write(leftover.join("deep/er/f"), "x")?;

    env.kernel.shutdown().await;
    let paths = env.paths.clone();
    drop(env.kernel);
    let kernel = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;

    let state_of = |id| {
        let kernel = Arc::clone(&kernel);
        async move { kernel.worktrees.get(id).await.map(|w| w.state) }
    };
    // Creating, no checkout -> Failed("interrupted").
    eventually("ghost failed", || async {
        matches!(state_of(ghost.id).await, Ok(WorktreeState::Failed { reason }) if reason == "interrupted")
    })
    .await?;
    // Creating with a dir that Git did not link -> Failed, the dir stays.
    let kept = |path: &Path| format!("files kept at {}. Check that no Git", path.display());
    eventually("partial failed", || async {
        matches!(state_of(partial.id).await, Ok(WorktreeState::Failed { reason }) if reason.contains(&kept(&partial.path)))
    })
    .await?;
    assert!(partial.path.join("sub/half.txt").exists());
    // Creating but the checkout is complete and registered -> Ready.
    eventually("complete ready", || async {
        matches!(state_of(complete.id).await, Ok(WorktreeState::Ready))
    })
    .await?;
    // Removing, checkout still there -> Failed, the checkout stays.
    eventually("removal failed", || async {
        matches!(state_of(finishing.id).await, Ok(WorktreeState::Failed { reason }) if reason.contains("removal interrupted"))
    })
    .await?;
    assert!(finishing.path.join("README").exists());
    // Untouched Ready worktree stays Ready; trash reaped.
    assert_eq!(state_of(keep.id).await?, WorktreeState::Ready);
    eventually("trash reaped", || async {
        !leftover.exists() && dir_is_empty(&paths.trash)
    })
    .await?;
    assert_eq!(
        kernel.worktrees.count(),
        5,
        "keep + complete + failed ghost, partial and finishing"
    );
    // Failed rows can be cleaned up like any other.
    for (id, force) in [(ghost.id, false), (partial.id, true), (finishing.id, false)] {
        kernel.worktrees.remove(id, force).await?;
    }
    assert!(!partial.path.exists() && !finishing.path.exists());
    assert_eq!(kernel.worktrees.count(), 2, "keep + complete");
    Ok(())
}

/// Recovery and removal only ever touch the directory fleet allocated for an
/// owned row: an attached checkout is the user's, and a row whose path points
/// somewhere else (a damaged store) loses its row but never its directory.
#[tokio::test]
async fn recovery_never_trashes_attached_or_foreign_directories() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let base = env.create_wt(project.id).await?.worktree;
    let foreign = tempfile::tempdir()?;
    let user_checkout = foreign.path().canonicalize()?.join("users-checkout");
    let stray = foreign.path().canonicalize()?.join("stray");
    for dir in [&user_checkout, &stray] {
        std::fs::create_dir_all(dir)?;
        std::fs::write(dir.join("precious.txt"), "mine")?;
    }
    let removing = || WorktreeState::Removing {
        op: fleet_core::OperationId::new(),
    };
    // An attached row frozen mid-removal (it can never legitimately be).
    let attached = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("attached-ghost").expect("slug"),
        branch: "main".into(),
        path: user_checkout.clone(),
        state: removing(),
        origin: fleet_core::model::WorktreeOrigin::Attached,
        ..base.clone()
    };
    // An owned row whose path is not the directory fleet allocated for it.
    let misplaced = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("misplaced").expect("slug"),
        branch: "fleet/misplaced".into(),
        path: stray.clone(),
        state: removing(),
        ..base.clone()
    };
    // Same, frozen mid-create: the partial-checkout cleanup must not delete it.
    let misplaced_create = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("misplaced-create").expect("slug"),
        branch: "fleet/misplaced-create".into(),
        path: stray.clone(),
        state: WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        },
        ..base.clone()
    };
    for w in [&attached, &misplaced, &misplaced_create] {
        env.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertWorktree(w.clone()))
            .await?;
    }
    env.kernel.shutdown().await;
    let paths = env.paths.clone();
    drop(env.kernel);
    let kernel = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    let state_of = |id| {
        let kernel = Arc::clone(&kernel);
        async move { kernel.worktrees.get(id).await.map(|w| w.state) }
    };
    // The misplaced removal finishes (its row goes) without touching the dir;
    // the misplaced create is settled as failed, dir untouched.
    eventually("misplaced removal settled", || async {
        matches!(state_of(misplaced.id).await, Err(e) if e.code == ErrorCode::NotFound)
    })
    .await?;
    eventually("misplaced create settled", || async {
        matches!(
            state_of(misplaced_create.id).await,
            Ok(WorktreeState::Failed { .. })
        )
    })
    .await?;
    // Give recovery time to have (not) done anything to the attached row.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        kernel.worktrees.get(attached.id).await.is_ok(),
        "an attached row is left alone"
    );
    for dir in [&user_checkout, &stray] {
        assert!(
            dir.join("precious.txt").exists(),
            "{} survived",
            dir.display()
        );
    }
    // And the same guard holds for an explicit removal of an attached row.
    let err = kernel
        .worktrees
        .remove(attached.id, true)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(user_checkout.join("precious.txt").exists());
    kernel.worktrees.remove(misplaced_create.id, true).await?;
    assert!(stray.join("precious.txt").exists());
    Ok(())
}

#[tokio::test]
async fn restart_reloads_index_and_restarts_status_tracking() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    env.kernel.shutdown().await;
    let paths = env.paths.clone();
    drop(env.kernel);
    // The worktree changes while the daemon is down: its index moves. (An
    // untracked file would not do: the status snapshot deliberately does not
    // notice edits to work-tree contents, and whether it adopts the saved
    // status or rescans depends on how long after creating the worktree the
    // first scan started, which is a matter of machine load. A moved index
    // is always noticed, whichever way.)
    std::fs::write(wt.path.join("dirty.txt"), "d")?;
    git(&wt.path, &["add", "dirty.txt"])?;

    let kernel = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    // The initial background pass discovers the change by itself.
    eventually("initial pass", || async {
        kernel
            .worktrees
            .status(wt.id)
            .is_some_and(|s| s.staged == 1)
    })
    .await?;
    assert_eq!(kernel.worktrees.count(), 1);
    // And the watcher is live again: a commit shows up as ahead=1.
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .map_err(|e| format!("{e:?}"))?;
    git(&wt.path, &["commit", "-q", "-m", "c"])?;
    report(&paths, &wt.path).await?;
    expect(&mut sub, "ahead=1", is_status_for(wt.id, |s| s.ahead == 1)).await?;
    Ok(())
}

#[tokio::test]
async fn hundred_worktrees_created_concurrently() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 20)?).await?;

    let started = Instant::now();
    let results = futures::future::join_all((0..N).map(|_| env.create_wt(project.id))).await;
    let created = started.elapsed();
    let mut ids = Vec::new();
    for r in results {
        ids.push(r?.worktree);
    }
    eprintln!(
        "created {N} worktrees concurrently in {created:?} ({:?}/wt)",
        created / 100
    );

    let mut paths: Vec<_> = ids.iter().map(|w| w.path.clone()).collect();
    paths.sort();
    paths.dedup();
    assert_eq!(paths.len(), N, "unique paths");
    assert!(
        ids.iter()
            .all(|w| w.state == WorktreeState::Ready && w.path.join("README").exists())
    );
    assert_eq!(env.kernel.worktrees.count(), N as u64);
    let listed = git(&project.mirror_path, &["worktree", "list", "--porcelain"])?;
    assert_eq!(
        listed.matches("\nworktree ").count() + 1,
        N + 1,
        "git agrees (+bare)"
    );

    // Every worktree gets a status through the bounded scheduler.
    let t = Instant::now();
    eventually("all statuses", || async {
        ids.iter()
            .all(|w| env.kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    eprintln!("{N} initial statuses after +{:?}", t.elapsed());

    // Paging covers everything.
    let (mut seen, mut after) = (0, None);
    loop {
        let page = env
            .kernel
            .worktrees
            .list(Some(project.id), PageRequest { limit: 40, after })
            .await?;
        seen += page.items.len();
        assert!(page.items.iter().all(|e| e.status.is_some() || seen < N));
        match page.next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    assert_eq!(seen, N);

    // Removal storm: concurrent removes, one debounced prune.
    let t = Instant::now();
    let results =
        futures::future::join_all(ids.iter().map(|w| env.kernel.worktrees.remove(w.id, false)))
            .await;
    for r in results {
        r?;
    }
    eprintln!("removed {N} worktrees concurrently in {:?}", t.elapsed());
    assert_eq!(env.kernel.worktrees.count(), 0);
    eventually("admin entries pruned", || async {
        git(&project.mirror_path, &["worktree", "list", "--porcelain"])
            .is_ok_and(|o| o.matches("worktree ").count() == 1)
    })
    .await?;
    eventually("trash reaped", || async { dir_is_empty(&env.paths.trash) }).await?;
    Ok(())
}

// ---- Gate 2a fixes ----------------------------------------------------------

/// Statuses with the observation time blanked, for equality across restarts.
fn same_status(
    a: &fleet_core::model::WorktreeStatus,
    b: &fleet_core::model::WorktreeStatus,
) -> bool {
    let blank = |s: &fleet_core::model::WorktreeStatus| fleet_core::model::WorktreeStatus {
        observed_at: None,
        ..s.clone()
    };
    blank(a) == blank(b)
}

async fn kv_get(env_kernel: &Kernel, key: String) -> TestResult<Option<Vec<u8>>> {
    Ok(env_kernel
        .deps
        .store
        .read(move |conn| fleet_store::kv::get(conn, &key))
        .await?)
}

/// [`restart`], with every git call of the new daemon recorded.
async fn restart_logged(env: Env) -> TestResult<(Arc<Kernel>, Paths, TempDir, common::GitLog)> {
    let log = common::GitLog::install(&env.root)?;
    env.kernel.shutdown().await;
    let Env {
        _tmp: tmp,
        paths,
        kernel,
        ..
    } = env;
    drop(kernel);
    let reopened = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            git_bin: Some(log.wrapper.clone()),
            ..DaemonConfig::default()
        },
    )
    .await?;
    Ok((reopened, paths, tmp, log))
}

/// Reopens the daemon on the same `$FLEET_HOME`.
async fn restart(env: Env) -> TestResult<(Arc<Kernel>, Paths, TempDir)> {
    env.kernel.shutdown().await;
    let Env {
        _tmp: tmp,
        paths,
        kernel,
        ..
    } = env;
    drop(kernel);
    let reopened = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    Ok((reopened, paths, tmp))
}

// #1 (removal side) ------------------------------------------------------------

#[tokio::test]
async fn a_held_lease_refuses_a_plain_removal_and_draining_refuses_leases() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let svc = &env.kernel.worktrees;

    let lease = svc.lease(wt.id)?;
    let second = svc.lease(wt.id)?;
    assert_eq!((lease.id(), lease.path()), (wt.id, wt.path.as_path()));
    assert_eq!(svc.lease_count(wt.id), 2);

    // Held leases refuse a non-forced removal, name the count, and leave
    // neither a half-removed worktree nor a draining mark behind.
    let err = svc.remove(wt.id, false).await.expect_err("in use");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("2 sessions"), "{}", err.message);
    assert!(err.message.ends_with("or let the person decide"), "{err}");
    assert!(wt.path.exists());
    assert_eq!(svc.get(wt.id).await?.state, WorktreeState::Ready);
    drop(second);
    let third = svc.lease(wt.id)?; // not draining after the refusal
    drop(third);
    let err = svc.remove(wt.id, false).await.expect_err("still one lease");
    assert!(err.message.contains("1 session;"), "{}", err.message);

    // Leases are released on drop; then the removal goes through.
    drop(lease);
    assert_eq!(svc.lease_count(wt.id), 0);
    svc.remove(wt.id, false).await?;
    assert_eq!(code(svc.lease(wt.id)), ErrorCode::NotFound);
    Ok(())
}

#[tokio::test]
async fn draining_refuses_new_leases_and_refused_removals_keep_the_callers_mark() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let svc = &env.kernel.worktrees;

    svc.set_draining(wt.id, true)?;
    assert_eq!(code(svc.lease(wt.id)), ErrorCode::Conflict);
    svc.set_draining(wt.id, false)?;
    let lease = svc.lease(wt.id)?;

    // The caller (kernel force path) drains, then a plain removal is refused
    // by the lease: the caller's mark must survive the refusal.
    svc.set_draining(wt.id, true)?;
    assert_eq!(code(svc.remove(wt.id, false).await), ErrorCode::Conflict);
    assert_eq!(
        code(svc.lease(wt.id)),
        ErrorCode::Conflict,
        "still draining"
    );

    // A dirty tree refuses too (after the lease check) and also leaves the
    // caller's mark alone ...
    drop(lease);
    std::fs::write(wt.path.join("dirty.txt"), "d")?;
    assert_eq!(code(svc.remove(wt.id, false).await), ErrorCode::Conflict);
    assert_eq!(
        code(svc.lease(wt.id)),
        ErrorCode::Conflict,
        "still draining"
    );
    // ... whereas a mark that only the removal set is cleared again.
    svc.set_draining(wt.id, false)?;
    assert_eq!(
        code(svc.remove(wt.id, false).await),
        ErrorCode::Conflict,
        "dirty"
    );
    drop(svc.lease(wt.id)?);
    Ok(())
}

#[tokio::test]
async fn forced_removal_proceeds_once_the_sessions_are_gone() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let svc = &env.kernel.worktrees;
    std::fs::write(wt.path.join("wip.txt"), "wip")?;

    // Kernel force path: drain, stop sessions (drop their leases), remove.
    let lease = svc.lease(wt.id)?;
    svc.set_draining(wt.id, true)?;
    assert_eq!(code(svc.lease(wt.id)), ErrorCode::Conflict);
    drop(lease);
    svc.remove(wt.id, true).await?;
    assert!(!wt.path.exists());
    assert_eq!(svc.count(), 0);
    assert_eq!(svc.lease_count(wt.id), 0);
    Ok(())
}

#[tokio::test]
async fn leases_racing_removals_never_survive_a_successful_removal() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    for _ in 0..8 {
        let wt = env.create_wt(project.id).await?.worktree;
        let svc = Arc::clone(&env.kernel.worktrees);
        let leasers: Vec<_> = (0..16)
            .map(|_| {
                let svc = Arc::clone(&svc);
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    svc.lease(wt.id).ok()
                })
            })
            .collect();
        let removal = svc.remove(wt.id, false).await;
        let mut held = Vec::new();
        for l in leasers {
            held.extend(l.await?);
        }
        if removal.is_ok() {
            // Removal won the race: no lease may have been granted after the
            // check, so any lease we hold predates it -- impossible, since a
            // held lease refuses the removal.
            assert!(held.is_empty(), "{} leases outlived a removal", held.len());
        } else {
            assert_eq!(removal.expect_err("refused").code, ErrorCode::Conflict);
            assert!(!held.is_empty());
            drop(held);
            svc.remove(wt.id, false).await?;
        }
    }
    Ok(())
}

// #4: retried idempotent create after a crash ------------------------------------

/// Rewinds a finished keyed create to its mid-flight state, as a crash
/// between the two phases would leave it: ledger `Running`, row `Creating`.
async fn rewind_create(kernel: &Kernel, key: &str, wt: &fleet_core::model::Worktree) -> TestResult {
    let ledger_key = format!("worktree.create:{key}");
    let op = kernel
        .deps
        .store
        .read(move |conn| fleet_store::operations::by_idempotency_key(conn, &ledger_key))
        .await?
        .ok_or("no ledger row")?;
    let running = fleet_store::Operation {
        state: fleet_store::OperationState::Running,
        ..op.clone()
    };
    let creating = fleet_core::model::Worktree {
        state: WorktreeState::Creating { op: op.id },
        ..wt.clone()
    };
    kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::Batch(vec![
            fleet_store::WriteCmd::UpsertOperation(running),
            fleet_store::WriteCmd::UpsertWorktree(creating),
        ]))
        .await?;
    Ok(())
}

// Uses the Unix /bin/sh install_failing_git helper from worktree_groups.
#[cfg(unix)]
#[tokio::test]
async fn retried_create_after_git_failure_keeps_the_failed_row() -> TestResult {
    let shim = tempfile::tempdir_in("/tmp")?;
    let git_bin = super::worktree_groups::install_failing_git(&shim.path().canonicalize()?)?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(git_bin),
        ..DaemonConfig::default()
    })
    .await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ctx = Env::ctx(Some("retry-failed-add"));
    let svc = &env.kernel.worktrees;
    let error = svc
        .create(&ctx, project.id, None, None, None)
        .await
        .expect_err("git worktree add must fail");
    assert!(error.message.contains("intentional worktree add failure"));
    let mut rows = svc.list(Some(project.id), PageRequest::default()).await?;
    let failed = rows.items.pop().expect("failed reservation").worktree;
    assert!(matches!(failed.state, WorktreeState::Failed { .. }));
    assert!(!failed.path.try_exists()?);

    let (kernel, _paths, _tmp) = restart(env).await?;
    let svc = &kernel.worktrees;
    let retry = svc.create(&ctx, project.id, None, None, None).await?;
    assert_ne!(retry.worktree.id, failed.id);
    assert_eq!(retry.worktree.state, WorktreeState::Ready);
    assert!(retry.worktree.path.join("README").is_file());
    assert_eq!(svc.get(failed.id).await?.state, failed.state);
    assert_eq!(svc.count(), 2);
    let dirs = std::fs::read_dir(failed.path.parent().expect("parent"))?.count();
    assert_eq!(dirs, 1, "one checkout on disk");
    Ok(())
}

#[tokio::test]
async fn retried_create_after_refused_rollback_leaves_the_path_alone() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let svc = &env.kernel.worktrees;
    let ctx = Env::ctx(Some("refused-rollback"));
    let add = || svc.create(&ctx, project.id, Slug::parse("reserved"), None, None);
    let db = rusqlite::Connection::open(&env.paths.db)?;
    db.execute_batch(
        "CREATE TRIGGER refuse_delete BEFORE DELETE ON worktrees
         BEGIN SELECT RAISE(ABORT, 'test refused rollback'); END;",
    )?;
    let lock = env.kernel.deps.git.lock_repo(&project.mirror_path).await;
    let parent = env.paths.worktrees.join(project.slug.as_str());
    let path = parent.join("reserved");
    let marker = path.join("personal.txt");
    let occupy = async {
        eventually("reserved", || async { svc.count() == 1 }).await?;
        std::fs::create_dir(&path)?;
        std::fs::write(&marker, "mine")?;
        drop(lock);
        TestResult::Ok(())
    };
    let (first, occupied) = tokio::join!(add(), occupy);
    occupied?;
    let error = first.expect_err("occupied path");
    assert!(error.message.contains("path already exists"), "{error:?}");
    assert_eq!(svc.count(), 1);
    db.execute_batch("DROP TRIGGER refuse_delete")?;
    let retry = add().await;
    assert_eq!(std::fs::read_to_string(marker)?, "mine");
    assert_eq!(retry.expect_err("original refusal"), error);
    assert_eq!(svc.count(), 0);
    Ok(())
}

/// A create is refused because a person's folder is at its path, and the store
/// refuses to delete the row. The next start keeps that folder.
#[tokio::test]
async fn restart_keeps_files_at_the_path_of_an_interrupted_create() -> TestResult {
    let mut lost = Vec::new();
    for kind in ["plain folder", "own repository"] {
        let env = Env::new().await?;
        let project = env.add_project(&env.source("repo", 2)?).await?;
        let db = rusqlite::Connection::open(&env.paths.db)?;
        db.execute_batch(
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON worktrees
             BEGIN SELECT RAISE(ABORT, 'test refused rollback'); END;",
        )?;
        let mut sub = env.subscribe()?;
        let lock = env.kernel.deps.git.lock_repo(&project.mirror_path).await;
        let occupy = async {
            let event = expect(&mut sub, "reserved row", |event| {
                matches!(event, EventBody::WorktreeUpserted(_))
            })
            .await?;
            let EventBody::WorktreeUpserted(row) = &*event else {
                return Err("not a worktree event".into());
            };
            std::fs::create_dir(&row.path)?;
            if kind == "own repository" {
                git(&row.path, &["init", "-q"])?;
            }
            std::fs::write(row.path.join("personal.txt"), "mine")?;
            drop(lock);
            Ok::<_, Box<dyn std::error::Error>>(row.clone())
        };
        let ctx = Env::ctx(None);
        let slug = Slug::parse("reserved");
        let create = env
            .kernel
            .worktrees
            .create(&ctx, project.id, slug, None, None);
        let (refused, row) = tokio::join!(create, occupy);
        let row = row?;
        let error = refused.expect_err("occupied path");
        assert!(error.message.contains("path already exists"), "{error:?}");
        db.execute_batch("DROP TRIGGER refuse_delete")?;
        drop(db);
        let personal = row.path.join("personal.txt");
        assert_eq!(std::fs::read_to_string(&personal)?, "mine");

        let (kernel, _paths, _tmp) = restart(env).await?;
        settled(&kernel, row.id).await?;
        if std::fs::read_to_string(&personal).ok().as_deref() != Some("mine") {
            lost.push(kind);
            continue;
        }
        let state = kernel.worktrees.get(row.id).await?.state;
        let kept = format!("files kept at {}", row.path.display());
        assert!(matches!(state, WorktreeState::Failed { reason } if reason.contains(&kept)));
    }
    assert!(
        lost.is_empty(),
        "files at the path must stay after a restart: {lost:?}"
    );
    Ok(())
}

#[tokio::test]
async fn retried_create_after_a_crash_adopts_the_complete_checkout() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ctx = Env::ctx(Some("crashy"));
    let wt = env
        .kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?
        .worktree;
    rewind_create(&env.kernel, "crashy", &wt).await?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    // The client retries immediately, racing boot recovery.
    let again = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?;
    assert_eq!(again.worktree.id, wt.id, "same worktree, not a duplicate");
    assert_eq!(again.worktree.state, WorktreeState::Ready);
    assert_eq!(kernel.worktrees.count(), 1);
    let dirs = std::fs::read_dir(wt.path.parent().expect("parent"))?.count();
    assert_eq!(dirs, 1, "one checkout on disk");
    Ok(())
}

/// The daemon ended while Git still filled the folder of a new worktree.
#[tokio::test]
async fn restart_does_not_call_a_half_filled_checkout_ready() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ctx = Env::ctx(Some("cut"));
    let service = &env.kernel.worktrees;
    let create = service.create(&ctx, project.id, None, None, None);
    let wt = create.await?.worktree;
    rewind_create(&env.kernel, "cut", &wt).await?;
    // What Git leaves when it is killed at this point.
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    std::fs::remove_file(admin.join("index"))?;
    std::fs::write(admin.join("locked"), "initializing")?;
    std::fs::rename(wt.path.join("README"), wt.path.join("other"))?;
    // Here only Git's own lock is left: the index says that the folder is full.
    let ctx = Env::ctx(Some("full"));
    let create = service.create(&ctx, project.id, None, None, None);
    let full = create.await?.worktree;
    rewind_create(&env.kernel, "full", &full).await?;
    let lock = PathBuf::from(git(&full.path, &["rev-parse", "--absolute-git-dir"])?);
    std::fs::write(lock.join("locked"), "initializing")?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    settled(&kernel, full.id).await?;
    let state = kernel.worktrees.get(full.id).await?.state;
    assert_eq!(state, WorktreeState::Ready);
    settled(&kernel, wt.id).await?;
    assert!(wt.path.join("other").exists());
    let state = kernel.worktrees.get(wt.id).await?.state;
    let kept = format!("files kept at {}", wt.path.display());
    assert!(
        matches!(&state, WorktreeState::Failed { reason } if reason.contains(&kept)),
        "{state:?}"
    );
    kernel.worktrees.remove(wt.id, true).await?;
    assert!(!wt.path.exists());
    // The next create takes the name and the branch again.
    let ctx = Env::ctx(None);
    let create = kernel
        .worktrees
        .create(&ctx, project.id, Some(wt.slug), None, Some(wt.branch));
    let again = create.await?.worktree;
    assert_eq!(again.state, WorktreeState::Ready);
    assert!(again.path.join("README").exists());
    Ok(())
}

#[tokio::test]
async fn retried_create_after_a_crash_without_a_checkout_creates_afresh() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let ctx = Env::ctx(Some("ghosty"));
    let wt = env
        .kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?
        .worktree;
    rewind_create(&env.kernel, "ghosty", &wt).await?;
    let admin = git(&wt.path, &["rev-parse", "--absolute-git-dir"])?;
    std::fs::remove_dir_all(&wt.path)?;
    let service = &env.kernel.worktrees;
    let locked = service
        .create(&Env::ctx(Some("locked")), project.id, None, None, None)
        .await?
        .worktree;
    rewind_create(&env.kernel, "locked", &locked).await?;
    let kept = PathBuf::from(git(&locked.path, &["rev-parse", "--absolute-git-dir"])?);
    // A relative link here, an absolute one above: the start keeps both.
    let up = locked.path.strip_prefix(&env.paths.home)?;
    let link = format!("../../../../{}/.git\n", up.display());
    std::fs::write(kept.join("gitdir"), &link)?;
    std::fs::write(kept.join("locked"), "initializing")?;
    std::fs::remove_dir_all(&locked.path)?;
    let other = env.create_wt(project.id).await?.worktree.path;
    std::fs::write(other.join("README"), "staged")?;
    git(&other, &["add", "README"])?;
    std::fs::rename(&other, other.with_extension("offline"))?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    let again = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?;
    assert_ne!(again.worktree.id, wt.id);
    assert_eq!(again.worktree.state, WorktreeState::Ready);
    assert!(again.worktree.path.join("README").exists());
    for row in [&wt, &locked] {
        settled(&kernel, row.id).await?;
        let state = kernel.worktrees.get(row.id).await?.state;
        let named = format!("registration kept for {}", row.path.display());
        assert!(matches!(state, WorktreeState::Failed { reason } if reason.contains(&named)));
    }
    // A second retry is now served from the ledger.
    let third = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?;
    assert_eq!(third.worktree.id, again.worktree.id);
    let slug = Slug::parse("flush");
    kernel
        .worktrees
        .create(&Env::ctx(None), project.id, slug, None, None)
        .await?;
    assert!(Path::new(&admin).join("index").is_file());
    assert!(kept.join("index").is_file());
    assert_eq!(std::fs::read_to_string(kept.join("gitdir"))?, link);
    std::fs::rename(other.with_extension("offline"), &other)?;
    assert_eq!(git(&other, &["show", ":README"])?, "staged");
    Ok(())
}

// #5: status snapshot --------------------------------------------------------------

#[tokio::test]
async fn restart_adopts_the_snapshot_and_rescans_only_changed_worktrees() -> TestResult {
    const COUNT: usize = 8;
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 4)?).await?;
    let mut wts = Vec::new();
    for _ in 0..COUNT {
        wts.push(env.create_wt(project.id).await?.worktree);
    }
    std::fs::write(wts[0].path.join("untracked.txt"), "u")?;
    // Fingerprints are only trusted once their files are older than the scan.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let ids: Vec<_> = wts.iter().map(|w| w.id).collect();
    env.kernel.worktrees.refresh(ids.clone()).await?;
    eventually("rescanned", || async {
        env.kernel
            .worktrees
            .status(wts[0].id)
            .is_some_and(|s| s.untracked == 1)
            && ids.iter().all(|id| {
                env.kernel
                    .worktrees
                    .status(*id)
                    .and_then(|s| s.observed_at)
                    .is_some_and(|t| t.since(fleet_core::Timestamp(0)) > Duration::ZERO)
            })
    })
    .await?;
    // The debounced writer saves every worktree with a fingerprint.
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually("snapshot saved", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == COUNT))
    })
    .await?;
    let before: Vec<_> = ids
        .iter()
        .map(|id| env.kernel.worktrees.status(*id).expect("status"))
        .collect();

    // While the daemon is down one worktree changes (its index moves).
    let kernel_down = Arc::clone(&env.kernel);
    kernel_down.shutdown().await;
    drop(kernel_down);
    std::fs::write(wts[1].path.join("staged.txt"), "s")?;
    git(&wts[1].path, &["add", "staged.txt"])?;
    let (kernel, _paths, _tmp, log) = restart_logged(env).await?;

    eventually("changed worktree rescanned", || async {
        kernel
            .worktrees
            .status(wts[1].id)
            .is_some_and(|s| s.staged == 1)
    })
    .await?;
    // A cold repository may need a plain ref walk before the exact selected
    // ref can be used in the ahead-behind atom. Only the changed worktree is
    // scanned (its status and its uncommitted diff: the committed part is
    // the saved cache, HEAD did not move); the other seven are adopted
    // without status or diff processes.
    let calls = log.settled("for-each-ref").await?;
    assert!(
        (1..=2).contains(calls.get("for-each-ref").unwrap_or(&0))
            && calls.get("status") == Some(&1)
            && calls.get("diff") == Some(&1)
            && calls.len() == 3,
        "only the changed worktree is scanned, with a repository-wide ref read:\n{}",
        log.raw()
    );
    assert_eq!(
        log.dirs_of("status").keys().collect::<Vec<_>>(),
        vec![&wts[1].path],
        "{}",
        log.raw()
    );
    for (i, id) in ids.iter().enumerate() {
        let now = kernel.worktrees.status(*id).expect("status after restart");
        if i != 1 {
            assert!(
                same_status(&before[i], &now),
                "{i}: {:?} vs {now:?}",
                before[i]
            );
        }
    }
    assert_eq!(
        kernel.worktrees.status(wts[0].id).map(|s| s.untracked),
        Some(1)
    );
    Ok(())
}

/// Statuses are adopted from the snapshot before the mirror watcher is up
/// again. A change made in between is caught when the fingerprints are read
/// again once the watchers run, so it is reported without waiting for the
/// next refresh. (Here the watcher takes four seconds to come up, longer than
/// the daemon waits for it, and nothing ever reports the change to it.)
#[tokio::test]
async fn a_change_right_after_a_restart_is_reported_for_owned_worktrees() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 4)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    // Fingerprints are only trusted once their files are older than the scan.
    tokio::time::sleep(Duration::from_millis(400)).await;
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually("snapshot saved", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == 1))
    })
    .await?;

    fake(&env.paths).set_start_delay(Duration::from_secs(4));
    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("status adopted", || async {
        kernel.worktrees.status(wt.id).is_some()
    })
    .await?;
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    std::fs::write(wt.path.join("staged.txt"), "s")?;
    git(&wt.path, &["add", "staged.txt"])?;
    expect(
        &mut sub,
        "staged right after the restart",
        is_status_for(wt.id, |s| s.staged == 1),
    )
    .await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn restart_indexes_good_worktrees_beside_fifo_and_oversized_gitdirs() -> TestResult {
    use fleet_daemon::server::{Server, ServerOptions};
    use rustix::fs::{Mode, OFlags};
    use tokio::time::timeout;

    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let good = env.create_wt(project.id).await?.worktree;
    let bad = env.create_wt(project.id).await?.worktree;
    let admin = PathBuf::from(git(&bad.path, &["rev-parse", "--absolute-git-dir"])?);
    let stale = project.mirror_path.join("worktrees/stale");
    std::fs::create_dir(&stale)?;
    std::fs::rename(admin.join("gitdir"), stale.join("gitdir"))?;
    let oversized = format!("{}/.git\n{}", bad.path.display(), "\n".repeat(32768));
    std::fs::write(admin.join("gitdir"), oversized)?;
    let extra = project.mirror_path.join("worktrees/extra");
    std::fs::create_dir(&extra)?;
    let fifo = extra.join("gitdir");
    assert!(Command::new("mkfifo").arg(&fifo).status()?.success());

    let (kernel, paths, _tmp) = restart(env).await?;
    let server = Server::bind(kernel.clone(), ServerOptions::default()).await?;
    let stop = server.stop_token();
    let serving = tokio::spawn(server.run());
    let probe = async {
        let client = fleet_client::Client::connect_with(
            &fleet_client::Paths::new(&paths.home),
            &fleet_client::ConnectOptions::default(),
        )
        .await?;
        client.ping().await?;
        let indexed = kernel.worktrees.indexed_admin(good.id).await?;
        let usable = kernel.worktrees.observe_checkout(good.id, || {}).await;
        let refused = kernel.worktrees.indexed_admin(bad.id).await?;
        let fifo = fleet_git::worktree::path_for_admin(&project.mirror_path, "extra").await;
        Ok::<_, Box<dyn std::error::Error>>((indexed, usable, refused, fifo))
    };
    let result = timeout(WAIT, probe).await;
    if !matches!(result, Ok(Ok(_))) {
        drop(rustix::fs::open(
            &fifo,
            OFlags::RDWR | OFlags::NONBLOCK,
            Mode::empty(),
        ));
    }
    stop.cancel();
    timeout(WAIT, serving).await???;
    let (indexed, usable, refused, fifo) = result.expect("worktree index waited on a FIFO")?;
    assert!(indexed.is_some() && usable);
    assert!(fifo.is_err());
    assert_eq!(refused, None);
    Ok(())
}

#[tokio::test]
async fn restart_indexes_only_verified_ready_registrations_from_a_partial_listing() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let other = env.create_wt(project.id).await?.worktree;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let sibling = PathBuf::from(git(&other.path, &["rev-parse", "--absolute-git-dir"])?);
    let stale = project.mirror_path.join("worktrees/stale");
    std::fs::create_dir(&stale)?;
    std::fs::rename(admin.join("gitdir"), stale.join("gitdir"))?;
    std::fs::create_dir(admin.join("gitdir"))?;

    let (kernel, paths, _tmp) = restart(env).await?;
    let service = &kernel.worktrees;
    tokio::time::pause();
    let name = service.indexed_admin(other.id).await?;
    assert_eq!(name.as_deref(), sibling.file_name().unwrap().to_str());
    assert_eq!(service.indexed_admin(wt.id).await?, None);
    assert_eq!(service.get(wt.id).await?.state, WorktreeState::Ready);

    let started = Instant::now();
    while service.status(wt.id).is_none() {
        assert!(started.elapsed() < WAIT, "initial scan");
        tokio::task::yield_now().await;
    }
    std::fs::rename(admin.join("gitdir"), paths.home.join("blocked"))?;
    std::fs::rename(stale.join("gitdir"), admin.join("gitdir"))?;
    let mut pass = std::pin::pin!(service.catch_up_project(project.id));
    while futures::poll!(&mut pass).is_pending() {
        assert!(started.elapsed() < WAIT, "project catch-up");
        tokio::task::yield_now().await;
    }
    assert!(service.indexed_admin(wt.id).await?.is_some());
    assert!(service.observe_checkout(wt.id, || {}).await);
    Ok(())
}

// Rewrites the Unix /bin/sh GitLog wrapper to swap gitdir during worktree add.
#[cfg(unix)]
#[tokio::test]
async fn creation_retries_an_unreadable_registration() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let (kernel, paths, _tmp, log) = restart_logged(env).await?;
    let admin = project.mirror_path.join("worktrees/retry");
    let script = std::fs::read_to_string(&log.wrapper)?;
    let (setup, git) = script.split_once("exec ").expect("git wrapper");
    let wrapper = format!(
        "{setup}set -e\n{git}case \" $* \" in *' worktree add '*)\n\
         cd '{}' && mv gitdir saved && mkdir gitdir;;\nesac\n",
        admin.display()
    );
    std::fs::write(&log.wrapper, wrapper)?;
    let service = &kernel.worktrees;
    let ctx = Env::ctx(None);
    let create = service.create(&ctx, project.id, Slug::parse("retry"), None, None);
    let row = create.await?.worktree;
    assert_eq!(row.state, WorktreeState::Ready);
    assert_eq!(service.indexed_admin(row.id).await?, None);
    assert!(fake(&paths).delivered(&project.mirror_path));
    std::fs::rename(admin.join("gitdir"), paths.home.join("blocked"))?;
    std::fs::rename(admin.join("saved"), admin.join("gitdir"))?;
    service.wait_for_status_idle().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    let started = Instant::now();
    while service.indexed_admin(row.id).await?.is_none() {
        assert!(started.elapsed().as_secs() < 10, "creation retry");
        tokio::task::yield_now().await;
    }
    assert!(service.observe_checkout(row.id, || {}).await);
    Ok(())
}

#[tokio::test]
async fn boot_retries_unreadable_owned_registrations() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let first = env.create_wt(project.id).await?.worktree;
    let second = env.create_wt(project.id).await?.worktree;
    let hide = |row: &Worktree| -> TestResult<PathBuf> {
        let admin = PathBuf::from(git(&row.path, &["rev-parse", "--absolute-git-dir"])?);
        std::fs::rename(admin.join("gitdir"), admin.join("saved"))?;
        Ok(admin)
    };
    let admins = [hide(&first)?, hide(&second)?];
    let (kernel, paths, _tmp) = restart(env).await?;
    tokio::time::pause();
    let service = &kernel.worktrees;
    let started = Instant::now();
    while service.status(first.id).is_none() || service.status(second.id).is_none() {
        assert!(started.elapsed() < WAIT, "initial scans");
        tokio::task::yield_now().await;
    }
    let mut idle = std::pin::pin!(service.wait_for_status_idle());
    while futures::poll!(&mut idle).is_pending() {
        assert!(started.elapsed() < WAIT, "startup scans idle");
        tokio::task::yield_now().await;
    }
    assert!(fake(&paths).delivered(&project.mirror_path));
    for (admin, row, seconds) in [(&admins[0], first, 6), (&admins[1], second, 25)] {
        assert!(!service.observe_checkout(row.id, || {}).await);
        std::fs::rename(admin.join("saved"), admin.join("gitdir"))?;
        assert_eq!(service.indexed_admin(row.id).await?, None);
        std::fs::write(row.path.join("staged.txt"), "s")?;
        git(&row.path, &["add", "staged.txt"])?;
        assert_eq!(service.status(row.id).unwrap().staged, 0);
        tokio::time::advance(Duration::from_secs(seconds)).await;
        let started = Instant::now();
        while !service.observe_checkout(row.id, || {}).await {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "retry {seconds}"
            );
            tokio::task::yield_now().await;
        }
        while service.status(row.id).is_none_or(|s| s.staged != 1) {
            assert!(started.elapsed() < WAIT, "retry did not find staged file");
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn catch_up_restores_only_verified_owned_registrations() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 4)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let other = env.create_wt(project.id).await?.worktree;
    let second = env.add_project(&env.source("second", 4)?).await?;
    let foreign = env.create_wt(second.id).await?.worktree;
    let admin = PathBuf::from(git(&wt.path, &["rev-parse", "--absolute-git-dir"])?);
    let name = admin.file_name().expect("admin name").to_string_lossy();
    let backlink = admin.join("gitdir");
    let saved = admin.join("saved");
    std::fs::rename(&backlink, &saved)?;
    std::fs::create_dir(&backlink)?;
    assert!(
        fleet_git::worktree::list_admin_dirs(&project.mirror_path)
            .await
            .is_err()
    );
    let (kernel, paths, _tmp) = restart(env).await?;
    let service = &kernel.worktrees;
    eventually("initial scan", || async {
        service.status(other.id).is_some()
    })
    .await?;
    assert!(service.observe_checkout(other.id, || {}).await);
    service.change_admin(other.id, None);
    service.catch_up_project(project.id).await;
    assert!(service.observe_checkout(other.id, || {}).await);
    assert_eq!(service.indexed_admin(wt.id).await?, None);
    assert_eq!(service.get(wt.id).await?.state, WorktreeState::Ready);

    let dotgit = wt.path.join(".git");
    let forward = std::fs::read(&dotgit)?;
    std::fs::write(&dotgit, std::fs::read(foreign.path.join(".git"))?)?;
    std::fs::rename(&backlink, paths.home.join("blocked"))?;
    std::fs::rename(&saved, &backlink)?;
    service.catch_up_project(project.id).await;
    assert_eq!(service.indexed_admin(wt.id).await?, None);

    std::fs::rename(&backlink, &saved)?;
    std::fs::write(&dotgit, forward)?;
    service.catch_up_project(project.id).await;
    assert_eq!(service.indexed_admin(wt.id).await?, None);

    std::fs::write(&backlink, format!("{}/README\n", wt.path.display()))?;
    service.catch_up_project(project.id).await;
    assert_eq!(service.indexed_admin(wt.id).await?, None);

    std::fs::write(&backlink, format!("{}/.git\n", other.path.display()))?;
    service.catch_up_project(project.id).await;
    assert_eq!(service.indexed_admin(wt.id).await?, None);

    service.change_admin(other.id, Some(&name));
    std::fs::rename(saved, &backlink)?;
    service.catch_up_project(project.id).await;
    assert_eq!(service.indexed_admin(wt.id).await?, None);
    service.change_admin(other.id, None);
    // A pass leaves out a row that changes meanwhile. A late scan does that here:
    // it finds the branch of `wt` again, after one that saw the other `.git`.
    eventually("both registrations are restored", || async {
        service.catch_up_project(project.id).await;
        service.observe_checkout(wt.id, || {}).await
            && service.observe_checkout(other.id, || {}).await
    })
    .await?;
    Ok(())
}

/// A mirror watcher whose start-up probe gave up (three dead streams, or
/// nothing heard in the time allowed) is a watcher that may be dead, and nothing
/// would ever rescan the mirror. The daemon re-reads its worktrees' fingerprints
/// (stats only) on a schedule until the stream is known to deliver.
#[tokio::test]
async fn a_mirror_whose_stream_is_not_proven_is_swept() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 4)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    tokio::time::sleep(Duration::from_millis(400)).await;
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually("snapshot saved", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == 1))
    })
    .await?;

    let other = env.create_wt(project.id).await?.worktree;
    let admin = PathBuf::from(git(&other.path, &["rev-parse", "--absolute-git-dir"])?);
    let backlink = admin.join("gitdir");
    let saved = admin.join("saved");
    // The stream is up, but nothing proved it: it never delivers here.
    fake(&env.paths).set_dead(true);
    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("status adopted", || async {
        kernel.worktrees.status(wt.id).is_some()
    })
    .await?;
    // Boot's own re-read is long over before the change is made.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    std::fs::write(wt.path.join("staged.txt"), "s")?;
    git(&wt.path, &["add", "staged.txt"])?;
    expect(
        &mut sub,
        "staged, found by the sweep of an unproven mirror",
        is_status_for(wt.id, |s| s.staged == 1),
    )
    .await?;
    assert!(kernel.worktrees.observe_checkout(other.id, || {}).await);
    std::fs::rename(&backlink, &saved)?;
    kernel.worktrees.change_admin(other.id, None);
    assert!(!kernel.worktrees.observe_checkout(other.id, || {}).await);
    std::fs::rename(saved, backlink)?;
    eventually("sweep restores the registration", || async {
        kernel.worktrees.observe_checkout(other.id, || {}).await
    })
    .await?;
    Ok(())
}

/// Boot starts every project's watcher together, behind one deadline, not one
/// after another: setting up an OS watch took seconds under load, and with
/// hundreds of projects waiting for each in turn would hold boot for minutes.
#[tokio::test]
async fn boot_with_many_projects_starts_their_watchers_concurrently() -> TestResult {
    const PROJECTS: usize = 12;
    let env = Env::new().await?;
    let mut wts = Vec::new();
    for i in 0..PROJECTS {
        let project = env
            .add_project(&env.source(&format!("repo{i}"), 2)?)
            .await?;
        wts.push(env.create_wt(project.id).await?.worktree);
    }
    let paths = env.paths.clone();
    env.kernel.shutdown().await;
    let Env {
        _tmp: tmp, kernel, ..
    } = env;
    drop(kernel);

    // Each watcher takes 1.5 s to set up. One after another that is 18 s of
    // boot; together (eight at a time, behind one 2 s deadline) it is two
    // rounds.
    let source = fake(&paths);
    let started_before = source.started();
    source.set_start_delay(Duration::from_millis(1500));
    let began = Instant::now();
    let kernel = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    eventually("every status adopted", || async {
        wts.iter().all(|w| kernel.worktrees.status(w.id).is_some())
    })
    .await?;
    let booted = began.elapsed();
    eventually("every watcher started", || async {
        source.started() - started_before >= PROJECTS
    })
    .await?;
    assert!(
        source.peak_concurrent_starts() >= 4,
        "watchers were started one at a time: at most {} at once",
        source.peak_concurrent_starts()
    );
    assert!(
        source.peak_concurrent_starts() <= 8,
        "more than eight watchers were being set up at once: {}",
        source.peak_concurrent_starts()
    );
    assert!(
        booted < Duration::from_secs(PROJECTS as u64 * 3 / 2),
        "boot took {booted:?}: it waited for the watchers one by one"
    );
    drop(tmp);
    Ok(())
}

/// The directories a watcher's start-up probe uses live under `run/`; one
/// left by a project that no longer exists (removed while the daemon was down)
/// is swept at boot, and a live project's is left alone.
#[tokio::test]
async fn boot_sweeps_control_dirs_of_projects_that_no_longer_exist() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    env.create_wt(project.id).await?;
    let probes = env.paths.run_dir.join("watch-probe");
    let live = probes.join(project.id.to_string());
    let stale = probes.join("a-project-that-was-removed");
    std::fs::create_dir_all(&live)?;
    std::fs::create_dir_all(stale.join("inner"))?;
    std::fs::write(stale.join(".fleet-probe-old-0"), b"")?;

    let (_kernel, _paths, _tmp) = restart(env).await?;
    eventually("the stale control dir swept", || async { !stale.exists() }).await?;
    assert!(live.is_dir(), "a live project's control dir is kept");
    Ok(())
}

/// A create while boot is still starting hundreds of watchers does not queue
/// behind them for a slot: interactive starts have slots of their own, so more
/// than boot's eight can be in progress when a user asks for one.
#[tokio::test]
async fn a_create_during_boot_does_not_wait_for_boots_watcher_slots() -> TestResult {
    const PROJECTS: usize = 20;
    let env = Env::new().await?;
    for i in 0..PROJECTS {
        let project = env
            .add_project(&env.source(&format!("repo{i}"), 2)?)
            .await?;
        env.create_wt(project.id).await?;
    }
    let fresh = env.source("fresh", 2)?;
    let paths = env.paths.clone();
    env.kernel.shutdown().await;
    let Env {
        _tmp: tmp, kernel, ..
    } = env;
    drop(kernel);

    // Boot starts its watchers eight at a time. Its first eight are held for
    // 10 s; once all eight are in progress, the rest start at once. The create's
    // watcher must then start while boot's eight still hold their slots. The
    // test waits for that state rather than racing a short start delay.
    let source = fake(&paths);
    let started_before = source.started();
    source.set_start_delay(Duration::from_secs(10));
    let kernel = open(
        &paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    eventually("boot's eight starts in progress", || async {
        source.peak_concurrent_starts() >= 8
    })
    .await?;
    source.set_start_delay(Duration::ZERO);
    let ctx = Env::ctx(None);
    let project = kernel
        .projects
        .add(&ctx, None, ProjectSource::Local { path: fresh }, None)
        .await?;
    kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?;
    eventually("every watcher started", || async {
        source.started() - started_before > PROJECTS
    })
    .await?;
    assert!(
        source.peak_concurrent_starts() > 8,
        "the create's watcher waited for boot's slots: at most {} at once",
        source.peak_concurrent_starts()
    );
    drop(tmp);
    Ok(())
}

#[tokio::test]
async fn a_stale_or_unreadable_snapshot_means_a_full_rescan() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    // A real snapshot, with a fingerprint, must exist and be written out
    // before it is replaced: otherwise the writer's pending save, or the
    // final one on shutdown, can put a good snapshot back over the garbage
    // (and a status scanned within 100 ms of the worktree's creation has no
    // fingerprint to save at all, so there would be nothing to spoil). The
    // pause makes the fingerprint trustworthy, as in the other snapshot tests.
    tokio::time::sleep(Duration::from_millis(400)).await;
    env.kernel.worktrees.refresh(vec![wt.id]).await?;
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually("snapshot saved", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == 1))
    })
    .await?;
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::PutKv {
            key,
            value: b"garbage".to_vec(),
        })
        .await?;
    std::fs::write(wt.path.join("later.txt"), "l")?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("rescanned", || async {
        kernel
            .worktrees
            .status(wt.id)
            .is_some_and(|s| s.untracked == 1)
    })
    .await
}

// #6: local commits do not cause mirror-wide tracking refreshes ---------------------

#[tokio::test]
async fn a_local_commit_costs_one_status_and_no_tracking_scan() -> TestResult {
    // Every git call of the daemon is logged with where it ran, so the test
    // can say *which* calls an event caused, not only how many.
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let a = env.create_wt(project.id).await?.worktree;
    let b = env.create_wt(project.id).await?.worktree;
    let mut sub = env.subscribe()?;
    eventually("statuses settled", || async {
        env.kernel.worktrees.count() == 2
            && env.kernel.deps.git.stats().in_flight == 0
            && env.kernel.worktrees.status(a.id).is_some()
            && env.kernel.worktrees.status(b.id).is_some()
    })
    .await?;
    git_is_quiet(&log, &env.kernel).await?;
    let before = log.entries().len();

    // The watcher reports the committing worktree, as it does for a commit:
    // its status and committed diff are refreshed and nothing else is touched.
    std::fs::write(a.path.join("c.txt"), "c")?;
    git(&a.path, &["add", "c.txt"])?;
    git(&a.path, &["commit", "-q", "-m", "c"])?;
    report(&env.paths, &a.path).await?;
    expect(&mut sub, "ahead=1", is_status_for(a.id, |s| s.ahead == 1)).await?;
    git_is_quiet(&log, &env.kernel).await?;
    assert_eq!(
        log.entries().split_off(before),
        vec![
            (a.path.clone(), "status".to_owned()),
            (a.path.clone(), "diff".to_owned())
        ],
        "one commit costs one scan of its own worktree, and no tracking scan"
    );

    // A remote ref moving is the other way round: one read of every branch's
    // tracking for the whole mirror, and no worktree is scanned.
    let before = log.entries().len();
    fake(&env.paths).refs_changed(&project.mirror_path).await;
    // Nothing to wait for in the status (it does not change); wait for the call.
    let deadline = Instant::now() + WAIT;
    while log.entries().len() == before {
        assert!(
            Instant::now() < deadline,
            "no tracking read:\n{}",
            log.raw()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    git_is_quiet(&log, &env.kernel).await?;
    let caused: Vec<_> = log
        .entries()
        .split_off(before)
        .into_iter()
        .map(|(_, n)| n)
        .collect();
    assert_eq!(caused, vec!["for-each-ref".to_owned()]);
    Ok(())
}

// #17: Failed worktrees, reattaching branches, fetch freshness -----------------------

#[tokio::test]
async fn removing_a_failed_worktree_clears_its_directory_and_frees_the_slug() -> TestResult {
    let env = Env::new().await?;
    let source = env.source("repo", 2)?;
    let project = env.add_project(&source).await?;
    let keep = env.create_wt(project.id).await?.worktree;
    let dir = keep.path.parent().expect("parent").to_owned();
    let failed = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("broken").expect("slug"),
        branch: "fleet/broken".into(),
        path: dir.join("broken"),
        state: WorktreeState::Failed {
            reason: "disk full".into(),
        },
        ..keep.clone()
    };
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertWorktree(failed.clone()))
        .await?;
    let (kernel, paths, _tmp) = restart(env).await?;
    let ctx = Env::ctx(None);
    let create = |slug| {
        kernel
            .worktrees
            .create(&ctx, project.id, Some(slug), None, None)
    };

    // The row alone reserves the slug, even after checkout cleanup.
    let blocked = create(failed.slug.clone()).await.expect_err("retained row");
    assert_eq!(blocked.code, ErrorCode::Conflict);
    assert!(blocked.message.contains("failed worktree"));
    assert!(blocked.message.contains(failed.slug.as_str()));
    assert!(blocked.message.contains("retry with another slug"));
    let remove = format!("fleet wt rm {}", failed.id);
    assert!(blocked.message.contains(&remove));
    assert_eq!(kernel.worktrees.get(failed.id).await?, failed);

    let occupied = create(keep.slug).await.expect_err("healthy checkout");
    assert_eq!(occupied.code, ErrorCode::Conflict);
    assert_eq!(
        occupied.message,
        format!("path already exists: {}", keep.path.display())
    );

    // A healthy attached row also reserves a slug without occupying its owned path.
    let attached = kernel
        .worktrees
        .attach(&ctx, project.id, source, Slug::parse("healthy"))
        .await?
        .worktree;
    let healthy = create(attached.slug).await.expect_err("healthy row");
    assert_eq!(healthy.code, ErrorCode::Conflict);
    assert_eq!(
        healthy.message,
        format!(
            "worktree healthy already exists in project {}",
            project.slug
        )
    );

    // Without a readable status, anything at the path needs force: a link that
    // leads nowhere, an empty directory, leftovers.
    let refused = || async {
        let removed = kernel.worktrees.remove(failed.id, false).await;
        let err = removed.expect_err("the path is occupied");
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(err.message.contains("or let the person decide"));
        assert!(std::fs::symlink_metadata(&failed.path).is_ok());
    };
    crate::dangling_dir_link(&failed.path)?;
    refused().await;
    crate::unlink_dir(&failed.path)?;
    std::fs::write(&failed.path, "a file at the checkout path")?;
    refused().await;
    std::fs::remove_file(&failed.path)?;
    std::fs::create_dir(&failed.path)?;
    refused().await;
    std::fs::create_dir_all(failed.path.join("sub"))?;
    std::fs::write(failed.path.join("sub/leftover.txt"), "x")?;
    let leftovers = create(failed.slug.clone()).await.expect_err("leftovers");
    assert_eq!(leftovers, blocked);
    refused().await;
    assert!(failed.path.join("sub/leftover.txt").exists());
    kernel.worktrees.remove(failed.id, true).await?;
    assert!(!failed.path.exists(), "leftovers moved to the trash");
    eventually("trash reaped", || async { dir_is_empty(&paths.trash) }).await?;
    let again = create(failed.slug).await?;
    assert_eq!(again.worktree.path, failed.path);
    assert!(again.worktree.path.join("README").exists());
    Ok(())
}

#[tokio::test]
async fn removing_a_failed_worktree_never_deletes_directories_it_does_not_own() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let keep = env.create_wt(project.id).await?.worktree;
    let elsewhere = env.root.join("precious");
    std::fs::create_dir_all(&elsewhere)?;
    std::fs::write(elsewhere.join("f"), "x")?;
    let failed = fleet_core::model::Worktree {
        id: WorktreeId::new(),
        slug: Slug::parse("odd").expect("slug"),
        branch: "fleet/odd".into(),
        path: elsewhere.clone(),
        state: WorktreeState::Failed { reason: "x".into() },
        ..keep.clone()
    };
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertWorktree(failed.clone()))
        .await?;
    let (kernel, _paths, _tmp) = restart(env).await?;
    kernel.worktrees.remove(failed.id, false).await?;
    assert!(elsewhere.join("f").exists(), "foreign directory untouched");
    Ok(())
}

#[tokio::test]
async fn an_existing_branch_without_a_checkout_is_reattached() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env
        .kernel
        .worktrees
        .create(&Env::ctx(None), project.id, Slug::parse("foo"), None, None)
        .await?
        .worktree;
    std::fs::write(wt.path.join("work.txt"), "kept")?;
    git(&wt.path, &["add", "work.txt"])?;
    git(&wt.path, &["commit", "-q", "-m", "work"])?;
    env.kernel.worktrees.remove(wt.id, false).await?;

    // `rm foo` then `new foo`: the branch (and its commit) is still there,
    // and the removal's prune is still pending -- reattaching flushes it.
    let again = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("foo"),
            None,
            Some(wt.branch.clone()),
        )
        .await?
        .worktree;
    assert_eq!(again.branch, wt.branch);
    assert_eq!(again.state, WorktreeState::Ready);
    assert_eq!(
        std::fs::read_to_string(again.path.join("work.txt"))?,
        "kept"
    );
    assert_eq!(
        git(&again.path, &["rev-parse", "--abbrev-ref", "HEAD"])?,
        wt.branch.as_str()
    );

    // Checked out elsewhere: still a conflict, and nothing is left behind.
    let dup = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("bar"),
            None,
            Some(wt.branch.clone()),
        )
        .await;
    assert_eq!(code(dup), ErrorCode::Conflict);
    // A base only makes sense for a new branch.
    env.kernel.worktrees.remove(again.id, false).await?;
    let with_base = env
        .kernel
        .worktrees
        .create(
            &Env::ctx(None),
            project.id,
            Slug::parse("baz"),
            Some("main".into()),
            Some(wt.branch.clone()),
        )
        .await;
    assert_eq!(code(with_base), ErrorCode::InvalidRequest);
    assert_eq!(
        env.kernel.worktrees.count(),
        0,
        "failed requests leave no rows"
    );
    Ok(())
}

/// Only a person gets the Git command for Fleet's own copy.
#[tokio::test]
async fn refused_reattach_tells_an_agent_to_ask_the_person() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    std::fs::write(wt.path.join("README"), "mine")?;
    git(&wt.path, &["add", "README"])?;
    std::fs::rename(&wt.path, wt.path.with_extension("held"))?;
    let person = |kind| client_ctx(kind, "fleet", "1");
    for (ctx, command) in [
        (Env::ctx(None), false),
        (person(ClientKind::Cli), true),
        (person(ClientKind::McpStdio), false),
        (person(ClientKind::Other), false),
    ] {
        let branch = Some(wt.branch.clone());
        let svc = &env.kernel.worktrees;
        let refused = svc.create(&ctx, project.id, None, None, branch).await;
        let error = refused.expect_err("the staged version must stay");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert!(error.message.contains(&crate::git_path(&wt.path)));
        assert_eq!(error.message.contains("git --git-dir="), command);
        assert_eq!(error.message.contains("Ask the person"), !command);
    }
    Ok(())
}

#[tokio::test]
async fn fetch_freshness_is_persisted_updated_and_removed_with_the_project() -> TestResult {
    let env = Env::with_config(DaemonConfig {
        fetch_interval: Duration::from_millis(300),
        ..DaemonConfig::default()
    })
    .await?;
    let src = env.source("repo", 1)?;
    let project = env.add_project(&src).await?;
    let key = format!("project.fetch.v1.{}", project.id);
    let last_ok = |bytes: Vec<u8>| -> i64 {
        serde_json::from_slice::<serde_json::Value>(&bytes)
            .map_or(0, |v| v["last_ok"].as_i64().unwrap_or(0))
    };
    let first = last_ok(
        kv_get(&env.kernel, key.clone())
            .await?
            .ok_or("no freshness after add")?,
    );
    assert!(first > 0);
    eventually("freshness advances with fetches", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .is_some_and(|b| last_ok(b) > first)
    })
    .await?;
    env.kernel.projects.remove(project.id).await?;
    assert!(kv_get(&env.kernel, key).await?.is_none());
    Ok(())
}

// #18 -----------------------------------------------------------------------------

#[tokio::test]
async fn both_services_share_one_reaper() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 2)?).await?;
    let wt = env.create_wt(project.id).await?.worktree;
    let shared = fleet_git::Reaper::shared(&env.paths.trash, 2);
    env.kernel.worktrees.remove(wt.id, false).await?;
    eventually("worktree trash reaped", || async {
        shared.stats().deleted_total >= 1
    })
    .await?;
    let after_worktree = shared.stats().deleted_total;
    env.kernel.projects.remove(project.id).await?;
    eventually("mirror trash reaped", || async {
        shared.stats().deleted_total > after_worktree
    })
    .await
}

#[tokio::test]
async fn project_removal_racing_creates_ends_cleanly() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 1)?;
    for round in 0..6 {
        let project = env.add_project(&src).await?;
        let (created, removed) = tokio::join!(env.create_wt(project.id), async {
            tokio::time::sleep(Duration::from_millis(5 * round)).await;
            env.kernel.projects.remove(project.id).await
        });
        match (created, removed) {
            // Create won: the project still has its worktree.
            (Ok(wt), Err(e)) => {
                assert_eq!(e.code, ErrorCode::Conflict, "{e:?}");
                env.kernel.worktrees.remove(wt.worktree.id, true).await?;
                env.kernel.projects.remove(project.id).await?;
            }
            // Remove won: create is told the project is gone -- not a slug
            // conflict.
            (Err(e), Ok(())) => assert_eq!(e.code, ErrorCode::NotFound, "{e:?}"),
            (Ok(wt), Ok(())) => panic!("removed a project with a live worktree {wt:?}"),
            (Err(c), Err(r)) => panic!("both failed: {c:?} / {r:?}"),
        }
        assert!(
            !project.mirror_path.exists(),
            "round {round}: mirror resurrected at {}",
            project.mirror_path.display()
        );
        assert_eq!(env.kernel.worktrees.count(), 0);
    }
    Ok(())
}

// ---- scale (3.5): boot with 1,000 worktrees ---------------------------------------

/// What a daemon start cost.
struct BootCost {
    open: Duration,
    index_ready: Duration,
    all_statuses: Duration,
    git_spawns: u64,
}

async fn measure_boot(paths: &Paths, n: usize) -> TestResult<(Arc<Kernel>, BootCost)> {
    let started = Instant::now();
    let kernel = open(
        paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
    )
    .await?;
    let open_time = started.elapsed();
    let deadline = started + Duration::from_secs(600);
    let mut index_ready = None;
    loop {
        if kernel.worktrees.count() == n as u64 {
            index_ready.get_or_insert_with(|| started.elapsed());
            if kernel.worktrees.status_count() == n {
                break;
            }
        }
        if Instant::now() > deadline {
            return Err("boot did not settle".into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let all_statuses = started.elapsed();
    // Let any trailing work (tracking refresh, queued scans) finish.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let git_spawns = kernel.deps.git.stats().spawned_total;
    Ok((
        kernel,
        BootCost {
            open: open_time,
            index_ready: index_ready.unwrap_or(all_statuses),
            all_statuses,
            git_spawns,
        },
    ))
}

#[tokio::test]
#[ignore = "scale test (minutes): cargo test -p fleet-daemon --test integration -- --ignored --nocapture projects_worktrees::scale_1000"]
async fn scale_1000_boot_with_and_without_the_snapshot() -> TestResult {
    const COUNT: usize = 1_000;
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 100)?).await?;

    let t = Instant::now();
    let results = futures::future::join_all((0..COUNT).map(|_| env.create_wt(project.id))).await;
    let mut ids = Vec::with_capacity(COUNT);
    for r in results {
        ids.push(r?.worktree.id);
    }
    eprintln!("[1000] created in {:?}", t.elapsed());

    let t = Instant::now();
    eventually_long("initial statuses", || async {
        env.kernel.worktrees.status_count() == COUNT
    })
    .await?;
    eprintln!("[1000] initial statuses after +{:?}", t.elapsed());

    // A second pass, once every fingerprint file is old enough to be trusted.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t = Instant::now();
    let refresh_at = fleet_core::Timestamp::now();
    env.kernel.worktrees.refresh(ids.clone()).await?;
    eventually_long("refreshed statuses", || async {
        ids.iter().all(|id| {
            env.kernel
                .worktrees
                .status(*id)
                .and_then(|s| s.observed_at)
                .is_some_and(|at| at >= refresh_at)
        })
    })
    .await?;
    eprintln!("[1000] status storm (refresh all) took {:?}", t.elapsed());
    let key = format!("worktrees.status.v1.{}", project.id);
    eventually_long("snapshot saved", || async {
        kv_get(&env.kernel, key.clone())
            .await
            .ok()
            .flatten()
            .and_then(|v| serde_json::from_slice::<serde_json::Value>(&v).ok())
            .is_some_and(|v| v["entries"].as_array().is_some_and(|e| e.len() == COUNT))
    })
    .await?;
    let snapshot_bytes = kv_get(&env.kernel, key.clone())
        .await?
        .map_or(0, |v| v.len());
    eprintln!("[1000] snapshot row: {snapshot_bytes} bytes");

    // Boot with the snapshot.
    let (first, paths, _tmp) = restart(env).await?;
    first.shutdown().await;
    drop(first);
    let (kernel, with) = measure_boot(&paths, COUNT).await?;
    eprintln!(
        "[1000] boot WITH snapshot: open {:?}, index ready {:?}, all statuses {:?}, git spawns {}",
        with.open, with.index_ready, with.all_statuses, with.git_spawns
    );
    kernel.shutdown().await;
    // Drop the snapshot: what every start used to cost.
    fleet_store::Store::open(&paths.db, fleet_store::StoreConfig::default())?
        .write(fleet_store::WriteCmd::DeleteKv(key))
        .await?;
    drop(kernel);
    let (kernel, without) = measure_boot(&paths, COUNT).await?;
    eprintln!(
        "[1000] boot WITHOUT snapshot: open {:?}, index ready {:?}, all statuses {:?}, git spawns {}",
        without.open, without.index_ready, without.all_statuses, without.git_spawns
    );
    assert!(
        with.git_spawns <= 3,
        "snapshot boot spawned {}",
        with.git_spawns
    );
    assert!(
        without.git_spawns >= COUNT as u64,
        "full rescan spawns one status per worktree"
    );
    kernel.shutdown().await;
    Ok(())
}

/// [`eventually`] with a budget fit for 1,000 worktrees.
async fn eventually_long<F, Fut>(what: &str, mut f: F) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_mins(15);
    while !f().await {
        if Instant::now() > deadline {
            return Err(format!("timed out waiting for {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

// ---- adding a project in the background -------------------------------------

use fleet_core::model::{PrepareStep, ProjectState};

impl Env {
    async fn add_in_background(
        &self,
        source: ProjectSource,
        key: Option<&str>,
    ) -> Result<Project, ServiceError> {
        self.kernel
            .projects
            .add_with(&Self::ctx(key), None, source, None, true, None)
            .await
    }

    async fn project_state(&self, id: ProjectId) -> TestResult<ProjectState> {
        Ok(self.kernel.projects.get(id).await?.state)
    }
}

fn upserted(id: ProjectId) -> impl Fn(&EventBody) -> bool {
    move |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == id)
}

#[tokio::test]
async fn a_background_add_answers_at_once_and_prepares_the_mirror_afterwards() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 3)?;
    let mut sub = env.subscribe()?;

    let project = env
        .add_in_background(ProjectSource::Local { path: src.clone() }, None)
        .await?;
    // A late look at start-up finds this row, too. It must leave the mirror alone.
    env.kernel.projects.start();
    // What the caller gets back is the registered project, not yet usable.
    assert_eq!(
        project.state,
        ProjectState::Preparing {
            step: PrepareStep::Queued,
            note: None,
        }
    );
    assert_eq!(project.name, "repo");
    assert_eq!(
        project.default_branch, "",
        "detected once the mirror exists"
    );
    assert_eq!(
        project.local_repo.as_deref(),
        Some(src.canonicalize()?.as_path())
    );

    // It is announced as preparing, then ready.
    let first = expect(&mut sub, "the preparing project", upserted(project.id)).await?;
    assert!(matches!(&*first, EventBody::ProjectUpserted(p) if !p.is_ready()));
    let ready = expect(
        &mut sub,
        "the ready project",
        |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == project.id && p.is_ready()),
    )
    .await?;
    let EventBody::ProjectUpserted(ready) = &*ready else {
        unreachable!()
    };
    assert_eq!(ready.default_branch, "main");
    assert_eq!(ready.slug, project.slug);
    assert!(ready.mirror_path.join("HEAD").exists());
    git(
        &ready.mirror_path,
        &["rev-parse", "--verify", "refs/remotes/origin/main"],
    )?;
    assert_eq!(env.kernel.projects.get(project.id).await?, *ready);

    // And it takes worktrees like any project.
    let wt = env.create_wt(project.id).await?;
    assert_eq!(wt.worktree.project_id, project.id);
    Ok(())
}

#[tokio::test]
async fn a_background_add_reports_its_steps_in_order() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let mut sub = env.subscribe()?;
    let project = env
        .add_in_background(ProjectSource::Local { path: src }, None)
        .await?;
    let mut states = Vec::new();
    loop {
        let ev = expect(&mut sub, "a state of the project", upserted(project.id)).await?;
        let EventBody::ProjectUpserted(p) = &*ev else {
            unreachable!()
        };
        states.push(p.state.clone());
        if p.is_ready() {
            break;
        }
    }
    assert_eq!(states.first(), Some(&project.state));
    assert_eq!(states.last(), Some(&ProjectState::Ready));
    // Queued, then cloning (never backwards), then ready.
    let steps: Vec<_> = states
        .iter()
        .filter_map(|s| match s {
            ProjectState::Preparing { step, .. } => Some(*step),
            _ => None,
        })
        .collect();
    assert!(
        steps.windows(2).all(|w| w[0] as u8 <= w[1] as u8),
        "{steps:?}"
    );
    assert!(steps.contains(&PrepareStep::Cloning), "{steps:?}");
    Ok(())
}

#[tokio::test]
async fn a_background_add_that_cannot_clone_is_failed_and_a_retry_recovers() -> TestResult {
    let env = Env::new().await?;
    let remote = env.root.join("late.git");
    let url = crate::file_url(&remote)?;
    let mut sub = env.subscribe()?;

    let project = env
        .add_in_background(ProjectSource::Remote { url: url.clone() }, None)
        .await?;
    // On a busy machine the look at start-up comes only now, and finds the row of this add.
    env.kernel.projects.start();
    assert!(!project.is_ready());
    let failed = expect(&mut sub, "the failed project", |e| {
        matches!(e, EventBody::ProjectUpserted(p)
            if p.id == project.id && matches!(p.state, ProjectState::Failed { .. }))
    })
    .await?;
    let EventBody::ProjectUpserted(failed) = &*failed else {
        unreachable!()
    };
    let ProjectState::Failed { reason } = &failed.state else {
        unreachable!()
    };
    assert!(reason.contains("clone"), "{reason}");
    assert!(
        !env.paths.mirror(project.id).exists(),
        "a failed clone leaves no mirror"
    );
    // The project is kept (so the user can see why and try again) but takes
    // no worktrees.
    assert_eq!(
        env.kernel.projects.get(project.id).await?.state,
        failed.state
    );
    assert_eq!(code(env.create_wt(project.id).await), ErrorCode::Conflict);
    let r = env
        .kernel
        .projects
        .update(project.id, Some(env.root.clone()))
        .await;
    assert_eq!(code(r), ErrorCode::Conflict);

    // The repository shows up; retry prepares it.
    let src = env.source("late", 2)?;
    git(
        &env.root,
        &[
            "clone",
            "-q",
            "--bare",
            &src.display().to_string(),
            &remote.display().to_string(),
        ],
    )?;
    let retried = env.kernel.projects.retry(project.id).await?;
    assert!(matches!(retried.state, ProjectState::Preparing { .. }));
    expect(
        &mut sub,
        "the project becoming ready",
        |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == project.id && p.is_ready()),
    )
    .await?;
    assert_eq!(env.project_state(project.id).await?, ProjectState::Ready);
    assert_eq!(
        env.kernel.projects.get(project.id).await?.default_branch,
        "main"
    );
    env.create_wt(project.id).await?;
    Ok(())
}

#[tokio::test]
async fn only_a_failed_project_can_be_retried() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("repo", 1)?).await?;
    assert_eq!(
        code(env.kernel.projects.retry(project.id).await),
        ErrorCode::Conflict
    );
    assert_eq!(
        code(env.kernel.projects.retry(ProjectId::new()).await),
        ErrorCode::NotFound
    );
    Ok(())
}

/// The end of a run was not saved: the project says preparing, and nothing prepares it.
#[tokio::test]
async fn a_project_left_preparing_can_be_retried_but_not_a_running_one() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project(&env.source("left", 1)?).await?;
    let id = project.id;
    let state = ProjectState::Preparing {
        step: PrepareStep::Cloning,
        note: None,
    };
    let left = fleet_store::WriteCmd::UpsertProject(Project { state, ..project });
    env.kernel.deps.store.write(left).await?;
    if let Err(error) = env.kernel.projects.retry(id).await {
        // The look at start-up came only now and prepares it.
        assert_eq!(error.code, ErrorCode::Conflict);
    }
    eventually("the project that was left", || async {
        env.project_state(id)
            .await
            .is_ok_and(|state| state.is_ready())
    })
    .await?;

    let path = env.source("running", 1)?;
    let running = env
        .add_in_background(ProjectSource::Local { path }, None)
        .await?;
    let retried = env.kernel.projects.retry(running.id).await;
    assert_eq!(code(retried), ErrorCode::Conflict, "its clone runs");
    Ok(())
}

#[cfg(unix)]
async fn retry_after_redirect_to_fleet_home(
    env: &Env,
    source: ProjectSource,
    seed: Option<PathBuf>,
) -> TestResult<Project> {
    retry_after_change(env, source, seed, |path| {
        let inside = env.paths.home.join("moved");
        std::fs::rename(path, &inside)?;
        std::os::unix::fs::symlink(&inside, path)?;
        Ok(())
    })
    .await
}

async fn retry_after_change(
    env: &Env,
    source: ProjectSource,
    seed: Option<PathBuf>,
    change: impl FnOnce(&Path) -> TestResult,
) -> TestResult<Project> {
    let mut sub = env.subscribe()?;
    let project = env
        .kernel
        .projects
        .add_with(
            &Env::ctx(None),
            None,
            source,
            Some("no-such-branch".into()),
            true,
            seed,
        )
        .await?;
    expect(&mut sub, "the missing branch", |event| {
        matches!(event, EventBody::ProjectUpserted(row) if row.id == project.id
            && matches!(&row.state, ProjectState::Failed { reason } if reason.contains("no-such-branch")))
    })
    .await?;

    let path = project
        .local_repo
        .as_ref()
        .ok_or("missing local repository")?;
    change(path)?;
    env.kernel
        .projects
        .retry_with(project.id, Some("main".into()))
        .await?;
    expect(&mut sub, "the retry result", |event| {
        matches!(event, EventBody::ProjectUpserted(row) if row.id == project.id
            && !matches!(row.state, ProjectState::Preparing { .. }))
    })
    .await?;
    Ok(env.kernel.projects.get(project.id).await?)
}

#[cfg(unix)]
#[tokio::test]
async fn retry_refuses_a_source_redirected_into_fleet_home_before_clone() -> TestResult {
    let logdir = tempfile::tempdir()?;
    let log = common::GitLog::install(logdir.path())?;
    let env = Env::with_config(DaemonConfig {
        git_bin: Some(log.wrapper.clone()),
        ..DaemonConfig::default()
    })
    .await?;
    let source = ProjectSource::Local {
        path: env.source("repo", 1)?,
    };
    let project = retry_after_redirect_to_fleet_home(&env, source, None).await?;
    assert_eq!(log.count("clone"), 1, "only the initial add may clone");
    assert!(matches!(project.state, ProjectState::Failed { reason }
        if reason.contains("inside fleet's own data directory")));
    assert!(!project.mirror_path.exists());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn retry_clones_the_url_when_the_seed_points_into_fleet_home() -> TestResult {
    let env = Env::new().await?;
    let seeded = env.seeded()?;
    git(&seeded.remote, &["branch", "after-seed", "main"])?;
    let source = ProjectSource::Remote { url: seeded.url };
    let project = retry_after_redirect_to_fleet_home(&env, source, Some(seeded.seed)).await?;
    assert!(project.is_ready(), "{:?}", project.state);
    assert_eq!(project.local_repo, None);
    git(
        &project.mirror_path,
        &["rev-parse", "--verify", "refs/remotes/origin/after-seed"],
    )?;
    Ok(())
}

#[tokio::test]
async fn retry_uses_the_seed_when_the_file_origin_is_missing() -> TestResult {
    let env = Env::new().await?;
    let seeded = env.seeded()?;
    let source = ProjectSource::Remote { url: seeded.url };
    let ready = retry_after_change(&env, source, Some(seeded.seed.clone()), |_| {
        std::fs::rename(&seeded.remote, env.root.join("offline"))?;
        Ok(())
    })
    .await?;
    assert!(ready.is_ready(), "{:?}", ready.state);
    assert_eq!(ready.local_repo, Some(seeded.seed));
    Ok(())
}

#[tokio::test]
async fn retry_uses_the_seed_when_a_file_origin_points_to_a_missing_git_directory() -> TestResult {
    for missing_common in [false, true] {
        let env = Env::new().await?;
        let seeded = env.seeded()?;
        let source = ProjectSource::Remote { url: seeded.url };
        let ready = retry_after_change(&env, source, Some(seeded.seed.clone()), |_| {
            std::fs::rename(&seeded.remote, env.root.join("offline"))?;
            std::fs::create_dir(&seeded.remote)?;
            std::fs::write(seeded.remote.join(".git"), "gitdir: ../admin\n")?;
            if missing_common {
                let admin = env.root.join("admin");
                std::fs::create_dir(&admin)?;
                std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n")?;
                std::fs::write(admin.join("commondir"), "../missing\n")?;
            }
            Ok(())
        })
        .await?;
        assert!(ready.is_ready(), "{:?}", ready.state);
        assert_eq!(ready.local_repo, Some(seeded.seed));
    }
    Ok(())
}

#[tokio::test]
async fn a_retry_can_correct_the_default_branch_a_background_add_was_given() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let mut sub = env.subscribe()?;
    let project = env
        .kernel
        .projects
        .add_with(
            &Env::ctx(None),
            None,
            ProjectSource::Local { path: src },
            Some("no-such-branch".into()),
            true,
            None,
        )
        .await?;
    let failed = |e: &EventBody| {
        matches!(e, EventBody::ProjectUpserted(p)
            if p.id == project.id && matches!(p.state, ProjectState::Failed { .. }))
    };
    let first = expect(&mut sub, "the project failing", failed).await?;
    let EventBody::ProjectUpserted(first) = &*first else {
        unreachable!()
    };
    let ProjectState::Failed { reason } = &first.state else {
        unreachable!()
    };
    assert!(reason.contains("no-such-branch"), "{reason}");

    // Trying again with the same branch fails the same way.
    env.kernel.projects.retry(project.id).await?;
    expect(&mut sub, "the project failing again", failed).await?;
    assert_eq!(
        env.kernel.projects.get(project.id).await?.default_branch,
        "no-such-branch"
    );

    // A corrected branch (here: detect it) recovers the project.
    let retried = env
        .kernel
        .projects
        .retry_with(project.id, Some(compact_str::CompactString::from("")))
        .await?;
    assert_eq!(retried.default_branch, "");
    expect(
        &mut sub,
        "the project becoming ready",
        |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == project.id && p.is_ready()),
    )
    .await?;
    assert_eq!(
        env.kernel.projects.get(project.id).await?.default_branch,
        "main"
    );
    Ok(())
}

async fn count_projects(env: &Env) -> TestResult<usize> {
    Ok(env
        .kernel
        .projects
        .list(PageRequest::default())
        .await?
        .items
        .len())
}

#[tokio::test]
async fn the_same_repository_cannot_be_added_twice_at_once() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 300)?;
    let add = |source: ProjectSource| {
        let projects = &env.kernel.projects;
        async move {
            projects
                .add_with(&Env::ctx(None), None, source, None, false, None)
                .await
        }
    };
    let (a, b) = tokio::join!(
        add(ProjectSource::Local { path: src.clone() }),
        add(ProjectSource::Local { path: src.clone() }),
    );
    let (ok, refused) = match (a, b) {
        (Ok(p), Err(e)) | (Err(e), Ok(p)) => (p, e),
        (a, b) => return Err(format!("expected one add to win: {a:?} / {b:?}").into()),
    };
    assert_eq!(refused.code, ErrorCode::Conflict, "{}", refused.message);
    assert!(refused.message.contains("already being added"));
    assert!(ok.is_ready());
    assert_eq!(count_projects(&env).await?, 1);

    // Once settled the claim is gone: a later add is not blocked.
    add(ProjectSource::Local { path: src }).await?;
    assert_eq!(count_projects(&env).await?, 2);

    // A background add holds the claim until its mirror is made.
    let mut sub = env.subscribe()?;
    let other = env.source("other", 300)?;
    let first = env
        .add_in_background(
            ProjectSource::Local {
                path: other.clone(),
            },
            None,
        )
        .await?;
    let second = env
        .add_in_background(ProjectSource::Local { path: other }, None)
        .await;
    if let Err(e) = second {
        assert_eq!(e.code, ErrorCode::Conflict);
    }
    expect(
        &mut sub,
        "the first project becoming ready",
        |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == first.id && p.is_ready()),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn removing_a_preparing_project_stops_the_clone_and_leaves_nothing() -> TestResult {
    let env = Env::new().await?;
    // Enough files that the clone is likely still running when the removal
    // arrives; the outcome must be the same wherever it catches the clone.
    let src = env.source("big", 400)?;
    let project = env
        .add_in_background(ProjectSource::Local { path: src }, None)
        .await?;
    env.kernel.projects.remove(project.id).await?;
    assert_eq!(
        code(env.kernel.projects.get(project.id).await),
        ErrorCode::NotFound
    );
    let paths = env.paths.clone();
    eventually("no mirror or trash left", || {
        let paths = paths.clone();
        async move { dir_is_empty(&paths.repos) && dir_is_empty(&paths.trash) }
    })
    .await?;
    // Nothing resurrects it afterwards.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        env.kernel
            .projects
            .list(PageRequest::default())
            .await?
            .items
            .len(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_project_can_be_removed() -> TestResult {
    let env = Env::new().await?;
    let mut sub = env.subscribe()?;
    let url = crate::file_url(&env.root.join("never.git"))?;
    let project = env
        .add_in_background(ProjectSource::Remote { url }, None)
        .await?;
    expect(&mut sub, "the failure", |e| {
        matches!(e, EventBody::ProjectUpserted(p)
            if p.id == project.id && matches!(p.state, ProjectState::Failed { .. }))
    })
    .await?;
    env.kernel.projects.remove(project.id).await?;
    assert_eq!(
        env.kernel
            .projects
            .list(PageRequest::default())
            .await?
            .items
            .len(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn a_background_add_is_idempotent_per_key() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let source = ProjectSource::Local { path: src };
    let a = env.add_in_background(source.clone(), Some("bg")).await?;
    let b = env.add_in_background(source.clone(), Some("bg")).await?;
    assert_eq!(
        a.id, b.id,
        "the retry names the project of the first attempt"
    );
    eventually("the project to be ready", || async {
        env.project_state(a.id)
            .await
            .is_ok_and(|s| s == ProjectState::Ready)
    })
    .await?;
    // After it finished the key still names it, now ready.
    let c = env.add_in_background(source, Some("bg")).await?;
    assert_eq!((c.id, c.state), (a.id, ProjectState::Ready));
    assert_eq!(
        env.kernel
            .projects
            .list(PageRequest::default())
            .await?
            .items
            .len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn restart_and_retry_refuse_stored_relative_sources_before_preparation() -> TestResult {
    for url in ["../repo", "~/repo"] {
        let env = Env::new().await?;
        let mut project = env.add_project(&env.source("repo", 1)?).await?;
        project.source = ProjectSource::Remote { url: url.into() };
        project.local_repo = None;
        project.state = ProjectState::Preparing {
            step: PrepareStep::Queued,
            note: None,
        };
        let id = project.id;
        assert!(env.paths.mirror(id).join("HEAD").is_file());
        env.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertProject(project))
            .await?;
        assert!(matches!(
            env.project_state(id).await?,
            ProjectState::Preparing {
                step: PrepareStep::Queued,
                ..
            }
        ));
        let (kernel, paths, _tmp) = restart(env).await?;
        let bus = kernel.bus();
        let start = fleet_protocol::event::Cursor {
            epoch: bus.epoch(),
            seq: 0,
        };
        let mut sub = bus.subscribe(SubscriptionFilter::default(), Some(start))?;
        let first = expect(&mut sub, "the first state after restart", upserted(id)).await?;
        let EventBody::ProjectUpserted(failed) = &*first else {
            unreachable!()
        };
        let ProjectState::Failed { reason } = &failed.state else {
            panic!("expected failed state, got {:?}", failed.state);
        };
        let win_msg = "source must be a git URL; switching to a local path is not supported";
        crate::assert_msg(reason, "relative", win_msg);
        assert!(!paths.mirror(id).try_exists()?);
        assert_eq!(
            code(kernel.projects.retry(id).await),
            ErrorCode::InvalidRequest
        );
        assert_eq!(&kernel.projects.get(id).await?, failed);
        kernel.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn a_project_left_preparing_by_a_restart_is_prepared_again() -> TestResult {
    let env = Env::new().await?;
    let src = env.source("repo", 2)?;
    let id = ProjectId::new();
    // What a daemon killed mid-clone leaves: a row in `Preparing`, and maybe
    // half a mirror.
    let mirror = env.paths.mirror(id);
    std::fs::create_dir_all(&mirror)?;
    std::fs::write(mirror.join("HEAD"), "half a mirror")?;
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertProject(Project {
            rank: None,
            id,
            slug: Slug::parse("repo").ok_or("slug")?,
            name: "repo".into(),
            source: ProjectSource::Local {
                path: src.canonicalize()?,
            },
            mirror_path: mirror,
            default_branch: "".into(),
            local_repo: Some(src.canonicalize()?),
            state: ProjectState::Preparing {
                step: PrepareStep::Cloning,
                note: None,
            },
            created_at: fleet_core::Timestamp::now(),
            reuse: fleet_core::model::WorktreeReuse::default(),
        }))
        .await?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("the interrupted project to become ready", || async {
        kernel
            .projects
            .get(id)
            .await
            .is_ok_and(|p| p.is_ready() && p.default_branch == "main")
    })
    .await?;
    kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn the_requests_reach_the_service_through_the_kernel() -> TestResult {
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;
    let env = Env::new().await?;
    let src = env.source("repo", 1)?;
    let ResponseBody::Project(added) = env
        .kernel
        .handle(
            &Env::ctx(None),
            RequestBody::AddProject {
                name: Some("viakernel".into()),
                source: ProjectSource::Local { path: src },
                default_branch: None,
                background: true,
                seed_from: None,
            },
        )
        .await?
    else {
        return Err("expected a project".into());
    };
    assert!(!added.is_ready() || added.name == "viakernel");
    assert_eq!(added.name, "viakernel");
    let r = env
        .kernel
        .handle(
            &Env::ctx(None),
            RequestBody::RetryProject {
                id: added.id,
                default_branch: None,
            },
        )
        .await;
    assert_eq!(
        code(r),
        ErrorCode::Conflict,
        "never failed, so not retryable"
    );
    Ok(())
}

/// What a user waits for when adding a project: the request's answer, and
/// the moment the mirror is usable. `cargo test -p fleet-daemon --test
/// projects_worktrees --release -- --ignored --nocapture background_add_cost`
/// (`FLEET_BENCH_REPO` names your own repository; else 2,500 loose objects).
#[tokio::test]
#[ignore = "benchmark: run with --ignored --nocapture"]
#[expect(
    clippy::print_stdout,
    reason = "a benchmark: the numbers are the output"
)]
async fn background_add_cost() -> TestResult {
    let env = Env::new().await?;
    let src = match std::env::var_os("FLEET_BENCH_REPO") {
        Some(path) => PathBuf::from(path),
        None => env.source("loose", 2_500)?,
    };
    let source = ProjectSource::Local { path: src.clone() };
    println!("source: {}", src.display());
    for run in 0..3 {
        let mut sub = env.subscribe()?;
        let started = Instant::now();
        let project = env.add_in_background(source.clone(), None).await?;
        let answered = started.elapsed();
        expect(
            &mut sub,
            "the project becoming ready",
            |e| matches!(e, EventBody::ProjectUpserted(p) if p.id == project.id && p.is_ready()),
        )
        .await?;
        let ready = started.elapsed();
        println!(
            "run {run}: background add answered after {:7.1} ms, mirror ready after {:7.1} ms",
            answered.as_secs_f64() * 1000.0,
            ready.as_secs_f64() * 1000.0
        );
        let started = Instant::now();
        env.kernel
            .projects
            .add(&Env::ctx(None), None, source.clone(), None)
            .await?;
        println!(
            "run {run}: synchronous add answered after {:7.1} ms",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
    Ok(())
}

// ---- adding a project from a local clone (a seed) ----------------------------

/// A remote (a bare repository with `main` and `dev`), a clone of it that has
/// work of its own, and the remote's URL.
struct Seeded {
    remote: PathBuf,
    url: String,
    seed: PathBuf,
}

impl Env {
    fn seeded(&self) -> TestResult<Seeded> {
        let up = self.source("upstream", 8)?;
        git(&up, &["branch", "dev"])?;
        let remote = self.root.join("remote.git");
        git(
            &self.root,
            &[
                "clone",
                "-q",
                "--bare",
                &up.display().to_string(),
                &remote.display().to_string(),
            ],
        )?;
        let url = crate::file_url(&remote)?;
        let seed = self.root.join("seed");
        git(
            &self.root,
            &["clone", "-q", &url, &seed.display().to_string()],
        )?;
        git(&seed, &["checkout", "-q", "-b", "wip"])?;
        std::fs::write(seed.join("mine.txt"), "mine")?;
        git(&seed, &["add", "."])?;
        git(&seed, &["commit", "-q", "-m", "my work"])?;
        Ok(Seeded { remote, url, seed })
    }

    async fn add_seeded(
        &self,
        url: &str,
        seed: &Path,
        background: bool,
    ) -> Result<Project, ServiceError> {
        self.kernel
            .projects
            .add_with(
                &Self::ctx(None),
                None,
                ProjectSource::Remote { url: url.into() },
                None,
                background,
                Some(seed.to_owned()),
            )
            .await
    }

    /// The states a project goes through until it is ready.
    async fn states_until_ready(
        sub: &mut Subscription,
        id: ProjectId,
    ) -> TestResult<Vec<ProjectState>> {
        let mut states = Vec::new();
        loop {
            let ev = expect(sub, "a state of the project", upserted(id)).await?;
            let EventBody::ProjectUpserted(p) = &*ev else {
                unreachable!()
            };
            states.push(p.state.clone());
            if p.is_ready() {
                return Ok(states);
            }
        }
    }
}

fn notes(states: &[ProjectState]) -> Vec<&str> {
    states
        .iter()
        .filter_map(|s| match s {
            ProjectState::Preparing { note, .. } => note.as_deref(),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_seeded_add_builds_the_mirror_from_the_local_clone_with_no_network() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    let before = git(&s.seed, &["for-each-ref"])?;
    // The remote is gone: only the seed can make this mirror.
    std::fs::remove_dir_all(&s.remote)?;
    let mut sub = env.subscribe()?;

    let project = env.add_seeded(&s.url, &s.seed, true).await?;
    assert!(!project.is_ready());
    // The seed is the project's local repository from the start.
    assert_eq!(project.local_repo.as_deref(), Some(s.seed.as_path()));
    let states = Env::states_until_ready(&mut sub, project.id).await?;
    let steps: Vec<_> = states
        .iter()
        .filter_map(|s| match s {
            ProjectState::Preparing { step, .. } => Some(*step),
            _ => None,
        })
        .collect();
    assert!(steps.contains(&PrepareStep::Seeding), "{steps:?}");
    assert!(!steps.contains(&PrepareStep::Cloning), "{steps:?}");
    assert!(notes(&states).is_empty(), "{states:?}");

    let ready = env.kernel.projects.get(project.id).await?;
    assert_eq!(ready.default_branch, "main");
    assert_eq!(ready.local_repo.as_deref(), Some(s.seed.as_path()));
    // The mirror belongs to the URL, with upstream branches and none of the
    // seed's own.
    let mirror = &ready.mirror_path;
    assert_eq!(
        git(mirror, &["config", "--get", "remote.origin.url"])?,
        s.url
    );
    let refs = git(mirror, &["for-each-ref", "--format=%(refname)"])?;
    assert!(refs.contains("refs/remotes/origin/main"), "{refs}");
    assert!(refs.contains("refs/remotes/origin/dev"), "{refs}");
    assert!(
        !refs.contains("wip") && !refs.contains("refs/heads/"),
        "{refs}"
    );
    // Never modified.
    assert_eq!(git(&s.seed, &["for-each-ref"])?, before);
    assert_eq!(
        git(&s.seed, &["status", "--porcelain"])?,
        "",
        "the seed's working tree is untouched"
    );
    Ok(())
}

#[tokio::test]
async fn a_seeded_synchronous_add_answers_ready_and_still_takes_worktrees() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    let project = env.add_seeded(&s.url, &s.seed, false).await?;
    assert!(project.is_ready());
    assert_eq!(project.local_repo.as_deref(), Some(s.seed.as_path()));
    assert_eq!(project.default_branch, "main");
    let wt = env.create_wt(project.id).await?;
    assert_eq!(wt.worktree.project_id, project.id);
    Ok(())
}

/// Each way in refuses it: no row, no event, and no part of it in the text.
#[tokio::test]
async fn every_way_in_refuses_an_address_with_a_key() -> TestResult {
    use fleet_core::plugins::PluginSource;
    let env = Env::new().await?;
    let s = env.seeded()?;
    // The import below repeats the key of this request.
    let ctx = Env::ctx(Some("again"));
    let ask = |body| env.kernel.handle(&ctx, body);
    let projects = &env.kernel.projects;
    let path = s.seed.clone();
    let local = ProjectSource::Local { path };
    let project = projects.add(&ctx, None, local, None).await?;
    let mut events = env.subscribe()?;
    for url in [
        "http://u:made-up-key@127.0.0.1:1/r",
        "http://ghp_made-up-key@127.0.0.1:1/r",
        "http://127.0.0.1:1/r?made-up-key",
        "http://made/up-key@127.0.0.1:1/r",
        "ghp_made-up-key@h.invalid:o/r",
    ] {
        let remote = ProjectSource::Remote { url: url.into() };
        let plugin = || PluginSource::Git {
            url: url.into(),
            rev: None,
            subdir: None,
        };
        let (source, only) = (plugin(), Vec::new());
        let market = RequestBody::AddMarketplace { source, only };
        let source = plugin();
        let preview = RequestBody::PreviewMarketplace { source };
        let source = plugin();
        let set = projects.update_with_source(project.id, None, Some(url.into()));
        let refused = [
            env.add_seeded(url, &s.seed, false).await.err(),
            env.add_seeded(url, &s.seed, true).await.err(),
            projects.add_imported(&ctx, None, remote, None).await.err(),
            set.await.err(),
            ask(RequestBody::AddPlugin { source }).await.err(),
            ask(market).await.err(),
            ask(preview).await.err(),
        ];
        for (door, error) in refused.into_iter().enumerate() {
            let text = error.ok_or(format!("way {door} took {url}"))?.message;
            assert!(text.contains("give the plain address"), "{door}: {text}");
            assert!(!text.contains("up-key"), "{door}: {text}");
        }
    }
    // Without a scheme it reads as a path; that text does not repeat it, too.
    let path = "made-up-key@h/r".into();
    let ctx = Env::ctx(None);
    let bare = projects.add(&ctx, None, ProjectSource::Local { path }, None);
    let text = bare.await.err().ok_or("took a relative path")?.message;
    crate::assert_msg(&text, "is relative", "absolute local Windows drive path");
    assert!(!text.contains("made-up-key"));
    let listed = projects.list(PageRequest::default()).await?;
    assert_eq!(listed.items, [project]);
    let any = |e: &EventBody| matches!(e, EventBody::ProjectUpserted(_));
    let event = expect(&mut events, "no event", any);
    let event = tokio::time::timeout(Duration::from_millis(100), event).await;
    assert!(event.is_err());
    Ok(())
}

/// A client makes a path of what is typed at `--seed-from`. Windows refuses its `:`.
#[cfg(not(windows))]
#[tokio::test]
async fn a_typed_seed_is_in_no_log_and_not_in_the_store() -> TestResult {
    let env = Env::new().await?;
    let typed = std::path::absolute("https://u:made-up-key@h/r")?;
    let log = tempfile::NamedTempFile::new()?;
    tempfile::keep_log_lines();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(log.reopen()?);
    let capture = tracing::subscriber::set_default(subscriber.finish());
    let url = "http://127.0.0.1:1/r".into();
    let (ctx, source) = (Env::ctx(Some("key")), ProjectSource::Remote { url });
    let projects = &env.kernel.projects;
    let add = projects.add_with(&ctx, None, source, None, false, Some(typed));
    let answer = add.await.err().ok_or("nothing listens there")?.message;
    env.kernel.shutdown().await;
    drop(capture);
    let (log, store) = (std::fs::read(log.path())?, std::fs::read(&env.paths.db)?);
    for seen in [log, store, answer.into_bytes()] {
        let seen = String::from_utf8_lossy(&seen);
        assert!(seen.contains("The local clone does not exist"));
        assert!(!seen.contains("made-up-key"));
    }
    Ok(())
}

// Windows has no such file names.
#[cfg(not(windows))]
#[tokio::test]
async fn a_local_path_goes_on_with_each_mark_of_a_key() -> TestResult {
    let env = Env::new().await?;
    let path = env.source("u:k@h#1?2", 1)?;
    assert!(env.add_project(&path).await?.is_ready());
    let url = path.display().to_string();
    let (ctx, source) = (Env::ctx(None), ProjectSource::Remote { url });
    env.kernel.projects.add(&ctx, None, source, None).await?;
    Ok(())
}

/// A project from before the refusal, with a key in its stored address. Windows never took one.
#[cfg(not(windows))]
#[tokio::test]
async fn a_project_with_a_key_goes_on_and_shows_no_key() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    let plain = "http://127.0.0.1:1/o/r.git";
    let url = "http://127.0.0.1:1/o/r.git?token=made-up-key";
    let store = &env.kernel.deps.store;
    let old = async |url: &str| -> TestResult<Project> {
        git(&s.seed, &["remote", "set-url", "origin", plain])?;
        let mut project = env.add_seeded(plain, &s.seed, false).await?;
        git(&s.seed, &["remote", "set-url", "origin", url])?;
        project.source = ProjectSource::Remote { url: url.into() };
        let reason = "old".into();
        project.state = ProjectState::Failed { reason };
        let row = fleet_store::WriteCmd::UpsertProject(project.clone());
        store.write(row).await?;
        Ok(project)
    };
    let project = old(url).await?;
    let mut sub = env.subscribe()?;
    env.kernel.projects.retry(project.id).await?;
    Env::states_until_ready(&mut sub, project.id).await?;
    env.kernel.projects.update(project.id, None).await?;
    let seed = Some(s.seed.clone());
    env.kernel.projects.update(project.id, seed).await?;
    assert_eq!(project.name, "r");
    assert_eq!(project.slug.as_str(), "r");
    let hidden = "http://127.0.0.1:1/o/r.git?***";
    let shown = ProjectSource::Remote { url: hidden.into() };
    let event = expect(&mut sub, "the added project", upserted(project.id)).await?;
    assert!(matches!(&*event, EventBody::ProjectUpserted(p) if p.source == shown));
    let url_2 = "http://127.0.0.1:1/o/r.git?other-key";
    old(url_2).await?;
    let ctx = Env::ctx(None);
    let ask = |body| env.kernel.handle(&ctx, body);
    let page = PageRequest::default();
    let listed = ask(RequestBody::ListProjects { page }).await?;
    // Two projects that differ only in the hidden part stay two.
    let fleet_protocol::ResponseBody::Projects(listed) = listed else {
        return Err("not a list".into());
    };
    assert_eq!(listed.items.len(), 2);
    assert!(listed.items.iter().all(|p| p.source == shown));
    // A shown address does not come back in.
    let source = fleet_core::plugins::PluginSource::Git {
        url: hidden.into(),
        rev: None,
        subdir: None,
    };
    let refused = [
        env.add_seeded(hidden, &s.seed, true).await.err(),
        ask(RequestBody::AddPlugin { source }).await.err(),
    ];
    for error in refused {
        let text = error.ok_or("a hidden part was taken")?.message;
        assert!(text.contains("give the full address again"), "{text}");
    }
    // Git needs the stored address.
    let stored = env.kernel.projects.get(project.id).await?.source;
    assert_eq!(stored, ProjectSource::Remote { url: url.into() });
    let other = env.source("other", 3)?;
    let refused = env.kernel.projects.update(project.id, Some(other)).await;
    let text = refused.expect_err("another repository").message;
    assert!(text.ends_with(" is not a checkout of project r"), "{text}");
    Ok(())
}

#[tokio::test]
async fn a_seed_that_is_another_repository_falls_back_to_the_url_with_a_note() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    // A clone of something else entirely.
    let other = env.source("other", 3)?;
    let wrong = env.root.join("wrong-clone");
    git(
        &env.root,
        &[
            "clone",
            "-q",
            &other.display().to_string(),
            &wrong.display().to_string(),
        ],
    )?;
    let mut sub = env.subscribe()?;

    let project = env.add_seeded(&s.url, &wrong, true).await?;
    let states = Env::states_until_ready(&mut sub, project.id).await?;
    let notes = notes(&states);
    assert!(
        notes
            .iter()
            .any(|n| n.contains("could not be used") && n.contains("its origin is")),
        "{states:?}"
    );
    assert!(!notes.iter().any(|n| n.contains("/remote")), "{states:?}");
    let ready = env.kernel.projects.get(project.id).await?;
    // Cloned from the URL after all: the remote's branches are there, and the
    // wrong clone is not this project's local repository.
    assert_eq!(ready.local_repo, None);
    let refs = git(&ready.mirror_path, &["for-each-ref", "--format=%(refname)"])?;
    assert!(refs.contains("refs/remotes/origin/dev"), "{refs}");
    assert_eq!(env.project_state(project.id).await?, ProjectState::Ready);
    Ok(())
}

#[tokio::test]
async fn a_seed_that_is_missing_is_a_note_not_an_error() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    let gone = env.root.join("not-there");
    let mut sub = env.subscribe()?;

    let project = env.add_seeded(&s.url, &gone, true).await?;
    assert_eq!(project.local_repo, None);
    let states = Env::states_until_ready(&mut sub, project.id).await?;
    assert!(
        notes(&states).iter().any(|n| n.contains("does not exist")),
        "{states:?}"
    );
    assert_eq!(env.kernel.projects.get(project.id).await?.local_repo, None);
    Ok(())
}

#[cfg(all(unix, not(target_vendor = "apple")))]
#[tokio::test]
async fn import_uses_a_seed_with_a_non_utf8_path() -> TestResult {
    use std::os::unix::ffi::OsStrExt as _;

    let env = Env::new().await?;
    let seeded = env.seeded()?;
    let path = env.root.join(std::ffi::OsStr::from_bytes(b"seed-\xff"));
    std::fs::rename(seeded.seed, &path)?;
    let source = ProjectSource::Remote { url: seeded.url };
    let added = env
        .kernel
        .projects
        .add_imported(&Env::ctx(None), None, source, Some(path))
        .await?;
    assert_eq!(added.seed_used, Some(true));
    assert!(added.project.is_ready());
    Ok(())
}

#[tokio::test]
async fn add_refuses_a_seed_with_a_git_directory_inside_fleet_home() -> TestResult {
    let env = Env::new().await?;
    let seeded = env.seeded()?;
    let entry = seeded.seed.join(".git");
    std::fs::rename(&entry, env.paths.home.join("seed.git"))?;
    let admin = env.root.join("admin");
    std::fs::create_dir(&admin)?;
    std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n")?;
    std::fs::write(admin.join("commondir"), "../fleet/seed.git\n")?;
    for target in ["../fleet/seed.git", "../admin"] {
        std::fs::write(&entry, format!("gitdir: {target}\n"))?;
        let err = env
            .add_seeded(&seeded.url, &seeded.seed, true)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("inside fleet's own data directory"));
    }
    assert_eq!(count_projects(&env).await?, 0);
    Ok(())
}

#[tokio::test]
async fn seeds_that_must_not_be_used_are_refused() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    // A local source is mirrored directly; a seed makes no sense there.
    let src = env.source("local", 1)?;
    let r = env
        .kernel
        .projects
        .add_with(
            &Env::ctx(None),
            None,
            ProjectSource::Local { path: src },
            None,
            false,
            Some(s.seed.clone()),
        )
        .await;
    assert_eq!(code(r), ErrorCode::InvalidRequest);
    // Relative paths are the caller's working directory, not ours.
    let r = env.add_seeded(&s.url, Path::new("seed"), false).await;
    assert_eq!(code(r), ErrorCode::InvalidRequest);
    // Fleet's own data directory is never somebody's checkout.
    let inside = env.paths.home.join("seed-inside");
    std::fs::create_dir_all(&inside)?;
    let r = env.add_seeded(&s.url, &inside, false).await;
    assert_eq!(code(r), ErrorCode::InvalidRequest);
    assert!(
        env.kernel
            .projects
            .list(PageRequest::default())
            .await?
            .items
            .is_empty(),
        "a refused add registers nothing"
    );
    Ok(())
}

#[tokio::test]
async fn a_seeded_project_left_preparing_by_a_restart_is_seeded_again() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    std::fs::remove_dir_all(&s.remote)?;
    let id = ProjectId::new();
    let mirror = env.paths.mirror(id);
    std::fs::create_dir_all(&mirror)?;
    std::fs::write(mirror.join("HEAD"), "half a mirror")?;
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertProject(Project {
            rank: None,
            id,
            slug: Slug::parse("remote").ok_or("slug")?,
            name: "remote".into(),
            source: ProjectSource::Remote { url: s.url.clone() },
            mirror_path: mirror,
            default_branch: "".into(),
            local_repo: Some(s.seed.clone()),
            state: ProjectState::Preparing {
                step: PrepareStep::Seeding,
                note: None,
            },
            created_at: fleet_core::Timestamp::now(),
            reuse: fleet_core::model::WorktreeReuse::default(),
        }))
        .await?;

    let (kernel, _paths, _tmp) = restart(env).await?;
    eventually("the interrupted project to become ready", || async {
        kernel
            .projects
            .get(id)
            .await
            .is_ok_and(|p| p.is_ready() && p.default_branch == "main" && p.local_repo.is_some())
    })
    .await?;
    kernel.shutdown().await;
    Ok(())
}

// ---- switching a project's source without replacing the project ------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_source_preserves_worktrees_and_makes_push_use_the_url() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    git(&s.seed, &["checkout", "-q", "main"])?;
    // Local-only heads must stop looking like upstream branches after switching.
    git(&s.seed, &["branch", "local-only"])?;
    let project = env.add_project(&s.seed).await?;
    let entry = env.create_wt(project.id).await?;
    let wt = &entry.worktree;
    let head = git(&wt.path, &["rev-parse", "HEAD"])?;
    let heads = git(
        &env.paths.mirror(project.id),
        &["for-each-ref", "refs/heads"],
    )?;
    let mut sub = env.subscribe()?;
    let updated = env
        .kernel
        .projects
        .update_with_source(project.id, None, Some(s.url.clone()))
        .await?;
    assert_eq!(
        updated,
        Project {
            source: ProjectSource::Remote { url: s.url.clone() },
            ..project.clone()
        }
    );
    assert_eq!(updated.local_repo.as_deref(), Some(s.seed.as_path()));
    assert_eq!(git(&wt.path, &["remote", "get-url", "origin"])?, s.url);
    assert_eq!(git(&wt.path, &["rev-parse", "HEAD"])?, head);
    assert_eq!(
        git(&wt.path, &["symbolic-ref", "--short", "HEAD"])?,
        wt.branch
    );
    assert_eq!(
        git(
            &env.paths.mirror(project.id),
            &["for-each-ref", "refs/heads"]
        )?,
        heads
    );
    assert_eq!(
        git(
            &wt.path,
            &["for-each-ref", "refs/remotes/origin/local-only"]
        )?,
        ""
    );
    git(
        &wt.path,
        &["commit", "--allow-empty", "-q", "-m", "worktree change"],
    )?;
    git(&wt.path, &["push", "origin", "HEAD:source-switch-test"])?;
    assert_eq!(
        git(&s.remote, &["rev-parse", "source-switch-test"])?,
        git(&wt.path, &["rev-parse", "HEAD"])?
    );
    let event = expect(&mut sub, "source change", upserted(project.id)).await?;
    assert_eq!(&*event, &EventBody::ProjectUpserted(updated.clone()));
    assert_eq!(env.kernel.projects.get(project.id).await?, updated);

    // Same URL is a genuine no-op: no network, config/ref write, or event.
    let before = repo_fingerprint(&env.paths.mirror(project.id))?;
    let mut no_op = env.subscribe()?;
    std::fs::rename(&s.remote, s.remote.with_extension("offline"))?;
    assert_eq!(
        env.kernel
            .projects
            .update_with_source(project.id, None, Some(s.url))
            .await?,
        updated
    );
    assert_eq!(repo_fingerprint(&env.paths.mirror(project.id))?, before);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            expect(&mut no_op, "no event", upserted(project.id))
        )
        .await
        .is_err()
    );
    env.kernel.shutdown().await;
    Ok(())
}

fn repo_fingerprint(path: &Path) -> TestResult<(Vec<u8>, String)> {
    Ok((
        std::fs::read(path.join("config"))?,
        git(path, &["for-each-ref"])?,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_source_refusals_leave_config_refs_and_project_unchanged() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    git(&s.seed, &["checkout", "-q", "main"])?;
    let project = env.add_project(&s.seed).await?;
    let mirror = env.paths.mirror(project.id);
    let different = env.source("different", 3)?;
    let inside = env.paths.home.join("inside.git");
    git(
        &env.root,
        &[
            "clone",
            "--bare",
            "-q",
            s.seed.to_str().ok_or("path")?,
            inside.to_str().ok_or("path")?,
        ],
    )?;
    let before = repo_fingerprint(&mirror)?;
    let mut sub = env.subscribe()?;
    for url in [
        crate::file_url(&different)?,
        crate::file_url(&inside)?,
        crate::file_url(&mirror)?,
        s.seed.display().to_string(),
        "--upload-pack=bad".to_owned(),
    ] {
        let error = env
            .kernel
            .projects
            .update_with_source(project.id, None, Some(url.clone()))
            .await
            .err()
            .ok_or("expected refusal")?;
        assert_eq!(error.code, ErrorCode::InvalidRequest, "{url}: {error}");
        assert_eq!(repo_fingerprint(&mirror)?, before, "{url}");
        assert_eq!(env.kernel.projects.get(project.id).await?, project);
    }
    let failed = Project {
        state: ProjectState::Failed {
            reason: "test".into(),
        },
        ..project.clone()
    };
    env.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertProject(failed.clone()))
        .await?;
    let error = env
        .kernel
        .projects
        .update_with_source(project.id, None, Some(s.url))
        .await
        .err()
        .ok_or("expected not ready")?;
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(repo_fingerprint(&mirror)?, before);
    assert_eq!(env.kernel.projects.get(project.id).await?, failed);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            expect(&mut sub, "no event", upserted(project.id))
        )
        .await
        .is_err()
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_source_accepts_related_url_moves_and_backfills_an_empty_local_repo() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    git(&s.seed, &["checkout", "-q", "main"])?;
    let project = env.add_project(&s.seed).await?;
    // Legacy update can clear local_repo; source switching restores the local source.
    env.kernel.projects.update(project.id, None).await?;
    let updated = env
        .kernel
        .projects
        .update_with_source(project.id, None, Some(s.url.clone()))
        .await?;
    assert_eq!(updated.local_repo, Some(s.seed.clone()));
    let relocated = env.root.join("relocated.git");
    git(
        &env.root,
        &[
            "clone",
            "--bare",
            "-q",
            s.remote.to_str().ok_or("path")?,
            relocated.to_str().ok_or("path")?,
        ],
    )?;
    let url = crate::file_url(&relocated)?;
    let session = Caller::Session(SessionCaller {
        session: Some(fleet_core::SessionId::new()),
        harness: None,
        evidence: Evidence::Credential,
    });
    let mut ctx = client_ctx(ClientKind::Cli, "fleet", "1.0.0");
    ctx.caller = session.clone();
    env.kernel
        .handle(
            &ctx,
            RequestBody::UpdateProject {
                id: project.id,
                local_repo: None,
                source: Some(url.clone()),
                reuse: None,
                allow_unrelated_history: false,
            },
        )
        .await?;
    let moved = env.kernel.projects.get(project.id).await?;
    assert_eq!(moved.source, ProjectSource::Remote { url: url.clone() });
    assert_eq!(
        git(
            &env.paths.mirror(project.id),
            &["remote", "get-url", "origin"]
        )?,
        url
    );
    assert_eq!(moved.local_repo, updated.local_repo);
    let fresh = env.source("unrelated-source", 3)?;
    let fresh_url = crate::file_url(&fresh)?;
    let update = RequestBody::UpdateProject {
        id: project.id,
        local_repo: None,
        source: Some(fresh_url.clone()),
        reuse: None,
        allow_unrelated_history: true,
    };
    let mirror = env.paths.mirror(project.id);
    let before = repo_fingerprint(&mirror)?;
    for caller in [
        Caller::Internal,
        Caller::Unverified {
            conflicting_session_evidence: false,
        },
        session,
    ] {
        ctx.caller = caller;
        let error = env.kernel.handle(&ctx, update.clone()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
        assert_eq!(env.kernel.projects.get(project.id).await?, moved);
        assert_eq!(repo_fingerprint(&mirror)?, before);
    }
    ctx.caller = Caller::Person;
    env.kernel.handle(&ctx, update).await?;
    assert_eq!(
        env.kernel.projects.get(project.id).await?.source,
        ProjectSource::Remote { url: fresh_url }
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_source_refuses_to_prune_the_configured_default_branch() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?; // local HEAD is wip; upstream only has main and dev.
    let project = env.add_project(&s.seed).await?;
    assert_eq!(project.default_branch, "wip");
    let mirror = env.paths.mirror(project.id);
    let before = repo_fingerprint(&mirror)?;
    let fresh = env.source("no-wip", 3)?;
    git(&fresh, &["tag", "refs/remotes/origin/wip"])?;
    let fresh_url = crate::file_url(&fresh)?;
    for (url, allow_unrelated_history) in [(s.url, false), (fresh_url, true)] {
        let error = env
            .kernel
            .projects
            .update_with_options(
                project.id,
                None,
                Some(url),
                None,
                allow_unrelated_history,
                &Caller::Person,
            )
            .await
            .err()
            .ok_or("expected refusal")?;
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(
            error.message.contains("configured default branch"),
            "{error}"
        );
        assert_eq!(repo_fingerprint(&mirror)?, before);
        assert_eq!(env.kernel.projects.get(project.id).await?, project);
    }
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_source_refuses_disguised_local_paths_and_credentials_without_events() -> TestResult {
    let env = Env::new().await?;
    let s = env.seeded()?;
    git(&s.seed, &["checkout", "-q", "main"])?;
    let project = env.add_project(&s.seed).await?;
    let mirror = env.paths.mirror(project.id);
    // NTFS forbids ':' in filenames.
    #[cfg(not(windows))]
    let disguised = env.paths.home.join("repo@local:copy.git");
    #[cfg(not(windows))]
    git(
        &env.root,
        &[
            "clone",
            "--bare",
            "-q",
            s.remote.to_str().ok_or("path")?,
            disguised.to_str().ok_or("path")?,
        ],
    )?;
    let before = repo_fingerprint(&mirror)?;
    let mut events = env.subscribe()?;
    for url in [
        #[cfg(not(windows))]
        disguised.display().to_string(),
        #[cfg(windows)]
        "C:repo@local\\copy.git".into(),
        #[cfg(windows)]
        "file:C:/repo.git".into(),
        #[cfg(windows)]
        env.paths.home.join("repo@local").display().to_string(),
        "https://name:placeholder@host/repo.git".into(),
        "https://ghp_placeholder@host/repo.git".into(),
        "ssh://git:placeholder@host/repo.git".into(),
        "https::https://name:placeholder@host/repo.git".into(),
        "https::https://host/repo.git?access_token=placeholder".into(),
        "file::/repo.git".into(),
        "https:///name:placeholder@host/repo.git".into(),
        "https:////name:placeholder@host/repo.git".into(),
        "HTTPS:///placeholder@host/repo.git".into(),
        "ssh:///git:placeholder@host/repo.git".into(),
    ] {
        let error = env
            .kernel
            .projects
            .update_with_source(project.id, None, Some(url))
            .await
            .err()
            .ok_or("expected refusal")?;
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(!error.message.contains("placeholder"));
        assert_eq!(repo_fingerprint(&mirror)?, before);
        assert_eq!(env.kernel.projects.get(project.id).await?, project);
    }
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            expect(&mut events, "no source event", upserted(project.id))
        )
        .await
        .is_err()
    );
    env.kernel.shutdown().await;
    Ok(())
}
