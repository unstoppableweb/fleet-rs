//! Worktree labels through a real kernel and real git: setting, clearing and
//! validating them for owned and attached worktrees, the event they ride on,
//! that nothing outside fleet's own row is touched, and carrying Canopy's
//! label over when a checkout it knows is attached (without ever overwriting
//! what the user set in fleet).

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::model::{Project, ProjectSource, Worktree, WorktreeOrigin, WorktreeState};
use fleet_core::{Change, ProjectId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::RequestBody;
// Used only by Unix-only Canopy symlink tests.
#[cfg(unix)]
use fleet_protocol::response::AttachOutcome;
use fleet_protocol::response::{ResponseBody, WorktreeEntry};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Generous: macOS can take long to set a watcher up with many daemons around.
const WAIT: Duration = Duration::from_secs(90);

// ---- fixtures ---------------------------------------------------------------

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let null = if cfg!(windows) { "nul" } else { "/dev/null" };
    let hooks = if cfg!(windows) {
        "core.hooksPath=nul"
    } else {
        "core.hooksPath=/dev/null"
    };
    let mut cmd = Command::new("git");
    for k in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_PREFIX",
        "GIT_NAMESPACE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ] {
        cmd.env_remove(k);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        cmd.creation_flags(0x0800_0000);
    }
    let out = cmd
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
            hooks,
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", null)
        .env("GIT_CONFIG_NOSYSTEM", "1")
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

pub(crate) fn make_repo(dir: &Path) -> TestResult {
    std::fs::create_dir_all(dir)?;
    git(dir, &["init", "-q", "-b", "main"])?;
    std::fs::write(dir.join("README"), "hello\n")?;
    git(dir, &["add", "."])?;
    git(dir, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

fn config(canopy_roots: Option<Vec<PathBuf>>) -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        // Never the real `$HOME/.canopy`.
        canopy_roots: canopy_roots.or(Some(Vec::new())),
        ..DaemonConfig::default()
    }
}

struct Env {
    _tmp: TempDir,
    paths: Paths,
    /// The user's directory under which everything else is made.
    // Used only by Unix-only Canopy symlink tests.
    #[cfg(unix)]
    dir: PathBuf,
    kernel: Arc<Kernel>,
    /// The user's repository (main checkout) and its two linked worktrees.
    repo: PathBuf,
    wt_a: PathBuf,
    wt_b: PathBuf,
}

impl Env {
    async fn new() -> TestResult<Self> {
        Self::with(|_| Ok(config(None))).await
    }

    /// The configuration is built once the user's checkouts exist (a Canopy
    /// root has to point at them).
    async fn with(configure: impl FnOnce(&Self) -> TestResult<DaemonConfig>) -> TestResult<Self> {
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
        make_repo(&repo)?;
        let wt_a = root.join("work").join("repo-feature-a");
        let wt_b = root.join("work").join("repo-feature-b");
        for (path, branch) in [(&wt_a, "feature-a"), (&wt_b, "feature-b")] {
            git(
                &repo,
                &[
                    "worktree",
                    "add",
                    "-q",
                    "-b",
                    branch,
                    path.to_str().unwrap(),
                ],
            )?;
        }
        let paths = Paths::new(root.join("fleet"));
        // A kernel that is replaced as soon as the configuration is known.
        let kernel = open(&paths, config(None)).await?;
        let mut env = Self {
            _tmp: tmp,
            paths,
            // Used only by Unix-only Canopy symlink tests.
            #[cfg(unix)]
            dir: root,
            kernel,
            repo,
            wt_a,
            wt_b,
        };
        let wanted = configure(&env)?;
        env.kernel.shutdown().await;
        env.kernel = open(&env.paths, wanted).await?;
        Ok(env)
    }

    /// Stops the daemon and starts a new one on the same data.
    async fn restart(&mut self) -> TestResult {
        self.kernel.shutdown().await;
        self.kernel = open(&self.paths, config(None)).await?;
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

    async fn attach(&self, project: ProjectId, path: &Path) -> TestResult<WorktreeEntry> {
        Ok(self
            .kernel
            .worktrees
            .attach(&RequestCtx::internal(), project, path.to_owned(), None)
            .await?)
    }

    /// A worktree fleet made itself, ready.
    async fn owned(&self, project: ProjectId) -> TestResult<Worktree> {
        let entry = self
            .kernel
            .worktrees
            .create(&RequestCtx::internal(), project, None, None, None)
            .await?;
        let id = entry.worktree.id;
        eventually("the checkout", || async {
            self.kernel
                .worktrees
                .get(id)
                .await
                .is_ok_and(|w| w.state == WorktreeState::Ready)
        })
        .await?;
        Ok(self.kernel.worktrees.get(id).await?)
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    async fn label(&self, id: WorktreeId, change: Change<String>) -> TestResult<WorktreeEntry> {
        Ok(self.kernel.worktrees.update(id, change).await?)
    }

    async fn stored(&self, id: WorktreeId) -> Option<Worktree> {
        // The row as the store has it, not the daemon's index.
        self.kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await
            .unwrap()
    }
}

async fn open(paths: &Paths, config: DaemonConfig) -> TestResult<Arc<Kernel>> {
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
    Ok(
        fleet_daemon::test_support::open(paths.clone(), config, drivers, Supervisor::default())
            .await?,
    )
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

/// The next upsert of `id` the subscription sees.
async fn next_upsert(sub: &mut Subscription, id: WorktreeId) -> TestResult<Worktree> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| "timed out waiting for an upsert")?;
        match delivery {
            Some(Delivery::Event(j)) => {
                if let EventBody::WorktreeUpserted(w) = &*j.body
                    && w.id == id
                {
                    return Ok(w.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("bus closed".into()),
        }
    }
}

/// Whether no upsert of `id` is pending right now.
async fn quiet(sub: &mut Subscription, id: WorktreeId) -> bool {
    loop {
        match tokio::time::timeout(Duration::from_millis(150), sub.next()).await {
            Err(_) | Ok(None) => return true,
            Ok(Some(Delivery::Event(j))) => {
                if matches!(&*j.body, EventBody::WorktreeUpserted(w) if w.id == id) {
                    return false;
                }
            }
            Ok(Some(_)) => {}
        }
    }
}

fn code<T: std::fmt::Debug>(r: Result<T, fleet_daemon::ServiceError>) -> ErrorCode {
    match r {
        Ok(v) => panic!("expected an error, got {v:?}"),
        Err(e) => e.code,
    }
}

#[expect(
    clippy::ref_option,
    reason = "called with `&row.label`, a field, in every assertion"
)]
fn text(label: &Option<fleet_core::WorktreeLabel>) -> Option<&str> {
    label.as_ref().map(fleet_core::WorktreeLabel::as_str)
}

// ---- set, clear, validate, announce -------------------------------------------

#[tokio::test]
async fn a_label_is_set_cleared_validated_and_announced_for_owned_and_attached() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let owned = env.owned(project.id).await?;
    let attached = env.attach(project.id, &env.wt_a).await?.worktree;
    assert_eq!(attached.origin, WorktreeOrigin::Attached);
    assert!(owned.label.is_none() && attached.label.is_none());

    for row in [&owned, &attached] {
        let id = row.id;
        let mut sub = env.subscribe();

        // Set: trimmed, answered, announced, stored and listed.
        let entry = env.label(id, Change::Set("  Fix login  ".into())).await?;
        assert_eq!(text(&entry.worktree.label), Some("Fix login"));
        assert_eq!(entry.worktree.branch, row.branch, "the branch is untouched");
        let event = next_upsert(&mut sub, id).await?;
        assert_eq!(text(&event.label), Some("Fix login"));
        assert_eq!(
            text(&env.stored(id).await.unwrap().label),
            Some("Fix login")
        );
        assert_eq!(
            text(&env.kernel.worktrees.get(id).await?.label),
            Some("Fix login")
        );
        let listed = env
            .kernel
            .worktrees
            .list(Some(project.id), PageRequest::default())
            .await?;
        let in_list = listed.items.iter().find(|e| e.worktree.id == id).unwrap();
        assert_eq!(text(&in_list.worktree.label), Some("Fix login"));

        // The same label again, and `Keep`, change nothing and say nothing.
        env.label(id, Change::Set("Fix login".into())).await?;
        env.label(id, Change::Keep).await?;
        assert!(quiet(&mut sub, id).await, "a no-op announced a change");

        // Whitespace and `Reset` clear it; clearing what is not there is quiet.
        let cleared = env.label(id, Change::Set(" \t ".into())).await?;
        assert_eq!(cleared.worktree.label, None);
        assert_eq!(next_upsert(&mut sub, id).await?.label, None);
        assert_eq!(env.stored(id).await.unwrap().label, None);
        env.label(id, Change::Set("Again".into())).await?;
        assert_eq!(text(&next_upsert(&mut sub, id).await?.label), Some("Again"));
        env.label(id, Change::Reset).await?;
        assert_eq!(next_upsert(&mut sub, id).await?.label, None);
        env.label(id, Change::Reset).await?;
        assert!(quiet(&mut sub, id).await);

        // The rules: refused with the reason, and the label stays as it was.
        env.label(id, Change::Set("Keep me".into())).await?;
        for bad in [&"x".repeat(121), "two\nlines", "tab\there", "bidi\u{202e}"] {
            let refused = env
                .kernel
                .worktrees
                .update(id, Change::Set(bad.into()))
                .await;
            assert_eq!(code(refused), ErrorCode::InvalidRequest, "{bad:?}");
        }
        assert_eq!(
            text(&env.kernel.worktrees.get(id).await?.label),
            Some("Keep me")
        );
        // The longest allowed label is accepted, counted in characters.
        let longest = "é".repeat(120);
        let ok = env.label(id, Change::Set(longest.clone())).await?;
        assert_eq!(text(&ok.worktree.label), Some(longest.as_str()));
    }

    // An unknown worktree.
    assert_eq!(
        code(
            env.kernel
                .worktrees
                .update(WorktreeId::new(), Change::Reset)
                .await
        ),
        ErrorCode::NotFound
    );
    Ok(())
}

/// A label is fleet's own note: the attached checkout and the user's
/// repository are exactly as they were.
#[tokio::test]
async fn labelling_an_attached_worktree_touches_nothing_of_the_users() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let attached = env.attach(project.id, &env.wt_a).await?.worktree;
    let snapshot = || -> TestResult<(String, String, String, String)> {
        Ok((
            git(&env.repo, &["worktree", "list", "--porcelain"])?,
            git(&env.repo, &["for-each-ref"])?,
            git(&env.wt_a, &["status", "--porcelain", "--ignored"])?,
            std::fs::read_to_string(env.wt_a.join(".git"))?,
        ))
    };
    let before = snapshot()?;
    env.label(attached.id, Change::Set("Review spike".into()))
        .await?;
    env.label(attached.id, Change::Reset).await?;
    env.label(attached.id, Change::Set("Review spike".into()))
        .await?;
    assert_eq!(before, snapshot()?);
    assert!(before.2.is_empty(), "the checkout stayed clean: {before:?}");
    Ok(())
}

#[tokio::test]
async fn a_label_survives_a_restart_and_a_legacy_row_has_none() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let owned = env.owned(project.id).await?;
    let attached = env.attach(project.id, &env.wt_a).await?.worktree;
    let plain = env.attach(project.id, &env.wt_b).await?.worktree;
    env.label(owned.id, Change::Set("Owned one".into())).await?;
    env.label(attached.id, Change::Set("Attached one".into()))
        .await?;

    env.restart().await?;
    eventually("the worktrees", || async {
        env.kernel.worktrees.count() == 3
    })
    .await?;
    let worktrees = &env.kernel.worktrees;
    let label_of = |id| async move { worktrees.get(id).await.map(|w| w.label) };
    assert_eq!(text(&label_of(owned.id).await?), Some("Owned one"));
    assert_eq!(text(&label_of(attached.id).await?), Some("Attached one"));
    assert_eq!(label_of(plain.id).await?, None);
    // And it is editable after the restart.
    env.label(attached.id, Change::Reset).await?;
    assert_eq!(label_of(attached.id).await?, None);
    Ok(())
}

#[tokio::test]
async fn the_wire_method_answers_the_updated_worktree() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let attached = env.attach(project.id, &env.wt_a).await?.worktree;
    let answer = env
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateWorktree {
                pinned: None,
                id: attached.id,
                label: Change::Set("Over the wire".into()),
            },
        )
        .await?;
    let ResponseBody::Worktree(entry) = answer else {
        panic!("expected a worktree, got {answer:?}");
    };
    assert_eq!(text(&entry.worktree.label), Some("Over the wire"));
    Ok(())
}

// ---- Canopy's label --------------------------------------------------------------

/// A Canopy data root whose alpha workspace has one worktree, `hare`, named
/// `label`, whose checkout directory is a link to `target` (so the label is
/// found by the canonical path attach looks up).
// Creates a Canopy symlink fixture; used only by Unix-only tests.
#[cfg(unix)]
fn canopy_root(dir: &Path, target: &Path, label: &str) -> TestResult<PathBuf> {
    let root = dir.join("canopy-home").join(".canopy");
    let ws = root.join("workspaces").join("alpha");
    std::fs::create_dir_all(ws.join("worktrees"))?;
    std::fs::write(
        root.join("workspaces/index.json"),
        r##"{"version":1,"workspaces":[{"id":"alpha","name":"Alpha","type":"single-repo","color":"#808080","collapsed":false,"order":0}]}"##,
    )?;
    std::fs::write(
        ws.join("workspace.json"),
        r#"{"version":1,"type":"single-repo"}"#,
    )?;
    let rows = serde_json::json!({
        "version": 1,
        "worktrees": [{ "id": "hare", "branchName": "feature-a", "label": label }],
    });
    std::fs::write(ws.join("worktrees.json"), rows.to_string())?;
    std::os::unix::fs::symlink(target, ws.join("worktrees/hare"))?;
    Ok(root)
}

#[cfg(unix)]
#[tokio::test]
async fn attaching_a_checkout_canopy_knows_takes_its_label_for_a_new_row_only() -> TestResult {
    let env = Env::with(|env| {
        let canopy = canopy_root(&env.dir, &env.wt_a, "Redesign onboarding")?;
        Ok(config(Some(vec![canopy])))
    })
    .await?;
    let project = env.add_project().await?;
    let worktrees = &env.kernel.worktrees;
    let (wt_a, wt_b) = (env.wt_a.clone(), env.wt_b.clone());

    // The one Canopy named gets its name; the other has none.
    let a = worktrees
        .attach(&RequestCtx::internal(), project.id, wt_a.clone(), None)
        .await?;
    assert_eq!(text(&a.worktree.label), Some("Redesign onboarding"));
    let b = worktrees
        .attach(&RequestCtx::internal(), project.id, wt_b.clone(), None)
        .await?;
    assert_eq!(b.worktree.label, None);
    // Persisted on the row, not only in the answer.
    assert_eq!(
        text(&env.stored(a.worktree.id).await.unwrap().label),
        Some("Redesign onboarding")
    );

    // The user renames it in fleet; attaching again leaves their name alone.
    worktrees
        .update(a.worktree.id, Change::Set("Mine".into()))
        .await?;
    let again = worktrees
        .attach_many(&RequestCtx::internal(), project.id, vec![wt_a.clone()])
        .await?;
    let AttachOutcome::AlreadyAttached(entry) = &again[0].outcome else {
        panic!("{:?}", again[0]);
    };
    assert_eq!(text(&entry.worktree.label), Some("Mine"));

    // Clearing it on purpose sticks: Canopy's name does not come back.
    worktrees.update(a.worktree.id, Change::Reset).await?;
    worktrees
        .attach_many(&RequestCtx::internal(), project.id, vec![wt_a.clone()])
        .await?;
    assert_eq!(worktrees.get(a.worktree.id).await?.label, None);

    // Through the wire request a client's "attach all" sends, too: detach,
    // then attach both as one batch (a new row takes Canopy's name again).
    worktrees.detach(a.worktree.id, false).await?;
    let answer = env
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::AttachWorktrees {
                project: project.id,
                paths: vec![wt_a.clone(), wt_b.clone()],
            },
        )
        .await?;
    let ResponseBody::WorktreesAttached(results) = answer else {
        panic!("{answer:?}");
    };
    let label_at = |i: usize| match &results[i].outcome {
        AttachOutcome::Attached(e) | AttachOutcome::AlreadyAttached(e) => {
            e.worktree.label.as_ref().map(ToString::to_string)
        }
        AttachOutcome::Failed(e) => panic!("{e:?}"),
    };
    assert_eq!(label_at(0).as_deref(), Some("Redesign onboarding"));
    assert!(matches!(
        results[1].outcome,
        AttachOutcome::AlreadyAttached(_)
    ));
    assert_eq!(label_at(1), None);
    Ok(())
}

/// A name that is not valid for fleet is fitted, not refused, and the lookup
/// can be turned off.
#[cfg(unix)]
#[tokio::test]
async fn a_canopy_label_is_fitted_and_the_lookup_can_be_turned_off() -> TestResult {
    let long = format!("  {}\n\u{202e}tail ", "w".repeat(200));
    let env = Env::with(|env| {
        let canopy = canopy_root(&env.dir, &env.wt_a, &long)?;
        Ok(config(Some(vec![canopy])))
    })
    .await?;
    let project = env.add_project().await?;
    let label = env.attach(project.id, &env.wt_a).await?.worktree.label;
    assert_eq!(label.unwrap().as_str(), "w".repeat(120));

    // An empty list of roots is "off": a Canopy that knows the checkout is
    // not consulted.
    let off = Env::with(|env| {
        canopy_root(&env.dir, &env.wt_a, "Never seen")?;
        Ok(config(Some(Vec::new())))
    })
    .await?;
    let project = off.add_project().await?;
    assert_eq!(
        off.attach(project.id, &off.wt_a).await?.worktree.label,
        None
    );
    Ok(())
}
