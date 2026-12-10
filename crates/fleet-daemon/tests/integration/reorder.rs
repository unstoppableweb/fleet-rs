//! Rank persistence, writer ordering and composite worktree paging.

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

#[cfg(unix)]
use fleet_core::ProjectId;
use fleet_core::model::{Project, ProjectSource};
use fleet_core::order::Place;
use fleet_core::{Change, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::ResponseBody;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const WAIT: Duration = Duration::from_secs(30);

/// Runs a freshly written script once, so its first exec is not inside a timed
/// call, retrying while another test's fork still holds it open for writing
/// (Linux ETXTBSY, errno 26). The script answers `__warm_up__` at once.
#[cfg(unix)]
fn warm_up(path: &Path) {
    for _ in 0..500 {
        match Command::new(path).arg("__warm_up__").status() {
            Err(e) if e.raw_os_error() == Some(26) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            status => {
                assert!(status.is_ok(), "{}: {status:?}", path.display());
                return;
            }
        }
    }
    panic!("{} stayed busy (ETXTBSY) for 5 s", path.display());
}

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let output = Command::new("git")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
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

fn make_source(path: &Path) -> TestResult {
    std::fs::create_dir_all(path)?;
    git(path, &["init", "-q", "-b", "main"])?;
    std::fs::write(path.join("README"), "reorder test\n")?;
    git(path, &["add", "."])?;
    git(path, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    kernel: Arc<Kernel>,
}

impl Env {
    async fn new(git_bin: Option<PathBuf>) -> TestResult<Self> {
        let tmp = crate::common::scratch_dir()?;
        let root = tmp.path().canonicalize()?;
        #[cfg(windows)]
        let root = fleet_core::win_fs::strip_verbatim_prefix(&root);
        let config = DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            canopy_roots: Some(Vec::new()),
            git_bin,
            ..DaemonConfig::default()
        };
        let kernel = Kernel::open(
            Paths::new(root.join("fleet")),
            config,
            DriverRegistry::new(),
            Supervisor::default(),
        )
        .await?;
        Ok(Self {
            _tmp: tmp,
            root,
            kernel,
        })
    }

    fn source(&self, name: &str) -> TestResult<PathBuf> {
        let path = self.root.join("src").join(name);
        make_source(&path)?;
        path.canonicalize().map_err(Into::into)
    }

    async fn add_project(&self, source: &Path) -> Result<Project, fleet_daemon::ServiceError> {
        self.kernel
            .projects
            .add(
                &RequestCtx::internal(),
                None,
                ProjectSource::Local {
                    path: source.to_owned(),
                },
                None,
            )
            .await
    }

    fn subscribe(&self) -> TestResult<Subscription> {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .map_err(|error| format!("subscribe: {error:?}").into())
    }
}

#[cfg(unix)]
async fn expect_project_event(
    subscription: &mut Subscription,
    project: ProjectId,
) -> TestResult<fleet_core::model::Project> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, subscription.next())
            .await
            .map_err(|_| "timed out waiting for project_upserted")?;
        match delivery {
            Some(Delivery::Event(event)) => {
                if let EventBody::ProjectUpserted(row) = &*event.body
                    && row.id == project
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("event subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

async fn expect_worktree_event(
    subscription: &mut Subscription,
    worktree: WorktreeId,
) -> TestResult<fleet_core::model::Worktree> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, subscription.next())
            .await
            .map_err(|_| "timed out waiting for worktree_upserted")?;
        match delivery {
            Some(Delivery::Event(event)) => {
                if let EventBody::WorktreeUpserted(row) = &*event.body
                    && row.id == worktree
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("event subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

#[cfg(unix)]
async fn wait_for_file(path: &Path) -> TestResult {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if tokio::fs::try_exists(path).await? {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {}", path.display()).into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(unix)]
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(unix)]
struct ReleaseGate(PathBuf);

#[cfg(unix)]
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"release");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn project_update_racing_with_move_keeps_the_new_rank_in_store_and_event() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir_in("/tmp")?;
    let root = tmp.path().canonicalize()?;
    let wrapper = root.join("git-wrapper");
    let hold = root.join("hold");
    let started = root.join("started");
    let release = root.join("release");
    let source_one = root.join("src").join("one");
    let alternate_checkout = root.join("src").join("one-checkout");
    make_source(&source_one)?;
    let alternate_text = alternate_checkout
        .to_str()
        .ok_or("alternate checkout path is not UTF-8")?;
    git(
        &source_one,
        &["worktree", "add", "-q", "--detach", alternate_text, "HEAD"],
    )?;
    let source_one = source_one.canonicalize()?;
    let alternate_checkout = alternate_checkout.canonicalize()?;
    let script = format!(
        "#!/bin/sh\n\
         if [ -f {hold} ] && [ \"$(pwd)\" = {source} ]; then\n\
           case \" $* \" in\n\
             *\" rev-parse --path-format=absolute --git-common-dir \"*)\n\
               : > {started}\n\
               while [ ! -f {release} ]; do /bin/sleep 0.01; done ;;\n\
           esac\n\
         fi\n\
         exec /usr/bin/env git \"$@\"\n",
        hold = shell_quote(&hold.display().to_string()),
        source = shell_quote(&alternate_checkout.display().to_string()),
        started = shell_quote(&started.display().to_string()),
        release = shell_quote(&release.display().to_string()),
    );
    let script = script.replacen(
        "#!/bin/sh\n",
        "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\n",
        1,
    );
    std::fs::write(&wrapper, script)?;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700))?;
    warm_up(&wrapper);

    let env = Env::new(Some(wrapper)).await?;
    let first = env.add_project(&source_one).await?;
    let source_two = env.source("two")?;
    let second = env.add_project(&source_two).await?;
    let mut subscription = env.subscribe()?;

    std::fs::write(&hold, b"pause git validation")?;
    let kernel = Arc::clone(&env.kernel);
    let update_source = alternate_checkout;
    let update = tokio::spawn(async move {
        kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::UpdateProject {
                    id: first.id,
                    local_repo: Some(update_source),
                    source: None,
                    allow_unrelated_history: false,
                    reuse: None,
                },
            )
            .await
    });

    let _release_on_drop = ReleaseGate(release.clone());
    wait_for_file(&started).await?;
    let moved = env
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::MoveProject {
                project: first.id,
                anchor: second.id,
                place: Place::After,
            },
        )
        .await?;
    assert!(matches!(moved, ResponseBody::Ok));
    let moved_rank = env.kernel.projects.get(first.id).await?.rank;
    assert!(moved_rank.is_some());
    assert_eq!(
        expect_project_event(&mut subscription, first.id)
            .await?
            .rank,
        moved_rank
    );

    std::fs::write(&release, b"release")?;
    let updated = update.await??;
    let ResponseBody::Project(updated) = updated else {
        panic!("expected project response, got {updated:?}");
    };
    assert_eq!(updated.rank, moved_rank);
    assert_eq!(env.kernel.projects.get(first.id).await?.rank, moved_rank);
    assert_eq!(
        expect_project_event(&mut subscription, first.id)
            .await?
            .rank,
        moved_rank
    );
    Ok(())
}

#[tokio::test]
async fn worktree_label_event_and_cache_keep_the_moved_rank() -> TestResult {
    let env = Env::new(None).await?;
    let source = env.source("project")?;
    let project = env.add_project(&source).await?;
    let first = env
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), project.id, None, None, None)
        .await?;
    let second = env
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), project.id, None, None, None)
        .await?;
    let mut subscription = env.subscribe()?;

    let moved = env
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::MoveWorktree {
                worktree: first.worktree.id,
                anchor: second.worktree.id,
                place: Place::After,
            },
        )
        .await?;
    assert!(matches!(moved, ResponseBody::Ok));
    let moved_row = env.kernel.worktrees.get(first.worktree.id).await?;
    assert!(moved_row.rank.is_some());
    assert_eq!(
        expect_worktree_event(&mut subscription, first.worktree.id)
            .await?
            .rank,
        moved_row.rank
    );

    let updated = env
        .kernel
        .worktrees
        .update(first.worktree.id, Change::Set("rank-safe".to_owned()))
        .await?;
    assert_eq!(updated.worktree.rank, moved_row.rank);
    assert_eq!(
        env.kernel.worktrees.get(first.worktree.id).await?.rank,
        moved_row.rank
    );
    assert_eq!(
        expect_worktree_event(&mut subscription, first.worktree.id)
            .await?
            .rank,
        moved_row.rank
    );
    Ok(())
}

#[tokio::test]
async fn all_worktree_pages_follow_project_rank_across_page_boundary() -> TestResult {
    let env = Env::new(None).await?;
    let first_source = env.source("first")?;
    let second_source = env.source("second")?;
    let first_project = env.add_project(&first_source).await?;
    let second_project = env.add_project(&second_source).await?;
    let first = env
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), first_project.id, None, None, None)
        .await?;
    let second = env
        .kernel
        .worktrees
        .create(&RequestCtx::internal(), second_project.id, None, None, None)
        .await?;
    env.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::MoveProject {
                project: first_project.id,
                anchor: second_project.id,
                place: Place::After,
            },
        )
        .await?;

    let first_page = env
        .kernel
        .worktrees
        .list(None, PageRequest::first(1))
        .await?;
    assert_eq!(first_page.items.len(), 1);
    assert_eq!(first_page.items[0].worktree.id, second.worktree.id);
    let cursor = first_page
        .next
        .ok_or("first all-worktrees page has no continuation cursor")?;

    let second_page = env
        .kernel
        .worktrees
        .list(
            None,
            PageRequest {
                limit: 1,
                after: Some(cursor),
            },
        )
        .await?;
    assert_eq!(second_page.items.len(), 1);
    assert_eq!(second_page.items[0].worktree.id, first.worktree.id);
    assert!(second_page.next.is_none());
    Ok(())
}

#[tokio::test]
async fn all_worktree_pages_skip_no_project_when_the_cursor_project_moves() -> TestResult {
    let env = Env::new(None).await?;
    let mut projects = Vec::new();
    let mut worktrees = Vec::new();
    // The first project has two worktrees, so the listing resumes inside it.
    for (name, count) in [("a", 2), ("b", 1), ("c", 1)] {
        let project = env.add_project(&env.source(name)?).await?;
        for _ in 0..count {
            let created = env
                .kernel
                .worktrees
                .create(&RequestCtx::internal(), project.id, None, None, None)
                .await?;
            worktrees.push(created.worktree.id);
        }
        projects.push(project.id);
    }

    let first_page = env
        .kernel
        .worktrees
        .list(None, PageRequest::first(1))
        .await?;
    let mut seen: Vec<WorktreeId> = first_page.items.iter().map(|e| e.worktree.id).collect();
    let mut cursor = first_page.next;

    // The page's project moves past the ones the listing has not reached.
    env.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::MoveProject {
                project: projects[0],
                anchor: projects[2],
                place: Place::After,
            },
        )
        .await?;

    // One row per page, so the resumed project's rows carry cursors too.
    while let Some(after) = cursor.take() {
        let page = env
            .kernel
            .worktrees
            .list(
                None,
                PageRequest {
                    limit: 1,
                    after: Some(after),
                },
            )
            .await?;
        seen.extend(page.items.iter().map(|e| e.worktree.id));
        assert!(
            seen.len() <= 2 * worktrees.len(),
            "listing does not end: {seen:?}"
        );
        cursor = page.next;
    }
    for wt in &worktrees {
        assert!(seen.contains(wt), "worktree {wt} skipped: {seen:?}");
    }
    Ok(())
}
