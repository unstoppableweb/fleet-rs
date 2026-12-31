//! End-to-end worktree reuse contracts against real Git and a fake watcher.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

use crate::test_tempdir as tempfile;

use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Barrier;

use fleet_core::model::{
    CreatedVia, CreationKind, HarnessKind, HarnessRef, Project, ProjectSource, ProjectState,
    SessionState, Worktree, WorktreeCreation, WorktreeOrigin, WorktreeReuse, WorktreeState,
};
use fleet_core::{OperationId, ProjectId, Slug, Timestamp, WorktreeId};
use fleet_daemon::bus::{Delivery, Journaled, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::test_support::FakeWatchSource;
use fleet_daemon::worktrees::ReuseRequest;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use fleet_store::{Operation, OperationState, Store, StoreConfig, WriteCmd};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const WAIT: Duration = Duration::from_secs(60);

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    kernel: Arc<Kernel>,
}

impl Env {
    async fn new(target_tracked: bool, merge_conflict: bool) -> TestResult<Self> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let source = root.join("source");
        make_source(&source, target_tracked, merge_conflict)?;
        let paths = Paths::new(root.join("fleet"));
        let watch = FakeWatchSource::new();
        let kernel = Kernel::open_with_watch_source(
            paths.clone(),
            DaemonConfig {
                fetch_interval: Duration::from_hours(24),
                ..DaemonConfig::default()
            },
            DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            Supervisor::default(),
            watch,
        )
        .await?;
        Ok(Self {
            _tmp: tmp,
            root,
            kernel,
        })
    }

    fn ctx() -> RequestCtx {
        RequestCtx::internal()
    }

    async fn project(&self) -> TestResult<Project> {
        Ok(self
            .kernel
            .projects
            .add(
                &Self::ctx(),
                None,
                ProjectSource::Local {
                    path: self.root.join("source"),
                },
                None,
            )
            .await?)
    }

    async fn worktree(&self, project: ProjectId) -> TestResult<Worktree> {
        Ok(self
            .kernel
            .worktrees
            .create(&Self::ctx(), project, None, None, None)
            .await?
            .worktree)
    }

    fn subscribe(&self, project: ProjectId) -> TestResult<Subscription> {
        Ok(self.kernel.bus().subscribe(
            SubscriptionFilter {
                projects: vec![project],
                ..SubscriptionFilter::default()
            },
            None,
        )?)
    }
}

fn run_git(dir: &Path, args: &[&str]) -> std::io::Result<Output> {
    Command::new("git")
        .args([
            "-c",
            "user.name=fleet test",
            "-c",
            "user.email=fleet-test@example.invalid",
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
        .output()
}

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let output = run_git(dir, args)?;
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

fn make_source(path: &Path, target_tracked: bool, merge_conflict: bool) -> TestResult {
    std::fs::create_dir_all(path)?;
    git(path, &["init", "-q", "-b", "main"])?;
    std::fs::write(path.join("README"), "base\n")?;
    std::fs::write(path.join("dirty.txt"), "clean\n")?;
    std::fs::write(path.join("staged.txt"), "clean\n")?;
    std::fs::write(path.join("merge.txt"), "base\n")?;
    std::fs::write(
        path.join(".gitignore"),
        "target/\nreferences/\ncache\\[1\\]/\nscratch.log\n",
    )?;
    git(path, &["add", "."])?;
    git(path, &["commit", "-q", "-m", "base"])?;
    if target_tracked {
        git(path, &["checkout", "-q", "-b", "tracks-target"])?;
        std::fs::create_dir_all(path.join("target"))?;
        std::fs::write(path.join("target/base.txt"), "tracked target\n")?;
        git(path, &["add", "-f", "target/base.txt"])?;
        git(path, &["commit", "-q", "-m", "track target"])?;
        git(path, &["checkout", "-q", "main"])?;
        // The same root in another case: one directory on a case-insensitive
        // volume (the macOS default).
        git(path, &["checkout", "-q", "-b", "tracks-target-case"])?;
        std::fs::create_dir_all(path.join("Target"))?;
        std::fs::write(path.join("Target/case.txt"), "tracked in another case\n")?;
        git(path, &["add", "-f", "Target/case.txt"])?;
        git(path, &["commit", "-q", "-m", "track Target"])?;
        git(path, &["checkout", "-q", "main"])?;
        if path.join("Target").exists() {
            std::fs::remove_dir_all(path.join("Target"))?;
        }
        // A base with a submodule (a gitlink; no `.gitmodules` needed).
        git(path, &["checkout", "-q", "-b", "has-submodule"])?;
        let head = git(path, &["rev-parse", "HEAD"])?;
        let gitlink = format!("160000,{},vendor/sub", head.trim());
        git(path, &["update-index", "--add", "--cacheinfo", &gitlink])?;
        git(path, &["commit", "-q", "-m", "add submodule"])?;
        git(path, &["checkout", "-q", "main"])?;
    }

    if merge_conflict {
        git(path, &["checkout", "-q", "-b", "side"])?;
        std::fs::write(path.join("merge.txt"), "side\n")?;
        git(path, &["add", "merge.txt"])?;
        git(path, &["commit", "-q", "-m", "side"])?;
        git(path, &["checkout", "-q", "main"])?;
        std::fs::write(path.join("merge.txt"), "main\n")?;
        git(path, &["add", "merge.txt"])?;
        git(path, &["commit", "-q", "-m", "main"])?;
    }
    Ok(())
}

fn reuse_origin() -> WorktreeCreation {
    WorktreeCreation {
        via: CreatedVia::Cli,
        kind: CreationKind::Reuse,
        client: Some("fleet test".into()),
        session: None,
        worktree: None,
        reused_from: None,
        reused_branch: None,
        agent: false,
    }
}

fn reuse_request(project: ProjectId, worktree: Option<WorktreeId>, branch: &str) -> ReuseRequest {
    ReuseRequest {
        project,
        worktree,
        base_ref: Some("main".into()),
        branch: Some(branch.into()),
        label: None,
        create_if_none: false,
        force: false,
    }
}

fn session_in(cwd: &Path) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(cwd.to_owned()),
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
    }
}

fn git_admin(checkout: &Path) -> TestResult<PathBuf> {
    let dot_git = std::fs::read_to_string(checkout.join(".git"))?;
    let target = dot_git
        .strip_prefix("gitdir:")
        .ok_or("worktree .git file has no gitdir target")?
        .trim();
    let target = PathBuf::from(target);
    Ok(if target.is_absolute() {
        target
    } else {
        checkout.join(target)
    }
    .canonicalize()?)
}

async fn expect_event(
    sub: &mut Subscription,
    what: &str,
    predicate: impl Fn(&EventBody) -> bool,
) -> TestResult<Journaled> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match tokio::time::timeout_at(deadline, sub.next()).await? {
            Some(Delivery::Event(event)) if predicate(&event.body) => return Ok(event),
            Some(Delivery::Event(_) | Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => {
                return Err(format!("subscription lagged before {what}").into());
            }
            None => return Err(format!("event bus closed before {what}").into()),
        }
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A process that works in `path` until it is stopped.
fn holder(path: &Path, script: &str) -> TestResult<ChildGuard> {
    let mut sh = Command::new("/bin/sh");
    sh.args(["-c", script]).current_dir(path).process_group(0);
    Ok(ChildGuard(sh.spawn()?))
}

fn clean_up(path: &Path) -> TestResult {
    git(path, &["checkout", "-q", "--", "."])?;
    git(path, &["clean", "-ffdxq"])?;
    Ok(())
}

/// Git status shows none of this work, and nothing takes it without force. A
/// sparse checkout and a marked file without a change do not refuse.
#[tokio::test]
async fn work_that_git_status_does_not_show_stays() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    let svc = &env.kernel.worktrees;
    let wt = env.worktree(project.id).await?;
    let index = git_admin(&wt.path)?.join("index");
    let sh = |script: &str| -> TestResult {
        let mut sh = Command::new("/bin/sh");
        let ran = sh.args(["-ec", script]).current_dir(&wt.path).status()?;
        assert!(ran.success(), "{script}");
        Ok(())
    };
    let reuse = || {
        let request = reuse_request(project.id, Some(wt.id), "hidden");
        async move { svc.reuse(&Env::ctx(), reuse_origin(), request).await }
    };
    sh("mkdir old; echo x > old/x; git add old")?;
    git(&wt.path, &["commit", "-qm", "folder"])?;
    let cases = ["new/", "old/", "old/x", "skip-worktree", "assume-unchanged"];
    for case in cases.into_iter().chain(["scratch.log"]) {
        let (name, hide, show) = if case == "scratch.log" {
            let show = "grep mine scratch.log; rm scratch.log";
            (case, "echo mine > scratch.log".into(), show.into())
        } else if case == "old/x" {
            let show = "chmod 700 old; grep mine old/x; git checkout old/x";
            (case, "echo mine > old/x; chmod 400 old".into(), show.into())
        } else if case.ends_with('/') {
            let hide = format!("mkdir -p {case}; echo mine > {case}a; chmod 0 {case}");
            let show = format!("chmod 700 {case}; grep mine {case}a; rm {case}a");
            (case, hide, show)
        } else {
            let hide = format!("git update-index --{case} README; echo mine > README");
            let show = format!("grep mine README; git update-index --no-{case} README");
            ("README", hide, show + "; git checkout README")
        };
        svc.recycle(wt.id, true, false).await?;
        sh(&hide)?;
        let before = std::fs::read(&index)?;
        let reused = reuse().await.expect_err(case);
        svc.recycle(wt.id, false, false).await?;
        let recycled = svc.recycle(wt.id, true, false).await.expect_err(case);
        let removed = svc.remove(wt.id, false).await.expect_err(case);
        assert_eq!(std::fs::read(&index)?, before, "{case}: the marks stay");
        sh(&show)?;
        for error in [reused, recycled, removed] {
            assert!(error.message.contains(name), "{error}");
        }
    }
    let harmless = "git update-index --assume-unchanged README
        git sparse-checkout set --no-cone /README
        mkdir -p references; echo x > references/scratch.log; ln -sf README scratch.log";
    sh(harmless)?;
    svc.recycle(wt.id, true, false).await?;
    let next = reuse().await?.worktree;
    sh(harmless)?;
    svc.remove(next.id, false).await?;
    Ok(())
}

/// Git status is clean, and the text names the command that ends the operation.
/// What else Git leaves in a registration does not refuse.
#[tokio::test]
async fn an_open_git_operation_stays_until_its_owner_ends_it() -> TestResult {
    let env = Env::new(false, true).await?;
    let project = env.project().await?;
    let svc = &env.kernel.worktrees;
    let mut wt = env.worktree(project.id).await?;
    let (path, admin) = (wt.path.clone(), git_admin(&wt.path)?);
    let reuse = |id, branch| {
        let request = reuse_request(project.id, Some(id), branch);
        async move { svc.reuse(&Env::ctx(), reuse_origin(), request).await }
    };
    let run = |command: &str| run_git(&path, &command.split(' ').collect::<Vec<_>>());
    run("format-patch -1 --output=../p origin/side")?;
    for row in [
        "merge origin/side => MERGE_HEAD => merge --abort",
        "rebase origin/side => rebase-merge => rebase --abort",
        "rebase --apply origin/side => rebase-apply => rebase --abort",
        "am ../p => rebase-apply => am --abort",
        "cherry-pick origin/side => CHERRY_PICK_HEAD => cherry-pick --abort",
        "revert origin/side => REVERT_HEAD => revert --abort",
        "bisect start HEAD HEAD~1 => BISECT_LOG => bisect reset",
        "cherry-pick origin/side HEAD => sequencer => cherry-pick --quit",
        "revert origin/side HEAD => sequencer => revert --quit",
    ] {
        let (start, rest) = row.split_once(" => ").ok_or(row)?;
        let (name, end) = rest.split_once(" => ").ok_or(row)?;
        svc.recycle(wt.id, true, false).await?;
        run(start)?;
        run("checkout HEAD -- merge.txt")?;
        if name == "sequencer" {
            run("commit --allow-empty -m part")?;
        }
        assert_eq!(git(&path, &["status", "--porcelain"])?, "", "{row}");
        let reused = reuse(wt.id, "next").await.expect_err(row);
        svc.recycle(wt.id, false, false).await?;
        let recycled = svc.recycle(wt.id, true, false).await.expect_err(row);
        let removed = svc.remove(wt.id, false).await.expect_err(row);
        for text in [reused.message, recycled.message, removed.message] {
            assert!(text.contains(name) && text.contains(end), "{row}: {text}");
            assert!(text.ends_with("or let the person decide"), "{row}: {text}");
            let go_on = text.find(&end.replace("--quit", "--continue"));
            assert!(go_on.is_some() && go_on <= text.find(end), "{row}: {text}");
        }
        assert!(admin.join(name).exists(), "{row}");
        assert!(run(end)?.status.success(), "{row}");
    }
    let head = git(&path, &["rev-parse", "HEAD"])?;
    let rests = [("AUTO_MERGE", "a"), ("REBASE_HEAD", "b")];
    for (name, branch) in rests.into_iter().chain([("config.worktree", "c")]) {
        let text = if branch == "c" { "" } else { &*head };
        std::fs::write(admin.join(name), text)?;
        svc.recycle(wt.id, true, false).await?;
        wt = reuse(wt.id, branch).await.expect(name).worktree;
        std::fs::write(admin.join(name), text)?;
    }
    svc.remove(wt.id, false).await?;
    Ok(())
}

/// Also for the person. The answer names the folder that it would have taken.
#[tokio::test]
async fn a_forced_reuse_without_a_name_is_refused() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?.id;
    let wt = env.worktree(project).await?;
    env.kernel.worktrees.recycle(wt.id, true, false).await?;
    std::fs::write(wt.path.join("README"), "mine")?;
    let mut ctx = Env::ctx();
    ctx.caller = fleet_daemon::ctx::Caller::Person;
    let params = serde_json::json!({"project": project, "create_if_none": true, "force": true});
    let forced = serde_json::json!({"method": "reuse_worktree", "params": params});
    let forced = serde_json::from_value(forced)?;
    let refused = env.kernel.handle(&ctx, forced).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::InvalidRequest);
    let path = wt.path.to_string_lossy();
    assert!(refused.message.contains(&*path), "{refused}");
    assert_eq!(std::fs::read_to_string(wt.path.join("README"))?, "mine");
    // Not claimed any more, and still recycled.
    let undone = env.kernel.worktrees.recycle(wt.id, false, false).await?;
    assert_eq!(undone.worktree.recyclable_since, None);
    Ok(())
}

/// A program saves files when Fleet stops it: the reset does not start. After
/// that, a retry without force keeps all work and stops no process.
#[tokio::test]
async fn reuse_and_its_retry_keep_new_work() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    let svc = &env.kernel.worktrees;
    let wt = env.worktree(project.id).await?;
    let path = &wt.path;
    let reuse = |id, branch| {
        let request = reuse_request(project.id, Some(id), branch);
        async move { svc.reuse(&Env::ctx(), reuse_origin(), request).await }
    };
    std::fs::create_dir(path.join("references"))?;
    std::fs::write(path.join("references/scratch.log"), "ignored")?;
    svc.recycle(wt.id, true, false).await?;
    let up = env.root.join("up");
    let save = "for file in README 1 2 3 4 5 6; do echo late > $file; done; exit";
    let script = format!("trap '{save}' TERM; : > {}; sleep 60 & wait", up.display());
    let _saves = holder(path, &script)?;
    tokio::time::timeout(WAIT, async {
        while !up.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let text = reuse(wt.id, "first").await.unwrap_err().message;
    for part in [
        &*path.to_string_lossy(),
        "README",
        "and 2 more",
        "or let the person decide",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    for file in ["README", "1", "2", "3", "4", "5", "6"] {
        assert_eq!(std::fs::read_to_string(path.join(file))?, "late\n");
    }
    let ignored = std::fs::read(path.join("references/scratch.log"))?;
    assert_eq!(ignored, b"ignored");
    let rows = svc.list(Some(project.id), PageRequest::default()).await?;
    let failed = rows.items[0].worktree.clone();
    assert!(matches!(failed.state, WorktreeState::Failed { .. }));
    for case in ["new.txt", "scratch.log", "README", "git branch <name>"] {
        clean_up(path)?;
        if case.contains(' ') {
            git(path, &["checkout", "-q", "--detach"])?;
            git(path, &["commit", "-q", "--allow-empty", "-m", "mine"])?;
        } else {
            std::fs::write(path.join(case), "mine")?;
        }
        let mut idle = holder(path, "exec sleep 60")?;
        let text = reuse(failed.id, "next").await.unwrap_err().message;
        assert!(text.contains(case), "{case}: {text}");
        assert!(idle.0.try_wait()?.is_none(), "{case}: stopped a process");
        assert_eq!(svc.get(failed.id).await?.state, failed.state);
        assert!(case.contains(' ') || std::fs::read(path.join(case))? == b"mine");
    }
    git(path, &["branch", "keep"])?;
    std::fs::create_dir_all(path.join("target"))?;
    std::fs::write(path.join("target/warm"), "kept")?;
    let again = reuse(failed.id, "next").await?.worktree;
    assert_eq!(again.state, WorktreeState::Ready);
    assert!(path.join("target/warm").exists());
    Ok(())
}

/// A program that the reuse stops commits a submodule, after the preflight. The
/// status is clean, and `git clean` would delete the files in the folder.
#[tokio::test]
async fn a_late_submodule_refuses_a_reuse_and_the_worktree_can_be_removed() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    let svc = &env.kernel.worktrees;
    let wt = env.worktree(project.id).await?;
    let path = &wt.path;
    let admin = git_admin(path)?;
    let link = format!("160000,{},child", git(path, &["rev-parse", "HEAD"])?);
    git(path, &["update-index", "--add", "--cacheinfo", &link])?;
    git(path, &["commit", "-qm", "submodule"])?;
    git(path, &["branch", "late"])?;
    std::fs::copy(admin.join("index"), admin.join("index.late"))?;
    git(path, &["reset", "-q", "--hard", "HEAD~1"])?;
    std::fs::create_dir(path.join("child"))?;
    svc.recycle(wt.id, true, false).await?;
    let (up, a) = (env.root.join("up"), admin.display());
    let head = format!("echo \"ref: refs/heads/late\" > \"{a}/HEAD\"");
    let save =
        format!("(cd /; mv \"{a}/index.late\" \"{a}/index\"); {head}; echo mine > child/note");
    let script = format!(
        "trap '{save}; exit' TERM; : > {}; sleep 60 & wait",
        up.display()
    );
    let _saves = holder(path, &script)?;
    tokio::time::timeout(WAIT, async {
        while !up.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let request = reuse_request(project.id, Some(wt.id), "first");
    let refused = svc.reuse(&Env::ctx(), reuse_origin(), request).await;
    let text = refused.expect_err("a late submodule").message;
    assert!(text.contains("does not support submodules"), "{text}");
    assert_eq!(std::fs::read(path.join("child/note"))?, b"mine\n");
    let rows = svc.list(Some(project.id), PageRequest::default()).await?;
    let failed = &rows.items[0].worktree;
    assert_eq!(failed.state, WorktreeState::Failed { reason: text });
    // No reuse takes it, also not with force. A removal can.
    let mut request = reuse_request(project.id, Some(failed.id), "next");
    request.force = true;
    let refused = svc.reuse(&Env::ctx(), reuse_origin(), request).await;
    let text = refused.expect_err("force").message;
    assert!(text.contains("does not support submodules"), "{text}");
    let kept = svc.remove(failed.id, false).await;
    let kept = kept.expect_err("files in the folder").message;
    assert!(kept.contains("/child. Move its files out"), "{kept}");
    assert_eq!(std::fs::read(path.join("child/note"))?, b"mine\n");
    svc.remove(failed.id, true).await?;
    assert!(!path.exists());
    Ok(())
}

/// A removal after a failed reuse was interrupted: that ends each retry.
#[tokio::test]
async fn reuse_refuses_a_row_that_failed_in_another_way() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    let old = env.worktree(project.id).await?;
    let svc = &env.kernel.worktrees;
    svc.recycle(old.id, true, false).await?;
    let first = reuse_request(project.id, Some(old.id), "first");
    let lock = git_admin(&old.path)?.join("index.lock");
    std::fs::write(&lock, "")?;
    assert!(svc.reuse(&Env::ctx(), reuse_origin(), first).await.is_err());
    std::fs::remove_file(lock)?;
    let rows = svc.list(Some(project.id), PageRequest::default()).await?;
    let mut wt = rows.items[0].worktree.clone();
    for file in ["README", "scratch.log"] {
        std::fs::write(wt.path.join(file), "mine")?;
    }
    let op = OperationId::new();
    wt.state = WorktreeState::Removing { op };
    let row = WriteCmd::UpsertWorktree(wt.clone());
    env.kernel.deps.store.write(row).await?;
    env.kernel.shutdown().await;
    let Env { _tmp, root, kernel } = env;
    drop(kernel);
    let kernel = Kernel::open_with_watch_source(
        Paths::new(root.join("fleet")),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::default(),
        FakeWatchSource::new(),
    )
    .await?;
    let svc = &kernel.worktrees;
    let reason = tokio::time::timeout(WAIT, async {
        loop {
            if let WorktreeState::Failed { reason } = svc.get(wt.id).await?.state {
                return Ok::<_, Box<dyn std::error::Error>>(reason);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await??;
    let kept = format!(
        "removal interrupted; checkout kept at {}",
        wt.path.display()
    );
    assert!(reason.starts_with(&kept), "{reason}");
    let mut idle = holder(&wt.path, "exec sleep 60")?;
    for clean in [false, true] {
        if clean {
            clean_up(&wt.path)?;
        }
        let request = reuse_request(project.id, Some(wt.id), "next");
        let refused = svc.reuse(&Env::ctx(), reuse_origin(), request).await;
        let text = refused.unwrap_err().message;
        assert!(text.contains("did not fail in a reuse"), "{text}");
        assert!(idle.0.try_wait()?.is_none(), "stopped a process");
        for file in ["README", "scratch.log"] {
            let mine = std::fs::read(wt.path.join(file)).is_ok_and(|text| text == b"mine");
            assert_eq!(mine, !clean, "{file}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn reuse_serializes_auto_claims_and_session_leases() -> TestResult {
    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    let old = env.worktree(project.id).await?;
    let cwd = old.path.join("nested/subdir");
    std::fs::create_dir_all(&cwd)?;
    let expected_cwd = cwd.canonicalize()?;
    let session = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(&cwd))
        .await?;
    let deadline = Instant::now() + WAIT;
    let session = loop {
        let current = env.kernel.sessions.get(session.id).await?;
        if current.state == SessionState::Idle {
            break current;
        }
        if Instant::now() >= deadline {
            return Err(format!("cwd-only fake session did not open: {:?}", current.state).into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(session.worktree_id.is_none());
    assert!(session.project_id.is_none());
    assert_eq!(session.cwd, expected_cwd);
    assert!(env.kernel.sessions.live_in_worktree(old.id));

    let mut keyed = Env::ctx();
    keyed.meta.idempotency_key = Some("forced-recycle".into());
    let forced_recycle = RequestBody::RecycleWorktree {
        id: old.id,
        recyclable: true,
        force: true,
    };
    let response = env.kernel.handle(&keyed, forced_recycle.clone()).await?;
    let ResponseBody::Worktree(entry) = response else {
        return Err(format!("unexpected recycle response: {response:?}").into());
    };
    assert!(entry.worktree.recyclable_since.is_some());
    let stopped = env.kernel.sessions.get(session.id).await?;
    assert_eq!(stopped.state, SessionState::Stopped);
    assert!(stopped.worktree_id.is_none());
    assert!(stopped.project_id.is_none());
    assert_eq!(stopped.cwd, expected_cwd);
    env.kernel.worktrees.recycle(old.id, false, false).await?;

    // A retry of that forced recycle (same key) after the worktree went back
    // into use replays: it must not stop the newer task's session or mark
    // the worktree again.
    let newer = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(&cwd))
        .await?;
    let deadline = Instant::now() + WAIT;
    while env.kernel.sessions.get(newer.id).await?.state != SessionState::Idle {
        assert!(Instant::now() < deadline, "newer cwd session did not open");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let response = env.kernel.handle(&keyed, forced_recycle).await?;
    let ResponseBody::Worktree(replayed) = response else {
        return Err(format!("unexpected replay response: {response:?}").into());
    };
    assert!(replayed.worktree.recyclable_since.is_none(), "{replayed:?}");
    assert_eq!(
        env.kernel.sessions.get(newer.id).await?.state,
        SessionState::Idle
    );
    env.kernel
        .handle(
            &Env::ctx(),
            RequestBody::StopSession {
                id: newer.id,
                scope: fleet_protocol::request::StopScope::Session,
            },
        )
        .await?;

    // The same holds when the keyed call had nothing to change (the worktree
    // was already recycled): it is recorded, so its retry replays too.
    let deadline = Instant::now() + WAIT;
    while env.kernel.sessions.live_in_worktree(old.id) {
        assert!(Instant::now() < deadline, "newer cwd session did not stop");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    env.kernel.worktrees.recycle(old.id, true, false).await?;
    let mut noop_keyed = Env::ctx();
    noop_keyed.meta.idempotency_key = Some("forced-recycle-noop".into());
    let noop_recycle = RequestBody::RecycleWorktree {
        id: old.id,
        recyclable: true,
        force: true,
    };
    env.kernel.handle(&noop_keyed, noop_recycle.clone()).await?;
    env.kernel.worktrees.recycle(old.id, false, false).await?;
    let latest = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(&cwd))
        .await?;
    let deadline = Instant::now() + WAIT;
    while env.kernel.sessions.get(latest.id).await?.state != SessionState::Idle {
        assert!(Instant::now() < deadline, "latest cwd session did not open");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    env.kernel.handle(&noop_keyed, noop_recycle).await?;
    assert_eq!(
        env.kernel.sessions.get(latest.id).await?.state,
        SessionState::Idle,
        "a replayed no-op recycle must not stop the session"
    );
    env.kernel
        .handle(
            &Env::ctx(),
            RequestBody::StopSession {
                id: latest.id,
                scope: fleet_protocol::request::StopScope::Session,
            },
        )
        .await?;

    for iteration in 0..3 {
        let candidate = env.worktree(project.id).await?;
        let barrier = Arc::new(Barrier::new(2));
        let lease_barrier = Arc::clone(&barrier);
        let lease_kernel = Arc::clone(&env.kernel);
        let lease_task = tokio::spawn(async move {
            lease_barrier.wait().await;
            lease_kernel.worktrees.lease(candidate.id)
        });
        let recycle_barrier = Arc::clone(&barrier);
        let recycle_kernel = Arc::clone(&env.kernel);
        let recycle_task = tokio::spawn(async move {
            recycle_barrier.wait().await;
            recycle_kernel
                .worktrees
                .recycle(candidate.id, true, false)
                .await
        });
        let (lease_result, recycle_result) = tokio::join!(lease_task, recycle_task);
        let lease_result = lease_result?;
        let recycle_result = recycle_result?;
        assert_ne!(
            lease_result.is_ok(),
            recycle_result.is_ok(),
            "lease and recycle must not both succeed (iteration {iteration})"
        );
        if let Err(error) = &lease_result {
            assert_eq!(error.code, ErrorCode::Conflict);
        }
        if let Err(error) = &recycle_result {
            assert_eq!(error.code, ErrorCode::Conflict);
        }
        if let Ok(lease) = lease_result {
            drop(lease);
            env.kernel
                .worktrees
                .recycle(candidate.id, true, false)
                .await?;
        }
        assert!(
            env.kernel
                .worktrees
                .get(candidate.id)
                .await?
                .recyclable_since
                .is_some()
        );
        env.kernel
            .worktrees
            .recycle(candidate.id, false, false)
            .await?;

        let barrier = Arc::new(Barrier::new(2));
        let lease_barrier = Arc::clone(&barrier);
        let lease_kernel = Arc::clone(&env.kernel);
        let lease_task = tokio::spawn(async move {
            lease_barrier.wait().await;
            lease_kernel.worktrees.lease(candidate.id)
        });
        let reuse_barrier = Arc::clone(&barrier);
        let reuse_kernel = Arc::clone(&env.kernel);
        let branch = format!("reuse-lease-race-{iteration}");
        let reuse_task = tokio::spawn(async move {
            reuse_barrier.wait().await;
            // Forced: a named worktree that is not recycled is otherwise
            // refused before the claim, and the race would prove nothing.
            reuse_kernel
                .worktrees
                .reuse(
                    &RequestCtx::internal(),
                    reuse_origin(),
                    ReuseRequest {
                        force: true,
                        ..reuse_request(project.id, Some(candidate.id), &branch)
                    },
                )
                .await
        });
        let (lease_result, reuse_result) = tokio::join!(lease_task, reuse_task);
        let lease_result = lease_result?;
        let reuse_result = reuse_result?;
        assert_ne!(
            lease_result.is_ok(),
            reuse_result.is_ok(),
            "lease and reuse must not both succeed (iteration {iteration})"
        );
        if let Err(error) = &lease_result {
            assert!(matches!(
                error.code,
                ErrorCode::Conflict | ErrorCode::NotFound
            ));
        }
        if let Err(error) = &reuse_result {
            assert_eq!(error.code, ErrorCode::Conflict);
        }
        if let Ok(lease) = lease_result {
            drop(lease);
        }
    }

    // A session started by directory in a checkout, parked, must not resume
    // in that directory once a reuse gave it to a new task.
    let parked_wt = env.worktree(project.id).await?;
    let parked = env
        .kernel
        .sessions
        .create(&Env::ctx(), session_in(&parked_wt.path))
        .await?;
    let deadline = Instant::now() + WAIT;
    while env.kernel.sessions.get(parked.id).await?.state != SessionState::Idle {
        assert!(Instant::now() < deadline, "parked cwd session did not open");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // One finished turn, so the session has a conversation a fork could take.
    env.kernel
        .sessions
        .send_turn(
            &Env::ctx(),
            parked.id,
            fleet_core::event::TurnInput::text("first task"),
        )
        .await?;
    let deadline = Instant::now() + WAIT;
    loop {
        let current = env.kernel.sessions.get(parked.id).await?;
        if current.state == SessionState::Idle && current.last_turn.is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "first turn did not finish");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    env.kernel.sessions.park(parked.id).await?;
    let deadline = Instant::now() + WAIT;
    while env.kernel.sessions.live_in_worktree(parked_wt.id) {
        assert!(Instant::now() < deadline, "cwd session did not park");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    env.kernel
        .worktrees
        .recycle(parked_wt.id, true, false)
        .await?;
    let taken = env
        .kernel
        .worktrees
        .reuse(
            &RequestCtx::internal(),
            reuse_origin(),
            reuse_request(project.id, Some(parked_wt.id), "reuse-after-park"),
        )
        .await?;
    let resumed = env
        .kernel
        .sessions
        .send_turn(
            &Env::ctx(),
            parked.id,
            fleet_core::event::TurnInput::text("continue"),
        )
        .await;
    let refused = resumed.expect_err("a parked session must not resume in a reused checkout");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
    let forked = env.kernel.sessions.fork(&Env::ctx(), parked.id).await;
    let refused =
        forked.expect_err("a fork must not carry the old conversation into a reused checkout");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
    assert!(refused.message.contains("now belongs"), "{refused:?}");
    // A delegate queued for that checkout (it was planned while the old task
    // held it) is refused when it starts, not run on the new task's branch.
    let child = env
        .kernel
        .sessions
        .create_child_with(
            &Env::ctx(),
            parked.id,
            session_in(&parked_wt.path),
            fleet_daemon::sessions::ChildSpec {
                id: None,
                project: None,
                expect_checkout: Some(fleet_daemon::sessions::ExpectedCheckout(Some(parked_wt.id))),
            },
        )
        .await;
    let refused = child.expect_err("a queued delegate must not start in a reused checkout");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
    assert!(
        refused.message.contains("no longer the checkout"),
        "{refused:?}"
    );
    assert!(!env.kernel.sessions.live_in_worktree(taken.worktree.id));

    let candidate = env.worktree(project.id).await?;
    env.kernel
        .worktrees
        .recycle(candidate.id, true, false)
        .await?;
    let barrier = Arc::new(Barrier::new(8));
    let attempts = (0..8).map(|index| {
        let kernel = Arc::clone(&env.kernel);
        let start = Arc::clone(&barrier);
        let branch = format!("reuse-auto-race-{index}");
        async move {
            start.wait().await;
            kernel
                .worktrees
                .reuse(
                    &RequestCtx::internal(),
                    reuse_origin(),
                    reuse_request(project.id, None, &branch),
                )
                .await
        }
    });
    let results = futures::future::join_all(attempts).await;
    let mut winners = Vec::new();
    let mut refusals = Vec::new();
    for result in results {
        match result {
            Ok(entry) => winners.push(entry.worktree),
            Err(error) => refusals.push(error),
        }
    }
    assert_eq!(
        winners.len(),
        1,
        "exactly one request may claim the automatic recyclable worktree; refusals: {refusals:?}"
    );
    assert_eq!(refusals.len(), 7);
    assert!(
        refusals
            .iter()
            .all(|error| error.code == ErrorCode::NotFound)
    );
    assert_ne!(winners[0].id, candidate.id);
    assert_eq!(winners[0].path, candidate.path);
    assert_eq!(winners[0].slug, candidate.slug);
    assert_eq!(
        env.kernel
            .worktrees
            .get(candidate.id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn reuse_resets_checkout_preserves_warm_roots_and_orders_lifecycle_events() -> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let env = Env::new(false, true).await?;
    let project = env.project().await?;
    let mirror_url = project.mirror_path.to_string_lossy();
    git(
        &env.root.join("source"),
        &["push", mirror_url.as_ref(), "side"],
    )?;
    let policy = WorktreeReuse {
        warm_pool: Some(1),
        keep: vec!["references".into(), "cache[1]".into()],
    };
    env.kernel
        .projects
        .update_with_reuse(project.id, None, None, Some(policy))
        .await?;
    let old = env.worktree(project.id).await?;
    let base_oid = git(&old.path, &["rev-parse", "HEAD"])?;
    let admin = git_admin(&old.path)?;
    let merge = run_git(&old.path, &["merge", "side"])?;
    assert!(
        !merge.status.success(),
        "the fixture merge should be conflicted"
    );
    assert!(
        admin.join("MERGE_HEAD").exists(),
        "merge metadata was not created: status={}, stderr={}",
        merge.status,
        String::from_utf8_lossy(&merge.stderr)
    );

    std::fs::write(old.path.join("dirty.txt"), "uncommitted\n")?;
    std::fs::write(old.path.join("staged.txt"), "staged\n")?;
    git(&old.path, &["add", "staged.txt"])?;
    std::fs::write(old.path.join("untracked.txt"), "untracked\n")?;
    std::fs::write(old.path.join("scratch.log"), "ignored scratch\n")?;
    std::fs::create_dir_all(old.path.join("references"))?;
    std::fs::write(old.path.join("references/cache.bin"), "kept\n")?;
    std::fs::create_dir_all(old.path.join("cache[1]"))?;
    std::fs::write(old.path.join("cache[1]/cache.bin"), "literal keep\n")?;
    std::fs::create_dir_all(old.path.join("target/debug"))?;
    std::fs::write(old.path.join("target/debug/x"), b"warm build cache")?;
    let target = std::fs::metadata(old.path.join("target/debug/x"))?;
    let target_inode = target.ino();
    let target_bytes = std::fs::read(old.path.join("target/debug/x"))?;
    env.kernel.worktrees.recycle(old.id, true, true).await?;
    let mut events = env.subscribe(project.id)?;
    let mut holder = ChildGuard(
        Command::new("sleep")
            .arg("30")
            .current_dir(&old.path)
            .process_group(0)
            .spawn()?,
    );
    // Without force, a recycled checkout changed since (the previous task's
    // leftovers here) is refused, and one never recycled is refused outright:
    // neither has its processes killed or its files deleted.
    let refused = env
        .kernel
        .worktrees
        .reuse(
            &Env::ctx(),
            reuse_origin(),
            reuse_request(project.id, Some(old.id), "reuse-dirty-refusal"),
        )
        .await
        .expect_err("a recycled checkout changed since must need force");
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(
        refused.message.contains("changed since it was recycled"),
        "{refused}"
    );
    assert!(old.path.join("scratch.log").exists());
    let never = env.worktree(project.id).await?;
    let refused = env
        .kernel
        .worktrees
        .reuse(
            &Env::ctx(),
            reuse_origin(),
            reuse_request(project.id, Some(never.id), "reuse-never-recycled"),
        )
        .await
        .expect_err("a worktree never recycled must need force");
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(refused.message.contains("never recycled"), "{refused}");
    let mut forced = reuse_request(project.id, Some(old.id), "reuse-reset-contract");
    forced.force = true;
    let new = env
        .kernel
        .worktrees
        .reuse(&Env::ctx(), reuse_origin(), forced)
        .await?
        .worktree;
    let holder_status = holder.0.wait()?;
    assert!(
        !holder_status.success(),
        "the holder process should be swept"
    );

    let removed = expect_event(&mut events, "old worktree removal", |event| {
        matches!(event, EventBody::WorktreeRemoved { id, project: p } if *id == old.id && *p == project.id)
    })
    .await?;
    let upserted = expect_event(
        &mut events,
        "new worktree upsert",
        |event| matches!(event, EventBody::WorktreeUpserted(worktree) if worktree.id == new.id),
    )
    .await?;
    assert!(removed.cursor.seq < upserted.cursor.seq);

    assert_ne!(new.id, old.id);
    assert_eq!(new.path, old.path);
    assert_eq!(new.slug, old.slug);
    assert_eq!(new.branch, "reuse-reset-contract");
    assert_eq!(
        new.base_ref, old.base_ref,
        "reuse resolves the same project base as creation"
    );
    assert_eq!(new.state, WorktreeState::Ready);
    let created_by = new.created_by.as_ref().expect("reuse provenance");
    assert_eq!(created_by.kind, CreationKind::Reuse);
    assert_eq!(created_by.reused_from, Some(old.id));
    assert_eq!(
        env.kernel.worktrees.get(old.id).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        std::fs::read(old.path.join("target/debug/x"))?,
        target_bytes
    );
    assert_eq!(
        std::fs::metadata(old.path.join("target/debug/x"))?.ino(),
        target_inode,
        "the warm build cache stays at the same inode"
    );
    assert_eq!(
        std::fs::read(old.path.join("references/cache.bin"))?,
        b"kept\n"
    );
    assert_eq!(
        std::fs::read(old.path.join("cache[1]/cache.bin"))
            .expect("literal keep path cache[1] must survive reset"),
        b"literal keep\n"
    );
    for path in ["untracked.txt", "scratch.log"] {
        assert!(!old.path.join(path).exists(), "{path} should be removed");
    }
    assert_eq!(
        std::fs::read_to_string(old.path.join("dirty.txt"))?,
        "clean\n"
    );
    assert_eq!(
        std::fs::read_to_string(old.path.join("staged.txt"))?,
        "clean\n"
    );
    assert_eq!(
        std::fs::read_to_string(old.path.join("merge.txt"))?,
        "main\n"
    );
    assert!(
        !admin.join("MERGE_HEAD").exists(),
        "merge state was cleared"
    );
    assert_eq!(git(&old.path, &["status", "--porcelain"])?, "");
    assert_eq!(git(&old.path, &["rev-parse", "HEAD"])?, base_oid);
    assert_eq!(
        git(
            &project.mirror_path,
            &["rev-parse", "refs/heads/reuse-reset-contract"]
        )?,
        base_oid
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn reuse_refuses_tracked_keep_paths_and_replaced_gitfiles_without_touching_checkout()
-> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let env = Env::new(true, false).await?;
    let project = env.project().await?;
    git(
        &env.root.join("source"),
        &[
            "push",
            project.mirror_path.to_str().ok_or("mirror path")?,
            "tracks-target",
            "tracks-target-case",
            "has-submodule",
        ],
    )?;
    let old = env.worktree(project.id).await?;
    env.kernel.worktrees.recycle(old.id, true, false).await?;
    std::fs::create_dir_all(old.path.join("target"))?;
    let cached = old.path.join("target/base.txt");
    std::fs::write(&cached, b"warm cache, not tracked in the checkout")?;
    let cached_bytes = std::fs::read(&cached)?;
    let cached_inode = std::fs::metadata(&cached)?.ino();
    assert_eq!(git(&old.path, &["ls-files", "--", "target"])?, "");
    let mut req = reuse_request(project.id, Some(old.id), "tracked-target-refusal");
    req.base_ref = Some("tracks-target".into());
    let result = env
        .kernel
        .worktrees
        .reuse(&Env::ctx(), reuse_origin(), req)
        .await;
    assert_eq!(
        std::fs::read(&cached)?,
        cached_bytes,
        "base keep-overlap refusal must precede overwriting the cache"
    );
    assert_eq!(std::fs::metadata(&cached)?.ino(), cached_inode);
    let error = result.expect_err("a base commit cannot track a preserved path");
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("target/base.txt"), "{error}");
    let mut req = reuse_request(project.id, Some(old.id), "tracked-case-refusal");
    req.base_ref = Some("tracks-target-case".into());
    let error = env
        .kernel
        .worktrees
        .reuse(&Env::ctx(), reuse_origin(), req)
        .await
        .expect_err("a kept root differing only in case is the same directory on macOS");
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("Target/case.txt"), "{error}");
    assert_eq!(std::fs::read(&cached)?, cached_bytes);
    // Submodules are refused before the branch is reserved or the row retired.
    let mut req = reuse_request(project.id, Some(old.id), "submodule-refusal");
    req.base_ref = Some("has-submodule".into());
    let error = env
        .kernel
        .worktrees
        .reuse(&Env::ctx(), reuse_origin(), req)
        .await
        .expect_err("a base with a submodule cannot be reused onto");
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("vendor/sub"), "{error}");
    assert_eq!(
        git(
            &project.mirror_path,
            &["branch", "--list", "submodule-refusal"]
        )?,
        ""
    );
    assert!(
        env.kernel
            .worktrees
            .get(old.id)
            .await?
            .recyclable_since
            .is_some()
    );
    assert_eq!(
        git(
            &project.mirror_path,
            &["branch", "--list", "tracked-target-refusal"]
        )?,
        ""
    );
    env.kernel.shutdown().await;

    let env = Env::new(false, false).await?;
    let project = env.project().await?;
    // Commits that only a detached `HEAD` has stop a recycle and a reuse.
    let svc = &env.kernel.worktrees;
    let wt = env.worktree(project.id).await?;
    git(&wt.path, &["checkout", "-q", "--detach"])?;
    svc.recycle(wt.id, true, false).await?;
    git(&wt.path, &["commit", "-q", "--allow-empty", "-m", "mine"])?;
    let head = git(&wt.path, &["rev-parse", "HEAD"])?;
    let named = || reuse_request(project.id, Some(wt.id), "reuse-detached");
    let refused = svc.reuse(&Env::ctx(), reuse_origin(), named()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
    assert!(refused.message.contains("git branch <name>"), "{refused:?}");
    let auto = reuse_request(project.id, None, "reuse-detached");
    let skipped = svc.reuse(&Env::ctx(), reuse_origin(), auto).await;
    assert_eq!(skipped.unwrap_err().code, ErrorCode::NotFound);
    svc.recycle(wt.id, false, false).await?;
    let refused = svc.recycle(wt.id, true, false).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused:?}");
    assert_eq!(git(&wt.path, &["rev-parse", "HEAD"])?, head);
    git(&project.mirror_path, &["branch", "keep", &head])?;
    svc.recycle(wt.id, true, false).await?;
    svc.reuse(&Env::ctx(), reuse_origin(), named()).await?;
    assert_eq!(git(&project.mirror_path, &["rev-parse", "keep"])?, head);

    // A valid foreign admin prevents unrelated git failures from masking the proof.
    let old = env.worktree(project.id).await?;
    let foreign = env.worktree(project.id).await?;
    env.kernel.worktrees.recycle(old.id, true, false).await?;
    std::fs::write(old.path.join("dirty.txt"), b"owned task state")?;
    std::fs::write(foreign.path.join("README"), b"foreign task state")?;
    std::fs::create_dir_all(old.path.join("target"))?;
    std::fs::write(old.path.join("target/warm"), b"owned cache")?;
    let replacement = std::fs::read(foreign.path.join(".git"))?;
    let foreign_admin = git_admin(&foreign.path)?;
    let foreign_head = std::fs::read(foreign_admin.join("HEAD"))?;
    std::fs::write(old.path.join(".git"), &replacement)?;
    let result = env
        .kernel
        .worktrees
        .reuse(
            &Env::ctx(),
            reuse_origin(),
            ReuseRequest {
                force: true,
                ..reuse_request(project.id, Some(old.id), "replaced-gitfile-refusal")
            },
        )
        .await;
    let retained = env
        .kernel
        .worktrees
        .get(old.id)
        .await
        .expect("ownership proof must run before row retirement");
    assert!(retained.recyclable_since.is_some());
    assert_eq!(std::fs::read(old.path.join(".git"))?, replacement);
    assert_eq!(
        std::fs::read(old.path.join("dirty.txt"))?,
        b"owned task state"
    );
    assert_eq!(std::fs::read(old.path.join("target/warm"))?, b"owned cache");
    assert_eq!(
        std::fs::read(foreign.path.join("README"))?,
        b"foreign task state"
    );
    assert_eq!(std::fs::read(foreign_admin.join("HEAD"))?, foreign_head);
    let error = result.expect_err("a replaced .git file cannot prove ownership");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("ownership proof"), "{error}");
    assert_eq!(
        git(
            &project.mirror_path,
            &["branch", "--list", "replaced-gitfile-refusal"]
        )?,
        ""
    );
    env.kernel.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn restart_recovers_a_creating_reuse_from_its_durable_intent() -> TestResult {
    restart_reuse("clean").await
}

#[tokio::test]
async fn restart_recovers_worktree_reuse_beside_an_unreadable_registration() -> TestResult {
    restart_reuse("unreadable sibling").await
}

#[tokio::test]
async fn restart_keeps_the_files_of_a_reuse_with_a_relative_registration() -> TestResult {
    restart_reuse("relative").await
}

#[tokio::test]
async fn restart_keeps_work_in_an_interrupted_reuse() -> TestResult {
    for case in [
        "README",
        "scratch.log",
        "git branch <name>",
        "registration ",
        "MERGE_HEAD",
    ] {
        Box::pin(restart_reuse(case)).await?;
    }
    Ok(())
}

/// `case` is what the reason names if the checkout has to stay.
async fn restart_reuse(case: &str) -> TestResult {
    use std::os::unix::fs::MetadataExt as _;

    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let source = root.join("source");
    make_source(&source, false, false)?;
    let paths = Paths::new(root.join("fleet"));
    paths.create_private_dirs()?;

    let project_id = ProjectId::new();
    let project = Project {
        rank: None,
        id: project_id,
        slug: Slug::generate(),
        name: "restart reuse".into(),
        source: ProjectSource::Local {
            path: source.clone(),
        },
        mirror_path: paths.mirror(project_id),
        default_branch: "main".into(),
        local_repo: Some(source.clone()),
        state: ProjectState::Ready,
        created_at: Timestamp::now(),
        reuse: WorktreeReuse::default(),
    };
    git(
        &root,
        &[
            "clone",
            "--bare",
            source.to_str().unwrap(),
            project.mirror_path.to_str().unwrap(),
        ],
    )?;
    let old_slug = Slug::generate();
    let old = Worktree {
        pinned: false,
        rank: None,
        id: WorktreeId::new(),
        project_id,
        slug: old_slug.clone(),
        branch: "old-reuse-row".into(),
        base_ref: "main".into(),
        base_branch: None,
        path: paths
            .worktrees
            .join(project.slug.as_str())
            .join(old_slug.as_str()),
        state: WorktreeState::Ready,
        created_at: Timestamp::now(),
        origin: WorktreeOrigin::Owned,
        label: None,
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Cli,
            kind: CreationKind::Create,
            client: None,
            session: None,
            worktree: None,
            reused_from: None,
            reused_branch: None,
            agent: false,
        }),
        recyclable_since: Some(Timestamp::now()),
        group: None,
    };
    std::fs::create_dir_all(old.path.parent().ok_or("worktree has no parent")?)?;
    git(
        &project.mirror_path,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            old.branch.as_str(),
            old.path.to_str().unwrap(),
            "main",
        ],
    )?;
    let admin_path = git_admin(&old.path)?;
    let admin = admin_path
        .file_name()
        .ok_or("worktree admin directory has no name")?
        .to_string_lossy()
        .into_owned();
    let base_oid = git(&project.mirror_path, &["rev-parse", "main"])?;
    let branch = "restart-reuse";
    git(&project.mirror_path, &["branch", branch, &base_oid])?;

    let clean = matches!(case, "clean" | "unreadable sibling");
    if case.contains("<name>") {
        git(&old.path, &["checkout", "-q", "--detach"])?;
        git(&old.path, &["commit", "-q", "--allow-empty", "-m", "mine"])?;
    } else if !clean {
        let file = if case == "README" {
            case
        } else {
            "scratch.log"
        };
        std::fs::write(old.path.join(file), "mine")?;
    }
    let mut idle = holder(&old.path, "exec sleep 60")?;
    let target = old.path.join("target/debug/x");
    let target_bytes = b"warm recovery cache".to_vec();
    std::fs::create_dir_all(target.parent().ok_or("cache file has no parent")?)?;
    std::fs::write(&target, &target_bytes)?;
    let target_inode = std::fs::metadata(&target)?.ino();
    if case == "unreadable sibling" {
        std::fs::create_dir_all(project.mirror_path.join("worktrees/other/gitdir"))?;
    } else if case == "MERGE_HEAD" {
        std::fs::write(admin_path.join(case), format!("{base_oid}\n"))?;
    } else if case.contains("registration") {
        std::fs::remove_file(admin_path.join("gitdir"))?;
        std::os::unix::fs::symlink("gitdir", admin_path.join("gitdir"))?;
    } else if case == "relative" {
        let path = old.path.strip_prefix(&paths.home)?.display();
        let link = format!("../../../../{path}/.git\n");
        std::fs::write(admin_path.join("gitdir"), link)?;
    }

    let op_id = OperationId::new();
    let now = Timestamp::now();
    let new = Worktree {
        id: WorktreeId::new(),
        branch: branch.into(),
        base_ref: "main".into(),
        state: WorktreeState::Creating { op: op_id },
        created_at: now,
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Cli,
            kind: CreationKind::Reuse,
            client: None,
            session: None,
            worktree: None,
            reused_from: Some(old.id),
            reused_branch: None,
            agent: false,
        }),
        recyclable_since: None,
        group: None,
        ..old.clone()
    };
    let operation = Operation {
        id: op_id,
        kind: "worktree.reuse".into(),
        idempotency_key: None,
        state: OperationState::Running,
        data: serde_json::json!({
            "old": old.id,
            "new": new.id,
            "path": new.path,
            "branch": branch,
            "base_oid": base_oid,
            "keep": ["target"],
            "admin": admin,
        }),
        created_at: now,
        updated_at: now,
    };
    {
        let store = Store::open(&paths.db, StoreConfig::default())?;
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertProject(project.clone()),
                WriteCmd::UpsertOperation(operation),
                WriteCmd::UpsertWorktree(new.clone()),
            ]))
            .await?;
    }

    let watch = FakeWatchSource::new();
    let kernel = Kernel::open_with_watch_source(
        paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
        watch,
    )
    .await?;
    let deadline = Instant::now() + WAIT;
    let recovered = loop {
        let row = kernel.worktrees.get(new.id).await?;
        match &row.state {
            WorktreeState::Ready => break row,
            WorktreeState::Failed { reason } if !clean => {
                let named = if case == "relative" {
                    "not absolute"
                } else {
                    case
                };
                assert!(reason.contains(named), "{case}: {reason}");
                assert!(idle.0.try_wait()?.is_none(), "{case}: stopped a process");
                let mine = ["README", "scratch.log"]
                    .map(|file| std::fs::read(old.path.join(file)).unwrap_or_default());
                assert!(case.contains("<name>") || mine.contains(&b"mine".to_vec()));
                kernel.shutdown().await;
                return Ok(());
            }
            WorktreeState::Failed { reason } => {
                return Err(format!("reuse recovery failed: {reason}").into());
            }
            _ if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            state => return Err(format!("reuse recovery timed out in {state:?}").into()),
        }
    };
    assert!(clean, "the checkout must stay");
    assert_eq!(recovered.path, old.path);
    assert_eq!(recovered.branch, branch);
    assert_eq!(git(&recovered.path, &["rev-parse", "HEAD"])?, base_oid);
    assert_eq!(
        git(&recovered.path, &["symbolic-ref", "--short", "HEAD"])?,
        branch
    );
    assert_eq!(
        std::fs::read_to_string(recovered.path.join("README"))?,
        "base\n"
    );
    assert_eq!(std::fs::read(&target)?, target_bytes);
    assert_eq!(std::fs::metadata(&target)?.ino(), target_inode);
    let recovered_op = kernel
        .deps
        .store
        .read(move |conn| fleet_store::operations::get(conn, op_id))
        .await?
        .expect("reuse operation row");
    assert_eq!(recovered_op.state, OperationState::Succeeded);
    kernel.shutdown().await;
    Ok(())
}
