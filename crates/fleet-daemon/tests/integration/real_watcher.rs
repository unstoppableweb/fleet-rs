//! One end-to-end test of the daemon with the *real* file watcher (`FSEvents`).
//!
//! The rest of the worktree tests drive the daemon with a stand-in watcher so
//! they depend on the daemon's reaction to an event and not on how late the OS
//! delivers it (see `fleet_daemon::test_support`). That leaves the wiring
//! between `fleet_git::MirrorWatcher` and the daemon covered only by
//! `fleet-git`'s own tests; this is the check that a change made right after a
//! worktree is created reaches the status the daemon serves, through
//! `Kernel::open` and the production watcher source.

#![cfg(target_os = "macos")]

use crate::test_tempdir as tempfile;

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use fleet_core::model::ProjectSource;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};

use crate::common;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn git(dir: &Path, args: &[&str]) -> TestResult<()> {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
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
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "git {args:?} in {}: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        )
        .into())
    }
}

/// A worktree created, a change made at once, and the daemon reports it with
/// nothing but the real watcher to tell it.
#[tokio::test]
async fn a_change_right_after_a_worktree_is_created_reaches_its_status() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let source = root.join("src");
    std::fs::create_dir_all(&source)?;
    git(&source, &["init", "-q", "-b", "main"])?;
    std::fs::write(source.join("README"), "hello\n")?;
    git(&source, &["add", "."])?;
    git(&source, &["commit", "-q", "-m", "initial"])?;

    let paths = Paths::new(root.join("fleet"));
    let kernel = Kernel::open(
        paths,
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            ..DaemonConfig::default()
        },
        DriverRegistry::new(),
        Supervisor::default(),
    )
    .await?;
    let ctx = fleet_daemon::ctx::RequestCtx::internal();
    let project = kernel
        .projects
        .add(&ctx, None, ProjectSource::Local { path: source }, None)
        .await?;
    // `create` returns once the mirror's watcher is up (or two seconds have
    // passed, and it finishes in the background, then rescanning).
    let wt = kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await?
        .worktree;
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)?;

    // The change goes in at once. A loaded machine's `fseventsd` can take a
    // long time to deliver, so a fresh change is made now and then (a change
    // the stream never reported cannot be recovered by waiting) until the
    // status shows one.
    let deadline = tokio::time::Instant::now() + common::EVENT_WAIT;
    let mut n = 0;
    loop {
        std::fs::write(wt.path.join(format!("staged{n}.txt")), "s")?;
        git(&wt.path, &["add", &format!("staged{n}.txt")])?;
        n += 1;
        let round = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let Ok(delivery) = tokio::time::timeout_at(round, sub.next()).await else {
                break;
            };
            if let Some(fleet_daemon::bus::Delivery::Event(j)) = delivery
                && matches!(&*j.body,
                    EventBody::WorktreeStatus { id, status, .. } if *id == wt.id && status.staged >= 1)
            {
                kernel.shutdown().await;
                return Ok(());
            }
        }
        if tokio::time::Instant::now() > deadline {
            kernel.shutdown().await;
            return Err("the status never showed the change".into());
        }
    }
}
