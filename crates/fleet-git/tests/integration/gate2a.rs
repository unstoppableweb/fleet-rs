//! Regression tests for the Gate 2a review findings that live in `fleet-git`.
#![cfg(unix)]

use crate::common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use common::{add_wt, fake_git, fixture, fixture_with, git, test_runner_with};
use fleet_git::{GitError, Priority, Reaper, mirror, status, worktree};

const P: Priority = Priority::Interactive;
const TEST_WAIT: Duration = Duration::from_secs(120);

/// A runner whose `git` is a wrapper that logs every invocation to `log` and,
/// while `slow_flag` exists, holds `fetch` until `dir/release-fetch` exists.
fn logging_runner(dir: &Path) -> Result<(fleet_git::GitRunner, std::path::PathBuf)> {
    let log = dir.join("calls.log");
    let flag = dir.join("slow-fetch");
    let release = dir.join("release-fetch");
    let body = format!(
        "echo \"$*\" >> {log}\n\
         if [ -e {flag} ]; then case \"$*\" in *\" fetch \"*) while [ ! -e {release} ]; do sleep 0.01; done;; esac; fi\n\
         exec git \"$@\"",
        log = log.display(),
        flag = flag.display(),
        release = release.display(),
    );
    let bin = fake_git(dir, &body)?;
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        c.default_timeout = Duration::from_secs(180);
    });
    Ok((runner, flag))
}

struct ReleaseOnDrop(PathBuf);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "");
    }
}

fn logged(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("calls.log")).unwrap_or_default()
}

// ---- #3: fetch must not hold the mirror lock ---------------------------------

#[tokio::test]
async fn a_slow_fetch_does_not_block_worktree_add_or_prune() -> Result<()> {
    let wrapper = tempfile::tempdir()?;
    let (runner, flag) = logging_runner(wrapper.path())?;
    let fx = fixture_with(3, runner).await?;
    std::fs::write(&flag, "")?;
    let release = wrapper.path().join("release-fetch");
    let _release = ReleaseOnDrop(release.clone());

    let fetches_before = logged(wrapper.path()).matches("fetch").count();
    let fetch = {
        let (runner, mirror) = (fx.runner.clone(), fx.mirror.clone());
        tokio::spawn(async move { mirror::fetch(&runner, &mirror, Priority::Background).await })
    };
    // The wrapper logs the fetch as it starts, then holds it until released.
    let fetch_started = tokio::time::timeout(TEST_WAIT, async {
        while logged(wrapper.path()).matches("fetch").count() <= fetches_before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if let Err(err) = fetch_started {
        std::fs::write(&release, "")?;
        let _ = fetch.await;
        return Err(err.into());
    }

    // A hang guard: an add or prune that waited for the fetch would never end,
    // because the fetch is only released after both operations complete.
    let operations = tokio::time::timeout(TEST_WAIT, async {
        let wt = add_wt(&fx, "during-fetch").await?;
        worktree::prune(&fx.runner, &fx.mirror, P).await?;
        anyhow::Ok(wt)
    })
    .await;
    let wt = match operations {
        Ok(Ok(wt)) => wt,
        Ok(Err(err)) => {
            let _ = std::fs::write(&release, "");
            let _ = fetch.await;
            return Err(err);
        }
        Err(_) => {
            std::fs::write(&release, "")?;
            let _ = fetch.await;
            return Err(anyhow::anyhow!("add + prune waited behind the fetch"));
        }
    };
    let has_readme = wt.join("README").exists();
    let fetch_stayed_blocked = !fetch.is_finished();
    std::fs::write(&release, "")?;
    fetch.await??;
    assert!(has_readme);
    assert!(fetch_stayed_blocked, "...and the fetch is still running");
    Ok(())
}

// ---- #11: no prune for errors git rejects up front ---------------------------

#[tokio::test]
async fn request_errors_do_not_pay_for_a_prune() -> Result<()> {
    let wrapper = tempfile::tempdir()?;
    let (runner, _) = logging_runner(wrapper.path())?;
    let fx = fixture_with(3, runner).await?;
    let _a = add_wt(&fx, "a").await?;
    let base = "refs/remotes/origin/main";
    let before = logged(wrapper.path()).matches("worktree prune").count();

    let err = worktree::add(&fx.runner, &fx.mirror, &fx.path("wt/b"), "fleet/a", base, P)
        .await
        .expect_err("branch exists");
    assert!(matches!(err, GitError::BranchExists(_)), "{err:?}");
    let err = worktree::add(
        &fx.runner,
        &fx.mirror,
        &fx.path("wt/c"),
        "fleet/c",
        "refs/remotes/origin/nope",
        P,
    )
    .await
    .expect_err("bad ref");
    assert!(matches!(err, GitError::BadRef(_)), "{err:?}");
    let err = worktree::add_existing_branch(&fx.runner, &fx.mirror, &fx.path("wt/d"), "fleet/a", P)
        .await
        .expect_err("in use");
    assert!(matches!(err, GitError::BranchInUse(_)), "{err:?}");

    assert_eq!(
        logged(wrapper.path()).matches("worktree prune").count(),
        before,
        "none of these may spawn `git worktree prune`"
    );
    Ok(())
}

// ---- #12: status never wanders into an enclosing repository ------------------

#[tokio::test]
async fn status_does_not_escape_into_a_parent_repository() -> Result<()> {
    let fx = fixture().await?;
    // `~/.dotfiles`-style: the directory *above* the worktrees is a repo.
    let parent = fx.path("home");
    std::fs::create_dir_all(&parent)?;
    git(&parent, &["init", "-q", "-b", "main"])?;
    std::fs::write(parent.join("rc"), "x")?;

    // A real worktree still works, whatever encloses it.
    let wt = add_wt(&fx, "real").await?;
    assert!(status(&fx.runner, &wt, P).await.is_ok());

    // A directory that is not a checkout (failed create leftovers) must be an
    // error, not the parent's status.
    let leftover = parent.join("leftover");
    std::fs::create_dir_all(&leftover)?;
    std::fs::write(leftover.join("f"), "x")?;
    let r = status(&fx.runner, &leftover, P).await;
    assert!(r.is_err(), "reported the parent repo's status: {r:?}");
    Ok(())
}

#[tokio::test]
async fn status_observed_at_is_when_the_scan_started() -> Result<()> {
    let wrapper = tempfile::tempdir()?;
    let bin = fake_git(
        wrapper.path(),
        "case \"$*\" in *\" status \"*) sleep 0.3;; esac\nexec git \"$@\"",
    )?;
    let runner = test_runner_with(|c| c.git_bin = bin);
    let fx = fixture_with(2, runner).await?;
    let wt = add_wt(&fx, "t").await?;
    let before = fleet_core::Timestamp::now();
    let st = status(&fx.runner, &wt, P).await?;
    let after = fleet_core::Timestamp::now();
    let observed = st.observed_at.expect("observed_at");
    assert!(observed >= before);
    assert!(
        after.since(observed) >= Duration::from_millis(250),
        "observed_at must precede the 300 ms scan"
    );
    Ok(())
}

// ---- #17: trash a directory we own but git does not know ---------------------

#[tokio::test]
async fn trash_path_moves_any_directory_but_trash_checkout_still_refuses() -> Result<()> {
    let fx = fixture().await?;
    let trash = fx.path("trash");
    let leftover = fx.path("wt/failed");
    std::fs::create_dir_all(leftover.join("sub"))?;
    std::fs::write(leftover.join("sub/f"), "x")?;

    assert!(matches!(
        worktree::trash_checkout(&leftover, &trash).await,
        Err(GitError::InvalidInput(_))
    ));
    assert!(leftover.exists());

    let entry = worktree::trash_path(&leftover, &trash)
        .await?
        .expect("moved");
    assert!(!leftover.exists());
    assert!(entry.join("sub/f").exists());
    assert_eq!(worktree::trash_path(&leftover, &trash).await?, None);
    Ok(())
}

// ---- #18: one reaper per trash directory -------------------------------------

#[tokio::test]
async fn shared_reapers_for_one_directory_are_one_reaper() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let trash = tmp.path().canonicalize()?.join("trash");
    std::fs::create_dir_all(&trash)?;
    let a = Reaper::shared(&trash, 2);
    let b = Reaper::shared(&trash, 7);
    let entry = trash.join("x");
    std::fs::create_dir_all(entry.join("d"))?;
    assert!(a.enqueue(entry.clone()).await);
    assert!(
        !b.enqueue(entry.clone()).await,
        "b sees a's queue: no double reap"
    );
    b.wait_idle().await;
    assert!(!entry.exists());
    assert_eq!(a.stats().deleted_total, 1);
    assert_eq!(b.stats().deleted_total, 1);

    let other = Reaper::shared(tmp.path().join("other-trash"), 2);
    assert_eq!(other.stats().deleted_total, 0, "per-directory instances");
    Ok(())
}
