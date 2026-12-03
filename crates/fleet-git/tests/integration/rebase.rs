//! A rebase in progress, against real git: status keeps `branch: None` (HEAD
//! is detached) and names the branch being rebased in `rebasing`, for both
//! rebase backends and both checkout layouts, and never for `git am` or a
//! rebase of a detached HEAD.

use crate::common;

use std::path::Path;

use anyhow::Result;
use common::{add_wt, fixture, git};
use fleet_git::{Priority, status};

const P: Priority = Priority::Interactive;

/// Leaves `dir` on `branch` with one commit that conflicts with the branch
/// `onto` (both change `README` from the same start).
fn diverge(dir: &Path, branch: &str) -> Result<()> {
    let start = git(dir, &["rev-parse", "HEAD"])?;
    std::fs::write(dir.join("README"), "mine\n")?;
    git(dir, &["commit", "-q", "-am", "mine"])?;
    git(dir, &["checkout", "-q", "-b", "onto", &start])?;
    std::fs::write(dir.join("README"), "theirs\n")?;
    git(dir, &["commit", "-q", "-am", "theirs"])?;
    git(dir, &["checkout", "-q", branch])?;
    Ok(())
}

/// Runs each kind of stopped rebase in `dir` (on `branch`, set up by
/// [`diverge`]) and checks what status reports during and after it.
async fn check_rebases(fx: &common::Fixture, dir: &Path, branch: &str) -> Result<()> {
    for backend in ["--merge", "--apply"] {
        assert!(
            git(dir, &["rebase", backend, "onto"]).is_err(),
            "the {backend} rebase stops on the conflict"
        );
        let st = status(&fx.runner, dir, P).await?;
        assert_eq!(st.branch, None, "{backend}: HEAD is detached mid-rebase");
        assert_eq!(st.rebasing.as_deref(), Some(branch), "{backend}");
        assert_eq!(st.checked_out_branch(), Some(branch), "{backend}");
        assert_eq!(st.conflicted, 1, "{backend}");

        git(dir, &["rebase", "--abort"])?;
        let st = status(&fx.runner, dir, P).await?;
        assert_eq!(st.branch.as_deref(), Some(branch), "{backend}: back on it");
        assert_eq!(st.rebasing, None, "{backend}: over");
    }

    // A rebase of a detached HEAD has no branch to name.
    git(dir, &["checkout", "-q", "--detach", branch])?;
    assert!(git(dir, &["rebase", "onto"]).is_err());
    let st = status(&fx.runner, dir, P).await?;
    assert_eq!((st.branch, st.rebasing), (None, None));
    git(dir, &["rebase", "--abort"])?;

    // `git am` shares `rebase-apply` with the apply backend; it is not a
    // rebase, even on a detached HEAD.
    let patch = git(dir, &["format-patch", "-1", "--stdout", branch])?;
    let patch_file = fx.path("mine.patch");
    std::fs::write(&patch_file, format!("{patch}\n"))?;
    git(dir, &["checkout", "-q", "--detach", "onto"])?;
    assert!(git(dir, &["am", patch_file.to_str().unwrap_or_default()]).is_err());
    let st = status(&fx.runner, dir, P).await?;
    assert_eq!((st.branch, st.rebasing), (None, None), "am is not a rebase");
    git(dir, &["am", "--abort"])?;

    // Plain detached: nothing to name either.
    let st = status(&fx.runner, dir, P).await?;
    assert_eq!((st.branch, st.rebasing), (None, None));
    git(dir, &["checkout", "-q", branch])?;
    Ok(())
}

#[tokio::test]
async fn a_linked_worktree_mid_rebase_names_the_renamed_branch() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "oak").await?;
    // What the agent did: rename the fleet branch, then rebase.
    git(
        &wt,
        &["branch", "-m", "fleet/oak", "permission-mode-switching"],
    )?;
    diverge(&wt, "permission-mode-switching")?;
    check_rebases(&fx, &wt, "permission-mode-switching").await
}

#[tokio::test]
async fn a_main_checkout_mid_rebase_names_its_branch() -> Result<()> {
    // `.git` is a directory here, not a file naming an admin dir.
    let fx = fixture().await?;
    diverge(&fx.source, "main")?;
    check_rebases(&fx, &fx.source, "main").await
}
