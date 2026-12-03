//! Source validation, remote-only pruning and rollback against real git.

use crate::common;

use anyhow::{Context as _, Result};
use common::{add_wt, commit_file, fixture, git};
use fleet_git::{Priority, mirror, source};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn related_diverged_histories_switch_and_rollback_without_touching_worktree_heads()
-> Result<()> {
    let fx = fixture().await?;
    let upstream = fx.path("upstream");
    git(
        &fx.root,
        &[
            "clone",
            "-q",
            fx.source.to_str().context("path")?,
            upstream.to_str().context("path")?,
        ],
    )?;
    commit_file(&upstream, "upstream-change")?;
    commit_file(&fx.source, "local-change")?;
    git(&fx.source, &["branch", "local-only"])?;
    mirror::fetch(&fx.runner, &fx.mirror, Priority::Interactive).await?;
    let wt = add_wt(&fx, "keep").await?;
    git(
        &fx.mirror,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
        ],
    )?;
    let before_refs = git(
        &fx.mirror,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname) %(symref)",
        ],
    )?;
    let before_url = git(&fx.mirror, &["config", "remote.origin.url"])?;
    let head = git(&wt, &["rev-parse", "HEAD"])?;
    let scratch = fx.path("validate.git");
    let url = format!("file://{}", upstream.display());
    let guard = fx.runner.lock_repo(&fx.mirror).await;
    let previous = source::set_source(
        &fx.runner, &guard, &fx.mirror, "main", &url, &scratch, false,
    )
    .await?;
    assert!(!scratch.exists());
    assert_eq!(git(&wt, &["remote", "get-url", "origin"])?, url);
    assert_eq!(git(&wt, &["rev-parse", "HEAD"])?, head);
    assert_eq!(
        git(&fx.mirror, &["rev-parse", "refs/remotes/origin/main"])?,
        git(&upstream, &["rev-parse", "HEAD"])?
    );
    assert_eq!(
        git(
            &fx.mirror,
            &["for-each-ref", "refs/remotes/origin/local-only"]
        )?,
        ""
    );
    source::restore_source(&guard, &fx.mirror, previous).await?;
    assert_eq!(
        git(&fx.mirror, &["config", "remote.origin.url"])?,
        before_url
    );
    assert_eq!(
        git(
            &fx.mirror,
            &[
                "for-each-ref",
                "--format=%(refname) %(objectname) %(symref)"
            ]
        )?,
        before_refs
    );
    assert_eq!(git(&wt, &["rev-parse", "HEAD"])?, head);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_never_removes_a_directory_it_did_not_create() -> Result<()> {
    let fx = fixture().await?;
    let scratch = fx.path("existing");
    std::fs::create_dir(&scratch)?;
    std::fs::write(scratch.join("keep"), "existing content")?;
    let guard = fx.runner.lock_repo(&fx.mirror).await;
    let error = source::set_source(
        &fx.runner,
        &guard,
        &fx.mirror,
        "main",
        "file:///nonexistent",
        &scratch,
        false,
    )
    .await
    .err()
    .context("expected refusal")?;
    assert!(
        matches!(error, fleet_git::GitError::PathExists(_)),
        "{error}"
    );
    assert_eq!(
        std::fs::read_to_string(scratch.join("keep"))?,
        "existing content"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_switch_handles_tracking_ref_prefix_changes_and_rollback() -> Result<()> {
    for (old_branch, new_branch) in [("topic", "topic/sub"), ("topic/sub", "topic")] {
        let fx = fixture().await?;
        git(&fx.source, &["branch", old_branch])?;
        mirror::fetch(&fx.runner, &fx.mirror, Priority::Interactive).await?;
        let upstream = fx.path("upstream.git");
        git(
            &fx.root,
            &[
                "clone",
                "--bare",
                "-q",
                fx.source.to_str().context("path")?,
                upstream.to_str().context("path")?,
            ],
        )?;
        git(&upstream, &["branch", "-D", old_branch])?;
        git(&upstream, &["branch", new_branch])?;
        let wt = add_wt(&fx, "keep").await?;
        let head = git(&wt, &["rev-parse", "HEAD"])?;
        let before = git(&fx.mirror, &["for-each-ref"])?;
        let old_url = git(&fx.mirror, &["config", "remote.origin.url"])?;
        let url = format!("file://{}", upstream.display());
        let guard = fx.runner.lock_repo(&fx.mirror).await;
        let previous = source::set_source(
            &fx.runner,
            &guard,
            &fx.mirror,
            "main",
            &url,
            &fx.path("validation"),
            false,
        )
        .await?;
        let names = git(
            &fx.mirror,
            &["for-each-ref", "--format=%(refname)", "refs/remotes/origin"],
        )?;
        assert!(
            !names.lines().any(|n| n == mirror::remote_ref(old_branch)),
            "{names}"
        );
        assert!(
            names.lines().any(|n| n == mirror::remote_ref(new_branch)),
            "{names}"
        );
        assert_eq!(git(&wt, &["rev-parse", "HEAD"])?, head);
        source::restore_source(&guard, &fx.mirror, previous).await?;
        assert_eq!(git(&fx.mirror, &["for-each-ref"])?, before);
        assert_eq!(git(&fx.mirror, &["config", "remote.origin.url"])?, old_url);
        assert_eq!(git(&wt, &["rev-parse", "HEAD"])?, head);
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_fetch_restores_pruned_prefix_conflicts_and_origin() -> Result<()> {
    for (old_branch, new_branch) in [("topic", "topic/sub"), ("topic/sub", "topic")] {
        let fx = fixture().await?;
        git(&fx.source, &["branch", old_branch])?;
        mirror::fetch(&fx.runner, &fx.mirror, Priority::Interactive).await?;
        let upstream = fx.path("upstream.git");
        git(
            &fx.root,
            &[
                "clone",
                "--bare",
                "-q",
                fx.source.to_str().context("path")?,
                upstream.to_str().context("path")?,
            ],
        )?;
        git(&upstream, &["branch", "-D", old_branch])?;
        git(&upstream, &["branch", new_branch])?;
        let before = git(&fx.mirror, &["for-each-ref"])?;
        let config = std::fs::read(fx.mirror.join("config"))?;
        let script = common::fake_git(
            &fx.root,
            "case \"$*\" in *\"fetch --atomic\"*) echo 'forced fetch failure' >&2; exit 42;; esac\nexec git \"$@\"",
        )?;
        let runner = common::test_runner_with(|c| c.git_bin = script);
        let guard = runner.lock_repo(&fx.mirror).await;
        let url = format!("file://{}", upstream.display());
        let error = source::set_source(
            &runner,
            &guard,
            &fx.mirror,
            "main",
            &url,
            &fx.path("validation"),
            false,
        )
        .await
        .err()
        .context("expected forced failure")?;
        assert_eq!(error.exit_code(), Some(42));
        assert_eq!(git(&fx.mirror, &["for-each-ref"])?, before);
        assert_eq!(std::fs::read(fx.mirror.join("config"))?, config);
    }
    Ok(())
}
