//! Diff counts, cache reuse, bounded untracked reads, and measured spawn cost.

use crate::common;

use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use common::{add_wt, fixture, git};
use compact_str::CompactString;
use fleet_git::diffstat::{DiffBase, DiffCache, DiffInputs};
use fleet_git::{GitCall, Priority, StatusScheduler, status, status_with_diff};
use tokio::sync::mpsc;

const P: Priority = Priority::Visible;

#[tokio::test]
async fn unrelated_history_has_a_cached_empty_committed_diff() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "orphan").await?;
    let diff_base = base(&wt)?;
    git(&wt, &["checkout", "--orphan", "unrelated"])?;
    git(&wt, &["rm", "-rf", "."])?;
    std::fs::write(wt.join("orphan.txt"), "unrelated\n")?;
    git(&wt, &["add", "."])?;
    git(&wt, &["commit", "-qm", "unrelated root"])?;
    let (first, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert_eq!(first.branch.as_deref(), Some("unrelated"));
    assert!(
        first
            .diff
            .as_ref()
            .context("orphan diff")?
            .committed
            .is_empty()
    );
    let before = fx.runner.stats().spawned_total;
    let (again, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache,
        },
    )
    .await?;
    assert_eq!(again.diff, first.diff);
    assert_eq!(
        fx.runner.stats().spawned_total - before,
        1,
        "no merge base is cached"
    );
    Ok(())
}

#[tokio::test]
async fn deepening_shallow_history_recomputes_a_missing_merge_base() -> Result<()> {
    let fx = fixture().await?;
    git(&fx.source, &["checkout", "-qb", "feature"])?;
    std::fs::write(fx.source.join("feature.txt"), "one\ntwo\n")?;
    git(&fx.source, &["add", "."])?;
    git(&fx.source, &["commit", "-qm", "feature"])?;
    git(&fx.source, &["checkout", "-q", "main"])?;
    common::commit_file(&fx.source, "main.txt")?;
    let clone = fx.path("shallow");
    git(
        &fx.root,
        &[
            "clone",
            "--depth=1",
            "--no-single-branch",
            &format!("file://{}", fx.source.display()),
            clone.to_str().context("clone path")?,
        ],
    )?;
    let wt = fx.path("shallow-worktree");
    git(
        &clone,
        &[
            "worktree",
            "add",
            "-b",
            "feature",
            wt.to_str().context("worktree path")?,
            "origin/feature",
        ],
    )?;
    let mut inputs = DiffInputs {
        base: Some(base(&wt)?),
        ..DiffInputs::default()
    };
    let mut first_head = None;
    for _ in 0..2 {
        let before = fx.runner.stats().spawned_total;
        let (status, cache) = status_with_diff(&fx.runner, &wt, P, inputs.clone()).await?;
        assert!(
            status
                .diff
                .as_ref()
                .context("shallow diff")?
                .committed
                .is_empty()
        );
        assert!(
            !cache
                .committed
                .as_ref()
                .context("committed provenance")?
                .reusable
        );
        assert_eq!(
            fx.runner.stats().spawned_total - before,
            2,
            "status and a fresh diff while shallow"
        );
        first_head = status.head;
        inputs.cache = cache;
    }
    git(&clone, &["fetch", "--unshallow"])?;
    assert_eq!(
        base(&wt)?,
        inputs.base.clone().context("base")?,
        "base did not move"
    );
    let before = fx.runner.stats().spawned_total;
    let (status, cache) = status_with_diff(&fx.runner, &wt, P, inputs).await?;
    assert_eq!(status.head, first_head, "HEAD did not move");
    assert_eq!(status.diff.context("deepened diff")?.committed.added, 2);
    assert!(cache.committed.context("complete history cache")?.reusable);
    assert_eq!(
        fx.runner.stats().spawned_total - before,
        2,
        "deepening must recompute committed stats"
    );
    Ok(())
}

fn base(worktree: &Path) -> Result<DiffBase> {
    Ok(DiffBase {
        reference: CompactString::from("origin/main"),
        oid: CompactString::from(git(worktree, &["rev-parse", "refs/remotes/origin/main"])?),
    })
}

#[tokio::test]
async fn invalid_base_preserves_fresh_status_previous_diff_and_cache() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "bad-base").await?;
    std::fs::write(wt.join("README"), "hello\nprevious\n")?;
    let (previous, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            base: Some(base(&wt)?),
            ..DiffInputs::default()
        },
    )
    .await?;
    std::fs::write(wt.join("README"), "hello\nnew staged value\n")?;
    git(&wt, &["add", "README"])?;
    for previous_diff in [None, previous.diff] {
        let inputs = DiffInputs {
            base: Some(DiffBase {
                reference: "origin/main".into(),
                oid: "0".repeat(40).into(),
            }),
            previous_diff: previous_diff.clone(),
            cache: cache.clone(),
        };
        let (fresh, unchanged) = status_with_diff(&fx.runner, &wt, P, inputs).await?;
        assert_eq!(fresh.staged, 1);
        assert_eq!(fresh.unstaged, 0);
        assert_eq!(fresh.diff, previous_diff);
        assert_eq!(unchanged, cache);
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn fifo_does_not_block_a_status_scan_or_count_as_a_file() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "fifo").await?;
    assert!(
        Command::new("mkfifo")
            .arg(wt.join("pipe"))
            .status()?
            .success()
    );
    std::fs::write(wt.join("good.txt"), "one\ntwo\n")?;
    // A hang guard: the status scan runs git as child processes.
    let (status, _) = tokio::time::timeout(
        Duration::from_secs(30),
        status_with_diff(&fx.runner, &wt, P, DiffInputs::default()),
    )
    .await??;
    let diff = status.diff.context("FIFO scan still produces diff stats")?;
    assert_eq!((diff.uncommitted.added, diff.uncommitted.files), (2, 1));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_untracked_file_is_a_lower_bound_and_other_files_are_counted() -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let fx = fixture().await?;
    let wt = add_wt(&fx, "unreadable").await?;
    let unreadable = wt.join("unreadable.txt");
    std::fs::write(&unreadable, "cannot read\n")?;
    std::fs::write(wt.join("good.txt"), "one\ntwo\n")?;
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000))?;
    let scan = status_with_diff(&fx.runner, &wt, P, DiffInputs::default()).await;
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o600))?;
    let diff = scan?
        .0
        .diff
        .context("unreadable file must not discard the diff")?;
    assert_eq!(diff.uncommitted.files, 2);
    if !rustix::process::geteuid().is_root() {
        assert!(diff.untracked_capped);
        assert_eq!(diff.uncommitted.added, 2);
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn restoring_untracked_permissions_invalidates_the_cached_lower_bound() -> Result<()> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    if rustix::process::geteuid().is_root() {
        return Ok(());
    }
    let fx = fixture().await?;
    let wt = add_wt(&fx, "permission-cache").await?;
    let file = wt.join("unreadable.txt");
    std::fs::write(&file, "one\ntwo\n")?;
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000))?;
    let before = std::fs::metadata(&file)?;
    let scan = status_with_diff(&fx.runner, &wt, P, DiffInputs::default()).await;
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644))?;
    let (status, cache) = scan?;
    let old = status.diff.context("unreadable lower bound")?;
    assert!(old.untracked_capped);
    assert_eq!(old.uncommitted.added, 0);
    assert!(
        cache.uncommitted.is_some(),
        "flat untracked path is cacheable"
    );
    let after = std::fs::metadata(&file)?;
    assert_eq!(
        (before.mtime(), before.mtime_nsec(), before.len()),
        (after.mtime(), after.mtime_nsec(), after.len())
    );
    let spawns = fx.runner.stats().spawned_total;
    let (status, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: Some(old),
            cache,
            ..DiffInputs::default()
        },
    )
    .await?;
    let diff = status.diff.context("readable diff")?;
    assert!(!diff.untracked_capped);
    assert_eq!((diff.uncommitted.added, diff.uncommitted.files), (2, 1));
    assert_eq!(
        fx.runner.stats().spawned_total - spawns,
        2,
        "status and untracked listing rerun; untracked-only status skips `git diff HEAD`"
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn untracked_edit_during_scan_discards_the_count() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "untracked-edit").await?;
    std::fs::write(wt.join("README"), "hello\ntracked\n")?;
    std::fs::create_dir(wt.join("notes"))?;
    let file = wt.join("notes/file");
    std::fs::write(&file, "one\n")?;
    let wrapper = common::fake_git(
        &fx.root,
        r#"for arg do if [ "$arg" = diff ]; then echo two >> notes/file; fi; done
exec git "$@""#,
    )?;
    let runner = common::test_runner_with(|config| config.git_bin = wrapper);
    let (status, cache) = status_with_diff(&runner, &wt, P, DiffInputs::default()).await?;
    assert_eq!(std::fs::read_to_string(file)?, "one\ntwo\n");
    assert!(cache.uncommitted.is_none());
    assert!(status.diff.context("partial diff")?.untracked_capped);
    let inputs = DiffInputs {
        cache,
        ..DiffInputs::default()
    };
    let (next, cache) = status_with_diff(&fx.runner, &wt, P, inputs).await?;
    assert_eq!(next.diff.context("stable diff")?.uncommitted.added, 3);
    assert!(cache.uncommitted.is_some());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn partial_diff_failures_keep_fresh_committed_counts_and_retry_on_the_next_scan() -> Result<()>
{
    use std::os::unix::fs::PermissionsExt as _;

    for failure in ["uncommitted", "ls-files"] {
        let fx = fixture().await?;
        let wt = add_wt(&fx, failure).await?;
        let diff_base = base(&wt)?;
        std::fs::write(wt.join("README"), "hello\nprevious\n")?;
        let (previous, cache) = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                base: Some(diff_base.clone()),
                ..DiffInputs::default()
            },
        )
        .await?;
        std::fs::write(wt.join("new-commit.txt"), "committed\n")?;
        git(&wt, &["add", "new-commit.txt"])?;
        git(&wt, &["commit", "-qm", "new HEAD"])?;
        std::fs::write(wt.join("README"), "hello\nmodified\n")?;
        std::fs::write(wt.join("untracked.txt"), "untracked\n")?;
        let wrapper = fx.root.join("fail-git");
        let action = if failure == "uncommitted" {
            "if [ \"$prev\" = HEAD ] && [ \"$last\" = -- ]; then echo 'forced diff failure' >&2; exit 42; fi"
        } else {
            "if [ \"$listing\" = yes ]; then echo 'forced ls-files failure' >&2; exit 42; fi"
        };
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n[ \"$1\" = __warm_up__ ] && exit 0\nlisting=no\nfor arg do prev=\"$last\"; last=\"$arg\"; [ \"$arg\" = ls-files ] && listing=yes; done\n{action}\nexec git \"$@\"\n"
            ),
        )?;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
        common::warm_up(&wrapper)?;
        let failing = common::test_runner_with(|config| config.git_bin = wrapper);
        let inputs = DiffInputs {
            base: Some(diff_base),
            previous_diff: previous.diff.clone(),
            cache: cache.clone(),
        };
        let (fresh, updated) = status_with_diff(&failing, &wt, P, inputs.clone()).await?;
        assert_eq!(fresh.unstaged, 1, "{failure}");
        assert_eq!(fresh.untracked, 1, "{failure}");
        assert_ne!(fresh.head, previous.head, "{failure}");
        let partial = fresh.diff.context("partial diff")?;
        assert_eq!(partial.committed.added, 1, "{failure}");
        assert_eq!(
            partial.uncommitted,
            previous.diff.context("previous diff")?.uncommitted
        );
        assert!(updated.uncommitted.is_none(), "{failure}");
        let (recovered, _) = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: Some(partial),
                cache: updated,
                ..inputs
            },
        )
        .await?;
        let diff = recovered.diff.context("retry diff")?;
        assert_eq!(diff.committed.added, 1, "{failure}");
        assert_eq!(diff.uncommitted.added, 2, "{failure}");
    }
    Ok(())
}

#[tokio::test]
async fn committed_staged_unstaged_and_untracked_lines_are_split() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "diff-counts").await?;
    let diff_base = base(&wt)?;

    std::fs::write(wt.join("committed.txt"), "one\ntwo\n")?;
    git(&wt, &["add", "committed.txt"])?;
    git(&wt, &["commit", "-q", "-m", "committed lines"])?;

    std::fs::write(wt.join("dirty.txt"), "one\ntwo\n")?;
    git(&wt, &["add", "dirty.txt"])?;
    std::fs::write(wt.join("dirty.txt"), "one\ntwo\nthree")?;
    std::fs::write(wt.join("untracked.txt"), "alpha\nbeta")?;

    let (status, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let diff = status.diff.context("diff stats")?;
    assert_eq!(diff.base, "origin/main");
    assert_eq!(
        (
            diff.committed.added,
            diff.committed.removed,
            diff.committed.files
        ),
        (2, 0, 1)
    );
    assert_eq!(
        (
            diff.uncommitted.added,
            diff.uncommitted.removed,
            diff.uncommitted.files
        ),
        (5, 0, 2)
    );
    assert!(!diff.untracked_capped);
    Ok(())
}

#[tokio::test]
async fn cached_clean_and_dirty_rescans_spawn_only_status() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "cache-spawns").await?;
    let diff_base = base(&wt)?;
    let (clean, mut cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert!(!clean.is_dirty());

    let before = fx.runner.stats().spawned_total;
    let clean_start = Instant::now();
    let (clean_again, next) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache,
        },
    )
    .await?;
    let clean_elapsed = clean_start.elapsed();
    cache = next;
    assert_eq!(fx.runner.stats().spawned_total - before, 1);
    assert_eq!(clean.diff, clean_again.diff);

    std::fs::write(wt.join("README"), "hello\nchanged\n")?;
    let (dirty, dirty_cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache,
        },
    )
    .await?;
    assert!(dirty.is_dirty());
    let before = fx.runner.stats().spawned_total;
    let dirty_start = Instant::now();
    let (dirty_again, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache: dirty_cache,
        },
    )
    .await?;
    let dirty_elapsed = dirty_start.elapsed();
    assert_eq!(fx.runner.stats().spawned_total - before, 1);
    assert_eq!(dirty.diff, dirty_again.diff);

    let status_start = Instant::now();
    let status_before = fx.runner.stats().spawned_total;
    let _ = status(&fx.runner, &wt, P).await?;
    let status_elapsed = status_start.elapsed();
    let status_spawns = fx.runner.stats().spawned_total - status_before;
    eprintln!(
        "diffstat benchmark (single scan): clean_cached={clean_elapsed:?}/1 spawn, dirty_cached={dirty_elapsed:?}/1 spawn, status_only={status_elapsed:?}/{status_spawns} spawn"
    );
    assert_eq!(status_spawns, 1);
    Ok(())
}

#[tokio::test]
async fn collapsed_untracked_directory_is_rescanned_after_inner_edit() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "untracked-dir").await?;
    let diff_base = base(&wt)?;
    let dir = wt.join("new-dir");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("note.txt"), "first\n")?;

    let (first, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert_eq!(
        first.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(1)
    );
    assert!(cache.uncommitted.is_some());

    std::fs::write(dir.join("note.txt"), "first\nsecond\nthird\n")?;
    let (second, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache,
        },
    )
    .await?;
    assert_eq!(
        second.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(3)
    );
    let (third, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: second.diff,
            base: Some(base(&wt)?),
            cache,
        },
    )
    .await?;
    assert_eq!(
        third.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(3)
    );
    std::fs::write(dir.join("added.txt"), "fourth\n")?;
    let (added, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: third.diff,
            base: Some(base(&wt)?),
            cache,
        },
    )
    .await?;
    assert_eq!(
        added.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(4),
        "an added expanded path invalidates the cached line count"
    );
    std::fs::remove_file(dir.join("added.txt"))?;
    let (deleted, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: added.diff,
            base: Some(base(&wt)?),
            cache,
        },
    )
    .await?;
    assert_eq!(
        deleted.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(3),
        "a deleted expanded path invalidates the cached line count"
    );
    Ok(())
}

#[tokio::test]
async fn untracked_only_changes_skip_the_tracked_diff_spawn() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "untracked-only").await?;
    let diff_base = base(&wt)?;
    let (_, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            base: Some(diff_base.clone()),
            ..DiffInputs::default()
        },
    )
    .await?;
    std::fs::write(wt.join("new-file.txt"), "one\ntwo\n")?;

    let before = fx.runner.stats().spawned_total;
    let (status, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            base: Some(diff_base),
            cache,
            ..DiffInputs::default()
        },
    )
    .await?;
    assert_eq!(
        status.diff.as_ref().map(|diff| diff.uncommitted.added),
        Some(2)
    );
    assert_eq!(
        fx.runner.stats().spawned_total - before,
        2,
        "status and the untracked listing run; `git diff HEAD` is skipped"
    );
    Ok(())
}

#[tokio::test]
async fn long_untracked_listing_is_bounded_and_still_produces_diff_stats() -> Result<()> {
    const MAX_LISTING_BYTES: usize = 200 * 4096;
    const FILES: usize = 5_000;

    let fx = fixture().await?;
    let wt = add_wt(&fx, "bounded-listing").await?;
    let dir = wt.join("untracked");
    std::fs::create_dir(&dir)?;
    let long_suffix = "x".repeat(180);
    for index in 0..FILES {
        std::fs::write(dir.join(format!("f{index:06}-{long_suffix}")), b"")?;
    }

    let listing = tokio::time::timeout(
        Duration::from_secs(30),
        fx.runner.run(
            GitCall::new(["ls-files", "--others", "--exclude-standard", "-z"])
                .cwd(wt.clone())
                .stdout_nul_records(MAX_LISTING_BYTES),
        ),
    )
    .await??;
    let captured_names = listing
        .stdout
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty())
        .count();
    assert!(listing.stdout_capped, "5,000 paths must exceed the cap");
    assert!(listing.stdout.len() <= MAX_LISTING_BYTES);
    assert!(listing.stdout.ends_with(&[0]));
    assert!(captured_names > 200);
    eprintln!(
        "bounded ls-files captured {} bytes across {} complete filenames (limit {MAX_LISTING_BYTES})",
        listing.stdout.len(),
        captured_names
    );

    let status = tokio::time::timeout(
        Duration::from_secs(30),
        status_with_diff(&fx.runner, &wt, P, DiffInputs::default()),
    )
    .await??
    .0;
    let diff = status
        .diff
        .context("bounded listing still returns diff stats")?;
    assert_eq!(diff.uncommitted.files, 200);
    assert!(diff.untracked_capped);
    Ok(())
}

#[tokio::test]
async fn no_base_detached_head_rename_and_binary_files_are_supported() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "detached-diff").await?;
    let (without_base, _) = status_with_diff(&fx.runner, &wt, P, DiffInputs::default()).await?;
    assert_eq!(
        without_base.diff.as_ref().map(|diff| diff.base.as_str()),
        Some("")
    );
    assert_eq!(
        without_base.diff.as_ref().map(|diff| diff.committed.files),
        Some(0)
    );

    git(&wt, &["checkout", "--detach", "-q", "HEAD"])?;
    let diff_base = base(&wt)?;
    let (detached, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert!(detached.branch.is_none());
    assert!(detached.diff.is_some());

    git(&wt, &["mv", "README", "renamed.txt"])?;
    let (renamed, cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache,
        },
    )
    .await?;
    // Diff collection must not enable rename detection in the status pass:
    // the original cheap status counts remain identical.
    let plain = status(&fx.runner, &wt, P).await?;
    assert_eq!(renamed.staged, plain.staged);
    let rename = renamed.diff.context("rename stats")?.uncommitted;
    assert_eq!((rename.added, rename.removed, rename.files), (0, 0, 1));

    git(&wt, &["add", "renamed.txt"])?;
    git(&wt, &["commit", "-q", "-m", "rename"])?;
    std::fs::write(wt.join("renamed.txt"), b"\0tracked binary\n")?;
    std::fs::write(wt.join("untracked.bin"), b"\0untracked binary\n")?;
    let (binary, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache,
        },
    )
    .await?;
    let binary = binary.diff.context("binary stats")?.uncommitted;
    assert_eq!((binary.added, binary.removed, binary.files), (0, 0, 2));
    Ok(())
}

#[tokio::test]
async fn conflict_marker_edits_are_counted_while_unmerged() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "conflicted-diff").await?;
    let diff_base = base(&wt)?;
    git(&wt, &["switch", "-q", "-c", "topic"])?;
    std::fs::write(wt.join("README"), "topic version\n")?;
    git(&wt, &["add", "README"])?;
    git(&wt, &["commit", "-q", "-m", "topic"])?;
    git(&wt, &["switch", "-q", "fleet/conflicted-diff"])?;
    std::fs::write(wt.join("README"), "main version\n")?;
    git(&wt, &["add", "README"])?;
    git(&wt, &["commit", "-q", "-m", "main"])?;
    // The shared helper's identity: without one a runner with no global git
    // config refuses the merge before it can conflict.
    #[cfg(windows)]
    let null_cfg = "nul";
    #[cfg(not(windows))]
    let null_cfg = "/dev/null";
    let mut merge_cmd = Command::new("git");
    merge_cmd
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "merge",
            "--no-edit",
            "topic",
        ])
        .current_dir(&wt)
        .env("GIT_CONFIG_GLOBAL", null_cfg)
        .env("GIT_CONFIG_NOSYSTEM", "1");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        merge_cmd.creation_flags(0x0800_0000);
    }
    let merge = merge_cmd.output()?;
    assert!(!merge.status.success());
    anyhow::ensure!(
        wt.join(".git").exists() && git(&wt, &["ls-files", "-u"])?.contains("README"),
        "the merge stopped on a conflict: {}",
        String::from_utf8_lossy(&merge.stderr)
    );
    std::fs::write(
        wt.join("README"),
        "<<<<<<< HEAD\nmanual conflict edit\n=======\ntopic version\n>>>>>>> topic\n",
    )?;

    let (status, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert_eq!(status.conflicted, 1);
    let uncommitted = status.diff.context("conflict stats")?.uncommitted;
    assert_eq!(uncommitted.files, 1);
    assert!(uncommitted.added > 0);
    Ok(())
}

#[tokio::test]
async fn untracked_file_and_line_caps_are_reported() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "untracked-caps").await?;
    let diff_base = base(&wt)?;
    for index in 0..201 {
        std::fs::write(wt.join(format!("small-{index}.txt")), "line\n")?;
    }
    let (many, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let many = many.diff.context("many-file stats")?;
    assert_eq!(many.uncommitted.files, 200);
    assert!(many.untracked_capped);

    for entry in std::fs::read_dir(&wt)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("small-") {
            std::fs::remove_file(entry.path())?;
        }
    }
    std::fs::write(wt.join("too-large.txt"), vec![b'x'; 512_001])?;
    let (large, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let large = large.diff.context("large-file stats")?;
    assert_eq!((large.uncommitted.added, large.uncommitted.files), (0, 1));
    assert!(large.untracked_capped);

    std::fs::remove_file(wt.join("too-large.txt"))?;
    std::fs::write(wt.join("long.txt"), "x\n".repeat(5_000))?;
    let (long, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let long = long.diff.context("long-file stats")?;
    assert_eq!((long.uncommitted.added, long.uncommitted.files), (5_000, 1));
    assert!(!long.untracked_capped);

    std::fs::remove_file(wt.join("long.txt"))?;
    std::fs::write(wt.join("boundary.txt"), vec![b'x'; 512_000])?;
    let (boundary, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let boundary = boundary.diff.context("boundary-file stats")?;
    assert_eq!(
        (boundary.uncommitted.added, boundary.uncommitted.files),
        (1, 1)
    );
    assert!(!boundary.untracked_capped);

    std::fs::remove_file(wt.join("boundary.txt"))?;
    let contents = "x\n".repeat(10_000);
    for index in 0..26 {
        std::fs::write(wt.join(format!("lines-{index}.txt")), &contents)?;
    }
    let (lines, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base),
            cache: DiffCache::default(),
        },
    )
    .await?;
    let lines = lines.diff.context("line-cap stats")?;
    assert_eq!(lines.uncommitted.added, 100_000);
    assert!(lines.untracked_capped);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_untracked_files_are_never_followed() -> Result<()> {
    use std::os::unix::fs::symlink;

    let fx = fixture().await?;
    let wt = add_wt(&fx, "untracked-symlink").await?;
    let secret = fx.root.join("outside.txt");
    std::fs::write(&secret, "outside\ncontent\n")?;
    symlink(&secret, wt.join("link.txt"))?;
    let (status, _) = status_with_diff(&fx.runner, &wt, P, DiffInputs::default()).await?;
    let diff = status.diff.context("symlink stats")?;
    assert_eq!((diff.uncommitted.added, diff.uncommitted.files), (0, 0));
    assert!(diff.untracked_capped);
    Ok(())
}

#[tokio::test]
async fn scheduler_uses_lookup_at_worker_start_and_returns_cache() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "diff-scheduler").await?;
    let diff_base = base(&wt)?;
    let caches = Arc::new(Mutex::new(DiffCache::default()));
    let lookup_cache = Arc::clone(&caches);
    let lookup = Arc::new(move |_key: &u32| {
        Some(DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: lookup_cache
                .lock()
                .map_or_else(|_| DiffCache::default(), |cache| cache.clone()),
        })
    });
    let (tx, mut rx) = mpsc::channel(4);
    let scheduler = StatusScheduler::with_diff_inputs(fx.runner.clone(), 1, tx, lookup);
    scheduler.mark_dirty(1, wt, P);
    scheduler.wait_idle().await;
    let update = rx.recv().await.context("scheduler result")?;
    assert!(update.result?.diff.is_some());
    *caches
        .lock()
        .map_err(|_| anyhow::anyhow!("cache poisoned"))? =
        update.diff_cache.context("scheduler cache")?;
    Ok(())
}

#[tokio::test]
async fn status_only_uncached_and_cached_diff_wall_time_and_spawns_are_measured() -> Result<()> {
    const ITERATIONS: usize = 6;
    let fx = fixture().await?;
    let wt = add_wt(&fx, "diff-benchmark").await?;
    let diff_base = base(&wt)?;
    let (initial, mut cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache: DiffCache::default(),
        },
    )
    .await?;
    assert!(!initial.is_dirty());

    let mut status_clean = Duration::ZERO;
    let before_status_clean = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let _ = status(&fx.runner, &wt, P).await?;
        status_clean += start.elapsed();
    }
    let status_clean_spawns = fx.runner.stats().spawned_total - before_status_clean;

    let mut fresh_clean = Duration::ZERO;
    let before_fresh_clean = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let _ = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: None,
                base: Some(diff_base.clone()),
                cache: DiffCache::default(),
            },
        )
        .await?;
        fresh_clean += start.elapsed();
    }
    let fresh_clean_spawns = fx.runner.stats().spawned_total - before_fresh_clean;

    let mut cached_clean = Duration::ZERO;
    let before_cached_clean = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let (_, next) = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: None,
                base: Some(diff_base.clone()),
                cache,
            },
        )
        .await?;
        cached_clean += start.elapsed();
        cache = next;
    }
    let cached_clean_spawns = fx.runner.stats().spawned_total - before_cached_clean;

    std::fs::write(wt.join("README"), "hello\nbench dirty\n")?;
    let (_, mut dirty_cache) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            previous_diff: None,
            base: Some(diff_base.clone()),
            cache,
        },
    )
    .await?;
    let mut fresh_dirty = Duration::ZERO;
    let before_fresh_dirty = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let _ = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: None,
                base: Some(diff_base.clone()),
                cache: DiffCache::default(),
            },
        )
        .await?;
        fresh_dirty += start.elapsed();
    }
    let fresh_dirty_spawns = fx.runner.stats().spawned_total - before_fresh_dirty;

    let mut committed_warm_dirty = Duration::ZERO;
    let before_committed_warm_dirty = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let _ = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: None,
                base: Some(diff_base.clone()),
                cache: DiffCache {
                    committed: dirty_cache.committed.clone(),
                    uncommitted: None,
                },
            },
        )
        .await?;
        committed_warm_dirty += start.elapsed();
    }
    let committed_warm_dirty_spawns = fx.runner.stats().spawned_total - before_committed_warm_dirty;

    let mut status_dirty = Duration::ZERO;
    let before_status_dirty = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let _ = status(&fx.runner, &wt, P).await?;
        status_dirty += start.elapsed();
    }
    let status_dirty_spawns = fx.runner.stats().spawned_total - before_status_dirty;

    let mut cached_dirty = Duration::ZERO;
    let before_cached_dirty = fx.runner.stats().spawned_total;
    for _ in 0..ITERATIONS {
        let start = Instant::now();
        let (_, next) = status_with_diff(
            &fx.runner,
            &wt,
            P,
            DiffInputs {
                previous_diff: None,
                base: Some(diff_base.clone()),
                cache: dirty_cache,
            },
        )
        .await?;
        cached_dirty += start.elapsed();
        dirty_cache = next;
    }
    let cached_dirty_spawns = fx.runner.stats().spawned_total - before_cached_dirty;

    let scans = f64::from(u32::try_from(ITERATIONS).unwrap_or(u32::MAX));
    eprintln!(
        "diffstat benchmark: fixture=4 tracked files (README + 3 generated), 0 untracked files; {ITERATIONS} refreshes/scenario\
         \nclean status-only={:.2} ms/refresh, {} spawns/refresh; clean uncached diff={:.2} ms/refresh, {} spawns/refresh; clean cached diff={:.2} ms/refresh, {} spawns/refresh\
         \ndirty status-only={:.2} ms/refresh, {} spawns/refresh; dirty uncached diff={:.2} ms/refresh, {} spawns/refresh; dirty committed-warm diff={:.2} ms/refresh, {} spawns/refresh; dirty cached diff={:.2} ms/refresh, {} spawns/refresh",
        status_clean.as_secs_f64() * 1_000.0 / scans,
        status_clean_spawns / ITERATIONS as u64,
        fresh_clean.as_secs_f64() * 1_000.0 / scans,
        fresh_clean_spawns / ITERATIONS as u64,
        cached_clean.as_secs_f64() * 1_000.0 / scans,
        cached_clean_spawns / ITERATIONS as u64,
        status_dirty.as_secs_f64() * 1_000.0 / scans,
        status_dirty_spawns / ITERATIONS as u64,
        fresh_dirty.as_secs_f64() * 1_000.0 / scans,
        fresh_dirty_spawns / ITERATIONS as u64,
        committed_warm_dirty.as_secs_f64() * 1_000.0 / scans,
        committed_warm_dirty_spawns / ITERATIONS as u64,
        cached_dirty.as_secs_f64() * 1_000.0 / scans,
        cached_dirty_spawns / ITERATIONS as u64,
    );
    assert_eq!(status_clean_spawns, ITERATIONS as u64);
    assert_eq!(fresh_clean_spawns, (ITERATIONS * 2) as u64);
    assert_eq!(cached_clean_spawns, ITERATIONS as u64);
    assert_eq!(status_dirty_spawns, ITERATIONS as u64);
    assert_eq!(fresh_dirty_spawns, (ITERATIONS * 3) as u64);
    assert_eq!(committed_warm_dirty_spawns, (ITERATIONS * 2) as u64);
    assert_eq!(cached_dirty_spawns, ITERATIONS as u64);
    Ok(())
}

fn inputs(base: Option<DiffBase>) -> DiffInputs {
    DiffInputs {
        previous_diff: None,
        base,
        cache: DiffCache::default(),
    }
}

#[tokio::test]
async fn a_work_tree_file_named_head_is_not_taken_for_a_revision() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "head-file").await?;
    let diff_base = base(&wt)?;
    std::fs::write(wt.join("HEAD"), "one\n")?;
    git(&wt, &["add", "HEAD"])?;
    git(&wt, &["commit", "-qm", "a file named HEAD"])?;
    std::fs::write(wt.join("HEAD"), "one\ntwo\n")?;
    let (st, _) = status_with_diff(&fx.runner, &wt, P, inputs(Some(diff_base))).await?;
    let diff = st.diff.context("diff")?;
    assert_eq!((diff.committed.added, diff.committed.files), (1, 1));
    assert_eq!((diff.uncommitted.added, diff.uncommitted.files), (1, 1));
    Ok(())
}

#[tokio::test]
async fn an_unborn_branch_measures_the_work_tree_against_the_empty_tree() -> Result<()> {
    let fx = fixture().await?;
    let repo = fx.path("unborn");
    std::fs::create_dir_all(&repo)?;
    git(&repo, &["init", "-q", "-b", "main"])?;
    std::fs::write(repo.join("kept.txt"), "a\nb\n")?;
    std::fs::write(repo.join("gone.txt"), "x\ny\n")?;
    git(&repo, &["add", "."])?;
    // Staged, then deleted from the work tree: it is not in the work tree,
    // so it adds nothing (summing --cached and the unstaged diff gave +2/-2).
    std::fs::remove_file(repo.join("gone.txt"))?;
    let repo = common::canon(&repo)?;
    let (st, _) = status_with_diff(&fx.runner, &repo, P, inputs(None)).await?;
    let diff = st.diff.context("diff")?;
    assert_eq!(
        (
            diff.uncommitted.added,
            diff.uncommitted.removed,
            diff.uncommitted.files
        ),
        (2, 0, 1)
    );
    Ok(())
}

#[tokio::test]
async fn a_shallow_repository_never_reuses_a_committed_diff() -> Result<()> {
    let fx = fixture().await?;
    // History longer than the clone depth, so the clone really is shallow.
    for name in ["m1.txt", "m2.txt", "m3.txt"] {
        common::commit_file(&fx.source, name)?;
    }
    git(&fx.source, &["checkout", "-qb", "feature"])?;
    std::fs::write(fx.source.join("feature.txt"), "one\ntwo\n")?;
    git(&fx.source, &["add", "."])?;
    git(&fx.source, &["commit", "-qm", "feature"])?;
    git(&fx.source, &["checkout", "-q", "main"])?;
    let clone = fx.path("shallow-ok");
    // Deep enough that the merge base is present: the diff succeeds, but a
    // later deepening could still move it, so it must not be reused.
    git(
        &fx.root,
        &[
            "clone",
            "--depth=2",
            "--no-single-branch",
            &format!("file://{}", fx.source.display()),
            clone.to_str().context("clone path")?,
        ],
    )?;
    anyhow::ensure!(clone.join(".git/shallow").exists(), "the clone is shallow");
    let wt = fx.path("shallow-ok-worktree");
    git(
        &clone,
        &[
            "worktree",
            "add",
            "-b",
            "feature",
            wt.to_str().context("worktree path")?,
            "origin/feature",
        ],
    )?;
    let (first, cache) = status_with_diff(&fx.runner, &wt, P, inputs(Some(base(&wt)?))).await?;
    assert_eq!(first.diff.context("diff")?.committed.added, 2);
    assert!(!cache.committed.as_ref().context("provenance")?.reusable);
    let before = fx.runner.stats().spawned_total;
    let (_, _) = status_with_diff(
        &fx.runner,
        &wt,
        P,
        DiffInputs {
            cache,
            ..inputs(Some(base(&wt)?))
        },
    )
    .await?;
    assert_eq!(
        fx.runner.stats().spawned_total - before,
        2,
        "status and a fresh committed diff in a shallow repository"
    );
    Ok(())
}
