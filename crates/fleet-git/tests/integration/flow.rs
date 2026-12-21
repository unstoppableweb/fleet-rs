//! Mirror, worktree, reaper and status behaviour against real git.

use crate::common;

use std::time::Duration;

use anyhow::Result;
use common::{add_wt, commit_file, fixture, git, make_source, test_runner};
use fleet_git::{GitError, Priority, Reaper, mirror, status, tracking, worktree};

const P: Priority = Priority::Interactive;

#[tokio::test]
async fn clone_mirror_sets_up_a_fleet_owned_ref_namespace() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = common::canon(tmp.path())?;
    let source = root.join("src");
    make_source(&source, "trunk", 2)?;
    git(&source, &["branch", "feature/x"])?;
    git(&source, &["tag", "v1"])?;
    let runner = test_runner();
    let mirror_path = root.join("m").join("p.git");

    let out =
        mirror::clone_mirror(&runner, source.to_str().unwrap_or_default(), &mirror_path).await?;
    assert_eq!(out.default_branch, "trunk");
    assert_eq!(
        mirror::default_branch(&runner, &mirror_path, P).await?,
        "trunk"
    );

    let refs = git(&mirror_path, &["for-each-ref", "--format=%(refname)"])?;
    let refs: Vec<_> = refs.lines().collect();
    assert!(refs.contains(&"refs/remotes/origin/trunk"), "{refs:?}");
    assert!(refs.contains(&"refs/remotes/origin/feature/x"), "{refs:?}");
    assert!(refs.contains(&"refs/tags/v1"), "{refs:?}");
    assert!(
        !refs.iter().any(|r| r.starts_with("refs/heads/")),
        "clone must not leave local heads: {refs:?}"
    );
    assert_eq!(
        git(&mirror_path, &["config", "--get", "remote.origin.fetch"])?,
        mirror::MIRROR_REFSPEC
    );
    assert_eq!(
        git(&mirror_path, &["config", "--get", "core.logAllRefUpdates"])?,
        "true"
    );
    assert_eq!(
        mirror::default_base_ref(&runner, &mirror_path, "trunk", P).await?,
        "refs/remotes/origin/trunk"
    );

    // Second clone refuses; a bad source leaves nothing behind.
    let err = mirror::clone_mirror(&runner, source.to_str().unwrap_or_default(), &mirror_path)
        .await
        .expect_err("exists");
    assert!(matches!(err, GitError::PathExists(_)), "{err:?}");
    let bad = root.join("m").join("bad.git");
    let err = mirror::clone_mirror(
        &runner,
        root.join("nope").to_str().unwrap_or_default(),
        &bad,
    )
    .await
    .expect_err("no such source");
    assert!(matches!(err, GitError::Failed { .. }), "{err:?}");
    assert!(!bad.exists(), "partial mirror must be removed");
    assert!(matches!(
        mirror::clone_mirror(&runner, "--upload-pack=x", &bad).await,
        Err(GitError::InvalidInput(_))
    ));
    Ok(())
}

#[tokio::test]
async fn clone_mirror_spends_three_git_spawns() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = common::canon(tmp.path())?;
    let source = root.join("src");
    make_source(&source, "trunk", 2)?;
    let runner = test_runner();
    let mirror_path = root.join("m").join("p.git");

    let out =
        mirror::clone_mirror(&runner, source.to_str().unwrap_or_default(), &mirror_path).await?;
    assert_eq!(out.default_branch, "trunk");
    // clone, for-each-ref, update-ref: the default branch comes from the
    // HEAD file and the old `fetch` is gone.
    assert_eq!(runner.stats().spawned_total, 3, "{:?}", runner.stats());
    Ok(())
}

#[tokio::test]
async fn clone_mirror_accepts_an_empty_source() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = common::canon(tmp.path())?;
    let source = root.join("empty");
    std::fs::create_dir_all(&source)?;
    git(&source, &["init", "-q", "-b", "trunk"])?;
    let runner = test_runner();
    let mirror_path = root.join("m").join("e.git");

    let out =
        mirror::clone_mirror(&runner, source.to_str().unwrap_or_default(), &mirror_path).await?;
    assert_eq!(out.default_branch, "trunk");
    let refs = git(&mirror_path, &["for-each-ref"])?;
    assert!(refs.is_empty(), "no refs from an empty source: {refs:?}");
    Ok(())
}

#[tokio::test]
async fn fetch_picks_up_new_commits_and_prunes() -> Result<()> {
    let fx = fixture().await?;
    git(&fx.source, &["branch", "gone-soon"])?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let before = git(&fx.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/remotes/origin/gone-soon"]
        )
        .is_ok()
    );

    commit_file(&fx.source, "new.txt")?;
    git(&fx.source, &["branch", "-D", "gone-soon"])?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let after = git(&fx.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    assert_ne!(before, after);
    assert_eq!(after, git(&fx.source, &["rev-parse", "main"])?);
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/remotes/origin/gone-soon"]
        )
        .is_err()
    );
    // A fetch never touches fleet's own branches.
    let wt = add_wt(&fx, "keep").await?;
    commit_file(&wt, "mine.txt")?;
    let mine = git(&fx.mirror, &["rev-parse", "refs/heads/fleet/keep"])?;
    commit_file(&fx.source, "new2.txt")?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    assert_eq!(
        git(&fx.mirror, &["rev-parse", "refs/heads/fleet/keep"])?,
        mine
    );
    Ok(())
}

#[tokio::test]
async fn default_base_ref_falls_back_to_local_head() -> Result<()> {
    let fx = fixture().await?;
    let tip = git(&fx.mirror, &["rev-parse", "refs/remotes/origin/main"])?;
    git(
        &fx.mirror,
        &["update-ref", "-d", "refs/remotes/origin/main"],
    )?;
    assert!(matches!(
        mirror::default_base_ref(&fx.runner, &fx.mirror, "main", P).await,
        Err(GitError::BadRef(_))
    ));
    git(&fx.mirror, &["update-ref", "refs/heads/main", &tip])?;
    assert_eq!(
        mirror::default_base_ref(&fx.runner, &fx.mirror, "main", P).await?,
        "refs/heads/main"
    );
    Ok(())
}

#[tokio::test]
async fn refresh_default_branch_follows_the_remote() -> Result<()> {
    let fx = fixture().await?;
    git(&fx.source, &["branch", "-m", "main", "trunk"])?;
    let b = mirror::refresh_default_branch(&fx.runner, &fx.mirror, P).await?;
    assert_eq!(b, "trunk");
    assert_eq!(
        mirror::default_branch(&fx.runner, &fx.mirror, P).await?,
        "trunk"
    );
    Ok(())
}

#[tokio::test]
async fn worktree_status_lifecycle() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "otter").await?;
    assert!(wt.join("README").exists());

    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.branch.as_deref(), Some("fleet/otter"));
    assert_eq!(st.upstream.as_deref(), Some("origin/main"));
    assert_eq!(
        st.head.as_deref(),
        Some(git(&wt, &["rev-parse", "HEAD"])?.as_str())
    );
    assert!(!st.is_dirty(), "{st:?}");
    assert!(st.observed_at.is_some());

    std::fs::write(wt.join("new.txt"), "x")?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!((st.untracked, st.staged, st.unstaged), (1, 0, 0));

    git(&wt, &["add", "new.txt"])?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!((st.untracked, st.staged, st.unstaged), (0, 1, 0));

    std::fs::write(wt.join("README"), "changed\n")?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!((st.untracked, st.staged, st.unstaged), (0, 1, 1));

    git(&wt, &["add", "."])?;
    git(&wt, &["commit", "-q", "-m", "c"])?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!((st.ahead, st.behind), (1, 0));
    assert!(!st.is_dirty());

    // Behind: upstream moves on.
    commit_file(&fx.source, "up.txt")?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!((st.ahead, st.behind), (1, 1));

    // The same numbers come from one for-each-ref for the whole mirror.
    let other = add_wt(&fx, "heron").await?;
    let t = tracking(&fx.runner, &fx.mirror, P).await?;
    assert_eq!(t.len(), 2);
    assert_eq!((t["fleet/otter"].ahead, t["fleet/otter"].behind), (1, 1));
    assert_eq!((t["fleet/heron"].ahead, t["fleet/heron"].behind), (0, 0));
    assert_eq!(
        t["fleet/otter"].upstream.as_deref(),
        Some("refs/remotes/origin/main")
    );
    assert_eq!(
        t["fleet/otter"].head.as_str(),
        git(&wt, &["rev-parse", "HEAD"])?
    );
    drop(other);
    Ok(())
}

#[tokio::test]
async fn detached_gone_upstream_and_unborn_status() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "d").await?;
    git(&wt, &["checkout", "-q", "--detach"])?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.branch, None);
    assert!(st.head.is_some());
    assert_eq!(st.upstream, None);

    // Gone upstream.
    git(&fx.source, &["branch", "topic"])?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let path = fx.path("wt/topic");
    worktree::add(
        &fx.runner,
        &fx.mirror,
        &path,
        "fleet/topic",
        "refs/remotes/origin/topic",
        P,
    )
    .await?;
    git(&fx.source, &["branch", "-D", "topic"])?;
    mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let t = tracking(&fx.runner, &fx.mirror, P).await?;
    assert!(t["fleet/topic"].gone);
    let st = status(&fx.runner, &path, P).await?;
    assert_eq!(st.upstream.as_deref(), Some("origin/topic"));
    assert_eq!((st.ahead, st.behind), (0, 0));

    // Unborn branch: no head.
    let empty = fx.path("empty");
    std::fs::create_dir_all(&empty)?;
    git(&empty, &["init", "-q", "-b", "main"])?;
    std::fs::write(empty.join("f"), "x")?;
    let st = status(&fx.runner, &empty, P).await?;
    assert_eq!(st.head, None);
    assert_eq!(st.branch.as_deref(), Some("main"));
    assert_eq!(st.untracked, 1);
    Ok(())
}

#[tokio::test]
async fn conflicts_and_renames_are_counted() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "c").await?;
    git(&wt, &["checkout", "-q", "-b", "side"])?;
    commit_file(&wt, "README")?;
    git(&wt, &["checkout", "-q", "fleet/c"])?;
    std::fs::write(wt.join("README"), "other\n")?;
    git(&wt, &["add", "README"])?;
    git(&wt, &["commit", "-q", "-m", "other"])?;
    assert!(git(&wt, &["merge", "side"]).is_err());
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.conflicted, 1);

    git(&wt, &["merge", "--abort"])?;
    git(&wt, &["mv", "d0/f0.txt", "renamed.txt"])?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.conflicted, 0);
    assert!(st.staged >= 1);
    Ok(())
}

#[tokio::test]
async fn add_failures_leave_nothing_behind() -> Result<()> {
    let fx = fixture().await?;
    let base = "refs/remotes/origin/main";

    // Existing path (even an empty dir) is refused and untouched.
    let taken = fx.path("wt/taken");
    std::fs::create_dir_all(&taken)?;
    std::fs::write(taken.join("precious"), "keep")?;
    let err = worktree::add(&fx.runner, &fx.mirror, &taken, "fleet/taken", base, P)
        .await
        .expect_err("exists");
    assert!(matches!(err, GitError::PathExists(_)), "{err:?}");
    assert!(taken.join("precious").exists());

    // Relative path.
    assert!(matches!(
        worktree::add(
            &fx.runner,
            &fx.mirror,
            std::path::Path::new("rel/x"),
            "fleet/r",
            base,
            P
        )
        .await,
        Err(GitError::InvalidInput(_))
    ));

    // Branch exists.
    let first = add_wt(&fx, "dup").await?;
    let second = fx.path("wt/dup2");
    let err = worktree::add(&fx.runner, &fx.mirror, &second, "fleet/dup", base, P)
        .await
        .expect_err("branch");
    assert!(matches!(err, GitError::BranchExists(_)), "{err:?}");
    assert!(!second.exists());

    // Unknown base.
    let third = fx.path("wt/third");
    let err = worktree::add(
        &fx.runner,
        &fx.mirror,
        &third,
        "fleet/third",
        "refs/remotes/origin/nope",
        P,
    )
    .await
    .expect_err("bad ref");
    assert!(matches!(err, GitError::BadRef(_)), "{err:?}");
    assert!(!third.exists());
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/heads/fleet/third"]
        )
        .is_err()
    );

    // Option injection.
    assert!(matches!(
        worktree::add(&fx.runner, &fx.mirror, &third, "-b", base, P).await,
        Err(GitError::InvalidInput(_))
    ));

    // Only the good worktree is registered.
    let admin = worktree::list_admin_dirs(&fx.mirror).await?;
    assert_eq!(admin.len(), 1, "{admin:?}");
    assert_eq!(admin[0].1, first);
    Ok(())
}

#[tokio::test]
async fn add_existing_branch_and_in_use() -> Result<()> {
    let fx = fixture().await?;
    let a = add_wt(&fx, "reuse").await?;
    let again = fx.path("wt/again");
    let err = worktree::add_existing_branch(&fx.runner, &fx.mirror, &again, "fleet/reuse", P)
        .await
        .expect_err("in use");
    assert!(matches!(err, GitError::BranchInUse(_)), "{err:?}");
    assert!(!again.exists());

    let trash = fx.path("trash");
    worktree::remove(&fx.runner, &fx.mirror, &a, &trash, P).await?;
    worktree::add_existing_branch(&fx.runner, &fx.mirror, &again, "fleet/reuse", P).await?;
    let st = status(&fx.runner, &again, P).await?;
    assert_eq!(st.branch.as_deref(), Some("fleet/reuse"));
    Ok(())
}

#[tokio::test]
async fn remove_renames_prunes_and_reaper_deletes() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "gone").await?;
    let keep = add_wt(&fx, "stay").await?;
    std::fs::write(wt.join("untracked-big"), vec![0u8; 100_000])?;
    let trash = fx.path("trash");

    let listed = worktree::list(&fx.runner, &fx.mirror, P).await?;
    assert_eq!(listed.len(), 3); // bare + 2
    assert!(
        listed
            .iter()
            .any(|e| e.path == wt && e.branch_short() == Some("fleet/gone"))
    );

    let rm = worktree::remove(&fx.runner, &fx.mirror, &wt, &trash, P).await?;
    assert!(!wt.exists());
    let entry = rm.trashed.expect("renamed into trash");
    assert!(entry.starts_with(&trash) && entry.join("untracked-big").exists());

    let listed = worktree::list(&fx.runner, &fx.mirror, P).await?;
    assert!(!listed.iter().any(|e| e.path == wt));
    assert!(listed.iter().any(|e| e.path == keep));
    assert!(
        worktree::path_for_admin(&fx.mirror, "gone")
            .await?
            .is_none(),
        "admin dir pruned"
    );

    let reaper = Reaper::new(&trash, 2);
    assert!(reaper.enqueue(entry.clone()).await);
    reaper.wait_idle().await;
    assert!(!entry.exists());
    assert_eq!(std::fs::read_dir(&trash)?.count(), 0);
    // The branch survives removal.
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/heads/fleet/gone"]
        )
        .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn remove_is_resumable_after_a_crash() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "crash").await?;
    let trash = fx.path("trash");

    // Crash point 1: renamed, never pruned, reaper never ran.
    let entry = worktree::trash_checkout(&wt, &trash)
        .await?
        .expect("renamed");
    assert!(!wt.exists() && entry.exists());
    let stale = worktree::list(&fx.runner, &fx.mirror, P).await?;
    assert!(
        stale.iter().any(|e| e.path == wt && e.prunable.is_some()),
        "git marks it prunable: {stale:?}"
    );

    // Replaying the whole removal after restart: path gone => just prune.
    let again = worktree::remove(&fx.runner, &fx.mirror, &wt, &trash, P).await?;
    assert_eq!(again.trashed, None);
    assert!(
        !worktree::list(&fx.runner, &fx.mirror, P)
            .await?
            .iter()
            .any(|e| e.path == wt)
    );

    // A fresh reaper (new process) sweeps what the old one never deleted.
    let reaper = Reaper::new(&trash, 2);
    assert_eq!(reaper.sweep_existing().await?, 1);
    reaper.wait_idle().await;
    assert!(!entry.exists());
    assert_eq!(reaper.stats().deleted_total, 1);

    // Idempotent once everything is done.
    worktree::remove(&fx.runner, &fx.mirror, &wt, &trash, P).await?;
    Ok(())
}

#[tokio::test]
async fn remove_refuses_a_directory_that_is_not_a_worktree() -> Result<()> {
    let fx = fixture().await?;
    let dir = fx.path("not-a-worktree");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("important"), "x")?;
    let err = worktree::remove(&fx.runner, &fx.mirror, &dir, &fx.path("trash"), P)
        .await
        .expect_err("refuse");
    assert!(matches!(err, GitError::InvalidInput(_)), "{err:?}");
    assert!(dir.join("important").exists());
    Ok(())
}

#[tokio::test]
async fn admin_dir_mapping_handles_basename_collisions() -> Result<()> {
    let fx = fixture().await?;
    let a = fx.path("one/same");
    let b = fx.path("two/same");
    worktree::add(
        &fx.runner,
        &fx.mirror,
        &a,
        "fleet/a",
        "refs/remotes/origin/main",
        P,
    )
    .await?;
    worktree::add(
        &fx.runner,
        &fx.mirror,
        &b,
        "fleet/b",
        "refs/remotes/origin/main",
        P,
    )
    .await?;

    let na = worktree::admin_for_path(&fx.mirror, &a).await?.expect("a");
    let nb = worktree::admin_for_path(&fx.mirror, &b).await?.expect("b");
    assert_ne!(na, nb);
    assert!(na == "same" || nb == "same");
    assert_eq!(
        worktree::path_for_admin(&fx.mirror, &na).await?,
        Some(a.clone())
    );
    assert_eq!(
        worktree::path_for_admin(&fx.mirror, &nb).await?,
        Some(b.clone())
    );
    assert_eq!(
        worktree::admin_for_path(&fx.mirror, &fx.path("three/same")).await?,
        None
    );
    assert_eq!(worktree::path_for_admin(&fx.mirror, "../etc").await?, None);
    assert_eq!(worktree::path_for_admin(&fx.mirror, "missing").await?, None);
    let all = worktree::list_admin_dirs(&fx.mirror).await?;
    assert_eq!(all.len(), 2);
    Ok(())
}

#[tokio::test]
async fn parallel_adds_serialise_through_the_repo_lock() -> Result<()> {
    let fx = fixture().await?;
    let mut tasks = Vec::new();
    for i in 0..12 {
        let (runner, mirror) = (fx.runner.clone(), fx.mirror.clone());
        let path = fx.path("wt").join(format!("w{i}"));
        tasks.push(tokio::spawn(async move {
            worktree::add(
                &runner,
                &mirror,
                &path,
                &format!("fleet/w{i}"),
                "refs/remotes/origin/main",
                Priority::Visible,
            )
            .await
        }));
    }
    for t in tasks {
        t.await??;
    }
    assert_eq!(worktree::list(&fx.runner, &fx.mirror, P).await?.len(), 13);
    tokio::time::sleep(Duration::from_millis(1)).await;
    Ok(())
}

#[cfg(windows)]
#[tokio::test]
async fn windows_long_paths_over_260_chars_succeed_through_git_runner() -> Result<()> {
    let fx = fixture().await?;
    let wt = add_wt(&fx, "longpaths").await?;
    let mut deep = wt.clone();
    for segment in 0..8 {
        deep.push(format!(
            "long_directory_segment_name_{segment:02}_0123456789"
        ));
    }
    let file = deep.join("deep_file.txt");
    assert!(
        file.as_os_str().len() > 260,
        "test path must exceed 260 chars: {}",
        file.as_os_str().len()
    );
    // Use verbatim prefix for Rust std::fs creation in case OS LongPathsEnabled is off,
    // then verify `GitRunner` (`-c core.longpaths=true`) inspects and stages it via normal cwd.
    let verbatim_deep = std::path::PathBuf::from(format!(r"\\?\{}", deep.display()));
    std::fs::create_dir_all(&verbatim_deep)?;
    std::fs::write(verbatim_deep.join("deep_file.txt"), "hello long path\n")?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.untracked, 1);
    fx.runner
        .run(fleet_git::GitCall::new(["add", "."]).cwd(&wt).priority(P))
        .await?;
    let st = status(&fx.runner, &wt, P).await?;
    assert_eq!(st.staged, 1);
    assert_eq!(st.untracked, 0);
    Ok(())
}
