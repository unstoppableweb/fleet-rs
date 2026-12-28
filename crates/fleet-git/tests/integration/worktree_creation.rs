//! Slow checkouts, interrupted adds, and recovery of git's initialization lock.
#![cfg(unix)]
use crate::common;

use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use common::{add_wt, commit_file, fake_git, fixture, git, test_runner_with};
use fleet_git::reuse::{Reset, reset};
use fleet_git::status::{check_reset, status_for_removal};
use fleet_git::{GitError, Priority, worktree};

const P: Priority = Priority::Interactive;
const BASE: &str = "refs/remotes/origin/main";
const SIGNAL_WAIT: Duration = Duration::from_mins(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkout_longer_than_sixty_seconds_succeeds() -> Result<()> {
    let fx = fixture().await?;
    let bin = fake_git(
        fx.tmp.path(),
        "case \"$*\" in *\" worktree add \"*) sleep 61;; esac\nexec git \"$@\"",
    )?;
    let runner = test_runner_with(|c| c.git_bin = bin);
    let path = fx.path("wt/slow");
    worktree::add(&runner, &fx.mirror, &path, "fleet/slow", BASE, P).await?;
    assert!(path.join("README").exists());
    Ok(())
}

async fn disconnect_checkout(fx: &common::Fixture) -> Result<std::path::PathBuf> {
    let other = add_wt(fx, "offline").await?;
    std::fs::write(other.join("README"), "staged")?;
    git(&other, &["add", "README"])?;
    std::fs::write(other.join("README"), "unstaged")?;
    std::fs::rename(&other, fx.path("held"))?;
    Ok(other)
}

async fn interrupted_add(mode: &str, existing: bool) -> Result<()> {
    let fx = fixture().await?;
    let back = mode.starts_with("back");
    let offline = if back || (mode == "fail" && !existing) {
        Some(disconnect_checkout(&fx).await?)
    } else {
        None
    };
    let path = fx.path(if back { "wt/offline" } else { "wt/interrupted" });
    if mode == "back-relative" {
        // With Git's own lock, only the relative link keeps the checkout.
        let admin = fx.mirror.join("worktrees/offline");
        std::fs::write(admin.join("gitdir"), "../../../../wt/offline/.git\n")?;
        std::fs::write(admin.join("locked"), "initializing")?;
    }
    let original_tip = git(&fx.mirror, &["rev-parse", BASE])?;
    if existing {
        git(&fx.mirror, &["branch", "fleet/interrupted", BASE])?;
    }
    let keep_oid = if mode == "move" {
        commit_file(&fx.source, "later")?;
        fleet_git::mirror::fetch(&fx.runner, &fx.mirror, P).await?;
        git(&fx.mirror, &["rev-parse", BASE])?
    } else {
        String::new()
    };
    let preserve = existing || matches!(mode, "move" | "referenced" | "symbolic");
    // Make real git metadata and a checkout, then model a crash during checkout.
    let body = r#"
case "$*" in *" worktree add "*)
    case "$MODE" in back*) mv "$HELD" "$CHECKOUT"; echo $$ > "$STARTED"; sleep 300;; esac
    git "$@" || exit $?
    git --git-dir="$MIRROR" worktree lock --reason initializing "$CHECKOUT" || exit $?
    rm "$MIRROR/worktrees/interrupted/index" || exit $?
    case "$MODE" in cancel|timeout)
        sleep 300 & echo $! > "$HELPER"
        echo $$ > "$STARTED"
        wait
        exit 1;;
    esac
    echo $$ > "$STARTED"
    case "$MODE" in
        fail) exit 1;;
        move) git --git-dir="$MIRROR" update-ref refs/heads/fleet/interrupted "$KEEP_OID"; exit 1;;
        symbolic) git --git-dir="$MIRROR" symbolic-ref refs/heads/fleet/interrupted refs/remotes/origin/main; exit 1;;
        referenced) git --git-dir="$MIRROR" symbolic-ref refs/heads/alias refs/heads/fleet/interrupted; exit 1;;
        *) exit 1;;
    esac
    echo late > "$CHECKOUT/late"
    exit 1;;
esac
exec git "$@"
"#;
    let bin = fake_git(fx.tmp.path(), body)?;
    let started = fx.path("started");
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        // The timeout mode waits for the wrapper to hang at checkout, so its
        // bound must sit well above the real git work and any host stall.
        c.long_timeout = Duration::from_secs(if mode == "timeout" { 60 } else { 120 });
        c.default_timeout = Duration::from_secs(30);
        c.extra_env = vec![
            ("MIRROR".into(), fx.mirror.as_os_str().to_owned()),
            ("CHECKOUT".into(), path.as_os_str().to_owned()),
            ("STARTED".into(), started.as_os_str().to_owned()),
            ("MODE".into(), mode.into()),
            ("KEEP_OID".into(), keep_oid.clone().into()),
            ("HELPER".into(), fx.path("helper").into_os_string()),
            ("HELD".into(), fx.path("held").into_os_string()),
        ];
    });
    let task = tokio::spawn({
        let (runner, mirror, path) = (runner.clone(), fx.mirror.clone(), path.clone());
        async move {
            if existing {
                worktree::add_existing_branch(&runner, &mirror, &path, "fleet/interrupted", P).await
            } else {
                worktree::add(
                    &runner,
                    &mirror,
                    &path,
                    "fleet/interrupted",
                    &original_tip,
                    P,
                )
                .await
            }
        }
    });
    tokio::time::timeout(SIGNAL_WAIT, async {
        while !started.exists() && !task.is_finished() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(started.exists(), "wrapper must reach checkout");
    if back || mode == "cancel" {
        task.abort();
        let Err(error) = task.await else {
            bail!("checkout was not cancelled")
        };
        assert!(error.is_cancelled());
    } else {
        let err = task.await?.err().context("checkout should fail")?;
        if mode == "timeout" {
            assert!(matches!(err, GitError::Timeout { .. }), "{err:?}");
        } else if mode == "fail" {
            assert_eq!(err.exit_code(), Some(1), "{err:?}");
        }
    }
    // The background creator holds the repo lock through rollback. Acquiring
    // it is the completion signal, without repeatedly starting Git during cleanup.
    let _rollback_done = tokio::time::timeout(SIGNAL_WAIT, runner.lock_repo(&fx.mirror)).await?;
    if back {
        let staged = git(&path, &["show", ":README"]).ok();
        assert_eq!(staged.as_deref(), Some("staged"), "{mode}: all must stay");
        return Ok(());
    }
    let entries = worktree::list(&runner, &fx.mirror, P).await?;
    let branch_exists = git(
        &fx.mirror,
        &["rev-parse", "--verify", "refs/heads/fleet/interrupted"],
    )
    .is_ok();
    assert!(!path.exists(), "rollback must remove the partial checkout");
    assert!(
        !entries.iter().any(|entry| entry.path == path),
        "rollback must remove the partial worktree: {entries:?}"
    );
    assert_eq!(
        branch_exists, preserve,
        "rollback must preserve an existing branch and remove one it created"
    );
    if let Some(other) = offline {
        std::fs::rename(fx.path("held"), &other)?;
        assert_eq!(git(&other, &["show", ":README"])?, "staged");
    }
    if mode == "move" {
        assert_eq!(
            git(&fx.mirror, &["rev-parse", "refs/heads/fleet/interrupted"])?,
            keep_oid
        );
    }
    if matches!(mode, "cancel" | "timeout") {
        let pid = std::fs::read_to_string(fx.path("helper"))?;
        tokio::time::timeout(SIGNAL_WAIT, async {
            while std::process::Command::new("kill")
                .args(["-0", pid.trim()])
                .output()
                .is_ok_and(|o| o.status.success())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_creation_rolls_back() -> Result<()> {
    interrupted_add("fail", false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_creation_rolls_back() -> Result<()> {
    interrupted_add("timeout", false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_creation_rolls_back() -> Result<()> {
    interrupted_add("cancel", false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_creation_keeps_a_returned_relative_checkout() -> Result<()> {
    interrupted_add("back-relative", true).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_reattach_keeps_existing_branch() -> Result<()> {
    interrupted_add("fail", true).await
}

#[tokio::test]
async fn missing_initializing_checkout_is_recovered() -> Result<()> {
    let fx = fixture().await?;
    let other = disconnect_checkout(&fx).await?;
    let path = add_wt(&fx, "debris").await?;
    // Git writes the index last: an add that never ended has none.
    std::fs::remove_file(fx.mirror.join("worktrees/debris/index"))?;
    git(
        &fx.mirror,
        &[
            "worktree",
            "lock",
            "--reason",
            "initializing",
            path.to_str().context("UTF-8 path")?,
        ],
    )?;
    std::fs::remove_dir_all(&path)?;
    worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/debris", P).await?;
    assert!(path.join("README").exists());
    std::fs::rename(fx.path("held"), &other)?;
    assert_eq!(git(&other, &["show", ":README"])?, "staged");
    assert_eq!(worktree::list_admin_dirs(&fx.mirror).await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn branch_retry_recovers_a_missing_checkout_at_another_path() -> Result<()> {
    let fx = fixture().await?;
    let old = add_wt(&fx, "old-debris").await?;
    // Git before 2.44 makes no `refs`, and rerere leaves an empty file.
    let admin = fx.mirror.join("worktrees/old-debris");
    let _ = std::fs::remove_dir(admin.join("refs"));
    std::fs::write(admin.join("MERGE_RR"), "")?;
    std::fs::write(admin.join("unknown"), "")?;
    std::fs::remove_dir_all(&old)?;
    let path = fx.path("wt/retry");
    worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/old-debris", P).await?;
    assert!(path.join("README").exists());
    assert_eq!(worktree::list_admin_dirs(&fx.mirror).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn branch_retry_accepts_empty_folders_below_refs() -> Result<()> {
    let fx = fixture().await?;
    let old = add_wt(&fx, "old-bisect").await?;
    // What a bisect and a rebase with merges leave behind.
    let refs = fx.mirror.join("worktrees/old-bisect/refs");
    std::fs::create_dir_all(refs.join("bisect"))?;
    std::fs::create_dir_all(refs.join("rewritten/deep"))?;
    std::fs::remove_dir_all(&old)?;
    let path = fx.path("wt/retry");
    worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/old-bisect", P).await?;
    assert!(path.join("README").exists());
    Ok(())
}

#[tokio::test]
async fn reattach_keeps_a_registration_that_still_holds_work() -> Result<()> {
    let rows = [
        ("staged", "wt/other", "staged files"),
        ("staged", "disk/old", "staged files"),
        ("disk", "wt/other", "disk may not be connected"),
        ("commit", "disk/old", "on no branch"),
        ("refs/worktree/a/b", "wt/other", "refs of its own"),
    ];
    let open = "MERGE_HEAD CHERRY_PICK_HEAD REVERT_HEAD BISECT_LOG rebase-merge index.lock modules";
    let open = open
        .split(' ')
        .map(|name| (name, "wt/other", "open Git operation"));
    for (case, target, why) in rows.into_iter().chain(open) {
        let fx = fixture().await?;
        let (old, path) = (fx.path("disk/old"), fx.path(target));
        std::fs::create_dir_all(fx.path("wt"))?;
        worktree::add(&fx.runner, &fx.mirror, &old, "fleet/old", BASE, P).await?;
        let admin = fx.mirror.join("worktrees/old");
        std::fs::write(old.join("README"), "mine")?;
        match case {
            "staged" => drop(git(&old, &["add", "README"])?),
            "commit" => {
                git(&old, &["checkout", "-q", "--detach"])?;
                git(&old, &["commit", "-qam", "mine"])?;
            }
            "disk" => {}
            file => {
                let file = admin.join(file);
                std::fs::create_dir_all(file.parent().context("parent")?)?;
                std::fs::write(file, "")?;
            }
        }
        let gone = if case == "disk" { "disk" } else { "disk/old" };
        std::fs::rename(fx.path(gone), fx.path("held"))?;
        let added =
            worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/old", P).await;
        assert!(admin.join("index").exists(), "{case} must stay");
        let error = added.err().context(case)?.to_string();
        assert!(error.contains(why) && error.contains("disk/old"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn recovery_preserves_deliberate_locks_and_existing_directories() -> Result<()> {
    let fx = fixture().await?;
    let path = add_wt(&fx, "portable").await?;
    git(
        &fx.mirror,
        &[
            "worktree",
            "lock",
            "--reason",
            "portable disk",
            path.to_str().context("UTF-8 path")?,
        ],
    )?;
    std::fs::remove_dir_all(&path)?;
    let error = worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/portable", P)
        .await
        .err()
        .context("deliberate lock should refuse recovery")?;
    assert!(error.to_string().contains("it is locked"), "{error}");
    let entries = worktree::list(&fx.runner, &fx.mirror, P).await?;
    assert!(
        entries
            .iter()
            .any(|e| e.path == path && e.locked.as_deref() == Some("portable disk"))
    );
    std::fs::create_dir_all(&path)?;
    std::fs::write(path.join("precious"), "keep")?;
    assert!(matches!(
        worktree::add_existing_branch(&fx.runner, &fx.mirror, &path, "fleet/portable", P).await,
        Err(GitError::PathExists(_))
    ));
    assert_eq!(std::fs::read_to_string(path.join("precious"))?, "keep");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_preserves_a_moved_branch() -> Result<()> {
    interrupted_add("move", false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_preserves_a_branch_referenced_by_a_symbolic_ref() -> Result<()> {
    interrupted_add("referenced", false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_preserves_a_branch_changed_to_a_symbolic_ref() -> Result<()> {
    interrupted_add("symbolic", false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_keeps_a_folder_that_git_did_not_make() -> Result<()> {
    let mut lost = Vec::new();
    // The folder appears before `worktree add` starts, or while it runs.
    for mode in ["lookup", "add"] {
        let fx = fixture().await?;
        let path = fx.path("wt/mine");
        let bin = fake_git(
            fx.tmp.path(),
            r#"
occupy() { git init -q "$CHECKOUT" && printf mine > "$CHECKOUT/personal.txt"; exit 1; }
case "$MODE $*" in
    "lookup "*" rev-parse --verify refs/heads/fleet/mine") occupy;;
    "add "*" worktree add "*) occupy;;
esac
exec git "$@"
"#,
        )?;
        let runner = test_runner_with(|c| {
            c.git_bin = bin;
            c.extra_env = vec![
                ("CHECKOUT".into(), path.as_os_str().to_owned()),
                ("MODE".into(), mode.into()),
            ];
        });
        let added = worktree::add(&runner, &fx.mirror, &path, "fleet/mine", BASE, P).await;
        let error = added.err().context("the add must fail")?.to_string();
        let personal = std::fs::read_to_string(path.join("personal.txt"));
        if personal.ok().as_deref() != Some("mine") {
            lost.push(mode);
            continue;
        }
        let named = format!("rollback incomplete; check {}", path.display());
        assert_eq!(error.contains(&named), mode == "add", "{error}");
        let branch = ["rev-parse", "--verify", "refs/heads/fleet/mine"];
        assert!(git(&fx.mirror, &branch).is_err(), "unused branch: {mode}");
    }
    assert!(lost.is_empty(), "the folder must stay: {lost:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_keeps_a_checkout_that_comes_back() -> Result<()> {
    let fx = fixture().await?;
    let path = disconnect_checkout(&fx).await?;
    // Git refuses the registered path, and then its checkout is there again.
    let bin = fake_git(
        fx.tmp.path(),
        r#"
case "$*" in *" worktree add "*)
    git "$@"
    code=$?
    mv "$HELD" "$CHECKOUT"
    exit "$code";;
esac
exec git "$@"
"#,
    )?;
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        c.extra_env = vec![
            ("CHECKOUT".into(), path.as_os_str().to_owned()),
            ("HELD".into(), fx.path("held").into_os_string()),
        ];
    });
    let added = worktree::add_existing_branch(&runner, &fx.mirror, &path, "fleet/offline", P).await;
    let error = added.err().context("the path is registered")?;
    assert!(error.to_string().contains("missing but"), "{error}");
    let file = std::fs::read_to_string(path.join("README")).ok();
    assert_eq!(file.as_deref(), Some("unstaged"), "the checkout must stay");
    assert_eq!(git(&path, &["show", ":README"])?, "staged");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_moving_base_does_not_leave_a_new_branch() -> Result<()> {
    let fx = fixture().await?;
    let old = git(&fx.mirror, &["rev-parse", BASE])?;
    commit_file(&fx.source, "new-base")?;
    fleet_git::mirror::fetch(&fx.runner, &fx.mirror, P).await?;
    let next = git(&fx.mirror, &["rev-parse", BASE])?;
    git(&fx.mirror, &["update-ref", BASE, &old])?;
    let path = fx.path("wt/moving");
    let bin = fake_git(
        fx.tmp.path(),
        r#"
case "$*" in *" branch "*) git --git-dir="$MIRROR" update-ref "$BASE_REF" "$NEXT_OID" || exit $?;; esac
case "$*" in *" worktree add "*)
    git "$@" || exit $?
    git --git-dir="$MIRROR" worktree lock --reason initializing "$CHECKOUT" || exit $?
    rm "$MIRROR/worktrees/moving/index" || exit $?
    exit 1;;
esac
exec git "$@"
"#,
    )?;
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        c.extra_env = vec![
            ("MIRROR".into(), fx.mirror.as_os_str().to_owned()),
            ("CHECKOUT".into(), path.as_os_str().to_owned()),
            ("BASE_REF".into(), BASE.into()),
            ("NEXT_OID".into(), next.into()),
        ];
    });
    assert!(
        worktree::add(&runner, &fx.mirror, &path, "fleet/moving", BASE, P)
            .await
            .is_err()
    );
    assert!(!path.exists());
    assert_eq!(worktree::list_admin_dirs(&fx.mirror).await?.len(), 0);
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/heads/fleet/moving"]
        )
        .is_err(),
        "the branch created from the new base must be removed"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_cancellation_before_spawn_preserves_a_deliberate_lock() -> Result<()> {
    let fx = fixture().await?;
    let path = add_wt(&fx, "protected").await?;
    git(
        &fx.mirror,
        &[
            "worktree",
            "lock",
            "--reason",
            "portable disk",
            path.to_str().context("UTF-8 path")?,
        ],
    )?;
    std::fs::remove_dir_all(&path)?;
    let started = fx.path("holding");
    let release = fx.path("release");
    let bin = fake_git(
        fx.tmp.path(),
        r#"
case "$*" in *fleet-test-hold*)
    touch "$HOLD_STARTED"
    while [ ! -e "$HOLD_RELEASE" ]; do sleep 0.01; done
    exit 0;;
esac
exec git "$@"
"#,
    )?;
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        c.max_concurrency = 1;
        c.default_timeout = Duration::from_secs(120);
        c.extra_env = vec![
            ("HOLD_STARTED".into(), started.as_os_str().to_owned()),
            ("HOLD_RELEASE".into(), release.as_os_str().to_owned()),
        ];
    });
    let hold = tokio::spawn({
        let runner = runner.clone();
        async move {
            runner
                .run(fleet_git::GitCall::new(["fleet-test-hold"]))
                .await
        }
    });
    tokio::time::timeout(SIGNAL_WAIT, async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let add = tokio::spawn({
        let (runner, mirror, path) = (runner.clone(), fx.mirror.clone(), path.clone());
        async move { worktree::add_existing_branch(&runner, &mirror, &path, "fleet/protected", P).await }
    });
    tokio::time::timeout(SIGNAL_WAIT, async {
        while runner.stats().queued.iter().sum::<usize>() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    add.abort();
    let Err(cancelled) = add.await else {
        bail!("add must be cancelled")
    };
    assert!(cancelled.is_cancelled());
    std::fs::write(&release, "")?;
    hold.await??;
    // The creator retains this lock through rollback; taking it is the barrier.
    let _guard = tokio::time::timeout(SIGNAL_WAIT, runner.lock_repo(&fx.mirror)).await?;
    let entries = worktree::list(&runner, &fx.mirror, P).await?;
    assert!(
        entries
            .iter()
            .any(|e| e.path == path && e.locked.as_deref() == Some("portable disk")),
        "cancellation must preserve the old lock: {entries:?}"
    );
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/heads/fleet/protected"]
        )
        .is_ok()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_tip_lookup_rolls_back_the_created_branch() -> Result<()> {
    let fx = fixture().await?;
    let path = fx.path("wt/lookup");
    let failed = fx.path("failed-lookup");
    let bin = fake_git(
        fx.tmp.path(),
        r#"
case "$*" in *" rev-parse --verify refs/heads/fleet/lookup")
    if [ ! -e "$FAILED_LOOKUP" ]; then touch "$FAILED_LOOKUP"; exit 1; fi;;
esac
exec git "$@"
"#,
    )?;
    let runner = test_runner_with(|c| {
        c.git_bin = bin;
        c.extra_env = vec![("FAILED_LOOKUP".into(), failed.as_os_str().to_owned())];
    });
    assert!(
        worktree::add(&runner, &fx.mirror, &path, "fleet/lookup", BASE, P)
            .await
            .is_err()
    );
    assert!(failed.exists(), "tip lookup must have failed");
    assert!(!path.exists());
    assert_eq!(worktree::list_admin_dirs(&fx.mirror).await?.len(), 0);
    assert!(
        git(
            &fx.mirror,
            &["rev-parse", "--verify", "refs/heads/fleet/lookup"]
        )
        .is_err(),
        "a tip lookup failure must not leave the new branch behind"
    );
    Ok(())
}

/// A retry may reset the checkout, and what has the name of a kept root stays.
#[tokio::test]
async fn a_reset_keeps_a_file_a_link_and_an_empty_folder_with_a_kept_name() -> Result<()> {
    let fx = fixture().await?;
    for kind in ["file", "link", "folder"] {
        let path = add_wt(&fx, kind).await?;
        let kept = path.join("target");
        match kind {
            "file" => std::fs::write(&kept, "mine")?,
            "link" => std::os::unix::fs::symlink("nowhere", &kept)?,
            _ => std::fs::create_dir(&kept)?,
        }
        let (branch, keep) = (format!("fleet/{kind}"), ["target".into()]);
        reset(&fx.runner, &fx.mirror, &path, &branch, &keep, Reset::Again).await?;
        assert!(kept.symlink_metadata().is_ok(), "the {kind} must stay");
    }
    Ok(())
}

/// A program writes a file directly after the check of a reset.
#[tokio::test]
async fn a_reset_keeps_a_file_that_is_newer_than_its_check() -> Result<()> {
    let fx = fixture().await?;
    let body = r#"case "$*" in *"sparse-checkout disable") echo late > "$LATE";; esac
exec git "$@""#;
    let bin = fake_git(fx.tmp.path(), body)?;
    for (name, file, kind) in [
        ("edit", "README", Reset::Recycled),
        ("again", "README", Reset::Again),
        ("new", "late.txt", Reset::Again),
        ("ignored", "late.log", Reset::Again),
    ] {
        let path = add_wt(&fx, name).await?;
        let to = format!("to-{name}");
        // The branch has a file that the checkout before it ignores.
        if name == "ignored" {
            std::fs::write(path.join(".gitignore"), "*.log")?;
            std::fs::write(path.join(file), "tracked")?;
            git(&path, &["add", "-f", "."])?;
            git(&path, &["commit", "-qm", "tracked"])?;
        }
        git(&path, &["branch", &to])?;
        if name == "ignored" {
            git(&path, &["rm", "-q", file])?;
        }
        std::fs::write(path.join("README"), "next")?;
        git(&path, &["commit", "-qam", "next"])?;
        let late = path.join(file);
        let runner = test_runner_with(|c| {
            c.git_bin = bin.clone();
            c.extra_env = vec![("LATE".into(), late.clone().into())];
        });
        let error = reset(&runner, &fx.mirror, &path, &to, &[], kind).await;
        let error = error.err().context(name)?.to_string();
        assert!(error.contains(file), "{error}");
        assert_eq!(std::fs::read_to_string(late)?, "late\n");
    }
    Ok(())
}

/// Fleet reads 1 MiB of errors. The rest can name a folder that Git cannot read.
#[tokio::test]
async fn a_removal_is_refused_when_the_errors_of_git_are_cut() -> Result<()> {
    let fx = fixture().await?;
    let path = add_wt(&fx, "errors").await?;
    let body = r#"case "$*" in *"status "*) yes 'hint: one more line' | head -c 1100000 >&2;; esac
exec git "$@""#;
    let bin = fake_git(fx.tmp.path(), body)?;
    status_for_removal(&test_runner_with(|_| ()), &path).await?;
    let runner = test_runner_with(|c| c.git_bin = bin.clone());
    let error = status_for_removal(&runner, &path).await;
    let error = error.err().context("the cut text must refuse")?.to_string();
    assert!(error.contains("more than 1 MiB of errors"), "{error}");
    Ok(())
}

/// A setting can tell Git to trust a file with the old size and the old file time.
#[tokio::test]
async fn a_removal_sees_an_edit_that_a_setting_hides() -> Result<()> {
    use std::os::unix::fs::MetadataExt as _;
    let fx = fixture().await?;
    for (key, value) in [("core.checkStat", "minimal"), ("core.trustctime", "false")] {
        let path = add_wt(&fx, value).await?;
        let file = path.join("README");
        let write = |text: &str| -> Result<i64> {
            std::fs::write(&file, text)?;
            let old = std::time::UNIX_EPOCH + Duration::from_secs(1_500_000_000);
            std::fs::File::options()
                .write(true)
                .open(&file)?
                .set_modified(old)?;
            Ok(file.metadata()?.ctime())
        };
        let before = write("hello\n")?;
        git(&path, &["update-index", "--refresh"])?;
        git(&path, &["config", key, value])?;
        // Git compares the change time in seconds.
        while write("jello\n")? == before {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let background = fleet_git::status::status(&fx.runner, &path, P).await?;
        assert!(
            !background.is_dirty(),
            "{key}: only a deletion pays for the look"
        );
        let (_, names) = status_for_removal(&fx.runner, &path).await?;
        assert_eq!(names, [std::path::PathBuf::from("README")], "{key}");
        let reuse = check_reset(&fx.runner, &path, &[], Reset::Recycled).await;
        let reuse = reuse.err().context(key)?.to_string();
        assert!(reuse.contains("README"), "{key}: {reuse}");
        git(&path, &["config", "--unset", key])?;
    }
    Ok(())
}

/// The check before a reuse of a recycled checkout; a removal uses the same look.
#[tokio::test]
async fn an_ignored_file_in_the_main_folder_refuses() -> Result<()> {
    let fx = fixture().await?;
    let path = add_wt(&fx, "ignored").await?;
    std::fs::write(path.join(".gitignore"), "*.log\n.DS_Store\n")?;
    std::fs::write(path.join("notes1.log"), "tracked")?;
    git(&path, &["add", "-f", "."])?;
    git(&path, &["commit", "-qm", "tracked"])?;
    std::fs::write(path.join(".DS_Store"), "x")?;
    let runner = test_runner_with(|_| ());
    let keep = [compact_str::CompactString::from("kept.log")];
    let look = async |runner| check_reset(runner, &path, &keep, Reset::Recycled).await;
    std::fs::write(path.join("kept.log"), "x")?;
    look(&runner).await?;
    // As a pattern, the name also fits the tracked file.
    for name in ["notes[1].log", ":(x).log"] {
        // A colon cannot be in a name on Windows.
        if std::fs::write(path.join(name), "x").is_err() {
            continue;
        }
        let error = look(&runner).await.err().context("a file must refuse")?;
        assert!(error.to_string().contains(name), "{error}");
        std::fs::remove_file(path.join(name))?;
    }
    // It reads its input first: an early end can also show as a broken pipe.
    let body = r#"case "$*" in *check-ignore*) cat >/dev/null; echo broken >&2; exit 128;; esac
exec git "$@""#;
    let bin = fake_git(fx.tmp.path(), body)?;
    let broken = test_runner_with(|c| c.git_bin = bin.clone());
    let error = look(&broken).await.err().context("a failed look")?;
    assert!(error.to_string().contains("broken"), "{error}");
    Ok(())
}
