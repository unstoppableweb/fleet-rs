//! Many worktrees on one mirror: create, list, status-all, remove.
//!
//! Both `scale_200` and `scale_1000` are `#[ignore]`d because they are slow.
//! Run them explicitly with
//! `cargo test -p fleet-git --features perf --test scale -- --ignored --nocapture`.

mod common;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use common::{fixture_with, test_runner_with};
use fleet_git::{Priority, Reaper, StatusScheduler, StatusUpdate, mirror, tracking, worktree};
use tokio::task::JoinSet;

const FILES: usize = 100;

fn per(total: Duration, n: usize) -> Duration {
    total / u32::try_from(n.max(1)).unwrap_or(u32::MAX)
}

async fn scale(n: usize) -> Result<()> {
    let runner = test_runner_with(|c| c.max_concurrency = 8);
    let fx = fixture_with(FILES, runner.clone()).await?;
    let base = mirror::default_base_ref(
        &runner,
        &fx.mirror,
        &fx.default_branch,
        Priority::Interactive,
    )
    .await?;

    // Create: all requests fired at once; the per-repo lock serialises them.
    let started = Instant::now();
    let mut set = JoinSet::new();
    for i in 0..n {
        let (runner, mirror, base) = (runner.clone(), fx.mirror.clone(), base.clone());
        let path = fx.path("wt").join(format!("w{i:04}"));
        set.spawn(async move {
            worktree::add(
                &runner,
                &mirror,
                &path,
                &format!("fleet/w{i:04}"),
                &base,
                Priority::Visible,
            )
            .await
        });
    }
    let mut marks = Vec::new();
    while let Some(r) = set.join_next().await {
        r??;
        marks.push(started.elapsed());
    }
    let create = started.elapsed();
    // Mean cost per add within each decile shows whether it degrades with N.
    let step = (n / 10).max(1);
    let deciles: Vec<_> = (step..=n)
        .step_by(step)
        .map(|k| {
            let prev = k.checked_sub(step + 1).map_or(Duration::ZERO, |p| marks[p]);
            per(marks[k - 1].saturating_sub(prev), step)
        })
        .collect();
    eprintln!("[{n}] per-add by decile: {deciles:?}");
    eprintln!(
        "[{n}] create:       {create:?}  ({:?}/worktree)",
        per(create, n)
    );

    // List (one git call) and admin-dir scan (no git).
    let t = Instant::now();
    let listed = worktree::list(&runner, &fx.mirror, Priority::Interactive).await?;
    eprintln!(
        "[{n}] worktree list: {:?} ({} entries)",
        t.elapsed(),
        listed.len()
    );
    assert_eq!(listed.len(), n + 1);
    let t = Instant::now();
    let admin = worktree::list_admin_dirs(&fx.mirror).await?;
    eprintln!(
        "[{n}] admin-dir scan: {:?} ({} dirs)",
        t.elapsed(),
        admin.len()
    );
    assert_eq!(admin.len(), n);

    // Tracking for every branch: one for-each-ref.
    let t = Instant::now();
    let tr = tracking(&runner, &fx.mirror, Priority::Interactive).await?;
    eprintln!(
        "[{n}] tracking (1 call): {:?} ({} branches)",
        t.elapsed(),
        tr.len()
    );
    assert_eq!(tr.len(), n);

    // Status of everything through the scheduler (budget 8, 16 workers).
    let (tx, mut rx) = tokio::sync::mpsc::channel::<StatusUpdate<usize>>(256);
    let sched = StatusScheduler::new(runner.clone(), 16, tx);
    let spawned_before = runner.stats().spawned_total;
    let started = Instant::now();
    for i in 0..n {
        sched.mark_dirty(
            i,
            fx.path("wt").join(format!("w{i:04}")),
            Priority::Background,
        );
    }
    let mut seen = HashSet::new();
    while seen.len() < n {
        let u = rx.recv().await.context("scheduler alive")?;
        let st = u.result?;
        assert_eq!(
            st.branch.as_deref(),
            Some(format!("fleet/w{:04}", u.key).as_str())
        );
        assert!(!st.is_dirty());
        seen.insert(u.key);
    }
    let status_all = started.elapsed();
    sched.wait_idle().await;
    eprintln!(
        "[{n}] status-all:   {status_all:?}  ({:?}/worktree, {} git spawns)",
        per(status_all, n),
        runner.stats().spawned_total - spawned_before
    );

    // Remove all: rename each into trash, one prune, reaper deletes.
    let trash = fx.path("trash");
    let started = Instant::now();
    let reaper = Reaper::new(&trash, 2);
    for i in 0..n {
        let p = fx.path("wt").join(format!("w{i:04}"));
        if let Some(entry) = worktree::trash_checkout(&p, &trash).await? {
            reaper.enqueue(entry).await;
        }
    }
    let renamed = started.elapsed();
    worktree::prune(&runner, &fx.mirror, Priority::Interactive).await?;
    let pruned = started.elapsed();
    reaper.wait_idle().await;
    eprintln!(
        "[{n}] remove-all:   rename {renamed:?}, +prune {pruned:?}, +reap {:?}",
        started.elapsed()
    );
    assert_eq!(
        worktree::list(&runner, &fx.mirror, Priority::Interactive)
            .await?
            .len(),
        1
    );
    assert_eq!(reaper.stats().deleted_total, u64::try_from(n)?);

    let s = runner.stats();
    eprintln!(
        "[{n}] runner: spawned {} failed {} peak_in_flight {} bg wait mean {:?} max {:?}",
        s.spawned_total,
        s.failed_total,
        s.peak_in_flight,
        s.wait(Priority::Background).mean(),
        s.wait(Priority::Background).max
    );
    assert!(s.peak_in_flight <= 8);
    assert_eq!(s.failed_total, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow scale test; run with: cargo test -p fleet-git --features perf --test scale -- --ignored"]
async fn scale_200() -> Result<()> {
    scale(200).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "slow: 1,000 real worktrees; run explicitly with --ignored"]
async fn scale_1000() -> Result<()> {
    scale(1000).await
}
