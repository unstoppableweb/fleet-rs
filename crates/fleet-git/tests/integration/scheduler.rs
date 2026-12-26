//! `StatusScheduler`: single-flight, coalescing, priority and forgetting,
//! with a fake `git` that logs its working directory.
#![cfg(unix)]

use crate::common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use common::{fake_git, test_runner_with};
use fleet_git::{GitRunner, Priority, StatusScheduler, StatusUpdate};
use tokio::sync::mpsc::{self, Receiver};

const SIGNAL_WAIT: Duration = Duration::from_secs(120);

struct Rig {
    tmp: tempfile::TempDir,
    runner: GitRunner,
    log: PathBuf,
}

impl Rig {
    fn new(sleep: &str) -> Result<Self> {
        let sleep = sleep.to_owned();
        Self::with_script(move |_, log| {
            format!(
                "basename \"$PWD\" >> {}\nsleep {sleep}\nprintf '# branch.head main\\0'",
                log.display()
            )
        })
    }

    fn with_script(build: impl FnOnce(&Path, &Path) -> String) -> Result<Self> {
        let tmp = tempfile::tempdir()?;
        let log = tmp.path().join("log");
        let body = build(tmp.path(), &log);
        let bin = fake_git(tmp.path(), &body)?;
        let runner = test_runner_with(|c| {
            c.git_bin = bin;
            c.max_concurrency = 16;
            c.default_timeout = SIGNAL_WAIT;
        });
        Ok(Self { tmp, runner, log })
    }

    fn dir(&self, name: &str) -> Result<PathBuf> {
        let d = self.tmp.path().join(name);
        std::fs::create_dir_all(&d)?;
        Ok(d)
    }

    fn runs(&self) -> Vec<String> {
        std::fs::read_to_string(&self.log)
            .map(|s| s.lines().map(str::to_owned).collect())
            .unwrap_or_default()
    }

    async fn wait_runs(&self, n: usize) {
        tokio::time::timeout(SIGNAL_WAIT, async {
            while self.runs().len() < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {n} fake git runs"));
    }
}

struct ReleaseOnDrop(PathBuf);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "");
    }
}

fn scheduler(rig: &Rig, concurrency: usize) -> (StatusScheduler<u32>, Receiver<StatusUpdate<u32>>) {
    let (tx, rx) = mpsc::channel(64);
    (
        StatusScheduler::new(rig.runner.clone(), concurrency, tx),
        rx,
    )
}

async fn collect(rx: &mut Receiver<StatusUpdate<u32>>, n: usize) -> Vec<StatusUpdate<u32>> {
    let mut out = Vec::new();
    while out.len() < n {
        // A hang guard only: each refresh is several process spawns, which a
        // loaded host can stretch past seconds.
        match tokio::time::timeout(SIGNAL_WAIT, rx.recv()).await {
            Ok(Some(u)) => out.push(u),
            other => panic!("expected {n} updates, got {} then {other:?}", out.len()),
        }
    }
    out
}

#[tokio::test]
async fn dirty_while_running_reruns_exactly_once() -> Result<()> {
    let rig = Rig::new("0.3")?;
    let (sched, mut rx) = scheduler(&rig, 4);
    let a = rig.dir("a")?;
    sched.mark_dirty(1, a.clone(), Priority::Visible);
    rig.wait_runs(1).await;
    for _ in 0..5 {
        sched.mark_dirty(1, a.clone(), Priority::Background);
    }
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(
        rig.runs(),
        ["a", "a"],
        "one initial run plus exactly one rerun"
    );
    let got = collect(&mut rx, 2).await;
    assert!(got.iter().all(|u| u.key == 1 && u.result.is_ok()));
    assert!(rx.try_recv().is_err());
    let s = sched.stats();
    assert_eq!((s.pending, s.running, s.refreshed_total), (0, 0, 2));
    assert!(s.coalesced_total >= 5);
    Ok(())
}

#[tokio::test]
async fn never_two_concurrent_refreshes_of_one_key() -> Result<()> {
    let rig = Rig::with_script(|root, log| {
        let started = root.join("hold-started");
        let release = root.join("hold-release");
        format!(
            "basename \"$PWD\" >> '{}'\nif [ \"$(basename \"$PWD\")\" = a ]; then touch '{}'; while [ ! -e '{}' ]; do sleep 0.01; done; fi\nprintf '# branch.head main\\0'",
            log.display(),
            started.display(),
            release.display()
        )
    })?;
    let (sched, mut rx) = scheduler(&rig, 8);
    let a = rig.dir("a")?;
    let hold_started = rig.tmp.path().join("hold-started");
    let hold_release = rig.tmp.path().join("hold-release");
    let _release = ReleaseOnDrop(hold_release.clone());
    sched.mark_dirty(7, a.clone(), Priority::Visible);
    rig.wait_runs(1).await;
    tokio::time::timeout(SIGNAL_WAIT, async {
        while !hold_started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    for _ in 0..20 {
        sched.mark_dirty(7, a.clone(), Priority::Visible);
    }
    std::fs::write(&hold_release, "")?;
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    let n = rig.runs().len();
    assert_eq!(
        n, 2,
        "one held refresh plus one coalesced rerun for 20 marks"
    );
    assert_eq!(rig.runner.stats().peak_in_flight, 1);
    collect(&mut rx, n).await;
    Ok(())
}

#[tokio::test]
async fn queued_duplicates_collapse_and_latest_path_wins() -> Result<()> {
    let rig = Rig::new("0.3")?;
    let (sched, mut rx) = scheduler(&rig, 1);
    sched.mark_dirty(0, rig.dir("blocker")?, Priority::Visible);
    rig.wait_runs(1).await;
    sched.mark_dirty(1, rig.dir("old")?, Priority::Background);
    sched.mark_dirty(1, rig.dir("mid")?, Priority::Background);
    sched.mark_dirty(1, rig.dir("new")?, Priority::Background);
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(rig.runs(), ["blocker", "new"]);
    let got = collect(&mut rx, 2).await;
    assert_eq!(got[1].path, rig.tmp.path().join("new"));
    Ok(())
}

#[tokio::test]
async fn sweep_yields_to_live_late_and_promoted_keys() -> Result<()> {
    let rig = Rig::with_script(|_, _| "printf '# branch.head main\\0'".into())?;
    let (results, mut updates) = mpsc::channel(1);
    let gate = results.clone().reserve_owned().await?;
    let (started, mut starts) = mpsc::channel(16);
    let sched = StatusScheduler::<u32>::with_diff_inputs(
        rig.runner.clone(),
        5,
        results,
        std::sync::Arc::new(move |key| {
            started.try_send(*key).unwrap();
            None
        }),
    );
    let path = rig.dir("checkout")?;
    for key in 1..=12 {
        sched.mark_sweep(key, path.clone());
    }
    sched.mark_dirty(0, path.clone(), Priority::Background);
    sched.mark_sweep(0, path.clone());
    for expected in [0, 1, 2] {
        let next = tokio::time::timeout(SIGNAL_WAIT, starts.recv()).await?;
        assert_eq!(next, Some(expected));
    }
    sched.mark_dirty(13, path.clone(), Priority::Background);
    sched.mark_dirty(12, path.clone(), Priority::Visible);
    for key in [12, 13] {
        let next = tokio::time::timeout(SIGNAL_WAIT, starts.recv()).await?;
        assert_eq!(next, Some(key));
    }
    sched.mark_sweep(0, path.clone());
    sched.mark_sweep(0, path.clone());
    sched.mark_sweep(1, path.clone());
    sched.mark_dirty(1, path, Priority::Background);
    drop(gate);
    let mut keys: Vec<_> = collect(&mut updates, 16)
        .await
        .into_iter()
        .map(|update| update.key)
        .collect();
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    keys.sort_unstable();
    assert_eq!(keys, [0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
    assert!(updates.try_recv().is_err());
    let sweeps: Vec<_> = std::iter::from_fn(|| starts.try_recv().ok())
        .filter(|&key| key != 1)
        .collect();
    assert_eq!(sweeps, [3, 4, 5, 6, 7, 8, 9, 10, 11, 0]);
    Ok(())
}

#[tokio::test]
async fn priority_order_and_upgrade() -> Result<()> {
    let rig = Rig::new("0.2")?;
    let (sched, mut rx) = scheduler(&rig, 1);
    sched.mark_dirty(0, rig.dir("blocker")?, Priority::Background);
    rig.wait_runs(1).await;
    sched.mark_dirty(1, rig.dir("bg")?, Priority::Background);
    sched.mark_dirty(2, rig.dir("vis")?, Priority::Visible);
    sched.mark_dirty(3, rig.dir("int")?, Priority::Interactive);
    sched.mark_dirty(4, rig.dir("bg-upgraded")?, Priority::Background);
    sched.mark_dirty(4, rig.dir("bg-upgraded")?, Priority::Interactive);
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(rig.runs(), ["blocker", "int", "bg-upgraded", "vis", "bg"]);
    collect(&mut rx, 5).await;
    Ok(())
}

#[tokio::test]
async fn forget_drops_queued_work() -> Result<()> {
    let rig = Rig::new("0.2")?;
    let (sched, mut rx) = scheduler(&rig, 1);
    sched.mark_dirty(0, rig.dir("blocker")?, Priority::Visible);
    rig.wait_runs(1).await;
    sched.mark_dirty(1, rig.dir("doomed")?, Priority::Visible);
    sched.mark_dirty(
        0,
        Path::new(&rig.dir("blocker")?).to_owned(),
        Priority::Visible,
    ); // rerun request
    sched.forget(&1);
    sched.forget(&0); // cancels the pending rerun, not the running refresh
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(rig.runs(), ["blocker"]);
    collect(&mut rx, 1).await;
    Ok(())
}

#[tokio::test]
async fn failures_are_delivered_not_swallowed() -> Result<()> {
    let rig = Rig::new("0")?;
    let (sched, mut rx) = scheduler(&rig, 2);
    sched.mark_dirty(9, rig.tmp.path().join("does-not-exist"), Priority::Visible);
    let got = collect(&mut rx, 1).await;
    assert!(got[0].result.is_err());
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    Ok(())
}

#[tokio::test]
async fn dropped_consumer_stops_the_scheduler() -> Result<()> {
    let rig = Rig::new("0.05")?;
    let (sched, rx) = scheduler(&rig, 2);
    drop(rx);
    for i in 0..10 {
        sched.mark_dirty(i, rig.dir(&format!("d{i}"))?, Priority::Visible);
    }
    // A hang guard only: the scheduler should stop after the one or two
    // refreshes already running, which a loaded host can take seconds for.
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(sched.stats().pending, 0);
    Ok(())
}

#[tokio::test]
async fn upgraded_keys_leave_no_stale_slot_that_jumps_the_queue() -> Result<()> {
    let rig = Rig::new("0.2")?;
    let (sched, mut rx) = scheduler(&rig, 1);
    sched.mark_dirty(0, rig.dir("blocker")?, Priority::Visible);
    rig.wait_runs(1).await;
    // Key 1 is queued as Background, then upgraded: its Background slot is
    // now stale.
    sched.mark_dirty(1, rig.dir("u")?, Priority::Background);
    sched.mark_dirty(1, rig.dir("u")?, Priority::Visible);
    sched.mark_dirty(2, rig.dir("x")?, Priority::Background);
    rig.wait_runs(2).await; // u is running
    // Dirty again while running: re-queued as Background after it finishes.
    sched.mark_dirty(1, rig.dir("u2")?, Priority::Background);
    tokio::time::timeout(SIGNAL_WAIT, sched.wait_idle()).await?;
    assert_eq!(
        rig.runs(),
        ["blocker", "u", "x", "u2"],
        "the stale Background slot of key 1 must not run it ahead of key 2"
    );
    collect(&mut rx, 4).await;
    Ok(())
}
