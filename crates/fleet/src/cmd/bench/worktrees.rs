//! `fleet bench worktrees`: M git worktrees tracked by one daemon.
//!
//! The fixture is the user's own repository with M linked worktrees made by
//! plain `git worktree add` (the *attached* case, which is the one a real
//! user has); `--mode owned` has the daemon create them instead (bounded by
//! `--timeout-secs`, and slow: git is O(worktrees) per add).
//!
//! Measured: attaching all M, the initial status wave, a status storm
//! (refresh everything), list latency, and a daemon restart (cold start to
//! accepting connections, and to every status being cached again).

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use fleet_client::{AddProject, Client, CreateWorktree, SubscriptionItem};
use fleet_core::WorktreeId;
use fleet_protocol::{EventBody, PageRequest, SubscriptionFilter, Topics};
use futures::StreamExt as _;
use serde_json::json;
use tokio::process::Command;

use super::BenchEnv;
use super::daemon::{
    BENCH_SHUTDOWN_TIMEOUT, BenchDaemon, DaemonOpts, SHUTDOWN_TO_EXIT_FLUSH_LABEL,
};
use super::report::{Report, Section, Slo};
use super::sample::Sampler;
use super::sessions::{kib_mib, ms};
use super::stats::{Summary, per_sec};
use crate::cli::{WorktreeMode, WorktreesArgs};
use crate::out::note;

fn git_command(dir: &Path, args: &[&str]) -> Command {
    let null_path = if cfg!(windows) { "nul" } else { "/dev/null" };
    let hooks_path = format!("core.hooksPath={null_path}");
    let mut cmd = Command::new("git");
    cmd.args([
        "-c",
        "user.name=bench",
        "-c",
        "user.email=bench@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "-c",
        &hooks_path,
    ]);
    #[cfg(windows)]
    cmd.args(["-c", "core.longpaths=true"]);
    cmd.args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", null_path)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .stdin(Stdio::null());
    #[cfg(windows)]
    cmd.creation_flags(super::daemon::CREATE_NO_WINDOW);
    cmd
}

async fn git(dir: &Path, args: &[&str]) -> Result<()> {
    let out = git_command(dir, args).output().await?;
    if !out.status.success() {
        bail!(
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}

/// `git worktree add` with a few retries: concurrent adds in one repository
/// race on git's own lock files (e.g. `commondir`), which is a fixture
/// problem, not something the bench measures.
async fn add_worktree(src: &Path, path: &Path, branch: &str) -> Result<()> {
    const ATTEMPTS: u32 = 4;
    let path_str = path.to_str().context("utf-8 path")?;
    let mut attempt = 1;
    loop {
        // `-B` on retries: a failed add may already have created the branch.
        let flag = if attempt == 1 { "-b" } else { "-B" };
        match git(src, &["worktree", "add", "-q", flag, branch, path_str]).await {
            Ok(()) => return Ok(()),
            Err(e) if attempt >= ATTEMPTS => return Err(e),
            Err(_) => {
                let _ = tokio::fs::remove_dir_all(path).await;
                git(src, &["worktree", "prune"]).await?;
                tokio::time::sleep(Duration::from_millis(50 * u64::from(attempt))).await;
                attempt += 1;
            }
        }
    }
}

pub(super) async fn run(args: WorktreesArgs, bx: &BenchEnv) -> Result<Report> {
    let m = args.worktrees;
    let mut report = Report::new(
        "worktrees",
        json!({ "worktrees": m, "mode": format!("{:?}", args.mode), "files": args.files,
                "storm_rounds": args.storm_rounds, "timeout_secs": args.timeout_secs }),
    );
    #[allow(
        clippy::disallowed_methods,
        reason = "standalone fleet bench creates a writable Git fixture"
    )]
    let root = tempfile::tempdir().context("fixture directory")?;
    let src = root.path().join("repo");
    std::fs::create_dir_all(&src)?;

    // ---- fixture --------------------------------------------------------------
    note(&format!("building a repository and {m} worktrees..."));
    git(&src, &["init", "-q", "-b", "main"]).await?;
    for i in 0..args.files {
        let dir = src.join(format!("d{}", i % 10));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(
            dir.join(format!("f{i}.txt")),
            format!("file {i}\n").repeat(20),
        )?;
    }
    git(&src, &["add", "."]).await?;
    git(&src, &["commit", "-q", "-m", "initial"]).await?;
    let wt_root = root.path().join("wt");
    std::fs::create_dir_all(&wt_root)?;
    let mut sec = Section::new("fixture");
    let mut paths: Vec<PathBuf> = Vec::new();
    if args.mode == WorktreeMode::Attached {
        let started = Instant::now();
        let results: Vec<Result<PathBuf>> = futures::stream::iter(0..m)
            .map(|i| {
                let (src, wt_root) = (src.clone(), wt_root.clone());
                async move {
                    let path = wt_root.join(format!("w{i:04}"));
                    add_worktree(&src, &path, &format!("bench/w{i:04}")).await?;
                    Ok(path)
                }
            })
            .buffer_unordered(args.setup_concurrency)
            .collect()
            .await;
        for r in results {
            paths.push(r?);
        }
        paths.sort();
        sec.num(
            "git worktree add (all, setup only)",
            ms(started.elapsed()),
            "ms",
        );
    }
    report.sections.push(sec);
    note("fixture ready; starting the daemon");

    // ---- daemon ---------------------------------------------------------------
    let (mut daemon, first_start) = BenchDaemon::start(DaemonOpts {
        extra_limits: Vec::new(),
        dir: bx.dir.clone(),
        fleetd: bx.fleetd.clone(),
        ..DaemonOpts::default()
    })
    .await?;
    let ctl = daemon.client("bench-ctl").await?;
    // Nothing reads this subscription while 1,000 worktrees are attached
    // (thousands of events): give it a queue that can hold them.
    let sub_client = fleet_client::Client::connect_with(
        &daemon.paths,
        &super::daemon::connect_options("bench-sub").subscription_queue(1 << 20),
    )
    .await?;
    let mut sub = sub_client
        .subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: false,
                    projects: false,
                    worktrees: true,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_millis(500));
    let status0 = daemon.status(&ctl).await?;

    let t = Instant::now();
    let project = ctl
        .add_project(AddProject::local(&src).name("bench"))
        .await
        .context("add project")?;
    let add_project = t.elapsed();

    let ids: Vec<WorktreeId>;
    let t = Instant::now();
    match args.mode {
        WorktreeMode::Attached => {
            let found = ctl.discover_worktrees(project.id).await?;
            let discover = t.elapsed();
            let t = Instant::now();
            // What `fleet wt attach --all` does with a scan: the bulk request
            // (the client sends it in chunks of at most MAX_ATTACH_PATHS).
            let results = ctl
                .attach_worktrees(project.id, paths.iter().cloned())
                .await?;
            let mut got = Vec::new();
            for r in results {
                match r.outcome.entry() {
                    Some(entry) => got.push(entry.worktree.id),
                    None => bail!("could not attach {}: {:?}", r.path.display(), r.outcome),
                }
            }
            ids = got;
            let mut sec = Section::new("attach");
            sec.num("add project (mirror clone)", ms(add_project), "ms")
                .int("candidates discovered", found.len() as u64, "")
                .num("scan (discover)", ms(discover), "ms")
                .num("attach all (bulk requests)", ms(t.elapsed()), "ms")
                .num(
                    "attach rate",
                    per_sec(ids.len() as u64, t.elapsed()),
                    "worktrees/s",
                );
            report.sections.push(sec);
        }
        WorktreeMode::Owned => {
            let deadline = Instant::now() + Duration::from_secs(args.timeout_secs);
            let mut got = Vec::new();
            let results: Vec<_> = futures::stream::iter(0..m)
                .map(|_| {
                    let c = ctl.clone();
                    async move { c.create_worktree(CreateWorktree::new(project.id)).await }
                })
                .buffer_unordered(64)
                .collect()
                .await;
            for r in results {
                got.push(r?.worktree.id);
            }
            ids = got;
            let mut sec = Section::new("create (owned)");
            sec.num("add project (mirror clone)", ms(add_project), "ms")
                .num("rows registered", ms(t.elapsed()), "ms");
            report.sections.push(sec);
            let _ = deadline;
        }
    }
    let m_actual = ids.len();

    // ---- initial statuses --------------------------------------------------------
    let t = Instant::now();
    wait_for_statuses(&mut sub, m_actual, Duration::from_secs(args.timeout_secs)).await?;
    let initial_wave = t.elapsed();
    let spawns_initial =
        daemon.status(&ctl).await?.counters.git_spawns - status0.counters.git_spawns;

    // ---- status storm ----------------------------------------------------------------
    // Fingerprints are only trusted when older than the scan: let them age.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let mut storm_times = Vec::new();
    for _ in 0..args.storm_rounds {
        let before = daemon.status(&ctl).await?;
        let sampler = Sampler::start(daemon.pid(), Duration::from_millis(250));
        let since = fleet_core::Timestamp::now();
        let t = Instant::now();
        ctl.refresh_worktree_status(ids.clone()).await?;
        wait_refreshed(
            &ctl,
            project.id,
            since,
            m_actual,
            Duration::from_secs(args.timeout_secs),
        )
        .await?;
        let took = t.elapsed();
        let window = sampler.stop().await;
        let after = daemon.status(&ctl).await?;
        storm_times.push(took);
        let mut sec = Section::new("status storm (refresh every worktree)");
        sec.num("wall", ms(took), "ms")
            .num("per worktree", ms(took) / m_actual.max(1) as f64, "ms")
            .int(
                "git spawns",
                after.counters.git_spawns - before.counters.git_spawns,
                "",
            )
            .num("daemon cpu", window.cpu_percent(), "% of one core")
            .num("daemon rss peak", kib_mib(window.rss_peak_kib), "MiB");
        report.sections.push(sec);
    }

    // ---- list latency -------------------------------------------------------------------
    let mut lat = Vec::new();
    for _ in 0..20 {
        let t = Instant::now();
        let all = ctl.all_worktrees(Some(project.id)).await?;
        lat.push(t.elapsed());
        if all.len() != m_actual {
            bail!("listed {} of {m_actual} worktrees", all.len());
        }
    }
    let one_page = {
        let mut v = Vec::new();
        for _ in 0..50 {
            let t = Instant::now();
            ctl.list_worktrees(Some(project.id), PageRequest::first(50))
                .await?;
            v.push(t.elapsed());
        }
        v
    };
    let window = sampler.stop().await;
    let mut sec = Section::new("daemon with the worktrees tracked");
    sec.latency("list all (paged)", &Summary::of_durations(&lat))
        .latency("list one page of 50", &Summary::of_durations(&one_page))
        .num("initial status wave", ms(initial_wave), "ms")
        .int("git spawns for the initial wave", spawns_initial, "")
        .num("rss peak (whole run)", window.rss_peak_mib(), "MiB")
        .num("rss end", window.rss_end_mib(), "MiB");
    report.sections.push(sec);

    // ---- restart ------------------------------------------------------------------------
    drop(sub);
    drop(sub_client);
    drop(ctl);
    let term = daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    let mut cold = Vec::new();
    let mut cached = Vec::new();
    let mut spawns_after_restart = 0;
    for _ in 0..3 {
        let took = daemon.restart().await?;
        cold.push(took);
        let ctl = daemon.client("bench-ctl").await?;
        let spawns0 = daemon.status(&ctl).await?.counters.git_spawns;
        let t = Instant::now();
        loop {
            let entries = ctl.all_worktrees(Some(project.id)).await?;
            if entries.len() == m_actual && entries.iter().all(|e| e.status.is_some()) {
                break;
            }
            if t.elapsed() > Duration::from_secs(args.timeout_secs) {
                bail!("statuses did not come back after the restart");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cached.push(took + t.elapsed());
        spawns_after_restart = daemon.status(&ctl).await?.counters.git_spawns - spawns0;
        drop(ctl);
        daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    }
    let cold_summary = Summary::of_durations(&cold);
    let mut sec = Section::new(format!("restart with {m_actual} worktrees"));
    sec.num(SHUTDOWN_TO_EXIT_FLUSH_LABEL, ms(term), "ms")
        .num(
            "first start (empty data root): spawn to ping",
            ms(first_start),
            "ms",
        )
        .num(
            "cold start: spawn to first ping, p50 of 3",
            cold_summary.p50_ms,
            "ms",
        )
        .num("cold start: slowest of 3", cold_summary.max_ms, "ms")
        .num(
            "spawn to every worktree listed with a status, p50 of 3",
            Summary::of_durations(&cached).p50_ms,
            "ms",
        )
        .int("git spawns after the restart", spawns_after_restart, "");
    report.sections.push(sec);

    report.slo.push(Slo::below(
        "cold start with 1,000 worktrees (to accept connections)",
        cold_summary.max_ms,
        500.0,
        "ms",
        m_actual >= 1000,
    ));
    Ok(report)
}

/// Waits until `want` worktrees have a status observed at or after `since`.
async fn wait_refreshed(
    ctl: &Client,
    project: fleet_core::ProjectId,
    since: fleet_core::Timestamp,
    want: usize,
    limit: Duration,
) -> Result<()> {
    let started = Instant::now();
    loop {
        let all = ctl.all_worktrees(Some(project)).await?;
        let fresh = all
            .iter()
            .filter(|e| {
                e.status
                    .as_ref()
                    .and_then(|s| s.observed_at)
                    .is_some_and(|at| at >= since)
            })
            .count();
        if fresh >= want {
            return Ok(());
        }
        if started.elapsed() > limit {
            bail!("only {fresh} of {want} worktrees were refreshed in {limit:?}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Waits until `WorktreeStatus` events for `want` distinct worktrees arrived.
async fn wait_for_statuses(
    sub: &mut fleet_client::Subscription,
    want: usize,
    limit: Duration,
) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    let deadline = tokio::time::Instant::now() + limit;
    while seen.len() < want {
        let item = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "only {} of {want} statuses arrived in {limit:?}",
                    seen.len()
                )
            })?;
        match item {
            Some(SubscriptionItem::Event(env)) => {
                if let EventBody::WorktreeStatus { id, .. } = env.body {
                    seen.insert(id);
                }
            }
            Some(SubscriptionItem::SnapshotRequired(r)) => {
                bail!("subscription needs a snapshot ({r:?}); the run is no longer valid");
            }
            Some(SubscriptionItem::Deltas(_)) => {}
            None => bail!("subscription ended"),
        }
    }
    Ok(())
}

#[cfg(all(test, windows))]
mod tests {
    use std::ffi::OsStr;

    use fleet_test_tempdir as tempfile;

    use super::git_command;

    #[tokio::test]
    async fn windows_git_command_enables_core_longpaths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd = git_command(dir.path(), &["status"]);
        let args: Vec<&OsStr> = cmd.as_std().get_args().collect();
        let longpaths_pos = args
            .windows(2)
            .position(|pair| pair == [OsStr::new("-c"), OsStr::new("core.longpaths=true")])
            .expect("git command must pass -c core.longpaths=true");
        let subcmd_pos = args
            .iter()
            .position(|arg| *arg == OsStr::new("status"))
            .expect("git subcommand must be present");
        assert!(longpaths_pos + 1 < subcmd_pos);

        let out = git_command(dir.path(), &["config", "--get", "core.longpaths"])
            .output()
            .await
            .expect("run git config --get core.longpaths");
        assert!(out.status.success(), "git config query failed");
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "true");
    }
}
