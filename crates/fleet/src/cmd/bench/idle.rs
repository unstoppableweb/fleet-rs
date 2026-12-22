//! `fleet bench idle`: a daemon that holds many sessions and does nothing.
//!
//! The sessions are made the way a busy day leaves them: more are created
//! than may be live, so admission parks the least recently used (that is
//! what the 1,000 parked ones are). The daemon is then left alone for
//! `--secs` while its CPU and memory are sampled from outside.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use futures::StreamExt as _;
use serde_json::json;

use super::BenchEnv;
use super::daemon::{
    BENCH_SHUTDOWN_TIMEOUT, BenchDaemon, DaemonOpts, LIVE_AT_SHUTDOWN_LABEL,
    SHUTDOWN_TO_EXIT_PARKS_LABEL, wait_status,
};
use super::load;
use super::report::{Report, Section, Slo};
use super::sample::{self, Sampler};
use super::sessions::{kib_mib, list_section, ms};
use super::stats::per_sec;
use crate::cli::IdleArgs;
use crate::out::note;

pub(super) async fn run(args: IdleArgs, bx: &BenchEnv) -> Result<Report> {
    let total = args.parked + args.live;
    let (mut daemon, _) = BenchDaemon::start(DaemonOpts {
        max_live: u32::try_from(args.live)?.max(1),
        dir: bx.dir.clone(),
        fleetd: bx.fleetd.clone(),
        ..DaemonOpts::default()
    })
    .await?;
    let mut report = Report::new(
        "idle",
        json!({ "parked": args.parked, "live": args.live, "secs": args.secs }),
    );
    #[allow(
        clippy::disallowed_methods,
        reason = "standalone fleet bench creates a writable working directory"
    )]
    let work = tempfile::tempdir()?;
    let ctl = daemon.client("bench-ctl").await?;
    let base_rss_kib = daemon.sample().await.map_or(0, |s| s.rss_kib);
    let clients = Arc::new(load::pool(&daemon, 8, "bench-load").await?);
    let agent = load::agent(4, 0, false);

    note(&format!(
        "creating {total} sessions with room for {} live...",
        args.live
    ));
    let t = Instant::now();
    let results: Vec<bool> = futures::stream::iter(0..total)
        .map(|i| {
            let clients = Arc::clone(&clients);
            let req = load::create_req(&agent, work.path());
            async move { clients[i % clients.len()].create_session(req).await.is_ok() }
        })
        .buffer_unordered(8)
        .collect()
        .await;
    let created = results.iter().filter(|ok| **ok).count();
    let want_live = args.live as u64;
    let (status, settled) = wait_status(
        &daemon,
        &ctl,
        Duration::from_secs(300),
        "sessions to settle",
        |s| {
            usize::try_from(s.counters.sessions).is_ok_and(|n| n >= created)
                && s.counters.sessions_live >= want_live.min(created as u64)
        },
    )
    .await?;
    let build = t.elapsed();
    drop(clients);
    let mut sec = Section::new("population");
    sec.int("sessions created", created as u64, "")
        .num("create rate", per_sec(created as u64, build), "sessions/s")
        .num("settled after", ms(build + settled), "ms")
        .int("live", status.counters.sessions_live, "")
        .int(
            "parked or otherwise not live",
            status.counters.sessions - status.counters.sessions_live,
            "",
        )
        .int(
            "evictions (admission parked the LRU)",
            status.counters.evictions,
            "",
        );
    report.sections.push(sec);

    // A moment for the store writer, checkpoints and caches to settle.
    tokio::time::sleep(Duration::from_secs(5)).await;
    note(&format!("sampling the idle daemon for {} s...", args.secs));
    let sampler = Sampler::start(daemon.pid(), Duration::from_secs(1));
    let before = daemon.status(&ctl).await?;
    tokio::time::sleep(Duration::from_secs(args.secs)).await;
    let after = daemon.status(&ctl).await?;
    let window = sampler.stop().await;
    let fds = sample::open_fds(daemon.pid()).await;
    let mut sec = Section::new("idle daemon");
    sec.num("window", ms(window.wall) / 1000.0, "s")
        .num("cpu over the window", window.cpu_percent(), "% of one core")
        .num("cpu seconds used", window.cpu_secs, "s")
        .num("rss baseline (empty daemon)", kib_mib(base_rss_kib), "MiB")
        .num("rss end", window.rss_end_mib(), "MiB")
        .num("rss peak in window", window.rss_peak_mib(), "MiB")
        .num(
            "rss per session (end - baseline)",
            window.rss_end_kib.saturating_sub(base_rss_kib) as f64 / total.max(1) as f64,
            "KiB",
        )
        .int(
            sample::OPEN_RESOURCES_LABEL,
            fds.unwrap_or(0),
            sample::OPEN_RESOURCES_UNIT,
        )
        .int(
            "store ops in the window",
            after.counters.store_ops - before.counters.store_ops,
            "",
        )
        .int(
            "events published in the window",
            after.counters.events_published - before.counters.events_published,
            "",
        )
        .int(
            "idle parks in the window",
            after.counters.idle_parks - before.counters.idle_parks,
            "",
        );
    report.sections.push(sec);
    report.sections.push(list_section(&ctl, 100).await?);

    // The restart measures a cold start, so nothing may resume on its own.
    ctl.set_on_restart(Some(fleet_core::model::OnRestart::Manual))
        .await?;
    drop(ctl);
    let live_at_stop = after.counters.sessions_live;
    let term = daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    let cold = daemon.restart().await?;
    let ctl = daemon.client("bench-ctl").await?;
    let restarted = daemon.status(&ctl).await?;
    let mut sec = Section::new(format!("restart with {total} sessions in the store"));
    sec.int(LIVE_AT_SHUTDOWN_LABEL, live_at_stop, "")
        .num(SHUTDOWN_TO_EXIT_PARKS_LABEL, ms(term), "ms")
        .num("restart: spawn to first ping", ms(cold), "ms")
        .int(
            "sessions known after restart",
            restarted.counters.sessions,
            "",
        )
        .int("live after restart", restarted.counters.sessions_live, "");
    report.sections.push(sec);
    drop(ctl);
    daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;

    let rss_limit = 100.0 + 64.0 * total as f64 / 1024.0;
    report.slo.push(Slo::below(
        "daemon idle CPU",
        window.cpu_percent(),
        0.5,
        "% of one core",
        args.secs >= 30,
    ));
    report.slo.push(Slo::below(
        "daemon RSS (100 MiB + 64 KiB/session)",
        window.rss_end_mib(),
        rss_limit,
        "MiB",
        true,
    ));
    Ok(report)
}
