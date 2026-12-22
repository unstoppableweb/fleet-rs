//! `fleet bench sessions`: N fake sessions x T turns through a real daemon.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use fleet_client::Client;
use fleet_core::SessionId;
use fleet_protocol::{PageRequest, SessionFilter, SessionStateKind};
use futures::StreamExt as _;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::BenchEnv;
use super::daemon::{
    BENCH_SHUTDOWN_TIMEOUT, BenchDaemon, DaemonOpts, LIVE_AT_SHUTDOWN_LABEL, SHUTDOWN_SECTION,
    SHUTDOWN_TO_EXIT_LABEL, wait_status,
};
use super::load::{self, Collected, Waiters};
use super::report::{Report, Section, Slo};
use super::sample::{self, Sampler};
use super::stats::{Summary, per_sec};
use crate::cli::SessionsArgs;
use crate::out::note;

pub(super) async fn run(args: SessionsArgs, bx: &BenchEnv) -> Result<Report> {
    let n = args.sessions;
    let max_live = args
        .max_live
        .unwrap_or_else(|| u32::try_from(args.sessions.max(1)).unwrap_or(u32::MAX));
    let mut env = Vec::new();
    if let Some(reaper) = args.reaper {
        env.push(("FLEET_PROC_REAPER".to_owned(), reaper.as_str().to_owned()));
    }
    let (mut daemon, start_took) = BenchDaemon::start(DaemonOpts {
        max_live,
        max_starting: args.max_starting,
        extra_limits: args.limits.clone(),
        dir: bx.dir.clone(),
        fleetd: bx.fleetd.clone(),
        env,
        ..DaemonOpts::default()
    })
    .await?;
    let params = json!({
        "sessions": n, "turns": args.turns, "chunks": args.chunks,
        "interval_ms": args.interval_ms, "prompt_bytes": args.prompt_bytes,
        "procs": args.procs, "max_live": max_live, "max_starting": args.max_starting,
        "connections": args.connections, "subscribers": args.subscribers,
        "reaper": args.reaper.map(crate::cli::ReaperArg::as_str), "churn": args.churn, "limits": args.limits,
    });
    let mut report = Report::new("sessions", params);
    report.sections.push({
        let mut s = Section::new("daemon start");
        s.num("spawn to first ping", ms(start_took), "ms");
        s
    });

    #[allow(
        clippy::disallowed_methods,
        reason = "standalone fleet bench creates a writable working directory"
    )]
    let work = tempfile::tempdir().context("session working directory")?;
    let ctl = daemon.client("bench-ctl").await?;
    let base_rss_kib = daemon.sample().await.map_or(0, |s| s.rss_kib);
    let agent = load::agent(args.chunks, args.interval_ms, args.procs);
    let clients = Arc::new(load::pool(&daemon, args.connections, "bench-load").await?);

    // Subscribers first, so no event of the run is missed.
    let stop = CancellationToken::new();
    let waiters = Arc::new(Waiters::default());
    let mut subscribers = Vec::new();
    let sub_clients =
        load::pool_with_queue(&daemon, args.subscribers, "bench-sub", Some(1 << 18)).await?;
    for (i, client) in sub_clients.iter().enumerate() {
        let waiters = (i == 0).then(|| Arc::clone(&waiters));
        subscribers
            .push(load::subscribe_and_collect(client, args.deltas, waiters, stop.clone()).await?);
    }
    let status0 = daemon.status(&ctl).await?;

    // ---- create ------------------------------------------------------------
    note(&format!("creating {n} sessions..."));
    let sampler = Sampler::start(daemon.pid(), Duration::from_secs(1));
    let created = Instant::now();
    let create_lat: Vec<Duration> = futures::stream::iter(0..n)
        .map(|i| {
            let clients = Arc::clone(&clients);
            let req = load::create_req(&agent, work.path());
            async move {
                let t = Instant::now();
                let r = clients[i % clients.len()].create_session(req).await;
                (r, t.elapsed())
            }
        })
        .buffer_unordered(args.create_concurrency)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .filter_map(|(r, d)| r.ok().map(|s| (s.id, d)))
        .map(|(_, d)| d)
        .collect();
    let create_wall = created.elapsed();
    let created_ok = create_lat.len();
    let want_live = u64::try_from(created_ok.min(max_live as usize)).unwrap_or(u64::MAX);
    let (status_live, live_after) = wait_status(
        &daemon,
        &ctl,
        Duration::from_secs(300),
        "sessions to go live",
        |s| {
            s.counters.sessions_live >= want_live
                || s.counters.sessions >= n as u64
                    && s.counters.sessions_live + s.counters.evictions >= want_live
        },
    )
    .await?;
    let create_window = sampler.stop().await;
    let rss_after_create_kib = daemon.sample().await.map_or(0, |s| s.rss_kib);

    let mut sec = Section::new("create");
    sec.int("sessions requested", n as u64, "")
        .int("sessions created", created_ok as u64, "")
        .num("create wall", ms(create_wall), "ms")
        .num(
            "create throughput",
            per_sec(created_ok as u64, create_wall),
            "sessions/s",
        )
        .latency("create request", &Summary::of_durations(&create_lat))
        .num("all live after", ms(create_wall + live_after), "ms")
        .int("sessions live", status_live.counters.sessions_live, "")
        .int("child processes", status_live.counters.child_processes, "")
        .int(
            "evictions",
            status_live.counters.evictions - status0.counters.evictions,
            "",
        )
        .num(
            "daemon cpu during create",
            create_window.cpu_percent(),
            "% of one core",
        );
    report.sections.push(sec);

    // ---- turns -------------------------------------------------------------
    let ids: Vec<SessionId> = load::list_ids(&ctl).await?;
    let played = load::effective_chunks(args.prompt_bytes, args.chunks);
    let nominal = Duration::from_millis(args.interval_ms) * played;
    let status_t0 = daemon.status(&ctl).await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_secs(1));
    let turns_started = Instant::now();
    let plan = load::TurnPlan {
        turns: args.turns,
        prompt: "x".repeat(args.prompt_bytes.max(1)),
        nominal,
        spread: args.spread_ms.map_or(nominal, Duration::from_millis),
        concurrency: args.turn_concurrency.unwrap_or(
            usize::try_from(max_live)
                .unwrap_or(usize::MAX)
                .saturating_sub(8)
                .max(1),
        ),
    };
    // Store queue depth is polled while the turns run: a queue that sits at
    // its capacity means the writer is the bottleneck (actors then wait).
    let depth_stop = CancellationToken::new();
    let depth_poller = {
        let (client, stop) = (ctl.clone(), depth_stop.clone());
        tokio::spawn(async move {
            let (mut peak, mut cap_hits) = (0u64, 0u64);
            while !stop.is_cancelled() {
                if let Ok(s) = client.daemon_status().await {
                    peak = peak.max(s.counters.store_queue_depth);
                    cap_hits += u64::from(s.counters.store_queue_depth >= 4000);
                }
                tokio::select! {
                    () = stop.cancelled() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            (peak, cap_hits)
        })
    };
    let results = load::run_turns(&clients, &ids, &waiters, &plan).await?;
    depth_stop.cancel();
    let (queue_peak, queue_full_samples) = depth_poller.await.unwrap_or_default();
    let (sends, turn_lat, errors, lost_turns) =
        (results.sends, results.turns, results.errors, results.lost);
    let turns_wall = turns_started.elapsed();
    let turn_window = sampler.stop().await;
    let status_t1 = daemon.status(&ctl).await?;

    let mut sec = Section::new("turns");
    sec.int("turns completed", turn_lat.len() as u64, "")
        .int("errors", errors, "")
        .int("turn ends lost to a lagged subscription", lost_turns, "")
        .num("turns wall", ms(turns_wall), "ms")
        .num("nominal turn duration", ms(nominal), "ms")
        .latency("send_turn request", &Summary::of_durations(&sends));
    let tl = Summary::of_durations(&turn_lat);
    sec.latency("turn (send to TurnEnded seen)", &tl)
        .num(
            "turn minus nominal, p50 (includes the fake's timer drift)",
            tl.p50_ms - ms(nominal),
            "ms",
        )
        .num("turn minus nominal, p99", tl.p99_ms - ms(nominal), "ms");
    report.sections.push(sec);

    // Let the subscribers drain, then stop them.
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.cancel();
    let mut collected = Collected::default();
    for s in subscribers {
        let c = s.await.context("subscriber task")?;
        collected.latency_micros.extend(c.latency_micros);
        collected.events += c.events;
        collected.stamped += c.stamped;
        collected.turn_ends += c.turn_ends;
        collected.delta_batches += c.delta_batches;
        collected.gaps += c.gaps;
        collected.snapshots.extend(c.snapshots);
        collected.snapshot_times.extend(c.snapshot_times);
        collected.ended |= c.ended;
        if collected.slow_by_second.len() < c.slow_by_second.len() {
            collected
                .slow_by_second
                .resize(c.slow_by_second.len(), (0, 0));
        }
        for (slot, add) in collected.slow_by_second.iter_mut().zip(&c.slow_by_second) {
            slot.0 += add.0;
            slot.1 = slot.1.max(add.1);
        }
    }
    let lat = Summary::of_micros(&mut collected.latency_micros);
    let subs = args.subscribers.max(1) as u64;
    let events_per_sec = per_sec(collected.stamped / subs, turns_wall);
    let mut sec = Section::new("events (emit in the harness -> received by a client)");
    sec.int("subscribers", subs, "")
        .int(
            "durable events received (all subscribers)",
            collected.events,
            "",
        )
        .int("stamped upserts received", collected.stamped, "")
        .num(
            "stamped upserts/s per subscriber",
            events_per_sec,
            "events/s",
        )
        .latency("event latency", &lat)
        .num("event latency mean", lat.mean_ms, "ms")
        .int("events slower than 20 ms", lat.over_20ms, "")
        .int("events slower than 100 ms", lat.over_100ms, "")
        .int("journal gaps seen", collected.gaps, "")
        .int(
            "snapshot-required notices",
            collected.snapshots.len() as u64,
            "",
        )
        .int(
            "delta batches (0 unless --deltas)",
            collected.delta_batches,
            "",
        );
    report.sections.push(sec);

    drop(sub_clients);
    let slow_seconds: Vec<String> = collected
        .slow_by_second
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| *n > 0)
        .map(|(s, (n, max))| format!("{s}s: {n} (max {:.0} ms)", f64::from(*max) / 1000.0))
        .collect();
    if !slow_seconds.is_empty() {
        report.note(format!(
            "events over 20 ms late, by second since the first stamped event: {}",
            slow_seconds.join(", ")
        ));
    }
    if !collected.snapshots.is_empty() {
        let at: Vec<String> = collected
            .snapshot_times
            .iter()
            .map(|t| format!("{:.1}s", t.saturating_duration_since(created).as_secs_f64()))
            .collect();
        report.note(format!(
            "a subscriber was cut off {} time(s) because it could not keep up ({}) at {} after the \
             first create (turns began at {:.1}s); the latency figures cover the events it did receive",
            collected.snapshots.len(),
            describe_snapshots(&collected.snapshots),
            at.join(", "),
            turns_started.saturating_duration_since(created).as_secs_f64(),
        ));
    }

    // ---- idle, store, list ---------------------------------------------------
    note("sampling the idle daemon...");
    let status_i0 = daemon.status(&ctl).await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_secs(1));
    tokio::time::sleep(Duration::from_secs(args.idle_secs)).await;
    let idle_window = sampler.stop().await;
    let status_end = daemon.status(&ctl).await?;
    let fds = sample::open_fds(daemon.pid()).await;
    let rss_idle_kib = daemon.sample().await.map_or(0, |s| s.rss_kib);

    let live = status_end.counters.sessions_live.max(1);
    let total = status_end.counters.sessions.max(1);
    let st = |a: &fleet_protocol::DaemonCounters, b: &fleet_protocol::DaemonCounters| {
        (
            b.store_ops - a.store_ops,
            b.store_batches - a.store_batches,
            b.store_busy_us - a.store_busy_us,
        )
    };
    let (ops, batches, busy_us) = st(&status_t0.counters, &status_t1.counters);
    let mut sec = Section::new("daemon resources");
    sec.num("rss baseline (empty daemon)", kib_mib(base_rss_kib), "MiB")
        .num("rss after create", kib_mib(rss_after_create_kib), "MiB")
        .num("rss peak during turns", turn_window.rss_peak_mib(), "MiB")
        .num("rss idle (end)", kib_mib(rss_idle_kib), "MiB")
        .num(
            "rss per session (idle - baseline)",
            rss_idle_kib.saturating_sub(base_rss_kib) as f64 / total as f64,
            "KiB",
        )
        .num(
            "cpu during turns",
            turn_window.cpu_percent(),
            "% of one core",
        )
        .num("cpu idle", idle_window.cpu_percent(), "% of one core")
        .num("idle window", ms(idle_window.wall) / 1000.0, "s")
        .int(
            sample::OPEN_RESOURCES_LABEL,
            fds.unwrap_or(0),
            sample::OPEN_RESOURCES_UNIT,
        )
        .num(
            "store ops/s during turns",
            per_sec(ops, turns_wall),
            "ops/s",
        )
        .num(
            "store batches/s during turns",
            per_sec(batches, turns_wall),
            "batches/s",
        )
        .num(
            "store avg batch size",
            ops as f64 / batches.max(1) as f64,
            "ops",
        )
        .num(
            "store writer busy during turns",
            100.0 * busy_us as f64 / 1e6 / turns_wall.as_secs_f64(),
            "%",
        )
        .int("store queue depth peak (50 ms samples)", queue_peak, "")
        .int(
            "store queue samples at/near capacity",
            queue_full_samples,
            "",
        )
        .int(
            "item upserts",
            status_t1.counters.item_upserts - status_t0.counters.item_upserts,
            "",
        )
        .int(
            "item rows written",
            status_t1.counters.item_writes - status_t0.counters.item_writes,
            "",
        )
        .int(
            "timed item flushes deferred (store was behind)",
            status_t1.counters.item_flush_deferrals - status_t0.counters.item_flush_deferrals,
            "",
        )
        .int(
            "events published",
            status_t1.counters.events_published - status_t0.counters.events_published,
            "",
        )
        .int(
            "deltas coalesced",
            status_t1.counters.deltas_coalesced - status_t0.counters.deltas_coalesced,
            "",
        )
        .int(
            "subscriber resets",
            status_end.counters.subscriber_resets,
            "",
        )
        .int(
            "sessions peak live",
            status_end.counters.sessions_peak_live,
            "",
        )
        .int("evictions (whole run)", status_end.counters.evictions, "")
        .int("resumes (whole run)", status_end.counters.resumes, "")
        .int(
            "children spawned (whole run)",
            status_end.counters.children_spawned,
            "",
        )
        .int("sessions live (end)", live, "")
        .int("sessions total (end)", total, "");
    let _ = &status_i0;
    if status_end.counters.child_processes > 0 {
        // The daemon's own descriptors (sockets, store, pipes) are a small
        // constant; the rest is the children's three pipes each.
        sec.num(
            sample::WHOLE_DAEMON_PER_CHILD_RESOURCES_LABEL,
            fds.unwrap_or(0) as f64 / status_end.counters.child_processes as f64,
            sample::RESOURCES_UNIT,
        );
    }
    report.sections.push(sec);

    report
        .sections
        .push(list_section(&ctl, args.list_rounds).await?);

    if args.churn > 0 {
        report
            .sections
            .push(churn(&daemon, &ctl, &clients, work.path(), &args).await?);
    }

    // ---- shutdown ----------------------------------------------------------
    drop(clients);
    drop(ctl);
    let live_at_shutdown = live;
    let term = daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    let mut sec = Section::new(SHUTDOWN_SECTION);
    sec.int(LIVE_AT_SHUTDOWN_LABEL, live_at_shutdown, "").num(
        SHUTDOWN_TO_EXIT_LABEL,
        ms(term),
        "ms",
    );
    report.sections.push(sec);

    // ---- SLOs --------------------------------------------------------------
    let per_session_rate = 1000.0 / args.interval_ms.max(1) as f64;
    let rss_limit = 100.0 + 64.0 * total as f64 / 1024.0;
    report.slo.push(Slo::below(
        "daemon idle CPU",
        idle_window.cpu_percent(),
        0.5,
        "% of one core",
        true,
    ));
    report.slo.push(Slo::below(
        "daemon RSS (100 MiB + 64 KiB/session)",
        kib_mib(rss_idle_kib),
        rss_limit,
        "MiB",
        true,
    ));
    report.slo.push(Slo::below(
        "event p99 (1,000 sessions x 10 events/s)",
        lat.p99_ms,
        20.0,
        "ms",
        n >= 1000 && per_session_rate >= 10.0 && args.turns > 0,
    ));
    if args.procs {
        report.note(
            "sessions hold real `sleep` children: the daemon's RSS excludes them, as the SLO does",
        );
    }
    Ok(report)
}

/// Times `ListSessions` pages (the ARCHITECTURE section 12 target is a page
/// in under 5 ms at 10,000 sessions).
pub(super) async fn list_section(ctl: &Client, rounds: usize) -> Result<Section> {
    let mut sec = Section::new("ListSessions pages");
    let cases: [(&str, SessionFilter, u32); 4] = [
        ("first page of 50", SessionFilter::default(), 50),
        ("first page of 200", SessionFilter::default(), 200),
        (
            "idle sessions, page of 50",
            SessionFilter {
                states: vec![SessionStateKind::Idle],
                ..SessionFilter::default()
            },
            50,
        ),
        (
            "parked sessions, page of 50",
            SessionFilter {
                states: vec![SessionStateKind::Parked],
                ..SessionFilter::default()
            },
            50,
        ),
    ];
    for (name, filter, limit) in cases {
        let mut lat = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let t = Instant::now();
            ctl.list_sessions(filter.clone(), PageRequest::first(limit))
                .await?;
            lat.push(t.elapsed());
        }
        sec.latency(name, &Summary::of_durations(&lat));
    }
    // A deep page: walk to the middle with cursors, time the last request.
    let mut after = None;
    let mut deep = Duration::ZERO;
    for _ in 0..20 {
        let t = Instant::now();
        let page = ctl
            .list_sessions(
                SessionFilter::default(),
                PageRequest {
                    limit: 200,
                    after: after.take(),
                },
            )
            .await?;
        deep = t.elapsed();
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    sec.num("deep page of 200 (page 20 by cursor)", ms(deep), "ms");
    Ok(sec)
}

/// Create+stop cycles of one-child sessions while the long-lived ones exist.
async fn churn(
    daemon: &BenchDaemon,
    ctl: &Client,
    clients: &Arc<Vec<Client>>,
    cwd: &std::path::Path,
    args: &SessionsArgs,
) -> Result<Section> {
    note(&format!("churning {} short-lived sessions...", args.churn));
    let agent = load::agent(1, 0, args.procs);
    let before = daemon.status(ctl).await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_millis(500));
    let started = Instant::now();
    let results: Vec<(Duration, Duration)> = futures::stream::iter(0..args.churn)
        .map(|i| {
            let client = clients[i % clients.len()].clone();
            let req = load::create_req(&agent, cwd);
            async move {
                let t = Instant::now();
                let s = client.create_session(req).await.ok()?;
                let created = t.elapsed();
                let t = Instant::now();
                client.stop_session(s.id).await.ok()?;
                Some((created, t.elapsed()))
            }
        })
        .buffer_unordered(args.churn_concurrency)
        .filter_map(std::future::ready)
        .collect()
        .await;
    let wall = started.elapsed();
    let window = sampler.stop().await;
    let after = daemon.status(ctl).await?;
    let created: Vec<Duration> = results.iter().map(|r| r.0).collect();
    let stopped: Vec<Duration> = results.iter().map(|r| r.1).collect();
    let mut sec = Section::new("child churn (create + stop one session, while the others live)");
    sec.int("cycles completed", results.len() as u64, "")
        .num("cycles/s", per_sec(results.len() as u64, wall), "cycles/s")
        .latency("create", &Summary::of_durations(&created))
        .latency("stop (kill + reap)", &Summary::of_durations(&stopped))
        .num(
            "daemon cpu during churn",
            window.cpu_percent(),
            "% of one core",
        )
        .int(
            "children spawned during churn",
            after.counters.children_spawned - before.counters.children_spawned,
            "",
        )
        .int("child processes (end)", after.counters.child_processes, "");
    Ok(sec)
}

#[allow(clippy::cast_precision_loss, reason = "durations far below 2^52 ms")]
pub(super) fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[allow(clippy::cast_precision_loss, reason = "KiB counts far below 2^52")]
pub(super) fn kib_mib(kib: u64) -> f64 {
    kib as f64 / 1024.0
}

fn describe_snapshots(reasons: &[fleet_protocol::SnapshotReason]) -> String {
    let mut counts: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for r in reasons {
        *counts.entry(format!("{r:?}")).or_default() += 1;
    }
    counts
        .into_iter()
        .map(|(k, v)| format!("{k} x{v}"))
        .collect::<Vec<_>>()
        .join(", ")
}
