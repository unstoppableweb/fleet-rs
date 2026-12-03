//! `fleet bench delegation`: wide and deep delegation trees through the
//! daemon's broker, built the way agents build them: the root's turn calls
//! `fleet_delegate`, and every delegate's prompt is its own set of calls.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use fleet_client::SubscriptionItem;
use fleet_core::SessionId;
use fleet_core::model::DelegationStatus;
use fleet_protocol::{EventBody, SubscriptionFilter, Topics, TurnInput};
use serde_json::{Value, json};

use super::BenchEnv;
use super::daemon::{BENCH_SHUTDOWN_TIMEOUT, BenchDaemon, DaemonOpts};
use super::load::{self};
use super::report::{Report, Section};
use super::sample::Sampler;
use super::sessions::{kib_mib, ms};
use super::stats::Summary;
use crate::cli::{DelegationArgs, DelegationShape};
use crate::out::note;

/// A shape: how many delegations it holds and the root's prompt.
struct Tree {
    name: String,
    total: usize,
    prompt: String,
}

fn directive(tool: &str, args: &Value) -> String {
    format!("!tool {tool} {args}")
}

/// The prompt of a node at `level` of a tree with `levels` levels of
/// delegates, each non-leaf delegating to `fan` others.
fn fan_prompt(level: usize, levels: usize, fan: usize, agent: &str) -> String {
    if level >= levels {
        return "leaf".to_owned();
    }
    (0..fan)
        .map(|i| {
            directive(
                "fleet_delegate",
                &json!({
                    "prompt": fan_prompt(level + 1, levels, fan, agent),
                    "description": format!("L{}.{i}", level + 1),
                    "agent": agent,
                }),
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn tree(fan: usize, levels: usize, name: String, agent: &str) -> Tree {
    let total = (1..=levels)
        .map(|l| fan.pow(u32::try_from(l).unwrap_or(0)))
        .sum();
    Tree {
        name,
        total,
        prompt: fan_prompt(0, levels, fan, agent),
    }
}

pub(super) async fn run(args: DelegationArgs, bx: &BenchEnv) -> Result<Report> {
    let agent = format!(
        "fake:chunks={},interval_ms={}",
        args.chunks, args.interval_ms
    );
    let mut trees = Vec::new();
    let want = |s: DelegationShape| args.shape == DelegationShape::All || args.shape == s;
    if want(DelegationShape::Wide) {
        trees.push(tree(
            args.fan,
            1,
            format!("wide: fan-out {}", args.fan),
            &agent,
        ));
    }
    if want(DelegationShape::Deep) {
        trees.push(tree(
            1,
            args.depth,
            format!("deep: chain of {}", args.depth),
            &agent,
        ));
    }
    if want(DelegationShape::Tree) {
        trees.push(tree(
            args.tree_fan,
            args.tree_levels,
            format!("tree: {} x {} levels", args.tree_fan, args.tree_levels),
            &agent,
        ));
    }

    let mut report = Report::new(
        "delegation",
        json!({
            "shape": format!("{:?}", args.shape), "fan": args.fan, "depth": args.depth,
            "tree_fan": args.tree_fan, "tree_levels": args.tree_levels,
            "max_live": args.max_live, "tree_concurrency": args.tree_concurrency,
            "delegate_turn": format!("{} chunks x {} ms", args.chunks, args.interval_ms),
        }),
    );
    for t in trees {
        let section = one_tree(&args, bx, &t).await?;
        report.sections.extend(section);
    }
    Ok(report)
}

async fn one_tree(args: &DelegationArgs, bx: &BenchEnv, t: &Tree) -> Result<Vec<Section>> {
    note(&format!("{} ({} delegations)", t.name, t.total));
    let (mut daemon, _) = BenchDaemon::start(DaemonOpts {
        max_live: args.max_live,
        extra_limits: vec![
            "max_tree_delegations = 100000".to_owned(),
            format!("max_tree_concurrency = {}", args.tree_concurrency),
        ],
        // One data root per tree: a second tree must not find the first's sessions.
        dir: bx.dir.as_ref().map(|d| {
            d.join(
                t.name
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                    .collect::<String>(),
            )
        }),
        fleetd: bx.fleetd.clone(),
        ..DaemonOpts::default()
    })
    .await?;
    #[allow(
        clippy::disallowed_methods,
        reason = "standalone fleet bench creates a writable working directory"
    )]
    let work = tempfile::tempdir()?;
    let ctl = daemon.client("bench-ctl").await?;
    let sub_client = daemon.client("bench-sub").await?;
    let mut sub = sub_client
        .subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await?;

    // The root: a fake session that can call the fleet tools.
    let root = ctl
        .create_session(load::create_req("fake:chunks=2", work.path()))
        .await?;
    let base = daemon.status(&ctl).await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_millis(500));

    // Probe: how long does an unrelated top-level create take while the tree
    // runs (the tree must not starve the daemon)?
    let probe_stop = tokio_util::sync::CancellationToken::new();
    let probe = {
        let (client, stop, cwd) = (ctl.clone(), probe_stop.clone(), work.path().to_owned());
        tokio::spawn(async move {
            let mut lat = Vec::new();
            while !stop.is_cancelled() {
                let t = Instant::now();
                if let Ok(s) = client
                    .create_session(load::create_req("fake:chunks=1", &cwd))
                    .await
                {
                    lat.push(t.elapsed());
                    let _ = client.stop_session(s.id).await;
                }
                tokio::select! {
                    () = stop.cancelled() => {}
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            lat
        })
    };

    let started = Instant::now();
    ctl.send_turn(root.id, TurnInput::text(t.prompt.clone()))
        .await
        .context("start the root turn")?;

    // Track delegations from the event stream.
    let mut status: HashMap<SessionId, DelegationStatus> = HashMap::new();
    let mut ever_running = HashSet::new();
    let (mut peak_running, mut first_accept, mut max_depth) = (0usize, None, 0u16);
    let mut settled_at = None;
    let deadline = started + Duration::from_secs(args.timeout_secs);
    let mut peak_live = 0u64;
    let mut poll = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            item = sub.next() => {
                let Some(item) = item else { bail!("subscription ended") };
                if let SubscriptionItem::Event(env) = item
                    && let EventBody::DelegationUpserted(d) = &env.body
                {
                    first_accept.get_or_insert_with(|| started.elapsed());
                    max_depth = max_depth.max(d.depth);
                    status.insert(d.child, d.status);
                    if d.status == DelegationStatus::Running {
                        ever_running.insert(d.child);
                    }
                    let running = status.values().filter(|s| **s == DelegationStatus::Running).count();
                    peak_running = peak_running.max(running);
                    let done = status.values().filter(|s| s.is_terminal()).count();
                    if status.len() == t.total && done == t.total && settled_at.is_none() {
                        settled_at = Some(started.elapsed());
                        break;
                    }
                }
            }
            _ = poll.tick() => {
                if let Ok(s) = ctl.daemon_status().await {
                    peak_live = peak_live.max(s.counters.sessions_live);
                }
                if Instant::now() > deadline {
                    break;
                }
            }
        }
    }
    let wall = started.elapsed();
    probe_stop.cancel();
    let probe_lat = probe.await.unwrap_or_default();
    let window = sampler.stop().await;
    let end = daemon.status(&ctl).await?;
    let failed = status
        .values()
        .filter(|s| matches!(s, DelegationStatus::Failed | DelegationStatus::Stopped))
        .count();

    let mut sec = Section::new(t.name.clone());
    sec.int("delegations expected", t.total as u64, "")
        .int("delegations seen", status.len() as u64, "")
        .int(
            "completed",
            status
                .values()
                .filter(|s| **s == DelegationStatus::Completed)
                .count() as u64,
            "",
        )
        .int("failed or stopped", failed as u64, "")
        .text(
            "tree finished",
            if settled_at.is_some() {
                "yes"
            } else {
                "NO (timed out)"
            },
        )
        .num(
            "first delegation accepted after",
            ms(first_accept.unwrap_or_default()),
            "ms",
        )
        .num(
            "whole tree settled after",
            ms(settled_at.unwrap_or(wall)),
            "ms",
        )
        .int("max depth reached", u64::from(max_depth), "")
        .int("peak delegates running at once", peak_running as u64, "")
        .int("peak live sessions (100 ms samples)", peak_live, "")
        .int("sessions total", end.counters.sessions, "")
        .latency(
            "unrelated top-level create during the tree",
            &Summary::of_durations(&probe_lat),
        )
        .num("daemon cpu", window.cpu_percent(), "% of one core")
        .num("daemon rss peak", kib_mib(window.rss_peak_kib), "MiB")
        .int(
            "store ops",
            end.counters.store_ops - base.counters.store_ops,
            "",
        )
        .int(
            "events published",
            end.counters.events_published - base.counters.events_published,
            "",
        )
        .int("evictions", end.counters.evictions, "");
    drop(sub);
    drop(sub_client);
    drop(ctl);
    daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    let _ = Arc::new(());
    Ok(vec![sec])
}
