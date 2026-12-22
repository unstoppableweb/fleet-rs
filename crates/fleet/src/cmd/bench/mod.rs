//! `fleet bench`: scale benchmarks against a real daemon.
//!
//! Every scenario starts its own `fleetd` in a fresh temporary data root,
//! drives it only through `fleet-client` (as the GUI and CLI do), samples it
//! from outside with `ps`/`lsof`, and ends with a JSON report plus a table
//! and the verdict against the SLO targets of `docs/ARCHITECTURE.md` section 12.
//! Nothing here touches `~/.fleet`.
//!
//! Event latency is measured end to end: the fake harness stamps each
//! durable upsert with the wall-clock microsecond it was *scheduled* to be
//! emitted (`live=1,stamp=1`; a stall therefore counts against every event it
//! delayed, not once), and the client subtracts that from its own clock on
//! receipt, so the figure covers the session actor, the store hand-off, the
//! bus, the subscription forwarder, the socket and the client's decoder.

#![allow(
    clippy::cast_precision_loss,
    reason = "benchmark arithmetic on counts, bytes and durations, all far below 2^52"
)]

mod daemon;
mod delegation;
mod idle;
mod load;
mod procs;
mod report;
mod sample;
mod sessions;
mod stats;
mod subscribers;
mod worktrees;

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;

use crate::cli::{BenchArgs, BenchCommand};
use crate::ctx::Ctx;
use crate::out::{json, note};
use report::Verdict;

/// What every scenario needs to start its daemon.
#[derive(Debug, Clone)]
pub(crate) struct BenchEnv {
    /// Data root override.
    pub(crate) dir: Option<PathBuf>,
    /// The `fleetd` binary override.
    pub(crate) fleetd: Option<PathBuf>,
}

pub(crate) async fn run(ctx: &Ctx, args: BenchArgs) -> Result<ExitCode> {
    if ctx.spawn.no_start && !matches!(args.command, BenchCommand::Procs(_)) {
        anyhow::bail!("this benchmark requires starting fleetd, which is disabled");
    }
    let bx = BenchEnv {
        dir: args.dir.clone(),
        fleetd: ctx.spawn.fleetd_bin.clone(),
    };
    if !ctx.spawn.no_start {
        note("fleet bench: starting a private fleetd in a temporary data root");
    }
    let report = match args.command {
        BenchCommand::Sessions(a) => sessions::run(a, &bx).await?,
        BenchCommand::Subscribers(a) => subscribers::run(a, &bx).await?,
        BenchCommand::Delegation(a) => delegation::run(a, &bx).await?,
        BenchCommand::Worktrees(a) => worktrees::run(a, &bx).await?,
        BenchCommand::Idle(a) => idle::run(a, &bx).await?,
        BenchCommand::Procs(a) => procs::run(a).await?,
    };
    if let Some(path) = &args.report {
        std::fs::write(path, serde_json::to_vec_pretty(&report)?)?;
        note(&format!("report written to {}", path.display()));
    }
    if ctx.json {
        json(&report)?;
    } else {
        report.print_table()?;
    }
    let failed = report.slo.iter().any(|s| s.verdict == Verdict::Fail);
    Ok(if args.strict && failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
