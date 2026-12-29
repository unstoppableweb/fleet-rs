//! `fleet watch`.

use std::process::ExitCode;

use anyhow::{Result, bail};
use fleet_client::{ResumeOptions, SubscriptionItem};
use fleet_protocol::SubscriptionFilter;

use crate::cli::WatchArgs;
use crate::ctx::Ctx;
use crate::out::{json, line, note};
use crate::{render, resolve};

/// Consecutive failed reconnects before `watch` gives up.
const RECONNECT_ATTEMPTS: u32 = 20;

pub(crate) async fn run(ctx: &Ctx, args: WatchArgs) -> Result<ExitCode> {
    let client = ctx.client().await?;
    let mut filter = SubscriptionFilter {
        include_deltas: args.deltas,
        include_jobs: true,
        // Catalog changes (plugins, endpoints, a project's defaults...) are
        // part of what the daemon says, except to a watch of one session;
        // `--project` narrows the per-project ones like its other events.
        include_catalogs: args.session.is_none(),
        ..SubscriptionFilter::default()
    };
    if let Some(project) = &args.project {
        filter
            .projects
            .push(resolve::project(&client, project).await?);
    }
    if let Some(session) = &args.session {
        filter.sessions.push(resolve::parse_id(session, "session")?);
    }
    let options = ResumeOptions {
        max_attempts: Some(RECONNECT_ATTEMPTS),
        ..ResumeOptions::default()
    };
    let mut events = client.subscribe_resumable(filter, None, options).await?;
    drop(client);

    // One listener for the whole loop: it also keeps a Ctrl-C that arrives
    // while an event is printed.
    let mut interrupt = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        let item = tokio::select! {
            item = events.next() => item,
            _ = &mut interrupt => return Ok(ExitCode::SUCCESS),
        };
        let Some(item) = item else {
            let why = events
                .error()
                .map_or_else(|| "the stream ended".into(), ToString::to_string);
            bail!("lost the daemon: {why}");
        };
        if ctx.json {
            json(&item)?;
            continue;
        }
        match item {
            SubscriptionItem::Event(envelope) => {
                line(&render::terminal_safe(&render::event(&envelope)))?;
            }
            SubscriptionItem::Deltas(batch) => line(&render::deltas(&batch))?,
            SubscriptionItem::SnapshotRequired(reason) => note(&format!(
                "-- snapshot required ({}): re-list to resync",
                render::snapshot_reason(reason)
            )),
        }
    }
}
