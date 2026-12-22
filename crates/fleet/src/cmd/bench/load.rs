//! Pieces shared by the scenarios: session requests, a connection pool, and
//! the event collector that turns the daemon's stream into latencies.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use compact_str::CompactString;
use fleet_client::{Client, ResumableSubscription, ResumeOptions, SubscriptionItem};
use fleet_core::SessionId;
use fleet_core::event::{ContentBlock, EventKind, ItemBody, Role};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_protocol::{
    CreateSession, EventBody, SnapshotReason, SubscriptionFilter, Topics, TurnInput,
};
use parking_lot::Mutex;
use rand::RngExt as _;
use tokio::sync::{Semaphore, oneshot};
use tokio_util::sync::CancellationToken;

use super::daemon::BenchDaemon;
use super::stats::unix_micros;

/// The agent string of a bench session: `fake:` options, durable stamped
/// upserts on every chunk, optionally holding a real child process.
pub(super) fn agent(chunks: u32, interval_ms: u64, procs: bool) -> String {
    format!(
        "fake:chunks={chunks},interval_ms={interval_ms},live=1,stamp=1{}",
        if procs { ",proc=1" } else { "" }
    )
}

/// How many chunks the fake plays for a prompt of `prompt_bytes` when asked
/// for `chunks`: it splits `echo: <prompt>` into equal pieces, so the count
/// is only exact when the length divides evenly (294 bytes -> 300 characters
/// -> exactly 50 chunks of 6).
pub(super) fn effective_chunks(prompt_bytes: usize, chunks: u32) -> u32 {
    let len = prompt_bytes + "echo: ".len();
    let want = usize::try_from(chunks.max(1)).unwrap_or(1).min(len.max(1));
    let size = len.div_ceil(want).max(1);
    u32::try_from(len.div_ceil(size)).unwrap_or(u32::MAX)
}

/// A `create_session` request for the fake harness in `cwd`.
pub(super) fn create_req(agent: &str, cwd: &Path) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(CompactString::from(agent)),
        },
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        initial_prompt: None,
        no_endpoint: true,
        disable_native_subagents: None,
        reasoning_effort: None,
        speed: None,
        plugins: Some(Vec::new()),
        mcp_servers: Some(Vec::new()),
        disabled_skills: Vec::new(),
    }
}

/// `n` connections to the daemon (a connection carries at most 64 in-flight
/// requests, so load is spread over several).
pub(super) async fn pool(daemon: &BenchDaemon, n: usize, name: &str) -> Result<Vec<Client>> {
    pool_with_queue(daemon, n, name, None).await
}

/// [`pool`] whose subscriptions queue up to `queue` events client-side. The
/// default (1,024) is 23 ms of a 45,000 events/s stream: a scheduling hiccup
/// in the bench process on a busy machine would then be reported as the
/// daemon cutting the subscriber off. A subscriber that must measure the
/// daemon gets a queue deep enough to ride that out.
pub(super) async fn pool_with_queue(
    daemon: &BenchDaemon,
    n: usize,
    name: &str,
    queue: Option<usize>,
) -> Result<Vec<Client>> {
    let mut clients = Vec::with_capacity(n);
    for i in 0..n.max(1) {
        let mut options = super::daemon::connect_options(&format!("{name}-{i}"));
        if let Some(queue) = queue {
            options = options.subscription_queue(queue);
        }
        clients.push(
            Client::connect_with(&daemon.paths, &options)
                .await
                .map_err(|e| anyhow::anyhow!("connect to fleetd: {e}"))?,
        );
    }
    Ok(clients)
}

/// The emit time stamped into a bench upsert (`@<unix micros> <n>`), if
/// `kind` is one.
pub(super) fn stamp_of(kind: &EventKind) -> Option<u128> {
    let EventKind::ItemUpserted { item } = kind else {
        return None;
    };
    let ItemBody::Message {
        role: Role::Assistant,
        content,
    } = &item.body
    else {
        return None;
    };
    let Some(ContentBlock::Text { text }) = content.first() else {
        return None;
    };
    text.strip_prefix('@')?.split(' ').next()?.parse().ok()
}

/// Who is waiting for a session's turn to end. A waiter learns the moment
/// the `TurnEnded` event arrived, or `None` when the subscription lagged and
/// the event may have been lost.
#[derive(Debug, Default)]
pub(super) struct Waiters {
    inner: Mutex<HashMap<SessionId, oneshot::Sender<Option<Instant>>>>,
}

impl Waiters {
    /// Registers interest in the next `TurnEnded` of `session`.
    pub(super) fn expect(&self, session: SessionId) -> oneshot::Receiver<Option<Instant>> {
        let (tx, rx) = oneshot::channel();
        self.inner.lock().insert(session, tx);
        rx
    }

    pub(super) fn forget(&self, session: SessionId) {
        self.inner.lock().remove(&session);
    }

    fn ended(&self, session: SessionId) {
        if let Some(tx) = self.inner.lock().remove(&session) {
            let _ = tx.send(Some(Instant::now()));
        }
    }

    /// The stream lost events: nobody can wait for one any more.
    fn lost(&self) {
        for (_, tx) in self.inner.lock().drain() {
            let _ = tx.send(None);
        }
    }
}

/// What one subscriber saw.
#[derive(Debug, Default)]
pub(super) struct Collected {
    /// Emit-to-receipt latencies of stamped upserts, microseconds.
    pub(super) latency_micros: Vec<u32>,
    pub(super) events: u64,
    pub(super) stamped: u64,
    pub(super) turn_ends: u64,
    pub(super) delta_batches: u64,
    /// Journal sequence gaps (an event the subscriber should have seen).
    pub(super) gaps: u64,
    /// `SnapshotRequired` notices, by reason.
    pub(super) snapshots: Vec<SnapshotReason>,
    /// When each of them arrived.
    pub(super) snapshot_times: Vec<Instant>,
    /// The subscription ended on its own (lagged, or the daemon went away).
    pub(super) ended: bool,
    /// Per second since the first stamped event: how many arrived over
    /// 20 ms late and the latest of them (microseconds). Shows whether a
    /// tail is one stall or a steady drizzle.
    pub(super) slow_by_second: Vec<(u32, u32)>,
}

/// Subscribes to everything on `client` and collects until `stop` fires or
/// the subscription ends. With `waiters`, `TurnEnded` events complete them.
pub(super) async fn subscribe_and_collect(
    client: &Client,
    deltas: bool,
    waiters: Option<Arc<Waiters>>,
    stop: CancellationToken,
) -> Result<tokio::task::JoinHandle<Collected>> {
    // Resumable: a subscriber the daemon cuts off (lagged) is resubscribed
    // and the run goes on, with the lag counted, instead of going deaf.
    let sub = client
        .subscribe_resumable(
            SubscriptionFilter {
                include_deltas: deltas,
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
            ResumeOptions::default(),
        )
        .await?;
    Ok(tokio::spawn(collect(sub, waiters, stop)))
}

async fn collect(
    mut sub: ResumableSubscription,
    waiters: Option<Arc<Waiters>>,
    stop: CancellationToken,
) -> Collected {
    let mut out = Collected::default();
    let mut last_seq: Option<u64> = None;
    let mut first_stamped: Option<Instant> = None;
    loop {
        let item = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            item = sub.next() => item,
        };
        let Some(item) = item else {
            out.ended = true;
            break;
        };
        match item {
            SubscriptionItem::Event(envelope) => {
                let now = unix_micros();
                out.events += 1;
                if let Some(prev) = last_seq
                    && envelope.cursor.seq != prev + 1
                {
                    out.gaps += 1;
                }
                last_seq = Some(envelope.cursor.seq);
                if let EventBody::Session { event, .. } = &envelope.body {
                    if let Some(stamp) = stamp_of(&event.kind) {
                        out.stamped += 1;
                        let micros = now.saturating_sub(stamp);
                        let micros = u32::try_from(micros).unwrap_or(u32::MAX);
                        out.latency_micros.push(micros);
                        let began = *first_stamped.get_or_insert_with(Instant::now);
                        if micros > 20_000 {
                            // An hour is more than any run; the cap keeps the table small.
                            let second = usize::try_from(began.elapsed().as_secs())
                                .unwrap_or(0)
                                .min(3_600);
                            if out.slow_by_second.len() <= second {
                                out.slow_by_second.resize(second + 1, (0, 0));
                            }
                            let slot = &mut out.slow_by_second[second];
                            slot.0 += 1;
                            slot.1 = slot.1.max(micros);
                        }
                    } else if matches!(event.kind, EventKind::TurnEnded { .. }) {
                        out.turn_ends += 1;
                        if let Some(waiters) = &waiters {
                            waiters.ended(event.session);
                        }
                    }
                }
            }
            SubscriptionItem::Deltas(_) => out.delta_batches += 1,
            SubscriptionItem::SnapshotRequired(reason) => {
                out.snapshots.push(reason);
                out.snapshot_times.push(Instant::now());
                // Events were lost: the journal sequence restarts from the
                // new subscription, and turn ends may be among the lost.
                last_seq = None;
                if let Some(waiters) = &waiters {
                    waiters.lost();
                }
            }
        }
    }
    out
}

/// Requests one connection may have in flight (the daemon's limit is 64).
const PER_CONNECTION_IN_FLIGHT: usize = 48;

/// How a batch of turn drivers should run.
#[derive(Debug, Clone)]
pub(super) struct TurnPlan {
    pub(super) turns: u32,
    pub(super) prompt: String,
    /// What a turn takes with no daemon overhead (`chunks x interval`).
    pub(super) nominal: Duration,
    /// Sessions start their first turn at a random moment within this long.
    pub(super) spread: Duration,
    /// Turns running at once.
    pub(super) concurrency: usize,
}

/// What the turn drivers measured.
#[derive(Debug, Default)]
pub(super) struct TurnResults {
    /// `send_turn` request round trips.
    pub(super) sends: Vec<Duration>,
    /// `send_turn` call to the `TurnEnded` event seen by the waiters' subscriber.
    pub(super) turns: Vec<Duration>,
    pub(super) errors: u64,
    /// Turns whose end notice may have been lost to a lagged subscription.
    pub(super) lost: u64,
}

/// Runs `plan.turns` turns in every session of `ids`, all sessions at once
/// (bounded by `plan.concurrency`), spreading calls over `clients`.
pub(super) async fn run_turns(
    clients: &Arc<Vec<Client>>,
    ids: &[SessionId],
    waiters: &Arc<Waiters>,
    plan: &TurnPlan,
) -> Result<TurnResults> {
    let permits = Arc::new(Semaphore::new(plan.concurrency.max(1)));
    let errors = Arc::new(AtomicU64::new(0));
    let lost = Arc::new(AtomicU64::new(0));
    // The daemon admits 64 in-flight requests per connection; a burst of
    // turn starts waits here instead of being refused.
    let in_flight: Arc<Vec<Semaphore>> = Arc::new(
        (0..clients.len())
            .map(|_| Semaphore::new(PER_CONNECTION_IN_FLIGHT))
            .collect(),
    );
    let mut drivers = Vec::with_capacity(ids.len());
    for (i, id) in ids.iter().copied().enumerate() {
        let (clients, waiters, errors, lost, permits, in_flight) = (
            Arc::clone(clients),
            Arc::clone(waiters),
            Arc::clone(&errors),
            Arc::clone(&lost),
            Arc::clone(&permits),
            Arc::clone(&in_flight),
        );
        let plan = plan.clone();
        let jitter = if plan.spread.is_zero() {
            Duration::ZERO
        } else {
            rand::rng().random_range(Duration::ZERO..=plan.spread)
        };
        drivers.push(tokio::spawn(async move {
            tokio::time::sleep(jitter).await;
            let slot = i % clients.len();
            let client = &clients[slot];
            let (mut sends, mut turns) = (Vec::new(), Vec::new());
            for _ in 0..plan.turns {
                let Ok(_permit) = permits.acquire().await else {
                    break;
                };
                let end = waiters.expect(id);
                let t0 = Instant::now();
                let sent = {
                    let Ok(_slot) = in_flight[slot].acquire().await else {
                        break;
                    };
                    let t = Instant::now();
                    let r = client
                        .send_turn(id, TurnInput::text(plan.prompt.clone()))
                        .await;
                    (r, t.elapsed())
                };
                match sent.0 {
                    Ok(_) => sends.push(sent.1),
                    Err(error) => {
                        waiters.forget(id);
                        if errors.fetch_add(1, Ordering::Relaxed) < 3 {
                            crate::out::note(&format!("send_turn failed: {error}"));
                        }
                        break;
                    }
                }
                match tokio::time::timeout(plan.nominal + Duration::from_secs(120), end).await {
                    Ok(Ok(Some(at))) => turns.push(at.saturating_duration_since(t0)),
                    Ok(Ok(None)) => {
                        // The end notice may be lost: wait for the session
                        // to be idle before asking it for another turn.
                        lost.fetch_add(1, Ordering::Relaxed);
                        wait_idle(client, id).await;
                    }
                    _ => {
                        waiters.forget(id);
                        errors.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
            (sends, turns)
        }));
    }
    let mut out = TurnResults::default();
    for d in drivers {
        let (s, t) = d.await?;
        out.sends.extend(s);
        out.turns.extend(t);
    }
    out.errors = errors.load(Ordering::Relaxed);
    out.lost = lost.load(Ordering::Relaxed);
    Ok(out)
}

/// Polls until `id` is no longer running a turn (or a minute passed).
async fn wait_idle(client: &Client, id: SessionId) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        match client.get_session(id).await {
            Ok(s) if matches!(s.state, fleet_core::model::SessionState::Running { .. }) => {}
            _ => return,
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every top-level session id, via paged `ListSessions`.
pub(super) async fn list_ids(ctl: &Client) -> Result<Vec<SessionId>> {
    let mut ids = Vec::new();
    let mut after = None;
    loop {
        let page = ctl
            .list_sessions(
                fleet_protocol::SessionFilter {
                    top_level: true,
                    ..fleet_protocol::SessionFilter::default()
                },
                fleet_protocol::PageRequest {
                    limit: 500,
                    after: after.take(),
                },
            )
            .await?;
        ids.extend(page.items.iter().map(|s| s.id));
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(ids),
        }
    }
}
