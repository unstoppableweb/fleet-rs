//! Background idle parking and orderly shutdown.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use fleet_core::model::HarnessKind;
use fleet_harness::CloseMode;
use futures::StreamExt as _;
use tokio::time::MissedTickBehavior;

use super::actor::{CallError, CloseCmd, ClosePolicy, Command};
use super::env::Env;
use super::index::Phase;
use super::ops::check_target;
use crate::error::{ServiceError, ServiceResult};

/// Longest the idle scan waits between passes.
const MAX_SCAN_PERIOD: Duration = Duration::from_secs(30);
/// Shortest scan period (only reachable with a tiny `idle_park_after`).
const MIN_SCAN_PERIOD: Duration = Duration::from_millis(25);
/// Parks in flight during an idle pass. Few: each one writes files. At the
/// live limit a start can wait for one, or the reclaimer evicts another.
const IDLE_PARK_CONCURRENCY: usize = 2;
/// Sessions closed concurrently when a worktree is removed by force.
const SHUTDOWN_CONCURRENCY: usize = 32;
/// Sessions closed concurrently at daemon shutdown, and in a tree stop. Closing is mostly waiting
/// (an interrupt, a process going away), so this is wide: a thousand idle
/// sessions are parked in a handful of waves, and the sessions with a turn
/// running, which spend the interrupt grace, go first.
pub(super) const SHUTDOWN_PARALLELISM: usize = 256;
/// Overall budget for closing sessions at shutdown.
const SHUTDOWN_SESSIONS_BUDGET: Duration = Duration::from_secs(20);
/// Longest a forced worktree removal waits for its sessions to let go (a
/// session may be inside `driver.open`, which is allowed 120 s).
const STOP_IN_WORKTREE_BUDGET: Duration = Duration::from_secs(150);
/// Re-scan period while waiting for sessions to let go of a worktree.
const STOP_POLL: Duration = Duration::from_millis(20);
/// Budget for each driver's own shutdown.
const DRIVER_SHUTDOWN_BUDGET: Duration = Duration::from_secs(10);
/// The sum of the fixed limits of this module's shutdown.
pub(crate) const SHUTDOWN_LIMIT: Duration = SHUTDOWN_SESSIONS_BUDGET
    .saturating_add(DRIVER_SHUTDOWN_BUDGET)
    .saturating_add(super::compact::DRAIN_WAIT);

/// How often the idle scan runs for an idle window of `idle_for`.
fn scan_period(idle_for: Duration) -> Duration {
    (idle_for / 4).clamp(MIN_SCAN_PERIOD, MAX_SCAN_PERIOD)
}

/// Starts the idle-parking task. It holds only a weak reference to the
/// manager state and ends on daemon shutdown. The idle window
/// (`idle_park_after`) is read on every pass, so a change applies within one
/// scan period of the old window (at most 30 s).
pub(super) fn spawn_idle_parker(env: &Arc<Env>) {
    let weak = Arc::downgrade(env);
    let mut period = scan_period(env.deps.limits.current().idle_park_after);
    let shutdown = env.deps.shutdown.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = tick.tick() => {}
            }
            let Some(env) = weak.upgrade() else { break };
            if env.is_closing() {
                break;
            }
            let idle_for = env.deps.limits.current().idle_park_after;
            let wanted = scan_period(idle_for);
            if wanted != period {
                period = wanted;
                tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            }
            let parked = env.park_idle(idle_for, IDLE_PARK_CONCURRENCY).await;
            if parked > 0 {
                tracing::debug!(parked, "parked idle sessions");
            }
        }
    });
}

impl Env {
    /// Stops every session holding `worktree` (for a forced removal) and waits
    /// until none does. See [`SessionManager::stop_in_worktree`].
    ///
    /// [`SessionManager::stop_in_worktree`]: super::SessionManager::stop_in_worktree
    pub(super) async fn stop_in_worktree(
        self: &Arc<Self>,
        worktree: fleet_core::WorktreeId,
        compared: super::tree::Compared,
    ) -> ServiceResult<usize> {
        let give_up = tokio::time::Instant::now() + STOP_IN_WORKTREE_BUDGET;
        let mut stopped = std::collections::HashSet::new();
        loop {
            // Register for release pulses before looking, so none is missed.
            let released = self.index.released().notified();
            tokio::pin!(released);
            released.as_mut().enable();

            // Queued sessions give up; opening sessions notice when their
            // open returns; live ones are closed now. Each pass catches the
            // sessions that became live since the last one.
            let targets: Vec<_> = self
                .index
                .live_snapshot()
                .into_iter()
                .filter(|live| live.worktree == Some(worktree))
                .collect();
            // A mode can rise after the worktree was compared.
            for live in &targets {
                if let Some((auth, own)) = &compared
                    && !own.contains(&live.id)
                    && let Err(mut error) = check_target(self, auth, live.id, Some(live)).await
                {
                    let stays = format!("The worktree stays, {} sessions stopped.", stopped.len());
                    error.message = format!("{stays} {}", error.message);
                    return Err(error);
                }
            }
            self.index.cancel_holds_in(worktree);
            self.jobs.stop_in_worktree(worktree).await;
            let compared = &compared;
            let closed: Vec<_> = futures::stream::iter(targets)
                .map(|live| async move {
                    let compared = compared.as_ref().filter(|(_, own)| !own.contains(&live.id));
                    #[cfg(feature = "test-support")]
                    self.close_pauses.forced_close.pause(live.id).await;
                    let closed = live
                        .call(|reply| {
                            Command::Close(Box::new(CloseCmd {
                                mode: CloseMode::Stop,
                                policy: ClosePolicy::Force,
                                reply,
                                ancestor: false,
                                tree_stop: None,
                                accepted: None,
                                guard: compared.map(|(auth, _)| self.recheck(auth, &live)),
                            }))
                        })
                        .await;
                    if let Err(e) = &closed {
                        tracing::warn!(session = %live.id, error = ?e, "stopping session failed");
                    }
                    closed.ok().map(|()| live.id)
                })
                .buffer_unordered(SHUTDOWN_CONCURRENCY)
                .collect()
                .await;
            stopped.extend(closed.into_iter().flatten());

            // The lease count is the authority (it also covers a lease whose
            // hold is not registered yet).
            if !self.live_in_worktree(worktree) {
                return Ok(stopped.len());
            }
            if tokio::time::Instant::now() >= give_up {
                return Err(ServiceError::unavailable(format!(
                    "sessions in worktree {worktree} did not stop in time"
                )));
            }
            tokio::select! {
                () = &mut released => {}
                () = tokio::time::sleep(STOP_POLL) => {}
            }
        }
    }

    /// Closes every live session for a daemon shutdown, then shuts every
    /// driver down.
    ///
    /// A session whose harness can resume it and that has a native id is
    /// **parked** whatever it is doing: a running turn is interrupted first
    /// (see [`ClosePolicy::Shutdown`]), pending approvals are cancelled, and
    /// the next message resumes the conversation. Only a session that cannot
    /// resume is stopped, and it says why. All sessions close in parallel
    /// (running ones first, since they spend the interrupt grace), under one
    /// overall budget; what is still open when it runs out stays a live row
    /// in the store, which the next start recovers as parked.
    pub(super) async fn shutdown_all(self: &Arc<Self>) {
        let cutoff = *self
            .shutdown_cutoff
            .get_or_init(|| tokio::time::Instant::now() + SHUTDOWN_SESSIONS_BUDGET);
        self.closing
            .store(true, std::sync::atomic::Ordering::Release);
        // Admission waiters give up: nothing more is granted.
        self.admission.live.close();
        self.admission.starting.close();
        self.jobs.close();
        for driver in self.drivers.iter() {
            driver.begin_shutdown(cutoff);
        }
        let started = std::time::Instant::now();
        let mut lives: Vec<_> = self
            .index
            .live_snapshot()
            .into_iter()
            .map(|live| {
                let mid_turn = live.phase() == Phase::Busy;
                (live, mid_turn)
            })
            .collect();
        lives.sort_by_key(|(live, _)| live.phase() != Phase::Busy);
        let total = lives.len();
        let busy = lives.iter().filter(|(_, mid_turn)| *mid_turn).count();
        tracing::info!(
            sessions = total,
            running = busy,
            budget_secs = SHUTDOWN_SESSIONS_BUDGET.as_secs(),
            "closing sessions for shutdown"
        );
        let tally = ShutdownTally::default();
        let close_all =
            futures::stream::iter(lives).for_each_concurrent(SHUTDOWN_PARALLELISM, |(live, mid_turn)| {
                let tally = &tally;
                async move {
                    let mode = if live.resumable.load(Ordering::Relaxed) {
                        CloseMode::Park
                    } else {
                        CloseMode::Stop
                    };
                    let policy = ClosePolicy::Shutdown { mid_turn };
                    let acp = live.row.lock().harness.kind == HarnessKind::Acp;
                    let closed = if acp {
                        self.close_session(live.id, mode, policy, false, None, None, None)
                            .await
                            .map(drop)
                            .map_err(CallError::from)
                    } else {
                        live.call(|reply| Command::Close(Box::new(CloseCmd {
                            mode,
                            policy,
                            reply,
                            ancestor: false,
                            tree_stop: None,
                            accepted: None,
                            guard: None,
                        })))
                        .await
                    };
                    if let Some(error) = tally.record(mode, closed) {
                        tracing::warn!(session = %live.id, ?error, "closing session at shutdown failed");
                    }
                }
            });
        let timed_out = tokio::time::timeout_at(cutoff, close_all).await.is_err();
        let (parked, stopped, failed, ended_before_close) = tally.counts();
        tracing::info!(
            sessions = total,
            parked,
            stopped,
            failed,
            ended_before_close,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "sessions closed for shutdown"
        );
        if timed_out {
            tracing::warn!(
                unfinished = total.saturating_sub(parked + stopped + failed + ended_before_close),
                budget_secs = SHUTDOWN_SESSIONS_BUDGET.as_secs(),
                "timed out closing sessions at shutdown; the next start recovers them as parked"
            );
        }
        let driver_start = tokio::time::Instant::now();
        futures::future::join_all(self.drivers.iter().map(|driver| async move {
            if tokio::time::timeout(DRIVER_SHUTDOWN_BUDGET, driver.shutdown())
                .await
                .is_err()
            {
                tracing::warn!(kind = ?driver.kind(), "timed out shutting a driver down");
            }
        }))
        .await;
        let job_cutoff = cutoff + driver_start.elapsed().min(DRIVER_SHUTDOWN_BUDGET);
        if tokio::time::timeout_at(cutoff, self.wait_for_shutdown_rows())
            .await
            .is_err()
        {
            tracing::warn!("session actors did not drain before closing the store");
        }
        // Last: a job without exit proof must not take the time of the drivers and the rows.
        if tokio::time::timeout_at(job_cutoff, self.jobs.drain())
            .await
            .is_err()
        {
            tracing::warn!("background jobs did not drain before shutdown budget ended");
        }
        self.compaction_releases.drain().await;
    }

    /// A driver can report exit after a failed close. Keep the writer open
    /// until those actors record their final rows or the shutdown budget ends.
    async fn wait_for_shutdown_rows(&self) {
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.index.is_empty() {
                break;
            }
            changed.await;
        }
    }
}

/// What the shutdown close of each session came to.
#[derive(Debug, Default)]
struct ShutdownTally {
    parked: AtomicUsize,
    stopped: AtomicUsize,
    failed: AtomicUsize,
    ended_before_close: AtomicUsize,
}

impl ShutdownTally {
    fn closed(&self, mode: CloseMode) {
        let counter = match mode {
            CloseMode::Park => &self.parked,
            CloseMode::Stop => &self.stopped,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn record(&self, mode: CloseMode, result: Result<(), CallError>) -> Option<CallError> {
        match result {
            Ok(()) => {
                self.closed(mode);
                None
            }
            Err(CallError::Gone) => {
                self.ended_before_close.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(error) => {
                self.failed.fetch_add(1, Ordering::Relaxed);
                Some(error)
            }
        }
    }

    fn counts(&self) -> (usize, usize, usize, usize) {
        (
            self.parked.load(Ordering::Relaxed),
            self.stopped.load(Ordering::Relaxed),
            self.failed.load(Ordering::Relaxed),
            self.ended_before_close.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_actor_that_ended_before_close_is_not_a_shutdown_failure() {
        let tally = ShutdownTally::default();
        assert!(
            tally
                .record(CloseMode::Park, Err(CallError::Gone))
                .is_none()
        );
        assert_eq!(tally.counts(), (0, 0, 0, 1));
    }
}
