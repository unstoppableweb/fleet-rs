//! Admission control: bounded live sessions (the [`LivePool`] and its two
//! queues), bounded concurrent starts, and LRU eviction of idle sessions to
//! make room.
//!
//! # Who waits how long
//!
//! A start asked for by a person or a client ([`Wait::Until`]) waits, ahead
//! of every queued delegate, until its deadline, then fails
//! `ResourceExhausted`. A delegate the broker starts ([`Wait::Queued`]) waits
//! in the delegates' queue for as long as it takes: until it is admitted,
//! its caller gives up (a tree stop, a stop of the session, shutdown) or its
//! worktree is force-removed. See `pool.rs` for the order.
//!
//! # Making room
//!
//! One task, the reclaimer ([`spawn_reclaimer`]), evicts idle sessions while
//! the pool wants room ([`LivePool::demand`]): at most
//! [`MAX_EVICTIONS_IN_FLIGHT`] at once, each the least recently active idle
//! session that can be parked. A freed permit goes to the pool's next waiter,
//! not to whoever asked. Waiters never scan for victims themselves, so a
//! thousand queued delegates cost nothing per idle pulse.
//!
//! When room is wanted, nothing can be evicted, and no live session will free
//! its permit by itself (none is opening, closing, being parked, or running a
//! turn that waits only on its agent: every one is idle, with or without
//! background work, or waits on a person's approval) for at least
//! [`RECHECK`], the reclaimer parks one idle tab that only the broker pins
//! (it waits for its delegates) as the last resort (see `make_room`), so such
//! tabs cannot deadlock the queue. If no such tab can be parked (each has
//! background work, or cannot resume), the queue waits for a session to end
//! or for a person. The starting slots (`max_starting`) are a pool of the
//! same kind with the same two lanes, without eviction.
//!
//! # Why this cannot deadlock
//!
//! - The live permit comes first. An open that needs a tree route permit
//!   yields its starting slot before waiting and takes it again after it
//!   has the route permit. A starting slot is never held while waiting for
//!   another permit. `driver.open()` is time-limited.
//! - A live permit is only released by an actor ending. Actors never acquire
//!   permits, so an eviction (`Close` to the victim's actor) can always make
//!   progress regardless of how many starts wait, and the reclaimer bounds
//!   each eviction by [`EVICTION_TIMEOUT`].
//! - Wake-ups are not lost: the reclaimer registers for a pulse before it
//!   reads the demand, and pulses use `notify_one`, which keeps one that
//!   arrives while it is busy. Conditions that make a session a victim
//!   without a pulse (a harness that becomes parkable) are caught by a
//!   re-check every [`RECHECK`] while the pool wants room.
//! - A waiter that is cancelled owns only RAII state (its ticket, permits,
//!   claim, the worktree [`Hold`]); an eviction under way runs to completion
//!   in the victim's actor. The eviction claim on the victim is RAII too
//!   ([`EvictionClaim`]), so a refused, timed-out or abandoned attempt always
//!   makes the victim a candidate again.
//! - A waiter gives up when its caller is gone (`ctx.cancel`, the connection
//!   closed, a tree stop of a delegate) or when its worktree is force-removed
//!   (`Hold::cancel_token`), so abandoned requests do not sit in the queue
//!   holding a worktree lease.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_harness::CloseMode;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

use super::actor::{CallError, CloseCmd, ClosePolicy, Command, ParkGuard};
use super::env::{Admitted, Env, Hold};
use super::index::EvictionClaim;
use super::pool::{Lane, LivePermit, LivePool};
use crate::ctx::AdmissionQueue;
use crate::error::{ServiceError, ServiceResult, UnsentCause};

/// Suggested client back-off when admission is exhausted.
const RETRY_AFTER_MS: u64 = 1_000;
/// Pause before re-scanning after a victim refused to be parked.
const REFUSAL_BACKOFF: Duration = Duration::from_millis(2);
/// Evictions the reclaimer runs at once.
pub(super) const MAX_EVICTIONS_IN_FLIGHT: usize = 16;
/// Longest one eviction may take before its slot is given back (the victim's
/// actor carries on parking regardless).
const EVICTION_TIMEOUT: Duration = Duration::from_secs(30);
/// How often the reclaimer looks for a victim while the pool wants room and
/// nothing pulsed.
const RECHECK: Duration = Duration::from_secs(1);

#[cfg(feature = "test-support")]
pub(super) static ACP_ADMISSION_EXPIRED: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

/// How a session start waits for room.
#[derive(Debug, Clone)]
pub(crate) enum Wait {
    /// Until this instant, ahead of every queued delegate (a person's or a
    /// client's request).
    Until(tokio::time::Instant),
    /// A request with separate admission and response deadlines.
    Request {
        admission: tokio::time::Instant,
        response: tokio::time::Instant,
    },
    /// In the delegates' queue, without a deadline (the broker's starts; see
    /// [`crate::ctx::RequestCtx::queue`]).
    Queued(AdmissionQueue),
}

impl Wait {
    fn lane(&self) -> Lane {
        match self {
            Self::Until(_) | Self::Request { .. } => Lane::Interactive,
            Self::Queued(_) => Lane::Queued,
        }
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        match self {
            Self::Until(at) => Some(*at),
            Self::Request { admission, .. } => Some(*admission),
            Self::Queued(_) => None,
        }
    }

    pub(super) const fn response_deadline(&self) -> Option<tokio::time::Instant> {
        match self {
            Self::Request { response, .. } => Some(*response),
            _ => None,
        }
    }
}

/// The reopens (and sends, which can reopen) and stops of one session, in the
/// order in which they came.
#[derive(Debug, Default)]
pub(super) struct ReopenLine {
    places: usize,
    pub(super) stops: usize,
    pub(super) next: u64,
    last_stop: u64,
}

/// A reopen or a stop in the [`ReopenLine`] of its session, until it ends.
pub(super) struct LinePlace<'a> {
    env: &'a Env,
    id: SessionId,
    at: u64,
    stop: bool,
}

impl LinePlace<'_> {
    /// Whether this reopen may open the session now: not while a stop runs.
    ///
    /// # Errors
    ///
    /// A stop came after it.
    pub(super) fn may_open(&self) -> ServiceResult<bool> {
        let lines = self.env.reopen_lines.lock();
        let line = lines.get(&self.id);
        if line.is_some_and(|line| line.last_stop > self.at) {
            return Err(reopen_stopped(self.id));
        }
        Ok(line.is_none_or(|line| line.stops == 0))
    }
}

impl LinePlace<'_> {
    /// Waits while a stop runs that came before this reopen, at most until
    /// `until`.
    ///
    /// # Errors
    ///
    /// A stop came after it.
    pub(super) async fn wait(
        &self,
        until: tokio::time::Instant,
        caller: Option<&CancellationToken>,
    ) -> ServiceResult<()> {
        while !self.may_open()?
            && tokio::time::Instant::now() < until
            && !caller.is_some_and(CancellationToken::is_cancelled)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }
}

impl Drop for LinePlace<'_> {
    fn drop(&mut self) {
        let mut lines = self.env.reopen_lines.lock();
        if let Some(line) = lines.get_mut(&self.id) {
            line.places -= 1;
            line.stops -= usize::from(self.stop);
            if line.places == 0 {
                lines.remove(&self.id);
            }
        }
    }
}

fn reopen_stopped(id: SessionId) -> ServiceError {
    ServiceError::conflict(format!(
        "session {id} is being stopped; its start was abandoned"
    ))
    .unsent(UnsentCause::ReopenStopped)
}

/// Sleeps until `deadline`, or forever without one.
async fn until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Why a queued admission should stop waiting: its caller is gone, or its
/// worktree is being force-removed.
#[derive(Clone, Copy)]
struct Abort<'a> {
    caller: &'a CancellationToken,
    worktree: &'a CancellationToken,
    shutdown: &'a CancellationToken,
}

impl Abort<'_> {
    fn check(&self) -> ServiceResult<()> {
        if self.caller.is_cancelled() {
            return Err(self.caller_gone());
        }
        if self.worktree.is_cancelled() {
            return Err(Self::worktree_removed());
        }
        Ok(())
    }

    async fn fired(&self) -> ServiceError {
        tokio::select! {
            () = self.caller.cancelled() => self.caller_gone(),
            () = self.worktree.cancelled() => Self::worktree_removed(),
        }
    }

    fn caller_gone(&self) -> ServiceError {
        if self.shutdown.is_cancelled() {
            ServiceError::shutting_down()
        } else {
            ServiceError::unavailable("the requesting client disconnected; session start abandoned")
        }
    }

    fn worktree_removed() -> ServiceError {
        ServiceError::conflict("the worktree is being removed; session start abandoned")
    }
}

impl Env {
    /// Waits for a live and a starting permit as `wait` says, until `caller`
    /// is cancelled or the hold's worktree is force-removed. On success the
    /// hold moves into the [`Admitted`]; on failure it is released.
    pub(super) async fn admit(
        self: &Arc<Self>,
        wait: &Wait,
        hold: Hold,
        caller: &CancellationToken,
    ) -> ServiceResult<Admitted> {
        let abort = Abort {
            caller,
            worktree: hold.cancel_token(),
            shutdown: &self.deps.shutdown,
        };
        let live = self.acquire_live(wait, abort).await?;
        let starting = self.acquire_starting(wait, abort).await?;
        Ok(Admitted::new(self, live, starting, hold))
    }

    pub(super) async fn admit_route_open(
        &self,
        root: SessionId,
        admitted: &mut Admitted,
        wait: &Wait,
        caller: &CancellationToken,
    ) -> ServiceResult<OwnedSemaphorePermit> {
        admitted.finish_starting();
        let removal = admitted.removal_token();
        let abort = Abort {
            caller,
            worktree: &removal,
            shutdown: &self.deps.shutdown,
        };
        let permit = tokio::select! {
            biased;
            e = abort.fired() => return Err(e),
            () = self.deps.shutdown.cancelled() => {
                return Err(ServiceError::shutting_down());
            }
            permit = self.reserve_tree_route(root) => permit?,
            () = until(wait.deadline()) => {
                return Err(ServiceError::exhausted(
                    "the session's tree is changing endpoint choices; try again in a moment",
                    RETRY_AFTER_MS,
                ));
            }
        };
        let starting = self.acquire_starting(wait, abort).await?;
        admitted.resume_starting(starting);
        Ok(permit)
    }

    async fn acquire_starting(&self, wait: &Wait, abort: Abort<'_>) -> ServiceResult<LivePermit> {
        abort.check()?;
        // The starting slots are a pool with the same two lanes: a person's
        // start is not stuck behind delegates admitted by a raise of the
        // live cap, which all need a starting slot next.
        let starting = match self.admission.starting.enter(wait.lane()) {
            Ok(permit) => permit,
            Err(mut ticket) => tokio::select! {
                biased;
                permit = ticket.granted() => {
                    permit.ok_or_else(ServiceError::shutting_down)?
                }
                () = until(wait.deadline()) => {
                    return Err(ServiceError::exhausted(
                        format!(
                            "too many sessions are starting at once: all {} starting slots \
                             (max_starting) are taken by agents being opened; try again in a \
                             moment",
                            self.deps.limits.current().max_starting
                        ),
                        RETRY_AFTER_MS,
                    ));
                }
                e = abort.fired() => return Err(e),
                () = self.deps.shutdown.cancelled() => {
                    return Err(ServiceError::shutting_down());
                }
            },
        };
        abort.check()?;
        Ok(starting)
    }

    /// Lines up a reopen, or a stop, of `id`. A stop ends the reopens before it,
    /// and a later one waits until the stop is over.
    pub(super) fn line_up(&self, id: SessionId, stop: bool) -> LinePlace<'_> {
        let mut lines = self.reopen_lines.lock();
        let line = lines.entry(id).or_default();
        line.places += 1;
        line.stops += usize::from(stop);
        line.next += 1;
        if stop {
            line.last_stop = line.next;
            if !self.is_closing()
                && let Some(scheduled) = self.scheduled()
            {
                scheduled.refuse_waiting(id, reopen_stopped(id));
            }
        }
        LinePlace {
            env: self,
            id,
            at: line.next,
            stop,
        }
    }

    /// Returns when a stop of `id`, or of Fleet, waits for the actor.
    pub(super) async fn stop_waits(&self, id: SessionId) {
        let none = |line: &ReopenLine| line.stops == 0;
        while !self.is_closing() && self.reopen_lines.lock().get(&id).is_none_or(none) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Runs the waits of a reopen that holds the claim of `id`. A stop of the
    /// session ends them ([`Env::cancel_queued_open`]) instead of finding the
    /// session "starting", and wins over a wait that ends at the same time.
    pub(super) async fn stoppable_reopen<T>(
        &self,
        id: SessionId,
        waits: impl Future<Output = ServiceResult<T>>,
    ) -> ServiceResult<T> {
        let stop = CancellationToken::new();
        self.queued_opens.lock().insert(id, stop.clone());
        let waited = stop.run_until_cancelled(waits).await;
        self.queued_opens.lock().remove(&id);
        waited
            .filter(|_| !stop.is_cancelled())
            .unwrap_or_else(|| Err(reopen_stopped(id)))
    }

    /// [`Env::admit`] for the reopen of the existing session `id` (its index
    /// slot is claimed). For a `stopped` session it waits first until the
    /// store has the end of the old run, so that wait holds no slot.
    pub(super) async fn admit_reopen(
        self: &Arc<Self>,
        id: SessionId,
        stopped: bool,
        wait: &Wait,
        hold: Hold,
        caller: &CancellationToken,
        limit: Option<tokio::time::Instant>,
    ) -> ServiceResult<Admitted> {
        let admit = async move |caller: &CancellationToken| {
            let future = async {
                // `admit` refuses a caller that went away during this wait.
                let settled = self.settle_stopped_reopen(id);
                if stopped && let Some(result) = caller.run_until_cancelled(settled).await {
                    result?;
                }
                self.admit(wait, hold, caller).await
            };
            if let Some(limit) = limit {
                tokio::time::timeout_at(limit, future).await.map_err(|_| {
                    let error =
                        ServiceError::unavailable("ACP resume admission timed out").not_sent();
                    if matches!(wait, Wait::Queued(_)) && !caller.is_cancelled() {
                        error.acp_admission_deferred()
                    } else {
                        error
                    }
                })?
            } else {
                future.await
            }
        };
        let admitted = self.stoppable_reopen(id, admit(caller)).await;
        #[cfg(feature = "test-support")]
        if admitted
            .as_ref()
            .is_err_and(|error| error.acp_admission_deferred)
        {
            ACP_ADMISSION_EXPIRED.pause(id).await;
        }
        admitted
    }

    /// Cancels the reopen of `id`, if one waits (see
    /// [`Env::stoppable_reopen`]), and gives the stop its place.
    pub(super) fn cancel_queued_open(&self, id: SessionId) -> Option<LinePlace<'_>> {
        let queued = self.queued_opens.lock();
        let reopen = queued.get(&id)?;
        // Before the cancel: the next reopen must not take the claim.
        let place = self.line_up(id, true);
        if let Some(hooks) = self.hooks() {
            hooks.reopen_stopped(id);
        }
        reopen.cancel();
        Some(place)
    }

    fn exhausted(&self, why: &str) -> ServiceError {
        let (busy, kept) = self.index.holders();
        ServiceError::exhausted(
            format!(
                "{why}: all {} live sessions allowed are in use and none could be parked in time \
                 ({busy} running a turn; {kept} idle but kept: tabs waiting for their delegates, \
                 sessions with background work, or ones that cannot resume). Try again when one \
                 frees (a turn ends), park or stop a session you do not need, or raise \
                 max_live_sessions",
                self.deps.limits.current().max_live_sessions
            ),
            RETRY_AFTER_MS,
        )
    }

    async fn acquire_live(
        self: &Arc<Self>,
        wait: &Wait,
        abort: Abort<'_>,
    ) -> ServiceResult<LivePermit> {
        self.check_open()?;
        abort.check()?;
        let mut ticket = match self.admission.live.enter(wait.lane()) {
            Ok(permit) => return Ok(permit),
            Err(ticket) => ticket,
        };
        self.admission.ensure_reclaimer(self);
        if let Wait::Queued(queue) = wait {
            queue.0.queued(ticket.id());
        }
        let permit = tokio::select! {
            biased;
            permit = ticket.granted() => {
                permit.ok_or_else(ServiceError::shutting_down)?
            }
            () = until(wait.deadline()) => return Err(self.exhausted("session limit reached")),
            e = abort.fired() => return Err(e),
            () = self.deps.shutdown.cancelled() => {
                return Err(ServiceError::shutting_down());
            }
        };
        if let Wait::Queued(queue) = wait {
            queue.0.admitted();
        }
        Ok(permit)
    }

    /// The 1-based place of a queued start (`ticket`, as reported to its
    /// [`crate::ctx::AdmissionWatch`]) in line for a live session, counting
    /// the people's starts ahead of it. `None` once it left the queue.
    pub(super) fn live_queue_position(&self, ticket: u64) -> Option<super::pool::QueuePlace> {
        self.admission.live.position(ticket)
    }

    /// Parks every idle session inactive for at least `idle_for`, with at most
    /// `concurrency` parks in flight. Returns how many were parked.
    pub(super) async fn park_idle(
        self: &Arc<Self>,
        idle_for: Duration,
        concurrency: usize,
    ) -> usize {
        use futures::StreamExt as _;
        let cutoff = fleet_core::Timestamp::now().as_millis()
            - i64::try_from(idle_for.as_millis()).unwrap_or(i64::MAX);
        // Takes the next claim only when a park can start.
        futures::stream::iter(self.index.idle_candidates(cutoff))
            .map(|claim| async move { evict(&claim, ClosePolicy::IdleTimeout).await.is_ok() })
            .buffer_unordered(concurrency.max(1))
            .filter(|ok| std::future::ready(*ok))
            .count()
            .await
    }
}

/// Since when the live pool has been stuck (see `make_room`), and the latest
/// activity among the live sessions then.
#[derive(Debug, Clone, Copy)]
struct Stuck {
    since: tokio::time::Instant,
    activity: i64,
}

#[cfg(test)]
impl super::SessionManager {
    pub(crate) fn check_room_after_job(&self, id: SessionId, tell: impl FnOnce()) {
        let pool = LivePool::new(1);
        let _held = pool.enter(Lane::Queued).unwrap();
        let _waiting = pool.enter(Lane::Queued).unwrap_err();
        let live = self.env.index.live(id).unwrap();
        live.last_active.store(1, Ordering::Relaxed);
        tokio::time::pause();
        let now = tokio::time::Instant::now();
        let room = |activity, ms| {
            let since = now - Duration::from_millis(ms);
            make_room(&self.env, &pool, Some(Stuck { since, activity })).1
        };
        tell();
        let activity = room(1, 1000).expect("the job starts a new wait");
        assert_eq!(room(activity, 999), Some(activity));
        assert_eq!(room(activity, 1000), None);
        assert_eq!(pool.in_flight(), 1);
        tokio::time::resume();
    }

    /// Chooses `id` in `scan`, runs `between`, then parks it. Returns whether it parked.
    pub(crate) async fn park_chosen(
        &self,
        id: SessionId,
        scan: &str,
        between: impl FnOnce(),
    ) -> bool {
        let index = &self.env.index;
        let live = index.live(id).unwrap();
        live.last_active.store(1, Ordering::Relaxed);
        let (claim, policy) = match scan {
            "room" => (index.pick_victim(), ClosePolicy::IdleOnly),
            "idle" => (index.idle_candidates(1).next(), ClosePolicy::IdleTimeout),
            _ => (index.pick_pinned_victim(1), ClosePolicy::IdleOnly),
        };
        let claim = claim.expect("the scan chooses the session");
        assert_eq!(claim.live().id, id);
        between();
        evict(&claim, policy).await.is_ok()
    }
}

/// Starts the reclaimer: while the pool wants room it evicts the least
/// recently active idle sessions, at most [`MAX_EVICTIONS_IN_FLIGHT`] at
/// once. Holds the state weakly and ends at shutdown.
pub(super) fn spawn_reclaimer(env: &Arc<Env>) {
    let weak = Arc::downgrade(env);
    let pool = Arc::clone(&env.admission.live);
    let shutdown = env.deps.shutdown.clone();
    tokio::spawn(async move {
        // Since when the pool has been stuck on pinned tabs (see
        // `make_room`): the last resort waits until that lasted `RECHECK`,
        // so a burst of new waiters, or a session about to go busy, does not
        // park a tab.
        let mut stuck_since: Option<Stuck> = None;
        loop {
            let kicked = pool.kicked();
            tokio::pin!(kicked);
            kicked.as_mut().enable();
            let Some(env) = weak.upgrade() else { return };
            let (starved, stuck) = make_room(&env, &pool, stuck_since);
            // The clock runs while the state is unbroken: the same latest
            // activity (a turn that started and ended between two passes
            // moved it).
            stuck_since = stuck.map(|activity| match stuck_since {
                Some(prev) if prev.activity == activity => prev,
                _ => Stuck {
                    since: tokio::time::Instant::now(),
                    activity,
                },
            });
            drop(env);
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = &mut kicked => {}
                () = tokio::time::sleep(RECHECK), if starved => {}
            }
        }
    });
}

/// Starts the evictions the pool wants and has slots for. Returns whether
/// room is still wanted afterwards (no victim now, or every slot busy), and
/// whether the pool is stuck.
///
/// Stuck: room is wanted, nothing can be evicted, no eviction (or idle
/// park) is under way, every permit is held by a live session, and none of
/// them will free its permit by itself ([`Index::none_will_free`]). Tabs the
/// broker pins would then wait for ever for delegates that wait for them.
/// Once that has lasted [`RECHECK`] (`stuck_since`), one such tab is parked
/// as the last resort ([`Index::pick_pinned_victim`]: the least recently
/// opened, then least recently active, never one with a turn in flight or
/// background work): its reports wait for its person's next turn, which
/// resumes it.
///
/// [`Index::none_will_free`]: super::index::Index::none_will_free
/// [`Index::pick_pinned_victim`]: super::index::Index::pick_pinned_victim
fn make_room(
    env: &Arc<Env>,
    pool: &Arc<LivePool>,
    stuck_since: Option<Stuck>,
) -> (bool, Option<i64>) {
    let mut wanted = pool.demand();
    let mut stuck = None;
    while wanted > 0 && pool.in_flight() < MAX_EVICTIONS_IN_FLIGHT {
        let victim = if let Some(victim) = env.index.pick_victim() {
            victim
        } else {
            stuck = if pool.in_flight() == 0 {
                env.index
                    .none_will_free(RECHECK)
                    .filter(|(live, _)| *live >= pool.held())
                    .map(|(_, activity)| activity)
            } else {
                None
            };
            // Unbroken for `RECHECK`: the same latest activity all along.
            let pinned = stuck
                .filter(|&activity| {
                    stuck_since
                        .is_some_and(|s| s.activity == activity && s.since.elapsed() >= RECHECK)
                })
                .and_then(|activity| env.index.pick_pinned_victim(activity));
            let Some(victim) = pinned else { break };
            tracing::info!(
                session = %victim.live().id,
                "parking an idle tab that waits for its delegates: no live session frees one \
                 by itself, and its delegates wait for one"
            );
            stuck = None;
            victim
        };
        wanted -= 1;
        let env = Arc::clone(env);
        let slot = pool.evicting();
        tokio::spawn(async move {
            let _slot = slot;
            // The permit is released when the victim's actor ends, before it
            // answers; the pool hands it to its next waiter.
            match tokio::time::timeout(EVICTION_TIMEOUT, evict(&victim, ClosePolicy::IdleOnly))
                .await
            {
                Ok(Ok(())) => {
                    env.counters.evictions.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(e)) => {
                    tracing::debug!(session = %victim.live().id, error = ?e, "eviction refused");
                    drop(victim);
                    // Do not spin on a victim that keeps refusing.
                    tokio::time::sleep(REFUSAL_BACKOFF).await;
                }
                Err(_elapsed) => {
                    tracing::warn!(session = %victim.live().id, "eviction did not finish in time");
                }
            }
        });
    }
    (pool.demand() > 0, stuck)
}

/// Asks the claimed session's actor to park itself. The claim is released by
/// the caller dropping it.
async fn evict(claim: &EvictionClaim, policy: ClosePolicy) -> Result<(), CallError> {
    claim
        .live()
        .call(|reply| {
            Command::Close(Box::new(CloseCmd {
                mode: CloseMode::Park,
                policy,
                reply,
                ancestor: false,
                tree_stop: None,
                accepted: None,
                guard: Some(ParkGuard {
                    reach: None,
                    dispatch_fence: None,
                    chosen: Some(claim.active),
                }),
            }))
        })
        .await
}
