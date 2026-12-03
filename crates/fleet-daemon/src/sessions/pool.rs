//! The daemon's live-session pool: at most `max_live_sessions` harnesses at
//! once, and two queues for the starts that find it full. The same type
//! bounds the starts in progress (`max_starting`), with the same two lanes
//! and no eviction.
//!
//! - **Interactive** starts (anything a person or a client asked for: a new
//!   tab, a message to a parked session, a resume) wait with the request's
//!   deadline and are served first, oldest first. A person is never stuck
//!   behind queued delegates.
//! - **Queued** starts (the broker's delegates: a new delegate's session, a
//!   follow-up or a completion notice for a parked delegate) wait without a
//!   deadline, oldest first across every tree, after the interactive ones.
//!   Each holds a slot of its tree while it waits, so one tree has at most
//!   `max_tree_concurrency` places in this queue and FIFO order cannot
//!   starve another tree: everything ahead of a waiter is finite and every
//!   grant takes the head.
//!
//! The cap is read when the pool is resized (`LimitsService` change, see
//! [`LivePool::resize`]): a higher cap grants the waiters it has room for at
//! once, a lower one revokes nothing (a session holding a permit keeps it)
//! and grants again only once fewer than the new cap are held.
//!
//! Every operation is O(log n) in the waiters (two `BTreeMap`s keyed by a
//! ticket number) under one short `parking_lot` lock that is never held
//! across an `.await`. Making room (evicting idle sessions) is not the
//! waiters' business: the reclaimer (`admission.rs`) asks the pool how many
//! evictions are wanted ([`LivePool::demand`]) and runs them, so a thousand
//! waiters cost one wake-up per freed permit, not a thousand.

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot};

/// Which queue a start waits in (see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lane {
    /// A person's or a client's request: first, with a deadline.
    Interactive,
    /// A delegate the broker starts: after the interactive ones, no
    /// deadline.
    Queued,
}

#[derive(Debug, Default)]
struct PoolState {
    /// Permits allowed (`max_live_sessions` in force).
    cap: usize,
    /// Permits held.
    held: usize,
    /// The next ticket number.
    next: u64,
    interactive: BTreeMap<u64, oneshot::Sender<()>>,
    queued: BTreeMap<u64, oneshot::Sender<()>>,
    /// Evictions the reclaimer has in flight.
    evicting: usize,
    /// Shut down: nothing more is granted.
    closed: bool,
}

impl PoolState {
    fn waiting(&self) -> usize {
        self.interactive.len() + self.queued.len()
    }

    /// Hands free permits to the waiters, interactive first, oldest first.
    fn grant(&mut self) {
        while self.held < self.cap && !self.closed {
            let next = self
                .interactive
                .pop_first()
                .or_else(|| self.queued.pop_first());
            let Some((_, tx)) = next else { break };
            self.held += 1;
            // Cannot fail: a ticket removes itself from its map (under this
            // lock) before its receiver is dropped.
            let _ = tx.send(());
        }
    }

    fn release(&mut self) {
        self.held = self.held.saturating_sub(1);
        self.grant();
    }
}

/// See the module docs.
#[derive(Debug)]
pub(super) struct LivePool {
    state: Mutex<PoolState>,
    /// Pulsed when making room may help: a start began waiting, a session
    /// may have become an eviction victim, an eviction finished. One task
    /// (the reclaimer) listens; `notify_one` keeps a pulse that arrives
    /// while it is busy.
    kick: Notify,
}

impl LivePool {
    pub(super) fn new(cap: u32) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PoolState {
                cap: cap_of(cap),
                ..PoolState::default()
            }),
            kick: Notify::new(),
        })
    }

    /// A permit now if one is free and nobody waits ahead, else a place in
    /// `lane`'s queue.
    pub(super) fn enter(self: &Arc<Self>, lane: Lane) -> Result<LivePermit, Ticket> {
        let mut st = self.state.lock();
        // Queued starts also yield to interactive waiters (who are served
        // first anyway); an interactive start overtakes queued ones.
        let ahead = match lane {
            Lane::Interactive => st.interactive.len(),
            Lane::Queued => st.waiting(),
        };
        if !st.closed && ahead == 0 && st.held < st.cap {
            st.held += 1;
            return Ok(LivePermit {
                pool: Arc::clone(self),
            });
        }
        let (tx, rx) = oneshot::channel();
        let id = st.next;
        st.next += 1;
        if !st.closed {
            match lane {
                Lane::Interactive => st.interactive.insert(id, tx),
                Lane::Queued => st.queued.insert(id, tx),
            };
        }
        drop(st);
        self.kick.notify_one();
        Err(Ticket {
            pool: Arc::clone(self),
            id,
            lane,
            rx,
            done: false,
        })
    }

    /// Applies a new cap: room it adds goes to the waiters at once; a lower
    /// one takes nothing back. `cap` is read under the pool's lock, so of
    /// two resizes racing (two limit changes), the one applied last reads
    /// the value written last.
    pub(super) fn resize(&self, cap: impl FnOnce() -> u32) {
        let mut st = self.state.lock();
        st.cap = cap_of(cap());
        st.grant();
        drop(st);
        // A lower cap with waiters may want evictions.
        self.kick.notify_one();
    }

    /// Grants nothing more; every waiter's [`Ticket::granted`] ends with
    /// `None`. For shutdown.
    pub(super) fn close(&self) {
        let mut st = self.state.lock();
        st.closed = true;
        st.interactive.clear();
        st.queued.clear();
    }

    /// Evictions that would let a waiter in and are not under way yet: the
    /// permits held beyond what the cap leaves for the waiters. None while
    /// nobody waits: a lower cap alone parks nothing (sessions above it run
    /// on until they end or idle-park).
    pub(super) fn demand(&self) -> usize {
        let st = self.state.lock();
        if st.closed || st.waiting() == 0 {
            return 0;
        }
        (st.held + st.waiting())
            .saturating_sub(st.cap)
            .saturating_sub(st.evicting)
    }

    /// The reclaimer starts an eviction.
    pub(super) fn evicting(self: &Arc<Self>) -> EvictionSlot {
        self.state.lock().evicting += 1;
        EvictionSlot(Arc::clone(self))
    }

    /// Permits held.
    pub(super) fn held(&self) -> usize {
        self.state.lock().held
    }

    /// Evictions in flight.
    pub(super) fn in_flight(&self) -> usize {
        self.state.lock().evicting
    }

    /// Wakes the reclaimer.
    pub(super) fn kick(&self) {
        self.kick.notify_one();
    }

    /// What the reclaimer waits on.
    pub(super) fn kicked(&self) -> tokio::sync::futures::Notified<'_> {
        self.kick.notified()
    }

    /// The place of queued ticket `id` in line: the interactive waiters plus
    /// the queued ones ahead of it, counted up to [`MAX_COUNTED_PLACE`]
    /// (beyond it, only that it is further back). `None` once it left the
    /// queue. O(min(place, `MAX_COUNTED_PLACE`)) under the pool's lock.
    pub(super) fn position(&self, id: u64) -> Option<QueuePlace> {
        let st = self.state.lock();
        if !st.queued.contains_key(&id) {
            return None;
        }
        let ahead = st.interactive.len() + st.queued.range(..id).take(MAX_COUNTED_PLACE).count();
        Some(if ahead >= MAX_COUNTED_PLACE {
            QueuePlace::Beyond(MAX_COUNTED_PLACE)
        } else {
            QueuePlace::At(ahead + 1)
        })
    }

    /// Permits held, the cap, and the starts waiting (interactive, queued).
    #[cfg(test)]
    pub(super) fn snapshot(&self) -> (usize, usize, usize, usize) {
        let st = self.state.lock();
        (st.held, st.cap, st.interactive.len(), st.queued.len())
    }
}

/// How far back a place in line is counted exactly (see
/// [`LivePool::position`]).
pub(crate) const MAX_COUNTED_PLACE: usize = 1000;

/// A start's place in the delegates' queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuePlace {
    /// 1-based.
    At(usize),
    /// Further back than this many.
    Beyond(usize),
}

/// `max_live_sessions` as a permit count (at least one).
fn cap_of(cap: u32) -> usize {
    usize::try_from(cap.max(1)).unwrap_or(usize::MAX)
}

/// One eviction the reclaimer has under way; ends when dropped.
#[derive(Debug)]
pub(super) struct EvictionSlot(Arc<LivePool>);

impl Drop for EvictionSlot {
    fn drop(&mut self) {
        let mut st = self.0.state.lock();
        st.evicting = st.evicting.saturating_sub(1);
        drop(st);
        self.0.kick.notify_one();
    }
}

/// One live session's permit: released (and handed to the next waiter) when
/// dropped.
#[derive(Debug)]
pub(super) struct LivePermit {
    pool: Arc<LivePool>,
}

impl Drop for LivePermit {
    fn drop(&mut self) {
        self.pool.state.lock().release();
    }
}

/// A place in a queue of the pool. Dropped before its grant, it leaves the
/// queue; dropped after a grant it never collected, it hands the permit on.
#[derive(Debug)]
pub(super) struct Ticket {
    pool: Arc<LivePool>,
    id: u64,
    lane: Lane,
    rx: oneshot::Receiver<()>,
    done: bool,
}

impl Ticket {
    /// The ticket's number (see [`LivePool::position`]).
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    /// Waits for the grant. `None`: the pool closed (shutdown). Cancel-safe:
    /// dropping the future (or the ticket) loses nothing.
    pub(super) async fn granted(&mut self) -> Option<LivePermit> {
        (&mut self.rx).await.ok()?;
        self.done = true;
        Some(LivePermit {
            pool: Arc::clone(&self.pool),
        })
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut st = self.pool.state.lock();
        let map = match self.lane {
            Lane::Interactive => &mut st.interactive,
            Lane::Queued => &mut st.queued,
        };
        // Not in its queue any more and not collected: it was granted (or
        // the pool closed, which granted nothing).
        if map.remove(&self.id).is_none() && !st.closed {
            st.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn must_wait(pool: &Arc<LivePool>, lane: Lane) -> Ticket {
        pool.enter(lane).expect_err("the pool is full")
    }

    #[tokio::test]
    async fn interactive_starts_go_first_then_queued_ones_in_order() {
        let pool = LivePool::new(1);
        let held = pool.enter(Lane::Queued).expect("room");
        let mut q1 = must_wait(&pool, Lane::Queued);
        let mut q2 = must_wait(&pool, Lane::Queued);
        let mut human = must_wait(&pool, Lane::Interactive);
        assert_eq!(
            pool.position(q1.id()),
            Some(QueuePlace::At(2)),
            "behind the person"
        );
        assert_eq!(pool.position(q2.id()), Some(QueuePlace::At(3)));
        assert_eq!(pool.position(human.id()), None, "not a queued ticket");

        drop(held);
        let p = human.granted().await.expect("the person first");
        assert_eq!(pool.position(q1.id()), Some(QueuePlace::At(1)));
        drop(p);
        let p = q1.granted().await.expect("then the oldest delegate");
        drop(p);
        let _p = q2.granted().await.expect("then the next");
        assert_eq!(pool.snapshot(), (1, 1, 0, 0));
    }

    #[tokio::test]
    async fn a_queued_start_waits_behind_any_waiter_even_with_room() {
        // Room that appears while people wait is theirs first.
        let pool = LivePool::new(1);
        let held = pool.enter(Lane::Interactive).expect("room");
        let mut a = must_wait(&pool, Lane::Interactive);
        drop(held);
        let _a = a.granted().await.expect("granted on release");
        let _q = must_wait(&pool, Lane::Queued);
    }

    #[tokio::test]
    async fn raising_the_cap_admits_at_once_and_lowering_revokes_nothing() {
        let pool = LivePool::new(2);
        let a = pool.enter(Lane::Queued).expect("room");
        let b = pool.enter(Lane::Queued).expect("room");
        let mut c = must_wait(&pool, Lane::Queued);
        let mut d = must_wait(&pool, Lane::Queued);
        assert_eq!(pool.demand(), 2, "two evictions would let both in");

        pool.resize(|| 3);
        let c = c.granted().await.expect("raised: admitted at once");
        assert_eq!(pool.snapshot(), (3, 3, 0, 1));

        // Lowered below what is held: nobody loses a permit, nobody new gets
        // one until the count is under the new cap.
        pool.resize(|| 1);
        assert_eq!(pool.snapshot(), (3, 1, 0, 1));
        drop(a);
        drop(b);
        assert_eq!(pool.snapshot(), (1, 1, 0, 1), "still at the cap");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), d.granted())
                .await
                .is_err()
        );
        drop(c);
        let _d = d.granted().await.expect("under the cap again");
        assert_eq!(pool.snapshot(), (1, 1, 0, 0));
    }

    #[tokio::test]
    async fn a_dropped_ticket_leaves_the_queue_and_an_uncollected_grant_is_handed_on() {
        let pool = LivePool::new(1);
        let held = pool.enter(Lane::Queued).expect("room");
        let gone = must_wait(&pool, Lane::Queued);
        let granted_unused = must_wait(&pool, Lane::Queued);
        let mut last = must_wait(&pool, Lane::Queued);
        drop(gone);
        assert_eq!(pool.snapshot(), (1, 1, 0, 2));
        drop(held);
        // Granted to `granted_unused`, which never collects it.
        assert_eq!(pool.snapshot(), (1, 1, 0, 1));
        drop(granted_unused);
        let _p = last.granted().await.expect("handed on");
        assert_eq!(pool.snapshot(), (1, 1, 0, 0));
    }

    #[tokio::test]
    async fn demand_counts_evictions_under_way_and_closing_ends_every_wait() {
        let pool = LivePool::new(1);
        let _held = pool.enter(Lane::Queued).expect("room");
        let mut t = must_wait(&pool, Lane::Queued);
        assert_eq!(pool.demand(), 1);
        {
            let _slot = pool.evicting();
            assert_eq!(pool.demand(), 0, "one is under way");
            assert_eq!(pool.in_flight(), 1);
        }
        assert_eq!(pool.demand(), 1);
        pool.close();
        assert!(t.granted().await.is_none());
        assert_eq!(pool.demand(), 0);
        assert!(pool.enter(Lane::Interactive).is_err(), "closed");
    }

    #[test]
    fn a_lower_cap_with_nobody_waiting_wants_no_room() {
        let pool = LivePool::new(3);
        let _held: Vec<LivePermit> = (0..3)
            .map(|_| pool.enter(Lane::Interactive).expect("room"))
            .collect();
        pool.resize(|| 1);
        assert_eq!(pool.demand(), 0, "nobody waits: nothing is parked");
        let _t = must_wait(&pool, Lane::Queued);
        assert_eq!(pool.demand(), 3, "down to the cap, then one for the waiter");
    }

    #[test]
    fn a_place_far_back_is_counted_only_so_far() {
        let pool = LivePool::new(1);
        let _held = pool.enter(Lane::Queued).expect("room");
        let tickets: Vec<Ticket> = (0..MAX_COUNTED_PLACE + 5)
            .map(|_| must_wait(&pool, Lane::Queued))
            .collect();
        assert_eq!(pool.position(tickets[0].id()), Some(QueuePlace::At(1)));
        assert_eq!(
            pool.position(tickets[MAX_COUNTED_PLACE - 1].id()),
            Some(QueuePlace::At(MAX_COUNTED_PLACE))
        );
        assert_eq!(
            pool.position(tickets[MAX_COUNTED_PLACE].id()),
            Some(QueuePlace::Beyond(MAX_COUNTED_PLACE))
        );
    }
}
