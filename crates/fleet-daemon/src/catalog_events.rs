//! Announcing catalog changes (`catalog_changed`, ARCHITECTURE section 4).
//!
//! Every service that changes a catalog (the plugin catalog, a project's
//! default plugins, the endpoint profiles, Claude's setting sources, what a
//! harness lists) calls [`CatalogEvents::announce`] once the change is
//! durable, whoever asked for it: the GUI, the CLI, MCP, an import, the
//! daemon itself. The event is an invalidation, journaled like any other
//! durable event, and reaches only the subscriptions that opted in.
//!
//! Announcements are coalesced twice:
//!
//! - **Per request.** A request that changes many entries (an import that
//!   adds fifty plugins, a marketplace) runs inside [`batched`]: what it
//!   announces is held until it ends. The batch is a task-local, so only the
//!   request's own task is held back.
//! - **Across requests.** What is announced (or a batch hands over) waits in
//!   one bounded set of pending catalogs, flushed by one timer when
//!   announcements have been quiet for `quiet`, and never later than `cap`
//!   after the first: a client that imports step by step (one request per
//!   plugin, what `Client::apply_import_stepwise` does) or a script adding
//!   plugins in a loop produces one event per catalog per pause, not one per
//!   request. The defaults (`Limits::catalog_quiet` 250 ms, `catalog_cap`
//!   1 s) are explained there.

use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use fleet_protocol::event::{Catalog, EventBody};
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::time::Instant;

use crate::bus::EventBus;

/// Most distinct catalogs held at once. Reaching it publishes what is held at
/// once (only a change touching hundreds of projects' defaults in one window
/// can), so the set never grows without bound.
const MAX_PENDING: usize = 256;

/// The longest quiet window and cap honoured: a configured value beyond them is
/// clamped (a huge one would overflow the timer's deadline, which would panic
/// the flush task and leave every later announcement held for the daemon's
/// life).
pub const MAX_QUIET: Duration = Duration::from_secs(60);
/// See [`MAX_QUIET`].
pub const MAX_CAP: Duration = Duration::from_secs(600);

/// Where catalog changes are announced. Cheap to clone.
#[derive(Clone)]
pub struct CatalogEvents {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for CatalogEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogEvents")
            .field("quiet", &self.inner.quiet)
            .field("cap", &self.inner.cap)
            .finish_non_exhaustive()
    }
}

struct Inner {
    bus: EventBus,
    runtime: Handle,
    quiet: Duration,
    cap: Duration,
    pending: Mutex<Pending>,
}

#[derive(Default)]
struct Pending {
    /// Distinct catalogs, in first-announced order.
    catalogs: Vec<Catalog>,
    /// When the oldest of them was announced, and the latest.
    first: Option<Instant>,
    latest: Option<Instant>,
    /// A flush timer is running.
    armed: bool,
}

impl Pending {
    /// When what is held is due: `quiet` after the latest announcement, at
    /// most `cap` after the first.
    fn due(&self, quiet: Duration, cap: Duration) -> Option<Instant> {
        Some((self.latest? + quiet).min(self.first? + cap))
    }

    fn take(&mut self) -> Vec<Catalog> {
        self.first = None;
        self.latest = None;
        std::mem::take(&mut self.catalogs)
    }
}

impl CatalogEvents {
    /// Announces on `bus`, coalescing as the module docs say: `quiet` is
    /// clamped to [`MAX_QUIET`], `cap` to between it and [`MAX_CAP`]. Must be
    /// called within a Tokio runtime (the flush timer runs on it).
    #[must_use]
    pub fn new(bus: EventBus, quiet: Duration, cap: Duration) -> Self {
        let quiet = quiet.min(MAX_QUIET);
        Self {
            inner: Arc::new(Inner {
                bus,
                runtime: Handle::current(),
                quiet,
                cap: cap.clamp(quiet, MAX_CAP),
                pending: Mutex::new(Pending::default()),
            }),
        }
    }

    /// Announces that `catalog` changed: held by the [`batched`] request this
    /// runs in, else queued for the next flush. Never blocks; callable from
    /// any thread (a harness driver reports from its own tasks).
    pub fn announce(&self, catalog: Catalog) {
        let held = BATCH.try_with(|batch| {
            let mut changed = batch.changed.borrow_mut();
            if !changed.contains(&catalog) {
                changed.push(catalog);
            }
        });
        if held.is_err() {
            self.queue(catalog);
        }
    }

    /// Adds `catalog` to the pending set and makes sure a flush is coming.
    fn queue(&self, catalog: Catalog) {
        let inner = &*self.inner;
        let now = Instant::now();
        let mut pending = inner.pending.lock();
        if !pending.catalogs.contains(&catalog) {
            if pending.catalogs.len() >= MAX_PENDING {
                let full = pending.take();
                drop(pending);
                self.publish(full);
                pending = inner.pending.lock();
            }
            pending.catalogs.push(catalog);
        }
        pending.first.get_or_insert(now);
        pending.latest = Some(now);
        if !pending.armed {
            pending.armed = true;
            drop(pending);
            let this = self.clone();
            inner
                .runtime
                .spawn(async move { this.flush_when_due().await });
        }
    }

    /// The flush timer: sleeps until what is held is due (the deadline moves
    /// while announcements keep coming, up to the cap), then publishes it.
    async fn flush_when_due(self) {
        let inner = &*self.inner;
        loop {
            let wait_until = {
                let mut pending = inner.pending.lock();
                match pending.due(inner.quiet, inner.cap) {
                    Some(due) if due > Instant::now() => due,
                    Some(_) => {
                        pending.armed = false;
                        let due = pending.take();
                        drop(pending);
                        self.publish(due);
                        return;
                    }
                    // Emptied by a full set meanwhile.
                    None => {
                        pending.armed = false;
                        return;
                    }
                }
            };
            tokio::time::sleep_until(wait_until).await;
        }
    }

    /// Publishes what is held now, without waiting for the window. For the
    /// daemon's integration tests (the `test-support` feature): a test can
    /// use the longest window, so no step of a slow run outlasts it, and
    /// still end quickly.
    #[cfg(feature = "test-support")]
    pub fn flush_now(&self) {
        let held = self.inner.pending.lock().take();
        self.publish(held);
    }

    fn publish(&self, catalogs: Vec<Catalog>) {
        for catalog in catalogs {
            self.inner.bus.publish(EventBody::CatalogChanged(catalog));
        }
    }
}

/// The catalogs a batch has seen changed, each once, handed to the pending
/// set when the batch ends (also when its request is dropped part way: what
/// changed before that is still announced).
struct Batch {
    events: CatalogEvents,
    changed: RefCell<Vec<Catalog>>,
}

impl Drop for Batch {
    fn drop(&mut self) {
        for catalog in self.changed.get_mut().drain(..) {
            self.events.queue(catalog);
        }
    }
}

tokio::task_local! {
    static BATCH: Batch;
}

/// Runs `work` with its catalog announcements held until it ends. Inside
/// another batch (a marketplace added by an import) the outer one holds them.
pub(crate) async fn batched<F: Future>(events: &CatalogEvents, work: F) -> F::Output {
    if BATCH.try_with(|_| ()).is_ok() {
        return work.await;
    }
    let batch = Batch {
        events: events.clone(),
        changed: RefCell::new(Vec::new()),
    };
    BATCH.scope(batch, work).await
}

#[cfg(test)]
mod tests {
    use fleet_core::ProjectId;
    use fleet_protocol::event::{Epoch, SubscriptionFilter};

    use super::*;
    use crate::bus::{BusConfig, Delivery, Subscription};

    const QUIET: Duration = Duration::from_millis(250);
    const CAP: Duration = Duration::from_secs(1);

    fn rig() -> (CatalogEvents, Subscription) {
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let filter = SubscriptionFilter {
            include_catalogs: true,
            ..SubscriptionFilter::default()
        };
        let sub = bus.subscribe(filter, None).unwrap();
        (CatalogEvents::new(bus, QUIET, CAP), sub)
    }

    /// What the subscription holds right now.
    fn held(sub: &mut Subscription) -> Vec<Catalog> {
        let mut out = Vec::new();
        while let Some(Some(delivery)) = futures::FutureExt::now_or_never(sub.next()) {
            if let Delivery::Event(entry) = delivery
                && let EventBody::CatalogChanged(catalog) = &*entry.body
            {
                out.push(*catalog);
            }
        }
        out
    }

    /// Lets simulated time pass and the flush timer run.
    async fn pass(span: Duration) {
        tokio::time::sleep(span).await;
        tokio::task::yield_now().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_is_announced_once_things_go_quiet() {
        let (events, mut sub) = rig();
        events.announce(Catalog::Plugins);
        pass(Duration::from_millis(240)).await;
        assert_eq!(held(&mut sub), [], "held for the quiet window");
        pass(Duration::from_millis(20)).await;
        assert_eq!(held(&mut sub), [Catalog::Plugins]);
        // The next change starts a new window.
        events.announce(Catalog::Endpoints);
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub), [Catalog::Endpoints]);
    }

    #[tokio::test(start_paused = true)]
    async fn requests_in_quick_succession_are_one_announcement_per_catalog() {
        let (events, mut sub) = rig();
        let project = ProjectId::new();
        // A stepwise import: thirty requests 50 ms apart.
        for step in 0..30 {
            events.announce(Catalog::Plugins);
            if step == 10 {
                events.announce(Catalog::ProjectPlugins { project });
            }
            pass(Duration::from_millis(50)).await;
            if step < 19 {
                assert_eq!(held(&mut sub), [], "step {step}: still coming");
            }
        }
        pass(QUIET * 2).await;
        let all = held(&mut sub);
        // Never later than the cap: 1.5 s of steps flush at 1 s and again
        // after the last one.
        assert_eq!(
            all,
            [
                Catalog::Plugins,
                Catalog::ProjectPlugins { project },
                Catalog::Plugins,
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stepwise_import_can_announce_plugins_in_two_windows() {
        let (events, mut sub) = rig();
        let mut witness = events
            .inner
            .bus
            .subscribe(
                SubscriptionFilter {
                    include_catalogs: true,
                    ..SubscriptionFilter::default()
                },
                None,
            )
            .unwrap();

        batched(&events, async { events.announce(Catalog::Plugins) }).await;
        // Let virtual time advance until the first request's window flushes.
        let first = tokio::time::timeout(CAP, witness.next()).await.unwrap();
        assert!(matches!(first, Some(Delivery::Event(entry))
            if *entry.body == EventBody::CatalogChanged(Catalog::Plugins)));

        for _ in 0..2 {
            batched(&events, async { events.announce(Catalog::Plugins) }).await;
        }
        assert_eq!(held(&mut sub), [Catalog::Plugins], "first window");
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub), [Catalog::Plugins], "second window");
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_hands_each_catalog_over_once_when_it_ends() {
        let (events, mut sub) = rig();
        let project = ProjectId::new();
        let answer = batched(&events, async {
            for _ in 0..50 {
                events.announce(Catalog::Plugins);
            }
            events.announce(Catalog::ProjectPlugins { project });
            // Held while the request runs, however long it takes.
            pass(CAP * 3).await;
            assert_eq!(held(&mut sub), []);
            7
        })
        .await;
        assert_eq!(answer, 7);
        pass(QUIET * 2).await;
        assert_eq!(
            held(&mut sub),
            [Catalog::Plugins, Catalog::ProjectPlugins { project }]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_nested_batch_is_held_by_the_outer_one() {
        let (events, mut sub) = rig();
        batched(&events, async {
            batched(&events, async { events.announce(Catalog::Plugins) }).await;
            pass(QUIET * 2).await;
            assert_eq!(held(&mut sub), [], "held until the outer batch ends");
            events.announce(Catalog::Plugins);
        })
        .await;
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub), [Catalog::Plugins]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_batch_still_announces_what_changed() {
        let (events, mut sub) = rig();
        let work = batched(&events, async {
            events.announce(Catalog::Endpoints);
            std::future::pending::<()>().await;
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), work)
                .await
                .is_err()
        );
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub), [Catalog::Endpoints]);
    }

    #[tokio::test(start_paused = true)]
    async fn another_task_is_not_held_by_a_batch() {
        let (events, mut sub) = rig();
        batched(&events, async {
            let other = events.clone();
            tokio::spawn(async move { other.announce(Catalog::Harnesses) })
                .await
                .unwrap();
            pass(QUIET * 2).await;
            assert_eq!(held(&mut sub), [Catalog::Harnesses]);
            events.announce(Catalog::Plugins);
        })
        .await;
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub), [Catalog::Plugins]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_huge_configured_window_is_clamped_and_never_wedges_the_timer() {
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let filter = SubscriptionFilter {
            include_catalogs: true,
            ..SubscriptionFilter::default()
        };
        let mut sub = bus.subscribe(filter, None).unwrap();
        let events = CatalogEvents::new(bus, Duration::MAX, Duration::MAX);
        assert_eq!(events.inner.quiet, MAX_QUIET);
        assert_eq!(events.inner.cap, MAX_CAP);
        events.announce(Catalog::Plugins);
        pass(MAX_QUIET + Duration::from_secs(1)).await;
        assert_eq!(held(&mut sub), [Catalog::Plugins]);
        // The timer ended cleanly: the next change is announced too.
        events.announce(Catalog::Endpoints);
        pass(MAX_QUIET + Duration::from_secs(1)).await;
        assert_eq!(held(&mut sub), [Catalog::Endpoints]);
        // A cap below the quiet window is raised to it.
        let bus = EventBus::new(Epoch(2), BusConfig::default());
        let events = CatalogEvents::new(bus, QUIET, Duration::ZERO);
        assert_eq!(events.inner.cap, QUIET);
    }

    #[tokio::test(start_paused = true)]
    async fn the_pending_set_is_bounded() {
        let (events, mut sub) = rig();
        for _ in 0..MAX_PENDING + 3 {
            events.announce(Catalog::ProjectPlugins {
                project: ProjectId::new(),
            });
        }
        assert_eq!(held(&mut sub).len(), MAX_PENDING, "a full set goes at once");
        pass(QUIET * 2).await;
        assert_eq!(held(&mut sub).len(), 3);
    }

    #[test]
    fn an_announcement_from_outside_the_runtime_is_flushed_on_it() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let (events, mut sub) = runtime.block_on(async { rig() });
        let events = CatalogEvents {
            inner: Arc::new(Inner {
                bus: events.inner.bus.clone(),
                runtime: runtime.handle().clone(),
                quiet: Duration::from_millis(10),
                cap: Duration::from_millis(10),
                pending: Mutex::new(Pending::default()),
            }),
        };
        // A harness's own thread, not a runtime worker.
        std::thread::spawn(move || events.announce(Catalog::Harnesses))
            .join()
            .unwrap();
        let got = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(Delivery::Event(entry)) = sub.next().await
                        && let EventBody::CatalogChanged(catalog) = &*entry.body
                    {
                        return *catalog;
                    }
                }
            })
            .await
        });
        assert_eq!(got.unwrap(), Catalog::Harnesses);
    }
}
