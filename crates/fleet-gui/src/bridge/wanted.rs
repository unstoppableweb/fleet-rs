//! Which session the UI wants open: a latest-wins watch, not a command pair.
//!
//! The UI used to send `CloseSession(old)` + `OpenSession(new)` through the
//! bounded command queue with `try_send`; a full queue dropped either half
//! silently (a leaked subscription, or a session that never opened). Now the
//! UI only *states what it wants* (`Option<Wanted>`) into a [`watch`] channel,
//! which cannot overflow and keeps only the newest value. The bridge task
//! reconciles what is running with the wanted value once the value has held
//! still for [`SETTLE`], so arrowing through the sidebar opens only the
//! session the user stops on.

use std::future::pending;
use std::time::Duration;

use fleet_core::SessionId;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep_until};

/// How long the wanted session must hold still before it is opened.
pub(super) const SETTLE: Duration = Duration::from_millis(50);

/// The session the UI wants open, and the serial of the UI slot waiting for
/// it. Every reply for it carries the serial, so a reply for an earlier slot
/// of the same session (after a retry or reconnect) is recognised and dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wanted {
    /// The session to open.
    pub session: SessionId,
    /// The UI slot's serial.
    pub serial: u64,
}

/// The receiving half: yields the wanted session once it has settled.
#[derive(Debug)]
pub(super) struct WantedWatch {
    rx: watch::Receiver<Option<Wanted>>,
    quiet: Duration,
    /// When the pending change counts as settled.
    due: Option<Instant>,
}

impl WantedWatch {
    pub(super) const fn new(rx: watch::Receiver<Option<Wanted>>, quiet: Duration) -> Self {
        Self {
            rx,
            quiet,
            due: None,
        }
    }

    /// Resolves with the newest wanted value once it has not changed for the
    /// quiet period, or `None` when the sender is gone. Cancel-safe: the
    /// pending change is kept in `self`, so dropping this future (another
    /// `select!` arm won) loses nothing.
    pub(super) async fn next(&mut self) -> Option<Option<Wanted>> {
        loop {
            let due = self.due;
            let settled = async move {
                match due {
                    Some(at) => sleep_until(at).await,
                    None => pending().await,
                }
            };
            tokio::select! {
                changed = self.rx.changed() => {
                    changed.ok()?;
                    self.due = Some(Instant::now() + self.quiet);
                }
                () = settled => {
                    self.due = None;
                    return Some(*self.rx.borrow_and_update());
                }
            }
        }
    }
}

/// The one session open for viewing: its task, and whatever the owner keeps
/// beside it. Dropping it aborts the task, so nothing outlives a connection.
#[derive(Debug)]
pub(super) struct OpenSlot<T> {
    current: Option<Open<T>>,
}

#[derive(Debug)]
struct Open<T> {
    wanted: Wanted,
    task: AbortHandle,
    extra: T,
}

impl<T> Default for OpenSlot<T> {
    fn default() -> Self {
        Self { current: None }
    }
}

impl<T> OpenSlot<T> {
    /// Makes `wanted` the open session. Unchanged: nothing happens. Otherwise
    /// the previous task is aborted first (so it never leaks) and, if
    /// something is wanted, `start` launches its task (`None`: it could not
    /// be started, so nothing is open). Returns whether anything changed.
    pub(super) fn reconcile(
        &mut self,
        wanted: Option<Wanted>,
        start: impl FnOnce(Wanted) -> Option<(AbortHandle, T)>,
    ) -> bool {
        if self.current.as_ref().map(|o| o.wanted) == wanted {
            return false;
        }
        if let Some(old) = self.current.take() {
            old.task.abort();
        }
        self.current = wanted.and_then(|wanted| {
            let (task, extra) = start(wanted)?;
            Some(Open {
                wanted,
                task,
                extra,
            })
        });
        true
    }

    /// What the owner kept for the open `session`.
    pub(super) fn extra_for(&self, session: SessionId) -> Option<&T> {
        self.current
            .as_ref()
            .filter(|o| o.wanted.session == session)
            .map(|o| &o.extra)
    }
}

impl<T> Drop for OpenSlot<T> {
    fn drop(&mut self) {
        if let Some(open) = &self.current {
            open.task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wanted(serial: u64) -> Wanted {
        Wanted {
            session: SessionId::new(),
            serial,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn arrowing_through_values_yields_only_the_last_after_it_settles() {
        let (tx, rx) = watch::channel(None);
        let mut watch = WantedWatch::new(rx, SETTLE);
        let last = wanted(5);
        let driver = tokio::spawn(async move {
            for serial in 1..5 {
                tx.send_replace(Some(wanted(serial)));
                tokio::time::sleep(SETTLE / 5).await;
            }
            tx.send_replace(Some(last));
            tx
        });
        let started = Instant::now();
        assert_eq!(watch.next().await, Some(Some(last)));
        assert!(started.elapsed() >= SETTLE, "waited out the quiet period");
        drop(driver.await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_wait_does_not_lose_the_pending_change() {
        let (tx, rx) = watch::channel(None);
        let mut watch = WantedWatch::new(rx, SETTLE);
        let w = wanted(1);
        tx.send_replace(Some(w));
        // Another select arm wins half way through the quiet period.
        tokio::select! {
            _ = watch.next() => panic!("settled too early"),
            () = tokio::time::sleep(SETTLE / 2) => {}
        }
        assert_eq!(watch.next().await, Some(Some(w)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_sender_ends_the_watch() {
        let (tx, rx) = watch::channel(None);
        let mut watch = WantedWatch::new(rx, SETTLE);
        drop(tx);
        assert_eq!(watch.next().await, None);
    }

    fn parked() -> (AbortHandle, ()) {
        (tokio::spawn(pending::<()>()).abort_handle(), ())
    }

    #[tokio::test]
    async fn reconcile_replaces_aborts_and_ignores_repeats() {
        let mut slot = OpenSlot::<()>::default();
        let a = wanted(1);
        let mut handles = Vec::new();
        let mut start = |w: Wanted| {
            let (h, x) = parked();
            handles.push((w, h.clone()));
            Some((h, x))
        };
        assert!(slot.reconcile(Some(a), &mut start));
        assert!(!slot.reconcile(Some(a), &mut start), "unchanged is a no-op");
        // Same session, new slot serial (a retry): reopened.
        let a2 = Wanted { serial: 2, ..a };
        assert!(slot.reconcile(Some(a2), &mut start));
        assert!(slot.reconcile(None, &mut start));
        assert!(!slot.reconcile(None, &mut start));
        assert_eq!(handles.len(), 2);
        tokio::task::yield_now().await;
        assert!(
            handles.iter().all(|(_, h)| h.is_finished()),
            "no leaked task"
        );
    }

    #[tokio::test]
    async fn dropping_the_slot_aborts_the_open_session() {
        let mut slot = OpenSlot::<u8>::default();
        let w = wanted(1);
        let mut handle = None;
        slot.reconcile(Some(w), |_| {
            let h = tokio::spawn(pending::<()>()).abort_handle();
            handle = Some(h.clone());
            Some((h, 7))
        });
        assert_eq!(slot.extra_for(w.session), Some(&7));
        assert_eq!(slot.extra_for(SessionId::new()), None);
        drop(slot);
        tokio::task::yield_now().await;
        assert!(handle.is_some_and(|h| h.is_finished()));
    }
}
