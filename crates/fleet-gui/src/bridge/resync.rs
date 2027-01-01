//! Bookkeeping for re-lists that run beside the subscription pump.
//!
//! A re-list (three paged listings plus building a [`Model`]) can take
//! seconds at 100k sessions. Running it inline stalled the pump, so the
//! subscription backed up and the daemon could drop the connection as a slow
//! consumer. Now it runs as its own task while the pump keeps draining.
//!
//! Events that arrive while a re-list is in flight are *held*: the finished
//! model replaces the UI's model wholesale, so an event applied to the old
//! model in the meantime would be lost (it may postdate the listing). Held
//! events are queued right behind the new model instead, which is exactly the
//! order the old inline code produced. Requests made while one is running
//! coalesce into a single follow-up run.
//!
//! [`Model`]: crate::model::Model

use fleet_protocol::EventBody;

use super::Update;

/// What to do when a re-list task finishes.
#[derive(Debug)]
pub(super) enum Finish {
    /// Deliver the model, then these held events.
    Apply(Vec<Update>),
    /// A newer request arrived meanwhile: discard this result and run again
    /// (the new listing covers everything held so far).
    Rerun,
}

/// See the module docs.
#[derive(Debug)]
pub(super) struct Resync {
    running: bool,
    again: bool,
    held: Vec<Update>,
    cap: usize,
}

impl Resync {
    /// At most `cap` events are held; beyond that the run is repeated instead.
    pub(super) const fn new(cap: usize) -> Self {
        Self {
            running: false,
            again: false,
            held: Vec::new(),
            cap,
        }
    }

    /// Asks for a re-list. Returns `true` when the caller must start one now;
    /// `false` when one is already running (it will be followed by another).
    pub(super) fn request(&mut self) -> bool {
        if self.running {
            self.again = true;
            false
        } else {
            self.running = true;
            self.held.clear();
            true
        }
    }

    /// If a re-list is running, takes `batch` into the held events and returns
    /// `true`; otherwise leaves in it what the caller must deliver now. When
    /// too many events pile up they are dropped and the run is repeated. A lost
    /// or held change of an approval cannot wait: the list goes at once.
    pub(super) fn hold(&mut self, batch: &mut Vec<Update>) -> bool {
        if !self.running {
            return false;
        }
        let full = self.held.len() + batch.len() > self.cap;
        let gap = full
            || batch.iter().any(|update| {
                matches!(
                    update,
                    Update::PanelGap | Update::Event(EventBody::SessionPlugins(_))
                )
            });
        if full {
            self.held.clear();
            batch.clear();
            self.again = true;
        }
        self.held.append(batch);
        if gap {
            batch.push(Update::PanelGap);
        }
        !gap
    }

    /// The running re-list finished.
    pub(super) fn finish(&mut self) -> Finish {
        if self.again {
            self.again = false;
            self.held.clear();
            // Still running: the caller starts the next one.
            Finish::Rerun
        } else {
            self.running = false;
            Finish::Apply(std::mem::take(&mut self.held))
        }
    }

    /// Gives up on the running re-list (the connection went away; the
    /// subscription asks for a new one when it is back).
    pub(super) fn abandon(&mut self) {
        self.running = false;
        self.again = false;
        self.held.clear();
    }

    #[cfg(test)]
    const fn is_running(&self) -> bool {
        self.running
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::ProjectId;
    use fleet_protocol::EventBody;

    use super::*;

    fn ev() -> Update {
        Update::Event(EventBody::ProjectRemoved {
            id: ProjectId::new(),
        })
    }

    #[test]
    fn requests_while_running_coalesce_into_one_rerun() {
        let mut r = Resync::new(10);
        assert!(r.request());
        assert!(!r.request());
        assert!(!r.request());
        assert!(matches!(r.finish(), Finish::Rerun));
        assert!(r.is_running(), "the rerun is the running one");
        assert!(matches!(r.finish(), Finish::Apply(held) if held.is_empty()));
        assert!(!r.is_running());
        assert!(r.request(), "idle again");
    }

    #[test]
    fn events_during_a_relist_are_held_in_order_and_released_after_it() {
        let mut r = Resync::new(10);
        let mut idle = vec![ev()];
        assert!(!r.hold(&mut idle), "nothing running: deliver directly");
        assert_eq!(idle.len(), 1);

        assert!(r.request());
        let mut a = vec![ev(), ev()];
        assert!(r.hold(&mut a));
        assert!(a.is_empty());
        let mut b = vec![ev()];
        assert!(r.hold(&mut b));
        let Finish::Apply(held) = r.finish() else {
            panic!("no rerun was requested")
        };
        assert_eq!(held.len(), 3);
    }

    #[test]
    fn abandoning_allows_a_fresh_request() {
        let mut r = Resync::new(10);
        assert!(r.request());
        r.hold(&mut vec![ev()]);
        r.abandon();
        assert!(!r.is_running());
        assert!(r.request());
        assert!(matches!(r.finish(), Finish::Apply(held) if held.is_empty()));
    }

    #[test]
    fn a_rerun_discards_held_events_because_its_listing_covers_them() {
        let mut r = Resync::new(10);
        assert!(r.request());
        r.hold(&mut vec![ev()]);
        assert!(!r.request());
        assert!(matches!(r.finish(), Finish::Rerun));
        let Finish::Apply(held) = r.finish() else {
            panic!("second run finishes")
        };
        assert!(held.is_empty());
    }

    #[test]
    fn overflowing_the_hold_buffer_repeats_the_run_instead_of_growing() {
        let mut r = Resync::new(3);
        assert!(r.request());
        r.hold(&mut vec![ev(), ev()]);
        let mut big = vec![ev(), ev()];
        assert!(!r.hold(&mut big));
        assert!(matches!(big.as_slice(), [Update::PanelGap]));
        assert!(matches!(r.finish(), Finish::Rerun));
    }
}
