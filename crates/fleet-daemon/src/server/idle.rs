//! Idle exit: the daemon leaves when nothing has needed it for a while.

use std::time::Duration;

use tokio::time::{Instant, Interval, MissedTickBehavior};

/// Longest and shortest check periods.
const MAX_PERIOD: Duration = Duration::from_secs(1);
const MIN_PERIOD: Duration = Duration::from_millis(10);

/// Tracks how long the daemon has been continuously idle.
#[derive(Debug)]
pub(super) struct IdleWatch {
    after: Duration,
    since: Option<Instant>,
}

impl IdleWatch {
    pub(super) fn new(after: Duration) -> Self {
        Self { after, since: None }
    }

    /// The interval to call [`IdleWatch::observe`] at.
    pub(super) fn ticker(&self) -> Interval {
        let period = (self.after / 4).clamp(MIN_PERIOD, MAX_PERIOD);
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tick
    }

    /// Records one observation; `true` once the daemon has been idle (never
    /// `busy`) for at least `after`.
    pub(super) fn observe(&mut self, busy: bool, now: Instant) -> bool {
        if busy {
            self.since = None;
            return false;
        }
        let since = *self.since.get_or_insert(now);
        now.duration_since(since) >= self.after
    }
}

/// Ticks `ticker`, or never when idle exit is off.
pub(super) async fn tick(ticker: &mut Option<Interval>) {
    match ticker {
        Some(t) => {
            t.tick().await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_window_restarts_whenever_the_daemon_is_busy() {
        let t0 = Instant::now();
        let mut w = IdleWatch::new(Duration::from_secs(10));
        assert!(!w.observe(false, t0), "the window opens now");
        assert!(!w.observe(false, t0 + Duration::from_secs(9)));
        assert!(!w.observe(true, t0 + Duration::from_secs(9)), "busy resets");
        assert!(!w.observe(false, t0 + Duration::from_secs(12)));
        assert!(!w.observe(false, t0 + Duration::from_secs(21)));
        assert!(w.observe(false, t0 + Duration::from_secs(22)));
    }
}
