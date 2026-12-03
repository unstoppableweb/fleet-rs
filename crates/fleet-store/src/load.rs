//! How busy the writer thread is, for callers that can write less when it is
//! behind.
//!
//! The writer measures its own utilization (time spent applying and
//! committing batches over wall time) in windows, smooths it, and publishes it
//! in a [`LoadGauge`]; [`Store::writer_load_permille`](crate::Store::writer_load_permille)
//! reads it. The session actors stretch their write-behind interval with it
//! (`docs/ARCHITECTURE.md` section 5): a writer at 50% busy means more
//! coalescing, not a longer queue. The window closes when a batch ends, so a
//! batch that does not end (the writer stuck waiting for a lock or a disk) is
//! counted as it goes, from the gauge's own record of when it began.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Width of one utilization sample.
const WINDOW: Duration = Duration::from_millis(500);
/// Weight of the newest sample in the smoothed value (the rest is history): a
/// time constant of about 1.2 s, slow enough that the actors reacting to the
/// gauge do not make it oscillate.
const NEWEST: f32 = 0.4;
/// A gap this long with no batch means the writer was idle: forget history.
const FORGET_AFTER: Duration = Duration::from_secs(2);
/// A published value older than this is stale: the writer has gone quiet.
const STALE_AFTER: Duration = Duration::from_millis(1500);

/// The published estimate, shared between the writer and any number of readers.
///
/// It also knows when the batch now in flight began, because the estimate is
/// published when a batch *ends*: a writer stuck in one (waiting for a lock,
/// a stalled disk) would otherwise publish nothing, and read as idle after
/// [`STALE_AFTER`] exactly while it is the busiest.
#[derive(Debug)]
pub(crate) struct LoadGauge {
    epoch: Instant,
    permille: AtomicU32,
    /// When it was published, in microseconds since `epoch`.
    at_micros: AtomicU64,
    /// When the batch in flight began, in microseconds since `epoch` plus one;
    /// 0 when no batch is in flight.
    batch_since: AtomicU64,
}

impl LoadGauge {
    pub(crate) fn new() -> Self {
        Self {
            epoch: Instant::now(),
            permille: AtomicU32::new(0),
            at_micros: AtomicU64::new(0),
            batch_since: AtomicU64::new(0),
        }
    }

    fn now_micros(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    /// Called by the writer when a window closes.
    pub(crate) fn publish(&self, permille: u32) {
        self.publish_at(permille, self.now_micros());
    }

    fn publish_at(&self, permille: u32, at_micros: u64) {
        self.permille.store(permille, Ordering::Relaxed);
        self.at_micros.store(at_micros, Ordering::Relaxed);
    }

    /// Called by the writer as a batch begins (before it waits for the write
    /// lock).
    pub(crate) fn batch_started(&self) {
        self.batch_started_at(self.now_micros());
    }

    fn batch_started_at(&self, at_micros: u64) {
        self.batch_since
            .store(at_micros.saturating_add(1), Ordering::Relaxed);
    }

    /// Called by the writer when the batch is done.
    pub(crate) fn batch_finished(&self) {
        self.batch_since.store(0, Ordering::Relaxed);
    }

    /// Utilization of the writer in thousandths (0 when it has been quiet).
    ///
    /// A batch still in flight counts as busy time of the window it is in, so
    /// a writer stuck in one batch reads as busy, not as quiet: the longer
    /// the batch, the closer to 1000, and its last published value is kept
    /// rather than going stale.
    pub(crate) fn read(&self) -> u32 {
        self.read_at(self.now_micros())
    }

    fn read_at(&self, now: u64) -> u32 {
        let in_flight = match self.batch_since.load(Ordering::Relaxed) {
            0 => None,
            since => Some(now.saturating_sub(since - 1)),
        };
        let age = now.saturating_sub(self.at_micros.load(Ordering::Relaxed));
        let published = if age > u64::try_from(STALE_AFTER.as_micros()).unwrap_or(u64::MAX)
            && in_flight.is_none()
        {
            0
        } else {
            self.permille.load(Ordering::Relaxed)
        };
        let window = u64::try_from(WINDOW.as_micros()).unwrap_or(u64::MAX);
        let stuck = in_flight.map_or(0, |busy| busy.saturating_mul(1000) / window);
        // Both are at most 1000 (`stuck` is clamped here).
        published.max(u32::try_from(stuck.min(1000)).unwrap_or(1000))
    }
}

/// Windowed, smoothed utilization; owned by the writer thread.
#[derive(Debug)]
pub(crate) struct Utilization {
    window_start: Instant,
    busy: Duration,
    smoothed: f32,
}

impl Utilization {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            window_start: now,
            busy: Duration::ZERO,
            smoothed: 0.0,
        }
    }

    /// Records a batch that took `busy` and ended at `now`. Returns the new
    /// smoothed utilization in thousandths when this closed a window.
    pub(crate) fn record(&mut self, now: Instant, busy: Duration) -> Option<u32> {
        self.busy += busy;
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed < WINDOW {
            return None;
        }
        let sample = (self.busy.as_secs_f32() / elapsed.as_secs_f32()).clamp(0.0, 1.0);
        self.smoothed = if elapsed >= FORGET_AFTER {
            sample
        } else {
            self.smoothed.mul_add(1.0 - NEWEST, sample * NEWEST)
        };
        self.window_start = now;
        self.busy = Duration::ZERO;
        // The cast is exact: the value is within 0.0..=1000.0.
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "clamped to 0..=1000"
        )]
        let permille = (self.smoothed * 1000.0).round().clamp(0.0, 1000.0) as u32;
        Some(permille)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn nothing_is_published_until_a_window_closes() {
        let t0 = Instant::now();
        let mut u = Utilization::new(t0);
        assert_eq!(u.record(t0 + ms(100), ms(40)), None);
        assert_eq!(u.record(t0 + ms(400), ms(40)), None);
    }

    #[test]
    fn a_window_reports_busy_time_over_wall_time_smoothed_with_history() {
        let t0 = Instant::now();
        let mut u = Utilization::new(t0);
        u.record(t0 + ms(250), ms(100));
        // 200 ms busy of 500 ms wall = 0.4; history is 0, so 0.4 * 0.4 = 0.16.
        assert_eq!(u.record(t0 + ms(500), ms(100)), Some(160));
        // A steady 40% converges on 400 from below.
        let mut last = 160;
        for window in 2..30u64 {
            u.record(t0 + ms(500 * window - 250), ms(100));
            last = u.record(t0 + ms(500 * window), ms(100)).unwrap();
        }
        assert!((395..=400).contains(&last), "{last}");
    }

    #[test]
    fn a_long_gap_forgets_history_and_a_saturated_writer_reads_a_thousand() {
        let t0 = Instant::now();
        let mut u = Utilization::new(t0);
        for window in 1..20u64 {
            u.record(t0 + ms(500 * window), ms(500));
        }
        assert_eq!(u.record(t0 + ms(500 * 20), ms(500)), Some(1000));
        // Idle for 10 s, then one short batch: the old 1000 is gone.
        let after = t0 + ms(500 * 20 + 10_000);
        assert_eq!(u.record(after, ms(5)), Some(0));
    }

    #[test]
    fn a_batch_in_flight_counts_as_busy_time_and_keeps_the_last_reading() {
        let gauge = LoadGauge::new();
        let at = |ms: u64| ms * 1000;
        gauge.publish_at(640, at(100));
        assert_eq!(gauge.read_at(at(600)), 640);
        // The writer is stuck in one batch: no publish for far longer than
        // STALE_AFTER, yet the reading stays up and then goes to the top.
        gauge.batch_started_at(at(700));
        assert_eq!(gauge.read_at(at(750)), 640, "a short batch changes nothing");
        assert_eq!(gauge.read_at(at(1_800)), 1000, "a second in one batch");
        assert_eq!(gauge.read_at(at(10_000)), 1000);
        // Done: the old reading is stale again.
        gauge.batch_finished();
        assert_eq!(gauge.read_at(at(10_000)), 0);
    }

    #[test]
    fn a_stuck_writer_that_was_quiet_reads_busy_in_proportion_to_the_stall() {
        let gauge = LoadGauge::new();
        gauge.batch_started_at(2_000_000);
        // 100 ms of a 500 ms window is 200 thousandths: below the point where
        // the actors stretch their interval; 300 ms is 600: all the way.
        assert_eq!(gauge.read_at(2_100_000), 200);
        assert_eq!(gauge.read_at(2_300_000), 600);
        assert_eq!(gauge.read_at(2_500_000), 1000);
    }

    #[test]
    fn a_stale_gauge_reads_zero() {
        let gauge = LoadGauge::new();
        assert_eq!(gauge.read(), 0);
        gauge.publish(640);
        assert_eq!(gauge.read(), 640);
        std::thread::sleep(STALE_AFTER + ms(100));
        assert_eq!(gauge.read(), 0, "no publish for longer than STALE_AFTER");
    }
}
