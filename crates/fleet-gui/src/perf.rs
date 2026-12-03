//! Per-frame timing probes and the periodic report.
//!
//! *Frame cost* is measured from the start of the root view's `render` to the
//! end of the paint of a trailing zero-size canvas, i.e. the whole CPU side of
//! a frame: view renders, layout, prepaint and paint (GPU time and
//! presentation excluded). *Interval* is the time between consecutive frames.
//! *Apply* is the UI-thread cost of draining the mailbox into the model.

use std::cell::RefCell;
use std::time::{Duration, Instant};

use gpui::Global;

/// Frames further apart than this are idle gaps, not frame intervals.
const IDLE_GAP: Duration = Duration::from_millis(500);

/// Most recent samples kept per report window (the window is 5 s, so this is
/// far above any real frame rate).
const WINDOW_SAMPLES: usize = 4096;
/// Most recent samples kept for whole-run percentiles. Count, mean and max
/// stay exact over the whole run; only the percentiles look at the newest
/// `RUN_SAMPLES` (about 18 minutes of frames at 60 Hz).
const RUN_SAMPLES: usize = 65_536;

/// Summary of a sample set, in milliseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Percentiles {
    /// Sample count.
    pub n: usize,
    /// Arithmetic mean.
    pub mean: f32,
    /// Median.
    pub p50: f32,
    /// 95th percentile.
    pub p95: f32,
    /// 99th percentile.
    pub p99: f32,
    /// Largest sample.
    pub max: f32,
}

/// Whole-run statistics, as read by the headless bench.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Summary {
    /// Frame cost (render start to paint end, CPU only), in milliseconds.
    pub frame: Percentiles,
    /// UI-thread cost of one drain-and-apply, in milliseconds.
    pub apply: Percentiles,
}

/// Computes [`Percentiles`] (sorts `samples`).
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "sample counts are tiny"
)]
pub fn percentiles(samples: &mut [f32]) -> Percentiles {
    if samples.is_empty() {
        return Percentiles::default();
    }
    samples.sort_unstable_by(f32::total_cmp);
    let n = samples.len();
    let at = |q: f64| samples[(((n - 1) as f64) * q).round() as usize];
    Percentiles {
        n,
        mean: samples.iter().sum::<f32>() / n as f32,
        p50: at(0.50),
        p95: at(0.95),
        p99: at(0.99),
        max: samples[n - 1],
    }
}

/// Timing samples in bounded memory: a ring of the newest values (for
/// percentiles) plus rolling aggregates over every value ever pushed (count,
/// sum, max), so a run of any length costs a fixed amount.
#[derive(Debug)]
pub struct Samples {
    ring: Vec<f32>,
    capacity: usize,
    /// Where the next value goes once the ring is full.
    next: usize,
    count: u64,
    sum: f64,
    max: f32,
}

impl Samples {
    /// Keeps at most `capacity` (at least 1) of the newest samples.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            ring: Vec::with_capacity(capacity.min(1024)),
            capacity,
            next: 0,
            count: 0,
            sum: 0.0,
            max: 0.0,
        }
    }

    /// Records one value.
    pub fn push(&mut self, value: f32) {
        if self.ring.len() < self.capacity {
            self.ring.push(value);
        } else {
            self.ring[self.next] = value;
            self.next = (self.next + 1) % self.capacity;
        }
        self.count += 1;
        self.sum += f64::from(value);
        self.max = self.max.max(value);
    }

    /// Samples held in the ring (never more than the capacity).
    #[must_use]
    pub fn held(&self) -> usize {
        self.ring.len()
    }

    /// Forgets everything.
    pub fn clear(&mut self) {
        self.ring.clear();
        self.next = 0;
        self.count = 0;
        self.sum = 0.0;
        self.max = 0.0;
    }

    /// Statistics: `n`, `mean` and `max` over every value pushed; the
    /// percentiles over the newest ones kept.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "display statistics"
    )]
    pub fn percentiles(&self) -> Percentiles {
        if self.count == 0 {
            return Percentiles::default();
        }
        let mut scratch = self.ring.clone();
        let recent = percentiles(&mut scratch);
        Percentiles {
            n: usize::try_from(self.count).unwrap_or(usize::MAX),
            mean: (self.sum / self.count as f64) as f32,
            max: self.max,
            ..recent
        }
    }
}

#[derive(Debug)]
struct Inner {
    frame_start: Option<Instant>,
    last_frame_end: Option<Instant>,
    window_started: Instant,
    cost_ms: Samples,
    interval_ms: Samples,
    apply_ms: Samples,
    updates: u64,
    rows: usize,
    all_cost_ms: Samples,
    all_apply_ms: Samples,
    total_frames: u64,
    total_updates: u64,
    started: Instant,
}

/// Frame and apply timing. A GPUI global (single-threaded).
#[derive(Debug)]
pub struct Perf(RefCell<Inner>);

impl Global for Perf {}

impl Default for Perf {
    fn default() -> Self {
        Self::new()
    }
}

impl Perf {
    /// A fresh probe.
    #[must_use]
    pub fn new() -> Self {
        let now = Instant::now();
        Self(RefCell::new(Inner {
            frame_start: None,
            last_frame_end: None,
            window_started: now,
            cost_ms: Samples::new(WINDOW_SAMPLES),
            interval_ms: Samples::new(WINDOW_SAMPLES),
            apply_ms: Samples::new(WINDOW_SAMPLES),
            updates: 0,
            rows: 0,
            all_cost_ms: Samples::new(RUN_SAMPLES),
            all_apply_ms: Samples::new(RUN_SAMPLES),
            total_frames: 0,
            total_updates: 0,
            started: now,
        }))
    }

    /// Called at the top of the root view's render.
    pub fn frame_begin(&self) {
        let mut p = self.0.borrow_mut();
        if p.frame_start.is_none() {
            p.frame_start = Some(Instant::now());
        }
    }

    /// Called from the trailing canvas's paint.
    pub fn frame_end(&self) {
        let now = Instant::now();
        let mut p = self.0.borrow_mut();
        p.total_frames += 1;
        if let Some(start) = p.frame_start.take() {
            let ms = (now - start).as_secs_f32() * 1000.0;
            p.cost_ms.push(ms);
            p.all_cost_ms.push(ms);
        }
        if let Some(prev) = p.last_frame_end.replace(now) {
            let gap = now - prev;
            if gap < IDLE_GAP {
                p.interval_ms.push(gap.as_secs_f32() * 1000.0);
            }
        }
    }

    /// Records how many sidebar rows exist (for the report).
    pub fn set_rows(&self, rows: usize) {
        self.0.borrow_mut().rows = rows;
    }

    /// Records one drain-and-apply of `updates` updates.
    pub fn record_apply(&self, took: Duration, updates: usize) {
        let ms = took.as_secs_f32() * 1000.0;
        let mut p = self.0.borrow_mut();
        p.apply_ms.push(ms);
        p.all_apply_ms.push(ms);
        p.updates += updates as u64;
        p.total_updates += updates as u64;
    }

    /// Logs the window's statistics and starts a new window.
    #[expect(clippy::cast_precision_loss, reason = "rates for display")]
    pub fn report(&self) {
        let mut p = self.0.borrow_mut();
        let rows = p.rows;
        let secs = p.window_started.elapsed().as_secs_f64().max(1e-3);
        let cost = p.cost_ms.percentiles();
        let frames = cost.n;
        let interval = p.interval_ms.percentiles();
        let apply = p.apply_ms.percentiles();
        tracing::info!(
            target: "fleet_gui::perf",
            rows,
            frames,
            fps = format_args!("{:.1}", frames as f64 / secs),
            updates_per_s = format_args!("{:.0}", p.updates as f64 / secs),
            frame_ms_mean = format_args!("{:.2}", cost.mean),
            frame_ms_p50 = format_args!("{:.2}", cost.p50),
            frame_ms_p95 = format_args!("{:.2}", cost.p95),
            frame_ms_p99 = format_args!("{:.2}", cost.p99),
            frame_ms_max = format_args!("{:.2}", cost.max),
            interval_ms_p50 = format_args!("{:.1}", interval.p50),
            interval_ms_p95 = format_args!("{:.1}", interval.p95),
            interval_ms_max = format_args!("{:.1}", interval.max),
            apply_ms_p50 = format_args!("{:.3}", apply.p50),
            apply_ms_p95 = format_args!("{:.3}", apply.p95),
            apply_ms_max = format_args!("{:.3}", apply.max),
            "frame stats (5s window)"
        );
        p.cost_ms.clear();
        p.interval_ms.clear();
        p.apply_ms.clear();
        p.updates = 0;
        p.window_started = Instant::now();
    }

    /// Whole-run statistics so far (without logging them).
    #[must_use]
    pub fn summary(&self) -> Summary {
        let p = self.0.borrow();
        Summary {
            frame: p.all_cost_ms.percentiles(),
            apply: p.all_apply_ms.percentiles(),
        }
    }

    /// Logs whole-run statistics.
    pub fn report_total(&self) {
        let p = self.0.borrow();
        let rows = p.rows;
        let secs = p.started.elapsed().as_secs_f64().max(1e-3);
        let cost = p.all_cost_ms.percentiles();
        let apply = p.all_apply_ms.percentiles();
        tracing::info!(
            target: "fleet_gui::perf",
            rows,
            secs = format_args!("{secs:.1}"),
            frames = p.total_frames,
            rendered_frames = cost.n,
            updates = p.total_updates,
            frame_ms_mean = format_args!("{:.2}", cost.mean),
            frame_ms_p50 = format_args!("{:.2}", cost.p50),
            frame_ms_p95 = format_args!("{:.2}", cost.p95),
            frame_ms_p99 = format_args!("{:.2}", cost.p99),
            frame_ms_max = format_args!("{:.2}", cost.max),
            apply_ms_p95 = format_args!("{:.3}", apply.p95),
            apply_ms_max = format_args!("{:.3}", apply.max),
            "frame stats (whole run)"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_of_a_ramp() {
        let mut v: Vec<f32> = (1..=100u8).map(f32::from).collect();
        let p = percentiles(&mut v);
        assert_eq!(p.n, 100);
        assert!((p.mean - 50.5).abs() < 1e-3);
        assert!((p.p50 - 51.0).abs() <= 1.0);
        assert!((p.p95 - 95.0).abs() <= 1.0);
        assert!((p.p99 - 99.0).abs() <= 1.0);
        assert!((p.max - 100.0).abs() < 1e-3);
        assert_eq!(percentiles(&mut []), Percentiles::default());
    }

    #[test]
    fn samples_stay_bounded_while_aggregates_stay_exact() {
        let mut s = Samples::new(100);
        for i in 1..=10_000u16 {
            s.push(f32::from(i));
            assert!(s.held() <= 100);
        }
        let p = s.percentiles();
        assert_eq!(p.n, 10_000, "count covers every sample");
        assert!((p.mean - 5000.5).abs() < 0.01, "mean is over the whole run");
        assert!((p.max - 10_000.0).abs() < 1e-3);
        // Percentiles describe the newest 100 samples (9,901..=10,000).
        assert!(p.p50 > 9_900.0, "p50 {}", p.p50);
        assert!(p.p99 <= 10_000.0);
    }

    #[test]
    fn a_cleared_window_starts_over() {
        let mut s = Samples::new(4);
        for v in [1.0, 2.0, 3.0, 4.0, 5.0, 6.0] {
            s.push(v);
        }
        s.clear();
        assert_eq!(s.percentiles(), Percentiles::default());
        s.push(9.0);
        let p = s.percentiles();
        assert_eq!((p.n, p.max), (1, 9.0));
    }
}
