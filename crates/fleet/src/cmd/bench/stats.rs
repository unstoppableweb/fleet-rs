//! Latency summaries.

use std::time::Duration;

use serde::Serialize;

/// Percentiles of a set of durations, in milliseconds.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub(super) struct Summary {
    pub(super) count: u64,
    pub(super) min_ms: f64,
    pub(super) mean_ms: f64,
    pub(super) p50_ms: f64,
    pub(super) p90_ms: f64,
    pub(super) p99_ms: f64,
    pub(super) p999_ms: f64,
    pub(super) max_ms: f64,
    /// Samples slower than 20 ms / 100 ms (the event-latency SLO and a
    /// "something stalled" marker).
    pub(super) over_20ms: u64,
    pub(super) over_100ms: u64,
}

#[allow(
    clippy::cast_precision_loss,
    reason = "microsecond counts far below 2^52"
)]
fn ms(micros: f64) -> f64 {
    micros / 1000.0
}

impl Summary {
    /// Summarizes microsecond samples (sorted in place).
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "sample counts and percentile indices are small"
    )]
    pub(super) fn of_micros(samples: &mut [u32]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        samples.sort_unstable();
        let n = samples.len();
        let at = |q: f64| {
            let idx = ((n as f64 * q).ceil() as usize).clamp(1, n) - 1;
            ms(f64::from(samples[idx]))
        };
        let sum: f64 = samples.iter().map(|s| f64::from(*s)).sum();
        Self {
            count: n as u64,
            min_ms: ms(f64::from(samples[0])),
            mean_ms: ms(sum / n as f64),
            p50_ms: at(0.50),
            p90_ms: at(0.90),
            p99_ms: at(0.99),
            p999_ms: at(0.999),
            max_ms: ms(f64::from(samples[n - 1])),
            over_20ms: samples.iter().filter(|s| **s > 20_000).count() as u64,
            over_100ms: samples.iter().filter(|s| **s > 100_000).count() as u64,
        }
    }

    pub(super) fn of_durations(samples: &[Duration]) -> Self {
        let mut micros: Vec<u32> = samples
            .iter()
            .map(|d| u32::try_from(d.as_micros()).unwrap_or(u32::MAX))
            .collect();
        Self::of_micros(&mut micros)
    }
}

/// `part` per second over `elapsed`.
#[allow(clippy::cast_precision_loss, reason = "counts far below 2^52")]
pub(super) fn per_sec(part: u64, elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    if secs <= 0.0 { 0.0 } else { part as f64 / secs }
}

/// Microseconds since the Unix epoch (wall clock; comparable with the stamps
/// the fake harness writes, on one machine).
pub(super) fn unix_micros() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros())
}
