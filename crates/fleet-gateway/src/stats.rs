//! Lock-free counters and a fixed-bucket latency histogram, kept per route and
//! globally. All updates are `Relaxed` atomic adds: the numbers are
//! observability, not synchronization.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Upper bounds (inclusive, milliseconds) of the latency histogram buckets;
/// one extra overflow bucket follows.
pub const LATENCY_BOUNDS_MS: [u64; 12] = [
    5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000,
];

const BUCKETS: usize = LATENCY_BOUNDS_MS.len() + 1;

#[derive(Debug, Default)]
pub(crate) struct Stats {
    requests: AtomicU64,
    in_flight: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    /// 1xx..5xx at 0..=4, anything else at 5.
    status: [AtomicU64; 6],
    upstream_errors: AtomicU64,
    retries: AtomicU64,
    streamed_over_limit: AtomicU64,
    latency: [AtomicU64; BUCKETS],
    latency_sum_us: AtomicU64,
}

impl Stats {
    pub(crate) fn begin(&self) {
        self.requests.fetch_add(1, Relaxed);
        self.in_flight.fetch_add(1, Relaxed);
    }

    pub(crate) fn end(&self) {
        self.in_flight.fetch_sub(1, Relaxed);
    }

    pub(crate) fn add_bytes_in(&self, n: u64) {
        self.bytes_in.fetch_add(n, Relaxed);
    }

    pub(crate) fn add_bytes_out(&self, n: u64) {
        self.bytes_out.fetch_add(n, Relaxed);
    }

    pub(crate) fn status(&self, code: u16) {
        let idx = match code {
            100..=599 => usize::from(code / 100 - 1),
            _ => 5,
        };
        self.status[idx].fetch_add(1, Relaxed);
    }

    pub(crate) fn upstream_error(&self) {
        self.upstream_errors.fetch_add(1, Relaxed);
    }

    pub(crate) fn retry(&self) {
        self.retries.fetch_add(1, Relaxed);
    }

    pub(crate) fn streamed_over_limit(&self) {
        self.streamed_over_limit.fetch_add(1, Relaxed);
    }

    pub(crate) fn latency(&self, elapsed: Duration) {
        let ms = elapsed.as_millis();
        let idx = LATENCY_BOUNDS_MS
            .iter()
            .position(|&bound| ms <= u128::from(bound))
            .unwrap_or(BUCKETS - 1);
        self.latency[idx].fetch_add(1, Relaxed);
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.latency_sum_us.fetch_add(us, Relaxed);
    }

    pub(crate) fn snapshot(&self) -> StatsSnapshot {
        let s = |i: usize| self.status[i].load(Relaxed);
        let counts: Vec<u64> = self.latency.iter().map(|c| c.load(Relaxed)).collect();
        StatsSnapshot {
            requests: self.requests.load(Relaxed),
            in_flight: self.in_flight.load(Relaxed),
            bytes_in: self.bytes_in.load(Relaxed),
            bytes_out: self.bytes_out.load(Relaxed),
            status: StatusClasses {
                informational: s(0),
                success: s(1),
                redirect: s(2),
                client_error: s(3),
                server_error: s(4),
                other: s(5),
            },
            upstream_errors: self.upstream_errors.load(Relaxed),
            retries: self.retries.load(Relaxed),
            streamed_over_limit: self.streamed_over_limit.load(Relaxed),
            latency: LatencyHistogram {
                count: counts.iter().sum(),
                counts,
                sum_micros: self.latency_sum_us.load(Relaxed),
            },
        }
    }
}

/// Responses by status class, including responses the gateway itself
/// produced (403/404/502...).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatusClasses {
    /// 1xx.
    pub informational: u64,
    /// 2xx.
    pub success: u64,
    /// 3xx.
    pub redirect: u64,
    /// 4xx.
    pub client_error: u64,
    /// 5xx.
    pub server_error: u64,
    /// Non-standard codes.
    pub other: u64,
}

/// Time from sending the upstream request to receiving response headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LatencyHistogram {
    /// Observations per bucket: `counts[i]` covers `<= LATENCY_BOUNDS_MS[i]`;
    /// the last entry is the overflow bucket.
    pub counts: Vec<u64>,
    /// Total observations.
    pub count: u64,
    /// Sum of all observed latencies in microseconds.
    pub sum_micros: u64,
}

/// Point-in-time copy of a counter set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatsSnapshot {
    /// Requests that reached a route (or, globally, any request).
    pub requests: u64,
    /// Requests whose response (including streamed body) is not finished.
    pub in_flight: u64,
    /// Request body bytes received from harnesses and sent upstream.
    pub bytes_in: u64,
    /// Response body bytes received from upstream and sent to harnesses.
    pub bytes_out: u64,
    /// Responses by status class.
    pub status: StatusClasses,
    /// Requests that failed to get a response from upstream (502/504).
    pub upstream_errors: u64,
    /// Upstream attempts that were retried before the response was relayed.
    pub retries: u64,
    /// Requests streamed without replay after exceeding the per-request buffer limit.
    pub streamed_over_limit: u64,
    /// Upstream latency to response headers.
    pub latency: LatencyHistogram,
}

/// Last value and count of an attribution header on one route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributionStat {
    /// Header name (lowercase).
    pub header: String,
    /// Most recent value seen on an upstream response.
    pub last_value: Option<String>,
    /// Responses that carried the header.
    pub count: u64,
}

/// Per-route statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteStats {
    /// Request/byte/status/latency counters.
    pub totals: StatsSnapshot,
    /// Upstream 401/403 responses (credential rejections).
    pub credential_rejections: u64,
    /// Configured attribution headers.
    pub attribution: Vec<AttributionStat>,
}

/// Gateway-wide statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayStats {
    /// Counters across all routes plus unroutable requests.
    pub totals: StatsSnapshot,
    /// Currently registered routes.
    pub routes: usize,
    /// Client connections accepted since start.
    pub connections_accepted: u64,
    /// Client connections currently open.
    pub connections_active: u64,
    /// Requests that matched no live route (404).
    pub unmatched_requests: u64,
    /// Request-body bytes held in memory now (replay/rewrite buffers), out of
    /// `GatewayConfig::max_buffered_bytes`.
    pub buffered_bytes: u64,
    /// Requests that streamed through unbuffered (no replay) because the
    /// buffer budget was spent or the per-request limit was exceeded.
    pub unbuffered_requests: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_and_status_classes() {
        let s = Stats::default();
        s.latency(Duration::from_millis(3));
        s.latency(Duration::from_millis(5));
        s.latency(Duration::from_millis(6));
        s.latency(Duration::from_secs(60));
        s.status(200);
        s.status(404);
        s.status(502);
        s.status(999);
        let snap = s.snapshot();
        assert_eq!(snap.latency.counts[0], 2);
        assert_eq!(snap.latency.counts[1], 1);
        assert_eq!(*snap.latency.counts.last().unwrap_or(&0), 1);
        assert_eq!(snap.latency.count, 4);
        assert_eq!(snap.status.success, 1);
        assert_eq!(snap.status.client_error, 1);
        assert_eq!(snap.status.server_error, 1);
        assert_eq!(snap.status.other, 1);
    }
}
