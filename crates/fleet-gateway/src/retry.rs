//! Upstream retry policy and the Canopy-parity presets.
//!
//! Mirrors Canopy's loopback broker (`codex-gateway-proxy-service.ts`): the
//! request body is read once (bounded) so the *pre-response* phase can be
//! replayed; retries stop as soon as response headers arrive, so a stream is
//! never replayed.

use std::time::Duration;

use http::HeaderName;

/// Upstream statuses worth retrying before any body was relayed
/// (`RETRYABLE_HTTP_STATUSES`; 529 is Anthropic's "overloaded").
pub const RETRYABLE_STATUSES: [u16; 5] = [500, 502, 503, 504, 529];

/// Canopy's `CLAUDE_BROKER_FORWARD_HEADERS`: the only harness request headers
/// a Claude route passes upstream (besides the body's `content-type` and
/// `content-length`).
pub const CLAUDE_FORWARD_HEADERS: [&str; 11] = [
    "anthropic-beta",
    "anthropic-version",
    "user-agent",
    "x-stainless-arch",
    "x-stainless-lang",
    "x-stainless-os",
    "x-stainless-package-version",
    "x-stainless-retry-count",
    "x-stainless-runtime",
    "x-stainless-runtime-version",
    "x-stainless-timeout",
];

/// Header Codex adds to its `/responses` requests that the upstream expects
/// (Canopy's `CODEX_RESPONSES_LITE_HEADER`); the only one a Codex route
/// forwards.
pub const CODEX_FORWARD_HEADERS: [&str; 1] = ["x-openai-internal-codex-responses-lite"];

/// Query strings a Claude route accepts (`CLAUDE_BROKER_ALLOWED_QUERIES`).
pub const CLAUDE_ALLOWED_QUERIES: [&str; 1] = ["beta=true"];

/// How a route retries the request before the upstream starts answering.
///
/// Only connection failures that prove the request never reached the upstream
/// (refused, DNS, unroutable, connect timeout) and [`RETRYABLE_STATUSES`] are
/// retried. A dropped connection mid-flight is **not** replayed: the request
/// may already be running (and billed) upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Pause before each retry; `delays.len()` retries at most.
    pub delays: Vec<Duration>,
    /// No new attempt starts after this much time since the first.
    pub budget: Duration,
    /// Upper bound honoured for an upstream `Retry-After` (seconds form).
    pub max_retry_after: Duration,
}

impl Default for RetryPolicy {
    /// Canopy's values: 250/750/1500 ms, an 8 s budget, `Retry-After` capped
    /// at 2 s. Body buffering is bounded by `GatewayConfig::max_request_bytes`.
    fn default() -> Self {
        Self {
            delays: vec![
                Duration::from_millis(250),
                Duration::from_millis(750),
                Duration::from_millis(1_500),
            ],
            budget: Duration::from_secs(8),
            max_retry_after: Duration::from_secs(2),
        }
    }
}

impl RetryPolicy {
    /// The pause before retry number `attempt` (1-based: the delay after the
    /// first failed attempt is `delay(1)`); `None` once retries are spent.
    #[must_use]
    pub fn delay(&self, attempt: usize) -> Option<Duration> {
        attempt
            .checked_sub(1)
            .and_then(|i| self.delays.get(i))
            .copied()
    }
}

/// `Retry-After` in whole seconds, capped; anything else (HTTP dates, junk)
/// means "no server-supplied delay".
#[must_use]
pub(crate) fn retry_after(value: Option<&http::HeaderValue>, cap: Duration) -> Duration {
    value
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(Duration::ZERO, |secs| Duration::from_secs(secs).min(cap))
}

pub(crate) fn header_names(names: &[&'static str]) -> Vec<HeaderName> {
    names.iter().map(|n| HeaderName::from_static(n)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_seconds_capped_and_junk_is_zero() {
        let cap = Duration::from_secs(2);
        let v = |s: &'static str| http::HeaderValue::from_static(s);
        assert_eq!(retry_after(Some(&v("1")), cap), Duration::from_secs(1));
        assert_eq!(retry_after(Some(&v("60")), cap), cap);
        assert_eq!(
            retry_after(Some(&v("Wed, 21 Oct 2026 07:28:00 GMT")), cap),
            Duration::ZERO
        );
        assert_eq!(retry_after(Some(&v("nan")), cap), Duration::ZERO);
        assert_eq!(retry_after(None, cap), Duration::ZERO);
    }

    #[test]
    fn delays_are_one_based() {
        let p = RetryPolicy::default();
        assert_eq!(p.delay(0), None);
        assert_eq!(p.delay(1), Some(Duration::from_millis(250)));
        assert_eq!(p.delay(3), Some(Duration::from_millis(1_500)));
        assert_eq!(p.delay(4), None);
    }
}
