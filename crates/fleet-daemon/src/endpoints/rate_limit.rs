//! Parsing and precedence for provider rate-limit evidence on gateway 429s.

use std::time::Instant;

use fleet_core::model::UsageLimitKind;
use fleet_gateway::RequestTiming;

const MAX_RESET_AHEAD_SECONDS: i64 = 8 * 24 * 60 * 60;
const UNNAMED_RESET_TRUST_SECONDS: i64 = 2 * 60 * 60;
const MAX_CAPTURED_HEADER_NAMES: usize = 32;
const MAX_CAPTURED_HEADER_NAME_BYTES: usize = 128;

/// CPA sends a relative reset in `error.reset_seconds` for model cooldowns.
/// `error.reset_time` is a duration string, not a timestamp.
pub(super) fn cpa_cooldown_reset(body: &[u8], now: i64) -> Option<i64> {
    #[derive(serde::Deserialize)]
    struct ErrorBody {
        error: Cooldown,
    }
    #[derive(serde::Deserialize)]
    struct Cooldown {
        code: String,
        reset_seconds: i64,
    }
    let ErrorBody { error } = serde_json::from_slice(body).ok()?;
    if error.code != "model_cooldown" {
        return None;
    }
    now.checked_add(error.reset_seconds)
        .filter(|&at| is_future_reset(at, now))
}

/// The bounded evidence captured synchronously from one gateway response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Parsed {
    /// A provider reset from an explicitly exhausted window.
    pub(super) provider_reset_at: Option<i64>,
    /// A generic `Retry-After`, normalized to Unix seconds.
    pub(super) retry_after_at: Option<i64>,
    /// The remaining `Retry-After` interval, when it parsed successfully.
    pub(super) retry_after_seconds: Option<i64>,
    /// Positive evidence in the response headers.
    pub(super) kind: UsageLimitKind,
    /// Header names only; values never leave this parser.
    pub(super) header_names: Vec<String>,
}

#[derive(Debug)]
struct Stamped<T> {
    timing: RequestTiming,
    value: T,
}

/// Merged response evidence ordered by send time. Turn lookup uses admission
/// time for each independently selected field.
#[derive(Debug, Default)]
pub(super) struct Captured {
    provider_reset_at: Option<Stamped<i64>>,
    retry_after: Option<Stamped<(i64, Option<i64>)>>,
    account_at: Option<RequestTiming>,
    rate_at: Option<RequestTiming>,
    unknown_at: Option<RequestTiming>,
    header_names: Vec<(String, RequestTiming)>,
}

impl Captured {
    pub(super) fn latest_sent_at_since(&self, turn_started: Instant) -> Option<Instant> {
        [self.account_at, self.rate_at, self.unknown_at]
            .into_iter()
            .flatten()
            .filter(|timing| timing.admitted_at >= turn_started)
            .map(|timing| timing.sent_at)
            .max()
    }

    /// Merges one response, keeping the latest valid reset fields and the
    /// strongest kind while preserving the timestamp needed for turn lookup.
    pub(super) fn merge(&mut self, timing: RequestTiming, evidence: Parsed) {
        if let Some(reset_at) = evidence.provider_reset_at {
            retain_latest(&mut self.provider_reset_at, timing, reset_at);
        }
        if let Some(retry_after_at) = evidence.retry_after_at {
            retain_latest(
                &mut self.retry_after,
                timing,
                (retry_after_at, evidence.retry_after_seconds),
            );
        }

        let kind_at = match evidence.kind {
            UsageLimitKind::Account => &mut self.account_at,
            UsageLimitKind::Rate => &mut self.rate_at,
            UsageLimitKind::Unknown => &mut self.unknown_at,
        };
        if kind_at.is_none_or(|previous| previous.sent_at <= timing.sent_at) {
            *kind_at = Some(timing);
        }

        for name in evidence.header_names {
            if let Some((_, at)) = self
                .header_names
                .iter_mut()
                .find(|(seen, _)| seen.eq_ignore_ascii_case(&name))
            {
                if at.sent_at <= timing.sent_at {
                    *at = timing;
                }
            } else if self.header_names.len() < MAX_CAPTURED_HEADER_NAMES {
                self.header_names.push((name, timing));
            } else if let Some(oldest) = self
                .header_names
                .iter()
                .enumerate()
                .min_by_key(|(_, (_, at))| at.sent_at)
                .map(|(index, _)| index)
                && timing.sent_at >= self.header_names[oldest].1.sent_at
            {
                self.header_names[oldest] = (name, timing);
            }
        }
    }

    /// Drops every field observed from a request sent at or before `boundary`.
    pub(super) fn prune_sent_at_or_before(&mut self, boundary: Instant) {
        if self
            .provider_reset_at
            .as_ref()
            .is_some_and(|value| value.timing.sent_at <= boundary)
        {
            self.provider_reset_at = None;
        }
        if self
            .retry_after
            .as_ref()
            .is_some_and(|value| value.timing.sent_at <= boundary)
        {
            self.retry_after = None;
        }
        self.account_at = self.account_at.filter(|at| at.sent_at > boundary);
        self.rate_at = self.rate_at.filter(|at| at.sent_at > boundary);
        self.unknown_at = self.unknown_at.filter(|at| at.sent_at > boundary);
        self.header_names.retain(|(_, at)| at.sent_at > boundary);
    }

    /// Whether all captured response fields have been pruned.
    pub(super) fn is_empty(&self) -> bool {
        self.provider_reset_at.is_none()
            && self.retry_after.is_none()
            && self.account_at.is_none()
            && self.rate_at.is_none()
            && self.unknown_at.is_none()
            && self.header_names.is_empty()
    }

    /// Returns the merged fields whose requests were admitted during this turn.
    pub(super) fn since(&self, turn_started: Instant) -> Option<Parsed> {
        let account = self
            .account_at
            .is_some_and(|at| at.admitted_at >= turn_started);
        let rate = self
            .rate_at
            .is_some_and(|at| at.admitted_at >= turn_started);
        let unknown = self
            .unknown_at
            .is_some_and(|at| at.admitted_at >= turn_started);
        if !account && !rate && !unknown {
            return None;
        }

        let provider_reset_at = self
            .provider_reset_at
            .as_ref()
            .filter(|value| value.timing.admitted_at >= turn_started)
            .map(|value| value.value);
        let (retry_after_at, retry_after_seconds) = self
            .retry_after
            .as_ref()
            .filter(|value| value.timing.admitted_at >= turn_started)
            .map_or((None, None), |value| (Some(value.value.0), value.value.1));
        let kind = if account {
            UsageLimitKind::Account
        } else if rate {
            UsageLimitKind::Rate
        } else {
            UsageLimitKind::Unknown
        };
        let header_names = self
            .header_names
            .iter()
            .filter(|(_, at)| at.admitted_at >= turn_started)
            .map(|(name, _)| name.clone())
            .collect();

        Some(Parsed {
            provider_reset_at,
            retry_after_at,
            retry_after_seconds,
            kind,
            header_names,
        })
    }
}

fn retain_latest<T>(slot: &mut Option<Stamped<T>>, timing: RequestTiming, value: T) {
    if slot
        .as_ref()
        .is_none_or(|previous| previous.timing.sent_at <= timing.sent_at)
    {
        *slot = Some(Stamped { timing, value });
    }
}

/// Parses a provider's response headers. Non-429 responses have no evidence.
pub(super) fn parse<'a>(
    status: u16,
    headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    now: i64,
) -> Option<Parsed> {
    if status != 429 {
        return None;
    }

    let headers: Vec<_> = headers.into_iter().collect();
    let mut header_names = Vec::with_capacity(MAX_CAPTURED_HEADER_NAMES);
    for (name, _) in &headers {
        if header_names.len() == MAX_CAPTURED_HEADER_NAMES {
            break;
        }
        if header_names
            .iter()
            .any(|seen: &String| seen.as_str().eq_ignore_ascii_case(name))
        {
            continue;
        }
        let end = name.len().min(MAX_CAPTURED_HEADER_NAME_BYTES);
        // HTTP field names are ASCII by definition.
        header_names.push(name[..end].to_owned());
    }

    let rejected_windows = [
        (
            "anthropic-ratelimit-unified-status",
            "anthropic-ratelimit-unified-reset",
        ),
        (
            "anthropic-ratelimit-unified-5h-status",
            "anthropic-ratelimit-unified-5h-reset",
        ),
        (
            "anthropic-ratelimit-unified-7d-status",
            "anthropic-ratelimit-unified-7d-reset",
        ),
    ];
    let mut rejected_unified = false;
    let mut provider_reset_at = None;
    for (status_name, reset_name) in rejected_windows {
        let rejected = header_values(&headers, status_name)
            .any(|value| value.trim().eq_ignore_ascii_case("rejected"));
        rejected_unified |= rejected;
        if rejected {
            for value in header_values(&headers, reset_name) {
                if let Some(at) = normalize_future_epoch(value, now) {
                    provider_reset_at =
                        Some(provider_reset_at.map_or(at, |previous: i64| previous.max(at)));
                }
            }
        }
    }

    let mut exhausted_codex_window = false;
    for window in ["primary", "secondary"] {
        let used_name = format!("x-codex-{window}-used-percent");
        let exhausted = header_values(&headers, &used_name)
            .filter_map(|value| value.trim().parse::<f64>().ok())
            .any(|percent| percent.is_finite() && percent >= 100.0);
        if !exhausted {
            continue;
        }
        exhausted_codex_window = true;
        let reset_at_name = format!("x-codex-{window}-reset-at");
        let reset_after_name = format!("x-codex-{window}-reset-after-seconds");
        for value in header_values(&headers, &reset_at_name) {
            if let Some(at) = normalize_future_epoch(value, now) {
                provider_reset_at =
                    Some(provider_reset_at.map_or(at, |previous: i64| previous.max(at)));
            }
        }
        for value in header_values(&headers, &reset_after_name) {
            if let Some(at) = relative_reset(value, now) {
                provider_reset_at =
                    Some(provider_reset_at.map_or(at, |previous: i64| previous.max(at)));
            }
        }
    }

    let anthropic_rate_headers = headers.iter().any(|(name, _)| {
        [
            "anthropic-ratelimit-requests-",
            "anthropic-ratelimit-tokens-",
            "anthropic-ratelimit-input-tokens-",
            "anthropic-ratelimit-output-tokens-",
        ]
        .iter()
        .any(|prefix| starts_with_ignore_ascii_case(name, prefix))
    });
    let kind = if rejected_unified || exhausted_codex_window {
        UsageLimitKind::Account
    } else if anthropic_rate_headers && !rejected_unified {
        UsageLimitKind::Rate
    } else {
        UsageLimitKind::Unknown
    };

    let (retry_after_at, retry_after_seconds) = header_values(&headers, "retry-after")
        .filter_map(|value| parse_retry_after(value, now))
        .max_by_key(|(at, _)| *at)
        .map_or((None, None), |(at, seconds)| (Some(at), Some(seconds)));

    Some(Parsed {
        provider_reset_at,
        retry_after_at,
        retry_after_seconds,
        kind,
        header_names,
    })
}

/// Applies reset-source and kind precedence for one usage-limit turn.
pub(super) fn merge(
    gateway: Option<&Parsed>,
    now: i64,
    harness_reset: Option<i64>,
    harness_kind: Option<UsageLimitKind>,
) -> (Option<i64>, UsageLimitKind, bool) {
    let harness_reset = harness_reset
        .map(normalize_epoch)
        .filter(|at| is_future_reset(*at, now));
    let gateway_reset = gateway
        .and_then(|parsed| parsed.provider_reset_at)
        .filter(|at| is_future_reset(*at, now));
    let retry_after = gateway
        .and_then(|parsed| parsed.retry_after_at)
        .filter(|at| is_future_reset(*at, now));
    let reset_at = gateway_reset.or(harness_reset).or(retry_after);

    let gateway_kind = gateway.map_or(UsageLimitKind::Unknown, |parsed| parsed.kind);
    let account =
        gateway_kind == UsageLimitKind::Account || harness_kind == Some(UsageLimitKind::Account);
    let rate = gateway_kind == UsageLimitKind::Rate || harness_kind == Some(UsageLimitKind::Rate);
    let kind = if account {
        UsageLimitKind::Account
    } else if rate {
        UsageLimitKind::Rate
    } else {
        UsageLimitKind::Unknown
    };
    let reset_at = reset_at.filter(|&at| {
        kind != UsageLimitKind::Unknown || at <= now.saturating_add(UNNAMED_RESET_TRUST_SECONDS)
    });

    let short_rate_retry_after = kind == UsageLimitKind::Rate
        && gateway_reset.is_none()
        && harness_reset.is_none()
        && retry_after.is_some()
        && gateway
            .and_then(|parsed| parsed.retry_after_seconds)
            .is_some_and(|seconds| (1..=60).contains(&seconds));

    (reset_at, kind, short_rate_retry_after)
}

fn header_values<'a>(
    headers: &'a [(&'a str, &'a str)],
    name: &'a str,
) -> impl Iterator<Item = &'a str> + 'a {
    headers
        .iter()
        .filter(move |(header, _)| header.eq_ignore_ascii_case(name))
        .map(|(_, value)| *value)
}

fn starts_with_ignore_ascii_case(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

fn normalize_future_epoch(value: &str, now: i64) -> Option<i64> {
    let value = value.trim().parse::<i64>().ok()?;
    let at = normalize_epoch(value);
    is_future_reset(at, now).then_some(at)
}

fn normalize_epoch(value: i64) -> i64 {
    if value < 10_000_000_000 {
        value
    } else {
        value / 1000
    }
}

fn is_future_reset(at: i64, now: i64) -> bool {
    at > now && at <= now.saturating_add(MAX_RESET_AHEAD_SECONDS)
}

fn relative_reset(value: &str, now: i64) -> Option<i64> {
    let seconds = value.trim().parse::<i64>().ok()?;
    if seconds <= 0 || seconds > MAX_RESET_AHEAD_SECONDS {
        return None;
    }
    let at = now.checked_add(seconds)?;
    is_future_reset(at, now).then_some(at)
}

fn parse_retry_after(value: &str, now: i64) -> Option<(i64, i64)> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<i64>() {
        if seconds <= 0 || seconds > MAX_RESET_AHEAD_SECONDS {
            return None;
        }
        let at = now.checked_add(seconds)?;
        return is_future_reset(at, now).then_some((at, seconds));
    }
    let at = parse_imf_fixdate(value)?;
    let seconds = at.checked_sub(now)?;
    is_future_reset(at, now).then_some((at, seconds))
}

/// Parses the IMF-fixdate form required for HTTP `Retry-After` dates.
fn parse_imf_fixdate(value: &str) -> Option<i64> {
    if value.len() != 29 || !value.ends_with(" GMT") {
        return None;
    }
    jiff::fmt::rfc2822::parse(value)
        .ok()
        .map(|datetime| datetime.timestamp().as_second())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_700_000_000;

    fn evaluate(
        headers: &[(&str, &str)],
        harness_reset: Option<i64>,
        harness_kind: Option<UsageLimitKind>,
    ) -> (Option<i64>, UsageLimitKind, bool) {
        let parsed = parse(429, headers.iter().copied(), NOW);
        merge(parsed.as_ref(), NOW, harness_reset, harness_kind)
    }

    #[test]
    fn gateway_reset_sources_and_kind_follow_their_evidence() {
        let cases = [
            (
                "latest rejected Anthropic window reset",
                vec![
                    ("anthropic-ratelimit-unified-status", "rejected"),
                    ("anthropic-ratelimit-unified-reset", "1700000060"),
                    ("anthropic-ratelimit-unified-5h-status", "rejected"),
                    ("anthropic-ratelimit-unified-5h-reset", "1700000120"),
                    ("anthropic-ratelimit-unified-7d-status", "allowed"),
                    ("anthropic-ratelimit-unified-7d-reset", "1700000180"),
                ],
                None,
                None,
                (Some(1_700_000_120), UsageLimitKind::Account, false),
            ),
            (
                "Retry-After delta alone does not establish kind",
                vec![("retry-after", "30")],
                None,
                None,
                (Some(1_700_000_030), UsageLimitKind::Unknown, false),
            ),
            (
                "unknown limit keeps a reset just under two hours",
                vec![("retry-after", "7199")],
                None,
                None,
                (Some(NOW + 7199), UsageLimitKind::Unknown, false),
            ),
            (
                "account limit keeps a three-day reset",
                vec![
                    ("anthropic-ratelimit-unified-status", "rejected"),
                    ("anthropic-ratelimit-unified-reset", "1700259200"),
                ],
                None,
                None,
                (Some(NOW + 259_200), UsageLimitKind::Account, false),
            ),
            (
                "harness reset follows gateway header precedence",
                vec![],
                Some(1_700_000_060),
                Some(UsageLimitKind::Account),
                (Some(1_700_000_060), UsageLimitKind::Account, false),
            ),
            (
                "harness reset beats generic Retry-After",
                vec![("retry-after", "30")],
                Some(1_700_000_060),
                Some(UsageLimitKind::Account),
                (Some(1_700_000_060), UsageLimitKind::Account, false),
            ),
            (
                "Anthropic rate headers establish rate kind",
                vec![("anthropic-ratelimit-requests-limit", "100")],
                None,
                None,
                (None, UsageLimitKind::Rate, false),
            ),
            (
                "Retry-After delta with harness rate evidence",
                vec![("retry-after", "30")],
                None,
                Some(UsageLimitKind::Rate),
                (Some(1_700_000_030), UsageLimitKind::Rate, true),
            ),
            (
                "Retry-After IMF-fixdate",
                vec![("retry-after", "Tue, 14 Nov 2023 22:14:20 GMT")],
                None,
                None,
                (Some(1_700_000_060), UsageLimitKind::Unknown, false),
            ),
            (
                "bare 429 has no positive evidence",
                vec![],
                None,
                None,
                (None, UsageLimitKind::Unknown, false),
            ),
            (
                "latest exhausted Codex window reset",
                vec![
                    ("x-codex-primary-used-percent", "100"),
                    ("x-codex-primary-reset-after-seconds", "90"),
                    ("x-codex-secondary-used-percent", "100"),
                    ("x-codex-secondary-reset-at", "1700000300000"),
                ],
                None,
                None,
                (Some(1_700_000_300), UsageLimitKind::Account, false),
            ),
            (
                "gateway reset beats harness reset",
                vec![
                    ("anthropic-ratelimit-unified-status", "rejected"),
                    ("anthropic-ratelimit-unified-reset", "1700000120"),
                ],
                Some(1_700_030_000),
                Some(UsageLimitKind::Account),
                (Some(1_700_000_120), UsageLimitKind::Account, false),
            ),
            (
                "account evidence wins conflicting rate evidence",
                vec![
                    ("anthropic-ratelimit-unified-status", "rejected"),
                    ("anthropic-ratelimit-unified-reset", "1700000120"),
                    ("anthropic-ratelimit-requests-limit", "10"),
                ],
                None,
                Some(UsageLimitKind::Rate),
                (Some(1_700_000_120), UsageLimitKind::Account, false),
            ),
            (
                "stale and over-eight-day resets are ignored",
                vec![
                    ("anthropic-ratelimit-unified-status", "rejected"),
                    ("anthropic-ratelimit-unified-reset", "1699999999"),
                    ("anthropic-ratelimit-unified-5h-status", "rejected"),
                    ("anthropic-ratelimit-unified-5h-reset", "1700691201"),
                ],
                None,
                None,
                (None, UsageLimitKind::Account, false),
            ),
            (
                "unknown limit discards a three-day retry delay",
                vec![("retry-after", "259200")],
                None,
                None,
                (None, UsageLimitKind::Unknown, false),
            ),
        ];

        for (case, headers, harness_reset, harness_kind, expected) in cases {
            assert_eq!(
                evaluate(&headers, harness_reset, harness_kind),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn unknown_reset_boundary_is_strict() {
        assert_eq!(
            evaluate(&[("retry-after", "7200")], None, None),
            (Some(NOW + 7_200), UsageLimitKind::Unknown, false)
        );
        assert_eq!(
            evaluate(&[("retry-after", "7201")], None, None),
            (None, UsageLimitKind::Unknown, false)
        );
    }

    #[test]
    fn unknown_kind_discards_the_selected_harness_reset() {
        assert_eq!(
            evaluate(&[("retry-after", "30")], Some(NOW + 259_200), None),
            (None, UsageLimitKind::Unknown, false)
        );
    }

    #[test]
    fn only_rejected_windows_contribute_resets_and_non_turn_statuses_are_ignored() {
        let headers = [
            ("anthropic-ratelimit-unified-status", "allowed"),
            ("anthropic-ratelimit-unified-reset", "1700000060"),
            ("anthropic-ratelimit-unified-5h-status", "rejected"),
            ("anthropic-ratelimit-unified-5h-reset", "1700000120000"),
        ];
        let parsed = parse(429, headers.iter().copied(), NOW).expect("429 capture");
        assert_eq!(
            merge(Some(&parsed), NOW, None, None),
            (Some(1_700_000_120), UsageLimitKind::Account, false)
        );
        assert!(parse(200, headers.iter().copied(), NOW).is_none());
    }

    #[test]
    fn captured_resets_that_expire_before_merge_keep_their_kind_only() {
        let account = parse(
            429,
            [
                ("anthropic-ratelimit-unified-status", "rejected"),
                ("anthropic-ratelimit-unified-reset", "1700000005"),
            ],
            NOW,
        )
        .expect("429 capture");
        assert_eq!(
            merge(Some(&account), NOW + 5, None, None),
            (None, UsageLimitKind::Account, false)
        );

        let rate = parse(429, [("retry-after", "30")], NOW).expect("429 capture");
        assert_eq!(
            merge(Some(&rate), NOW + 31, None, Some(UsageLimitKind::Rate)),
            (None, UsageLimitKind::Rate, false)
        );
    }
}
