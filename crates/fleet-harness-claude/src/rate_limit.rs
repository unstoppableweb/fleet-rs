//! Plain words for Claude's `rate_limit_event`.
//!
//! The event carries machine values (`status: "allowed_warning"`,
//! `rateLimitType: "seven_day"`, an epoch `resetsAt`, a 0..1 `utilization`;
//! see the SDK's `SDKRateLimitInfo`). The human copy is made here, where the
//! vocabulary is known, so the daemon, the GUI and the CLI all show the same
//! sentence and none of them has to learn Claude's statuses.
//!
//! Unknown statuses and windows (a newer CLI) still read as a sentence.

use fleet_core::event::{LimitNotice, Severity};
use fleet_core::model::UsageLimitKind;

use crate::wire::ResultMsg;
use std::fmt::Write as _;

use serde_json::Value;

/// What a `rate_limit_event` says to the user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RateLimitCopy {
    /// How loudly: `Warning` for an approaching limit, `Error` for a limit
    /// that stopped the request.
    pub(crate) severity: Severity,
    /// One line of plain words.
    pub(crate) text: String,
}

/// The copy for a `rate_limit_info` object, or `None` when nothing is wrong
/// (`status` is `allowed` or absent). `now` is the current Unix time in
/// seconds, to say how long until the window resets.
pub(crate) fn describe(info: &Value, now: i64) -> Option<RateLimitCopy> {
    let status = info.get("status").and_then(Value::as_str)?;
    if status == "allowed" {
        return None;
    }
    let window = info
        .get("rateLimitType")
        .and_then(Value::as_str)
        .map_or("usage limit", window_name);
    let (severity, mut text) = match status {
        "allowed_warning" => {
            let mut text = format!("Approaching your {window}");
            if let Some(percent) = info
                .get("utilization")
                .and_then(Value::as_f64)
                .and_then(percent)
            {
                let _ = write!(text, " ({percent}% used)");
            }
            (Severity::Warning, text)
        }
        "rejected" => (Severity::Error, format!("You have reached your {window}")),
        // A status from a newer CLI: say so rather than guess its meaning.
        other => (
            Severity::Warning,
            format!("Usage limit status: {}", other.replace('_', " ")),
        ),
    };
    if let Some(reset) = info
        .get("resetsAt")
        .and_then(Value::as_i64)
        .and_then(|at| until(at, now))
    {
        let _ = write!(text, ". Resets {reset}");
    }
    Some(RateLimitCopy { severity, text })
}

/// The structured half of `rate_limit_info`, for the daemon's usage banners:
/// the window, how far along it is and when it resets. `None` when the event
/// has no status. A rejection is 100 percent, whatever `utilization` says.
pub(crate) fn limit(info: &Value) -> Option<LimitNotice> {
    let status = info.get("status").and_then(Value::as_str)?;
    let percent = if status == "rejected" {
        Some(100)
    } else {
        info.get("utilization")
            .and_then(Value::as_f64)
            .and_then(percent)
    };
    Some(LimitNotice {
        window: info
            .get("rateLimitType")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        percent,
        resets_at: info.get("resetsAt").and_then(Value::as_i64),
        change: None,
        kind: (status == "rejected").then_some(UsageLimitKind::Account),
    })
}

/// A failed turn's `result` that is a usage or rate limit, as the
/// `rate_limited` notice a rejected `rate_limit_event` would have been: the
/// copy and the limit (100 percent). The CLI's `usage limit reached|<epoch>`
/// text names when the window resets; an HTTP 429 alone does not. `None` for
/// anything else, and for an authentication failure even when it carries 429
/// (Claude attaches 429 to an expired login, which is an auth error, not a
/// limit: nothing would come of waiting).
pub(crate) fn from_result(r: &ResultMsg, now: i64) -> Option<(String, LimitNotice)> {
    if !r.is_error {
        return None;
    }
    let text = if r.errors.is_empty() {
        r.result.clone().unwrap_or_default()
    } else {
        r.errors.join("; ")
    };
    if is_auth_failure(&text) {
        return None;
    }
    let limit = |window: &str, resets_at, kind| LimitNotice {
        window: window.into(),
        percent: Some(100),
        resets_at,
        change: None,
        kind,
    };
    if let Some(at) = usage_limit_reset(&text) {
        let mut copy = "You have reached your usage limit".to_owned();
        if let Some(reset) = until(at, now) {
            let _ = write!(copy, ". Resets {reset}");
        }
        return Some((
            copy,
            limit("usage", Some(at), Some(UsageLimitKind::Account)),
        ));
    }
    (r.api_error_status.as_ref().and_then(Value::as_u64) == Some(429)).then(|| {
        (
            "Claude's API is limiting requests (429)".to_owned(),
            limit("rate_limit", None, None),
        )
    })
}

/// Whether a result's text is an authentication failure: an expired or
/// invalid login or key, whatever HTTP status it came with.
pub(crate) fn is_auth_failure(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    text.starts_with("failed to authenticate")
        || [
            "oauth token has expired",
            "authentication_error",
            "invalid api key",
            "/login",
        ]
        .iter()
        .any(|needle| text.contains(needle))
}

/// The reset epoch (Unix seconds) of the CLI's `... usage limit
/// reached|<epoch>` text.
fn usage_limit_reset(text: &str) -> Option<i64> {
    const MARK: &str = "usage limit reached|";
    let at = text.to_ascii_lowercase().find(MARK)? + MARK.len();
    let digits: String = text[at..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// The window as it follows "your": `seven_day` is the weekly limit.
fn window_name(kind: &str) -> &str {
    match kind {
        "five_hour" => "5-hour usage limit",
        "seven_day" => "weekly usage limit",
        "seven_day_opus" => "weekly Opus usage limit",
        "seven_day_sonnet" => "weekly Sonnet usage limit",
        "seven_day_overage_included" => "weekly usage limit (overage included)",
        "overage" => "overage limit",
        _ => "usage limit",
    }
}

/// A 0..1 fraction as a whole percent, when it is one.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a rounded value in 0..=100"
)]
fn percent(fraction: f64) -> Option<u8> {
    (0.0..=1.0)
        .contains(&fraction)
        .then(|| (fraction * 100.0).round() as u8)
}

/// "in 3 days", "in 2 hours", "in 40 minutes", "soon"; `None` when `at` is
/// not after `now` by a sane margin (a stale or garbage timestamp says nothing).
fn until(at: i64, now: i64) -> Option<String> {
    const MINUTE: i64 = 60;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;
    let left = at.checked_sub(now)?;
    let plural = |n: i64, unit: &str| format!("in {n} {unit}{}", if n == 1 { "" } else { "s" });
    match left {
        ..=0 => None,
        1..MINUTE => Some("soon".to_owned()),
        MINUTE..HOUR => Some(plural(left / MINUTE, "minute")),
        HOUR..DAY => Some(plural((left + HOUR / 2) / HOUR, "hour")),
        _ => Some(plural((left + DAY / 2) / DAY, "day")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const NOW: i64 = 1_700_000_000;

    fn copy(info: &Value) -> RateLimitCopy {
        describe(info, NOW).expect("a notice")
    }

    #[test]
    fn a_warning_names_the_window_in_plain_words() {
        let c = copy(&json!({"status": "allowed_warning", "rateLimitType": "seven_day"}));
        assert_eq!(c.severity, Severity::Warning);
        assert_eq!(c.text, "Approaching your weekly usage limit");
    }

    #[test]
    fn utilization_and_reset_are_included_when_the_event_has_them() {
        let c = copy(&json!({
            "status": "allowed_warning",
            "rateLimitType": "five_hour",
            "utilization": 0.91,
            "resetsAt": NOW + 2 * 3600 + 120,
        }));
        assert_eq!(
            c.text,
            "Approaching your 5-hour usage limit (91% used). Resets in 2 hours"
        );
    }

    #[test]
    fn a_rejection_is_an_error_that_says_the_limit_was_reached() {
        let c = copy(&json!({
            "status": "rejected",
            "rateLimitType": "seven_day_opus",
            "resetsAt": NOW + 3 * 86_400,
        }));
        assert_eq!(c.severity, Severity::Error);
        assert_eq!(
            c.text,
            "You have reached your weekly Opus usage limit. Resets in 3 days"
        );
    }

    #[test]
    fn every_known_window_has_a_name() {
        for (kind, name) in [
            ("five_hour", "5-hour usage limit"),
            ("seven_day", "weekly usage limit"),
            ("seven_day_opus", "weekly Opus usage limit"),
            ("seven_day_sonnet", "weekly Sonnet usage limit"),
            (
                "seven_day_overage_included",
                "weekly usage limit (overage included)",
            ),
            ("overage", "overage limit"),
        ] {
            let c = copy(&json!({"status": "rejected", "rateLimitType": kind}));
            assert_eq!(c.text, format!("You have reached your {name}"), "{kind}");
        }
    }

    #[test]
    fn unknown_values_fall_back_to_a_sentence() {
        let c = copy(&json!({"status": "allowed_warning", "rateLimitType": "quarter_hour"}));
        assert_eq!(c.text, "Approaching your usage limit");
        let c = copy(&json!({"status": "allowed_warning"}));
        assert_eq!(c.text, "Approaching your usage limit");
        let c = copy(&json!({"status": "throttled_hard", "rateLimitType": "seven_day"}));
        assert_eq!(c.severity, Severity::Warning);
        assert_eq!(c.text, "Usage limit status: throttled hard");
    }

    #[test]
    fn allowed_or_missing_status_says_nothing() {
        assert_eq!(describe(&json!({"status": "allowed"}), NOW), None);
        assert_eq!(describe(&json!({}), NOW), None);
        assert_eq!(describe(&Value::Null, NOW), None);
    }

    #[test]
    fn odd_utilization_and_reset_values_are_left_out() {
        let c = copy(&json!({
            "status": "allowed_warning",
            "rateLimitType": "seven_day",
            "utilization": 91,
            "resetsAt": NOW - 5,
        }));
        assert_eq!(c.text, "Approaching your weekly usage limit");
        let c = copy(&json!({
            "status": "allowed_warning",
            "utilization": "high",
            "resetsAt": i64::MIN,
        }));
        assert_eq!(c.text, "Approaching your usage limit");
    }

    #[test]
    fn the_structured_limit_carries_the_window_usage_and_reset() {
        let l = limit(&json!({
            "status": "allowed_warning",
            "rateLimitType": "seven_day",
            "utilization": 0.813,
            "resetsAt": NOW + 5,
        }))
        .expect("a limit");
        assert_eq!(
            l,
            LimitNotice {
                window: "seven_day".into(),
                percent: Some(81),
                resets_at: Some(NOW + 5),
                change: None,
                kind: None,
            }
        );
        // A rejection is the whole window, whatever the usage says.
        let rejected = limit(&json!({
            "status": "rejected",
            "rateLimitType": "five_hour",
            "utilization": 0.4,
        }));
        assert_eq!(rejected.and_then(|l| l.percent), Some(100));
        // An allowed event with no usage names only its window.
        let allowed = limit(&json!({"status": "allowed", "rateLimitType": "seven_day"}));
        assert_eq!(
            allowed,
            Some(LimitNotice {
                window: "seven_day".into(),
                percent: None,
                resets_at: None,
                change: None,
                kind: None,
            })
        );
        // A missing window is empty; a missing status is no limit at all.
        assert_eq!(
            limit(&json!({"status": "allowed_warning"})).map(|l| l.window),
            Some("".into())
        );
        assert_eq!(limit(&json!({"rateLimitType": "seven_day"})), None);
        // A utilization that is not a fraction is left out.
        assert_eq!(
            limit(&json!({"status": "allowed_warning", "utilization": 91})).and_then(|l| l.percent),
            None
        );
    }

    #[test]
    fn reset_distances_round_to_one_unit() {
        assert_eq!(until(NOW + 30, NOW).as_deref(), Some("soon"));
        assert_eq!(until(NOW + 60, NOW).as_deref(), Some("in 1 minute"));
        assert_eq!(until(NOW + 40 * 60, NOW).as_deref(), Some("in 40 minutes"));
        assert_eq!(until(NOW + 3600, NOW).as_deref(), Some("in 1 hour"));
        assert_eq!(until(NOW + 86_400, NOW).as_deref(), Some("in 1 day"));
        assert_eq!(until(NOW, NOW), None);
    }
}
