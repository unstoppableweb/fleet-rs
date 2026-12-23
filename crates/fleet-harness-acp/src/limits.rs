//! Usage-limit stops of an agent that reports them as error text
//! ([`AcpAgentConfig::limit_stops`](crate::agents::AcpAgentConfig::limit_stops),
//! the `agy` profile).
//!
//! Native `agy` can send a standalone individual quota warning instead of
//! an error. Only `standalone_quota` handles that exact message. The rules
//! below apply to structured `session/prompt` errors (message and `data`),
//! which contain a Go rendering of the upstream error:
//!
//! - It is a limit only with positive evidence: an HTTP 429 or a quota status
//!   in the text. Anything else (a refusal, a 404, an expired sign-in) is not.
//! - The kind: `account` for an exhausted quota (`QUOTA_EXHAUSTED`,
//!   "Individual quota reached"), `rate` for a request rate limit
//!   (`RATE_LIMIT_EXCEEDED`, `CLIProxyAPI`'s `model_cooldown`). A bare 429 or
//!   `RESOURCE_EXHAUSTED` says neither (agy#1684 shows one with no quota
//!   problem), so its kind stays unknown.
//! - The reset: the first source present, quota sources before retry hints
//!   (see [`reset_at`]). None found: unknown.

use fleet_core::event::LimitNotice;
use fleet_core::model::UsageLimitKind;

/// A reset further ahead is no reset (the daemon's bound for every reset
/// source, ARCHITECTURE "usage limits").
const MAX_RESET_AHEAD_SECONDS: i64 = 8 * 24 * 60 * 60;

/// How an error states its own HTTP status, before any body it quotes.
const STATUS_FORMS: [&str; 5] = ["Error ", "(code ", "HTTP ", "\"code\":", "\"code\": "];

/// Status names that mark a limit when the error states no status code.
const LIMIT_STATUSES: [&str; 5] = [
    "RESOURCE_EXHAUSTED",
    "QUOTA_EXHAUSTED",
    "RATE_LIMIT_EXCEEDED",
    "model_cooldown",
    "Individual quota reached",
];

/// The error's own status code: the earliest stated one (`Error 404, …`,
/// `NOT_FOUND (code 404): …`, `HTTP 429`, `"code": 429`). A code later in
/// the text belongs to a body or message the error quotes.
fn own_status(text: &str) -> Option<u16> {
    STATUS_FORMS
        .iter()
        .flat_map(|form| {
            text.match_indices(form)
                .map(move |(at, _)| (at, at + form.len()))
        })
        .filter_map(|(at, start)| {
            let rest = &text[start..];
            let code = rest.get(..3)?;
            let after = rest[3..].chars().next();
            (code.bytes().all(|b| b.is_ascii_digit()) && !after.is_some_and(|c| c.is_ascii_digit()))
                .then(|| (at, code.parse().ok()))
        })
        .min_by_key(|(at, _)| *at)
        .and_then(|(_, code)| code)
}

/// The limit an error text reports, at 100 percent, or `None` when the text
/// is not a limit. `now` is the current Unix time in seconds. The error's own
/// status decides: 429 is a limit, any other code is not (whatever 429 the
/// text quotes); with no code, a limit status name is.
#[cfg(test)]
fn classify(text: &str, now: i64) -> Option<LimitNotice> {
    classify_error(text, None, now)
}

/// The limit a `session/prompt` error reports, or `None`. The structured
/// outer status of `data` decides first (a top-level `code` or `status`,
/// else `error.code` or `error.status`), also when `data` is a string that
/// holds JSON, so a code nested deeper (a quoted body) never outranks it.
/// Without one, only the agent's own text formats are read: the message, or
/// string `data`. The kind and the reset come from the whole error.
pub(crate) fn classify_error(
    message: &str,
    data: Option<&serde_json::Value>,
    now: i64,
) -> Option<LimitNotice> {
    let string_data = data.and_then(serde_json::Value::as_str);
    // A JSON object in a string is structured data, read like object data:
    // only its outer status counts, never a code nested in it.
    let decoded = string_data
        .and_then(|d| serde_json::from_str::<serde_json::Value>(d).ok())
        .filter(serde_json::Value::is_object);
    let text_data = string_data.filter(|_| decoded.is_none());
    let status = data
        .and_then(structured_status)
        .or_else(|| decoded.as_ref().and_then(structured_status))
        .or_else(|| own_status(message))
        .or_else(|| text_data.and_then(own_status));
    let limit = match status {
        Some(code) => code == 429,
        None => LIMIT_STATUSES
            .iter()
            .any(|m| message.contains(m) || text_data.is_some_and(|d| d.contains(m))),
    };
    if !limit {
        return None;
    }
    let text = match data {
        Some(serde_json::Value::String(d)) => format!("{message} {d}"),
        Some(d) => format!("{message} {d}"),
        None => message.to_owned(),
    };
    Some(notice(&text, now))
}

/// The structured status of error `data`: a top-level HTTP-like `code` or
/// `status`, else that of an `error` object.
fn structured_status(data: &serde_json::Value) -> Option<u16> {
    let status = |object: &serde_json::Map<String, serde_json::Value>| {
        ["code", "status"].iter().find_map(|field| {
            let code = u16::try_from(object.get(*field)?.as_u64()?).ok()?;
            (100..600).contains(&code).then_some(code)
        })
    };
    let object = data.as_object()?;
    status(object).or_else(|| status(object.get("error")?.as_object()?))
}

pub(crate) fn standalone_quota(text: &str, now: i64) -> Option<LimitNotice> {
    fn component(digits: &str) -> Option<u8> {
        if (digits.len() > 1 && digits.starts_with('0'))
            || !digits.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        digits.parse().ok()
    }

    let duration = text
        .strip_prefix(
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your \
             limits. Resets in ",
        )?
        .strip_suffix("s.\n")?;
    let (hours, rest) = duration.split_once('h')?;
    let (minutes, seconds) = rest.split_once('m')?;
    if component(hours)? == 0 || component(minutes)? >= 60 || component(seconds)? >= 60 {
        return None;
    }
    let limit = notice(text, now);
    limit.resets_at?;
    Some(limit)
}

/// The `rate_limited` notice of a limit error `text`.
fn notice(text: &str, now: i64) -> LimitNotice {
    let kind = if text.contains("QUOTA_EXHAUSTED") || text.contains("Individual quota reached") {
        Some(UsageLimitKind::Account)
    } else if text.contains("RATE_LIMIT_EXCEEDED") || text.contains("model_cooldown") {
        Some(UsageLimitKind::Rate)
    } else {
        None
    };
    LimitNotice {
        window: if kind == Some(UsageLimitKind::Account) {
            "usage"
        } else {
            "rate_limit"
        }
        .into(),
        percent: Some(100),
        resets_at: reset_at(text, now),
        change: None,
        kind,
    }
}

/// The notice text for a limit stop.
pub(crate) fn describe(limit: &LimitNotice) -> &'static str {
    match limit.kind {
        Some(UsageLimitKind::Account) => "The agent's account reached its usage limit",
        Some(UsageLimitKind::Rate) => "The agent's model API is limiting requests",
        _ => "The agent stopped on a usage or rate limit (429)",
    }
}

/// When the limit resets, in Unix seconds. Sources, first present and in the
/// future wins (an expired timestamp falls through to the next source):
/// Google's `quotaResetTimeStamp` and `quotaResetDelay` (`ErrorInfo`
/// metadata), `CLIProxyAPI`'s `reset_seconds` and `reset_time` (a duration, or
/// a timestamp), `agy`'s "Resets in <duration>", then Google's `retryDelay`
/// (`RetryInfo`, a rate-limit hint).
fn reset_at(text: &str, now: i64) -> Option<i64> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a float cast saturates; checked_add bounds the sum"
    )]
    let after_secs = |secs: f64| now.checked_add(secs.ceil() as i64);
    // Each candidate is checked before it is chosen: a past reset, or one
    // past the horizon every reset source has, falls through to the next.
    let usable =
        |at: i64| (at > now && at <= now.saturating_add(MAX_RESET_AHEAD_SECONDS)).then_some(at);
    let after = |secs: f64| after_secs(secs).and_then(usable);
    value_after(text, "quotaResetTimeStamp")
        .and_then(timestamp)
        .and_then(usable)
        .or_else(|| {
            value_after(text, "quotaResetDelay")
                .and_then(duration)
                .and_then(after)
        })
        .or_else(|| {
            value_after(text, "reset_seconds")
                .and_then(|v| v.parse::<f64>().ok())
                .filter(|s| *s > 0.0)
                .and_then(after)
        })
        .or_else(|| {
            value_after(text, "reset_time").and_then(|v| {
                duration(v)
                    .and_then(after)
                    .or_else(|| timestamp(v).and_then(usable))
            })
        })
        .or_else(|| {
            value_after(text, "Resets in")
                .and_then(duration)
                .and_then(after)
        })
        .or_else(|| {
            value_after(text, "retryDelay")
                .and_then(duration)
                .and_then(after)
        })
}

/// The value after the first `key` in `text`, in Go map (`key:value`), JSON
/// (`"key": "value"`) or prose (`key value`) form.
fn value_after<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let rest = &text[text.find(key)? + key.len()..];
    let rest = rest.trim_start_matches(['"', '\'', ':', '=', ' ']);
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '"' | ',' | ']' | '}' | ')'))
        .unwrap_or(rest.len());
    let value = rest[..end].trim_end_matches('.');
    (!value.is_empty()).then_some(value)
}

/// An RFC 3339 timestamp as Unix seconds.
fn timestamp(value: &str) -> Option<i64> {
    value
        .parse::<jiff::Timestamp>()
        .ok()
        .map(jiff::Timestamp::as_second)
}

/// A Go duration (`1h57m9s`, `42s`, `1.5s`, `300ms`) in seconds; `None` when
/// it does not parse or is not positive.
fn duration(value: &str) -> Option<f64> {
    let mut total = 0.0;
    let mut rest = value;
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let amount: f64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let (unit, scale) = [
            ("ns", 1e-9),
            ("us", 1e-6),
            ("µs", 1e-6),
            ("μs", 1e-6),
            ("ms", 1e-3),
            ("s", 1.0),
            ("m", 60.0),
            ("h", 3600.0),
        ]
        .into_iter()
        .find(|(unit, _)| rest.starts_with(unit))?;
        total += amount * scale;
        rest = &rest[unit.len()..];
    }
    (total > 0.0).then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    /// `(source, text, (window, kind, resets_at))`.
    type Row<'a> = (
        &'a str,
        &'a str,
        Option<(&'a str, Option<UsageLimitKind>, Option<i64>)>,
    );

    /// `(window, kind, resets_at)` of a classified text.
    fn read(text: &str) -> Option<(String, Option<UsageLimitKind>, Option<i64>)> {
        classify(text, NOW).map(|l| (l.window.to_string(), l.kind, l.resets_at))
    }

    /// Real `agy` limit texts, scrubbed (ids, trace ids and account data
    /// removed). Each row names its source.
    #[test]
    fn real_limit_shapes() {
        use UsageLimitKind::{Account, Rate};
        let rows: [Row<'_>; 9] = [
            (
                // agy#1684 (agy 1.5.13, ACP wire): the whole message chunk.
                "agy#1684 chunk",
                "\n⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).\n",
                Some(("rate_limit", None, None)),
            ),
            (
                // agy#1660 and agy#1018 (Google account): the executor error.
                "agy#1660 individual quota",
                "agent executor error: generating and executing: RESOURCE_EXHAUSTED (code 429): \
                 Individual quota reached. Please upgrade your subscription to increase your \
                 limits. Resets in 1h57m9s.",
                Some(("usage", Some(Account), Some(NOW + 7029))),
            ),
            (
                // T3 Code AntigravityTurnOutcome.test.ts QUOTA_ERROR (agy
                // 1.4.5 against a Gemini endpoint): the timestamp does not
                // parse, so the quota delay wins over the retry delay.
                "t3code QUOTA_ERROR",
                "agent executor error: Error 429, Message: Quota exhausted for test model., \
                 Status: RESOURCE_EXHAUSTED, Details: [map[@type:type.googleapis.com/google.rpc.\
                 RetryInfo retryDelay:42s] map[@type:type.googleapis.com/google.rpc.ErrorInfo \
                 domain:googleapis.com metadata:map[quotaResetDelay:3600s \
                 quotaResetTimeStamp:soon] reason:QUOTA_EXHAUSTED]]",
                Some(("usage", Some(Account), Some(NOW + 3600))),
            ),
            (
                // T3 Code RATE_LIMIT_ERROR.
                "t3code RATE_LIMIT_ERROR",
                "agent executor error: Error 429, Message: Resource has been exhausted (e.g. check \
                 quota)., Status: RESOURCE_EXHAUSTED, Details: [map[@type:type.googleapis.com/\
                 google.rpc.ErrorInfo domain:cloudcode-pa.googleapis.com \
                 reason:RATE_LIMIT_EXCEEDED] map[@type:type.googleapis.com/google.rpc.RetryInfo \
                 retryDelay:42s]]",
                Some(("rate_limit", Some(Rate), Some(NOW + 42))),
            ),
            (
                // A parsed quotaResetTimeStamp beats every delay.
                "quota timestamp",
                "Error 429, Status: RESOURCE_EXHAUSTED, Details: [map[metadata:map[\
                 quotaResetDelay:3600s quotaResetTimeStamp:2027-01-15T10:00:00Z] \
                 reason:QUOTA_EXHAUSTED]]",
                Some(("usage", Some(Account), Some(NOW + 7200))),
            ),
            (
                // Live P9: a CLIProxyAPI-shaped 429 body (the fields of
                // cpa@f5c5681a sdk/cliproxy/auth/selector.go:157-196) inside
                // agy's end_turn text.
                "P9 CPA model_cooldown",
                "⚠ agent executor error: generating and executing: Error 429, Message: \
                 {\"error\":{\"code\":\"model_cooldown\",\"reset_time\":\"59m58s\",\
                 \"reset_seconds\":3598}}",
                Some(("rate_limit", Some(Rate), Some(NOW + 3598))),
            ),
            (
                // CLIProxyAPI without reset_seconds: reset_time is a duration.
                "CPA reset_time",
                "Error 429, Message: {\"error\":{\"code\":\"model_cooldown\",\"reset_time\":\"1h0m0s\"}}",
                Some(("rate_limit", Some(Rate), Some(NOW + 3600))),
            ),
            (
                // A bare 429: a limit of unknown kind and reset.
                "bare 429",
                "⚠ agent executor error: generating and executing: Error 429, Message: Too Many Requests",
                Some(("rate_limit", None, None)),
            ),
            (
                // agy#1485 Case A: a 404 is not a limit.
                "agy#1485 404",
                "\n⚠ NOT_FOUND (code 404): Requested entity was not found.\n",
                None,
            ),
        ];
        for (source, text, want) in rows {
            let want = want.map(|(w, k, r)| (w.to_owned(), k, r));
            assert_eq!(read(text), want, "{source}");
        }
    }

    #[test]
    fn not_limits() {
        for text in [
            // T3 Code QUOTED_NOTICE: the model quoting a quota notice.
            "Usage Limit Reached\n\nYou have reached your current quota for this period.",
            "the agent refused to continue",
            "Agent execution terminated due to error.",
            "Error 400, Message: Request contains an invalid argument., Status: INVALID_ARGUMENT",
            // A 404 whose text quotes an earlier 429: its own status decides.
            "\n⚠ NOT_FOUND (code 404): Requested entity was not found. Previous \
             attempt: Error 429, Status: RESOURCE_EXHAUSTED reason:QUOTA_EXHAUSTED\n",
            "agent executor error: Error 503, Message: {\"error\":{\"code\":429,\
             \"status\":\"RESOURCE_EXHAUSTED\"}}",
        ] {
            assert_eq!(read(text), None, "{text}");
        }
    }

    #[test]
    fn the_structured_outer_status_outranks_a_nested_code() {
        let read = |data: serde_json::Value| classify_error("upstream failed", Some(&data), NOW);
        // A nested 429 (a quoted body) before or after an outer 404: no limit.
        assert_eq!(
            read(serde_json::json!({"body": {"code": 429}, "code": 404})),
            None
        );
        assert_eq!(
            read(serde_json::json!({"code": 404, "body": {"code": 429}})),
            None
        );
        // An outer 429 with a nested 404, in both orders: a limit.
        assert!(read(serde_json::json!({"body": {"code": 404}, "code": 429})).is_some());
        assert!(read(serde_json::json!({"code": 429, "body": {"code": 404}})).is_some());
        // Google's `error` object is the outer status when there is no other.
        assert!(
            read(serde_json::json!({"error": {"code": 429, "status": "RESOURCE_EXHAUSTED"}}))
                .is_some()
        );
        assert_eq!(
            read(serde_json::json!({"error": {"code": 503}, "body": {"code": 429}})),
            None
        );
        // Object data with no structured status: its JSON text is not read
        // for a status (only the agent's own text formats are).
        assert_eq!(
            read(serde_json::json!({"detail": "Error 429, RESOURCE_EXHAUSTED"})),
            None
        );
        // The agent's own formats still work: the message, or string data.
        assert!(classify_error("RESOURCE_EXHAUSTED (code 429): quota", None, NOW).is_some());
        let text = serde_json::json!(r#"{"error":{"code":429,"reset_seconds":30}}"#);
        assert_eq!(
            classify_error("upstream failed", Some(&text), NOW).and_then(|l| l.resets_at),
            Some(NOW + 30)
        );
        // The same rule when the data is JSON carried in a string.
        let string = |json: &str| read(serde_json::Value::String(json.to_owned()));
        assert_eq!(string(r#"{"body":{"code":429},"code":404}"#), None);
        assert_eq!(
            string(r#"{"error":{"code":503},"body":{"code":429}}"#),
            None
        );
        assert!(string(r#"{"body":{"code":404},"code":429}"#).is_some());
        assert!(string(r#"{"body":{"code":404},"error":{"code":429}}"#).is_some());
        // Only a nested code or status name, no outer status: not a limit.
        assert_eq!(string(r#"{"body":{"code":429}}"#), None);
        assert_eq!(
            string(r#"{"detail":"Error 429, RESOURCE_EXHAUSTED"}"#),
            None
        );
        assert_eq!(string(r#"{"body":{"status":"RESOURCE_EXHAUSTED"}}"#), None);
    }

    #[test]
    fn an_expired_timestamp_falls_through_to_a_delay() {
        let past = "quotaResetTimeStamp:2020-01-01T00:00:00Z";
        let read = |text: &str| classify(text, NOW).and_then(|l| l.resets_at);
        assert_eq!(
            read(&format!("Error 429 [{past} retryDelay:42s]")),
            Some(NOW + 42)
        );
        assert_eq!(
            read(&format!("Error 429 [{past} quotaResetDelay:3600s]")),
            Some(NOW + 3600)
        );
        assert_eq!(
            read(r#"Error 429 {"reset_time":"2020-01-01T00:00:00Z"} retryDelay:5s"#),
            Some(NOW + 5)
        );
        assert_eq!(read(&format!("Error 429 [{past}]")), None);
    }

    #[test]
    fn go_durations() {
        assert_eq!(duration("1h57m9s"), Some(7029.0));
        assert_eq!(duration("300ms"), Some(0.3));
        assert_eq!(duration("1.5s"), Some(1.5));
        assert_eq!(duration("0s"), None);
        assert_eq!(duration("soon"), None);
        assert_eq!(duration("5x"), None);
    }
}
