//! Small text formatters for the detail panel and status bar.
//!
//! A formatter of a time that keeps passing has a `_changes_in` partner: the
//! view asks the [`clock`](crate::clock) to redraw then, and not before.

use std::time::Duration;

use fleet_core::Timestamp;
use fleet_core::background::{BackgroundKind, BackgroundTask};

use crate::clock::until_next_step;

const SECOND_MS: u64 = 1_000;
const MINUTE_MS: u64 = 60 * SECOND_MS;
const HOUR_MS: u64 = 60 * MINUTE_MS;
const DAY_MS: u64 = 24 * HOUR_MS;

/// `1234567` -> `"1,234,567"`.
#[must_use]
pub fn int(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `1 background task`, `3 background tasks`.
#[must_use]
pub fn background_tasks(n: usize) -> String {
    if n == 1 {
        "1 background task".to_owned()
    } else {
        format!("{n} background tasks")
    }
}

/// `3_723_000` ms -> `"1h 02m"`: minutes at most, so it changes once a
/// minute (once an hour past a day), not once a second; [`uptime_changes_in`]
/// says when.
#[must_use]
pub fn uptime(ms: u64) -> String {
    let s = ms / 1000;
    let (d, h, m) = (s / 86_400, s / 3600 % 24, s / 60 % 60);
    if d > 0 {
        format!("{d}d {h:02}h")
    } else if h > 0 {
        format!("{h}h {m:02}m")
    } else if m > 0 {
        format!("{m}m")
    } else {
        "<1m".to_owned()
    }
}

/// How long until [`uptime`] of `ms` next reads differently.
#[must_use]
pub fn uptime_changes_in(ms: u64) -> Duration {
    let step = if ms >= DAY_MS { HOUR_MS } else { MINUTE_MS };
    until_next_step(ms, step)
}

/// `"3s ago"`, `"5m ago"`, ... relative to `now`.
#[must_use]
pub fn ago(then: Timestamp, now: Timestamp) -> String {
    let secs = now.since(then).as_secs();
    match secs {
        0..=1 => "just now".to_owned(),
        2..=59 => format!("{secs}s ago"),
        60..=3599 => format!("{}m ago", secs / 60),
        3600..=86_399 => format!("{}h ago", secs / 3600),
        _ => format!("{}d ago", secs / 86_400),
    }
}

/// How long until [`ago`] of `then` next reads differently, from `now`.
#[must_use]
pub fn ago_changes_in(then: Timestamp, now: Timestamp) -> Duration {
    // A time ahead of `now` reads "just now" until two seconds after it.
    let ahead = u64::try_from(then.as_millis().saturating_sub(now.as_millis())).unwrap_or(0);
    let ms = u64::try_from(now.since(then).as_millis()).unwrap_or(u64::MAX);
    match ms {
        0..2_000 => Duration::from_millis(ahead + 2_000 - ms),
        2_000..MINUTE_MS => until_next_step(ms, SECOND_MS),
        MINUTE_MS..HOUR_MS => until_next_step(ms, MINUTE_MS),
        HOUR_MS..DAY_MS => until_next_step(ms, HOUR_MS),
        _ => until_next_step(ms, DAY_MS),
    }
}

/// `"2026-11-02 14:03:09 UTC"`.
#[must_use]
pub fn utc(ts: Timestamp) -> String {
    let secs = ts.as_millis().div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02} UTC",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    )
}

pub(crate) fn approval_time(at: Timestamp) -> String {
    let minutes = at.as_millis().div_euclid(60_000);
    let (_, month, day) = civil_from_days(minutes.div_euclid(1440));
    let names = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec";
    let index = usize::try_from(month - 1).unwrap_or_default();
    let name = names.split_whitespace().nth(index).unwrap_or_default();
    let clock = minutes.rem_euclid(1440);
    format!("{day} {name} {:02}:{:02} UTC", clock / 60, clock % 60)
}

/// Days since 1970-01-01 -> (year, month, day). Howard Hinnant's algorithm.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// Bytes -> `"1.5 KB"`, `"31 MB"`, `"1.2 GB"`: one decimal below ten of a
/// unit, none from ten up (the daemon's memory is shown to a few percent, see
/// `AppState`'s status readout).
#[must_use]
#[expect(clippy::cast_precision_loss, reason = "display only")]
pub fn bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else if v < 10.0 {
        format!("{v:.1} {}", UNITS[unit])
    } else {
        format!("{v:.0} {}", UNITS[unit])
    }
}

/// Background work as a count per kind and when the oldest started:
/// `"2 shell commands and 1 background agent; the oldest started 14:02"`.
/// Never a task's own description: one can hold a command line with
/// credentials the scrubber does not catch.
#[must_use]
pub fn background_summary(tasks: &[BackgroundTask]) -> String {
    let kinds = [
        (BackgroundKind::Shell, "shell command", "shell commands"),
        (
            BackgroundKind::Agent,
            "background agent",
            "background agents",
        ),
        (BackgroundKind::Workflow, "workflow", "workflows"),
        (BackgroundKind::Other, "other task", "other tasks"),
    ];
    let parts: Vec<String> = kinds
        .iter()
        .filter_map(
            |&(kind, one, many)| match tasks.iter().filter(|t| t.kind == kind).count() {
                0 => None,
                1 => Some(format!("1 {one}")),
                n => Some(format!("{n} {many}")),
            },
        )
        .collect();
    let mut text = match parts.as_slice() {
        [] => return String::new(),
        [only] => only.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    };
    if let Some(oldest) = tasks.iter().map(|t| t.started_at).min() {
        text.push_str("; the oldest started ");
        text.push_str(&crate::local_time::format(oldest, false));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(int(0), "0");
        assert_eq!(int(999), "999");
        assert_eq!(int(1_000), "1,000");
        assert_eq!(int(1_234_567), "1,234,567");
        assert_eq!(uptime(5_000), "<1m");
        assert_eq!(uptime(65_000), "1m");
        assert_eq!(uptime(3_723_000), "1h 02m");
        assert_eq!(uptime(90_000_000), "1d 01h");
        assert_eq!(utc(Timestamp(0)), "1970-01-01 00:00:00 UTC");
        assert_eq!(utc(Timestamp(1_804_000_000_000)), "2027-03-02 15:06:40 UTC");
        assert_eq!(ago(Timestamp(0), Timestamp(125_000)), "2m ago");
        assert_eq!(bytes(1536), "1.5 KB");
        assert_eq!(bytes(31 * 1024 * 1024 + 300 * 1024), "31 MB");
        assert_eq!(bytes(1_288_490_189), "1.2 GB");
    }

    #[test]
    fn uptime_changes_at_its_next_minute_then_hour() {
        // 5h 07m 30s reads "5h 07m" for another 30 s.
        let ms = (5 * 3600 + 7 * 60 + 30) * 1000;
        assert_eq!(uptime_changes_in(ms), Duration::from_secs(30));
        assert_ne!(uptime(ms), uptime(ms + 30_000));
        assert_eq!(uptime(ms), uptime(ms + 29_999));
        // Past a day it reads hours: the next change is the next hour.
        let ms = DAY_MS + 3 * HOUR_MS + 10 * MINUTE_MS;
        assert_eq!(uptime_changes_in(ms), Duration::from_mins(50));
    }

    #[test]
    fn ago_changes_when_its_text_does() {
        let at = |ms: i64| Timestamp(1_000_000_000 + ms);
        let then = at(0);
        for now_ms in [
            0, 1_500, 2_000, 59_400, 61_000, 3_599_000, 7_300_000, 90_000_000,
        ] {
            let now = at(now_ms);
            let wait = ago_changes_in(then, now);
            let wait_ms = i64::try_from(wait.as_millis()).unwrap();
            assert!(wait_ms > 0, "at {now_ms}");
            assert_eq!(
                ago(then, now),
                ago(then, at(now_ms + wait_ms - 1)),
                "at {now_ms}"
            );
            assert_ne!(
                ago(then, now),
                ago(then, at(now_ms + wait_ms)),
                "at {now_ms}"
            );
        }
        // A time ahead of now waits until it is two seconds past.
        assert_eq!(ago_changes_in(at(5_000), at(0)), Duration::from_secs(7));
    }
}
