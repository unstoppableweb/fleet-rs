//! The account's rate-limit windows, as `account/rateLimits/updated` reports
//! them: what a turn that fails on a usage or rate limit names as its reset
//! time.
//!
//! The notification is a **sparse** rolling update (the app-server schema:
//! "merge available values into the most recent snapshot; a null value does
//! not clear one observed before"), so each update is merged window by window
//! (`primary`, `secondary`) and field by field.

use compact_str::CompactString;
use parking_lot::Mutex;
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

const EIGHT_DAYS_SECONDS: i64 = 8 * 24 * 60 * 60;

/// One window as last seen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Window {
    used_percent: Option<i64>,
    duration_mins: Option<i64>,
    /// Unix seconds.
    resets_at: Option<i64>,
}

impl Window {
    fn merge(&mut self, update: &Value) {
        let field = |name: &str| update.get(name).and_then(Value::as_i64);
        if let Some(v) = field("usedPercent") {
            self.used_percent = Some(v);
        }
        if let Some(v) = field("windowDurationMins") {
            self.duration_mins = Some(v);
        }
        if let Some(v) = field("resetsAt") {
            self.resets_at = Some(v);
        }
    }
}

/// The account's windows, shared by the threads of one app-server.
#[derive(Debug, Default)]
pub struct RateWindows {
    windows: Mutex<[Window; 2]>,
}

impl RateWindows {
    /// Merges the params of one `account/rateLimits/updated`.
    pub fn merge(&self, params: &Value) {
        let Some(limits) = params.get("rateLimits") else {
            return;
        };
        let mut windows = self.windows.lock();
        for (window, name) in windows.iter_mut().zip(["primary", "secondary"]) {
            if let Some(update) = limits.get(name).filter(|v| v.is_object()) {
                window.merge(update);
            }
        }
    }

    /// Forgets every window: the account changed, and a sparse update from
    /// the new one must not inherit the old one's values.
    pub fn clear(&self) {
        *self.windows.lock() = [Window::default(); 2];
    }

    /// The window a limit failure most likely hit, and when it resets: of
    /// the windows at 100 percent or more, the one that resets last (all of
    /// them must reset before a turn can run). `None` when none is known to
    /// be full.
    #[must_use]
    pub fn exhausted(&self) -> Option<(CompactString, Option<i64>)> {
        let windows = *self.windows.lock();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| {
                i64::try_from(duration.as_secs()).unwrap_or(i64::MAX)
            });
        windows
            .iter()
            .filter(|w| w.used_percent.is_some_and(|p| p >= 100))
            .map(|w| {
                (
                    window_name(w.duration_mins),
                    w.resets_at.and_then(|value| valid_reset(value, now)),
                )
            })
            .max_by_key(|(_, resets_at)| *resets_at)
    }
}

fn valid_reset(value: i64, now: i64) -> Option<i64> {
    let seconds = if value < 10_000_000_000 {
        value
    } else {
        value / 1_000
    };
    (seconds > now && seconds <= now.saturating_add(EIGHT_DAYS_SECONDS)).then_some(seconds)
}

/// The window's name in fleet's vocabulary (Claude's names, where they
/// mean the same span).
fn window_name(duration_mins: Option<i64>) -> CompactString {
    match duration_mins {
        Some(300) => "five_hour",
        Some(10_080) => "seven_day",
        _ => "usage",
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_out_of_range_millisecond_reset_does_not_hide_a_valid_full_window() {
        const DAY: i64 = 24 * 60 * 60;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the system clock is after the Unix epoch")
            .as_secs();
        let now = i64::try_from(now).expect("current Unix seconds fit in i64");
        let valid_reset = now + 2 * DAY;
        let invalid_reset_ms = (now + 9 * DAY) * 1_000;
        let windows = RateWindows::default();

        windows.merge(&json!({
            "rateLimits": {
                "primary": {
                    "usedPercent": 100,
                    "windowDurationMins": 300,
                    "resetsAt": valid_reset
                },
                "secondary": {
                    "usedPercent": 100,
                    "windowDurationMins": 10_080,
                    "resetsAt": invalid_reset_ms
                }
            }
        }));

        assert_eq!(
            windows.exhausted(),
            Some(("five_hour".into(), Some(valid_reset)))
        );
    }
}
