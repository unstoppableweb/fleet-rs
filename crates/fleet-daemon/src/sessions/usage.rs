//! The daemon's memory of usage-limit banners: which window of a session has
//! reached which threshold.
//!
//! A harness reports each usage window it tracks (`five_hour`, `seven_day`, ...)
//! as it goes. A client shows one banner per window and opens it only when the
//! window moves up into a threshold; between crossings a notice only replaces the
//! text of the banner that is up. The threshold state lives here, not in the
//! clients, so every client (the GUI, `fleet follow`) reads the same marks
//! ([`LimitChange`]) and none of them can re-open a dismissed banner by mistake.
//! A window's state is dropped when the window resets.
//!
//! The state is per session, like the banner: the notice does not say which
//! account it came from, and each session's view shows its own. A daemon restart
//! forgets it, so a banner still in force may open once more.

use std::time::Instant;

use compact_str::CompactString;
use fleet_core::event::{LimitChange, LimitNotice, Notice, Severity, USAGE_THRESHOLDS, usage_tier};

/// Windows remembered per session: every window one quota reading can carry
/// (`endpoints::quota`, at most 64 per account) plus the harness's own (Claude
/// reports a handful), so a window with a banner is never forgotten and its
/// dismissal never undone. Past this, the oldest is forgotten.
const MAX_WINDOWS: usize = crate::endpoints::quota::MAX_WINDOWS + 16;

/// A reset time that is still ahead of `now_secs`; a past or equal one is none.
fn ahead(resets_at: Option<i64>, now_secs: i64) -> Option<i64> {
    resets_at.filter(|&at| at > now_secs)
}

/// What the daemon knows of one window.
struct Window {
    name: CompactString,
    /// When the window it is in resets, as the harness last said.
    resets_at: Option<i64>,
    /// The highest threshold reached since the window last reset.
    tier: Option<u8>,
    /// When a notice for the window last came, banner change or not.
    seen: Instant,
}

/// The windows of one session and the thresholds they reached.
#[derive(Default)]
pub(crate) struct UsageWatch {
    windows: Vec<Window>,
}

impl UsageWatch {
    /// Marks a harness's usage notice with its change, and says whether it is
    /// worth forwarding: a notice that changes no banner is not. A notice
    /// without a limit is always forwarded, unchanged.
    pub(crate) fn mark(&mut self, notice: &mut Notice, now_secs: i64) -> bool {
        let warning = notice.severity != Severity::Debug;
        let Some(limit) = notice.limit.as_mut() else {
            return true;
        };
        let Some(change) = self.classify(limit, warning, now_secs) else {
            return false;
        };
        limit.change = Some(change);
        // A reset time that is not in the future says nothing about the window, so
        // no client may read one from the forwarded notice either.
        limit.resets_at = ahead(limit.resets_at, now_secs);
        if change == LimitChange::Reset {
            // The banner goes; the notice is news for a log reader only.
            notice.severity = Severity::Info;
            notice.message = format!("usage limit reset ({})", limit.window);
        }
        true
    }

    /// Whether the window has a banner state to take down. A notice that can
    /// only lower one (a quota window below the thresholds) is sent only then,
    /// so it never pushes a raised window out of [`MAX_WINDOWS`].
    pub(crate) fn raised(&self, window: &str) -> bool {
        self.windows
            .iter()
            .any(|w| w.name == window && w.tier.is_some())
    }

    /// The windows with a banner state to take down.
    pub(crate) fn raised_windows(&self) -> Vec<CompactString> {
        self.windows
            .iter()
            .filter(|w| w.tier.is_some())
            .map(|w| w.name.clone())
            .collect()
    }

    /// Forgets the window's banner state, so its next warning crosses again
    /// (a notice about another account: the old account's dismissal must
    /// not hide it).
    pub(crate) fn forget(&mut self, window: &str) {
        self.windows.retain(|w| w.name != window);
    }

    /// Whether a notice for the window came after `at`: a quota read that
    /// ended at `at` is older news and must not override it.
    pub(crate) fn newer_than(&self, window: &str, at: Instant) -> bool {
        self.windows.iter().any(|w| w.name == window && w.seen > at)
    }

    /// What `limit` does to its window's banner, and records it. `warning` is
    /// whether the notice carries a warning or a rejection. An allowed event
    /// (`warning` false) never raises a threshold; it can only reset a window.
    /// `now_secs` is the time in Unix seconds. `None` when no banner changes.
    fn classify(
        &mut self,
        limit: &LimitNotice,
        warning: bool,
        now_secs: i64,
    ) -> Option<LimitChange> {
        let ix = self
            .windows
            .iter()
            .position(|w| w.name == limit.window)
            .unwrap_or_else(|| {
                if self.windows.len() == MAX_WINDOWS {
                    self.windows.remove(0);
                }
                self.windows.push(Window {
                    name: limit.window.clone(),
                    resets_at: None,
                    tier: None,
                    seen: Instant::now(),
                });
                self.windows.len() - 1
            });
        let w = &mut self.windows[ix];
        w.seen = Instant::now();
        let reset = ahead(limit.resets_at, now_secs);
        // The window has ended: its reset time has passed, or it now reports another.
        let passed = w.resets_at.is_some_and(|at| now_secs >= at);
        let moved = reset.zip(w.resets_at).is_some_and(|(new, old)| new != old);
        let ended = passed || moved;
        // A passed reset time is forgotten, so a window that reports none starts over once.
        w.resets_at = reset.or(if passed { None } else { w.resets_at });
        let prior = w.tier;
        // The threshold still in force: none once the window has ended.
        let standing = if ended { None } else { prior };
        // A warning counts for at least the first threshold, even without usage.
        let raised = warning.then(|| usage_tier(limit.percent));
        match raised {
            Some(tier) => {
                w.tier = Some(standing.map_or(tier, |s| s.max(tier)));
                Some(if standing.is_some_and(|s| tier <= s) {
                    LimitChange::Held
                } else {
                    LimitChange::Crossed
                })
            }
            None if ended || limit.percent.is_some_and(|p| p < USAGE_THRESHOLDS[0]) => {
                w.tier = None;
                prior.map(|_| LimitChange::Reset)
            }
            None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{LimitChange, LimitNotice, Notice, Severity};

    use super::UsageWatch;

    /// A clock well before the window resets in these tests.
    const NOW: i64 = 1_700_000_000;
    const RESET: i64 = NOW + 4 * 86_400;

    fn limit(window: &str, percent: Option<u8>, resets_at: Option<i64>) -> LimitNotice {
        LimitNotice {
            window: window.into(),
            percent,
            resets_at,
            change: None,
            kind: None,
        }
    }

    /// A warning (or rejection) at `percent` of the weekly window.
    fn warned(watch: &mut UsageWatch, percent: u8) -> Option<LimitChange> {
        watch.classify(&limit("seven_day", Some(percent), Some(RESET)), true, NOW)
    }

    /// An allowed event for the weekly window at `percent`, if it reports one.
    fn allowed(watch: &mut UsageWatch, percent: Option<u8>) -> Option<LimitChange> {
        watch.classify(&limit("seven_day", percent, Some(RESET)), false, NOW)
    }

    #[test]
    fn a_crossing_into_eighty_opens_the_banner_and_more_usage_only_updates_it() {
        let mut watch = UsageWatch::default();
        assert_eq!(allowed(&mut watch, Some(79)), None);
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
        assert_eq!(warned(&mut watch, 85), Some(LimitChange::Held));
        assert_eq!(warned(&mut watch, 89), Some(LimitChange::Held));
    }

    #[test]
    fn after_a_dismissed_eighty_only_the_next_threshold_opens_again() {
        // The view hides the banner it was shown at 81; the daemon's marks at
        // 85 are Held, so the view keeps it hidden until the 90 crossing.
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
        assert_eq!(warned(&mut watch, 85), Some(LimitChange::Held));
        assert_eq!(warned(&mut watch, 90), Some(LimitChange::Crossed));
    }

    #[test]
    fn ninety_to_ninety_six_is_the_ninety_five_tier_and_then_ninety_nine() {
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 90), Some(LimitChange::Crossed));
        assert_eq!(warned(&mut watch, 96), Some(LimitChange::Crossed));
        assert_eq!(warned(&mut watch, 97), Some(LimitChange::Held));
        assert_eq!(warned(&mut watch, 99), Some(LimitChange::Crossed));
        // Being used up is a threshold of its own, and a repeat is Held.
        assert_eq!(warned(&mut watch, 100), Some(LimitChange::Crossed));
        assert_eq!(warned(&mut watch, 100), Some(LimitChange::Held));
    }

    #[test]
    fn a_warning_without_usage_counts_as_the_first_threshold() {
        let mut watch = UsageWatch::default();
        let bare = || limit("seven_day", None, None);
        assert_eq!(
            watch.classify(&bare(), true, NOW),
            Some(LimitChange::Crossed)
        );
        assert_eq!(watch.classify(&bare(), true, NOW), Some(LimitChange::Held));
    }

    #[test]
    fn an_allowed_event_never_raises_a_threshold() {
        let mut watch = UsageWatch::default();
        assert_eq!(allowed(&mut watch, Some(85)), None);
        assert_eq!(warned(&mut watch, 85), Some(LimitChange::Crossed));
    }

    #[test]
    fn a_reset_below_eighty_clears_the_window_so_the_next_eighty_opens_again() {
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
        assert_eq!(allowed(&mut watch, Some(70)), Some(LimitChange::Reset));
        // Nothing left to reset, and an event with no usage says nothing.
        assert_eq!(allowed(&mut watch, Some(70)), None);
        assert_eq!(allowed(&mut watch, None), None);
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
    }

    #[test]
    fn a_window_past_its_reset_time_starts_over() {
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 90), Some(LimitChange::Crossed));
        // The window's end passes, and the next event has no usage to say so.
        assert_eq!(
            watch.classify(&limit("seven_day", None, None), false, RESET),
            Some(LimitChange::Reset)
        );
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
    }

    #[test]
    fn a_new_window_with_a_later_reset_starts_over_too() {
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 90), Some(LimitChange::Crossed));
        let next = limit("seven_day", Some(81), Some(RESET + 7 * 86_400));
        assert_eq!(
            watch.classify(&next, true, NOW),
            Some(LimitChange::Crossed),
            "81 in a new window is a crossing, not a hold at the old 90"
        );
    }

    #[test]
    fn each_window_has_its_own_thresholds() {
        let mut watch = UsageWatch::default();
        let five = |p| limit("five_hour", Some(p), Some(NOW + 3600));
        assert_eq!(
            watch.classify(&five(81), true, NOW),
            Some(LimitChange::Crossed)
        );
        assert_eq!(warned(&mut watch, 81), Some(LimitChange::Crossed));
        assert_eq!(
            watch.classify(&five(85), true, NOW),
            Some(LimitChange::Held)
        );
        assert_eq!(warned(&mut watch, 85), Some(LimitChange::Held));
    }

    #[test]
    fn a_reset_time_already_past_says_nothing_about_the_window() {
        // Were it trusted, every warning after the first would read as a new window.
        let mut watch = UsageWatch::default();
        let stale = || limit("seven_day", Some(85), Some(NOW - 60));
        assert_eq!(
            watch.classify(&stale(), true, NOW),
            Some(LimitChange::Crossed)
        );
        assert_eq!(watch.classify(&stale(), true, NOW), Some(LimitChange::Held));
    }

    #[test]
    fn a_window_that_ended_without_a_new_reset_time_starts_over_once() {
        let mut watch = UsageWatch::default();
        assert_eq!(warned(&mut watch, 90), Some(LimitChange::Crossed));
        assert_eq!(
            watch.classify(&limit("seven_day", None, None), false, RESET),
            Some(LimitChange::Reset)
        );
        let bare = || limit("seven_day", Some(81), None);
        assert_eq!(
            watch.classify(&bare(), true, RESET),
            Some(LimitChange::Crossed)
        );
        assert_eq!(
            watch.classify(&bare(), true, RESET),
            Some(LimitChange::Held),
            "the passed reset time is not re-applied to every later warning"
        );
    }

    #[test]
    fn the_memory_of_windows_is_bounded() {
        let mut watch = UsageWatch::default();
        for n in 0..super::MAX_WINDOWS + 12 {
            let name = format!("window_{n}");
            watch.classify(&limit(&name, Some(81), None), true, NOW);
        }
        assert_eq!(watch.windows.len(), super::MAX_WINDOWS);
    }

    #[test]
    fn mark_forwards_a_crossing_and_a_hold_and_drops_a_quiet_allowed_event() {
        let notice = |severity, percent| Notice {
            severity,
            code: "rate_limited".into(),
            message: "Approaching your weekly usage limit".into(),
            limit: Some(limit("seven_day", Some(percent), Some(RESET))),
            compaction: None,
        };
        // An allowed event below any threshold, with nothing to reset, is news for no one.
        let mut quiet = notice(Severity::Debug, 70);
        assert!(!UsageWatch::default().mark(&mut quiet, NOW));

        let mut watch = UsageWatch::default();
        let mut up = notice(Severity::Warning, 81);
        assert!(watch.mark(&mut up, NOW));
        assert_eq!(up.limit.and_then(|l| l.change), Some(LimitChange::Crossed));
        let mut held = notice(Severity::Warning, 85);
        assert!(watch.mark(&mut held, NOW));
        assert_eq!(held.limit.and_then(|l| l.change), Some(LimitChange::Held));
    }

    #[test]
    fn mark_turns_a_reset_into_an_info_line_for_the_log() {
        let mut watch = UsageWatch::default();
        let mut up = Notice {
            severity: Severity::Warning,
            code: "rate_limited".into(),
            message: "Approaching".into(),
            limit: Some(limit("seven_day", Some(81), Some(RESET))),
            compaction: None,
        };
        assert!(watch.mark(&mut up, NOW));
        let mut reset = Notice {
            severity: Severity::Debug,
            code: "rate_limited".into(),
            message: String::new(),
            limit: Some(limit("seven_day", Some(20), Some(RESET))),
            compaction: None,
        };
        assert!(watch.mark(&mut reset, NOW));
        assert_eq!(reset.severity, Severity::Info);
        assert_eq!(reset.message, "usage limit reset (seven_day)");
        assert_eq!(reset.limit.and_then(|l| l.change), Some(LimitChange::Reset));
    }

    #[test]
    fn mark_forwards_no_reset_time_that_is_already_past() {
        // A client that trusted this stamp would read a new window in every warning.
        let mut watch = UsageWatch::default();
        let mut stale = Notice {
            severity: Severity::Warning,
            code: "rate_limited".into(),
            message: "Approaching".into(),
            limit: Some(limit("seven_day", Some(85), Some(NOW - 60))),
            compaction: None,
        };
        assert!(watch.mark(&mut stale, NOW));
        assert_eq!(stale.limit.and_then(|l| l.resets_at), None);
    }

    #[test]
    fn mark_leaves_a_notice_without_a_limit_alone() {
        let mut watch = UsageWatch::default();
        let mut plain = Notice {
            severity: Severity::Debug,
            code: "invalid_message".into(),
            message: "why".into(),
            limit: None,
            compaction: None,
        };
        assert!(watch.mark(&mut plain, NOW));
        assert_eq!(plain.limit, None);
        assert_eq!(plain.severity, Severity::Debug);
    }
}
