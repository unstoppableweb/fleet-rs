//! Codex skills as fleet commands: the `skills/list` answer normalized into a
//! [`CommandReport`], and the schedule on which a session re-asks.
//!
//! Codex invokes a skill with `$name` (the menu accepts `/` too, but always
//! inserts `$`), so every report carries [`CommandSyntax::Dollar`] and every
//! entry is a [`CommandKind::Skill`]. Codex has no custom-prompt command list
//! over the app-server.
//!
//! # Refreshing
//!
//! The report is read once when a thread opens (`forceReload: false`: the
//! server's cache answers) and again after the connection reports
//! `skills/changed`. That notification is per process, so every thread on it
//! would ask at once; [`Refresh`] spreads the asks over a per-thread jitter
//! and coalesces: at most one `skills/list` in flight per session, any number
//! of changes meanwhile cost one more pass. The server's skill cache is per
//! process too, so only the first read after a change asks it to rescan
//! (`forceReload: true`, once per connection and change); the other threads'
//! reads wait for it and use the refreshed cache.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use fleet_core::commands::{CommandInfo, CommandKind, CommandReport, CommandSyntax};
use tokio::time::Instant;

use crate::protocol::requests::{SkillMetadata, SkillsListResponse};

/// Longest a pass may be delayed by jitter, by default.
pub(crate) const DEFAULT_JITTER: Duration = Duration::from_millis(1500);

/// Least time between the end of a pass and the start of the next one that a
/// change during it asked for (never more than the configured jitter). Bounds
/// a storm of file changes to one rescan a second per session.
pub(crate) const RERUN_GAP: Duration = Duration::from_secs(1);

/// The commands a `skills/list` answer offers: enabled skills only, the first
/// of a name wins, described by the interface's short description, else the
/// legacy short one, else the full one.
///
/// `skills/list` is answered with the server's own configuration, not the
/// thread's. A fleet thread that does not load plugins (`features.plugins` is
/// off unless it has a plugin selection) cannot use the user's ambient plugin
/// skills the answer lists, so with `plugins_loaded` false those (the skills
/// that have a `pluginId`) are left out. The skills of the *selected* plugin
/// roots are not in the answer at all (verified against codex 0.164.0); the
/// daemon adds them from the session's plugin selection.
pub(crate) fn report(response: SkillsListResponse, plugins_loaded: bool) -> CommandReport {
    let skills = response
        .data
        .into_iter()
        .flat_map(|entry| entry.skills)
        .filter(|skill| skill.enabled && (plugins_loaded || skill.plugin_id.is_none()))
        .map(info);
    CommandReport::new(CommandSyntax::Dollar, skills)
}

fn info(skill: SkillMetadata) -> CommandInfo {
    let description = skill
        .interface
        .and_then(|i| i.short_description)
        .filter(|d| !d.trim().is_empty())
        .or_else(|| skill.short_description.filter(|d| !d.trim().is_empty()))
        .unwrap_or(skill.description);
    CommandInfo::new(skill.name, CommandKind::Skill).described(description)
}

/// A hash of what a report says (names, kinds and descriptions), so a refresh
/// that found nothing new is not announced.
pub(crate) fn fingerprint(report: &CommandReport) -> u64 {
    let mut hasher = DefaultHasher::new();
    report.syntax.hash(&mut hasher);
    for command in &report.commands {
        command.name.hash(&mut hasher);
        command.description.hash(&mut hasher);
        command.argument_hint.hash(&mut hasher);
        command.kind.hash(&mut hasher);
    }
    hasher.finish()
}

/// When a session re-asks for its skills (pure bookkeeping; the actor owns
/// the clock and the RPC).
#[derive(Debug)]
pub(crate) struct Refresh {
    in_flight: bool,
    /// Something changed since the running (or next) pass began reading.
    dirty: bool,
    /// When the pending pass may start.
    due: Option<Instant>,
    jitter: Duration,
    /// Least wait between a pass and the one a change during it asked for.
    gap: Duration,
}

impl Refresh {
    /// A schedule whose delay for this thread is `max_jitter` times a fixed
    /// fraction derived from `thread_id`.
    pub(crate) fn new(thread_id: &str, max_jitter: Duration) -> Self {
        Self {
            in_flight: false,
            dirty: false,
            due: None,
            jitter: jitter_for(thread_id, max_jitter),
            gap: RERUN_GAP.min(max_jitter),
        }
    }

    /// Marks the first read as started.
    pub(crate) fn begin_initial(&mut self) {
        self.in_flight = true;
    }

    /// The skills changed at `now`.
    pub(crate) fn changed(&mut self, now: Instant) {
        self.dirty = true;
        if !self.in_flight && self.due.is_none() {
            self.due = Some(now + self.jitter);
        }
    }

    /// When the next pass may start, if one is waiting.
    pub(crate) fn due(&self) -> Option<Instant> {
        self.due
    }

    /// The wait elapsed: whether a pass should start now. If one is still in
    /// flight, the change is remembered and [`Refresh::finished`] reschedules.
    pub(crate) fn start(&mut self) -> bool {
        self.due = None;
        if self.in_flight || !self.dirty {
            return false;
        }
        self.dirty = false;
        self.in_flight = true;
        true
    }

    /// The running pass ended at `now`.
    pub(crate) fn finished(&mut self, now: Instant) {
        self.in_flight = false;
        if self.dirty && self.due.is_none() {
            self.due = Some(now + self.jitter.max(self.gap));
        }
    }
}

/// `max` scaled by a stable hash of `thread_id` (0..max).
fn jitter_for(thread_id: &str, max: Duration) -> Duration {
    let max_ms = u64::try_from(max.as_millis()).unwrap_or(u64::MAX);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    // `DefaultHasher::new()` is keyed with fixed constants, so the same
    // thread id always waits the same time.
    let mut hasher = DefaultHasher::new();
    thread_id.hash(&mut hasher);
    Duration::from_millis(hasher.finish() % max_ms)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn response(value: serde_json::Value) -> SkillsListResponse {
        serde_json::from_value(value).unwrap()
    }

    /// The report of a thread that loads plugins (the default in these tests).
    fn report(response: SkillsListResponse) -> CommandReport {
        super::report(response, true)
    }

    #[test]
    fn a_thread_without_plugins_does_not_offer_the_ambient_plugin_skills() {
        let answer = || {
            response(json!({"data": [{"cwd": "/", "errors": [], "skills": [
                {"name": "review", "description": "mine", "enabled": true, "path": "/", "scope": "user"},
                {"name": "omc:plan", "description": "from a plugin", "enabled": true, "path": "/",
                 "scope": "user", "pluginId": "omc@market"},
            ]}]}))
        };
        assert_eq!(
            names(&super::report(answer(), true)),
            ["omc:plan", "review"]
        );
        assert_eq!(names(&super::report(answer(), false)), ["review"]);
    }

    fn names(report: &CommandReport) -> Vec<&str> {
        report.commands.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn only_enabled_skills_become_commands_first_of_a_name_wins() {
        let report = report(response(json!({"data": [
            {"cwd": "/w", "errors": [], "skills": [
                {"name": "review", "description": "Review the diff", "enabled": true, "path": "/s/review/SKILL.md", "scope": "repo"},
                {"name": "off", "description": "disabled", "enabled": false, "path": "/s/off/SKILL.md", "scope": "user"},
                {"name": "deploy", "description": "Ship it", "enabled": true, "path": "/s/deploy/SKILL.md", "scope": "user"},
            ]},
            {"cwd": "/w2", "errors": [], "skills": [
                {"name": "review", "description": "SECOND", "enabled": true, "path": "/x", "scope": "user"},
            ]},
        ]})));
        assert_eq!(names(&report), ["deploy", "review"]);
        assert_eq!(report.syntax, CommandSyntax::Dollar);
        assert!(report.commands.iter().all(|c| c.kind == CommandKind::Skill));
        let review = report.commands.iter().find(|c| c.name == "review").unwrap();
        assert_eq!(review.description, "Review the diff");
    }

    #[test]
    fn description_prefers_the_interface_then_the_short_then_the_full() {
        let report = report(response(
            json!({"data": [{"cwd": "/", "errors": [], "skills": [
                {"name": "a", "description": "full", "shortDescription": "short", "enabled": true,
                 "interface": {"shortDescription": "ui"}, "path": "/", "scope": "user"},
                {"name": "b", "description": "full", "shortDescription": "short", "enabled": true,
                 "interface": {"shortDescription": null}, "path": "/", "scope": "user"},
                {"name": "c", "description": "full", "enabled": true, "path": "/", "scope": "user"},
                {"name": "d", "description": "full", "shortDescription": "  ", "enabled": true,
                 "interface": {"shortDescription": ""}, "path": "/", "scope": "user"},
            ]}]}),
        ));
        let described: Vec<_> = report
            .commands
            .iter()
            .map(|c| (c.name.as_str(), c.description.as_str()))
            .collect();
        assert_eq!(
            described,
            [("a", "ui"), ("b", "short"), ("c", "full"), ("d", "full")]
        );
    }

    #[test]
    fn long_descriptions_are_cut_and_unicode_names_survive() {
        let long = format!("Ünïcode {}", "é".repeat(400));
        let report = report(response(
            json!({"data": [{"cwd": "/", "errors": [], "skills": [
                {"name": "café-helper", "description": long, "enabled": true, "path": "/", "scope": "user"},
                {"name": "has space", "description": "skipped", "enabled": true, "path": "/", "scope": "user"},
            ]}]}),
        ));
        assert_eq!(names(&report), ["café-helper"]);
        let d = &report.commands[0].description;
        assert_eq!(
            d.chars().count(),
            fleet_core::commands::MAX_DESCRIPTION_CHARS
        );
        assert!(d.ends_with('…'));
    }

    #[test]
    fn an_answer_without_skills_is_an_empty_report_and_missing_enabled_means_on() {
        assert_eq!(
            names(&report(response(json!({"data": []})))),
            [] as [&str; 0]
        );
        assert_eq!(names(&report(response(json!({})))), [] as [&str; 0]);
        let r = report(response(
            json!({"data": [{"skills": [{"name": "x", "path": "/", "scope": "user"}]}]}),
        ));
        assert_eq!(names(&r), ["x"]);
    }

    #[test]
    fn jitter_is_stable_per_thread_bounded_and_spread() {
        let max = Duration::from_millis(1500);
        assert_eq!(jitter_for("th-1", max), jitter_for("th-1", max));
        assert_eq!(jitter_for("th-1", Duration::ZERO), Duration::ZERO);
        let waits: std::collections::BTreeSet<_> = (0..200)
            .map(|n| jitter_for(&format!("thread-{n}"), max))
            .collect();
        assert!(waits.iter().all(|w| *w < max));
        assert!(waits.len() > 100, "spread over the window: {}", waits.len());
    }

    #[test]
    fn changes_coalesce_into_one_pass_and_one_more_when_one_arrives_mid_flight() {
        let t0 = Instant::now();
        let mut r = Refresh::new("th-1", Duration::from_millis(100));
        let jitter = r.jitter;
        let gap = r.gap;
        assert_eq!(
            gap,
            Duration::from_millis(100),
            "scaled down with the jitter"
        );
        r.begin_initial();
        // A change during the initial read: remembered, nothing scheduled.
        r.changed(t0);
        assert_eq!(r.due(), None);
        r.finished(t0);
        assert_eq!(r.due(), Some(t0 + jitter.max(gap)));
        assert!(r.start());
        // More changes while that pass runs: one more pass afterwards.
        r.changed(t0);
        r.changed(t0);
        assert_eq!(r.due(), None);
        r.finished(t0);
        assert!(r.due().is_some());
        assert!(r.start());
        r.finished(t0);
        assert_eq!(r.due(), None, "nothing changed meanwhile");
        // Idle: a change schedules one pass after the jitter; repeats do not
        // move it.
        r.changed(t0);
        let due = r.due();
        assert_eq!(due, Some(t0 + jitter));
        r.changed(t0 + Duration::from_millis(50));
        assert_eq!(r.due(), due);
        assert!(r.start());
        assert!(!r.start(), "already in flight");
    }
}
