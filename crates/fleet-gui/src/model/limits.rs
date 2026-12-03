//! Settings > Limits: the daemon's agent limits as the page shows and edits
//! them. Pure Rust: no GPUI.
//!
//! The page lists what the daemon reports (`get_limits`): each limit's value,
//! where it comes from and its bounds. One limit is edited at a time, in place:
//! what is typed is checked on every keystroke ([`LimitsModel::check`]) against
//! the limit's unit and the bounds the daemon reported, so the field says what
//! is wrong before anything is sent, and the daemon checks again. One change is
//! out at a time; what is sent is built on what the daemon last answered.

use fleet_core::limits::{LimitKey, LimitSetting, format_value};
use fleet_protocol::{LimitInfo, LimitOrigin, LimitsInfo};

/// The groups of the page, in order, with the limits each holds.
pub const GROUPS: [(&str, &[LimitKey]); 4] = [
    (
        "Delegation",
        &[
            LimitKey::MaxDelegationDepth,
            LimitKey::MaxTreeConcurrency,
            LimitKey::MaxTreeDelegations,
            LimitKey::MaxTreeQueue,
        ],
    ),
    (
        "Prompts and messages",
        &[
            LimitKey::MaxPromptBytes,
            LimitKey::MaxQueuedBytes,
            LimitKey::SendMessageBurst,
            LimitKey::SendMessageInterval,
            LimitKey::MaxQueuedMessages,
        ],
    ),
    (
        "Delegate reports",
        &[LimitKey::NoticeQuiet, LimitKey::NoticeCap],
    ),
    (
        "Sessions",
        &[
            LimitKey::MaxLiveSessions,
            LimitKey::MaxStarting,
            LimitKey::IdleParkAfter,
        ],
    ),
];

/// The row label of `key`.
#[must_use]
pub const fn label(key: LimitKey) -> &'static str {
    match key {
        LimitKey::MaxDelegationDepth => "Delegation depth",
        LimitKey::MaxTreeConcurrency => "Delegates at once",
        LimitKey::MaxTreeDelegations => "Delegations per tree",
        LimitKey::MaxTreeQueue => "Waiting delegations",
        LimitKey::MaxPromptBytes => "Prompt size",
        LimitKey::MaxQueuedBytes => "Queued text",
        LimitKey::SendMessageBurst => "Message burst",
        LimitKey::SendMessageInterval => "Message interval",
        LimitKey::MaxQueuedMessages => "Waiting messages",
        LimitKey::NoticeQuiet => "Report batching",
        LimitKey::NoticeCap => "Longest report wait",
        LimitKey::MaxLiveSessions => "Live sessions",
        LimitKey::MaxStarting => "Starting sessions",
        LimitKey::IdleParkAfter => "Park idle sessions after",
    }
}

/// What `key` limits, said once under its label.
#[must_use]
pub const fn note(key: LimitKey) -> &'static str {
    match key {
        LimitKey::MaxDelegationDepth => {
            "How deep delegates may start delegates of their own. 0 turns delegation off."
        }
        LimitKey::MaxTreeConcurrency => {
            "Delegates running at once under one top-level session. More wait in line and start in order."
        }
        LimitKey::MaxTreeDelegations => {
            "Delegates one top-level session's tree may start over its life."
        }
        LimitKey::MaxTreeQueue => "Delegations one tree may keep waiting for a slot.",
        LimitKey::MaxPromptBytes => {
            "Longest prompt or message an agent may hand a delegate or another session."
        }
        LimitKey::MaxQueuedBytes => "Prompts and messages waiting in queues, across every session.",
        LimitKey::SendMessageBurst => {
            "Messages an agent may send other sessions in quick succession."
        }
        LimitKey::SendMessageInterval => "After a burst, one more message per this long.",
        LimitKey::MaxQueuedMessages => "Messages waiting for one busy or parked session.",
        LimitKey::NoticeQuiet => {
            "Delegate reports to one parent are held this long after the latest, so they arrive together."
        }
        LimitKey::NoticeCap => "A report is never held longer than this.",
        LimitKey::MaxLiveSessions => {
            "Sessions with a running agent process. Idle ones are parked to make room; delegates that find none wait in line, after your own sessions."
        }
        LimitKey::MaxStarting => "Sessions starting their agent at the same moment.",
        LimitKey::IdleParkAfter => {
            "An idle session's agent process is stopped after this long; the next message resumes it."
        }
    }
}

/// Where a value comes from, for the row.
#[must_use]
pub const fn origin_label(origin: LimitOrigin) -> &'static str {
    match origin {
        LimitOrigin::Stored => "Set here",
        LimitOrigin::Config => "config.toml",
        LimitOrigin::Default => "Default",
        LimitOrigin::Unknown => "Set by fleetd",
    }
}

/// `entry`'s value as the row shows it.
#[must_use]
pub fn shown_value(entry: &LimitInfo) -> String {
    format_value(entry.unit, entry.value)
}

/// `entry`'s bounds as the editor's hint shows them.
#[must_use]
pub fn bounds(entry: &LimitInfo) -> String {
    format!(
        "{} to {}",
        format_value(entry.unit, entry.min),
        format_value(entry.unit, entry.max)
    )
}

/// What the app knows of the limits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LimitsState {
    /// Not answered yet.
    #[default]
    Loading,
    /// The daemon predates stored limits (no `daemon.limits` feature): its
    /// limits are `config.toml`'s, fixed while it runs.
    Unsupported,
    /// What the daemon said.
    Known(LimitsInfo),
    /// Reading them failed, in the failure's words.
    Failed(String),
}

/// The limits as Settings > Limits shows and changes them.
#[derive(Debug, Default)]
pub struct LimitsModel {
    state: LimitsState,
    /// The limit whose editor is open.
    editing: Option<LimitKey>,
    /// Why what is typed in the editor would be refused, as of the last
    /// keystroke.
    draft_error: Option<String>,
    /// The change in flight: its number and the limit it changes.
    saving: Option<(u64, LimitKey)>,
    last_op: u64,
    /// The limit the last change failed for, and why.
    error: Option<(LimitKey, String)>,
}

impl LimitsModel {
    /// What is known.
    #[must_use]
    pub const fn state(&self) -> &LimitsState {
        &self.state
    }

    /// Records the daemon's answer to a read: `Ok(None)` when it cannot store
    /// limits. An editor stays open over a re-read (another client's change
    /// does not take away what is being typed).
    pub fn loaded(&mut self, result: Result<Option<LimitsInfo>, String>) {
        self.state = match result {
            Ok(Some(info)) => LimitsState::Known(info),
            Ok(None) => LimitsState::Unsupported,
            Err(reason) => LimitsState::Failed(reason),
        };
        if self.entry_of(self.editing).is_none() {
            self.editing = None;
            self.draft_error = None;
        }
    }

    fn entry_of(&self, key: Option<LimitKey>) -> Option<&LimitInfo> {
        self.entry(key?)
    }

    /// What the daemon says the chosen values together cost (shown as
    /// warnings; nothing is refused).
    #[must_use]
    pub fn notes(&self) -> &[String] {
        match &self.state {
            LimitsState::Known(info) => &info.notes,
            _ => &[],
        }
    }

    /// The daemon's entry for `key`, once known.
    #[must_use]
    pub fn entry(&self, key: LimitKey) -> Option<&LimitInfo> {
        match &self.state {
            LimitsState::Known(info) => info.get(key),
            _ => None,
        }
    }

    /// The limit whose editor is open.
    #[must_use]
    pub const fn editing(&self) -> Option<LimitKey> {
        self.editing
    }

    /// Why the text in the editor would be refused.
    #[must_use]
    pub fn draft_error(&self) -> Option<&str> {
        self.draft_error.as_deref()
    }

    /// Whether a change is out.
    #[must_use]
    pub const fn is_saving(&self) -> bool {
        self.saving.is_some()
    }

    /// The limit the change in flight is for.
    #[must_use]
    pub fn saving_key(&self) -> Option<LimitKey> {
        self.saving.map(|(_, key)| key)
    }

    /// Why the last change failed, and for which limit.
    #[must_use]
    pub fn error(&self) -> Option<(LimitKey, &str)> {
        self.error.as_ref().map(|(key, why)| (*key, why.as_str()))
    }

    /// Opens the editor of `key`. Returns the value to start it with (as the
    /// row shows it), or `None` when it cannot open (not known yet, or a
    /// change is out).
    pub fn edit(&mut self, key: LimitKey) -> Option<String> {
        if self.saving.is_some() {
            return None;
        }
        let start = shown_value(self.entry(key)?);
        self.editing = Some(key);
        self.draft_error = None;
        self.error = None;
        Some(start)
    }

    /// Closes the editor without a change.
    pub fn cancel(&mut self) {
        self.editing = None;
        self.draft_error = None;
    }

    /// Checks `text` for `key`: the limit's unit, then the bounds the daemon
    /// reported (the ones it enforces, which a newer daemon may widen: the
    /// app never applies bounds of its own).
    ///
    /// # Errors
    ///
    /// What is wrong, in a sentence for the field.
    pub fn check(&self, key: LimitKey, text: &str) -> Result<u64, String> {
        let entry = self
            .entry(key)
            .ok_or_else(|| "fleetd has not said what this limit is".to_owned())?;
        if text.trim().is_empty() {
            return Err(format!("Type a value: {}.", bounds(entry)));
        }
        let value = key
            .parse_number(text)
            .map_err(|_| format!("Not {}.", key.hint()))?;
        if value < entry.min || value > entry.max {
            return Err(format!("Use {}.", bounds(entry)));
        }
        Ok(value)
    }

    /// The editor's text changed: remembers why it would be refused, if it
    /// would. Returns whether that changed (the page redraws only then).
    pub fn draft_changed(&mut self, text: &str) -> bool {
        let Some(key) = self.editing else {
            return false;
        };
        let error = self.check(key, text).err();
        let changed = error != self.draft_error;
        self.draft_error = error;
        changed
    }

    /// Submits the editor's text. Returns the change's number and what to
    /// send, or `None` when nothing is sent: the text is refused (the reason
    /// stays under the field), it is the value already chosen (the editor
    /// closes), or a change is out.
    pub fn submit(&mut self, text: &str) -> Option<(u64, LimitSetting)> {
        let key = self.editing?;
        if self.saving.is_some() {
            return None;
        }
        let value = match self.check(key, text) {
            Ok(value) => value,
            Err(why) => {
                self.draft_error = Some(why);
                return None;
            }
        };
        if self.entry(key).is_some_and(|e| e.value == value) {
            self.cancel();
            return None;
        }
        Some((self.begin(key), LimitSetting::Set(key, value)))
    }

    /// Whether `key` has a stored value to forget.
    #[must_use]
    pub fn can_reset(&self, key: LimitKey) -> bool {
        self.saving.is_none()
            && self
                .entry(key)
                .is_some_and(|e| e.origin == LimitOrigin::Stored)
    }

    /// Starts forgetting the stored value of `key`. `None` when there is
    /// none, or a change is out.
    pub fn reset(&mut self, key: LimitKey) -> Option<(u64, LimitSetting)> {
        if !self.can_reset(key) {
            return None;
        }
        Some((self.begin(key), LimitSetting::Reset(key)))
    }

    fn begin(&mut self, key: LimitKey) -> u64 {
        self.last_op += 1;
        self.saving = Some((self.last_op, key));
        self.error = None;
        self.last_op
    }

    /// Records how change `op` ended; an answer to any other is stale. A
    /// refusal keeps the editor open with the daemon's reason.
    pub fn finish(&mut self, op: u64, result: Result<LimitsInfo, String>) {
        let Some((current, key)) = self.saving else {
            return;
        };
        if current != op {
            return;
        }
        self.saving = None;
        match result {
            Ok(info) => {
                self.state = LimitsState::Known(info);
                if self.editing == Some(key) {
                    self.cancel();
                }
            }
            Err(reason) => self.error = Some((key, reason)),
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::limits::LimitApplies;

    use super::*;

    fn info(stored: &[(LimitKey, u64)]) -> LimitsInfo {
        LimitsInfo {
            limits: LimitKey::ALL
                .into_iter()
                .map(|key| {
                    let spec = key.spec();
                    let value = stored.iter().find(|(k, _)| *k == key).map(|(_, v)| *v);
                    LimitInfo {
                        key: key.as_str().into(),
                        value: value.unwrap_or(spec.default),
                        origin: if value.is_some() {
                            LimitOrigin::Stored
                        } else {
                            LimitOrigin::Default
                        },
                        config: None,
                        default: spec.default,
                        min: spec.min,
                        max: spec.max,
                        unit: spec.unit,
                        applies: spec.applies,
                        running: None,
                    }
                })
                .collect(),
            notes: Vec::new(),
        }
    }

    #[test]
    fn every_limit_is_in_exactly_one_group() {
        let mut grouped: Vec<LimitKey> = GROUPS
            .iter()
            .flat_map(|(_, keys)| keys.iter().copied())
            .collect();
        grouped.sort();
        let mut all = LimitKey::ALL.to_vec();
        all.sort();
        assert_eq!(grouped, all);
        // Restart-only limits are the session caps, which the page says.
        assert!(
            LimitKey::ALL
                .into_iter()
                .filter(|k| k.spec().applies == LimitApplies::Restart)
                .all(|k| GROUPS[3].1.contains(&k))
        );
    }

    #[test]
    fn the_editor_checks_as_you_type_and_sends_only_a_good_change() {
        let mut model = LimitsModel::default();
        assert_eq!(model.edit(LimitKey::MaxTreeConcurrency), None, "not known");
        model.loaded(Ok(Some(info(&[]))));
        assert_eq!(
            model.edit(LimitKey::MaxTreeConcurrency).as_deref(),
            Some("64")
        );
        assert_eq!(model.editing(), Some(LimitKey::MaxTreeConcurrency));

        assert!(model.draft_changed("1025"));
        assert_eq!(model.draft_error(), Some("Use 1 to 1024."));
        assert!(!model.draft_changed("2000"), "same reason: no redraw");
        assert!(model.draft_changed("lots"));
        assert_eq!(model.draft_error(), Some("Not a whole number."));
        assert!(model.draft_changed("128"));
        assert_eq!(model.draft_error(), None);
        // A refused submit sends nothing and keeps the editor.
        assert_eq!(model.submit("0"), None);
        assert_eq!(model.draft_error(), Some("Use 1 to 1024."));
        assert_eq!(model.editing(), Some(LimitKey::MaxTreeConcurrency));

        let (op, setting) = model.submit("128").unwrap();
        assert_eq!(setting.key(), LimitKey::MaxTreeConcurrency);
        assert_eq!(setting.value(), Some(128));
        assert!(model.is_saving());
        assert_eq!(
            model.edit(LimitKey::NoticeCap),
            None,
            "one change at a time"
        );
        // A stale answer changes nothing; the real one closes the editor.
        model.finish(op + 1, Ok(info(&[])));
        assert!(model.is_saving());
        model.finish(op, Ok(info(&[(LimitKey::MaxTreeConcurrency, 128)])));
        assert!(!model.is_saving() && model.editing().is_none());
        assert_eq!(
            model.entry(LimitKey::MaxTreeConcurrency).unwrap().value,
            128
        );
        assert!(model.can_reset(LimitKey::MaxTreeConcurrency));
        assert!(!model.can_reset(LimitKey::NoticeCap), "nothing stored");
    }

    #[test]
    fn units_are_typed_with_suffixes_and_the_same_value_sends_nothing() {
        let mut model = LimitsModel::default();
        model.loaded(Ok(Some(info(&[]))));
        assert_eq!(
            model.edit(LimitKey::MaxPromptBytes).as_deref(),
            Some("64 KiB")
        );
        assert_eq!(model.submit("64KiB"), None, "unchanged: closes");
        assert_eq!(model.editing(), None);
        model.edit(LimitKey::IdleParkAfter);
        assert!(model.draft_changed("5s"));
        assert_eq!(model.draft_error(), Some("Use 10 s to 7 d."));
        let (_, setting) = model.submit("1h").unwrap();
        assert_eq!(setting.value(), Some(3600));
    }

    #[test]
    fn a_refused_change_keeps_the_editor_and_a_reset_forgets_the_stored_value() {
        let mut model = LimitsModel::default();
        model.loaded(Ok(Some(info(&[(LimitKey::NoticeQuiet, 100)]))));
        model.edit(LimitKey::NoticeQuiet);
        let (op, _) = model.submit("200").unwrap();
        model.finish(op, Err("the store is read-only".into()));
        assert_eq!(
            model.error(),
            Some((LimitKey::NoticeQuiet, "the store is read-only"))
        );
        assert_eq!(model.editing(), Some(LimitKey::NoticeQuiet), "kept open");
        assert_eq!(model.entry(LimitKey::NoticeQuiet).unwrap().value, 100);

        model.cancel();
        let (op, setting) = model.reset(LimitKey::NoticeQuiet).unwrap();
        assert_eq!(setting, LimitSetting::Reset(LimitKey::NoticeQuiet));
        assert_eq!(model.error(), None, "a new change clears the old failure");
        assert_eq!(model.reset(LimitKey::NoticeQuiet), None, "one at a time");
        model.finish(op, Ok(info(&[])));
        assert!(!model.can_reset(LimitKey::NoticeQuiet));
    }

    #[test]
    fn an_older_daemon_or_a_failed_read_offers_no_editor() {
        let mut model = LimitsModel::default();
        model.loaded(Ok(None));
        assert_eq!(model.state(), &LimitsState::Unsupported);
        assert_eq!(model.edit(LimitKey::MaxTreeConcurrency), None);
        model.loaded(Err("not connected".into()));
        assert_eq!(model.edit(LimitKey::MaxTreeConcurrency), None);
        assert_eq!(model.reset(LimitKey::MaxTreeConcurrency), None);
    }

    #[test]
    fn the_bounds_are_the_daemons_not_this_builds() {
        // A newer fleetd that accepts more: the app follows its answer.
        let mut wider = info(&[]);
        for entry in &mut wider.limits {
            if entry.key == LimitKey::MaxTreeConcurrency.as_str() {
                entry.max = 4096;
            }
        }
        let mut model = LimitsModel::default();
        model.loaded(Ok(Some(wider)));
        model.edit(LimitKey::MaxTreeConcurrency);
        assert!(!model.draft_changed("2048"), "no error to show");
        let (_, setting) = model.submit("2048").unwrap();
        assert_eq!(
            setting,
            LimitSetting::Set(LimitKey::MaxTreeConcurrency, 2048)
        );
    }

    #[test]
    fn a_re_read_keeps_an_open_editor() {
        let mut model = LimitsModel::default();
        model.loaded(Ok(Some(info(&[]))));
        model.edit(LimitKey::MaxStarting);
        model.loaded(Ok(Some(info(&[(LimitKey::MaxTreeConcurrency, 9)]))));
        assert_eq!(model.editing(), Some(LimitKey::MaxStarting));
        model.loaded(Ok(None));
        assert_eq!(model.editing(), None, "nothing left to edit");
    }
}
