//! Agent limits: the values that bound what delegation, agent messaging and
//! sessions may do (ARCHITECTURE section 9, "Limits").
//!
//! Each limit has one name used everywhere (the `[daemon.limits]` key in
//! `config.toml`, the wire, the CLI flag with `-` for `_`), a default, and
//! inclusive bounds. A value only becomes a [`LimitValue`] by passing those
//! bounds ([`LimitKey::check`], [`LimitKey::parse`]), so code that stores or
//! applies one never re-checks it. The daemon resolves the value in force (a
//! value stored through the app or the CLI, else `config.toml`, else the
//! default) and applies it at once or, for the few that size something at
//! start, at the next start ([`LimitApplies`]).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// What a limit's number counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitUnit {
    /// A plain count (delegates, levels, messages, sessions).
    Count,
    /// Bytes.
    Bytes,
    /// Milliseconds.
    Millis,
    /// Seconds.
    Secs,
    /// A unit newer than this build: show the number as it is.
    #[serde(other)]
    Unknown,
}

/// When a change of a limit takes effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitApplies {
    /// At once: the next admission, message or check reads it. Work already
    /// admitted is never undone (a lowered concurrency stops nothing that
    /// runs; it only holds back what starts next).
    Live,
    /// When fleetd next starts: the value sizes something built at start.
    Restart,
    /// Newer than this build.
    #[serde(other)]
    Unknown,
}

/// A limit's fixed facts: its default and inclusive bounds, in its unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitSpec {
    /// The built-in value.
    pub default: u64,
    /// The smallest value accepted.
    pub min: u64,
    /// The largest value accepted.
    pub max: u64,
    /// What the number counts.
    pub unit: LimitUnit,
    /// When a change takes effect.
    pub applies: LimitApplies,
}

/// The deepest delegation nesting any configuration reaches (the bound of
/// [`LimitKey::MaxDelegationDepth`]).
pub const MAX_DELEGATION_DEPTH: u16 = 32;
/// The most delegates one tree may run at once under any configuration (the
/// bound of [`LimitKey::MaxTreeConcurrency`]). Nothing is sized by it: the
/// broker admits up to the limit in force and preallocates nothing per slot.
pub const MAX_TREE_CONCURRENCY: u32 = 1024;
/// The longest prompt any configuration accepts, in bytes (the bound of
/// [`LimitKey::MaxPromptBytes`]). Transports that carry a prompt size their
/// request bodies from it.
pub const MAX_PROMPT_BYTES: u32 = 1024 * 1024;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

/// One adjustable agent limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LimitKey {
    /// How deep delegates may nest (0: no delegation).
    MaxDelegationDepth,
    /// Delegates running at once in one root session's tree.
    MaxTreeConcurrency,
    /// Delegations one tree may create over its life.
    MaxTreeDelegations,
    /// Delegations one tree may keep waiting for a slot.
    MaxTreeQueue,
    /// Longest prompt or message an agent may hand a delegate or a peer.
    MaxPromptBytes,
    /// Daemon-wide budget for prompts and messages held in queues.
    MaxQueuedBytes,
    /// Agent messages one session may send in a burst.
    SendMessageBurst,
    /// After a burst, one more agent message per this long.
    SendMessageInterval,
    /// Agent messages waiting for one busy or parked recipient.
    MaxQueuedMessages,
    /// Completion notices to one parent are batched until this long after
    /// the latest.
    NoticeQuiet,
    /// ...but never held longer than this after the first.
    NoticeCap,
    /// Sessions holding a live agent process at once.
    MaxLiveSessions,
    /// Sessions starting at once.
    MaxStarting,
    /// Idle sessions are parked after this long.
    IdleParkAfter,
}

impl LimitKey {
    /// Every limit, in the order clients list them (delegation, messaging,
    /// sessions).
    pub const ALL: [Self; 14] = [
        Self::MaxDelegationDepth,
        Self::MaxTreeConcurrency,
        Self::MaxTreeDelegations,
        Self::MaxTreeQueue,
        Self::MaxPromptBytes,
        Self::MaxQueuedBytes,
        Self::SendMessageBurst,
        Self::SendMessageInterval,
        Self::MaxQueuedMessages,
        Self::NoticeQuiet,
        Self::NoticeCap,
        Self::MaxLiveSessions,
        Self::MaxStarting,
        Self::IdleParkAfter,
    ];

    /// The name in `config.toml` (`[daemon.limits]`) and on the wire.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MaxDelegationDepth => "max_delegation_depth",
            Self::MaxTreeConcurrency => "max_tree_concurrency",
            Self::MaxTreeDelegations => "max_tree_delegations",
            Self::MaxTreeQueue => "max_tree_queue",
            Self::MaxPromptBytes => "max_prompt_bytes",
            Self::MaxQueuedBytes => "max_queued_bytes",
            Self::SendMessageBurst => "send_message_burst",
            Self::SendMessageInterval => "send_message_interval",
            Self::MaxQueuedMessages => "max_queued_messages",
            Self::NoticeQuiet => "notice_quiet",
            Self::NoticeCap => "notice_cap",
            Self::MaxLiveSessions => "max_live_sessions",
            Self::MaxStarting => "max_starting",
            Self::IdleParkAfter => "idle_park_after",
        }
    }

    /// The default, bounds, unit and when a change applies.
    #[must_use]
    pub const fn spec(self) -> LimitSpec {
        use LimitApplies::{Live, Restart};
        use LimitUnit::{Bytes, Count, Millis, Secs};
        let (default, min, max, unit, applies) = match self {
            Self::MaxDelegationDepth => (10, 0, MAX_DELEGATION_DEPTH as u64, Count, Live),
            Self::MaxTreeConcurrency => (64, 1, MAX_TREE_CONCURRENCY as u64, Count, Live),
            Self::MaxTreeDelegations => (4096, 1, 1_000_000, Count, Live),
            Self::MaxTreeQueue => (512, 1, 65_536, Count, Live),
            Self::MaxPromptBytes => (64 * KIB, KIB, MAX_PROMPT_BYTES as u64, Bytes, Live),
            Self::MaxQueuedBytes => (64 * MIB, MIB, GIB, Bytes, Live),
            Self::SendMessageBurst => (10, 1, 1000, Count, Live),
            Self::SendMessageInterval => (3000, 100, 600_000, Millis, Live),
            Self::MaxQueuedMessages => (16, 1, 1024, Count, Live),
            Self::NoticeQuiet => (750, 0, 60_000, Millis, Live),
            Self::NoticeCap => (2500, 0, 600_000, Millis, Live),
            Self::MaxLiveSessions => (256, 1, 8192, Count, Live),
            Self::MaxStarting => (16, 1, 1024, Count, Restart),
            Self::IdleParkAfter => (900, 10, 604_800, Secs, Live),
        };
        LimitSpec {
            default,
            min,
            max,
            unit,
            applies,
        }
    }

    /// Whether changing this limit from `from` to `to` gives agents more
    /// room: a larger count or size, a shorter wait between agent messages,
    /// or sessions kept live longer. Only the person may loosen a limit; an
    /// agent may tighten one. The notice-batching delays only delay notices,
    /// so neither direction loosens them.
    #[must_use]
    pub const fn loosens(self, from: u64, to: u64) -> bool {
        match self {
            Self::SendMessageInterval => to < from,
            Self::NoticeQuiet | Self::NoticeCap => false,
            Self::MaxDelegationDepth
            | Self::MaxTreeConcurrency
            | Self::MaxTreeDelegations
            | Self::MaxTreeQueue
            | Self::MaxPromptBytes
            | Self::MaxQueuedBytes
            | Self::SendMessageBurst
            | Self::MaxQueuedMessages
            | Self::MaxLiveSessions
            | Self::MaxStarting
            | Self::IdleParkAfter => to > from,
        }
    }

    /// The CLI flag, without the dashes (`max-tree-concurrency`).
    #[must_use]
    pub fn flag(self) -> String {
        self.as_str().replace('_', "-")
    }

    /// `value` as this limit's value, if it is within the bounds.
    ///
    /// # Errors
    ///
    /// [`LimitError::OutOfRange`], naming the bounds.
    pub const fn check(self, value: u64) -> Result<LimitValue, LimitError> {
        let spec = self.spec();
        if value < spec.min || value > spec.max {
            return Err(LimitError::OutOfRange {
                key: self,
                value,
                min: spec.min,
                max: spec.max,
            });
        }
        Ok(LimitValue { key: self, value })
    }

    /// Parses what a person typed and checks it against this build's bounds:
    /// [`LimitKey::parse_number`], then [`LimitKey::check`]. What the daemon
    /// uses; a client parses with `parse_number` and leaves the bounds to the
    /// daemon (a newer daemon may accept more).
    ///
    /// # Errors
    ///
    /// [`LimitError::Malformed`] or [`LimitError::OutOfRange`].
    pub fn parse(self, text: &str) -> Result<LimitValue, LimitError> {
        self.check(self.parse_number(text)?)
    }

    /// Parses what a person typed into a number in the limit's unit, without
    /// checking bounds: a whole number, or one with a unit suffix (`64KiB`,
    /// `2 MiB`, `750ms`, `3s`, `15min`, `1h`). Byte suffixes are binary (`K`,
    /// `KB` and `KiB` are all 1024).
    ///
    /// # Errors
    ///
    /// [`LimitError::Malformed`] for text that is not such a number.
    pub fn parse_number(self, text: &str) -> Result<u64, LimitError> {
        let text = text.trim();
        let digits = text
            .find(|c: char| !c.is_ascii_digit() && c != '_')
            .unwrap_or(text.len());
        let (number, suffix) = text.split_at(digits);
        let number: String = number.chars().filter(|c| *c != '_').collect();
        let malformed = || LimitError::Malformed {
            key: self,
            text: text.to_owned(),
        };
        let n: u64 = number.parse().map_err(|_| malformed())?;
        let factor = unit_factor(self.spec().unit, suffix.trim()).ok_or_else(malformed)?;
        match factor {
            Factor::Times(f) => n.checked_mul(f).ok_or_else(malformed),
            // Milliseconds for a limit counted in seconds: whole seconds only.
            Factor::Thousandths => {
                if !n.is_multiple_of(1000) {
                    return Err(malformed());
                }
                Ok(n / 1000)
            }
        }
    }

    /// `value` for a person: `64 KiB`, `750 ms`, `15 min`, `64`.
    #[must_use]
    pub fn display(self, value: u64) -> String {
        format_value(self.spec().unit, value)
    }

    /// What a value of this limit looks like to someone typing it.
    #[must_use]
    pub const fn hint(self) -> &'static str {
        match self.spec().unit {
            LimitUnit::Count | LimitUnit::Unknown => "a whole number",
            LimitUnit::Bytes => "bytes, or with KiB, MiB or GiB",
            LimitUnit::Millis => "milliseconds, or with ms, s or min",
            LimitUnit::Secs => "seconds, or with s, min, h or d",
        }
    }
}

impl fmt::Display for LimitKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Accepts the `config.toml` name (`max_tree_concurrency`) and the CLI one
/// (`max-tree-concurrency`).
impl FromStr for LimitKey {
    type Err = LimitError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let name = s.trim().replace('-', "_");
        Self::ALL
            .into_iter()
            .find(|key| key.as_str() == name)
            .ok_or_else(|| LimitError::Unknown(s.trim().to_owned()))
    }
}

enum Factor {
    Times(u64),
    /// The text was in milliseconds, the limit counts seconds.
    Thousandths,
}

fn unit_factor(unit: LimitUnit, suffix: &str) -> Option<Factor> {
    let suffix = suffix.to_ascii_lowercase();
    let factor = match (unit, suffix.as_str()) {
        (_, "") | (LimitUnit::Bytes, "b") | (LimitUnit::Millis, "ms") | (LimitUnit::Secs, "s") => 1,
        (LimitUnit::Bytes, "k" | "kb" | "kib") => KIB,
        (LimitUnit::Bytes, "m" | "mb" | "mib") => MIB,
        (LimitUnit::Bytes, "g" | "gb" | "gib") => GIB,
        (LimitUnit::Millis, "s") => 1000,
        (LimitUnit::Millis, "m" | "min") => 60_000,
        (LimitUnit::Secs, "ms") => return Some(Factor::Thousandths),
        (LimitUnit::Secs, "m" | "min") => 60,
        (LimitUnit::Secs, "h") => 3600,
        (LimitUnit::Secs, "d") => 86_400,
        _ => return None,
    };
    Some(Factor::Times(factor))
}

/// `value` in `unit` for a person, exact (never rounded): `64 MiB`,
/// `1536 KiB`, `2500 ms`, `3 s`, `15 min`, `1 h`.
#[must_use]
pub fn format_value(unit: LimitUnit, value: u64) -> String {
    let scaled = |steps: &[(u64, &str)], base: &str| {
        steps
            .iter()
            .find(|(size, _)| value >= *size && value.is_multiple_of(*size))
            .map_or_else(
                || format!("{value} {base}"),
                |(size, name)| format!("{} {name}", value / size),
            )
    };
    match unit {
        LimitUnit::Count | LimitUnit::Unknown => value.to_string(),
        LimitUnit::Bytes => scaled(&[(GIB, "GiB"), (MIB, "MiB"), (KIB, "KiB")], "bytes"),
        LimitUnit::Millis => scaled(&[(60_000, "min"), (1000, "s")], "ms"),
        LimitUnit::Secs => scaled(&[(86_400, "d"), (3600, "h"), (60, "min")], "s"),
    }
}

/// A value of one limit, within its bounds. Only [`LimitKey::check`] and
/// [`LimitKey::parse`] make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LimitValue {
    key: LimitKey,
    value: u64,
}

impl LimitValue {
    /// The limit.
    #[must_use]
    pub const fn key(self) -> LimitKey {
        self.key
    }

    /// The number, in the limit's unit.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.value
    }
}

impl fmt::Display for LimitValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key.display(self.value))
    }
}

/// One change a client asks for: store a value, or forget the stored one so
/// `config.toml`, else the default, applies again. The value is the number a
/// person typed, in the limit's unit ([`LimitKey::parse_number`]); its bounds
/// are the daemon's to check (`set_limits` refuses one outside them, naming
/// them), so a client never refuses what a newer daemon accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitSetting {
    /// Store this value of this limit.
    Set(LimitKey, u64),
    /// Forget the stored value of this limit.
    Reset(LimitKey),
}

impl LimitSetting {
    /// The limit it changes.
    #[must_use]
    pub const fn key(self) -> LimitKey {
        match self {
            Self::Set(key, _) | Self::Reset(key) => key,
        }
    }

    /// The value to store, `None` for a reset.
    #[must_use]
    pub const fn value(self) -> Option<u64> {
        match self {
            Self::Set(_, value) => Some(value),
            Self::Reset(_) => None,
        }
    }
}

/// Why a name or a value is not a limit's.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LimitError {
    /// Not a limit's name.
    #[error("unknown limit `{0}`")]
    Unknown(String),
    /// Outside the limit's bounds.
    #[error("{key} must be between {} and {} (got {})", key.display(*min), key.display(*max), key.display(*value))]
    OutOfRange {
        /// The limit.
        key: LimitKey,
        /// The value refused.
        value: u64,
        /// The smallest value accepted.
        min: u64,
        /// The largest value accepted.
        max: u64,
    },
    /// Not a number in the limit's unit.
    #[error("{key}: `{text}` is not {}", key.hint())]
    Malformed {
        /// The limit.
        key: LimitKey,
        /// What was typed.
        text: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_default_is_within_its_bounds_and_names_round_trip() {
        for key in LimitKey::ALL {
            let spec = key.spec();
            assert!(
                spec.min <= spec.default && spec.default <= spec.max,
                "{key}"
            );
            assert_eq!(
                key.check(spec.default).map(LimitValue::get),
                Ok(spec.default)
            );
            assert_eq!(key.as_str().parse::<LimitKey>(), Ok(key));
            assert_eq!(key.flag().parse::<LimitKey>(), Ok(key));
        }
        assert_eq!(
            "max_tree_concurency".parse::<LimitKey>(),
            Err(LimitError::Unknown("max_tree_concurency".into()))
        );
    }

    #[test]
    fn bounds_are_inclusive_and_the_refusal_names_them() {
        let key = LimitKey::MaxTreeConcurrency;
        assert!(key.check(1).is_ok() && key.check(1024).is_ok());
        let err = key.check(1025).unwrap_err();
        assert_eq!(
            err.to_string(),
            "max_tree_concurrency must be between 1 and 1024 (got 1025)"
        );
        assert!(key.check(0).is_err());
        let err = LimitKey::MaxQueuedBytes.check(10).unwrap_err();
        assert_eq!(
            err.to_string(),
            "max_queued_bytes must be between 1 MiB and 1 GiB (got 10 bytes)"
        );
    }

    #[test]
    fn typed_values_take_unit_suffixes() {
        let parse = |key: LimitKey, text: &str| key.parse(text).map(LimitValue::get);
        assert_eq!(parse(LimitKey::MaxTreeConcurrency, " 64 "), Ok(64));
        assert_eq!(parse(LimitKey::MaxPromptBytes, "64KiB"), Ok(65_536));
        assert_eq!(parse(LimitKey::MaxPromptBytes, "128 kb"), Ok(131_072));
        assert_eq!(parse(LimitKey::MaxQueuedBytes, "256M"), Ok(256 * MIB));
        assert_eq!(parse(LimitKey::MaxQueuedBytes, "1_048_576"), Ok(MIB));
        assert_eq!(parse(LimitKey::NoticeQuiet, "750ms"), Ok(750));
        assert_eq!(parse(LimitKey::NoticeCap, "3s"), Ok(3000));
        assert_eq!(parse(LimitKey::SendMessageInterval, "1 min"), Ok(60_000));
        assert_eq!(parse(LimitKey::IdleParkAfter, "15min"), Ok(900));
        assert_eq!(parse(LimitKey::IdleParkAfter, "2h"), Ok(7200));
        assert_eq!(parse(LimitKey::IdleParkAfter, "30000ms"), Ok(30));
        for (key, text) in [
            (LimitKey::MaxTreeConcurrency, ""),
            (LimitKey::MaxTreeConcurrency, "eight"),
            (LimitKey::MaxTreeConcurrency, "8k"),
            (LimitKey::MaxTreeConcurrency, "-1"),
            (LimitKey::MaxTreeConcurrency, "2.5"),
            (LimitKey::IdleParkAfter, "1500ms"),
            (LimitKey::MaxPromptBytes, "99999999999999999999"),
        ] {
            assert!(
                matches!(key.parse(text), Err(LimitError::Malformed { .. })),
                "{key} {text:?}"
            );
        }
        assert!(matches!(
            LimitKey::MaxTreeConcurrency.parse("2000"),
            Err(LimitError::OutOfRange { value: 2000, .. })
        ));
        // A client's parse leaves the bounds to the daemon.
        assert_eq!(LimitKey::MaxTreeConcurrency.parse_number("2000"), Ok(2000));
        assert_eq!(LimitKey::IdleParkAfter.parse_number("1s"), Ok(1));
        assert_eq!(
            LimitKey::MaxTreeConcurrency
                .parse("x")
                .unwrap_err()
                .to_string(),
            "max_tree_concurrency: `x` is not a whole number"
        );
    }

    #[test]
    fn values_are_shown_exactly() {
        assert_eq!(format_value(LimitUnit::Bytes, 64 * MIB), "64 MiB");
        assert_eq!(format_value(LimitUnit::Bytes, 1536 * KIB), "1536 KiB");
        assert_eq!(format_value(LimitUnit::Bytes, 1000), "1000 bytes");
        assert_eq!(format_value(LimitUnit::Millis, 750), "750 ms");
        assert_eq!(format_value(LimitUnit::Millis, 2500), "2500 ms");
        assert_eq!(format_value(LimitUnit::Millis, 3000), "3 s");
        assert_eq!(format_value(LimitUnit::Millis, 0), "0 ms");
        assert_eq!(format_value(LimitUnit::Secs, 900), "15 min");
        assert_eq!(format_value(LimitUnit::Secs, 604_800), "7 d");
        assert_eq!(format_value(LimitUnit::Count, 4096), "4096");
        // What is shown parses back to the same value.
        for key in LimitKey::ALL {
            let spec = key.spec();
            for value in [spec.min, spec.default, spec.max] {
                assert_eq!(
                    key.parse(&key.display(value)).map(LimitValue::get),
                    Ok(value)
                );
            }
        }
    }

    #[test]
    fn wire_enums_read_newer_variants_as_unknown() {
        assert_eq!(
            serde_json::from_str::<LimitUnit>(r#""kelvin""#).unwrap(),
            LimitUnit::Unknown
        );
        assert_eq!(
            serde_json::from_str::<LimitApplies>(r#""reboot""#).unwrap(),
            LimitApplies::Unknown
        );
        assert_eq!(
            serde_json::to_string(&LimitUnit::Millis).unwrap(),
            r#""millis""#
        );
    }
}
