//! Where Claude Code reads its settings from (`--setting-sources`).
//!
//! Claude Code loads settings, memory (`CLAUDE.md`) and skills from three
//! places a person controls; fleet passes the set it chose on every launch.
//! Empty (fleet's default) loads none of them, so a fleet-run agent ignores
//! the repository's `CLAUDE.md` and `.claude/skills`. The daemon resolves the
//! set in force (a choice stored through the app or the CLI, else
//! `config.toml`, else none; ARCHITECTURE section 7).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// One place Claude Code reads settings from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SettingSource {
    /// The user's own `~/.claude`: `settings.json` (hooks, permission rules,
    /// enabled plugins), the global `CLAUDE.md` and the user's skills.
    User,
    /// The repository's `.claude/settings.json`, `CLAUDE.md` and
    /// `.claude/skills`.
    Project,
    /// The untracked `.claude/settings.local.json` and `CLAUDE.local.md`.
    Local,
}

impl SettingSource {
    /// Every source, in the order Claude Code names them.
    pub const ALL: [Self; 3] = [Self::User, Self::Project, Self::Local];

    /// The name Claude Code, `config.toml` and the CLI use.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Project => "project",
            Self::Local => "local",
        }
    }
}

impl fmt::Display for SettingSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A name that is not a setting source.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown setting source `{0}` (expected user, project or local; or none)")]
pub struct UnknownSettingSource(pub String);

impl FromStr for SettingSource {
    type Err = UnknownSettingSource;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|source| source.as_str() == s)
            .ok_or_else(|| UnknownSettingSource(s.to_owned()))
    }
}

/// The set of sources one Claude Code process loads. Every combination is
/// valid; order does not matter to Claude Code (local overrides project
/// overrides user whatever the order).
///
/// On the wire it is one boolean per source, each absent when off, so a
/// source added later reads as off from an older peer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct SettingSources {
    /// Load [`SettingSource::User`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub user: bool,
    /// Load [`SettingSource::Project`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub project: bool,
    /// Load [`SettingSource::Local`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub local: bool,
}

impl SettingSources {
    /// No source: Claude Code reads none of the user's or the repository's
    /// settings.
    pub const NONE: Self = Self {
        user: false,
        project: false,
        local: false,
    };

    /// Whether `source` is in the set.
    #[must_use]
    pub const fn contains(self, source: SettingSource) -> bool {
        match source {
            SettingSource::User => self.user,
            SettingSource::Project => self.project,
            SettingSource::Local => self.local,
        }
    }

    /// The set with `source` switched `on` or off.
    #[must_use]
    pub const fn with(mut self, source: SettingSource, on: bool) -> Self {
        match source {
            SettingSource::User => self.user = on,
            SettingSource::Project => self.project = on,
            SettingSource::Local => self.local = on,
        }
        self
    }

    /// Whether no source is in the set.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        !(self.user || self.project || self.local)
    }

    /// The sources in the set, in [`SettingSource::ALL`] order.
    pub fn iter(self) -> impl Iterator<Item = SettingSource> {
        SettingSource::ALL
            .into_iter()
            .filter(move |source| self.contains(*source))
    }
}

impl FromIterator<SettingSource> for SettingSources {
    fn from_iter<I: IntoIterator<Item = SettingSource>>(iter: I) -> Self {
        iter.into_iter()
            .fold(Self::NONE, |set, source| set.with(source, true))
    }
}

/// `user,project` (Claude Code's `--setting-sources` value); empty for
/// [`SettingSources::NONE`].
impl fmt::Display for SettingSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, source) in self.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            f.write_str(source.as_str())?;
        }
        Ok(())
    }
}

/// Parses a comma-separated list (`project,local`); `none` or an empty
/// string is the empty set. Spaces around names are ignored and a repeated
/// name counts once.
impl FromStr for SettingSources {
    type Err = UnknownSettingSource;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        if s.is_empty() || s == "none" {
            return Ok(Self::NONE);
        }
        s.split(',').map(|name| name.trim().parse()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_lists_and_none_and_prints_the_cli_value() {
        let set: SettingSources = "local, project,local".parse().unwrap();
        assert_eq!(
            set,
            SettingSources {
                project: true,
                local: true,
                ..SettingSources::NONE
            }
        );
        assert_eq!(set.to_string(), "project,local");
        assert_eq!("none".parse::<SettingSources>(), Ok(SettingSources::NONE));
        assert_eq!("".parse::<SettingSources>(), Ok(SettingSources::NONE));
        assert_eq!(SettingSources::NONE.to_string(), "");
        assert!("project,team".parse::<SettingSources>().is_err());
    }

    #[test]
    fn toggles_and_iterates_in_a_fixed_order() {
        let set = SettingSources::NONE
            .with(SettingSource::Local, true)
            .with(SettingSource::User, true);
        assert_eq!(
            set.iter().collect::<Vec<_>>(),
            [SettingSource::User, SettingSource::Local]
        );
        assert!(
            !set.with(SettingSource::User, false)
                .contains(SettingSource::User)
        );
        assert!(SettingSources::NONE.is_empty() && !set.is_empty());
    }

    #[test]
    fn the_wire_form_names_only_what_is_on_and_reads_unknown_sources_as_off() {
        let set = SettingSources::NONE.with(SettingSource::Project, true);
        assert_eq!(serde_json::to_string(&set).unwrap(), r#"{"project":true}"#);
        let newer: SettingSources =
            serde_json::from_str(r#"{"project":true,"enterprise":true}"#).unwrap();
        assert_eq!(newer, set);
        assert_eq!(
            serde_json::from_str::<SettingSources>("{}").unwrap(),
            SettingSources::NONE
        );
    }
}
