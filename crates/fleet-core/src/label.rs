//! The optional display label of a worktree.
//!
//! A label is fleet metadata only: a name the user gives a worktree so a list
//! of branches reads as a list of tasks. It never touches the git branch or
//! the checkout, so it works the same for owned and attached worktrees.
//!
//! [`WorktreeLabel::parse`] is the single place that decides what a label may
//! be, so a value of the type is always valid; "no label" is `None`, never an
//! empty label.

use std::fmt;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// Longest label, in characters (not bytes).
pub const MAX_LABEL_CHARS: usize = 120;

/// A worktree's display label: trimmed, 1 to [`MAX_LABEL_CHARS`] characters,
/// free of control characters.
///
/// On the wire and on disk it is a plain string. Decoding does **not**
/// re-validate: rows and events come from the daemon, and a stricter build
/// must still be able to read what a looser one stored. Text from a person
/// goes through [`WorktreeLabel::parse`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorktreeLabel(CompactString);

/// Why a label was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidLabel {
    /// More than [`MAX_LABEL_CHARS`] characters after trimming.
    #[error("a label is at most {MAX_LABEL_CHARS} characters")]
    TooLong,
    /// A control character (newline, tab, escape, ...) or an invisible
    /// formatting character.
    #[error("a label cannot contain control or invisible formatting characters")]
    Control,
}

impl WorktreeLabel {
    /// Parses text typed by a person: surrounding whitespace is trimmed and
    /// an empty result means "no label" (`Ok(None)`).
    ///
    /// # Errors
    ///
    /// [`InvalidLabel`] for a label that is too long or holds a control
    /// character.
    pub fn parse(raw: &str) -> Result<Option<Self>, InvalidLabel> {
        let text = raw.trim();
        if text.is_empty() {
            return Ok(None);
        }
        if text.chars().any(is_unwanted) {
            return Err(InvalidLabel::Control);
        }
        if text.chars().count() > MAX_LABEL_CHARS {
            return Err(InvalidLabel::TooLong);
        }
        Ok(Some(Self(CompactString::from(text))))
    }

    /// Fits text that arrives from another tool (an import) into a label
    /// instead of refusing it: control and invisible characters become
    /// spaces, runs of whitespace collapse, and what is longer than
    /// [`MAX_LABEL_CHARS`] is cut there. `None` when nothing is left.
    #[must_use]
    pub fn fit(raw: &str) -> Option<Self> {
        let words: Vec<&str> = raw
            .split(|c: char| c.is_whitespace() || is_unwanted(c))
            .filter(|w| !w.is_empty())
            .collect();
        let joined = words.join(" ");
        let cut: String = joined.chars().take(MAX_LABEL_CHARS).collect();
        Self::parse(&cut).ok().flatten()
    }

    /// The label text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Control characters, plus the invisible ones that can reorder or hide text
/// (zero-width and bidirectional marks, the byte-order mark).
pub(crate) fn is_unwanted(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{200B}'..='\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{2069}'
                | '\u{FEFF}'
        )
}

impl AsRef<str> for WorktreeLabel {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorktreeLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_is_trimmed_and_empty_means_no_label() {
        let label = WorktreeLabel::parse("  Fix login  \n").unwrap().unwrap();
        assert_eq!(label.as_str(), "Fix login");
        assert_eq!(WorktreeLabel::parse(""), Ok(None));
        assert_eq!(WorktreeLabel::parse(" \t\n "), Ok(None));
    }

    #[test]
    fn the_length_bound_counts_characters_not_bytes() {
        let at_limit = "é".repeat(MAX_LABEL_CHARS);
        assert!(at_limit.len() > MAX_LABEL_CHARS);
        assert!(WorktreeLabel::parse(&at_limit).unwrap().is_some());
        let over = "x".repeat(MAX_LABEL_CHARS + 1);
        assert_eq!(WorktreeLabel::parse(&over), Err(InvalidLabel::TooLong));
        // Trimming comes first: padding does not count against the bound.
        let padded = format!("  {}  ", "x".repeat(MAX_LABEL_CHARS));
        assert!(WorktreeLabel::parse(&padded).unwrap().is_some());
    }

    #[test]
    fn control_and_invisible_characters_are_refused() {
        for bad in [
            "two\nlines",
            "tab\there",
            "esc\u{1b}[31m",
            "nul\0",
            "del\u{7f}",
            "zero\u{200b}width",
            "flip\u{202e}text",
            "bom\u{feff}",
        ] {
            assert_eq!(
                WorktreeLabel::parse(bad),
                Err(InvalidLabel::Control),
                "{bad:?}"
            );
        }
        // Ordinary punctuation, emoji and non-Latin text are fine.
        for ok in ["fix: login (v2) #12", "日本語のラベル", "ship it 🚀"] {
            assert!(WorktreeLabel::parse(ok).unwrap().is_some(), "{ok:?}");
        }
    }

    #[test]
    fn foreign_text_is_fitted_not_refused() {
        let fit = |raw: &str| WorktreeLabel::fit(raw).map(|l| l.as_str().to_owned());
        assert_eq!(
            fit("  Fix\tthe\n login  ").as_deref(),
            Some("Fix the login")
        );
        assert_eq!(fit("a\u{202e}b\u{200b}c").as_deref(), Some("a b c"));
        assert_eq!(fit(" \n\u{7f} "), None);
        let long = fit(&"é".repeat(300)).unwrap();
        assert_eq!(long.chars().count(), MAX_LABEL_CHARS);
        // Cutting at the bound never leaves a trailing space.
        let spaced = format!("{} tail", "x".repeat(MAX_LABEL_CHARS - 1));
        assert_eq!(fit(&spaced).unwrap().len(), MAX_LABEL_CHARS - 1);
    }

    #[test]
    fn it_is_a_plain_string_on_the_wire() {
        let label = WorktreeLabel::parse("Fix login").unwrap().unwrap();
        assert_eq!(serde_json::to_string(&label).unwrap(), r#""Fix login""#);
        let back: WorktreeLabel = serde_json::from_str(r#""Fix login""#).unwrap();
        assert_eq!(back, label);
    }
}
