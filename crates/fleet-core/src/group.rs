//! Worktree groups: a project's named, colored buckets of worktrees
//! (ARCHITECTURE section 3, "Worktree groups").
//!
//! A group is fleet metadata only, like a worktree's label: it never touches
//! git or a checkout. It belongs to one project, and its label is unique there
//! ([`GroupLabel::key`]). A worktree is in at most one group
//! ([`Worktree::group`](crate::model::Worktree::group)). Referencing a label
//! that does not exist creates the group. A group that is not
//! [`retain`](WorktreeGroup::retain)ed is deleted when its last worktree
//! leaves; the daemon enforces all of that, this module only defines the
//! values.
//!
//! Order: a project's top level is its groups and its ungrouped worktrees, in
//! the worktrees' key space ([`TopBlock`]); a group's members are ordered by
//! their own worktree keys.

use std::fmt;
use std::str::FromStr;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::label::is_unwanted;
use crate::{ProjectId, Timestamp, WorktreeGroupId, WorktreeId};

/// Longest group label, in characters (Canopy's limit).
pub const MAX_GROUP_LABEL_CHARS: usize = 80;

/// Most groups one project may have (Canopy's limit).
pub const MAX_GROUPS_PER_PROJECT: usize = 100;

/// A group's label: trimmed, runs of whitespace collapsed to one space, 1 to
/// [`MAX_GROUP_LABEL_CHARS`] characters, free of control and invisible
/// formatting characters, and never text that reads as a group id.
///
/// On the wire and on disk it is a plain string; decoding does not
/// re-validate (a stricter build must read what a looser one stored). Text
/// from a person goes through [`GroupLabel::parse`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GroupLabel(CompactString);

/// Why a group label was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidGroupLabel {
    /// Nothing left after trimming.
    #[error("a group label cannot be empty")]
    Empty,
    /// More than [`MAX_GROUP_LABEL_CHARS`] characters.
    #[error("a group label is at most {MAX_GROUP_LABEL_CHARS} characters")]
    TooLong,
    /// A control or invisible formatting character.
    #[error("a group label cannot contain control or invisible formatting characters")]
    Control,
    /// The text is a group id (`grp_…`), which would make references to it
    /// ambiguous.
    #[error("a group label cannot look like a group id")]
    LooksLikeId,
}

impl GroupLabel {
    /// Parses text typed by a person.
    ///
    /// # Errors
    ///
    /// [`InvalidGroupLabel`] for empty, too long, control characters, or
    /// text that parses as a [`WorktreeGroupId`].
    pub fn parse(raw: &str) -> Result<Self, InvalidGroupLabel> {
        if raw.chars().any(|c| is_unwanted(c) && !c.is_whitespace()) {
            return Err(InvalidGroupLabel::Control);
        }
        let mut text = CompactString::default();
        for word in raw.split_whitespace() {
            if !text.is_empty() {
                text.push(' ');
            }
            text.push_str(word);
        }
        if text.is_empty() {
            return Err(InvalidGroupLabel::Empty);
        }
        if text.chars().count() > MAX_GROUP_LABEL_CHARS {
            return Err(InvalidGroupLabel::TooLong);
        }
        if label_key(&text).parse::<WorktreeGroupId>().is_ok() {
            return Err(InvalidGroupLabel::LooksLikeId);
        }
        Ok(Self(text))
    }

    /// The label text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The uniqueness key within a project: the label lowercased. Two labels
    /// with the same key name the same group.
    #[must_use]
    pub fn key(&self) -> String {
        label_key(&self.0)
    }
}

/// The uniqueness key of any text a person typed as a group label: trimmed,
/// whitespace runs collapsed, lowercased. Matches [`GroupLabel::key`] for a
/// valid label, so a lookup needs no parse.
#[must_use]
pub fn label_key(raw: &str) -> String {
    let mut key = String::with_capacity(raw.len());
    for word in raw.split_whitespace() {
        if !key.is_empty() {
            key.push(' ');
        }
        key.push_str(word);
    }
    key.to_lowercase()
}

impl AsRef<str> for GroupLabel {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GroupLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A group's color: a small named palette (Canopy's: neutral plus six
/// categorical colors). Clients map each name to a theme color, so the hue
/// follows light and dark themes.
///
/// A leaf enum: a color newer than the build reads as [`GroupColor::Unknown`],
/// which clients draw like [`GroupColor::Neutral`] and the daemon refuses to
/// set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum GroupColor {
    /// A quiet gray.
    #[serde(rename = "neutral")]
    Neutral,
    /// Categorical color 1.
    #[serde(rename = "categorical_1")]
    Categorical1,
    /// Categorical color 2.
    #[serde(rename = "categorical_2")]
    Categorical2,
    /// Categorical color 3.
    #[serde(rename = "categorical_3")]
    Categorical3,
    /// Categorical color 4.
    #[serde(rename = "categorical_4")]
    Categorical4,
    /// Categorical color 5.
    #[serde(rename = "categorical_5")]
    Categorical5,
    /// Categorical color 6.
    #[serde(rename = "categorical_6")]
    Categorical6,
    /// A color this build does not know.
    #[serde(other, rename = "unknown")]
    Unknown,
}

impl GroupColor {
    /// The palette, in order: the order new groups take colors in and the
    /// order pickers show them.
    pub const PALETTE: [Self; 7] = [
        Self::Neutral,
        Self::Categorical1,
        Self::Categorical2,
        Self::Categorical3,
        Self::Categorical4,
        Self::Categorical5,
        Self::Categorical6,
    ];

    /// The wire name (`neutral`, `categorical_1`, ...).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Neutral => "neutral",
            Self::Categorical1 => "categorical_1",
            Self::Categorical2 => "categorical_2",
            Self::Categorical3 => "categorical_3",
            Self::Categorical4 => "categorical_4",
            Self::Categorical5 => "categorical_5",
            Self::Categorical6 => "categorical_6",
            Self::Unknown => "unknown",
        }
    }

    /// What a person reads: "Neutral", "Color 1" ... "Color 6".
    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Neutral => "Neutral",
            Self::Categorical1 => "Color 1",
            Self::Categorical2 => "Color 2",
            Self::Categorical3 => "Color 3",
            Self::Categorical4 => "Color 4",
            Self::Categorical5 => "Color 5",
            Self::Categorical6 => "Color 6",
            Self::Unknown => "Unknown",
        }
    }

    /// The color a new group takes, given the colors of the project's
    /// existing groups: the least used one, ties broken in
    /// [`PALETTE`](Self::PALETTE) order. That is the first unused color
    /// until every color is in use. Deterministic, so a test can name it.
    #[must_use]
    pub fn pick(used: impl IntoIterator<Item = Self>) -> Self {
        let mut counts = [0usize; 7];
        for color in used {
            if let Some(slot) = Self::PALETTE.iter().position(|c| *c == color) {
                counts[slot] += 1;
            }
        }
        let mut best = 0;
        for slot in 1..counts.len() {
            if counts[slot] < counts[best] {
                best = slot;
            }
        }
        Self::PALETTE[best]
    }
}

impl fmt::Display for GroupColor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Text that is not a color name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "unknown color {0:?}: use neutral or categorical_1..categorical_6 (also 1..6, color-1..color-6)"
)]
pub struct UnknownColor(pub String);

impl FromStr for GroupColor {
    type Err = UnknownColor;

    /// Accepts the wire name, Canopy's (`categorical-1`), `color-1`,
    /// `color 1` or a bare digit, case-insensitively.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let lower = s.trim().to_ascii_lowercase();
        if lower == "neutral" || lower == "gray" || lower == "grey" {
            return Ok(Self::Neutral);
        }
        let digit = lower
            .strip_prefix("categorical")
            .or_else(|| lower.strip_prefix("color"))
            .map_or(lower.as_str(), |rest| {
                rest.trim_start_matches(['_', '-', ' '])
            });
        match digit {
            "1" => Ok(Self::Categorical1),
            "2" => Ok(Self::Categorical2),
            "3" => Ok(Self::Categorical3),
            "4" => Ok(Self::Categorical4),
            "5" => Ok(Self::Categorical5),
            "6" => Ok(Self::Categorical6),
            _ => Err(UnknownColor(s.to_owned())),
        }
    }
}

/// A group of worktrees in one project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeGroup {
    /// Identity.
    pub id: WorktreeGroupId,
    /// Owning project.
    pub project_id: ProjectId,
    /// The name; unique in the project by [`GroupLabel::key`].
    pub label: GroupLabel,
    /// The color.
    pub color: GroupColor,
    /// Keep the group when its last worktree leaves (shown with an empty
    /// state). `false` (the default, omitted on the wire): the group is
    /// deleted then.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retain: bool,
    /// Position among the project's top-level blocks, in the worktrees' key
    /// space; absent = its creation time ([`WorktreeGroup::order_key`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<i64>,
    /// Creation time.
    pub created_at: Timestamp,
}

impl WorktreeGroup {
    /// Sort key among the project's top-level blocks (see [`TopBlock`]).
    #[must_use]
    pub fn order_key(&self) -> i64 {
        self.rank.unwrap_or(self.created_at.as_millis())
    }
}

/// One entry of a project's top level: a group or an ungrouped worktree.
/// Top-level blocks sort by `(key, kind, id)`, where a group sorts before a
/// worktree with the same key, so a group created for a worktree (which takes
/// that worktree's key) appears where the worktree was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopBlock {
    /// A group.
    Group(WorktreeGroupId),
    /// A worktree in no group.
    Worktree(WorktreeId),
}

impl TopBlock {
    /// The tie-breaking part of the sort key after the order key: groups
    /// first, then by id.
    #[must_use]
    pub fn tiebreak(&self) -> (u8, [u8; 16]) {
        match self {
            Self::Group(id) => (0, *id.as_uuid().as_bytes()),
            Self::Worktree(id) => (1, *id.as_uuid().as_bytes()),
        }
    }
}

/// Where a worktree lands when it joins or leaves a group
/// (`set_worktree_group.position`): next to `anchor`, which must be a member
/// of the destination group (a `worktree` anchor) or, when the worktree leaves
/// every group, one of the project's top-level blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupPosition {
    /// The block it lands next to.
    pub anchor: TopBlock,
    /// Which side of `anchor`.
    pub place: crate::order::Place,
}

/// Names a group in a request: its id (`grp_…`), or a label matched by
/// [`label_key`] within the project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupRef {
    /// By id.
    Id(WorktreeGroupId),
    /// By label text, as typed.
    Label(String),
}

impl GroupRef {
    /// Reads `text` as an id when it parses as one, else as a label.
    #[must_use]
    pub fn parse(text: &str) -> Self {
        text.trim()
            .parse::<WorktreeGroupId>()
            .map_or_else(|_| Self::Label(text.to_owned()), Self::Id)
    }
}

#[cfg(test)]
mod tests {
    use super::{GroupLabel, InvalidGroupLabel};
    use crate::WorktreeGroupId;

    #[test]
    fn label_rejects_case_folded_group_ids() {
        let id = WorktreeGroupId::new().to_string();
        let body = &id[4..];

        for prefix in ["GRP_", "Grp_"] {
            let label = format!("{prefix}{body}");
            assert_eq!(
                GroupLabel::parse(&label),
                Err(InvalidGroupLabel::LooksLikeId),
                "label: {label}"
            );
        }

        let label = GroupLabel::parse("Mixed Case").unwrap();
        assert_eq!(label.as_str(), "Mixed Case");
    }
}
