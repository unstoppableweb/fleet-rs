//! Plugin layouts and detection.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::filemap::FileMap;

/// Where a plugin's manifest lives and how its parts are named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    /// agent-plugins' authoring layout: `plugins/<name>/` with `plugin.yaml`,
    /// no generated manifests, and `{% if claude %}` conditionals in markdown.
    Source,
    /// Claude Code layout: `.claude-plugin/plugin.json`.
    Claude,
    /// Codex layout: `.codex-plugin/plugin.json`.
    Codex,
    /// Antigravity layout: `plugin.json` or `.antigravity-plugin/plugin.json`.
    Agy,
}

impl Layout {
    /// All layouts in canonical order.
    pub const ALL: [Self; 4] = [Self::Claude, Self::Codex, Self::Source, Self::Agy];

    /// The canonical file whose presence identifies this layout.
    #[must_use]
    pub const fn marker_path(self) -> &'static str {
        self.marker_paths()[0]
    }

    /// Marker paths in order of precedence.
    #[must_use]
    pub const fn marker_paths(self) -> &'static [&'static str] {
        match self {
            Self::Source => &["plugin.yaml"],
            Self::Claude => &[".claude-plugin/plugin.json"],
            Self::Codex => &[".codex-plugin/plugin.json"],
            Self::Agy => &["plugin.json", ".antigravity-plugin/plugin.json"],
        }
    }

    pub(crate) fn manifest_path(self, files: &FileMap) -> Option<&'static str> {
        self.marker_paths()
            .iter()
            .copied()
            .find(|path| files.contains_key(*path))
    }

    /// Short lowercase name.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }

    const fn bit(self) -> u8 {
        match self {
            Self::Claude => 1,
            Self::Codex => 2,
            Self::Source => 4,
            Self::Agy => 8,
        }
    }
}

impl fmt::Display for Layout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A set of [`Layout`]s (a plugin directory can carry several manifests).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct LayoutSet(u8);

impl LayoutSet {
    /// The empty set.
    pub const EMPTY: Self = Self(0);

    /// A set containing only `layout`.
    #[must_use]
    pub const fn of(layout: Layout) -> Self {
        Self(layout.bit())
    }

    /// Whether `layout` is in the set.
    #[must_use]
    pub const fn contains(self, layout: Layout) -> bool {
        self.0 & layout.bit() != 0
    }

    /// Adds `layout`.
    #[must_use]
    pub const fn with(self, layout: Layout) -> Self {
        Self(self.0 | layout.bit())
    }

    /// Whether no layout is present.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Members in canonical order (Claude, Codex, Source, Antigravity).
    pub fn iter(self) -> impl Iterator<Item = Layout> {
        Layout::ALL.into_iter().filter(move |l| self.contains(*l))
    }

    /// The only member, if there is exactly one.
    #[must_use]
    pub fn single(self) -> Option<Layout> {
        let mut it = self.iter();
        let first = it.next()?;
        it.next().is_none().then_some(first)
    }

    /// Wire form (the bit mask) for persistence.
    #[must_use]
    pub const fn bits(self) -> u8 {
        self.0
    }

    /// Rebuilds from [`Self::bits`], dropping unknown bits.
    #[must_use]
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits & 0b1111)
    }
}

impl fmt::Debug for LayoutSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl fmt::Display for LayoutSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for layout in self.iter() {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            f.write_str(layout.name())?;
        }
        Ok(())
    }
}

impl Serialize for LayoutSet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

impl<'de> Deserialize<'de> for LayoutSet {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let layouts = Vec::<Layout>::deserialize(deserializer)?;
        Ok(layouts.into_iter().fold(Self::EMPTY, Self::with))
    }
}

/// Which layouts' marker files are present in `files`.
#[must_use]
pub fn detect_layouts(files: &FileMap) -> LayoutSet {
    Layout::ALL
        .into_iter()
        .filter(|layout| layout.manifest_path(files).is_some())
        .fold(LayoutSet::EMPTY, LayoutSet::with)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::path::RelPath;

    fn map(paths: &[&str]) -> FileMap {
        paths
            .iter()
            .map(|p| (RelPath::new(*p).unwrap(), Bytes::from_static(b"{}")))
            .collect()
    }

    #[test]
    fn detects_each_layout() {
        assert_eq!(
            detect_layouts(&map(&[".claude-plugin/plugin.json"])).single(),
            Some(Layout::Claude)
        );
        assert_eq!(
            detect_layouts(&map(&[".codex-plugin/plugin.json"])).single(),
            Some(Layout::Codex)
        );
        assert_eq!(
            detect_layouts(&map(&["plugin.yaml"])).single(),
            Some(Layout::Source)
        );
        assert!(detect_layouts(&map(&["README.md"])).is_empty());
    }

    #[test]
    fn detects_dual_layout() {
        let set = detect_layouts(&map(&[
            ".claude-plugin/plugin.json",
            ".codex-plugin/plugin.json",
        ]));
        assert!(set.contains(Layout::Claude) && set.contains(Layout::Codex));
        assert_eq!(set.single(), None);
        assert_eq!(set.to_string(), "claude, codex");
    }

    #[test]
    fn markers_in_subdirs_do_not_count() {
        assert!(
            detect_layouts(&map(&["sub/plugin.yaml", "sub/.claude-plugin/plugin.json"])).is_empty()
        );
    }

    #[test]
    fn set_roundtrips_through_serde_and_bits() {
        let set = LayoutSet::of(Layout::Claude)
            .with(Layout::Source)
            .with(Layout::Agy);
        let json = serde_json::to_string(&set).unwrap();
        assert_eq!(json, r#"["claude","source","agy"]"#);
        assert_eq!(serde_json::from_str::<LayoutSet>(&json).unwrap(), set);
        assert_eq!(LayoutSet::from_bits(set.bits()), set);
    }
}
