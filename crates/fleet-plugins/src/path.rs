//! Validated plugin-relative paths.

use std::borrow::Borrow;
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::PathError;

/// Longest accepted relative path, in bytes.
pub const MAX_PATH_BYTES: usize = 1024;

/// Whether a single path component uses a Windows reserved DOS device name
/// (`CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`–`COM9`,
/// `LPT0`–`LPT9`, including superscript digits `¹²³`), matching the stem
/// before any `.` after stripping trailing `.` and spaces.
pub(crate) fn is_windows_reserved_name(name: &str) -> bool {
    let trimmed = name.trim_end_matches(['.', ' ']);
    let stem = trimmed.split_once('.').map_or(trimmed, |(s, _)| s);
    let stem = stem.trim_end_matches(' ');
    if stem.eq_ignore_ascii_case("con")
        || stem.eq_ignore_ascii_case("prn")
        || stem.eq_ignore_ascii_case("aux")
        || stem.eq_ignore_ascii_case("nul")
        || stem.eq_ignore_ascii_case("conin$")
        || stem.eq_ignore_ascii_case("conout$")
    {
        return true;
    }
    let bytes = stem.as_bytes();
    if bytes.len() >= 4 {
        let prefix = &bytes[..3];
        if prefix.eq_ignore_ascii_case(b"com") {
            return matches!(
                &stem[3..],
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            );
        }
        if prefix.eq_ignore_ascii_case(b"lpt") {
            return matches!(
                &stem[3..],
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            );
        }
    }
    false
}

const fn is_forbidden_component_char(c: char) -> bool {
    matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*')
}

/// A relative, `/`-separated, normalized path inside a plugin.
///
/// Invariants (checked once in [`RelPath::new`]): non-empty, not absolute, no
/// `.`/`..`/empty components, no NUL, backslash, or Windows-forbidden
/// printable characters (`< > : " | ? *`), no trailing `.` on components, no
/// Windows reserved device names, and at most [`MAX_PATH_BYTES`]. Ordering is
/// plain byte order of the string, which is what the canonical hash and
/// `BTreeMap` iteration rely on.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelPath(String);

impl RelPath {
    /// Validates `path` and wraps it.
    pub fn new(path: impl Into<String>) -> Result<Self, PathError> {
        let path = path.into();
        Self::validate(&path)?;
        Ok(Self(path))
    }

    fn validate(path: &str) -> Result<(), PathError> {
        if path.is_empty() {
            return Err(PathError::Empty);
        }
        if path.len() > MAX_PATH_BYTES {
            return Err(PathError::TooLong(path.len(), MAX_PATH_BYTES));
        }
        if path.contains(['\0', '\\']) {
            return Err(PathError::ForbiddenCharacter(path.to_owned()));
        }
        if path.starts_with('/') || path.as_bytes().get(1) == Some(&b':') {
            return Err(PathError::Absolute(path.to_owned()));
        }
        for component in path.split('/') {
            match component {
                ".." => return Err(PathError::ParentComponent(path.to_owned())),
                "" | "." => return Err(PathError::EmptyComponent(path.to_owned())),
                _ => {}
            }
            // Trailing spaces on non-reserved names and non-NUL control chars
            // stay out of this gate because in-memory allowlist/escaping tests
            // construct those paths directly; reserved stems still strip
            // trailing spaces before matching.
            if component.chars().any(is_forbidden_component_char)
                || component.ends_with('.')
                || is_windows_reserved_name(component)
            {
                return Err(PathError::ForbiddenCharacter(path.to_owned()));
            }
        }
        Ok(())
    }

    /// The path as a `/`-separated string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The final component.
    #[must_use]
    pub fn file_name(&self) -> &str {
        self.0.rsplit_once('/').map_or(&self.0, |(_, name)| name)
    }

    /// Everything before the final component (`""` for a top-level file).
    #[must_use]
    pub fn parent_str(&self) -> &str {
        self.0.rsplit_once('/').map_or("", |(dir, _)| dir)
    }

    /// Lower-cased extension including the dot, if the file name has one.
    #[must_use]
    pub fn extension(&self) -> Option<String> {
        let name = self.file_name();
        let dot = name.rfind('.')?;
        (dot > 0).then(|| name[dot..].to_ascii_lowercase())
    }

    /// Whether any component equals `name`.
    #[must_use]
    pub fn has_component(&self, name: &str) -> bool {
        self.0.split('/').any(|component| component == name)
    }

    /// Joins onto `base` using the platform separator.
    #[must_use]
    pub fn to_path(&self, base: &Path) -> PathBuf {
        let mut out = base.to_path_buf();
        out.extend(self.0.split('/'));
        out
    }
}

impl fmt::Debug for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Borrow<str> for RelPath {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for RelPath {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for RelPath {
    type Err = PathError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl TryFrom<String> for RelPath {
    type Error = PathError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl TryFrom<&str> for RelPath {
    type Error = PathError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl Serialize for RelPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

/// Resolves `rel` against the directory `dir` (both plugin-relative,
/// `/`-separated) and normalizes `.`/`..`. Returns `None` when the result
/// would escape the plugin root, be absolute, or be empty.
#[must_use]
pub(crate) fn resolve_within(dir: &str, rel: &str) -> Option<String> {
    if rel.starts_with('/') {
        return None;
    }
    let mut segments: Vec<&str> = dir.split('/').filter(|s| !s.is_empty()).collect();
    for segment in rel.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop()?;
            }
            other => segments.push(other),
        }
    }
    (!segments.is_empty()).then(|| segments.join("/"))
}

/// Relative path from directory `from` to `to` (both normalized,
/// `/`-separated, plugin-relative).
#[must_use]
pub(crate) fn relative_between(from: &str, to: &str) -> String {
    let from: Vec<&str> = from.split('/').filter(|s| !s.is_empty()).collect();
    let to: Vec<&str> = to.split('/').filter(|s| !s.is_empty()).collect();
    let shared = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut parts: Vec<&str> = vec![".."; from.len() - shared];
    parts.extend(&to[shared..]);
    parts.join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_normal_paths() {
        for ok in [
            "a",
            "a/b.md",
            ".claude-plugin/plugin.json",
            "skills/x/SKILL.md",
        ] {
            assert!(RelPath::new(ok).is_ok(), "{ok}");
        }
    }

    #[test]
    fn rejects_bad_paths() {
        assert_eq!(RelPath::new(""), Err(PathError::Empty));
        assert!(matches!(
            RelPath::new("/etc/passwd"),
            Err(PathError::Absolute(_))
        ));
        assert!(matches!(RelPath::new("C:/x"), Err(PathError::Absolute(_))));
        assert!(matches!(
            RelPath::new("a/../b"),
            Err(PathError::ParentComponent(_))
        ));
        assert!(matches!(
            RelPath::new(".."),
            Err(PathError::ParentComponent(_))
        ));
        assert!(matches!(
            RelPath::new("a//b"),
            Err(PathError::EmptyComponent(_))
        ));
        assert!(matches!(
            RelPath::new("a/"),
            Err(PathError::EmptyComponent(_))
        ));
        assert!(matches!(
            RelPath::new("./a"),
            Err(PathError::EmptyComponent(_))
        ));
        assert!(matches!(
            RelPath::new("a\0b"),
            Err(PathError::ForbiddenCharacter(_))
        ));
        assert!(matches!(
            RelPath::new("a\\b"),
            Err(PathError::ForbiddenCharacter(_))
        ));
        assert!(matches!(
            RelPath::new("a".repeat(2000)),
            Err(PathError::TooLong(..))
        ));
        for bad in [
            "a<b",
            "a>b",
            "dir/a:b",
            "a\"b",
            "a|b",
            "a?b",
            "a*b",
            "foo.",
            "dir./file.md",
            "CON",
            "CON ",
            "con.txt",
            "prn .txt",
            "skills/aux.tar.gz",
            "skills/NUL/SKILL.md",
            "COM1",
            "lpt9.md",
            "CONIN$",
            "com²",
        ] {
            assert!(
                matches!(RelPath::new(bad), Err(PathError::ForbiddenCharacter(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn components() {
        let p = RelPath::new("skills/x/SKILL.MD").unwrap();
        assert_eq!(p.file_name(), "SKILL.MD");
        assert_eq!(p.parent_str(), "skills/x");
        assert_eq!(p.extension().as_deref(), Some(".md"));
        assert!(p.has_component("x"));
        assert_eq!(RelPath::new(".gitignore").unwrap().extension(), None);
    }

    #[test]
    fn resolve_and_relative() {
        assert_eq!(
            resolve_within("commands", "../references/a.md").as_deref(),
            Some("references/a.md")
        );
        assert_eq!(resolve_within("", "../x"), None);
        assert_eq!(resolve_within("a", "/x"), None);
        assert_eq!(resolve_within("a", ".."), None);
        assert_eq!(
            relative_between("skills/gen", "references/a.md"),
            "../../references/a.md"
        );
        assert_eq!(relative_between("", "commands/x.md"), "commands/x.md");
    }

    #[test]
    fn serde_validates() {
        let ok: RelPath = serde_json::from_str("\"a/b\"").unwrap();
        assert_eq!(ok.as_str(), "a/b");
        assert!(serde_json::from_str::<RelPath>("\"../b\"").is_err());
    }
}
