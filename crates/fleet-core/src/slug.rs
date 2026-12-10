//! Human-readable slugs used as display names and path segments.
//!
//! A slug is `<word>-<4 base32 chars>`, e.g. `otter-k3vq`. Slugs are aliases:
//! identity is always the typed id. The random suffix gives ~1M combinations
//! per word so collisions are rare, but callers that need uniqueness (paths,
//! branch names) still check and retry.

use std::fmt;

use compact_str::CompactString;
use rand::RngExt as _;
use serde::{Deserialize, Serialize};

const WORDS: &[&str] = &[
    "acorn", "alder", "amber", "aspen", "aster", "badger", "basil", "birch", "bison", "bramble",
    "brook", "canyon", "cedar", "comet", "coral", "cove", "crane", "cricket", "cypress", "dahlia",
    "delta", "dune", "eagle", "ember", "fern", "finch", "fjord", "flint", "fox", "gale", "garnet",
    "gecko", "glacier", "granite", "grove", "harbor", "hazel", "heron", "hollow", "ibis", "iris",
    "jade", "jasper", "juniper", "kelp", "kestrel", "lagoon", "larch", "lark", "laurel", "lichen",
    "linden", "lotus", "lynx", "maple", "marsh", "meadow", "mesa", "moss", "nebula", "nettle",
    "nova", "oak", "ocelot", "onyx", "orchid", "osprey", "otter", "owl", "pebble", "pine",
    "plover", "poppy", "prairie", "quail", "quartz", "raven", "reed", "ridge", "river", "robin",
    "rowan", "sage", "sequoia", "shale", "sierra", "slate", "sparrow", "spruce", "summit", "swift",
    "sycamore", "talon", "thistle", "thorn", "tide", "tundra", "umber", "valley", "vireo",
    "walnut", "willow", "wren", "yarrow", "yew", "zephyr",
];

const SUFFIX_ALPHABET: &[u8] = b"0123456789abcdefghjkmnpqrstvwxyz";

/// Whether `name` uses a Windows reserved DOS device name (`CON`, `PRN`,
/// `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`–`COM9`, `LPT0`–`LPT9`, including
/// superscript digits `¹²³`), matching the stem before any `.` after stripping
/// trailing `.` and spaces.
#[must_use]
pub fn is_windows_reserved_name(name: &str) -> bool {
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

/// A short human-readable alias, unique-ish by construction.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "CompactString", into = "CompactString")]
pub struct Slug(CompactString);

impl Slug {
    /// Generates a random slug.
    #[must_use]
    pub fn generate() -> Self {
        let mut rng = rand::rng();
        let word = WORDS[rng.random_range(0..WORDS.len())];
        let mut s = CompactString::with_capacity(word.len() + 5);
        s.push_str(word);
        s.push('-');
        for _ in 0..4 {
            s.push(char::from(
                SUFFIX_ALPHABET[rng.random_range(0..SUFFIX_ALPHABET.len())],
            ));
        }
        Self(s)
    }

    /// Accepts a caller-provided slug if it is safe as a path segment and git
    /// branch component: 1–64 chars of `[a-z0-9-]`, not starting or ending
    /// with `-`, and not a Windows reserved device name.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        let ok = (1..=64).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !s.starts_with('-')
            && !s.ends_with('-')
            && !is_windows_reserved_name(s);
        ok.then(|| Self(CompactString::from(s)))
    }

    /// The slug text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<CompactString> for Slug {
    type Error = InvalidSlug;

    fn try_from(s: CompactString) -> Result<Self, Self::Error> {
        Self::parse(&s).ok_or(InvalidSlug)
    }
}

impl From<Slug> for CompactString {
    fn from(slug: Slug) -> Self {
        slug.0
    }
}

/// Error for text that is not a valid [`Slug`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid slug: expected 1-64 chars of [a-z0-9-], not starting or ending with '-'")]
pub struct InvalidSlug;

impl fmt::Display for Slug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_slugs_are_valid() {
        for _ in 0..500 {
            let s = Slug::generate();
            assert_eq!(Slug::parse(s.as_str()), Some(s));
        }
    }

    #[test]
    fn parse_rejects_unsafe_input() {
        for bad in [
            "",
            "-a",
            "a-",
            "A",
            "a/b",
            "a b",
            "..",
            &"a".repeat(65),
            "con",
            "prn",
            "aux",
            "nul",
            "com1",
            "com9",
            "lpt1",
            "lpt9",
        ] {
            assert_eq!(Slug::parse(bad), None, "{bad:?}");
        }
        for ok in ["feature-42", "console", "con-1", "com10", "aux-helper"] {
            assert!(Slug::parse(ok).is_some(), "{ok:?}");
        }
    }

    #[test]
    fn windows_reserved_name_matches_stems_and_extensions() {
        for reserved in [
            "CON",
            "con.txt",
            "aux.tar.gz",
            "NUL.",
            "prn .txt",
            "COM1",
            "com9.log",
            "LPT0",
            "lpt9.dat",
            "CONIN$",
            "conout$.txt",
            "com¹",
            "lpt³.md",
        ] {
            assert!(is_windows_reserved_name(reserved), "{reserved:?}");
        }
        for safe in ["console", "file-con.txt", "com10", "aux_ext", "a.txt", ""] {
            assert!(!is_windows_reserved_name(safe), "{safe:?}");
        }
    }

    #[test]
    fn deserialize_validates() {
        assert!(serde_json::from_str::<Slug>("\"../x\"").is_err());
        assert_eq!(
            serde_json::from_str::<Slug>("\"ok-1\"").unwrap().as_str(),
            "ok-1"
        );
    }
}
