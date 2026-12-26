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

/// Reports whether `name` uses a Windows reserved DOS device name
/// (`CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`-`COM9`,
/// `LPT0`-`LPT9`, including superscript digits U+00B9..=U+00B3), matching
/// the stem before any `.` after stripping trailing `.` and spaces.
#[must_use]
pub fn is_windows_reserved_name(name: &str) -> bool {
    let trimmed = name.trim_end_matches(['.', ' ']);
    let stem = trimmed.split_once('.').map_or(trimmed, |(s, _)| s);
    let stem = stem.trim_end_matches(' ');
    if ["con", "prn", "aux", "nul", "conin$", "conout$"]
        .iter()
        .any(|reserved| stem.eq_ignore_ascii_case(reserved))
    {
        return true;
    }
    let mut chars = stem.get(3..).unwrap_or("").chars();
    let (Some(ch), None) = (chars.next(), chars.next()) else {
        return false;
    };
    let sup = matches!(ch, '\u{00B9}' | '\u{00B2}' | '\u{00B3}');
    let head = &stem.as_bytes()[..3];
    (head.eq_ignore_ascii_case(b"com") && (matches!(ch, '1'..='9') || sup))
        || (head.eq_ignore_ascii_case(b"lpt") && (ch.is_ascii_digit() || sup))
}

fn is_valid_slug_syntax(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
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

    /// Generates a random slug fitting within `max_len` bytes.
    #[must_use]
    pub fn generate_max_len(max_len: usize) -> Option<Self> {
        let fit: Vec<_> = WORDS.iter().filter(|w| w.len() + 5 <= max_len).collect();
        let (mut r, a) = (rand::rng(), SUFFIX_ALPHABET);
        let mut s = CompactString::from(**fit.get(r.random_range(0..fit.len().max(1)))?);
        s.push('-');
        (0..4).for_each(|_| s.push(char::from(a[r.random_range(0..a.len())])));
        Some(Self(s))
    }

    /// Accepts a caller-provided slug if it is safe as a path segment and git
    /// branch component: 1-64 chars of `[a-z0-9-]`, not starting or ending
    /// with `-` (and on Windows, not a reserved DOS device name).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Self::parse_reason(s).ok()
    }

    /// Validates a caller-provided slug and returns a diagnostic reason on
    /// rejection.
    pub fn parse_reason(s: &str) -> Result<Self, &'static str> {
        if !is_valid_slug_syntax(s) {
            return Err("expected 1-64 chars of [a-z0-9-], not starting or ending with `-`");
        }
        #[cfg(windows)]
        if is_windows_reserved_name(s) {
            return Err("name is a Windows reserved device name");
        }
        Ok(Self(CompactString::from(s)))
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
        is_valid_slug_syntax(&s)
            .then_some(Self(s))
            .ok_or(InvalidSlug)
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
        for bad in ["", "-a", "a-", "A", "a/b", "a b", "..", &"a".repeat(65)] {
            assert_eq!(Slug::parse(bad), None, "{bad:?}");
            let reason = Slug::parse_reason(bad).unwrap_err();
            assert!(reason.contains("1-64 chars"), "{bad:?}: {reason}");
        }
        for reserved in [
            "con", "prn", "aux", "nul", "com1", "com9", "lpt0", "lpt1", "lpt9",
        ] {
            #[cfg(windows)]
            {
                assert_eq!(Slug::parse(reserved), None, "{reserved:?}");
                let reason = Slug::parse_reason(reserved).unwrap_err();
                assert!(
                    reason.contains("Windows reserved device name"),
                    "{reserved:?}: {reason}"
                );
            }
            #[cfg(not(windows))]
            {
                assert_eq!(
                    Slug::parse(reserved).as_ref().map(Slug::as_str),
                    Some(reserved),
                    "{reserved:?}"
                );
            }
        }
        for ok in [
            "feature-42",
            "con2",
            "console",
            "null",
            "com0",
            "com10",
            "lpt10",
            "my-con",
            "con-1",
            "aux-helper",
        ] {
            assert!(Slug::parse(ok).is_some(), "{ok:?}");
        }
    }

    #[test]
    fn windows_reserved_name_matches_stems_and_extensions() {
        for reserved in [
            "CON",
            "PrN",
            "AUX",
            "nul",
            "con.txt",
            "NUL.tar.gz",
            "aux.tar.gz",
            "NUL.",
            "NUL . . ",
            "com1.",
            "aux ",
            "prn .txt",
            "con..txt",
            "COM1",
            "com9.log",
            "LPT0",
            "lpt1",
            "lpt9.dat",
            "CONIN$",
            "conout$.txt",
            "com\u{00B9}",
            "COM\u{00B2}.txt",
            "lpt\u{00B3}.md",
        ] {
            assert!(is_windows_reserved_name(reserved), "{reserved:?}");
        }
        for safe in [
            "",
            ".",
            "..",
            ".con",
            " con",
            "con2",
            "console",
            "null",
            "com0",
            "com10",
            "lpt10",
            "my-con",
            "aux_1",
            "file-con.txt",
            "foo.",
            "foo ",
            "com1a",
            "com\u{00B2}x",
            "a\u{00E9}b",
            "a.txt",
        ] {
            assert!(!is_windows_reserved_name(safe), "{safe:?}");
        }
    }

    #[test]
    fn deserialize_validates() {
        for bad in ["\"../x\"", "\"UPPER\"", "\"\"", "\"-a\""] {
            assert!(serde_json::from_str::<Slug>(bad).is_err(), "{bad}");
        }
        assert_eq!(
            serde_json::from_str::<Slug>("\"ok-1\"").unwrap().as_str(),
            "ok-1"
        );
        for existing in ["aux", "con", "com1", "lpt0"] {
            #[cfg(windows)]
            assert_eq!(Slug::parse(existing), None, "{existing}");
            #[cfg(not(windows))]
            assert!(Slug::parse(existing).is_some(), "{existing}");
            let decoded: Slug = serde_json::from_str(&format!("\"{existing}\"")).unwrap();
            assert_eq!(decoded.as_str(), existing);
        }
    }
}
