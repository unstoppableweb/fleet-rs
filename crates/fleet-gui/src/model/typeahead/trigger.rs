//! Finding the `/` or `$` the user is typing after.
//!
//! A pure function of the text and the caret's byte offset, so the rule is a
//! table of examples (see the tests) and multibyte text cannot panic it.
//!
//! The rule is Canopy's (`useComposerMenu.ts` `findTrigger`), tightened where
//! it was loose:
//!
//! * The trigger is a sigil the harness's [`CommandSyntax`] opens on, at the
//!   start of the text or right after whitespace or one of `( [ {`. A `/` in
//!   the middle of a word (`a/b`, `https://x`, `me@host/path`) never counts.
//! * Between the sigil and the caret there is no whitespace, so typing a space
//!   after the name ends it, and the trigger must be on the caret's line (a
//!   newline is whitespace, so a `/` at the start of a later line works).
//! * The scan looks back at most [`SCAN_LIMIT`] characters.
//! * Canopy keeps scanning past a sigil that is not at a boundary, so
//!   `see /src/main.rs` opens its menu with the query `src/main.rs`; fleet
//!   stops there: a second sigil inside the token means a path or a URL, not a
//!   command.

use std::ops::Range;

use fleet_core::commands::CommandSyntax;

/// Most characters scanned back from the caret.
pub const SCAN_LIMIT: usize = 200;

/// A sigil being typed after, and what was typed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trigger {
    /// Byte range of the sigil and everything after it up to the caret: what
    /// accepting a command replaces.
    pub range: Range<usize>,
    /// The sigil that was typed (`/`, or `$` on a harness that takes it).
    pub sigil: char,
}

impl Trigger {
    /// What was typed after the sigil.
    #[must_use]
    pub fn query<'t>(&self, text: &'t str) -> &'t str {
        text.get(self.range.start + self.sigil.len_utf8()..self.range.end)
            .unwrap_or_default()
    }
}

/// Whether `c` may stand right before a trigger.
fn is_boundary(c: char) -> bool {
    c.is_whitespace() || matches!(c, '(' | '[' | '{')
}

/// The trigger the caret at byte offset `caret` is in, if any.
///
/// `caret` is clamped into the text and moved back onto a character boundary,
/// so any offset (a stale one after an edit, one in the middle of an emoji) is
/// safe.
#[must_use]
pub fn find_trigger(text: &str, caret: usize, syntax: CommandSyntax) -> Option<Trigger> {
    let mut caret = caret.min(text.len());
    while !text.is_char_boundary(caret) {
        caret -= 1;
    }
    let mut before = text[..caret].char_indices().rev();
    for _ in 0..SCAN_LIMIT {
        let (at, c) = before.next()?;
        if c.is_whitespace() {
            return None;
        }
        if syntax.opens_on(c) {
            // The character before the sigil decides: start of text, or a
            // boundary. Anything else is a path or a URL.
            let boundary = before
                .next()
                .is_none_or(|(_, previous)| is_boundary(previous));
            return boundary.then_some(Trigger {
                range: at..caret,
                sigil: c,
            });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const SLASH: CommandSyntax = CommandSyntax::Slash;
    const DOLLAR: CommandSyntax = CommandSyntax::Dollar;

    /// `text` with `|` marking the caret, as (text without the marker, caret).
    fn caret(marked: &str) -> (String, usize) {
        let at = marked.find('|').expect("a caret marker");
        (marked.replacen('|', "", 1), at)
    }

    fn found(marked: &str, syntax: CommandSyntax) -> Option<(String, char)> {
        let (text, at) = caret(marked);
        find_trigger(&text, at, syntax).map(|t| (t.query(&text).to_owned(), t.sigil))
    }

    #[test]
    fn a_sigil_at_the_start_or_after_whitespace_or_an_opener_triggers() {
        for (marked, query) in [
            ("/|", ""),
            ("/re|", "re"),
            ("/review|", "review"),
            ("please /rev|", "rev"),
            ("please\t/rev|", "rev"),
            ("(/rev|", "rev"),
            ("[/rev|", "rev"),
            ("{/rev|", "rev"),
            ("line one\n/rev|", "rev"),
            ("  /rev|", "rev"),
            ("/ud-perf:memory-audit|", "ud-perf:memory-audit"),
        ] {
            assert_eq!(
                found(marked, SLASH),
                Some((query.to_owned(), '/')),
                "{marked}"
            );
        }
    }

    #[test]
    fn a_sigil_inside_a_word_never_triggers() {
        for marked in [
            "a/b|",
            "https://example.com|",
            "me@example.com/path|",
            "src/main.rs|",
            "see /src/main.rs|",
            "1/2|",
            "x/|",
            "path/to/|",
            "word/rev|",
            "\"/rev|",
            "-/rev|",
        ] {
            assert_eq!(found(marked, SLASH), None, "{marked}");
        }
    }

    #[test]
    fn whitespace_between_the_sigil_and_the_caret_ends_it() {
        for marked in ["/review |", "/review x|", "/review\n|", "/ |", "/a b|c"] {
            assert_eq!(found(marked, SLASH), None, "{marked}");
        }
        // The caret in the middle of a token still finds its sigil, and the
        // rest of the token is not part of the query.
        assert_eq!(found("/re|view", SLASH), Some(("re".into(), '/')));
        assert_eq!(
            found("hello /re|view there", SLASH),
            Some(("re".into(), '/'))
        );
    }

    #[test]
    fn the_dollar_sigil_belongs_to_syntaxes_that_take_it() {
        assert_eq!(found("$rev|", SLASH), None);
        assert_eq!(found("$rev|", DOLLAR), Some(("rev".into(), '$')));
        assert_eq!(found("/rev|", DOLLAR), Some(("rev".into(), '/')));
        assert_eq!(found("use $rev|", DOLLAR), Some(("rev".into(), '$')));
        // A dollar amount is not a command: no boundary before the sigil.
        assert_eq!(found("cost is 5$|", DOLLAR), None);
        assert_eq!(found("cost $5/month|", DOLLAR), None);
        // `$` after a `/` mid-token: the second sigil disqualifies the token.
        assert_eq!(found("/a$b|", DOLLAR), None);
    }

    #[test]
    fn the_range_covers_the_sigil_and_the_query_only() {
        let (text, at) = caret("say /re| now");
        let t = find_trigger(&text, at, SLASH).unwrap();
        assert_eq!(&text[t.range.clone()], "/re");
        assert_eq!(t.range, 4..7);
    }

    #[test]
    fn a_selection_free_empty_text_has_no_trigger() {
        assert_eq!(find_trigger("", 0, SLASH), None);
        assert_eq!(find_trigger("hello", 0, SLASH), None);
        assert_eq!(find_trigger("hello", 99, SLASH), None);
    }

    #[test]
    fn multibyte_text_is_safe_at_every_offset() {
        let text = "héllo 日本語 /rév🙂ew and 👨‍👩‍👧 /ok";
        for caret in 0..=text.len() + 3 {
            // Never panics, whatever the offset.
            let _ = find_trigger(text, caret, DOLLAR);
        }
        let at = text.find("/rév🙂ew").unwrap() + "/rév🙂ew".len();
        let t = find_trigger(text, at, SLASH).unwrap();
        assert_eq!(t.query(text), "rév🙂ew");
        // A caret inside the emoji's bytes is moved back onto a boundary.
        let inside = text.find('🙂').unwrap() + 2;
        let t = find_trigger(text, inside, SLASH).unwrap();
        assert_eq!(t.query(text), "rév");
        // A sigil right after CJK text without whitespace is mid-word.
        assert_eq!(find_trigger("日本語/ok", "日本語/ok".len(), SLASH), None);
        // After a full-width space (whitespace) it triggers.
        assert!(find_trigger("日本語\u{3000}/ok", "日本語\u{3000}/ok".len(), SLASH).is_some());
    }

    #[test]
    fn the_scan_is_bounded() {
        let name = "x".repeat(SCAN_LIMIT - 1);
        let ok = format!("/{name}");
        assert!(find_trigger(&ok, ok.len(), SLASH).is_some());
        let too_far = format!("/{name}x");
        assert_eq!(find_trigger(&too_far, too_far.len(), SLASH), None);
        // A huge text without a sigil is still a bounded scan.
        let huge = "y".repeat(1_000_000);
        assert_eq!(find_trigger(&huge, huge.len(), SLASH), None);
    }
}
