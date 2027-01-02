//! Output primitives: JSON lines, aligned tables, relative times.
//!
//! Everything writes through `Write` (never `println!`), so a closed pipe
//! (`fleet ... | head`) is an ordinary error that `main` treats as success
//! instead of a panic.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::{self, Write as _};

use fleet_core::Timestamp;
use serde::Serialize;

/// Writes `value` as one line of compact JSON, streamed (never a copy of
/// the whole output), with DEL and the C1 controls escaped.
pub(crate) fn json<T: Serialize + ?Sized>(value: &T) -> io::Result<()> {
    json_to(io::stdout().lock(), value)
}

/// [`json`] to any writer. A write error comes back as the writer's own
/// `io::Error` (a closed pipe stays `BrokenPipe`, which `main` treats as
/// success), not wrapped in the serializer's error.
fn json_to<W: io::Write, T: Serialize + ?Sized>(inner: W, value: &T) -> io::Result<()> {
    let mut out = EscapeControls { inner, lead: false };
    serde_json::to_writer(&mut out, value).map_err(io::Error::from)?;
    out.finish()?;
    out.inner.write_all(b"\n")
}

/// A writer that passes JSON text through with DEL and the C1 controls
/// escaped as `\uXXXX` (see [`escape_controls`]). DEL is one byte; a C1
/// control is `0xC2` and a byte `0x80..=0x9F`, so a `0xC2` that ends one
/// write is held until the next byte arrives.
struct EscapeControls<W> {
    inner: W,
    /// The last byte written was a held `0xC2`.
    lead: bool,
}

impl<W: io::Write> EscapeControls<W> {
    /// Writes a `0xC2` still held (valid UTF-8 never ends with one).
    fn finish(&mut self) -> io::Result<()> {
        if std::mem::take(&mut self.lead) {
            self.inner.write_all(&[0xc2])?;
        }
        Ok(())
    }
}

impl<W: io::Write> io::Write for EscapeControls<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut start = 0;
        for (i, &byte) in buf.iter().enumerate() {
            if std::mem::take(&mut self.lead) {
                if (0x80..=0x9f).contains(&byte) {
                    // U+0080..U+009F: the code point is the second byte.
                    write!(self.inner, "\\u{byte:04x}")?;
                    start = i + 1;
                    continue;
                }
                self.inner.write_all(&[0xc2])?;
            }
            match byte {
                0x7f => {
                    self.inner.write_all(&buf[start..i])?;
                    self.inner.write_all(b"\\u007f")?;
                    start = i + 1;
                }
                0xc2 => {
                    self.inner.write_all(&buf[start..i])?;
                    self.lead = true;
                    start = i + 1;
                }
                _ => {}
            }
        }
        self.inner.write_all(&buf[start..])?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// `json` with DEL and the C1 controls escaped as `\uXXXX`. `serde_json`
/// escapes only C0 (JSON allows the others raw), but a terminal acts on
/// them, and the words can come from a harness or a request. They occur
/// only inside strings, so the escape keeps every value.
pub(crate) fn escape_controls(json: &str) -> std::borrow::Cow<'_, str> {
    let raw = |c: char| c == '\u{7f}' || ('\u{80}'..='\u{9f}').contains(&c);
    if !json.chars().any(raw) {
        return std::borrow::Cow::Borrowed(json);
    }
    let mut out = String::with_capacity(json.len() + 8);
    for c in json.chars() {
        if raw(c) {
            let _ = write!(out, "\\u{:04x}", u32::from(c));
        } else {
            out.push(c);
        }
    }
    std::borrow::Cow::Owned(out)
}

/// Whether a terminal acts on `c`: a control code, or a mark that turns the direction of text.
fn acts(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
        )
}

/// `text` with a `?` for each character that a terminal acts on, but the characters of `keep` as
/// they are. A clean text is not copied.
pub(crate) fn safe<'a>(text: &'a str, keep: &str) -> Cow<'a, str> {
    let bad = |c: char| acts(c) && !keep.contains(c);
    if !text.contains(bad) {
        return Cow::Borrowed(text);
    }
    Cow::Owned(text.replace("\r\n", "\n").replace(bad, "?"))
}

/// What [`line`], [`raw`] and [`note`] keep of the characters that a terminal acts on.
const KEEP: &str = "\n\t";

/// Writes `text` followed by a newline.
pub(crate) fn line(text: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(safe(text, KEEP).as_bytes())?;
    out.write_all(b"\n")
}

/// Writes `text` without a newline and flushes (for streaming output).
pub(crate) fn raw(text: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(safe(text, KEEP).as_bytes())?;
    out.flush()
}

/// Writes a line to stderr (diagnostics and progress).
pub(crate) fn note(text: &str) {
    let mut err = io::stderr().lock();
    let _ = err.write_all(safe(text, KEEP).as_bytes());
    let _ = err.write_all(b"\n");
}

/// Writes a line of JSON to stderr, with the rule of [`json`]: every value stays.
pub(crate) fn json_note(json: &str) {
    let mut err = io::stderr().lock();
    let _ = err.write_all(escape_controls(json).as_bytes());
    let _ = err.write_all(b"\n");
}

/// A left-aligned table with two spaces between columns and no trailing
/// padding.
#[derive(Debug)]
pub(crate) struct Table {
    headers: &'static [&'static str],
    pub(crate) rows: Vec<Vec<String>>,
}

impl Table {
    pub(crate) const fn new(headers: &'static [&'static str]) -> Self {
        Self {
            headers,
            rows: Vec::new(),
        }
    }

    pub(crate) fn row(&mut self, cells: Vec<String>) {
        debug_assert_eq!(cells.len(), self.headers.len());
        self.rows.push(cells);
    }

    /// Prints the table, or `empty` when there are no rows.
    pub(crate) fn print(&self, empty: &str) -> io::Result<()> {
        if self.rows.is_empty() {
            return line(empty);
        }
        let mut widths: Vec<usize> = self.headers.iter().map(|h| h.chars().count()).collect();
        for row in &self.rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(cell.chars().count());
            }
        }
        let mut out = io::stdout().lock();
        let mut write_row = |cells: &mut dyn Iterator<Item = &str>| -> io::Result<()> {
            let mut text = String::new();
            for (i, cell) in cells.enumerate() {
                if i > 0 {
                    text.push_str("  ");
                }
                let cell = safe(cell, "");
                text.push_str(&cell);
                let pad = widths[i].saturating_sub(cell.chars().count());
                text.extend(std::iter::repeat_n(' ', pad));
            }
            out.write_all(text.trim_end().as_bytes())?;
            out.write_all(b"\n")
        };
        write_row(&mut self.headers.iter().copied())?;
        for row in &self.rows {
            write_row(&mut row.iter().map(String::as_str))?;
        }
        Ok(())
    }
}

/// "5s ago", "3m ago", "2h ago", "4d ago".
pub(crate) fn ago(at: Timestamp) -> String {
    let secs = Timestamp::now().since(at).as_secs();
    match secs {
        0..=59 => format!("{secs}s ago"),
        60..=3599 => format!("{}m ago", secs / 60),
        3600..=86_399 => format!("{}h ago", secs / 3600),
        _ => format!("{}d ago", secs / 86_400),
    }
}

/// How long ago `at` was, without "ago": `42s`, `3m`, `1h05m`, `2d`.
pub(crate) fn elapsed(at: Timestamp) -> String {
    let secs = Timestamp::now().since(at).as_secs();
    match secs {
        0..=59 => format!("{secs}s"),
        60..=3599 => format!("{}m", secs / 60),
        3600..=86_399 => format!("{}h{:02}m", secs / 3600, secs % 3600 / 60),
        _ => format!("{}d", secs / 86_400),
    }
}

/// `HH:MM:SS` (UTC) of a timestamp.
pub(crate) fn clock(at: Timestamp) -> String {
    let secs = at.as_millis().div_euclid(1000).rem_euclid(86_400);
    format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    )
}

/// `text` cut to `max` characters with an ellipsis.
pub(crate) fn clip(text: &str, max: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(max).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

#[cfg(test)]
mod tests {
    /// Each piece of a stream is safe alone, also if a code is cut between two pieces.
    #[test]
    fn a_terminal_acts_on_no_piece_of_a_text() {
        let codes = "a\u{1b}[2J\u{9b}1m\u{7}\u{8}\u{7f}\r\u{61c}\u{200e}\u{202e}\u{2069}b\n\tc";
        let shown = "a?[2J?1m????????b\n\tc";
        for (at, _) in codes.char_indices() {
            let (first, rest) = codes.split_at(at);
            let pieces = [first, rest].map(|piece| super::safe(piece, super::KEEP));
            assert_eq!(pieces.concat(), shown, "{at}");
        }
        assert_eq!(super::safe("a\r\nb", super::KEEP), "a\nb");
        assert_eq!(super::safe("a\n\tb", ""), "a??b");
        // Joined emoji and other alphabets stay, and a clean text is not copied.
        let clean = "é שלום 👩\u{200d}💻 \u{26a0}\u{fe0f}\n\t|";
        let kept = super::safe(clean, super::KEEP);
        assert!(matches!(kept, std::borrow::Cow::Borrowed(text) if text == clean));
    }

    /// DEL and C1 controls in a string never reach the terminal raw, and the
    /// value reads back the same.
    /// The streamed escape gives the same text as the whole-string one,
    /// also when a C1 control is split across writes.
    #[test]
    fn the_streamed_escape_matches_across_split_writes() {
        use std::io::Write as _;
        let text = serde_json::to_string(&serde_json::json!({
            "id": "a\u{7f}b\u{9b}c\u{a0}d\u{85}"
        }))
        .unwrap();
        let mut out = super::EscapeControls {
            inner: Vec::new(),
            lead: false,
        };
        for byte in text.as_bytes() {
            out.write_all(std::slice::from_ref(byte)).unwrap();
        }
        out.finish().unwrap();
        assert_eq!(
            String::from_utf8(out.inner).unwrap(),
            super::escape_controls(&text)
        );
    }

    /// A pipe closed during JSON output stays a `BrokenPipe`, so `main`
    /// exits 0 without a message.
    #[test]
    fn a_closed_pipe_stays_a_broken_pipe() {
        struct Closed;
        impl std::io::Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let error = super::json_to(Closed, &serde_json::json!({"a": 1})).expect_err("closed");
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(
            crate::report(&anyhow::Error::from(error), false, false),
            (0, None)
        );
    }

    #[test]
    fn json_escapes_del_and_c1_controls() {
        let value = serde_json::json!({"id": "bg\u{7f}\u{9b}31m"});
        let text = serde_json::to_string(&value).unwrap();
        let safe = super::escape_controls(&text);
        assert!(
            !safe
                .chars()
                .any(|c| c == '\u{7f}' || ('\u{80}'..='\u{9f}').contains(&c)),
            "{safe}"
        );
        let back: serde_json::Value = serde_json::from_str(&safe).unwrap();
        assert_eq!(back, value);
    }
}
