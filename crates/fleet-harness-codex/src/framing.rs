//! LF-delimited framing over a byte stream.
//!
//! Splits on the byte `0x0A` only. Never on U+2028 / U+2029 (which are legal
//! raw inside JSON strings and which line readers that split on Unicode line
//! separators turn into dropped replies), never on `\r` alone; one trailing
//! `\r` is stripped (CRLF tolerance). The line length is bounded: an oversized
//! line is discarded as it streams in, without buffering it, and reported once.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

/// Initial and incremental read size.
const READ_CHUNK: usize = 16 * 1024;

/// How many leading bytes of a discarded line are kept for diagnostics.
const OVERSIZED_PREFIX: usize = 160;

/// One framing event.
#[derive(Debug, PartialEq, Eq)]
pub enum Next<'a> {
    /// A complete line (without the terminator).
    Line(&'a [u8]),
    /// A line exceeded the limit; its remaining bytes are being discarded.
    /// Reported once per oversized line, as soon as the limit is crossed.
    Oversized {
        /// The first bytes of the line, for diagnostics.
        prefix: &'a [u8],
    },
    /// End of stream.
    Eof,
}

/// Bounded LF line reader.
#[derive(Debug)]
pub struct LineReader<R> {
    inner: R,
    buf: Vec<u8>,
    /// Start of the unconsumed region of `buf`.
    start: usize,
    /// Everything in `buf[start..scanned]` is known to contain no `\n`.
    scanned: usize,
    max_line: usize,
    /// Dropping bytes until the next `\n` (inside an oversized line).
    discarding: bool,
    /// `buf` must be reset before the next read (after reporting `Oversized`).
    reset_pending: bool,
    eof: bool,
}

impl<R: AsyncRead + Unpin> LineReader<R> {
    /// A reader that refuses lines longer than `max_line` bytes.
    pub fn new(inner: R, max_line: usize) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(READ_CHUNK),
            start: 0,
            scanned: 0,
            max_line,
            discarding: false,
            reset_pending: false,
            eof: false,
        }
    }

    /// The underlying reader (tests read the remaining bytes after a close).
    #[cfg(test)]
    pub(crate) fn inner_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    /// Reads the next framing event.
    ///
    /// Cancel-safe: dropping the future between reads loses no bytes.
    pub async fn next(&mut self) -> io::Result<Next<'_>> {
        loop {
            if self.reset_pending {
                self.buf.clear();
                self.start = 0;
                self.scanned = 0;
                self.reset_pending = false;
            }
            // 1. Is there a complete line in what we already have?
            if let Some(offset) = self.buf[self.scanned..].iter().position(|&b| b == b'\n') {
                let end = self.scanned + offset;
                let start = self.start;
                self.start = end + 1;
                self.scanned = self.start;
                if self.discarding {
                    // Tail of an oversized line: swallow it.
                    self.discarding = false;
                    continue;
                }
                let mut line = &self.buf[start..end];
                if let Some(stripped) = line.strip_suffix(b"\r") {
                    line = stripped;
                }
                if line.len() > self.max_line {
                    // The line arrived whole in one read; still refuse it.
                    return Ok(Next::Oversized {
                        prefix: &line[..line.len().min(OVERSIZED_PREFIX)],
                    });
                }
                return Ok(Next::Line(line));
            }
            self.scanned = self.buf.len();

            // 2. No newline yet. Enforce the bound on the pending partial line.
            if self.discarding {
                self.buf.clear();
                self.start = 0;
                self.scanned = 0;
            } else if self.buf.len() - self.start > self.max_line {
                self.discarding = true;
                self.reset_pending = true;
                let begin = self.start;
                let end = (begin + OVERSIZED_PREFIX).min(self.buf.len());
                return Ok(Next::Oversized {
                    prefix: &self.buf[begin..end],
                });
            }

            // 3. Reclaim consumed space, then read more.
            if self.start > 0 && self.start >= self.buf.len() {
                self.buf.clear();
                self.start = 0;
                self.scanned = 0;
            } else if self.start > READ_CHUNK && self.start * 2 > self.buf.len() {
                self.buf.drain(..self.start);
                self.scanned -= self.start;
                self.start = 0;
            }
            if self.eof {
                // Trailing record without a terminator.
                if self.start < self.buf.len() && !self.discarding {
                    let start = self.start;
                    self.start = self.buf.len();
                    self.scanned = self.start;
                    let mut line = &self.buf[start..];
                    if let Some(stripped) = line.strip_suffix(b"\r") {
                        line = stripped;
                    }
                    return Ok(Next::Line(line));
                }
                return Ok(Next::Eof);
            }
            self.buf.reserve(READ_CHUNK);
            if self.inner.read_buf(&mut self.buf).await? == 0 {
                self.eof = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;

    async fn collect(input: &[u8], max: usize) -> Vec<String> {
        let mut r = LineReader::new(input, max);
        let mut out = Vec::new();
        loop {
            match r.next().await.unwrap() {
                Next::Line(l) => out.push(format!("L:{}", String::from_utf8_lossy(l))),
                Next::Oversized { prefix } => {
                    out.push(format!("O:{}", String::from_utf8_lossy(prefix)));
                }
                Next::Eof => break,
            }
        }
        out
    }

    #[tokio::test]
    async fn splits_on_lf_only_and_strips_one_cr() {
        let lines = collect(b"a\nb\r\nc\r\r\n\n", 64).await;
        assert_eq!(lines, ["L:a", "L:b", "L:c\r", "L:"]);
    }

    #[tokio::test]
    async fn u2028_and_u2029_do_not_split() {
        let text = "{\"t\":\"x\u{2028}y\u{2029}z\"}\n{\"n\":2}\n";
        let lines = collect(text.as_bytes(), 64).await;
        assert_eq!(lines, ["L:{\"t\":\"x\u{2028}y\u{2029}z\"}", "L:{\"n\":2}"]);
    }

    #[tokio::test]
    async fn trailing_unterminated_record_is_delivered() {
        assert_eq!(collect(b"a\nlast", 64).await, ["L:a", "L:last"]);
    }

    #[tokio::test]
    async fn oversized_line_is_reported_once_and_skipped() {
        let mut input = Vec::new();
        input.extend_from_slice(b"ok1\n");
        input.extend(std::iter::repeat_n(b'x', 100_000));
        input.extend_from_slice(b"\nok2\n");
        let lines = collect(&input, 1000).await;
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(lines[0], "L:ok1");
        assert!(lines[1].starts_with("O:xxx"));
        assert_eq!(lines[2], "L:ok2");
    }

    #[tokio::test]
    async fn oversized_line_delivered_whole_in_one_read_is_refused() {
        let mut input = vec![b'y'; 300];
        input.push(b'\n');
        input.extend_from_slice(b"fine\n");
        let lines = collect(&input, 100).await;
        assert!(lines[0].starts_with("O:yyy"));
        assert_eq!(lines[1], "L:fine");
    }

    #[tokio::test]
    async fn memory_stays_bounded_while_discarding() {
        let (mut tx, rx) = tokio::io::duplex(4096);
        let writer = tokio::spawn(async move {
            let chunk = vec![b'z'; 4096];
            for _ in 0..2048 {
                // 8 MiB of one line
                tx.write_all(&chunk).await.unwrap();
            }
            tx.write_all(b"\nafter\n").await.unwrap();
        });
        let mut r = LineReader::new(rx, 1024);
        assert!(matches!(r.next().await.unwrap(), Next::Oversized { .. }));
        assert!(matches!(r.next().await.unwrap(), Next::Line(b"after")));
        assert!(
            r.buf.capacity() < 1024 * 1024,
            "buffer grew to {}",
            r.buf.capacity()
        );
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn handles_lines_split_across_reads() {
        let (mut tx, rx) = tokio::io::duplex(8);
        let writer = tokio::spawn(async move {
            tx.write_all(b"{\"a\":\"hel").await.unwrap();
            tx.write_all(b"lo\"}\n{\"b\"").await.unwrap();
            tx.write_all(b":1}\n").await.unwrap();
        });
        let mut r = LineReader::new(rx, 1024);
        assert!(matches!(
            r.next().await.unwrap(),
            Next::Line(b"{\"a\":\"hello\"}")
        ));
        assert!(matches!(r.next().await.unwrap(), Next::Line(b"{\"b\":1}")));
        assert!(matches!(r.next().await.unwrap(), Next::Eof));
        writer.await.unwrap();
    }
}
