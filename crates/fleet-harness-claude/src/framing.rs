//! Byte-level NDJSON framing for the CLI's stdout.
//!
//! Lines end at `\n` only (never U+2028/U+2029, which are legal inside JSON
//! strings), are length-bounded, and are handed out as raw bytes so the caller
//! decides how to parse them. The reader keeps a partially received line in
//! `self`, which makes [`LineReader::next_line`] cancel-safe: it can sit in a
//! `select!` branch and be dropped without losing bytes.

use std::io;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

/// Capacity of the underlying buffered reader. Small on purpose: the daemon
/// budgets about 64 KB of memory per session, and large lines are assembled
/// in `partial` regardless.
const READ_BUF_BYTES: usize = 16 * 1024;
/// Recycled line buffers larger than this are dropped instead of kept.
const MAX_RECYCLED_CAPACITY: usize = 1024 * 1024;

/// Why reading a line failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FrameError {
    /// A line exceeded the configured cap. Session-fatal: the stream is no
    /// longer trustworthy and the process should be stopped.
    #[error("stdout line exceeded {limit} bytes")]
    TooLong {
        /// The configured cap.
        limit: usize,
    },
    /// The pipe failed.
    #[error("reading stdout: {0}")]
    Io(#[from] io::Error),
}

/// Bounded `\n`-delimited line reader.
#[derive(Debug)]
pub(crate) struct LineReader<R> {
    inner: BufReader<R>,
    partial: Vec<u8>,
    spare: Option<Vec<u8>>,
    max_line: usize,
}

impl<R: AsyncRead + Unpin> LineReader<R> {
    /// A reader that rejects lines longer than `max_line` bytes.
    pub(crate) fn new(reader: R, max_line: usize) -> Self {
        Self {
            inner: BufReader::with_capacity(READ_BUF_BYTES, reader),
            partial: Vec::new(),
            spare: None,
            max_line,
        }
    }

    /// Next line without its terminator (`\r` stripped too), `None` at EOF.
    /// A final unterminated line is delivered; empty lines are returned as
    /// empty vectors.
    ///
    /// Cancel-safe.
    pub(crate) async fn next_line(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        loop {
            let chunk = self.inner.fill_buf().await?;
            if chunk.is_empty() {
                if self.partial.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(self.take_line()));
            }
            if let Some(end) = chunk.iter().position(|&b| b == b'\n') {
                if self.partial.len() + end > self.max_line {
                    return Err(FrameError::TooLong {
                        limit: self.max_line,
                    });
                }
                self.partial.extend_from_slice(&chunk[..end]);
                self.inner.consume(end + 1);
                return Ok(Some(self.take_line()));
            }
            let n = chunk.len();
            if self.partial.len() + n > self.max_line {
                return Err(FrameError::TooLong {
                    limit: self.max_line,
                });
            }
            self.partial.extend_from_slice(chunk);
            self.inner.consume(n);
        }
    }

    /// Hands a processed line buffer back for reuse.
    pub(crate) fn recycle(&mut self, mut line: Vec<u8>) {
        if line.capacity() <= MAX_RECYCLED_CAPACITY {
            line.clear();
            self.spare = Some(line);
        }
    }

    fn take_line(&mut self) -> Vec<u8> {
        let next = self.spare.take().unwrap_or_default();
        let mut line = std::mem::replace(&mut self.partial, next);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        line
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    async fn lines_of(input: &[u8], max: usize) -> Vec<Result<Vec<u8>, String>> {
        let (mut tx, rx) = tokio::io::duplex(1024);
        let data = input.to_vec();
        tokio::spawn(async move {
            // Dribble in small pieces to exercise chunk boundaries.
            for piece in data.chunks(7) {
                if tx.write_all(piece).await.is_err() {
                    return;
                }
            }
        });
        let mut reader = LineReader::new(rx, max);
        let mut out = Vec::new();
        loop {
            match reader.next_line().await {
                Ok(Some(l)) => out.push(Ok(l)),
                Ok(None) => break,
                Err(e) => {
                    out.push(Err(e.to_string()));
                    break;
                }
            }
        }
        out
    }

    #[tokio::test]
    async fn splits_on_lf_only_and_keeps_u2028() {
        let input = "{\"a\":\"x\u{2028}y\u{2029}z\"}\n{\"b\":1}\r\n\n{\"c\":2}";
        let lines = lines_of(input.as_bytes(), 1024).await;
        let lines: Vec<String> = lines
            .into_iter()
            .map(|l| String::from_utf8(l.unwrap()).unwrap())
            .collect();
        assert_eq!(
            lines,
            vec![
                "{\"a\":\"x\u{2028}y\u{2029}z\"}",
                "{\"b\":1}",
                "",
                "{\"c\":2}"
            ]
        );
    }

    #[tokio::test]
    async fn rejects_oversize_line_with_and_without_terminator() {
        let long = vec![b'a'; 100];
        let mut with_nl = long.clone();
        with_nl.push(b'\n');
        let r = lines_of(&with_nl, 50).await;
        assert!(matches!(r.as_slice(), [Err(e)] if e.contains("exceeded 50 bytes")));
        let r = lines_of(&long, 50).await;
        assert!(matches!(r.as_slice(), [Err(_)]));
        // Exactly at the cap is fine.
        let ok = lines_of(&[b"a".repeat(50).as_slice(), b"\n"].concat(), 50).await;
        assert!(matches!(ok.as_slice(), [Ok(l)] if l.len() == 50));
    }

    #[tokio::test]
    async fn is_cancel_safe_across_a_split_line() {
        let (mut tx, rx) = tokio::io::duplex(64);
        let mut reader = LineReader::new(rx, 1024);
        tx.write_all(b"{\"par").await.unwrap();
        // Drop the read future while the line is incomplete.
        let timed =
            tokio::time::timeout(std::time::Duration::from_millis(20), reader.next_line()).await;
        assert!(timed.is_err());
        tx.write_all(b"tial\":true}\n").await.unwrap();
        let line = reader.next_line().await.unwrap().unwrap();
        assert_eq!(line, b"{\"partial\":true}");
    }
}
