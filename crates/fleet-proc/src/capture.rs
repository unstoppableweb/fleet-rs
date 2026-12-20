//! Background stderr drain: bounded ring + rate-limited debug logging.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::ring::Ring;

/// `tracing` target for forwarded child stderr lines.
pub(crate) const STDERR_TARGET: &str = "fleet_proc::stderr";
/// Longest line forwarded to `tracing` (longer lines are truncated there; the
/// ring still has the bytes).
const MAX_LOG_LINE: usize = 2048;
/// Lines forwarded per [`WINDOW`] before the rest are only counted.
const BURST: u32 = 50;
const WINDOW: Duration = Duration::from_secs(1);

/// Shared view of a child's captured stderr.
pub(crate) struct StderrBuf {
    ring: Mutex<Ring>,
    truncated: AtomicBool,
    pub(crate) private: bool,
}

impl std::fmt::Debug for StderrBuf {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("StderrBuf").finish_non_exhaustive()
    }
}

impl StderrBuf {
    pub(crate) fn new(capacity: usize, private: bool) -> Arc<Self> {
        Arc::new(Self {
            ring: Mutex::new(Ring::new(capacity)),
            truncated: false.into(),
            private,
        })
    }

    pub(crate) fn push(&self, chunk: &[u8]) {
        self.ring.lock().push(chunk);
    }

    pub(crate) fn tail(&self) -> String {
        self.ring.lock().to_tail_string(!self.private)
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.ring.lock().dropped()
    }

    pub(crate) fn mark_truncated(&self) {
        self.truncated.store(true, Ordering::Relaxed);
    }

    pub(crate) fn truncated(&self) -> bool {
        self.truncated.load(Ordering::Relaxed) || self.dropped() > 0
    }
}

/// Splits stderr chunks into lines and logs them at `debug`, at most
/// [`BURST`] per [`WINDOW`]. Does nothing (not even buffering) unless debug
/// logging for [`STDERR_TARGET`] is enabled.
pub(crate) struct LineLogger {
    label: Arc<str>,
    pending: Vec<u8>,
    window_start: Instant,
    emitted: u32,
    suppressed: u64,
}

impl LineLogger {
    pub(crate) fn new(label: Arc<str>) -> Self {
        Self {
            label,
            pending: Vec::new(),
            window_start: Instant::now(),
            emitted: 0,
            suppressed: 0,
        }
    }

    pub(crate) fn feed(&mut self, chunk: &[u8]) {
        if !tracing::enabled!(target: STDERR_TARGET, tracing::Level::DEBUG) {
            self.pending.clear();
            return;
        }
        let mut rest = chunk;
        while !rest.is_empty() {
            if let Some(i) = rest.iter().position(|&b| b == b'\n') {
                let head = &rest[..i];
                rest = &rest[i + 1..];
                if self.pending.is_empty() {
                    self.emit(head);
                } else {
                    self.extend_pending(head);
                    let line = std::mem::take(&mut self.pending);
                    self.emit(&line);
                    self.pending = line;
                    self.pending.clear();
                }
            } else {
                self.extend_pending(rest);
                break;
            }
        }
    }

    /// Emit any trailing partial line (child exited without a final newline).
    pub(crate) fn finish(&mut self) {
        if !self.pending.is_empty() {
            let line = std::mem::take(&mut self.pending);
            self.emit(&line);
        }
        self.report_suppressed();
    }

    fn extend_pending(&mut self, bytes: &[u8]) {
        let room = MAX_LOG_LINE.saturating_sub(self.pending.len());
        self.pending
            .extend_from_slice(&bytes[..bytes.len().min(room)]);
    }

    fn report_suppressed(&mut self) {
        if self.suppressed > 0 {
            tracing::debug!(
                target: STDERR_TARGET,
                child = %self.label,
                suppressed = self.suppressed,
                "child stderr lines suppressed (rate limit)"
            );
            self.suppressed = 0;
        }
    }

    fn emit(&mut self, line: &[u8]) {
        let now = Instant::now();
        if now.duration_since(self.window_start) >= WINDOW {
            self.report_suppressed();
            self.window_start = now;
            self.emitted = 0;
        }
        if self.emitted >= BURST {
            self.suppressed += 1;
            return;
        }
        self.emitted += 1;
        let line = &line[..line.len().min(MAX_LOG_LINE)];
        tracing::debug!(target: STDERR_TARGET, child = %self.label, line = %String::from_utf8_lossy(line));
    }
}
