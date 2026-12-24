//! Background stderr drain: bounded ring + rate-limited debug logging.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::ring::Ring;
use crate::spec::EnvPolicy;

/// `tracing` target for forwarded child stderr lines.
pub(crate) const STDERR_TARGET: &str = "fleet_proc::stderr";
/// Longest line forwarded to `tracing` (longer lines are truncated there; the
/// ring still has the bytes).
const MAX_LOG_LINE: usize = 2048;
/// Lines forwarded per [`WINDOW`] before the rest are only counted.
const BURST: u32 = 50;
const WINDOW: Duration = Duration::from_secs(1);

struct Values(Vec<(String, String)>);

impl Values {
    fn redact(
        &self,
        text: &str,
        cut: bool,
        limit: usize,
        mut mark: impl FnMut(std::ops::Range<usize>),
    ) -> String {
        let end = text.floor_char_boundary(limit);
        if self.0.is_empty() {
            return text[..end].to_owned();
        }
        let mut output = String::new();
        let mut through = 0;
        for (start, _) in text[..end].char_indices() {
            let matches = self.0.iter().filter_map(|(name, value)| {
                let len = if text[start..].starts_with(value) {
                    value.len()
                } else if cut && start == 0 {
                    value
                        .char_indices()
                        .map(|(offset, _)| &value[offset..])
                        .find(|suffix| text.starts_with(suffix) && suffix.chars().nth(7).is_some())?
                        .len()
                } else {
                    return None;
                };
                Some((name, len))
            });
            if let Some((name, len)) = matches.max_by_key(|&(_, len)| len) {
                if start >= through {
                    output.push_str(&text[through..start]);
                    let begin = output.len();
                    output.push_str("[value of ");
                    output.push_str(name);
                    output.push(']');
                    mark(begin..output.len());
                }
                through = through.max(start + len);
            }
        }
        output.push_str(&text[through.min(end)..end]);
        output
    }
}

struct Capture {
    ring: Ring,
    values: Option<Arc<Values>>,
}

impl Capture {
    fn tail(&self) -> (String, usize) {
        let Some(values) = &self.values else {
            return (self.ring.to_tail_string(false), 0);
        };
        let text = self.ring.to_tail_string(true);
        let mut markers = Vec::new();
        let cut = self.ring.dropped() > 0;
        let tail = values.redact(&text, cut, text.len(), |range| markers.push(range));
        self.ring.bounded(tail, &markers)
    }
}

/// Shared view of a child's captured stderr.
pub(crate) struct StderrBuf {
    capture: Mutex<Capture>,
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
            capture: Mutex::new(Capture {
                ring: Ring::new(capacity),
                values: None,
            }),
            truncated: false.into(),
            private,
        })
    }

    pub(crate) fn start(&self, policy: EnvPolicy, log: Option<Arc<str>>) -> Option<LineLogger> {
        let values = Arc::new(Values(policy.stderr_values()));
        self.capture.lock().values = Some(Arc::clone(&values));
        log.map(|label| LineLogger::new(label, values))
    }

    pub(crate) fn finish(&self) {
        let mut capture = self.capture.lock();
        let (tail, dropped) = capture.tail();
        capture.ring.replace(&tail, dropped);
        capture.values = None;
    }

    pub(crate) fn push(&self, chunk: &[u8]) {
        self.capture.lock().ring.push(chunk);
    }

    pub(crate) fn tail(&self) -> String {
        self.capture.lock().tail().0
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.capture.lock().ring.dropped()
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
    values: Arc<Values>,
    limit: usize,
    label: Arc<str>,
    pending: Vec<u8>,
    window_start: Instant,
    emitted: u32,
    suppressed: u64,
}

impl LineLogger {
    fn new(label: Arc<str>, values: Arc<Values>) -> Self {
        let lengths = values.0.iter().map(|(_, value)| value.len());
        let limit = MAX_LOG_LINE + lengths.max().unwrap_or(0);
        Self {
            values,
            limit,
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
        let room = self.limit.saturating_sub(self.pending.len());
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
        let text = String::from_utf8_lossy(line);
        let line = self.values.redact(&text, false, MAX_LOG_LINE, |_| {});
        tracing::debug!(target: STDERR_TARGET, child = %self.label, line = %&line[..line.floor_char_boundary(MAX_LOG_LINE)]);
    }
}
