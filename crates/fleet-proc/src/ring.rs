//! Bounded stderr capture.

use std::collections::VecDeque;

/// Byte ring that keeps the most recent `capacity` bytes.
///
/// Memory is allocated lazily as bytes arrive (most children write little to
/// stderr), and never exceeds `capacity`.
pub(crate) struct Ring {
    buf: VecDeque<u8>,
    capacity: usize,
    dropped: u64,
    pub(crate) values: Option<Vec<(String, String)>>,
    pub(crate) probe: Option<fn(&str) -> bool>,
    pub(crate) matched: bool,
}

impl Ring {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            buf: VecDeque::new(),
            capacity,
            dropped: 0,
            values: None,
            probe: None,
            matched: false,
        }
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) {
        if self.capacity == 0 {
            self.dropped += chunk.len() as u64;
            return;
        }
        if chunk.len() >= self.capacity {
            self.dropped += (self.buf.len() + chunk.len() - self.capacity) as u64;
            self.buf.clear();
            self.buf.extend(&chunk[chunk.len() - self.capacity..]);
            return;
        }
        let overflow = (self.buf.len() + chunk.len()).saturating_sub(self.capacity);
        if overflow > 0 {
            self.buf.drain(..overflow);
            self.dropped += overflow as u64;
        }
        self.buf.extend(chunk);
    }

    pub(crate) fn tail(&mut self) -> (String, bool) {
        let Some(values) = &self.values else {
            return (self.to_tail_string(false), false);
        };
        let text = self.to_tail_string(true);
        self.matched = self.probe.is_some_and(|probe| probe(&text));
        let mut tail = String::new();
        let mut through = 0;
        let mut markers = Vec::new();
        for (start, _) in text.char_indices() {
            let matches = values.iter().filter_map(|(name, value)| {
                let len = if text[start..].starts_with(value) {
                    value.len()
                } else if start == 0 && self.dropped > 0 {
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
                    tail.push_str(&text[through..start]);
                    let begin = tail.len();
                    tail.push_str("[value of ");
                    tail.push_str(name);
                    tail.push(']');
                    markers.push(begin..tail.len());
                }
                through = through.max(start + len);
            }
        }
        tail.push_str(&text[through..]);
        if tail.len() <= self.capacity {
            return (tail, false);
        }
        let mut skip = tail.ceil_char_boundary(tail.len() - self.capacity);
        if let Some(marker) = markers
            .iter()
            .find(|range| range.start < skip && skip < range.end)
        {
            skip = marker.end;
        }
        tail.drain(..skip);
        (tail, true)
    }

    pub(crate) fn replace(&mut self, tail: &str) {
        self.values = None;
        self.buf.clear();
        self.buf.extend(tail.as_bytes());
    }

    /// Bytes discarded so far because the ring was full.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    /// Optionally skip a partial first line after overflow.
    pub(crate) fn to_tail_string(&self, trim_partial: bool) -> String {
        let (a, b) = self.buf.as_slices();
        let mut bytes = Vec::with_capacity(self.buf.len());
        bytes.extend_from_slice(a);
        bytes.extend_from_slice(b);
        let mut start = 0;
        if trim_partial
            && self.dropped > 0
            && let Some(nl) = bytes.iter().position(|&c| c == b'\n')
            && nl + 1 < bytes.len()
        {
            start = nl + 1;
        }
        if trim_partial && self.dropped > 0 && start == 0 {
            while bytes.get(start).is_some_and(|byte| byte & 0xc0 == 0x80) {
                start += 1;
            }
        }
        String::from_utf8_lossy(&bytes[start..]).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_tail_within_capacity() {
        let mut r = Ring::new(12);
        r.push(b"hello ");
        r.push(b"world, again\nlast line\n");
        assert!(r.len() <= 12);
        assert_eq!(r.to_tail_string(true), "last line\n");
        assert_eq!(r.to_tail_string(false), "n\nlast line\n");
        assert!(r.dropped() > 0);
    }

    #[test]
    fn oversized_chunk_keeps_suffix() {
        let mut r = Ring::new(4);
        r.push(b"0123456789");
        assert_eq!(r.len(), 4);
        assert_eq!(r.dropped(), 6);
    }

    #[test]
    fn untruncated_is_verbatim() {
        let mut r = Ring::new(100);
        r.push(b"a\nb\n");
        assert_eq!(r.to_tail_string(true), "a\nb\n");
    }

    #[test]
    fn zero_capacity_drops_everything() {
        let mut r = Ring::new(0);
        r.push(b"abc");
        assert_eq!(r.len(), 0);
        assert_eq!(r.dropped(), 3);
    }
}
