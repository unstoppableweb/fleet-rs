//! Bounded stderr capture.

use std::collections::VecDeque;

/// Byte ring that keeps the most recent `capacity` bytes.
///
/// Memory is allocated lazily as bytes arrive (most children write little to
/// stderr), and never exceeds `capacity`.
#[derive(Debug)]
pub(crate) struct Ring {
    buf: VecDeque<u8>,
    capacity: usize,
    dropped: u64,
}

impl Ring {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            buf: VecDeque::new(),
            capacity,
            dropped: 0,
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

    /// Bytes discarded so far because the ring was full.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    /// Contents as text. If bytes were discarded, the (likely partial) first
    /// line is trimmed so the tail starts on a line boundary where one exists.
    pub(crate) fn to_tail_string(&self) -> String {
        let (a, b) = self.buf.as_slices();
        let mut bytes = Vec::with_capacity(self.buf.len());
        bytes.extend_from_slice(a);
        bytes.extend_from_slice(b);
        let mut start = 0;
        if self.dropped > 0
            && let Some(nl) = bytes.iter().position(|&c| c == b'\n')
            && nl + 1 < bytes.len()
        {
            start = nl + 1;
        }
        String::from_utf8_lossy(&bytes[start..]).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_tail_within_capacity() {
        let mut r = Ring::new(10);
        r.push(b"hello ");
        r.push(b"world, again\nlast line\n");
        assert!(r.len() <= 10);
        assert_eq!(r.to_tail_string(), "last line\n");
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
        assert_eq!(r.to_tail_string(), "a\nb\n");
    }

    #[test]
    fn zero_capacity_drops_everything() {
        let mut r = Ring::new(0);
        r.push(b"abc");
        assert_eq!(r.len(), 0);
        assert_eq!(r.dropped(), 3);
    }
}
