//! Keyset pagination: opaque cursors and clamped page sizes.

use crate::error::{Result, StoreError};

/// Largest page any list call returns.
pub const MAX_PAGE_LIMIT: u32 = 500;
/// Page size used by [`Page::default`].
pub const DEFAULT_PAGE_LIMIT: u32 = 100;

/// Opaque position in a keyset-paged listing. Callers treat it as a string
/// token: hand back the `next` of the previous page as `after`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cursor(String);

impl Cursor {
    /// Wraps a token received from a client.
    #[must_use]
    pub fn from_token(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    /// The token text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Cursor positioned after a row with this 16-byte id.
    pub(crate) fn from_id(id: &[u8; 16]) -> Self {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(32);
        for b in id {
            s.push(char::from(HEX[usize::from(b >> 4)]));
            s.push(char::from(HEX[usize::from(b & 0xf)]));
        }
        Self(s)
    }

    pub(crate) fn to_id(&self) -> Result<[u8; 16]> {
        let bytes = self.0.as_bytes();
        if bytes.len() != 32 {
            return Err(StoreError::BadCursor);
        }
        let nibble = |c: u8| match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            _ => Err(StoreError::BadCursor),
        };
        let mut out = [0u8; 16];
        let (pairs, _) = bytes.as_chunks::<2>();
        for (slot, [hi, lo]) in out.iter_mut().zip(pairs) {
            *slot = (nibble(*hi)? << 4) | nibble(*lo)?;
        }
        Ok(out)
    }

    /// Cursor positioned after an ordered row: `<key>:<32 hex digits of the id>`.
    pub(crate) fn from_order(key: i64, id: &[u8; 16]) -> Self {
        let Self(hex) = Self::from_id(id);
        Self(format!("{key}:{hex}"))
    }

    pub(crate) fn to_order(&self) -> Result<(i64, [u8; 16])> {
        let (key, id) = self.0.split_once(':').ok_or(StoreError::BadCursor)?;
        let key = key.parse().map_err(|_| StoreError::BadCursor)?;
        Ok((key, Self::from_token(id).to_id()?))
    }

    /// Cursor positioned after the item with this transcript sequence number.
    #[must_use]
    pub fn from_seq(seq: u64) -> Self {
        Self(seq.to_string())
    }

    pub(crate) fn to_seq(&self) -> Result<u64> {
        self.0.parse().map_err(|_| StoreError::BadCursor)
    }
}

/// Page request: start after `after` (exclusive), return at most `limit` rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// Exclusive start position; `None` starts at the beginning.
    pub after: Option<Cursor>,
    /// Requested size, clamped to `1..=`[`MAX_PAGE_LIMIT`].
    pub limit: u32,
}

impl Default for Page {
    fn default() -> Self {
        Self {
            after: None,
            limit: DEFAULT_PAGE_LIMIT,
        }
    }
}

impl Page {
    /// First page of `limit` rows.
    #[must_use]
    pub const fn first(limit: u32) -> Self {
        Self { after: None, limit }
    }

    /// Page of `limit` rows following `after`.
    #[must_use]
    pub const fn after(after: Cursor, limit: u32) -> Self {
        Self {
            after: Some(after),
            limit,
        }
    }

    /// The limit after clamping.
    #[must_use]
    pub fn clamped_limit(&self) -> u32 {
        self.limit.clamp(1, MAX_PAGE_LIMIT)
    }
}

/// One page of results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paged<T> {
    /// Rows in key order.
    pub rows: Vec<T>,
    /// Cursor for the following page; `None` when this was the last page.
    pub next: Option<Cursor>,
}

impl<T> Paged<T> {
    /// Builds a page from up to `limit + 1` fetched rows: the extra row only
    /// signals that more exist and is dropped. `cursor_of` derives the cursor
    /// from the last kept row.
    pub(crate) fn from_overfetched(
        mut rows: Vec<T>,
        limit: u32,
        cursor_of: impl FnOnce(&T) -> Cursor,
    ) -> Self {
        let limit = limit as usize;
        let more = rows.len() > limit;
        rows.truncate(limit);
        let next = if more {
            rows.last().map(cursor_of)
        } else {
            None
        };
        Self { rows, next }
    }
}
