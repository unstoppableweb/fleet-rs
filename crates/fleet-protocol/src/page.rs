//! Server-side paging for list methods.

use serde::{Deserialize, Serialize};

/// Largest page a server will return, whatever the client asks for.
pub const MAX_PAGE: u32 = 500;

/// Page size used when the client does not specify one.
pub const DEFAULT_PAGE: u32 = 100;

const fn default_limit() -> u32 {
    DEFAULT_PAGE
}

/// Which page of a listing to return.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageRequest {
    /// Maximum items wanted. Servers clamp via [`PageRequest::effective_limit`].
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// Opaque cursor from a previous [`Page::next`]; `None` for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

impl PageRequest {
    /// First page with `limit` items (clamped when served).
    #[must_use]
    pub const fn first(limit: u32) -> Self {
        Self { limit, after: None }
    }

    /// The page size to serve: `0` means [`DEFAULT_PAGE`], anything above
    /// [`MAX_PAGE`] is clamped.
    #[must_use]
    pub const fn effective_limit(&self) -> u32 {
        match self.limit {
            0 => DEFAULT_PAGE,
            n if n > MAX_PAGE => MAX_PAGE,
            n => n,
        }
    }
}

impl Default for PageRequest {
    fn default() -> Self {
        Self::first(DEFAULT_PAGE)
    }
}

/// The `before` cursor of `get_transcript` that returns the items older than
/// the one at `order` (its [`fleet_core::event::Item::order`]).
///
/// Cursors are opaque to clients except for this: the daemon's backward
/// transcript cursor is the decimal position of the first item it excludes
/// from the older side, so a client that evicted part of its window can build
/// the cursor that reloads what it dropped from the first item it kept.
#[must_use]
pub fn transcript_before(order: u64) -> String {
    order.to_string()
}

/// One page of results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T> {
    /// Items in listing order.
    pub items: Vec<T>,
    /// Cursor for the next page; `None` when this was the last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

impl<T> Page<T> {
    /// A final page with no continuation.
    #[must_use]
    pub const fn last(items: Vec<T>) -> Self {
        Self { items, next: None }
    }

    /// Maps the rows without changing the continuation cursor.
    pub fn map_items<U>(self, map: impl FnMut(T) -> U) -> Page<U> {
        Page {
            items: self.items.into_iter().map(map).collect(),
            next: self.next,
        }
    }
}

impl<T> Default for Page<T> {
    fn default() -> Self {
        Self::last(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_is_clamped() {
        assert_eq!(PageRequest::first(0).effective_limit(), DEFAULT_PAGE);
        assert_eq!(PageRequest::first(7).effective_limit(), 7);
        assert_eq!(PageRequest::first(MAX_PAGE).effective_limit(), MAX_PAGE);
        assert_eq!(PageRequest::first(u32::MAX).effective_limit(), MAX_PAGE);
    }

    #[test]
    fn missing_limit_defaults() {
        let p: PageRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(p, PageRequest::default());
    }
}
