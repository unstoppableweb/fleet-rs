//! Converts between wire paging and store paging.

use fleet_protocol::page::{Page as WirePage, PageRequest};
use fleet_store::{Cursor, Page, Paged};

/// Wire page request → store page.
#[must_use]
pub fn to_store(req: &PageRequest) -> Page {
    Page {
        after: req.after.as_deref().map(Cursor::from_token),
        limit: req.limit,
    }
}

/// Store result → wire page, mapping rows.
pub fn to_wire<T, U>(paged: Paged<T>, f: impl FnMut(T) -> U) -> WirePage<U> {
    WirePage {
        items: paged.rows.into_iter().map(f).collect(),
        next: paged.next.map(|c| c.as_str().to_owned()),
    }
}
