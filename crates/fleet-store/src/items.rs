//! Read helpers for the `items` table (transcripts).
//!
//! Item bodies are stored as tagged, optionally zstd-compressed named-field
//! `MessagePack` (see [`crate::codec`]).
//!
//! # `seq` guarantees
//!
//! An item's `seq` is assigned when it first appears and never changes on
//! update. Within a session `seq` is strictly increasing in commit order and
//! never duplicated, but it may have **gaps**: the writer's per-session counter
//! advances before commit, so a write that is later rolled back (a failed
//! command, or a failed group commit) still consumes its number. Consumers
//! must treat `seq` as an ordering/cursor key, not a dense index or a count.

use fleet_core::{ItemId, SessionId, Timestamp, TurnId};
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::{Result, StoreError};
use crate::page::{Cursor, Page, Paged};
use crate::repo::{blob, query_opt};
use crate::types::ItemRow;

/// The columns every item read selects: the item row, and the send record
/// whose echo is this item (`turn_inputs`, unique on `(session_id,
/// echo_id)`, so one index seek per row), for its source. `FROM` must name
/// `items` as `i`. A macro, so each query stays one static string.
macro_rules! item_columns {
    () => {
        "i.seq, i.data, i.updated_at, i.created_at, \
         (SELECT t.data FROM turn_inputs t \
          WHERE t.session_id = i.session_id AND t.echo_id = i.item_id)"
    };
}

/// The parts of a send record a reader needs for the source: `source`, or
/// for a record from before it, the first block's origin. The text is
/// skipped, not decoded into a string.
#[derive(serde::Deserialize)]
struct RecordSource {
    #[serde(default)]
    source: Option<fleet_core::source::SentSource>,
    #[serde(default)]
    parts: Vec<PartOrigin>,
}

#[derive(serde::Deserialize)]
struct PartOrigin {
    origin: fleet_core::handoff::InputOrigin,
}

/// The source of the send record in column 4, if any. A record that does
/// not decode gives no source: the item still reads.
fn record_source(row: &rusqlite::Row<'_>) -> Result<Option<fleet_core::source::SentSource>> {
    let Some(data) = row
        .get_ref(4)?
        .as_blob_or_null()
        .map_err(|e| StoreError::Corrupt(e.to_string()))?
    else {
        return Ok(None);
    };
    let Ok(record) = crate::codec::decode::<RecordSource>(data) else {
        return Ok(None);
    };
    // Only a record from before sources has none: its first block decides.
    Ok(record.source.or_else(|| {
        record
            .parts
            .first()
            .and_then(|p| fleet_core::source::SentSource::from_legacy_origin(p.origin))
    }))
}

/// Most bytes of items in one page, decoded. The other half of the 8 MiB frame
/// is for what an answer carries beside them (the session, its open questions).
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// The rows of one page, and whether more exist: at most `limit`, fewer when
/// the next one would pass [`MAX_PAGE_BYTES`], but never none while more exist.
fn page_rows(
    conn: &Connection,
    sql: &str,
    params: Vec<Value>,
    limit: u32,
) -> Result<(Vec<ItemRow>, bool)> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut found = stmt.query(rusqlite::params_from_iter(params))?;
    let mut bytes = 0;
    let mut rows = Vec::new();
    while let Some(row) = found.next()? {
        let data = row
            .get_ref(1)?
            .as_blob()
            .map_err(|e| StoreError::Corrupt(e.to_string()))?;
        // Not the stored length: that one can be compressed.
        bytes += crate::codec::decoded_len(data)?;
        if rows.len() == limit as usize || (!rows.is_empty() && bytes > MAX_PAGE_BYTES) {
            return Ok((rows, true));
        }
        rows.push(decode(row)?);
    }
    Ok((rows, false))
}

fn decode(row: &rusqlite::Row<'_>) -> Result<ItemRow> {
    let seq: i64 = row.get(0)?;
    let data = row
        .get_ref(1)?
        .as_blob()
        .map_err(|e| StoreError::Corrupt(e.to_string()))?;
    let seq = u64::try_from(seq).map_err(|_| StoreError::Corrupt(format!("negative seq {seq}")))?;
    let mut item = crate::codec::decode_item(data)?;
    // The body never stores its position or creation time; every reader
    // gets the real ones (no creation time for rows from before the
    // migration that added it).
    item.order = Some(seq);
    item.created_at = row.get::<_, Option<i64>>(3)?.map(Timestamp);
    // The record is the proved one. Until it is stored, and if it never is, the item has its own.
    item.source = record_source(row)?.or(item.source);
    Ok(ItemRow {
        seq,
        item,
        updated_at: Timestamp(row.get(2)?),
    })
}

/// Fetches one item.
pub fn get(conn: &Connection, session: SessionId, item: ItemId) -> Result<Option<ItemRow>> {
    query_opt(
        conn,
        concat!(
            "SELECT ",
            item_columns!(),
            " FROM items i WHERE i.session_id = ?1 AND i.item_id = ?2"
        ),
        vec![blob(session.as_bytes()), blob(item.as_bytes())],
        decode,
    )
}

/// Pages through a session's transcript in first-appearance order. The cursor
/// is the last returned `seq`; `after: None` starts at the beginning. To follow
/// a live transcript, keep the `next` of the final page, or build a cursor with
/// [`Cursor::from_seq`] from the highest `seq` seen.
pub fn page(conn: &Connection, session: SessionId, page: &Page) -> Result<Paged<ItemRow>> {
    let after = page.after.as_ref().map_or(Ok(0), Cursor::to_seq)?;
    let (rows, more) = page_rows(
        conn,
        concat!(
            "SELECT ",
            item_columns!(),
            " FROM items i WHERE i.session_id = ?1 AND i.seq > ?2 ORDER BY i.seq LIMIT ?3"
        ),
        vec![
            blob(session.as_bytes()),
            Value::Integer(i64::try_from(after).unwrap_or(i64::MAX)),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        page.clamped_limit(),
    )?;
    let last = rows.last().filter(|_| more);
    let next = last.map(|last| Cursor::from_seq(last.seq));
    Ok(Paged { rows, next })
}

/// Pages backward through a session's transcript, newest to oldest.
///
/// Returns the newest `limit` items with `seq` below `before` (`None` = from
/// the newest item), **ascending within the page** so a client can splice the
/// page in front of what it already shows. `next` is the cursor for the next
/// older page (pass it as the following `before`); `None` when the page
/// reaches the first item. Keyset on `(session_id, seq)`: O(page), whatever
/// the transcript length.
pub fn page_before(
    conn: &Connection,
    session: SessionId,
    before: Option<&Cursor>,
    limit: u32,
) -> Result<Paged<ItemRow>> {
    let limit = limit.clamp(1, crate::page::MAX_PAGE_LIMIT);
    let upper = match before {
        Some(cursor) => i64::try_from(cursor.to_seq()?).unwrap_or(i64::MAX),
        None => i64::MAX,
    };
    let (mut rows, more) = page_rows(
        conn,
        concat!(
            "SELECT ",
            item_columns!(),
            " FROM items i WHERE i.session_id = ?1 AND i.seq < ?2 ORDER BY i.seq DESC LIMIT ?3"
        ),
        vec![
            blob(session.as_bytes()),
            Value::Integer(upper),
            Value::Integer(i64::from(limit) + 1),
        ],
        limit,
    )?;
    rows.reverse();
    let next = if more {
        rows.first().map(|first| Cursor::from_seq(first.seq))
    } else {
        None
    };
    Ok(Paged { rows, next })
}

/// Highest `seq` stored for `session` (0 if it has no items). One index seek.
pub fn max_seq(conn: &Connection, session: SessionId) -> Result<u64> {
    let seq: i64 = conn
        .prepare_cached("SELECT COALESCE(MAX(seq), 0) FROM items WHERE session_id = ?1")?
        .query_row([blob(session.as_bytes())], |row| row.get(0))?;
    u64::try_from(seq).map_err(|_| StoreError::Corrupt(format!("negative seq {seq}")))
}

/// The `seq` of one item, if it is stored.
pub fn seq_of(conn: &Connection, session: SessionId, item: ItemId) -> Result<Option<u64>> {
    let seq: Option<i64> = conn
        .prepare_cached("SELECT seq FROM items WHERE session_id = ?1 AND item_id = ?2")?
        .query_map([blob(session.as_bytes()), blob(item.as_bytes())], |row| {
            row.get(0)
        })?
        .next()
        .transpose()?;
    seq.map(|s| u64::try_from(s).map_err(|_| StoreError::Corrupt(format!("negative seq {s}"))))
        .transpose()
}

/// The digest (`sha256:` dropped) of the blob holding `item`'s tool output.
pub(crate) fn blob_digest(item: &fleet_core::event::Item) -> Option<&str> {
    match &item.body {
        fleet_core::event::ItemBody::ToolCall(call) => call
            .output_blob
            .as_deref()
            .map(|r| r.strip_prefix("sha256:").unwrap_or(r)),
        _ => None,
    }
}

/// Whether any stored item's tool output lives in the blob with this digest
/// (hex, no prefix). One index seek. Items written before schema v8 are not
/// recorded: see the migration.
pub fn blob_referenced(conn: &Connection, digest: &str) -> Result<bool> {
    let found: Option<i64> = conn
        .prepare_cached("SELECT 1 FROM items WHERE blob = ?1 LIMIT 1")?
        .query_map([digest], |row| row.get(0))?
        .next()
        .transpose()?;
    Ok(found.is_some())
}

/// The newest stored account transition, for one-time last-account index backfill.
/// Regular opens use the daemon's atomic kv index instead of scanning history.
pub fn latest_account(conn: &Connection, session: SessionId) -> Result<Option<(String, String)>> {
    let mut statement =
        conn.prepare_cached("SELECT data FROM items WHERE session_id = ?1 ORDER BY seq DESC")?;
    let mut rows = statement.query([blob(session.as_bytes())])?;
    while let Some(row) = rows.next()? {
        let data: Vec<u8> = row.get(0)?;
        let item = crate::codec::decode_item(&data)?;
        if let fleet_core::event::ItemBody::AccountTransition(change) = item.body {
            return Ok(Some((change.connection, change.to)));
        }
    }
    Ok(None)
}

/// The bounded last-account index, committed atomically with its history item.
#[must_use]
pub fn account_state_key(session: SessionId) -> String {
    format!("session-account/{session}")
}

/// The limits of one [`walk`], in rows and bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalkLimits {
    /// Total bytes: each decoded row costs the larger of its stored and
    /// decoded size.
    pub budget: u64,
    /// The largest stored row whose body is fetched.
    pub max_stored: u64,
    /// The largest decoded size (as its header records it) decoded.
    pub max_decoded: u64,
    /// Most rows looked at, rejected ones included.
    pub max_rows: u64,
}

/// A place in a session's merged history: the item at `seq` (`input:
/// None`), or the `n`th send record after item `seq` (`input: Some(n)`).
/// Orders as the history reads: item `seq`, then the records after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pos {
    /// The item's `seq`, or the `after_seq` of a record.
    pub seq: u64,
    /// A record's `n`; `None` for an item.
    pub input: Option<u64>,
}

impl Pos {
    /// The place of the item at `seq`.
    #[must_use]
    pub const fn item(seq: u64) -> Self {
        Self { seq, input: None }
    }

    /// After everything.
    pub const END: Self = Self {
        seq: u64::MAX,
        input: Some(u64::MAX),
    };
}

/// One row of a [`walk`].
#[derive(Debug, Clone, PartialEq)]
pub enum Row {
    /// A transcript item, by id (read with its size, so a row over a cap is
    /// still identified); `item` is `None` when it is over a per-row cap
    /// (not fetched or not decoded).
    Item {
        /// The item's id.
        id: ItemId,
        /// The item.
        item: Option<Box<fleet_core::event::Item>>,
    },
    /// Fleet's record of an input the harness accepted; `input` is `None`
    /// when it is over a per-row cap.
    Input {
        /// The turn the input started or steered.
        turn: TurnId,
        /// The harness's user item for the input, which the record speaks
        /// for.
        echo: ItemId,
        /// The record.
        input: Option<fleet_core::handoff::SentInput>,
    },
}

/// What a row query found for the next row, before its body.
#[derive(Clone, Copy)]
struct Head {
    pos: Pos,
    stored: u64,
    /// `(turn, echo)` for a send record; `None` for an item.
    input: Option<(TurnId, ItemId)>,
    /// The id of an item.
    id: Option<ItemId>,
}

/// The row query of one table, one row ahead.
struct RowCursor<'s> {
    rows: rusqlite::Rows<'s>,
    inputs: bool,
    next: Option<Head>,
}

impl RowCursor<'_> {
    fn advance(&mut self) -> Result<()> {
        let to_u64 = |v: i64, what: &str| {
            u64::try_from(v).map_err(|_| StoreError::Corrupt(format!("negative {what} {v}")))
        };
        let id = |bytes: [u8; 16]| uuid::Uuid::from_bytes(bytes);
        self.next = match self.rows.next()? {
            None => None,
            Some(row) if self.inputs => Some(Head {
                pos: Pos {
                    seq: to_u64(row.get(0)?, "after_seq")?,
                    input: Some(to_u64(row.get(1)?, "n")?),
                },
                input: Some((
                    TurnId::from_uuid(id(row.get(2)?)),
                    ItemId::from_uuid(id(row.get(3)?)),
                )),
                stored: u64::try_from(row.get::<_, i64>(4)?).unwrap_or(u64::MAX),
                id: None,
            }),
            Some(row) => Some(Head {
                pos: Pos::item(to_u64(row.get(0)?, "seq")?),
                id: Some(ItemId::from_uuid(id(row.get(1)?))),
                stored: u64::try_from(row.get::<_, i64>(2)?).unwrap_or(u64::MAX),
                input: None,
            }),
        };
        Ok(())
    }
}

/// Walks a session's history between `after` (an item `seq`, exclusive:
/// items above it, and send records placed after it or later) and `before`
/// (exclusive), newest first or oldest first, for a reader that must bound
/// what it reads and decodes (the harness handoff context). The history is
/// the transcript items merged with fleet's send records (`turn_inputs`) in
/// [`Pos`] order, under one set of limits, read in one snapshot (a
/// savepoint held until the last body is fetched).
///
/// The row queries read only the place, the ids and `octet_length(data)`:
/// the size in bytes, which SQLite answers from the record header without
/// reading the value (its `OPFLAG_BYTELENARG` path in `OP_Column`, for text
/// and blobs; `length()` would read a text value and count characters), and
/// select exactly the range, so no row outside it is stepped. Before each
/// row of either table the walk checks the row limit; each query is at most
/// one row ahead of it. A row's body is fetched only when its stored size is
/// within `max_stored` and the remaining budget, and decoded only when the
/// size its header records is within `max_decoded` and the remaining budget.
/// A row over a per-row cap reaches `visit` without its body; the walk stops
/// before the first row that would pass the remaining budget or the row
/// limit, or when `visit` answers `false`. Returns `true` when it walked the
/// whole range.
///
/// # Errors
///
/// A read error, or a fetched row in the range that does not decode.
pub fn walk(
    conn: &Connection,
    session: SessionId,
    range: (u64, Pos),
    newest_first: bool,
    limits: WalkLimits,
    visit: impl FnMut(Pos, Row) -> bool,
) -> Result<bool> {
    conn.execute_batch("SAVEPOINT handoff_walk")?;
    let walked = walk_in_snapshot(conn, session, range, newest_first, limits, visit);
    // Read only: releasing commits nothing.
    let released = conn.execute_batch("RELEASE handoff_walk");
    let walked = walked?;
    released?;
    Ok(walked)
}

fn walk_in_snapshot(
    conn: &Connection,
    session: SessionId,
    (after, before): (u64, Pos),
    newest_first: bool,
    limits: WalkLimits,
    mut visit: impl FnMut(Pos, Row) -> bool,
) -> Result<bool> {
    let bound = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    let open_end = before.seq > i64::MAX as u64;
    let (items_sql, inputs_sql) = walk_sql(newest_first, open_end);
    let mut items = conn.prepare_cached(&items_sql)?;
    let mut inputs = conn.prepare_cached(&inputs_sql)?;
    let mut item_body =
        conn.prepare_cached("SELECT data FROM items WHERE session_id = ?1 AND seq = ?2")?;
    let mut input_body = conn.prepare_cached(
        "SELECT data FROM turn_inputs WHERE session_id = ?1 AND after_seq = ?2 AND n = ?3",
    )?;
    let sid = blob(session.as_bytes());
    // The last item inside: the one at `before.seq` when `before` is a
    // record after it, else the one before it (inclusive, so no bound
    // overflows at the top of the range).
    // Computed in `u64`, then clamped: a cutoff above `i64::MAX` keeps the
    // item at `i64::MAX`.
    let last_item = bound(if before.input.is_some() {
        before.seq
    } else {
        before.seq.saturating_sub(1)
    });
    // A cutoff above `i64::MAX` is past every stored record (inclusive
    // bound, see `walk_sql`).
    let (inputs_seq, inputs_n) = if open_end {
        (i64::MAX, i64::MAX)
    } else {
        (bound(before.seq), before.input.map_or(0, bound))
    };
    let mut a = RowCursor {
        rows: items.query(rusqlite::params![sid, bound(after), last_item])?,
        inputs: false,
        next: None,
    };
    let mut b = RowCursor {
        rows: inputs.query(rusqlite::params![sid, bound(after), inputs_seq, inputs_n])?,
        inputs: true,
        next: None,
    };
    a.advance()?;
    b.advance()?;
    let (mut spent, mut looked) = (0_u64, 0_u64);
    loop {
        let take_a = match (a.next, b.next) {
            (None, None) => return Ok(true),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some(x), Some(y)) => (x.pos < y.pos) != newest_first,
        };
        if looked >= limits.max_rows {
            return Ok(false);
        }
        looked += 1;
        let cursor = if take_a { &mut a } else { &mut b };
        let Some(head) = cursor.next else {
            return Ok(true);
        };
        cursor.advance()?;
        let without_body = || match (head.input, head.id) {
            (Some((turn, echo)), _) => Row::Input {
                turn,
                echo,
                input: None,
            },
            (None, id) => Row::Item {
                id: id.unwrap_or_default(),
                item: None,
            },
        };
        if head.stored > limits.max_stored {
            if !visit(head.pos, without_body()) {
                return Ok(false);
            }
            continue;
        }
        if spent.saturating_add(head.stored) > limits.budget {
            return Ok(false);
        }
        let data: Vec<u8> = match head.pos.input {
            Some(n) => input_body
                .query_row(rusqlite::params![sid, bound(head.pos.seq), bound(n)], |r| {
                    r.get(0)
                })?,
            None => {
                item_body.query_row(rusqlite::params![sid, bound(head.pos.seq)], |r| r.get(0))?
            }
        };
        let decoded = crate::codec::decoded_len(&data)? as u64;
        if decoded > limits.max_decoded {
            spent = spent.saturating_add(head.stored);
            if !visit(head.pos, without_body()) {
                return Ok(false);
            }
            continue;
        }
        let cost = decoded.max(head.stored);
        if spent.saturating_add(cost) > limits.budget {
            return Ok(false);
        }
        spent += cost;
        let row = if let Some((turn, echo)) = head.input {
            Row::Input {
                turn,
                echo,
                input: Some(crate::codec::decode(&data)?),
            }
        } else {
            let mut item = crate::codec::decode_item(&data)?;
            item.order = Some(head.pos.seq);
            Row::Item {
                id: item.id,
                item: Some(Box::new(item)),
            }
        };
        if !visit(head.pos, row) {
            return Ok(false);
        }
    }
}

/// The row queries of [`walk`]: exactly the range, as plain bounds on each
/// table's own index (a row-value range for the records' `(after_seq, n)`),
/// so SQLite steps no row outside it: items above `after` up to a computed
/// last seq; records at or after item `after`, before `before`.
/// The walk's two row queries. With `open_end` (a cutoff past every stored
/// place) the record bound is inclusive, so `(i64::MAX, i64::MAX)` is in.
fn walk_sql(newest_first: bool, open_end: bool) -> (String, String) {
    let order = if newest_first { "DESC" } else { "ASC" };
    let upper = if open_end { "<=" } else { "<" };
    (
        format!(
            "SELECT seq, item_id, octet_length(data) FROM items \
             WHERE session_id = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq {order}"
        ),
        format!(
            "SELECT after_seq, n, turn_id, echo_id, octet_length(data) FROM turn_inputs \
             WHERE session_id = ?1 AND (after_seq, n) >= (?2, 0) AND (after_seq, n) {upper} (?3, ?4) \
             ORDER BY after_seq {order}, n {order}"
        ),
    )
}

/// Whether fleet recorded the input whose user item (echo) is `echo`
/// (`turn_inputs`): that item is then the harness's copy of it.
///
/// # Errors
///
/// A read error.
pub fn input_recorded(conn: &Connection, session: SessionId, echo: ItemId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM turn_inputs WHERE session_id = ?1 AND echo_id = ?2)",
        )?
        .query_row(
            rusqlite::params![blob(session.as_bytes()), blob(echo.as_bytes())],
            |r| r.get(0),
        )?)
}

#[cfg(test)]
mod walk_plan_tests {
    use super::{Pos, Row, WalkLimits, walk, walk_sql};

    /// Both row queries are index range searches bounded at both ends (no
    /// scan, no filter past the range), in either order: the walk steps no
    /// row outside its range, however many share the cutoff.
    #[test]
    fn the_walk_queries_are_bounded_index_searches() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE items (session_id BLOB NOT NULL, item_id BLOB NOT NULL, \
               seq INTEGER NOT NULL, turn_id BLOB, data BLOB NOT NULL, \
               updated_at INTEGER NOT NULL, PRIMARY KEY (session_id, item_id)) WITHOUT ROWID;
             CREATE UNIQUE INDEX items_session_seq ON items (session_id, seq);
             CREATE TABLE turn_inputs (session_id BLOB NOT NULL, after_seq INTEGER NOT NULL, \
               n INTEGER NOT NULL, turn_id BLOB NOT NULL, echo_id BLOB NOT NULL, \
               data BLOB NOT NULL, PRIMARY KEY (session_id, after_seq, n)) WITHOUT ROWID;",
        )
        .unwrap();
        for (newest_first, open_end) in [(true, false), (false, false), (true, true), (false, true)]
        {
            let (items, inputs) = walk_sql(newest_first, open_end);
            for (sql, want) in [
                (
                    items,
                    "items_session_seq (session_id=? AND seq>? AND seq<?)",
                ),
                (
                    inputs,
                    "PRIMARY KEY (session_id=? AND (after_seq,n)>(?,?) AND (after_seq,n)<(?,?))",
                ),
            ] {
                let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
                let unbound = vec![rusqlite::types::Value::Null; explain.parameter_count()];
                let plan: Vec<String> = explain
                    .query_map(rusqlite::params_from_iter(unbound), |r| {
                        r.get::<_, String>(3)
                    })
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                assert!(
                    plan.len() == 1 && plan[0].starts_with("SEARCH") && plan[0].contains(want),
                    "{sql}: {plan:?}"
                );
            }
        }
    }

    /// A cutoff above `i64::MAX` (the largest seq SQLite stores) still
    /// reaches the item at `i64::MAX` and a record placed after it, even
    /// the largest record place `(i64::MAX, i64::MAX)`.
    #[test]
    fn a_cutoff_above_the_largest_stored_seq_keeps_the_last_rows() {
        use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
        use fleet_core::handoff::{InputOrigin, SentInput};
        use fleet_core::{ItemId, SessionId, TurnId};
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE items (session_id BLOB NOT NULL, item_id BLOB NOT NULL, \
               seq INTEGER NOT NULL, turn_id BLOB, data BLOB NOT NULL, \
               updated_at INTEGER NOT NULL, PRIMARY KEY (session_id, item_id)) WITHOUT ROWID;
             CREATE UNIQUE INDEX items_session_seq ON items (session_id, seq);
             CREATE TABLE turn_inputs (session_id BLOB NOT NULL, after_seq INTEGER NOT NULL, \
               n INTEGER NOT NULL, turn_id BLOB NOT NULL, echo_id BLOB NOT NULL, \
               data BLOB NOT NULL, PRIMARY KEY (session_id, after_seq, n)) WITHOUT ROWID;",
        )
        .unwrap();
        let session = SessionId::new();
        let item = Item {
            created_at: None,
            source: None,
            id: ItemId::new(),
            turn: None,
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "last".into(),
                }],
            },
            native_id: None,
            parent: None,
            order: None,
            hosted_message_id: None,
        };
        let echo = ItemId::new();
        let input = SentInput::of(
            TurnId::new(),
            echo,
            &[ContentBlock::Text {
                text: "after".into(),
            }],
            &[InputOrigin::Person],
        );
        conn.execute(
            "INSERT INTO items VALUES (?1, ?2, ?3, NULL, ?4, 0)",
            rusqlite::params![
                session.as_bytes().as_slice(),
                item.id.as_bytes().as_slice(),
                i64::MAX,
                crate::codec::encode_item(&item).unwrap()
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO turn_inputs VALUES (?1, ?2, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                session.as_bytes().as_slice(),
                i64::MAX,
                input.turn.as_bytes().as_slice(),
                echo.as_bytes().as_slice(),
                crate::codec::encode(&input).unwrap()
            ],
        )
        .unwrap();
        let unlimited = WalkLimits {
            budget: u64::MAX,
            max_stored: u64::MAX,
            max_decoded: u64::MAX,
            max_rows: u64::MAX,
        };
        for before in [Pos::item(u64::MAX), Pos::END] {
            let mut seen = Vec::new();
            walk(&conn, session, (0, before), false, unlimited, |pos, row| {
                seen.push((pos, matches!(row, Row::Input { .. })));
                true
            })
            .unwrap();
            assert_eq!(
                seen,
                [
                    (Pos::item(i64::MAX as u64), false),
                    (
                        Pos {
                            seq: i64::MAX as u64,
                            input: Some(i64::MAX as u64)
                        },
                        true
                    )
                ],
                "{before:?}"
            );
        }
    }
}
