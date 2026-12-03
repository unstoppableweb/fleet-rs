//! Watches (migration 0019): the write ops behind the `*Watch*`
//! [`WriteCmd`](crate::WriteCmd)s and the read helpers.
//!
//! Every write that touches more than one row is one op, so it is atomic:
//! a tick writes its events and its tree observations together, a claim
//! creates a batch and claims its events together, and ending a watch moves
//! its open events into its final batch in the same write.

use fleet_core::watch::{
    MAX_ACTIVE_PER_WATCHER, MAX_ACTIVE_WATCHES, MAX_ENDED_PER_WATCHER, MAX_MEMBERSHIPS,
    MAX_MEMBERSHIPS_PER_WATCHER, MAX_OVERFLOW_ROWS_PER_WATCH, MAX_TREES_PER_WATCH, RETENTION_MS,
    Watch, WatchBatch, WatchBatchError, WatchBatchState, WatchEndReason, WatchEvent,
    WatchEventKind, WatchRowLimits, WatchTree,
};
use std::fmt::Write as _;

use fleet_core::{SessionId, Timestamp, TurnId, WatchBatchId, WatchId};
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::page::{Page, Paged};
use crate::repo::{IdBytes, after_id, blob, id_paged, json_col, query_opt, query_rows};

/// Kinds outside every row limit, as an SQL list.
const MANDATORY: &str = "('state', 'overflow', 'ended')";
/// The key space of rows the store writes itself (`overflow`, `ended`).
const STORE_KEY_PREFIX: &str = "store:";
/// A batch whose rows retention lets go at cutoff `p` (README D5): delivered
/// or cancelled before it, failed and announced before it, or failed with no
/// events (a pointer-only notice) before it. Never NULL, so `NOT` of it is
/// safe for an unannounced batch.
fn done_batch(b: &str, p: &str) -> String {
    format!(
        "(({b}.state IN ('delivered', 'cancelled') AND {b}.updated_at < {p}) \
         OR ({b}.state = 'failed' AND {b}.announced_at IS NOT NULL \
             AND {b}.announced_at < {p}) \
         OR ({b}.state = 'failed' AND {b}.updated_at < {p} AND NOT EXISTS \
             (SELECT 1 FROM watch_events x WHERE x.batch_id = {b}.id)))"
    )
}

/// When the watcher of watch `w` was lost (deleted or failed), if it was.
const LOST_AT: &str = "coalesce(w.watcher_gone_at, CASE WHEN json_extract(w.data, '$.reason') \
     IN ('watcher_deleted', 'watcher_failed') THEN w.ended_at END)";

/// An ended watch `w` that may go: its watcher was lost before the 7-day
/// cutoff `week`, or it has no unclaimed event and every batch is done at
/// cutoff `rows` (`done_batch`). A failed batch with no events from before
/// `week` does not count: prune deletes it first (same answer before and
/// after the hourly prune).
fn prunable_watch(rows: &str, week: &str) -> String {
    format!(
        "(w.state = 'ended' AND ({LOST_AT} < {week} \
         OR (NOT EXISTS (SELECT 1 FROM watch_events e \
                 WHERE e.watch_id = w.id AND e.batch_id IS NULL) \
             AND NOT EXISTS (SELECT 1 FROM watch_batches b \
                 WHERE b.watch_id = w.id AND NOT {} \
                 AND NOT (b.state = 'failed' AND b.updated_at < {week} AND NOT EXISTS \
                     (SELECT 1 FROM watch_events x WHERE x.batch_id = b.id))))))",
        done_batch("b", rows)
    )
}

/// The end of a watch moves the events of its proven-not-sent batches, then
/// its unclaimed events, into its final batch `?2`. Two statements, so each
/// reads only those rows (`watch_events_batch`, `watch_events_open`).
const END_MOVE_PENDING: &str = "UPDATE watch_events SET batch_id = ?2 WHERE batch_id IN \
     (SELECT id FROM watch_batches WHERE watch_id = ?1 AND state = 'pending' AND last = 0)";
const END_MOVE_OPEN: &str =
    "UPDATE watch_events SET batch_id = ?2 WHERE watch_id = ?1 AND batch_id IS NULL";

const EVENT_COLUMNS: &str = "e.seq, e.at, e.kind, e.root, e.session, e.key, e.line, e.batch_id";

/// The events of watch `?1` after seq `?2`, at most `?3`, with their batch's
/// state.
fn events_query(undelivered: bool) -> String {
    if undelivered {
        // Unclaimed rows through `watch_events_open`, and those of pending
        // and sending batches through the batch indexes; never the
        // delivered log.
        format!(
            "SELECT * FROM (SELECT {EVENT_COLUMNS}, NULL FROM watch_events e \
             WHERE e.watch_id = ?1 AND e.batch_id IS NULL AND e.seq > ?2 \
             UNION ALL SELECT {EVENT_COLUMNS}, b.state FROM watch_batches b \
             JOIN watch_events e ON e.batch_id = b.id \
             WHERE b.watch_id = ?1 AND b.state IN ('pending', 'sending') AND e.seq > ?2) \
             ORDER BY 1 LIMIT ?3"
        )
    } else {
        format!(
            "SELECT {EVENT_COLUMNS}, b.state FROM watch_events e \
             LEFT JOIN watch_batches b ON b.id = e.batch_id \
             WHERE e.watch_id = ?1 AND e.seq > ?2 ORDER BY e.seq LIMIT ?3"
        )
    }
}

/// What watches hold of the membership caps: an active one its trees, or
/// the STATE rows it keeps if more, and at least the one row of an empty
/// scope (D3); an ended one the STATE rows it keeps (D5).
const CHARGE: &str = "coalesce(sum(CASE WHEN state = 'active' \
     THEN max(members, state_rows, 1) ELSE state_rows END), 0)";

/// One detection tick of one watch, written atomically by
/// [`WriteCmd::ApplyWatchTick`](crate::WriteCmd::ApplyWatchTick).
#[derive(Debug, Clone)]
pub struct WatchTick {
    /// The watch; it must be active.
    pub watch: WatchId,
    /// The watch's generation counter after this tick. Never lower than the
    /// stored one.
    pub generation: u64,
    /// New events. `seq`, `batch` and `batch_state` are ignored; an event
    /// whose key the watch already logged is skipped.
    pub events: Vec<WatchEvent>,
    /// Changed tree observations, inserted or replaced by root.
    pub trees: Vec<WatchTree>,
    /// Roots that left the scope: their observations are dropped.
    pub dropped: Vec<SessionId>,
    /// Events the engine itself could not log (a scope past its membership
    /// cap), added to the overflow count.
    pub overflow: u32,
    /// Row limits; events past one are counted in the overflow row instead.
    pub limits: WatchRowLimits,
    /// When it was sampled.
    pub at: Timestamp,
}

/// Which watches [`list`] returns. Empty fields do not restrict.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchFilter {
    /// Only this watcher's.
    pub watcher: Option<SessionId>,
    /// Only active (`true`) or only ended (`false`) ones.
    pub active: Option<bool>,
}

/// Which batches [`batches`] returns. Empty fields do not restrict.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchFilter {
    /// Only this watch's.
    pub watch: Option<WatchId>,
    /// Only this watcher's.
    pub watcher: Option<SessionId>,
    /// Only these states.
    pub states: Vec<WatchBatchState>,
}

/// A failed batch whose seq range no delivered notice has named yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unannounced {
    /// The failed batch.
    pub batch: WatchBatchId,
    /// Its first event's seq.
    pub first: u64,
    /// Its last event's seq.
    pub last: u64,
}

#[derive(Debug)]
pub(crate) struct PreparedEvent {
    at: i64,
    kind: &'static str,
    mandatory: bool,
    root: Option<IdBytes>,
    session: Option<IdBytes>,
    key: String,
    line: String,
}

/// A watch write with its payload encoded.
#[derive(Debug)]
pub(crate) enum WatchOp {
    Create {
        id: IdBytes,
        watcher: IdBytes,
        by_session: bool,
        members: i64,
        created_at: i64,
        data: String,
    },
    End {
        id: IdBytes,
        reason: String,
        at: i64,
        final_batch: IdBytes,
        line: String,
    },
    Tick {
        watch: IdBytes,
        generation: i64,
        at: i64,
        events: Vec<PreparedEvent>,
        trees: Vec<(IdBytes, String)>,
        dropped: Vec<IdBytes>,
        overflow: i64,
        limits: WatchRowLimits,
    },
    Claim {
        batch: IdBytes,
        watch: IdBytes,
        through_seq: i64,
        announces: Vec<IdBytes>,
        at: i64,
    },
    Move {
        batch: IdBytes,
        from: &'static str,
        to: &'static str,
        turn: Option<IdBytes>,
        error: Option<String>,
        announces: Vec<IdBytes>,
        at: i64,
    },
    WatcherGone {
        watcher: IdBytes,
        at: i64,
    },
    FailSending {
        at: i64,
    },
    Prune {
        now: i64,
        cutoff: i64,
    },
}

fn tag<T: Serialize>(value: &T) -> Result<String> {
    match serde_json::to_value(value)? {
        serde_json::Value::String(s) => Ok(s),
        other => Err(StoreError::Serde(format!(
            "expected a string tag, got {other}"
        ))),
    }
}

fn from_tag<T: DeserializeOwned>(text: &str) -> Result<T> {
    Ok(serde_json::from_value(serde_json::Value::String(
        text.to_owned(),
    ))?)
}

/// A seq bound: one past SQLite's range means "all of them".
fn seq_bound(seq: u64) -> i64 {
    i64::try_from(seq).unwrap_or(i64::MAX)
}

fn seq_param(seq: u64) -> Result<i64> {
    i64::try_from(seq).map_err(|_| StoreError::Serde("watch seq exceeds SQLite's range".into()))
}

pub(crate) fn prepare_create(watch: &Watch, members: u32) -> Result<WatchOp> {
    if !watch.is_active() {
        return Err(StoreError::Refused("a watch is created active".into()));
    }
    // The end adds one in SQL; keep that inside SQLite's integer range.
    if i64::try_from(watch.revision).map_or(true, |r| r == i64::MAX) {
        return Err(StoreError::Refused("watch revision out of range".into()));
    }
    Ok(WatchOp::Create {
        id: *watch.id.as_bytes(),
        watcher: *watch.watcher.as_bytes(),
        by_session: matches!(
            watch.creator,
            fleet_core::watch::WatchCreator::Session { .. }
        ),
        members: i64::from(members),
        created_at: watch.created_at.as_millis(),
        data: serde_json::to_string(watch)?,
    })
}

pub(crate) fn prepare_end(
    id: WatchId,
    reason: WatchEndReason,
    at: Timestamp,
    final_batch: WatchBatchId,
    line: String,
) -> Result<WatchOp> {
    Ok(WatchOp::End {
        id: *id.as_bytes(),
        reason: tag(&reason)?,
        at: at.as_millis(),
        final_batch: *final_batch.as_bytes(),
        line,
    })
}

pub(crate) fn prepare_tick(tick: WatchTick) -> Result<WatchOp> {
    // `overflow` and `ended` rows, and their `store:` key space, belong to
    // the store's own paths, so a tick key never collides with them.
    if let Some(e) = tick.events.iter().find(|e| {
        matches!(e.kind, WatchEventKind::Overflow | WatchEventKind::Ended)
            || e.key.starts_with(STORE_KEY_PREFIX)
    }) {
        return Err(StoreError::Refused(format!(
            "a tick cannot log a `{}` event or a `{STORE_KEY_PREFIX}` key",
            e.kind.as_str()
        )));
    }
    let events = tick
        .events
        .into_iter()
        .map(|e| PreparedEvent {
            at: e.at.as_millis(),
            kind: e.kind.as_str(),
            mandatory: e.kind.is_mandatory(),
            root: e.root.map(|r| *r.as_bytes()),
            session: e.session.map(|s| *s.as_bytes()),
            key: e.key,
            line: e.line,
        })
        .collect();
    let trees = tick
        .trees
        .iter()
        .map(|t| Ok((*t.root.as_bytes(), serde_json::to_string(t)?)))
        .collect::<Result<_>>()?;
    Ok(WatchOp::Tick {
        watch: *tick.watch.as_bytes(),
        generation: seq_param(tick.generation)?,
        at: tick.at.as_millis(),
        events,
        trees,
        dropped: tick.dropped.iter().map(|r| *r.as_bytes()).collect(),
        overflow: i64::from(tick.overflow),
        limits: tick.limits,
    })
}

pub(crate) fn prepare_claim(
    batch: WatchBatchId,
    watch: WatchId,
    through_seq: u64,
    announces: &[WatchBatchId],
    at: Timestamp,
) -> WatchOp {
    WatchOp::Claim {
        batch: *batch.as_bytes(),
        watch: *watch.as_bytes(),
        through_seq: seq_bound(through_seq),
        announces: announces.iter().map(|b| *b.as_bytes()).collect(),
        at: at.as_millis(),
    }
}

pub(crate) fn prepare_move(
    batch: WatchBatchId,
    from: WatchBatchState,
    to: WatchBatchState,
    turn: Option<TurnId>,
    error: Option<WatchBatchError>,
    announces: &[WatchBatchId],
    at: Timestamp,
) -> Result<WatchOp> {
    if !from.can_move_to(to) {
        return Err(StoreError::Refused(format!(
            "a watch batch cannot move from {} to {}",
            from.as_str(),
            to.as_str()
        )));
    }
    Ok(WatchOp::Move {
        batch: *batch.as_bytes(),
        from: from.as_str(),
        to: to.as_str(),
        turn: turn.map(|t| *t.as_bytes()),
        error: error.as_ref().map(tag).transpose()?,
        announces: announces.iter().map(|b| *b.as_bytes()).collect(),
        at: at.as_millis(),
    })
}

pub(crate) const fn prepare_watcher_gone(watcher: SessionId, at: Timestamp) -> WatchOp {
    WatchOp::WatcherGone {
        watcher: *watcher.as_bytes(),
        at: at.as_millis(),
    }
}

pub(crate) const fn prepare_fail_sending(at: Timestamp) -> WatchOp {
    WatchOp::FailSending { at: at.as_millis() }
}

pub(crate) const fn prepare_prune(now: Timestamp) -> WatchOp {
    WatchOp::Prune {
        now: now.as_millis(),
        cutoff: now.as_millis().saturating_sub(RETENTION_MS),
    }
}

fn exhausted(what: &str) -> StoreError {
    StoreError::Exhausted(format!("watch limit reached: {what}"))
}

impl WatchOp {
    /// Applies the op; the caller wraps it in a savepoint.
    pub(crate) fn apply(&self, conn: &Connection) -> Result<u64> {
        match self {
            Self::Create {
                id,
                watcher,
                by_session,
                members,
                created_at,
                data,
            } => create(conn, id, watcher, *by_session, *members, *created_at, data),
            Self::End {
                id,
                reason,
                at,
                final_batch,
                line,
            } => end(conn, id, reason, *at, final_batch, line),
            Self::Tick {
                watch,
                generation,
                at,
                events,
                trees,
                dropped,
                overflow,
                limits,
            } => tick(
                conn,
                watch,
                *generation,
                *at,
                events,
                trees,
                dropped,
                *overflow,
                *limits,
            ),
            Self::Claim {
                batch,
                watch,
                through_seq,
                announces,
                at,
            } => claim(conn, batch, watch, *through_seq, announces, *at),
            Self::Move {
                batch,
                from,
                to,
                turn,
                error,
                announces,
                at,
            } => move_batch(
                conn,
                batch,
                (from, to),
                turn.as_ref(),
                error.as_deref(),
                announces,
                *at,
            ),
            Self::WatcherGone { watcher, at } => Ok(conn
                .prepare_cached(
                    "UPDATE watches SET watcher_gone_at = ?2 \
                     WHERE watcher = ?1 AND watcher_gone_at IS NULL",
                )?
                .execute(params![watcher, at])?
                as u64),
            Self::FailSending { at } => Ok(conn
                .prepare_cached(
                    "UPDATE watch_batches SET state = 'failed', error = 'daemon_stopped', \
                     updated_at = ?1 WHERE state = 'sending'",
                )?
                .execute(params![at])? as u64),
            Self::Prune { now, cutoff } => prune(conn, *now, *cutoff),
        }
    }
}

fn create(
    conn: &Connection,
    id: &IdBytes,
    watcher: &IdBytes,
    by_session: bool,
    members: i64,
    created_at: i64,
    data: &str,
) -> Result<u64> {
    if members > i64::from(MAX_TREES_PER_WATCH) {
        return Err(exhausted("trees per watch"));
    }
    let charge = members.max(1);
    let cutoff = created_at.saturating_sub(RETENTION_MS);
    let (active, mut held, mut ended): (i64, i64, i64) = conn
        .prepare_cached(&format!(
            "SELECT coalesce(sum(state = 'active'), 0), {CHARGE}, \
             coalesce(sum(state = 'ended'), 0) FROM watches WHERE watcher = ?1"
        ))?
        .query_row(params![watcher], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let (all_active, mut all_held): (i64, i64) = conn
        .prepare_cached(&format!(
            "SELECT coalesce(sum(state = 'active'), 0), {CHARGE} FROM watches"
        ))?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if active >= i64::from(MAX_ACTIVE_PER_WATCHER) {
        return Err(exhausted("active watches per watcher"));
    }
    if all_active >= i64::from(MAX_ACTIVE_WATCHES) {
        return Err(exhausted("active watches"));
    }
    let mut rows = 0;
    loop {
        let (short, needs_rows) = if ended >= i64::from(MAX_ENDED_PER_WATCHER) {
            ("ended watches per watcher", false)
        } else if held + charge > i64::from(MAX_MEMBERSHIPS_PER_WATCHER) {
            ("memberships per watcher", true)
        } else if all_held + charge > i64::from(MAX_MEMBERSHIPS) {
            ("memberships", true)
        } else {
            break;
        };
        // Reclaim the oldest ended watch of this watcher, as of this create.
        // At the ended-watch limit, D5 lets one go once retention lets its
        // rows go; for a membership cap, only one that prune itself would
        // delete now (its log kept its 7 days) and whose STATE rows free some
        // of the cap. A refusal later rolls this back with the rest of the op.
        let rows_cutoff = if needs_rows {
            cutoff.saturating_sub(RETENTION_MS)
        } else {
            cutoff
        };
        let oldest: Option<(Vec<u8>, i64)> = conn
            .prepare_cached(&format!(
                "SELECT w.id, w.state_rows FROM watches w WHERE w.watcher = ?2 AND {} \
                 AND (?4 = 0 OR w.state_rows > 0) ORDER BY w.ended_at, w.id LIMIT 1",
                prunable_watch("?1", "?3")
            ))?
            .query_row(params![rows_cutoff, watcher, cutoff, needs_rows], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?;
        let Some((oldest, freed)) = oldest else {
            return Err(exhausted(short));
        };
        rows += delete_watch(conn, &oldest)?;
        ended -= 1;
        held -= freed;
        all_held -= freed;
    }
    rows += conn
        .prepare_cached(
            "INSERT INTO watches (id, watcher, state, by_session, members, created_at, data) \
             VALUES (?1, ?2, 'active', ?3, ?4, ?5, ?6)",
        )?
        .execute(params![id, watcher, by_session, members, created_at, data])? as u64;
    Ok(rows)
}

fn delete_watch(conn: &Connection, id: &[u8]) -> Result<u64> {
    // Trigger `watches_deleted` deletes its events first; the rest cascades.
    Ok(conn
        .prepare_cached("DELETE FROM watches WHERE id = ?1")?
        .execute(params![id])? as u64)
}

fn end(
    conn: &Connection,
    id: &IdBytes,
    reason: &str,
    at: i64,
    final_batch: &IdBytes,
    line: &str,
) -> Result<u64> {
    let ended = conn
        .prepare_cached(
            "UPDATE watches SET state = 'ended', ended_at = ?2, data = json_set(data, \
             '$.state', 'ended', '$.reason', ?3, '$.at', ?2, \
             '$.revision', json_extract(data, '$.revision') + 1) \
             WHERE id = ?1 AND state = 'active'",
        )?
        .execute(params![id, at, reason])?;
    if ended == 0 {
        return Ok(0);
    }
    conn.prepare_cached(
        "INSERT INTO watch_batches \
         (id, watch_id, watcher, attempt, state, last, created_at, updated_at) \
         SELECT ?1, id, watcher, 0, 'pending', 1, ?3, ?3 FROM watches WHERE id = ?2",
    )?
    .execute(params![final_batch, id, at])?;
    // A waiting overflow count goes out with the end: in the open overflow
    // row if there is room, else on the `ended` line, so a watch never has
    // more than its two mandatory rows (README D5).
    log_overflow(conn, id, at, 0, i64::from(MAX_OVERFLOW_ROWS_PER_WATCH))?;
    conn.prepare_cached(
        "INSERT INTO watch_events (watch_id, at, kind, key, line) SELECT ?1, ?2, 'ended', \
         'store:ended', CASE WHEN overflow_due > 0 \
             THEN printf('%s; %d events not logged (backlog full)', ?3, overflow_due) \
             ELSE ?3 END FROM watches WHERE id = ?1",
    )?
    .execute(params![id, at, line])?;
    conn.prepare_cached("UPDATE watches SET overflow_due = 0 WHERE id = ?1 AND overflow_due > 0")?
        .execute(params![id])?;
    // Unclaimed events and those of proven-not-sent batches go into the
    // final batch; failed and sending batches keep theirs.
    let moved = conn
        .prepare_cached(END_MOVE_PENDING)?
        .execute(params![id, final_batch])?
        + conn
            .prepare_cached(END_MOVE_OPEN)?
            .execute(params![id, final_batch])?;
    conn.prepare_cached(
        "UPDATE watch_batches SET state = 'cancelled', updated_at = ?2 \
         WHERE watch_id = ?1 AND state = 'pending' AND last = 0",
    )?
    .execute(params![id, at])?;
    Ok(1 + moved as u64)
}

#[expect(clippy::too_many_arguments, reason = "the fields of one prepared op")]
fn tick(
    conn: &Connection,
    watch: &IdBytes,
    generation: i64,
    at: i64,
    events: &[PreparedEvent],
    trees: &[(IdBytes, String)],
    dropped: &[IdBytes],
    engine_overflow: i64,
    limits: WatchRowLimits,
) -> Result<u64> {
    let before = charge_of(conn, watch)?;
    let mut rows = 0;
    let mut overflow = engine_overflow;
    if events.iter().any(|e| !e.mandatory) {
        let mut room = Room::read(conn, watch, limits)?;
        for event in events {
            if event.mandatory || room.fits() {
                let added = insert_event(conn, watch, event)?;
                rows += added;
                if added > 0 && !event.mandatory {
                    room.take();
                }
            } else if !key_exists(conn, watch, &event.key)? {
                overflow += 1;
            }
        }
    } else {
        for event in events {
            rows += insert_event(conn, watch, event)?;
        }
    }
    rows += log_overflow(
        conn,
        watch,
        at,
        overflow,
        i64::from(MAX_OVERFLOW_ROWS_PER_WATCH),
    )?;
    for (root, data) in trees {
        rows += conn
            .prepare_cached(
                "INSERT INTO watch_trees (watch_id, root, data) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(watch_id, root) DO UPDATE SET data = excluded.data",
            )?
            .execute(params![watch, root, data])? as u64;
    }
    for root in dropped {
        rows += conn
            .prepare_cached("DELETE FROM watch_trees WHERE watch_id = ?1 AND root = ?2")?
            .execute(params![watch, root])? as u64;
    }
    if !trees.is_empty() || !dropped.is_empty() {
        conn.prepare_cached(
            "UPDATE watches SET members = \
             (SELECT count(*) FROM watch_trees WHERE watch_id = ?1) WHERE id = ?1",
        )?
        .execute(params![watch])?;
    }
    // A tick that grows the watch's charge (trees or STATE rows) is held to
    // the caps that admission checks (README D8); a refusal rolls back
    // every row above, so the engine can retry without the extra trees.
    let after = charge_of(conn, watch)?;
    if after.held > before.held || after.members > before.members {
        check_caps(conn, &after)?;
    }
    // Checked last on purpose: a refusal rolls back every row above.
    let current = conn
        .prepare_cached(
            "UPDATE watches SET data = json_set(data, '$.generation', ?2) WHERE id = ?1 \
             AND state = 'active' AND coalesce(json_extract(data, '$.generation'), 0) <= ?2",
        )?
        .execute(params![watch, generation])?;
    if current == 0 {
        return Err(StoreError::Refused(
            "a watch tick needs an active watch and a generation not below the stored one".into(),
        ));
    }
    Ok(rows)
}

/// A watch's trees and what it holds of the membership caps.
struct Charge {
    watcher: Vec<u8>,
    members: i64,
    held: i64,
}

fn charge_of(conn: &Connection, watch: &IdBytes) -> Result<Charge> {
    conn.prepare_cached(
        "SELECT watcher, members, max(members, state_rows, 1) FROM watches WHERE id = ?1",
    )?
    .query_row(params![watch], |r| {
        Ok(Charge {
            watcher: r.get(0)?,
            members: r.get(1)?,
            held: r.get(2)?,
        })
    })
    .optional()?
    .ok_or_else(|| StoreError::NotFound("watch".into()))
}

/// Refuses with [`StoreError::Exhausted`] when a watch is past the trees per
/// watch, or its watcher or the daemon is past a membership cap.
fn check_caps(conn: &Connection, watch: &Charge) -> Result<()> {
    if watch.members > i64::from(MAX_TREES_PER_WATCH) {
        return Err(exhausted("trees per watch"));
    }
    let held: i64 = conn
        .prepare_cached(&format!("SELECT {CHARGE} FROM watches WHERE watcher = ?1"))?
        .query_row(params![watch.watcher], |r| r.get(0))?;
    if held > i64::from(MAX_MEMBERSHIPS_PER_WATCHER) {
        return Err(exhausted("memberships per watcher"));
    }
    let all: i64 = conn
        .prepare_cached(&format!("SELECT {CHARGE} FROM watches"))?
        .query_row([], |r| r.get(0))?;
    if all > i64::from(MAX_MEMBERSHIPS) {
        return Err(exhausted("memberships"));
    }
    Ok(())
}

/// Adds `overflow` plus any count waiting on the watch to the watch's open
/// `overflow` row, or to a new one while the watch has fewer than `cap`
/// overflow rows; otherwise the count waits on the watch. A no-op when there
/// is nothing to log.
fn log_overflow(
    conn: &Connection,
    watch: &IdBytes,
    at: i64,
    overflow: i64,
    cap: i64,
) -> Result<u64> {
    let due: i64 = conn
        .prepare_cached("SELECT overflow_due FROM watches WHERE id = ?1")?
        .query_row(params![watch], |r| r.get(0))
        .optional()?
        .ok_or_else(|| StoreError::NotFound("watch".into()))?;
    let n = overflow + due;
    if n == 0 {
        return Ok(0);
    }
    let mut logged = conn
        .prepare_cached(
            "UPDATE watch_events SET n = n + ?2, \
             line = printf('%d events not logged (backlog full)', n + ?2) \
             WHERE watch_id = ?1 AND kind = 'overflow' AND batch_id IS NULL",
        )?
        .execute(params![watch, n])?;
    if logged == 0 {
        logged = conn
            .prepare_cached(
                "INSERT INTO watch_events (watch_id, at, kind, key, line, n) SELECT ?1, ?2, \
                 'overflow', 'store:overflow:' || (overflow_seq + 1), \
                 printf('%d events not logged (backlog full)', ?3), ?3 FROM watches \
                 WHERE id = ?1 AND (SELECT count(*) FROM watch_events \
                        WHERE watch_id = ?1 AND kind = 'overflow') < ?4",
            )?
            .execute(params![watch, at, n, cap])?;
        if logged > 0 {
            conn.prepare_cached(
                "UPDATE watches SET overflow_seq = overflow_seq + 1 WHERE id = ?1",
            )?
            .execute(params![watch])?;
        }
    }
    let left = if logged == 0 { n } else { 0 };
    if left != due {
        conn.prepare_cached("UPDATE watches SET overflow_due = ?2 WHERE id = ?1")?
            .execute(params![watch, left])?;
    }
    Ok(logged as u64)
}

/// What a tick may still log under the row limits.
struct Room {
    held: i64,
    undelivered: i64,
    total: i64,
    watcher: i64,
    session_created: Option<i64>,
    keys: i64,
    limits: WatchRowLimits,
}

impl Room {
    fn read(conn: &Connection, watch: &IdBytes, limits: WatchRowLimits) -> Result<Self> {
        // Reads only held rows (unclaimed, through `watch_events_open`, and
        // those of held batches), never the delivered log.
        let (unclaimed, open, failed): (i64, i64, i64) = conn
            .prepare_cached(&format!(
                "SELECT (SELECT count(*) FROM watch_events \
                     WHERE watch_id = ?1 AND batch_id IS NULL AND kind NOT IN {MANDATORY}), \
                 (SELECT count(*) FROM watch_batches b JOIN watch_events e ON e.batch_id = b.id \
                     WHERE b.watch_id = ?1 AND b.state IN ('pending', 'sending') \
                     AND e.kind NOT IN {MANDATORY}), \
                 (SELECT count(*) FROM watch_batches b JOIN watch_events e ON e.batch_id = b.id \
                     WHERE b.watch_id = ?1 AND b.state = 'failed' AND b.announced_at IS NULL \
                     AND e.kind NOT IN {MANDATORY})"
            ))?
            .query_row(params![watch], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        let (held, undelivered) = (unclaimed + open + failed, unclaimed + open);
        // `keys` counts limited keys only (`watch_keys.limited`).
        let (watcher, by_session, keys): (Vec<u8>, bool, i64) = conn
            .prepare_cached("SELECT watcher, by_session, keys FROM watches WHERE id = ?1")?
            .query_row(params![watch], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?
            .ok_or_else(|| StoreError::NotFound("watch".into()))?;
        // The migration's triggers keep these counts.
        let count = |scope: &[u8]| -> Result<i64> {
            Ok(conn
                .prepare_cached("SELECT n FROM watch_row_counts WHERE scope = ?1")?
                .query_row(params![scope], |r| r.get(0))
                .optional()?
                .unwrap_or(0))
        };
        let (total, of_watcher, session_created) = (count(&[0])?, count(&watcher)?, count(&[1])?);
        Ok(Self {
            held,
            undelivered,
            total,
            watcher: of_watcher,
            session_created: by_session.then_some(session_created),
            keys,
            limits,
        })
    }

    fn fits(&self) -> bool {
        let l = &self.limits;
        self.held < i64::from(l.held_per_watch)
            && self.undelivered < i64::from(l.undelivered_per_watch)
            && self.total < i64::from(l.total)
            && self.watcher < i64::from(l.per_watcher)
            && self
                .session_created
                .is_none_or(|n| n < i64::from(l.session_created))
            && self.keys < i64::from(l.keys_per_watch)
    }

    fn take(&mut self) {
        self.held += 1;
        self.undelivered += 1;
        self.total += 1;
        self.watcher += 1;
        self.keys += 1;
        if let Some(n) = &mut self.session_created {
            *n += 1;
        }
    }
}

fn insert_event(conn: &Connection, watch: &IdBytes, e: &PreparedEvent) -> Result<u64> {
    // The key table, not the event, is the dedupe record: it outlives prune.
    let new = conn
        .prepare_cached(
            "INSERT INTO watch_keys (watch_id, key, limited) VALUES (?1, ?2, ?3) \
             ON CONFLICT(watch_id, key) DO NOTHING",
        )?
        .execute(params![watch, e.key, !e.mandatory])?;
    if new == 0 {
        return Ok(0);
    }
    Ok(conn
        .prepare_cached(
            "INSERT INTO watch_events (watch_id, at, kind, root, session, key, line) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT(watch_id, key) DO NOTHING",
        )?
        .execute(params![
            watch, e.at, e.kind, e.root, e.session, e.key, e.line
        ])? as u64)
}

fn key_exists(conn: &Connection, watch: &IdBytes, key: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM watch_keys WHERE watch_id = ?1 AND key = ?2")?
        .query_row(params![watch, key], |_| Ok(()))
        .optional()?
        .is_some())
}

fn claim(
    conn: &Connection,
    batch: &IdBytes,
    watch: &IdBytes,
    through_seq: i64,
    announces: &[IdBytes],
    at: i64,
) -> Result<u64> {
    let created = conn
        .prepare_cached(
            "INSERT INTO watch_batches \
             (id, watch_id, watcher, attempt, state, last, created_at, updated_at) \
             SELECT ?1, id, watcher, 1, 'sending', 0, ?2, ?2 FROM watches WHERE id = ?3",
        )?
        .execute(params![batch, at, watch])?;
    if created == 0 {
        return Err(StoreError::NotFound("watch".into()));
    }
    let claimed = conn
        .prepare_cached(
            "UPDATE watch_events SET batch_id = ?1 \
             WHERE watch_id = ?2 AND batch_id IS NULL AND seq <= ?3",
        )?
        .execute(params![batch, watch, through_seq])?;
    for failed in announces {
        conn.prepare_cached(
            "UPDATE watch_batches SET announced_by = ?1 WHERE id = ?2 AND watch_id = ?3 \
             AND state = 'failed' AND announced_at IS NULL",
        )?
        .execute(params![batch, failed, watch])?;
    }
    Ok(1 + claimed as u64)
}

fn move_batch(
    conn: &Connection,
    batch: &IdBytes,
    (from, to): (&str, &str),
    turn: Option<&IdBytes>,
    error: Option<&str>,
    announces: &[IdBytes],
    at: i64,
) -> Result<u64> {
    let moved = conn
        .prepare_cached(
            "UPDATE watch_batches SET state = ?3, attempt = attempt + (?3 = 'sending'), \
             turn = coalesce(?4, turn), error = ?5, updated_at = ?6 \
             WHERE id = ?1 AND state = ?2",
        )?
        .execute(params![batch, from, to, turn, error, at])?;
    if moved == 0 {
        return Ok(0);
    }
    match to {
        "sending" => {
            // A retry names only what this attempt names.
            conn.prepare_cached(
                "UPDATE watch_batches SET announced_by = NULL \
                 WHERE announced_by = ?1 AND state = 'failed' AND announced_at IS NULL",
            )?
            .execute(params![batch])?;
            for failed in announces {
                conn.prepare_cached(
                    "UPDATE watch_batches SET announced_by = ?1 WHERE id = ?2 \
                     AND watch_id = (SELECT watch_id FROM watch_batches WHERE id = ?1) \
                     AND state = 'failed' AND announced_at IS NULL",
                )?
                .execute(params![batch, failed])?;
            }
        }
        "delivered" => {
            conn.prepare_cached(
                "UPDATE watch_batches SET announced_at = ?2 \
                 WHERE announced_by = ?1 AND state = 'failed' AND announced_at IS NULL",
            )?
            .execute(params![batch, at])?;
        }
        "pending" => {
            // Proven not sent after its watch ended (README D4): its events
            // join the pending final batch, and it is cancelled.
            let last: Option<Vec<u8>> = conn
                .prepare_cached(
                    "SELECT f.id FROM watch_batches b JOIN watches w ON w.id = b.watch_id \
                     JOIN watch_batches f ON f.watch_id = b.watch_id \
                         AND f.last = 1 AND f.state = 'pending' \
                     WHERE b.id = ?1 AND b.last = 0 AND w.state = 'ended'",
                )?
                .query_row(params![batch], |r| r.get(0))
                .optional()?;
            if let Some(last) = last {
                conn.prepare_cached("UPDATE watch_events SET batch_id = ?2 WHERE batch_id = ?1")?
                    .execute(params![batch, last])?;
                conn.prepare_cached(
                    "UPDATE watch_batches SET state = 'cancelled', updated_at = ?2 WHERE id = ?1",
                )?
                .execute(params![batch, at])?;
            }
        }
        _ => {}
    }
    Ok(moved as u64)
}

fn prune(conn: &Connection, now: i64, cutoff: i64) -> Result<u64> {
    // Per-batch retention applies to active watches; an ended watch keeps
    // its whole log until its row goes (README D5), except its failed
    // batches with no events, which hold nothing.
    let done = format!(
        "{} AND (watch_id IN (SELECT id FROM watches WHERE state = 'active') \
         OR (state = 'failed' AND NOT EXISTS \
             (SELECT 1 FROM watch_events x WHERE x.batch_id = watch_batches.id)))",
        done_batch("watch_batches", "?1")
    );
    let mut rows = conn
        .prepare_cached(&format!(
            "DELETE FROM watch_events WHERE batch_id IN (SELECT id FROM watch_batches WHERE {done})"
        ))?
        .execute(params![cutoff])?;
    rows += conn
        .prepare_cached(&format!("DELETE FROM watch_batches WHERE {done}"))?
        .execute(params![cutoff])?;
    let mut total = rows as u64;
    // An ended watch's row and log go together 7 days after retention let
    // all its rows go, that is when every batch was done 14 days ago; one
    // whose watcher was lost 7 days ago goes now, whatever it holds.
    let gone: Vec<Vec<u8>> = query_rows(
        conn,
        &format!(
            "SELECT w.id FROM watches w WHERE {}",
            prunable_watch("?1", "?2")
        ),
        vec![
            Value::Integer(cutoff.saturating_sub(RETENTION_MS)),
            Value::Integer(cutoff),
        ],
        |r| Ok(r.get(0)?),
    )?;
    for id in &gone {
        total += delete_watch(conn, id)?;
    }
    // Overflow rows pruned above make room for a waiting count.
    let waiting: Vec<Vec<u8>> = query_rows(
        conn,
        "SELECT id FROM watches WHERE state = 'active' AND overflow_due > 0",
        Vec::new(),
        |r| Ok(r.get(0)?),
    )?;
    for id in &waiting {
        let id: IdBytes = id
            .as_slice()
            .try_into()
            .map_err(|_| StoreError::Corrupt("watch id is not 16 bytes".into()))?;
        total += log_overflow(conn, &id, now, 0, i64::from(MAX_OVERFLOW_ROWS_PER_WATCH))?;
    }
    Ok(total)
}

// ---- reads ----

fn uuid_of(row: &Row<'_>, idx: usize) -> Result<Option<Uuid>> {
    let bytes: Option<Vec<u8>> = row.get(idx)?;
    bytes
        .map(|b| {
            <[u8; 16]>::try_from(b.as_slice())
                .map(Uuid::from_bytes)
                .map_err(|_| StoreError::Corrupt("watch id column is not 16 bytes".into()))
        })
        .transpose()
}

fn seq_of(row: &Row<'_>, idx: usize) -> Result<u64> {
    let seq: i64 = row.get(idx)?;
    u64::try_from(seq).map_err(|_| StoreError::Corrupt(format!("watch seq {seq}")))
}

/// One watch by id.
pub fn get(conn: &Connection, id: WatchId) -> Result<Option<Watch>> {
    query_opt(
        conn,
        "SELECT data FROM watches WHERE id = ?1",
        vec![blob(id.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// The watches matching `filter`, oldest first, keyset paged by id.
pub fn list(conn: &Connection, filter: &WatchFilter, page: &Page) -> Result<Paged<Watch>> {
    let (sql, params) = list_query(filter, page)?;
    let rows: Vec<Watch> = query_rows(conn, &sql, params, |row| json_col(row, 0))?;
    Ok(id_paged(rows, page, |w| w.id.as_bytes()))
}

/// The SQL and parameters of [`list`]: only the filters that are set, as
/// equality terms, so SQLite can use their indexes.
fn list_query(filter: &WatchFilter, page: &Page) -> Result<(String, Vec<Value>)> {
    let mut sql = String::from("SELECT data FROM watches WHERE id > ?1");
    let mut params = vec![blob(&after_id(page)?)];
    if let Some(watcher) = filter.watcher {
        params.push(blob(watcher.as_bytes()));
        let _ = write!(sql, " AND watcher = ?{}", params.len());
    }
    if let Some(active) = filter.active {
        params.push(Value::Text(if active { "active" } else { "ended" }.into()));
        let _ = write!(sql, " AND state = ?{}", params.len());
    }
    params.push(Value::Integer(i64::from(page.clamped_limit()) + 1));
    let _ = write!(sql, " ORDER BY id LIMIT ?{}", params.len());
    Ok((sql, params))
}

/// Up to `limit` events of `watch` after `after_seq`, in seq order, each with
/// its batch's state. With `undelivered`, only events not yet sent: unclaimed,
/// or in a pending or sending batch.
pub fn events(
    conn: &Connection,
    watch: WatchId,
    after_seq: u64,
    limit: u32,
    undelivered: bool,
) -> Result<Vec<WatchEvent>> {
    query_rows(
        conn,
        &events_query(undelivered),
        vec![
            blob(watch.as_bytes()),
            Value::Integer(seq_bound(after_seq)),
            Value::Integer(i64::from(limit)),
        ],
        |row| {
            Ok(WatchEvent {
                seq: seq_of(row, 0)?,
                watch,
                at: Timestamp(row.get(1)?),
                kind: from_tag::<WatchEventKind>(&row.get::<_, String>(2)?)?,
                root: uuid_of(row, 3)?.map(SessionId::from_uuid),
                session: uuid_of(row, 4)?.map(SessionId::from_uuid),
                key: row.get(5)?,
                line: row.get(6)?,
                batch: uuid_of(row, 7)?.map(WatchBatchId::from_uuid),
                batch_state: row
                    .get::<_, Option<String>>(8)?
                    .map(|s| from_tag(&s))
                    .transpose()?,
            })
        },
    )
}

const BATCH_COLUMNS: &str = "id, watch_id, watcher, attempt, state, last, announced_by, turn, \
                             error, announced_at, created_at, updated_at";

fn batch_row(row: &Row<'_>) -> Result<WatchBatch> {
    let id = |idx| -> Result<Uuid> {
        uuid_of(row, idx)?.ok_or_else(|| StoreError::Corrupt("watch batch id is null".into()))
    };
    Ok(WatchBatch {
        id: WatchBatchId::from_uuid(id(0)?),
        watch: WatchId::from_uuid(id(1)?),
        watcher: SessionId::from_uuid(id(2)?),
        attempt: row.get(3)?,
        state: from_tag(&row.get::<_, String>(4)?)?,
        last: row.get(5)?,
        announced_by: uuid_of(row, 6)?.map(WatchBatchId::from_uuid),
        turn: uuid_of(row, 7)?.map(TurnId::from_uuid),
        error: row
            .get::<_, Option<String>>(8)?
            .map(|s| from_tag(&s))
            .transpose()?,
        announced_at: row.get::<_, Option<i64>>(9)?.map(Timestamp),
        created_at: Timestamp(row.get(10)?),
        updated_at: Timestamp(row.get(11)?),
    })
}

/// One batch by id.
pub fn batch(conn: &Connection, id: WatchBatchId) -> Result<Option<WatchBatch>> {
    query_opt(
        conn,
        &format!("SELECT {BATCH_COLUMNS} FROM watch_batches WHERE id = ?1"),
        vec![blob(id.as_bytes())],
        batch_row,
    )
}

/// Up to `limit` batches matching `filter`, oldest first.
pub fn batches(conn: &Connection, filter: &BatchFilter, limit: u32) -> Result<Vec<WatchBatch>> {
    let (sql, params) = batches_query(filter, limit);
    query_rows(conn, &sql, params, batch_row)
}

/// The SQL and parameters of [`batches`], built like [`list_query`].
fn batches_query(filter: &BatchFilter, limit: u32) -> (String, Vec<Value>) {
    let mut sql = format!("SELECT {BATCH_COLUMNS} FROM watch_batches WHERE 1");
    let mut params = Vec::new();
    if let Some(watch) = filter.watch {
        params.push(blob(watch.as_bytes()));
        let _ = write!(sql, " AND watch_id = ?{}", params.len());
    }
    if let Some(watcher) = filter.watcher {
        params.push(blob(watcher.as_bytes()));
        let _ = write!(sql, " AND watcher = ?{}", params.len());
    }
    if !filter.states.is_empty() {
        sql.push_str(" AND state IN (");
        for (i, state) in filter.states.iter().enumerate() {
            params.push(Value::Text(state.as_str().to_owned()));
            let _ = write!(sql, "{}?{}", if i == 0 { "" } else { "," }, params.len());
        }
        sql.push(')');
    }
    params.push(Value::Integer(i64::from(limit)));
    let _ = write!(sql, " ORDER BY created_at, id LIMIT ?{}", params.len());
    (sql, params)
}

/// The stored tree observations of `watch`.
pub fn trees(conn: &Connection, watch: WatchId) -> Result<Vec<WatchTree>> {
    query_rows(
        conn,
        "SELECT data FROM watch_trees WHERE watch_id = ?1",
        vec![blob(watch.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// The failed batches of `watch` that no delivered notice has named yet,
/// with their seq ranges, oldest first. A failed batch without events (a
/// pointer-only notice) has nothing to name and is left out.
pub fn unannounced(conn: &Connection, watch: WatchId) -> Result<Vec<Unannounced>> {
    query_rows(
        conn,
        "SELECT b.id, min(e.seq), max(e.seq) FROM watch_batches b \
         JOIN watch_events e ON e.batch_id = b.id \
         WHERE b.watch_id = ?1 AND b.state = 'failed' AND b.announced_at IS NULL \
         GROUP BY b.id ORDER BY min(e.seq)",
        vec![blob(watch.as_bytes())],
        |row| {
            Ok(Unannounced {
                batch: WatchBatchId::from_uuid(
                    uuid_of(row, 0)?.ok_or_else(|| StoreError::Corrupt("batch id".into()))?,
                ),
                first: seq_of(row, 1)?,
                last: seq_of(row, 2)?,
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use rusqlite::params_from_iter;

    use super::*;

    /// A filtered listing of watches or batches uses the filter's index,
    /// not a scan of every row.
    #[test]
    fn filtered_listings_use_their_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            crate::Store::open(dir.path().join("fleet.db"), crate::StoreConfig::default()).unwrap();
        let watcher = SessionId::new();
        let watch = WatchId::new();
        let cases = [
            (
                list_query(
                    &WatchFilter {
                        watcher: Some(watcher),
                        active: Some(true),
                    },
                    &Page::default(),
                )
                .unwrap(),
                "watches_watcher",
            ),
            (
                list_query(
                    &WatchFilter {
                        watcher: None,
                        active: Some(false),
                    },
                    &Page::default(),
                )
                .unwrap(),
                "watches_state",
            ),
            (
                batches_query(
                    &BatchFilter {
                        watcher: Some(watcher),
                        states: vec![WatchBatchState::Pending],
                        ..BatchFilter::default()
                    },
                    10,
                ),
                "watch_batches_watcher",
            ),
            (
                batches_query(
                    &BatchFilter {
                        watch: Some(watch),
                        ..BatchFilter::default()
                    },
                    10,
                ),
                "watch_batches_watch",
            ),
        ];
        let id = blob(watch.as_bytes());
        let page = vec![id.clone(), Value::Integer(0), Value::Integer(10)];
        let cases = cases.into_iter().chain([
            ((events_query(true), page.clone()), "watch_events_open"),
            ((events_query(true), page), "watch_events_batch"),
            (
                (END_MOVE_OPEN.to_owned(), vec![id.clone(), id.clone()]),
                "watch_events_open",
            ),
            (
                (END_MOVE_PENDING.to_owned(), vec![id.clone(), id]),
                "watch_events_batch",
            ),
        ]);
        for ((sql, params), index) in cases {
            let plan = store
                .read_blocking(move |conn| {
                    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let rows =
                        stmt.query_map(params_from_iter(params), |row| row.get::<_, String>(3))?;
                    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?.join("; "))
                })
                .unwrap();
            assert!(plan.contains(index), "{index}: {plan}");
            assert!(!plan.contains("SCAN e"), "{index}: {plan}");
        }
    }
}
