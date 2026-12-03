//! Dispatch repair identities, fences and durable audit.

use fleet_core::model::{Session, SessionState};
use fleet_core::{RequestId, SessionId, Timestamp, TurnId};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::{Result, StoreError, forks, sessions};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Revision {
    pub session: SessionId,
    pub turn: TurnId,
    pub generation: RequestId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CheckpointStamp {
    session: SessionId,
    turn: Option<TurnId>,
    generation: Option<RequestId>,
}

pub fn checkpoint_stamp(
    conn: &Connection,
    session: SessionId,
    turn: Option<TurnId>,
) -> Result<Option<CheckpointStamp>> {
    Ok(conn.prepare_cached(
        "SELECT repair_generation FROM session_history_pending WHERE session_id = ?1 AND turn_id IS ?2",
    )?.query_row(params![session.as_uuid(), turn.map(|turn| turn.as_uuid())], |row| {
        stamp(row, session, turn, 0)
    }).optional()?)
}

pub(crate) fn stamp(
    row: &rusqlite::Row<'_>,
    session: SessionId,
    turn: Option<TurnId>,
    index: usize,
) -> rusqlite::Result<CheckpointStamp> {
    Ok(CheckpointStamp {
        session,
        turn,
        generation: Some(RequestId::from_uuid(row.get(index)?)),
    })
}

pub fn restart_proof_targets(
    conn: &Connection,
    session: SessionId,
) -> Result<Vec<CheckpointStamp>> {
    let mut query = conn.prepare_cached(
        "SELECT turn_id, repair_generation FROM session_history_pending WHERE session_id = ?1
         AND (turn_id IS NOT NULL OR (marker_open IS NULL AND process_pid IS NULL AND process_start_time IS NULL))",
    )?;
    Ok(query
        .query_map([session.as_uuid()], |row| {
            stamp(
                row,
                session,
                row.get::<_, Option<Uuid>>(0)?.map(TurnId::from_uuid),
                1,
            )
        })?
        .collect::<rusqlite::Result<_>>()?)
}

impl CheckpointStamp {
    pub fn turn(self) -> Option<TurnId> {
        self.turn
    }

    pub fn missing(session: SessionId, turn: Option<TurnId>) -> Self {
        Self {
            session,
            turn,
            generation: None,
        }
    }

    #[must_use]
    pub fn after_restart_proof(self, generation: RequestId) -> Self {
        Self {
            generation: Some(generation),
            ..self
        }
    }

    pub(crate) fn check(self, conn: &Connection) -> Result<()> {
        if checkpoint_stamp(conn, self.session, self.turn)?
            .unwrap_or_else(|| Self::missing(self.session, self.turn))
            == self
            && !(self.generation.is_none() && self.retired(conn)?)
        {
            Ok(())
        } else {
            Err(StoreError::GuardRefused)
        }
    }

    fn retired(self, conn: &Connection) -> Result<bool> {
        self.turn.map_or(Ok(false), |turn| {
            retired(conn, self.session.as_bytes(), turn.as_bytes())
        })
    }

    pub(crate) fn restart_proof(self, conn: &Connection, generation: RequestId) -> Result<usize> {
        let updated = conn.prepare_cached(
            "UPDATE session_history_pending SET process_exited = 1
             WHERE session_id = ?1 AND turn_id IS ?2 AND repair_generation = ?3
             AND (turn_id IS NOT NULL OR (marker_open IS NULL AND process_pid IS NULL AND process_start_time IS NULL))",
        )?.execute(params![self.session.as_uuid(), self.turn.map(|turn| turn.as_uuid()), self.generation.map(|generation| generation.as_uuid())])?;
        if updated != 0 {
            conn.prepare_cached(
                "UPDATE session_history_pending SET repair_generation = ?3
                 WHERE session_id = ?1 AND turn_id IS ?2",
            )?
            .execute(params![
                self.session.as_uuid(),
                self.turn.map(|turn| turn.as_uuid()),
                generation.as_uuid()
            ])?;
        }
        Ok(updated)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Receipt {
    pub turn: TurnId,
    pub at: Timestamp,
    pub state: String,
    pub parked: bool,
    pub fenced: bool,
}

/// The session and exact receipt from the committed repair transaction.
#[derive(Debug)]
pub struct Commit {
    pub source: Session,
    pub receipt: Receipt,
    pub source_changed: bool,
}

pub(crate) fn commit_snapshot(
    conn: &Connection,
    revision: Revision,
    attempt: RequestId,
    uid: u32,
    source_changed: bool,
) -> Result<Box<Commit>> {
    let source = sessions::get(conn, revision.session)?.ok_or(StoreError::GuardRefused)?;
    let receipt = exact_receipt(conn, revision.session, revision.turn, attempt, uid)?
        .ok_or(StoreError::GuardRefused)?;
    Ok(Box::new(Commit {
        source,
        receipt,
        source_changed,
    }))
}

const ELIGIBLE: &str = "FROM session_history_pending p JOIN sessions s ON s.id = p.session_id
    WHERE p.session_id = ?1 AND p.turn_id IS NOT NULL AND p.repair_disposition = 1
    AND p.process_exited = 0 AND p.native_closed = 0 AND s.state IN ('parked', 'stopped', 'failed')
    AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.session_id = p.session_id
        AND t.turn_id = p.turn_id AND t.ended_at IS NOT NULL
        AND json_type(t.native_end, '$.Native') = 'object')";

pub fn candidate(
    conn: &Connection,
    session: SessionId,
    is_pending: impl Fn(TurnId) -> bool,
) -> Result<Option<Revision>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT p.turn_id, p.repair_generation {ELIGIBLE} ORDER BY p.rowid"
    ))?;
    let mut rows = stmt.query([session.as_bytes()])?;
    while let Some(row) = rows.next()? {
        let turn = TurnId::from_uuid(Uuid::from_bytes(row.get(0)?));
        if !is_pending(turn) {
            return Ok(Some(Revision {
                session,
                turn,
                generation: RequestId::from_uuid(Uuid::from_bytes(row.get(1)?)),
            }));
        }
    }
    Ok(None)
}

pub fn retryable(conn: &Connection, session: SessionId) -> Result<Option<TurnId>> {
    Ok(conn
        .prepare_cached(
            "SELECT p.turn_id FROM session_history_pending p JOIN sessions s ON s.id = p.session_id
         WHERE p.session_id = ?1 AND p.turn_id IS NOT NULL AND p.repair_disposition = 2
         AND s.state IN ('parked', 'stopped', 'failed') ORDER BY p.rowid LIMIT 1",
        )?
        .query_row([session.as_bytes()], |row| {
            Ok(TurnId::from_uuid(row.get(0)?))
        })
        .optional()?)
}

pub fn fenced(conn: &Connection, session: SessionId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_dispatch_repair_fences WHERE session_id = ?1)",
        [session.as_bytes()],
        |row| row.get(0),
    )?)
}

pub(crate) fn retired(conn: &Connection, session: &[u8; 16], turn: &[u8; 16]) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM session_dispatch_repairs WHERE session_id = ?1 AND turn_id = ?2)",
    )?.query_row(params![session, turn], |row| row.get(0))?)
}

pub fn fences(conn: &Connection, session: SessionId) -> Result<Vec<Revision>> {
    let mut statement = conn.prepare_cached(
        "SELECT turn_id, generation FROM session_dispatch_repair_fences WHERE session_id = ?1",
    )?;
    Ok(statement
        .query_map([session.as_bytes()], |row| {
            Ok(Revision {
                session,
                turn: TurnId::from_uuid(Uuid::from_bytes(row.get(0)?)),
                generation: RequestId::from_uuid(Uuid::from_bytes(row.get(1)?)),
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn fences_after(
    conn: &Connection,
    after: Option<SessionId>,
    limit: u32,
) -> Result<Vec<SessionId>> {
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT f.session_id FROM session_dispatch_repair_fences f
         WHERE f.session_id > coalesce(?1, x'') AND NOT EXISTS (
            SELECT 1 FROM session_history_pending p WHERE p.session_id = f.session_id AND p.turn_id IS NOT NULL
         ) ORDER BY f.session_id LIMIT ?2",
    )?;
    Ok(statement
        .query_map(params![after.map(|id| *id.as_bytes()), limit], |row| {
            Ok(SessionId::from_uuid(Uuid::from_bytes(row.get(0)?)))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn receipt(conn: &Connection, session: SessionId) -> Result<Option<Receipt>> {
    Ok(conn
        .query_row(
            "SELECT turn_id, repaired_ms, parked, EXISTS (
                SELECT 1 FROM session_dispatch_repair_fences f WHERE f.session_id = r.session_id
             ), CASE WHEN parked THEN 'parked' ELSE prior_state END
             FROM session_dispatch_repairs r WHERE session_id = ?1
             ORDER BY sequence DESC LIMIT 1",
            [session.as_bytes()],
            |row| {
                Ok(Receipt {
                    turn: TurnId::from_uuid(Uuid::from_bytes(row.get(0)?)),
                    at: Timestamp(row.get(1)?),
                    parked: row.get(2)?,
                    fenced: row.get(3)?,
                    state: row.get(4)?,
                })
            },
        )
        .optional()?)
}

pub fn exact_receipt(
    conn: &Connection,
    session: SessionId,
    turn: TurnId,
    attempt: RequestId,
    uid: u32,
) -> Result<Option<Receipt>> {
    Ok(conn.prepare_cached(
        "SELECT repaired_ms, parked, CASE WHEN parked THEN 'parked' ELSE prior_state END
         FROM session_dispatch_repairs WHERE session_id = ?1 AND turn_id = ?2 AND attempt = ?3 AND local_uid = ?4",
    )?.query_row(params![session.as_uuid(), turn.as_uuid(), attempt.as_uuid(), uid], |row| {
        Ok(Receipt { turn, at: Timestamp(row.get(0)?), parked: row.get(1)?, state: row.get(2)?, fenced: true })
    }).optional()?)
}

pub(crate) fn apply(
    conn: &Connection,
    revision: Revision,
    attempt: RequestId,
    uid: u32,
    may_park: bool,
) -> Result<usize> {
    let session = revision.session.as_bytes();
    let turn = revision.turn.as_bytes();
    let generation = revision.generation.as_bytes();
    let (native_started, write_failed, transcript_complete): (bool, i64, bool) = conn
        .query_row(
            &format!(
                "SELECT p.native_started, p.write_failed, p.transcript_complete
                {ELIGIBLE} AND p.turn_id = ?2 AND p.repair_generation = ?3"
            ),
            params![session, turn, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
        .ok_or(StoreError::GuardRefused)?;
    let row = sessions::get(conn, revision.session)?.ok_or(StoreError::GuardRefused)?;
    if !native_started {
        conn.execute(
            "INSERT INTO session_dispatch_unconfirmed (session_id, turn_id, native_harness, native_id)
             SELECT session_id, turn_id,
                    CASE WHEN native_id IS NOT NULL THEN native_harness END,
                    CASE WHEN native_harness IS NOT NULL THEN native_id END
             FROM session_history_pending
             WHERE session_id = ?1 AND turn_id = ?2 ON CONFLICT DO NOTHING",
            params![session, turn],
        )?;
    }
    let owns_interruption = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_dispatch_interruption i
         JOIN session_history_pending p USING (session_id, turn_id)
         WHERE i.session_id = ?1 AND i.turn_id = ?2 AND p.repair_generation = ?3)",
        params![session, turn, generation],
        |row| row.get::<_, bool>(0),
    )?;
    let retired = conn.execute(
        "DELETE FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2 AND repair_generation = ?3",
        params![session, turn, generation],
    )?;
    if retired != 1 {
        return Err(StoreError::GuardRefused);
    }
    let mut source_changes = 0;
    if owns_interruption {
        source_changes += conn.execute(
            "UPDATE sessions SET data = json_set(data, '$.interrupted.mid_turn', json('false'))
             WHERE id = ?1 AND json_extract(data, '$.interrupted.mid_turn') = 1",
            [session],
        )?;
    }
    conn.execute(
        "DELETE FROM session_restart_turns WHERE session_id = ?1 AND turn_id = ?2",
        params![session, turn],
    )?;
    let parked = may_park
        && matches!(row.state, SessionState::Failed { .. })
        && !forks::pending_checkpoint(conn, revision.session)?
        && conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM session_dispatch_failure WHERE session_id = ?1)",
            )?
            .query_row([session], |row| row.get::<_, bool>(0))?;
    if parked {
        source_changes += conn.execute(
            "UPDATE sessions SET state = 'parked', data = json_set(data, '$.state', json(?2)) WHERE id = ?1",
            params![session, serde_json::to_string(&SessionState::Parked)?],
        )?;
    }
    conn.execute(
        "INSERT INTO session_dispatch_repair_fences (session_id, turn_id, generation) VALUES (?1, ?2, ?3)",
        params![session, turn, generation],
    )?;
    Ok(source_changes + conn.execute(
        "INSERT INTO session_dispatch_repairs
         (session_id, turn_id, generation, attempt, local_uid, repaired_ms, prior_state, prior_native_started,
          prior_write_failed, prior_transcript_complete, parked)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![session, turn, generation, attempt.as_uuid(), uid, Timestamp::now().as_millis(), row.state.label(),
            native_started, write_failed, transcript_complete, parked],
    )?)
}
