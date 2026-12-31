//! Indexed ACP identities and durable operation records.

use std::num::NonZeroU32;
use std::time::Instant;

use fleet_core::model::{HarnessKind, Session};
use fleet_core::{EndpointId, ItemId, OperationId, SessionId, Timestamp};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension as _, Row, params};
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::repo::IdBytes;

use fleet_core::acp_lifecycle::{BINDING_CONFLICT, Fence, FenceAction, NativeBinding};
pub use fleet_core::acp_lifecycle::{Namespace, NativeKey, NativeStore};

/// An ACP dispatch reservation whose target native ID is not yet known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewReservation {
    /// Fleet draft associated with this dispatch.
    pub session: SessionId,
    /// Exact attempt allowed to publish the reply.
    pub attempt: OperationId,
    /// Agent and store used to dispatch the request.
    pub namespace: Namespace,
    /// Original non-secret route selector.
    pub endpoint: Option<EndpointId>,
    /// Exact generation of the existing row, or `None` for an unpublished row.
    pub row_generation: Option<[u8; 16]>,
}

/// Returns the reopen generation of a saved Fleet row, even without a native binding.
pub fn row_generation(conn: &Connection, session: SessionId) -> Result<Option<[u8; 16]>> {
    Ok(conn
        .prepare_cached("SELECT reopen_generation FROM sessions WHERE id = ?1")?
        .query_row([session.as_bytes()], |row| row.get(0))
        .optional()?)
}

/// A checked New inserted its binding, but has not published its first actor state.
pub fn checked_new_unpublished(conn: &Connection, session: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM sessions WHERE id = ?1 AND state = 'starting' \
         AND acp_native_id IS NOT NULL AND acp_binding_store IN ('primary', 'routed') \
         AND event_seq = 0)",
        )?
        .query_row([session.as_bytes()], |row| row.get(0))?)
}

pub(crate) fn require_row_generation(
    conn: &Connection,
    session: SessionId,
    expected: Option<[u8; 16]>,
) -> Result<()> {
    if row_generation(conn, session)? != expected {
        return Err(StoreError::Refused(
            "ACP open no longer matches the saved session generation".into(),
        ));
    }
    Ok(())
}

/// Reads the pre-ID reservation even when no session row has been published.
pub fn new_reservation(conn: &Connection, session: SessionId) -> Result<Option<NewReservation>> {
    conn.prepare_cached(
        "SELECT attempt_id, agent, store, endpoint, row_generation \
         FROM acp_new_reservations WHERE session_id = ?1",
    )?
    .query_row([session.as_bytes()], |row| {
        Ok((
            row.get::<_, IdBytes>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<IdBytes>>(4)?,
        ))
    })
    .optional()?
    .map(|(attempt, agent, store, endpoint, row_generation)| {
        let store = match store.as_str() {
            "primary" => NativeStore::Primary,
            "routed" => NativeStore::Routed,
            _ => {
                return Err(StoreError::Corrupt(
                    "invalid ACP reservation store label".into(),
                ));
            }
        };
        Ok(NewReservation {
            session,
            attempt: OperationId::from_uuid(Uuid::from_bytes(attempt)),
            namespace: Namespace { agent, store },
            endpoint: parse_endpoint(endpoint)?,
            row_generation,
        })
    })
    .transpose()
}

/// Page unpublished New claims so recovery can check their exact owners.
pub fn list_reserved_news(
    conn: &Connection,
    after: Option<SessionId>,
    limit: NonZeroU32,
) -> Result<Vec<(SessionId, OperationId)>> {
    let start = [0_u8; 16];
    conn.prepare_cached(
        "SELECT session_id, attempt_id FROM acp_new_reservations \
         WHERE session_id > ?1 ORDER BY session_id LIMIT ?2",
    )?
    .query_map(
        params![
            after.as_ref().map_or(&start, SessionId::as_bytes),
            limit.get()
        ],
        |row| {
            Ok((
                SessionId::from_uuid(row.get(0)?),
                OperationId::from_uuid(row.get(1)?),
            ))
        },
    )?
    .collect::<rusqlite::Result<_>>()
    .map_err(Into::into)
}

pub(crate) fn reserve_new(conn: &Connection, reservation: &NewReservation) -> Result<usize> {
    require_row_generation(conn, reservation.session, reservation.row_generation)?;
    let rows = conn
        .prepare_cached(
            "INSERT INTO acp_new_reservations (session_id, attempt_id, agent, store, endpoint, row_generation) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING",
        )?
        .execute(params![
            reservation.session.as_bytes(),
            reservation.attempt.as_bytes(),
            reservation.namespace.agent.as_str(),
            reservation.namespace.store.tag(),
            reservation.endpoint.map(|endpoint| endpoint.to_string()),
            reservation.row_generation,
        ])?;
    if rows != 1 {
        return Err(StoreError::Refused(
            "ACP open already has a reservation".into(),
        ));
    }
    Ok(rows)
}

pub(crate) fn stage_reopen(
    conn: &Connection,
    session: SessionId,
    attempt: OperationId,
    key: &NativeKey,
) -> Result<usize> {
    let reservation = matching_new(conn, session, attempt, &key.namespace)?;
    if reservation.row_generation.is_none() {
        return Err(new_reservation_refused());
    }
    require_row_generation(conn, session, reservation.row_generation)?;
    require_free_key(conn, key)?;
    let rows = conn
        .prepare_cached(
            "UPDATE acp_new_reservations SET native_id = ?3 \
             WHERE session_id = ?1 AND attempt_id = ?2 AND native_id IS NULL",
        )?
        .execute(params![
            session.as_bytes(),
            attempt.as_bytes(),
            key.native_id
        ])?;
    if rows != 1 {
        return Err(new_reservation_refused());
    }
    Ok(rows)
}

pub(crate) fn release_new(
    conn: &Connection,
    session: SessionId,
    attempt: OperationId,
) -> Result<usize> {
    Ok(conn
        .prepare_cached(
            "DELETE FROM acp_new_reservations \
             WHERE session_id = ?1 AND attempt_id = ?2",
        )?
        .execute(params![session.as_bytes(), attempt.as_bytes()])?)
}

pub(crate) fn abandon_new(
    conn: &Connection,
    session: SessionId,
    attempt: OperationId,
) -> Result<usize> {
    let copied = conn.prepare_cached(
        "INSERT INTO acp_abandoned_news (attempt_id, session_id, agent, store, endpoint, native_id) \
         SELECT attempt_id, session_id, agent, store, endpoint, native_id FROM acp_new_reservations \
         WHERE session_id = ?1 AND attempt_id = ?2",
    )?.execute(params![session.as_bytes(), attempt.as_bytes()])?;
    if copied != 0 {
        release_new(conn, session, attempt)?;
    }
    Ok(copied)
}

fn new_reservation_refused() -> StoreError {
    StoreError::Refused("ACP open does not match its reservation".into())
}

fn matching_new(
    conn: &Connection,
    session: SessionId,
    attempt: OperationId,
    namespace: &Namespace,
) -> Result<NewReservation> {
    new_reservation(conn, session)?
        .filter(|reservation| reservation.attempt == attempt && reservation.namespace == *namespace)
        .ok_or_else(new_reservation_refused)
}

pub(crate) fn take_new_reservation(
    conn: &Connection,
    session: SessionId,
    attempt: OperationId,
    key: &NativeKey,
    endpoint: Option<EndpointId>,
) -> Result<bool> {
    let reservation = matching_new(conn, session, attempt, &key.namespace)?;
    require_row_generation(conn, session, reservation.row_generation)?;
    let rows = conn.prepare_cached(
        "DELETE FROM acp_new_reservations WHERE session_id = ?1 AND attempt_id = ?2 AND endpoint IS ?3 \
         AND ((row_generation IS NULL AND native_id IS NULL) OR native_id = ?4)",
    )?.execute(params![
        session.as_bytes(), attempt.as_bytes(), endpoint.map(|endpoint| endpoint.to_string()), key.native_id,
    ])?;
    if rows != 1 {
        return Err(new_reservation_refused());
    }
    Ok(reservation.row_generation.is_some())
}

fn validate_key(key: &NativeKey) -> Result<()> {
    if !key.is_valid() {
        return Err(StoreError::Refused("invalid ACP native identity".into()));
    }
    Ok(())
}

pub(crate) fn validate_publication(session: &Session, key: &NativeKey) -> Result<()> {
    validate_key(key)?;
    if session.harness.kind != HarnessKind::Acp
        || session.harness.agent.as_deref() != Some(key.namespace.agent.as_str())
        || session.native.id.as_deref() != Some(key.native_id.as_str())
        || session
            .native
            .extra
            .get("acp_namespace")
            .is_some_and(|namespace| {
                namespace["agent"].as_str() != Some(key.namespace.agent.as_str())
                    || namespace["store"].as_str() != Some(key.namespace.store.tag())
            })
    {
        return Err(StoreError::Refused(
            "ACP publication does not match its native key".into(),
        ));
    }
    Ok(())
}

pub(crate) fn require_route(key: &NativeKey, endpoint: Option<EndpointId>) -> Result<()> {
    if key.namespace.store == NativeStore::Routed && endpoint.is_none() {
        return Err(StoreError::Refused(
            "routed ACP native identity has no saved endpoint".into(),
        ));
    }
    Ok(())
}

/// Result of looking up a stored ACP identity, including hidden sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityLookup {
    /// No matching saved ID and no unresolved candidate.
    Missing,
    /// Exactly one matching Fleet session.
    Session(SessionId),
    /// Duplicate matches, or a candidate whose namespace is unknown.
    Ambiguous,
}

/// Looks up a saved identity, examining at most two entries from the index.
/// An unqualified legacy row cannot prove the ID is free in any namespace.
pub fn identity(conn: &Connection, key: &NativeKey) -> Result<IdentityLookup> {
    validate_key(key)?;
    let mut stmt = conn.prepare_cached(
        "SELECT id, 1 FROM sessions INDEXED BY sessions_acp_identity \
         WHERE acp_native_id = ?1 AND acp_namespace IS NULL \
         UNION ALL \
         SELECT id, 0 FROM sessions INDEXED BY sessions_acp_identity \
         WHERE acp_native_id = ?1 AND acp_namespace = json_array(?2, ?3) LIMIT 2",
    )?;
    let mut rows = stmt.query(params![
        key.native_id,
        key.namespace.agent,
        key.namespace.store.tag()
    ])?;
    let Some(first) = rows.next()? else {
        return Ok(IdentityLookup::Missing);
    };
    if first.get::<_, bool>(1)? {
        return Ok(IdentityLookup::Ambiguous);
    }
    let id: IdBytes = first.get(0)?;
    Ok(if rows.next()?.is_some() {
        IdentityLookup::Ambiguous
    } else {
        IdentityLookup::Session(SessionId::from_uuid(Uuid::from_bytes(id)))
    })
}

/// Reads the unique saved binding for a Fleet row, without deriving a route
/// from its current endpoint or provider payload.
pub fn binding(conn: &Connection, session: SessionId) -> Result<Option<NativeBinding>> {
    let raw = conn
        .prepare_cached(
            "SELECT acp_native_id, acp_agent, json_extract(acp_namespace, '$[1]'), acp_binding_endpoint, acp_generation \
             FROM sessions WHERE id = ?1 AND acp_native_id IS NOT NULL",
        )?
        .query_row([session.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, IdBytes>(4)?,
            ))
        })
        .optional()?;
    let Some((native_id, agent, store, endpoint, generation)) = raw else {
        return Ok(None);
    };
    let conflict = || StoreError::Refused(BINDING_CONFLICT.into());
    let store = match store.as_deref() {
        Some("primary") => NativeStore::Primary,
        Some("routed") => NativeStore::Routed,
        _ => return Err(conflict()),
    };
    let key = NativeKey {
        namespace: Namespace {
            agent: agent.ok_or_else(conflict)?,
            store,
        },
        native_id,
    };
    if identity(conn, &key)? != IdentityLookup::Session(session) {
        return Err(conflict());
    }
    Ok(Some(NativeBinding {
        key,
        endpoint: parse_endpoint(endpoint)?,
        generation,
    }))
}

/// Reads a binding proved by the write that archived the departing ACP row.
pub fn archived_binding(
    conn: &Connection,
    session: SessionId,
    key: &NativeKey,
) -> Result<Option<NativeBinding>> {
    if identity(conn, key)? != IdentityLookup::Missing {
        return Err(transition_refused());
    }
    let proof: Option<(IdBytes, Option<String>)> = conn
        .prepare_cached(
            "SELECT generation, endpoint FROM acp_archived_bindings \
         WHERE session_id = ?1 AND agent = ?2 AND store = ?3 AND native_id = ?4",
        )?
        .query_row(
            params![
                session.as_bytes(),
                key.namespace.agent,
                key.namespace.store.tag(),
                key.native_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    proof
        .map(|(generation, endpoint)| {
            Ok(NativeBinding {
                key: key.clone(),
                endpoint: parse_endpoint(endpoint)?,
                generation,
            })
        })
        .transpose()
}

/// Proves that the binding belongs to this exact archived handoff entry.
pub fn archived_handoff_binding(
    conn: &Connection,
    session: SessionId,
    left_at: ItemId,
    key: &NativeKey,
) -> Result<Option<NativeBinding>> {
    let matches: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM acp_archived_bindings \
         WHERE session_id = ?1 AND agent = ?2 AND store = ?3 AND native_id = ?4 AND left_at = ?5)",
        )?
        .query_row(
            params![
                session.as_bytes(),
                key.namespace.agent,
                key.namespace.store.tag(),
                key.native_id,
                left_at.to_string()
            ],
            |row| row.get(0),
        )?;
    if !matches {
        return Ok(None);
    }
    archived_binding(conn, session, key)
}

pub(crate) fn archive_binding(
    conn: &Connection,
    session: SessionId,
    left_at: ItemId,
) -> Result<usize> {
    let Some(binding) = (match binding(conn, session) {
        Ok(binding) => binding,
        Err(StoreError::Refused(_)) => None,
        Err(error) => return Err(error),
    }) else {
        return Ok(0);
    };
    require_route(&binding.key, binding.endpoint)?;
    Ok(conn.prepare_cached(
        "INSERT INTO acp_archived_bindings (agent, store, native_id, session_id, left_at, endpoint, generation) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![
        binding.key.namespace.agent, binding.key.namespace.store.tag(), binding.key.native_id,
        session.as_bytes(), left_at.to_string(), binding.endpoint.map(|endpoint| endpoint.to_string()), binding.generation,
    ])?)
}

pub(crate) fn prune_archived_bindings(conn: &Connection, session: SessionId) -> Result<usize> {
    Ok(conn.prepare_cached(
        "DELETE FROM acp_archived_bindings WHERE session_id = ?1 AND NOT EXISTS (\
             SELECT 1 FROM sessions, json_each(sessions.data, '$.handoff.earlier') AS earlier \
             WHERE sessions.id = ?1 AND json_extract(earlier.value, '$.left_at') = acp_archived_bindings.left_at)",
    )?.execute([session.as_bytes()])?)
}

pub(crate) fn take_archived_binding(
    conn: &Connection,
    session: SessionId,
    row_generation: [u8; 16],
    left_at: ItemId,
    binding: &NativeBinding,
) -> Result<()> {
    require_row_generation(conn, session, Some(row_generation))?;
    if archived_handoff_binding(conn, session, left_at, &binding.key)?.as_ref() != Some(binding)
        || operation(conn, &binding.key)?.is_some()
    {
        return Err(transition_refused());
    }
    conn.prepare_cached(
        "DELETE FROM acp_archived_bindings WHERE session_id = ?1 AND agent = ?2 AND store = ?3 AND native_id = ?4",
    )?.execute(params![session.as_bytes(), binding.key.namespace.agent, binding.key.namespace.store.tag(), binding.key.native_id])?;
    Ok(())
}

pub(crate) fn repair_binding(conn: &Connection, session: SessionId) -> Result<usize> {
    let changed = conn.prepare_cached(
        "UPDATE sessions SET acp_binding_store = acp_declared_store, \
             acp_binding_endpoint = json_extract(data, '$.endpoint'), acp_generation = randomblob(16) \
         WHERE id = ?1 AND acp_binding_store = 'unresolved' AND acp_declared_store IS NOT NULL \
           AND json_type(data, '$.native.extra.acp_namespace') = 'object'",
    )?.execute([session.as_bytes()])?;
    let binding =
        binding(conn, session)?.ok_or_else(|| StoreError::Refused(BINDING_CONFLICT.into()))?;
    if changed != 0 && operation(conn, &binding.key)?.is_some() {
        return Err(StoreError::Refused(BINDING_CONFLICT.into()));
    }
    Ok(changed)
}

/// Native operation recorded before dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
    /// Detach an attachment without a native close.
    Detach,
    /// Close the native session.
    Close,
    /// Restore an existing native session.
    Restore,
    /// Fork a native session, recorded against the source.
    Fork,
}

impl OperationKind {
    const fn tag(self) -> &'static str {
        match self {
            Self::Detach => "detach",
            Self::Close => "close",
            Self::Restore => "restore",
            Self::Fork => "fork",
        }
    }

    fn parse(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Text(b"detach") => Ok(Self::Detach),
            ValueRef::Text(b"close") => Ok(Self::Close),
            ValueRef::Text(b"restore") => Ok(Self::Restore),
            ValueRef::Text(b"fork") => Ok(Self::Fork),
            _ => Err(StoreError::Corrupt("unknown ACP operation kind".into())),
        }
    }
}

/// Durable operation outcome. A settled success has no operation record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperationState {
    /// Intent committed without a confirmed outcome.
    Pending,
    /// The operation did not succeed.
    Failed {
        /// Reason for the failure.
        reason: String,
        /// Whether the prior operation is known to have settled.
        settled: bool,
    },
}

/// Failure of a dispatched lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationFailure {
    /// Reason for the failure.
    pub reason: String,
    /// Whether the operation is known to have settled.
    pub settled: bool,
}

/// The recorded attempt for one native identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    /// Fleet session that owns the attempt.
    pub session: SessionId,
    /// Unique attempt ID.
    pub attempt: OperationId,
    /// Operation being attempted.
    pub kind: OperationKind,
    /// Durable operation state.
    pub state: OperationState,
    /// Exclusive reply deadline for a pending native close.
    pub reply_deadline: Option<Timestamp>,
}

/// An operation and the original binding information needed for recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationRecord {
    /// Original owner generation. A later binding cannot adopt this attempt.
    pub generation: Uuid,
    /// Configured endpoint used by the original binding, if any.
    pub endpoint: Option<EndpointId>,
    /// Recorded attempt and outcome.
    pub operation: Operation,
}

/// A guarded transition for a native identity. A fork or owned close settles
/// through its row publication command.
#[derive(Debug, Clone)]
pub enum OperationChange {
    /// Record the first intent when no operation exists for the saved ID.
    Begin {
        /// Fleet session that owns the identity.
        session: SessionId,
        /// If supplied, the generation observed by the original claimant.
        generation: Option<[u8; 16]>,
        /// New unique attempt ID.
        attempt: OperationId,
        /// Operation to dispatch.
        kind: OperationKind,
        /// Required for a native close; absent for other operations.
        reply_deadline: Option<Timestamp>,
    },
    /// Retry a known-settled failed native close with a new attempt ID.
    RetryClose {
        /// The failed predecessor.
        previous: OperationId,
        /// New unique attempt ID.
        attempt: OperationId,
        /// Exclusive reply deadline for this retry.
        reply_deadline: Timestamp,
    },
    /// Record a failed restore or fork. Close and detach also publish a row.
    FailOpen {
        /// Pending restore or fork attempt.
        attempt: OperationId,
        /// Observed failure.
        failure: OperationFailure,
    },
    /// Settle a successful restore before publishing the ready actor.
    CompleteRestore {
        /// Matching pending restore attempt.
        attempt: OperationId,
    },
    /// Record the outcome of a dispatched native close whose binding is no longer current.
    FinishOrphanClose {
        /// Matching pending close attempt.
        attempt: OperationId,
        /// Confirmed in-budget success or observed failure; no row is written.
        outcome: std::result::Result<(), OperationFailure>,
    },
    /// Preserve failure evidence without changing a row when exit publication was lost.
    FailExit {
        /// Matching pending close or detach attempt.
        attempt: OperationId,
        /// Observed failure and whether native work settled.
        failure: OperationFailure,
    },
    /// Settle an exact abandoned attempt without dispatching any native work.
    RecoverAbandoned {
        /// Matching pending attempt.
        attempt: OperationId,
        /// The original owner observed a successful native Restore reply.
        restored: bool,
        /// The original owner confirmed a Close, or its process is proven gone.
        closed: bool,
    },
    /// Reconcile an unconfirmed attempt after the writer barrier and proof.
    Reconcile {
        /// Matching attempt.
        attempt: OperationId,
        /// What the caller has proved about the earlier work.
        proof: Reconciliation,
    },
}

/// Outcome of a Close with native proof but no confirmed local publication.
pub const RECOVERED_CLOSE_FAILURE: &str = "ACP close settled but its publication was lost";

/// Evidence supplied by the lifecycle owner, not inferred from store state.
#[derive(Debug, Clone, Copy)]
pub enum Reconciliation {
    /// No request or local work began. Restore any failed retry predecessor.
    NotDispatched,
    /// Work settled and cannot affect another attachment. For a failed or
    /// orphaned native close, record the proof without claiming success.
    Settled,
}

/// Reads the recorded operation. `None` does not establish remote existence.
pub fn operation(conn: &Connection, key: &NativeKey) -> Result<Option<Operation>> {
    Ok(operation_record(conn, key)?.map(|record| record.operation))
}

/// Reads one operation with its original owner generation and route.
pub fn operation_record(conn: &Connection, key: &NativeKey) -> Result<Option<OperationRecord>> {
    validate_key(key)?;
    let mut stmt = conn.prepare_cached(
        "SELECT session_id, attempt_id, kind, status, failure, settled, reply_deadline, generation, endpoint \
         FROM acp_session_operations \
         WHERE namespace = json_array(?1, ?2) AND native_id = ?3",
    )?;
    let mut rows = stmt.query(params![
        key.namespace.agent,
        key.namespace.store.tag(),
        key.native_id
    ])?;
    rows.next()?.map(read_operation).transpose()
}

/// Lists a key-ordered page of intents independent of session-row retention.
/// Pass the last key from the previous page to continue restart traversal.
pub fn list_operations(
    conn: &Connection,
    after: Option<&NativeKey>,
    limit: NonZeroU32,
) -> Result<Vec<(NativeKey, OperationRecord)>> {
    if let Some(key) = after {
        validate_key(key)?;
    }
    let mut stmt = conn.prepare_cached(
        "SELECT session_id, attempt_id, kind, status, failure, settled, reply_deadline, generation, endpoint, \
                namespace, native_id FROM acp_session_operations \
         WHERE (namespace, native_id) > (CASE WHEN ?1 IS NULL THEN '' ELSE json_array(?1, ?2) END, ?3) \
         ORDER BY namespace, native_id LIMIT ?4",
    )?;
    let mut rows = stmt.query(params![
        after.map(|key| key.namespace.agent.as_str()),
        after.map(|key| key.namespace.store.tag()),
        after.map_or("", |key| key.native_id.as_str()),
        limit.get(),
    ])?;
    let mut records = Vec::new();
    while let Some(row) = rows.next()? {
        let (agent, store) = serde_json::from_str(
            row.get_ref(9)?
                .as_str()
                .map_err(|_| StoreError::Corrupt("invalid ACP operation namespace".into()))?,
        )
        .map_err(|e| StoreError::from(e).in_table("acp_session_operations"))?;
        let key = NativeKey {
            namespace: Namespace { agent, store },
            native_id: row.get(10)?,
        };
        validate_key(&key)?;
        let record = read_operation(row).map_err(|e| e.in_table("acp_session_operations"))?;
        records.push((key, record));
    }
    Ok(records)
}

/// Find a current attempt by its unique ID, including when the row is gone.
pub fn operation_by_attempt(
    conn: &Connection,
    attempt: OperationId,
) -> Result<Option<(NativeKey, OperationRecord)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT session_id, attempt_id, kind, status, failure, settled, reply_deadline, generation, endpoint, \
                namespace, native_id FROM acp_session_operations WHERE attempt_id = ?1",
    )?;
    let mut rows = stmt.query([attempt.as_bytes()])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let (agent, store) = serde_json::from_str(&row.get::<_, String>(9)?)?;
    let key = NativeKey {
        namespace: Namespace { agent, store },
        native_id: row.get(10)?,
    };
    validate_key(&key)?;
    Ok(Some((key, read_operation(row)?)))
}

/// Page over current fences, without a mandatory join to live or saved sessions.
pub fn list_fences(
    conn: &Connection,
    after: Option<OperationId>,
    limit: NonZeroU32,
) -> Result<Vec<Fence>> {
    let mut stmt = conn.prepare_cached(
        "SELECT session_id, attempt_id, kind, failure, status = 'failed' AND settled, EXISTS (SELECT 1 FROM sessions WHERE id = session_id),
                kind = 'fork' AND EXISTS (SELECT 1 FROM session_forks WHERE acp_fork_attempt = op.attempt_id
                    AND acp_fork_source IS NOT NULL AND acp_discard_failure = ?3 AND acp_discard_dispatch IS NULL) \
           FROM acp_session_operations op WHERE attempt_id > ?1 \
         UNION ALL \
         SELECT session_id, attempt_id, 'new', NULL, 0, EXISTS (SELECT 1 FROM sessions WHERE id = session_id), 0 \
           FROM acp_new_reservations WHERE attempt_id > ?1 \
         UNION ALL \
         SELECT session_id, attempt_id, 'new', 'ACP creation failed: native outcome unknown', 0, \
                EXISTS (SELECT 1 FROM sessions WHERE id = session_id), 0 \
           FROM acp_abandoned_news WHERE attempt_id > ?1 \
         UNION ALL \
         SELECT child, acp_fork_attempt, 'fork', acp_discard_failure, 0, 0,
                acp_discard_failure = ?3 AND acp_discard_dispatch IS NULL \
           FROM session_forks WHERE acp_fork_attempt > ?1 AND acp_discard_failure IS NOT NULL \
            AND NOT EXISTS (SELECT 1 FROM acp_session_operations WHERE attempt_id = acp_fork_attempt) \
         ORDER BY attempt_id LIMIT ?2",
    )?;
    let start = [0_u8; 16];
    let rows = stmt.query_map(
        params![
            after.as_ref().map_or(&start, OperationId::as_bytes),
            limit.get(),
            crate::forks::ACP_DISCARD_UNAVAILABLE
        ],
        |row| {
            let kind: String = row.get(2)?;
            let reason = row.get::<_, Option<String>>(3)?.unwrap_or_else(|| {
                if kind == "new" {
                    "ACP creation has no confirmed native ID".into()
                } else {
                    "ACP lifecycle operation has no confirmed outcome".into()
                }
            });
            let settled = row.get::<_, Option<bool>>(4)?.unwrap_or_default();
            Ok(Fence {
                session: SessionId::from_uuid(Uuid::from_bytes(row.get::<_, IdBytes>(0)?)),
                attempt: OperationId::from_uuid(Uuid::from_bytes(row.get::<_, IdBytes>(1)?)),
                row_retained: row.get(5)?,
                reason: fleet_core::private_paths::hide(&reason),
                next_action: match (kind.as_str(), settled) {
                    ("new", _) => FenceAction::FreshConversation,
                    ("close", true) => FenceAction::RecheckClose,
                    ("fork", _) if row.get::<_, bool>(6)? => FenceAction::RetryForkDiscard,
                    _ => FenceAction::AwaitProof,
                },
            })
        },
    )?;
    rows.collect::<std::result::Result<_, _>>()
        .map_err(Into::into)
}

fn parse_endpoint(id: Option<String>) -> Result<Option<EndpointId>> {
    id.map(|id| {
        id.parse()
            .map_err(|_| StoreError::Corrupt("invalid ACP route selector".into()))
    })
    .transpose()
}

fn read_operation(row: &Row<'_>) -> Result<OperationRecord> {
    let state = match row.get_ref(3)? {
        ValueRef::Text(b"pending") => OperationState::Pending,
        ValueRef::Text(b"failed") => OperationState::Failed {
            reason: row.get(4)?,
            settled: row.get(5)?,
        },
        _ => return Err(StoreError::Corrupt("unknown ACP operation status".into())),
    };
    Ok(OperationRecord {
        operation: Operation {
            session: SessionId::from_uuid(Uuid::from_bytes(row.get(0)?)),
            attempt: OperationId::from_uuid(Uuid::from_bytes(row.get(1)?)),
            kind: OperationKind::parse(row.get_ref(2)?)?,
            state,
            reply_deadline: row.get::<_, Option<i64>>(6)?.map(Timestamp),
        },
        generation: Uuid::from_bytes(row.get(7)?),
        endpoint: parse_endpoint(row.get(8)?)?,
    })
}

pub(crate) fn apply(
    conn: &Connection,
    key: &NativeKey,
    change: &OperationChange,
    close_deadline: &mut CommitDeadline,
) -> Result<usize> {
    validate_key(key)?;
    let agent = &key.namespace.agent;
    let store = key.namespace.store.tag();
    let native_id = &key.native_id;
    let rows = match change {
        OperationChange::Begin {
            session,
            generation: expected_generation,
            attempt,
            kind,
            reply_deadline,
        } => {
            let proof = if *kind == OperationKind::Restore
                && identity(conn, key)? == IdentityLookup::Missing
            {
                archived_binding(conn, *session, key)?
            } else {
                binding(conn, *session)?
            }
            .filter(|binding| binding.key == *key)
            .ok_or_else(transition_refused)?;
            let generation = proof.generation;
            if expected_generation.is_some_and(|expected| expected != generation) {
                return Err(transition_refused());
            }
            let endpoint = proof.endpoint;
            require_route(key, endpoint)?;
            conn.prepare_cached(
                "INSERT INTO acp_session_operations \
                 (namespace, native_id, session_id, generation, endpoint, attempt_id, kind, status, reply_deadline) \
                 VALUES (json_array(?1, ?2), ?3, ?4, ?5, ?6, ?7, ?8, 'pending', ?9) \
                 ON CONFLICT(namespace, native_id) DO UPDATE SET
                     endpoint = excluded.endpoint, attempt_id = excluded.attempt_id,
                     kind = excluded.kind, reply_deadline = excluded.reply_deadline
                 WHERE acp_session_operations.kind = 'fork'
                   AND acp_session_operations.status = 'pending'
                   AND acp_session_operations.session_id = excluded.session_id
                   AND acp_session_operations.generation = excluded.generation
                   AND excluded.kind IN ('close', 'detach')",
            )?
            .execute(params![
                agent,
                store,
                native_id,
                session.as_bytes(),
                generation,
                endpoint.map(|id| id.to_string()),
                attempt.as_bytes(),
                kind.tag(),
                reply_deadline.map(Timestamp::as_millis)
            ])?
        }
        OperationChange::RetryClose {
            previous,
            attempt,
            reply_deadline,
        } => {
            let Some(current) = operation_record(conn, key)? else {
                return Err(transition_refused());
            };
            if (key.namespace.store == NativeStore::Routed && current.endpoint.is_none())
                || (identity(conn, key)? != IdentityLookup::Missing
                    && !has_current_owner(conn, key, &current)?)
            {
                return Err(transition_refused());
            }
            conn.prepare_cached(
                "UPDATE acp_session_operations SET status = 'pending', \
                 prior_attempt_id = attempt_id, attempt_id = ?5, reply_deadline = ?6 \
                 WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
                   AND kind = 'close' AND status = 'failed' AND settled = 1 AND ?4 <> ?5",
            )?
            .execute(params![
                agent,
                store,
                native_id,
                previous.as_bytes(),
                attempt.as_bytes(),
                reply_deadline.as_millis()
            ])?
        }
        OperationChange::FailOpen { attempt, failure } => {
            let current = require_pending(conn, key, *attempt)?;
            if !matches!(
                current.operation.kind,
                OperationKind::Restore | OperationKind::Fork
            ) {
                return Err(transition_refused());
            }
            let keeps_fence = current.operation.kind != OperationKind::Fork || !failure.settled;
            settle(conn, key, *attempt, keeps_fence.then_some(failure))?
        }
        OperationChange::CompleteRestore { attempt } => {
            let current = require_pending(conn, key, *attempt)?;
            if current.operation.kind != OperationKind::Restore
                || !has_current_owner(conn, key, &current)?
            {
                return Err(transition_refused());
            }
            settle(conn, key, *attempt, None)?
        }
        OperationChange::FinishOrphanClose { attempt, outcome } => {
            let current = require_pending(conn, key, *attempt)?;
            if current.operation.kind != OperationKind::Close
                || has_current_owner(conn, key, &current)?
            {
                return Err(transition_refused());
            }
            track_close_deadline(&current.operation, outcome.is_ok(), close_deadline)?;
            settle(conn, key, *attempt, outcome.as_ref().err())?
        }
        OperationChange::FailExit { attempt, failure } => {
            let current = require_pending(conn, key, *attempt)?;
            if !matches!(
                current.operation.kind,
                OperationKind::Close | OperationKind::Detach
            ) {
                return Err(transition_refused());
            }
            settle(conn, key, *attempt, Some(failure))?
        }
        OperationChange::RecoverAbandoned {
            attempt,
            restored,
            closed,
        } => {
            let current = require_pending(conn, key, *attempt)?;
            if current.operation.kind == OperationKind::Fork
                && crate::forks::acp_discard_active(conn, *attempt)?
            {
                return Ok(0);
            }
            if *restored
                && current.operation.kind == OperationKind::Restore
                && has_current_owner(conn, key, &current)?
            {
                settle(conn, key, *attempt, None)?
            } else {
                let (reason, settled) = match current.operation.kind {
                    OperationKind::Restore if *restored => (
                        "ACP restore was confirmed but its original owner's publication was lost",
                        true,
                    ),
                    OperationKind::Close if *closed => (RECOVERED_CLOSE_FAILURE, true),
                    _ => (
                        "ACP lifecycle attempt failed: native outcome unknown",
                        false,
                    ),
                };
                settle(
                    conn,
                    key,
                    *attempt,
                    Some(&OperationFailure {
                        reason: reason.into(),
                        settled,
                    }),
                )?
            }
        }
        OperationChange::Reconcile { attempt, proof } => {
            let sql = match proof {
                Reconciliation::NotDispatched => {
                    let restored = conn.prepare_cached(
                        "UPDATE acp_session_operations SET status = 'failed', \
                         attempt_id = prior_attempt_id, prior_attempt_id = NULL, reply_deadline = NULL \
                         WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
                           AND status = 'pending' AND prior_attempt_id IS NOT NULL",
                    )?.execute(params![agent, store, native_id, attempt.as_bytes()])?;
                    if restored != 0 {
                        return Ok(restored);
                    }
                    "DELETE FROM acp_session_operations \
                     WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
                       AND status = 'pending' AND prior_attempt_id IS NULL"
                }
                Reconciliation::Settled => {
                    let Some(current) = operation_record(conn, key)? else {
                        return Err(transition_refused());
                    };
                    if current.operation.attempt != *attempt {
                        return Err(transition_refused());
                    }
                    if current.operation.kind == OperationKind::Close {
                        if current.operation.state == OperationState::Pending
                            && !has_current_owner(conn, key, &current)?
                        {
                            return settle(
                                conn,
                                key,
                                *attempt,
                                Some(&OperationFailure {
                                    reason: "ACP close settled without a confirmed success".into(),
                                    settled: true,
                                }),
                            );
                        }
                        "UPDATE acp_session_operations SET settled = 1 \
                         WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
                           AND status = 'failed'"
                    } else {
                        "DELETE FROM acp_session_operations \
                         WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4"
                    }
                }
            };
            conn.prepare_cached(sql)?.execute(params![
                agent,
                store,
                native_id,
                attempt.as_bytes()
            ])?
        }
    };
    if rows == 0 {
        return Err(transition_refused());
    }
    Ok(rows)
}

pub(crate) fn require_owner(conn: &Connection, key: &NativeKey, session: SessionId) -> Result<()> {
    if identity(conn, key)? != IdentityLookup::Session(session) {
        return Err(StoreError::Refused(
            "ACP native identity does not match the session".into(),
        ));
    }
    Ok(())
}

pub(crate) fn require_free_target(
    conn: &Connection,
    key: &NativeKey,
    session: SessionId,
) -> Result<()> {
    let exists: bool = conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)")?
        .query_row([session.as_bytes()], |row| row.get(0))?;
    if exists {
        return Err(StoreError::Refused(BINDING_CONFLICT.into()));
    }
    require_free_key_except_fork(conn, key, Some(session))
}

pub(crate) fn require_free_key(conn: &Connection, key: &NativeKey) -> Result<()> {
    require_free_key_except_fork(conn, key, None)
}

fn require_free_key_except_fork(
    conn: &Connection,
    key: &NativeKey,
    child: Option<SessionId>,
) -> Result<()> {
    let reserved: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM acp_new_reservations \
             WHERE agent = ?1 AND store = ?2 AND native_id = ?3 \
             UNION ALL SELECT 1 FROM acp_abandoned_news WHERE agent = ?1 AND store = ?2 AND native_id = ?3 \
             UNION ALL SELECT 1 FROM acp_archived_bindings WHERE agent = ?1 AND store = ?2 AND native_id = ?3 \
             UNION ALL SELECT 1 FROM session_forks WHERE acp_fork_source IS NOT NULL \
               AND json_extract(acp_fork_source, '$[0]') = ?1 AND json_extract(acp_fork_source, '$[1]') = ?2 \
               AND json_extract(native, '$.id') = ?3 AND child IS NOT ?4)",
        )?
        .query_row(params![key.namespace.agent, key.namespace.store.tag(), key.native_id,
            child.map(|id| *id.as_bytes())], |row| row.get(0))?;
    if reserved
        || identity(conn, key)? != IdentityLookup::Missing
        || operation(conn, key)?.is_some()
    {
        return Err(StoreError::Refused(BINDING_CONFLICT.into()));
    }
    Ok(())
}

pub(crate) fn pin_new_binding(
    conn: &Connection,
    key: &NativeKey,
    session: SessionId,
) -> Result<()> {
    conn.prepare_cached("UPDATE sessions SET acp_binding_store = ?2 WHERE id = ?1")?
        .execute(params![session.as_bytes(), key.namespace.store.tag()])?;
    require_owner(conn, key, session)
}

pub(crate) fn pin_reopen_binding(
    conn: &Connection,
    key: &NativeKey,
    session: SessionId,
    generation: &[u8; 16],
    endpoint: Option<EndpointId>,
) -> Result<()> {
    conn.prepare_cached(
        "UPDATE sessions SET acp_binding_store = ?2, acp_binding_endpoint = ?3, acp_generation = ?4 WHERE id = ?1",
    )?
    .execute(params![
        session.as_bytes(),
        key.namespace.store.tag(),
        endpoint.map(|endpoint| endpoint.to_string()),
        generation,
    ])?;
    require_owner(conn, key, session)
}

fn has_current_owner(conn: &Connection, key: &NativeKey, record: &OperationRecord) -> Result<bool> {
    match identity(conn, key)? {
        IdentityLookup::Session(session) if session == record.operation.session => {}
        IdentityLookup::Missing if record.operation.kind == OperationKind::Restore => {
            return Ok(archived_binding(conn, record.operation.session, key)?
                .is_some_and(|binding| &binding.generation == record.generation.as_bytes()));
        }
        _ => return Ok(false),
    }
    let generation: Option<IdBytes> = conn
        .prepare_cached("SELECT acp_generation FROM sessions WHERE id = ?1")?
        .query_row([record.operation.session.as_bytes()], |row| row.get(0))?;
    Ok(generation.as_ref() == Some(record.generation.as_bytes()))
}

pub(crate) fn require_current_owner(
    conn: &Connection,
    key: &NativeKey,
    record: &OperationRecord,
) -> Result<()> {
    if !has_current_owner(conn, key, record)? {
        return Err(transition_refused());
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct CommitDeadline {
    pub(crate) wall: Option<Timestamp>,
    pub(crate) live: Option<Instant>,
}

impl CommitDeadline {
    pub(crate) fn is_set(&self) -> bool {
        self.wall.is_some() || self.live.is_some()
    }
}

pub(crate) fn track_close_deadline(
    operation: &Operation,
    success: bool,
    earliest: &mut CommitDeadline,
) -> Result<()> {
    if success && operation.kind == OperationKind::Close {
        let deadline = operation
            .reply_deadline
            .ok_or_else(close_deadline_expired)?;
        check_close_deadline(deadline)?;
        earliest.wall = Some(
            earliest
                .wall
                .map_or(deadline, |current| current.min(deadline)),
        );
    }
    Ok(())
}

pub(crate) fn check_close_deadline(deadline: Timestamp) -> Result<()> {
    if Timestamp::now() >= deadline {
        return Err(close_deadline_expired());
    }
    Ok(())
}

pub(crate) fn close_deadline_expired() -> StoreError {
    StoreError::Refused("ACP close reply deadline expired".into())
}

pub(crate) fn require_pending(
    conn: &Connection,
    key: &NativeKey,
    attempt: OperationId,
) -> Result<OperationRecord> {
    operation_record(conn, key)?
        .filter(|current| {
            current.operation.attempt == attempt
                && current.operation.state == OperationState::Pending
        })
        .ok_or_else(transition_refused)
}

pub(crate) fn settle(
    conn: &Connection,
    key: &NativeKey,
    attempt: OperationId,
    failure: Option<&OperationFailure>,
) -> Result<usize> {
    let agent = &key.namespace.agent;
    let store = key.namespace.store.tag();
    let native_id = &key.native_id;
    let rows = if let Some(failure) = failure {
        conn.prepare_cached(
            "UPDATE acp_session_operations SET status = 'failed', failure = ?5, settled = ?6, \
             prior_attempt_id = NULL, reply_deadline = NULL \
             WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
               AND status = 'pending'",
        )?
        .execute(params![
            agent,
            store,
            native_id,
            attempt.as_bytes(),
            failure.reason,
            failure.settled
        ])?
    } else {
        conn.prepare_cached(
            "DELETE FROM acp_session_operations \
             WHERE namespace = json_array(?1, ?2) AND native_id = ?3 AND attempt_id = ?4 \
               AND status = 'pending'",
        )?
        .execute(params![agent, store, native_id, attempt.as_bytes()])?
    };
    if rows == 0 {
        return Err(transition_refused());
    }
    Ok(rows)
}

fn transition_refused() -> StoreError {
    StoreError::Refused("ACP operation does not permit this transition".into())
}
