//! Durable fork reservations and writer commit decisions.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use fleet_core::acp_lifecycle::{ForkCommitCheck, Namespace, NativeKey, NativeStore};
use fleet_core::model::{HarnessRef, NativeRef, Session};
use fleet_core::{OperationId, SessionId, Timestamp, TurnId};
use rusqlite::{Connection, OptionalExtension, Row, params};
use tokio::time::Instant;

use crate::{Result, StoreError};

const PENDING: u8 = 0;
const ABORTED: u8 = 1;
const CLAIMED: u8 = 2;

/// Give transient setup failures time to clear without retrying an unavailable route indefinitely.
const ACP_DISCARD_MAX_TRIES: i64 = 3;
const ACP_DISCARD_BACKOFF_MS: i64 = 10_000;
pub(crate) const ACP_DISCARD_UNAVAILABLE: &str = "ACP fork discard failed before dispatch";

pub const FIRST_ACTOR_LIFE: i64 = 1;

/// Whether `child` is reserved privately and not yet published.
pub fn reserved(conn: &Connection, child: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM session_forks WHERE child = ?1 AND acp_discard_failure IS NULL)")?
        .query_row([child.as_uuid()], |row| row.get(0))?)
}

/// Reads the reserved incarnation without making it a turn owner.
pub fn provisional_incarnation(
    conn: &Connection,
    child: SessionId,
    operation: uuid::Uuid,
) -> Result<Option<i64>> {
    Ok(conn
        .prepare_cached(
            "SELECT sequence FROM broker_delivery_owner_operations
             WHERE fork_reservation_id = ?1 AND operation_id = ?2 AND outcome = 'pending'",
        )?
        .query_row(params![child.as_uuid(), operation], |row| row.get(0))
        .optional()?)
}

/// An epoch check serialized with changes to that epoch at the commit claim.
#[derive(Default)]
pub struct ForkAuthority {
    serial: Option<Arc<parking_lot::Mutex<()>>>,
    current: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    acp: Option<ForkCommitCheck>,
}

impl std::fmt::Debug for ForkAuthority {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ForkAuthority")
            .finish_non_exhaustive()
    }
}

impl ForkAuthority {
    /// `serial` must protect every change to the epoch read by `current`.
    /// The check must not do I/O or acquire other locks.
    pub fn new(
        serial: Arc<parking_lot::Mutex<()>>,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            serial: Some(serial),
            current: Some(Box::new(current)),
            acp: None,
        }
    }

    /// Also require the ACP source claim to win against teardown.
    #[must_use]
    pub fn with_acp(mut self, claim: ForkCommitCheck) -> Self {
        self.acp = Some(claim);
        self
    }

    pub(crate) fn is_current(&self) -> bool {
        self.current.as_ref().is_none_or(|current| current())
    }

    pub(crate) fn claim(authority: Option<&Self>, fence: &CommitFence) -> Result<()> {
        let _serial = authority
            .and_then(|authority| authority.serial.as_ref())
            .map(|serial| serial.lock());
        if authority.is_some_and(|authority| !authority.is_current()) {
            return Err(crate::StoreError::GuardRefused);
        }
        let acquired = match authority.and_then(|authority| authority.acp.as_ref()) {
            Some(check) => check(&|| fence.claim()),
            None => fence.claim(),
        };
        if !acquired {
            return Err(crate::StoreError::Refused("fork copy was cancelled".into()));
        }
        Ok(())
    }
}

/// Arbitrates the point of no return between an owner and the store writer.
#[derive(Debug)]
pub struct CommitFence {
    decision: AtomicU8,
    deadline: Instant,
    aborted: tokio::sync::Notify,
    finished: AtomicBool,
    #[cfg(feature = "test-support")]
    pub(crate) pause: parking_lot::Mutex<Option<CommitPause>>,
}

impl CommitFence {
    /// The latest time the writer may claim the fork's commit.
    #[must_use]
    pub fn new(deadline: Instant) -> Self {
        Self {
            decision: AtomicU8::new(PENDING),
            deadline,
            aborted: tokio::sync::Notify::new(),
            finished: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            pause: parking_lot::Mutex::new(None),
        }
    }

    /// Prevents a commit that has not yet been claimed.
    pub fn abort(&self) -> bool {
        let aborted = self
            .decision
            .compare_exchange(PENDING, ABORTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if aborted {
            self.aborted.notify_waiters();
        }
        aborted
    }

    /// An aborted attempt cannot write the commit receipt.
    #[must_use]
    pub fn aborted(&self) -> bool {
        self.decision.load(Ordering::Acquire) == ABORTED
    }

    /// Waits for the owner or an invalidating writer to abort the attempt.
    pub async fn wait_aborted(&self) {
        let notified = self.aborted.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.aborted() {
            notified.await;
        }
    }

    /// Whether the writer has returned from commit or rollback.
    #[must_use]
    pub fn finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    pub(crate) fn finish(&self) {
        self.finished.store(true, Ordering::Release);
    }

    fn claim(&self) -> bool {
        if Instant::now() >= self.deadline {
            self.abort();
            return false;
        }
        self.decision
            .compare_exchange(PENDING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[cfg(feature = "test-support")]
    pub fn set_pause(&self, pause: CommitPause) {
        *self.pause.lock() = Some(pause);
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn pause_at(self: &std::sync::Arc<Self>, stage: CommitStage) -> bool {
        let pause = {
            let mut pause = self.pause.lock();
            if pause.as_ref().is_none_or(|pause| pause.stage != stage) {
                return false;
            }
            pause.take()
        };
        if let Some(pause) = pause {
            let _ = pause.entered.send(std::sync::Arc::clone(self));
            let _ = pause
                .release
                .recv_timeout(std::time::Duration::from_secs(20));
            return stage == CommitStage::LoseAcknowledgement;
        }
        false
    }
}

#[cfg(feature = "test-support")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStage {
    BeforeFinalAuthorityCheck,
    BeforeClaim,
    AfterClaim,
    LoseAcknowledgement,
}

#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct CommitPause {
    stage: CommitStage,
    entered: tokio::sync::oneshot::Sender<std::sync::Arc<CommitFence>>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(feature = "test-support")]
pub type CommitControls = (
    tokio::sync::oneshot::Receiver<std::sync::Arc<CommitFence>>,
    std::sync::mpsc::Sender<()>,
);

#[cfg(feature = "test-support")]
impl CommitPause {
    #[must_use]
    pub fn new(stage: CommitStage) -> (Self, CommitControls) {
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        (
            Self {
                stage,
                entered,
                release: resume,
            },
            (reached, release),
        )
    }
}

/// A fork not yet registered by its owner.
#[derive(Debug)]
pub struct Reservation {
    /// The unpublished session id.
    pub child: SessionId,
    /// The session from which the fork was taken.
    pub source: Session,
    /// The known native child, if its identity could be recorded.
    pub native: Option<NativeRef>,
    /// The dedicated process for this exact native child was reaped.
    pub reap_confirmed: bool,
    /// Both ACP target ownership checks established authority to clean up this child.
    pub acp_cleanup_owned: bool,
    /// A late reply is owned by its original cleanup task while it is pinned.
    pub acp_late_cleanup: bool,
    /// The exact source attempt named by the ACP cleanup receipt.
    pub acp_fork_attempt: Option<OperationId>,
}

/// Whether the private fork copy committed.
///
/// # Errors
/// Propagates SQLite errors.
pub fn committed(conn: &Connection, child: SessionId) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT committed FROM session_forks WHERE child = ?1 AND acp_discard_failure IS NULL",
            params![child.as_bytes()],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

/// Reads unpublished reservations for restart recovery.
///
/// # Errors
/// Propagates database and native reference decoding errors.
pub fn reservations(conn: &Connection) -> Result<Vec<Reservation>> {
    read_reservations(conn, false)
}

/// Reads receipts that still use the original non-journaled boot cleanup.
/// An unreadable one stays in the table and is left out.
pub fn unproved_reservations(conn: &Connection) -> Result<Vec<Reservation>> {
    read_reservations(conn, true)
}

fn read_reservations(conn: &Connection, only_unproved: bool) -> Result<Vec<Reservation>> {
    let mut query = conn.prepare_cached(
        "SELECT child, source_data, native, reap_confirmed,
                acp_fork_attempt IS NOT NULL AND acp_fork_source IS NOT NULL, acp_late_cleanup,
                acp_fork_attempt
         FROM session_forks WHERE NOT ?1 OR acp_fork_source IS NULL",
    )?;
    let mut rows = query.query([only_unproved])?;
    let mut reservations = Vec::new();
    let child_of = |row: &Row<'_>| Ok::<_, StoreError>(SessionId::from_uuid(row.get(0)?));
    let decode = |row: &Row<'_>| {
        let source = row.get::<_, String>(1)?;
        let native = row.get::<_, Option<String>>(2)?;
        let acp_cleanup_owned: bool = row.get(4)?;
        Ok::<_, StoreError>(Reservation {
            child: child_of(row)?,
            source: serde_json::from_str(&source)?,
            native: native.as_deref().map(serde_json::from_str).transpose()?,
            reap_confirmed: row.get(3)?,
            acp_cleanup_owned,
            acp_late_cleanup: acp_cleanup_owned && row.get::<_, bool>(5)?,
            acp_fork_attempt: row.get::<_, Option<[u8; 16]>>(6)?.map(operation_id),
        })
    };
    while let Some(row) = rows.next()? {
        match decode(row) {
            Ok(reservation) => reservations.push(reservation),
            Err(_) if only_unproved => {
                tracing::warn!(child = ?child_of(row).ok(), "ignoring an unreadable stored fork reservation");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(reservations)
}

/// Loads the native cleanup identity and its immutable routing context.
///
/// # Errors
/// Propagates database or decoding errors.
pub fn reservation(conn: &Connection, child: SessionId) -> Result<Option<Reservation>> {
    let row = conn
        .query_row(
            "SELECT source_data, native, reap_confirmed,
                    acp_fork_attempt IS NOT NULL AND acp_fork_source IS NOT NULL, acp_late_cleanup,
                    acp_fork_attempt
             FROM session_forks WHERE child = ?1",
            params![child.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, Option<[u8; 16]>>(5)?.map(operation_id),
                ))
            },
        )
        .optional()?;
    row.map(
        |(
            source,
            native,
            reap_confirmed,
            acp_cleanup_owned,
            acp_late_cleanup,
            acp_fork_attempt,
        )| {
            Ok(Reservation {
                child,
                source: serde_json::from_str(&source)?,
                native: native.as_deref().map(serde_json::from_str).transpose()?,
                reap_confirmed,
                acp_cleanup_owned,
                acp_late_cleanup: acp_cleanup_owned && acp_late_cleanup,
                acp_fork_attempt,
            })
        },
    )
    .transpose()
}

/// Page over checked ACP cleanup receipts. Re-read the exact receipt after claiming its attempt.
pub fn checked_acp_receipts(
    conn: &Connection,
    after: Option<SessionId>,
    limit: NonZeroU32,
    now: Timestamp,
) -> Result<Vec<(SessionId, OperationId)>> {
    let start = [0; 16];
    let mut stmt = conn.prepare_cached(
        "SELECT child, acp_fork_attempt FROM session_forks
         WHERE child > ?1 AND acp_discard_failure IS NULL
           AND acp_fork_attempt IS NOT NULL AND acp_fork_source IS NOT NULL
           AND acp_discard_retry_at <= ?3
         ORDER BY child LIMIT ?2",
    )?;
    let rows = stmt.query_map(
        params![
            after.as_ref().map_or(&start, SessionId::as_bytes),
            limit.get(),
            now.0
        ],
        |row| {
            Ok((
                SessionId::from_uuid(uuid::Uuid::from_bytes(row.get(0)?)),
                operation_id(row.get(1)?),
            ))
        },
    )?;
    rows.collect::<std::result::Result<_, _>>()
        .map_err(Into::into)
}

/// Exact dispatch evidence for a checked but unpublished child.
#[derive(Debug)]
pub struct AcpDiscardReceipt {
    pub target: NativeKey,
    pub dispatch: Option<OperationId>,
}

/// Reads an active checked receipt; terminal failures stay as evidence only.
pub fn acp_discard_receipt(
    conn: &Connection,
    child: SessionId,
    attempt: OperationId,
) -> Result<Option<AcpDiscardReceipt>> {
    read_acp_discard_receipt(conn, child, attempt, None)
}

/// Locate a terminal, provably unsent discard for a person to rearm.
pub fn retryable_acp_discard(
    conn: &Connection,
    attempt: OperationId,
) -> Result<Option<(SessionId, NativeKey)>> {
    let child = conn
        .prepare_cached(
            "SELECT child FROM session_forks WHERE acp_fork_attempt = ?1
             AND acp_fork_source IS NOT NULL AND acp_discard_failure = ?2
             AND acp_discard_dispatch IS NULL",
        )?
        .query_row(
            params![attempt.as_bytes(), ACP_DISCARD_UNAVAILABLE],
            |row| Ok(SessionId::from_uuid(uuid::Uuid::from_bytes(row.get(0)?))),
        )
        .optional()?;
    let Some(child) = child else {
        return Ok(None);
    };
    Ok(
        read_acp_discard_receipt(conn, child, attempt, Some(ACP_DISCARD_UNAVAILABLE))?
            .filter(|receipt| receipt.dispatch.is_none())
            .map(|receipt| (child, receipt.target)),
    )
}

fn read_acp_discard_receipt(
    conn: &Connection,
    child: SessionId,
    attempt: OperationId,
    failure: Option<&str>,
) -> Result<Option<AcpDiscardReceipt>> {
    let row = conn
        .query_row(
            "SELECT json_extract(acp_fork_source, '$[0]'), json_extract(acp_fork_source, '$[1]'),
                json_extract(native, '$.id'), acp_discard_dispatch
           FROM session_forks WHERE child = ?1 AND acp_fork_attempt = ?2
            AND acp_fork_source IS NOT NULL AND acp_discard_failure IS ?3",
            params![child.as_bytes(), attempt.as_bytes(), failure],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<[u8; 16]>>(3)?,
                ))
            },
        )
        .optional()?;
    row.map(|(agent, store, native_id, dispatch)| {
        let store = match store.as_str() {
            "primary" => NativeStore::Primary,
            "routed" => NativeStore::Routed,
            _ => {
                return Err(crate::StoreError::Corrupt(
                    "invalid ACP fork receipt store".into(),
                ));
            }
        };
        Ok(AcpDiscardReceipt {
            target: NativeKey {
                namespace: Namespace { agent, store },
                native_id,
            },
            dispatch: dispatch.map(operation_id),
        })
    })
    .transpose()
}

/// Whether recovery still owns the checked receipt for this exact Fork.
pub fn acp_discard_active(conn: &Connection, attempt: OperationId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_forks WHERE acp_fork_attempt = ?1
         AND acp_fork_source IS NOT NULL AND acp_discard_failure IS NULL)",
        )?
        .query_row([attempt.as_bytes()], |row| row.get(0))?)
}

/// Whether the committed receipt still names this exact Close dispatch.
pub fn acp_discard_pending(
    conn: &Connection,
    attempt: OperationId,
    dispatch: OperationId,
) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM session_forks WHERE acp_fork_attempt = ?1
         AND acp_fork_source IS NOT NULL AND acp_discard_dispatch = ?2 AND acp_discard_failure IS NULL)",
    )?.query_row(params![attempt.as_bytes(), dispatch.as_bytes()], |row| row.get(0))?)
}

/// A transition for the exact, checked Close dispatch.
#[derive(Debug, Clone, Copy)]
pub enum AcpDiscardChange {
    Begin(OperationId),
    PreDispatchFailure(Option<OperationId>),
    OutcomeUnknown(OperationId),
    Unsupported(Option<OperationId>),
    RearmUnavailable,
}

pub(crate) fn change_acp_discard(
    conn: &Connection,
    child: SessionId,
    attempt: OperationId,
    target: &NativeKey,
    change: AcpDiscardChange,
) -> Result<bool> {
    let rearm = matches!(change, AcpDiscardChange::RearmUnavailable);
    let (previous, next, failure, retry_at) = match change {
        AcpDiscardChange::Begin(dispatch) => {
            crate::acp_lifecycle::require_free_target(conn, target, child)?;
            (None, Some(dispatch), None, None)
        }
        AcpDiscardChange::PreDispatchFailure(dispatch) => (
            dispatch,
            None,
            None,
            Some(Timestamp::now().0.saturating_add(ACP_DISCARD_BACKOFF_MS)),
        ),
        AcpDiscardChange::OutcomeUnknown(dispatch) => (
            Some(dispatch),
            Some(dispatch),
            Some("ACP fork discard failed: native outcome unknown"),
            None,
        ),
        AcpDiscardChange::Unsupported(dispatch) => (
            dispatch,
            None,
            Some("ACP fork discard failed: the agent cannot close the child"),
            None,
        ),
        AcpDiscardChange::RearmUnavailable => (None, None, None, None),
    };
    let (source, source_key, failure) = conn
        .prepare_cached(
            "UPDATE session_forks SET acp_discard_dispatch = ?7,
            acp_discard_failure = CASE
                WHEN ?9 IS NOT NULL AND acp_discard_tries + 1 >= ?11 THEN ?12 ELSE ?8 END,
            acp_discard_tries = CASE WHEN ?10 THEN ?11 - 1
                WHEN ?9 IS NOT NULL THEN acp_discard_tries + 1 ELSE acp_discard_tries END,
            acp_discard_retry_at = CASE WHEN ?10 THEN 0 ELSE coalesce(?9, acp_discard_retry_at) END
          WHERE child = ?1 AND acp_fork_attempt = ?2 AND acp_discard_dispatch IS ?3
            AND json_extract(acp_fork_source, '$[0]') = ?4
            AND json_extract(acp_fork_source, '$[1]') = ?5
            AND json_extract(native, '$.id') = ?6
            AND acp_discard_failure IS CASE WHEN ?10 THEN ?12 END
            AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
          RETURNING source, acp_fork_source, acp_discard_failure",
        )?
        .query_row(
            params![
                child.as_bytes(),
                attempt.as_bytes(),
                previous.as_ref().map(OperationId::as_bytes),
                target.namespace.agent,
                target.namespace.store.tag(),
                target.native_id,
                next.as_ref().map(OperationId::as_bytes),
                failure,
                retry_at,
                rearm,
                ACP_DISCARD_MAX_TRIES,
                ACP_DISCARD_UNAVAILABLE
            ],
            |row| {
                Ok((
                    row.get::<_, [u8; 16]>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?
        .ok_or(crate::StoreError::GuardRefused)?;
    if let Some(failure) = &failure {
        conn.prepare_cached(
            "UPDATE acp_session_operations SET status = 'failed', failure = ?4, settled = 0
              WHERE session_id = ?1 AND attempt_id = ?2 AND kind = 'fork'
                AND namespace = json_array(json_extract(?3, '$[0]'), json_extract(?3, '$[1]'))
                AND native_id = json_extract(?3, '$[2]')",
        )?
        .execute(params![source, attempt.as_bytes(), source_key, failure])?;
        conn.prepare_cached(
            "DELETE FROM broker_delivery_owner_operations WHERE fork_reservation_id = ?1",
        )?
        .execute([child.as_bytes()])?;
    }
    Ok(failure.is_some())
}

fn operation_id(bytes: [u8; 16]) -> OperationId {
    OperationId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

/// Whether an operation may have changed the source without a settled transcript.
///
/// # Errors
/// Propagates SQLite errors.
pub fn history_pending(conn: &Connection, session: SessionId) -> Result<bool> {
    Ok(pending_checkpoint(conn, session)? || crate::dispatch_repair::fenced(conn, session)?)
}

/// Whether an ordinary dispatch checkpoint or turnless marker remains.
///
/// # Errors
/// Propagates SQLite errors.
pub fn pending_checkpoint(conn: &Connection, session: SessionId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_history_pending WHERE session_id = ?1)",
        params![session.as_bytes()],
        |row| row.get(0),
    )?)
}

/// Whether any checkpoint prevents replaying Fleet's transcript on another harness.
/// # Errors
/// Propagates SQLite errors.
pub fn handoff_history_pending(conn: &Connection, session: SessionId) -> Result<bool> {
    if crate::dispatch_repair::fenced(conn, session)? {
        return Ok(true);
    }
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_history_pending WHERE session_id = ?1 \
         AND NOT (process_exited = 1 AND write_failed != 0))",
        params![session.as_bytes()],
        |row| row.get(0),
    )?)
}

/// One unresolved transcript gap left by a process with proven exit.
/// `Some(None)` names a gap outside a turn.
/// # Errors
/// Propagates SQLite errors.
pub fn handoff_transcript_gap(
    conn: &Connection,
    session: SessionId,
) -> Result<Option<Option<TurnId>>> {
    Ok(conn
        .query_row(
            "SELECT turn_id FROM session_history_pending WHERE session_id = ?1 \
             AND process_exited = 1 AND write_failed != 0 AND transcript_complete = 0 \
             ORDER BY rowid LIMIT 1",
            params![session.as_bytes()],
            |row| {
                Ok(row
                    .get::<_, Option<[u8; 16]>>(0)?
                    .map(|bytes| TurnId::from_uuid(uuid::Uuid::from_bytes(bytes))))
            },
        )
        .optional()?)
}

/// Whether this exact dispatch still has a checkpoint.
/// # Errors
/// Propagates SQLite errors.
pub fn turn_checkpoint(conn: &Connection, session: SessionId, turn: TurnId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_history_pending WHERE session_id = ?1 AND turn_id = ?2)",
        params![session.as_bytes(), turn.as_bytes()],
        |row| row.get(0),
    )?)
}

/// The turn id checkpointed before a native dispatch, if known.
/// # Errors
/// Propagates SQLite errors.
pub fn pending_turn(conn: &Connection, session: SessionId) -> Result<Option<TurnId>> {
    Ok(history_checkpoint(conn, session)?.flatten())
}

/// The durable checkpoint: no row, a turnless row, or a promoted turn id.
///
/// # Errors
/// Propagates SQLite errors.
pub fn history_checkpoint(conn: &Connection, session: SessionId) -> Result<Option<Option<TurnId>>> {
    let turn = conn
        .query_row(
            "SELECT turn_id FROM session_history_pending WHERE session_id = ?1 \
             ORDER BY turn_id IS NULL, rowid LIMIT 1",
            params![session.as_bytes()],
            |row| row.get::<_, Option<[u8; 16]>>(0),
        )
        .optional()?;
    Ok(turn.map(|row| row.map(|turn| TurnId::from_uuid(uuid::Uuid::from_bytes(turn)))))
}

/// A dispatch awaiting durable resolution.
#[derive(Debug, Clone, Copy)]
pub struct PendingDispatch {
    /// The turn that owns this checkpoint.
    pub turn: TurnId,
    /// A durable start acknowledged by the adapter.
    pub native_started: bool,
    /// The owning process exited and cannot write more history.
    pub process_exited: bool,
    /// The native adapter confirmed closure of this exact turn.
    pub native_closed: bool,
    /// Settlement ended without proof and the row has a repair revision.
    pub repair_marked: bool,
    /// The evidence snapshot's exact writer precondition.
    pub stamp: crate::dispatch_repair::CheckpointStamp,
}

/// Reads the dispatch identity and the evidence recorded for it.
///
/// # Errors
/// Propagates SQLite errors.
pub fn pending_dispatch(conn: &Connection, session: SessionId) -> Result<Option<PendingDispatch>> {
    let mut rows = conn.prepare_cached(
        "SELECT turn_id, native_started, process_exited, native_closed, repair_disposition = 1, repair_generation FROM session_history_pending \
         WHERE session_id = ?1 AND turn_id IS NOT NULL ORDER BY rowid LIMIT 1",
    )?;
    Ok(rows
        .query_row(params![session.as_bytes()], |row| pending_row(row, session))
        .optional()?)
}

/// Reads the checkpoint for one exact turn, if still present.
///
/// # Errors
/// Propagates SQLite errors.
pub fn pending_dispatch_for(
    conn: &Connection,
    session: SessionId,
    turn: TurnId,
) -> Result<Option<PendingDispatch>> {
    Ok(conn.prepare_cached(
        "SELECT turn_id, native_started, process_exited, native_closed, repair_disposition = 1, repair_generation FROM session_history_pending
         WHERE session_id = ?1 AND turn_id = ?2",
    )?.query_row(params![session.as_bytes(), turn.as_bytes()], |row| pending_row(row, session)).optional()?)
}

/// Reads each promoted checkpoint independently, in dispatch order.
/// # Errors
/// Propagates SQLite errors.
pub fn pending_dispatches(conn: &Connection, session: SessionId) -> Result<Vec<PendingDispatch>> {
    let mut rows = conn.prepare_cached(
        "SELECT turn_id, native_started, process_exited, native_closed, repair_disposition = 1, repair_generation FROM session_history_pending \
         WHERE session_id = ?1 AND turn_id IS NOT NULL ORDER BY rowid",
    )?;
    Ok(rows
        .query_map(params![session.as_bytes()], |row| pending_row(row, session))?
        .collect::<rusqlite::Result<_>>()?)
}

fn pending_row(row: &rusqlite::Row<'_>, session: SessionId) -> rusqlite::Result<PendingDispatch> {
    let turn = TurnId::from_uuid(uuid::Uuid::from_bytes(row.get(0)?));
    Ok(PendingDispatch {
        turn,
        native_started: row.get(1)?,
        process_exited: row.get(2)?,
        native_closed: row.get(3)?,
        repair_marked: row.get(4)?,
        stamp: crate::dispatch_repair::stamp(row, session, Some(turn), 5)?,
    })
}

/// Pages through sessions with promoted checkpoints or write failures.
///
/// # Errors
/// Propagates SQLite errors.
pub fn dispatches_after(
    conn: &Connection,
    after: Option<SessionId>,
    limit: u32,
) -> Result<Vec<SessionId>> {
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT session_id FROM session_history_pending \
         WHERE (turn_id IS NOT NULL OR write_failed != 0) \
         AND session_id > coalesce(?1, x'') ORDER BY session_id LIMIT ?2",
    )?;
    Ok(statement
        .query_map(params![after.map(|id| *id.as_bytes()), limit], |row| {
            Ok(SessionId::from_uuid(uuid::Uuid::from_bytes(row.get(0)?)))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Reads the last dispatch whose acceptance Fleet could not confirm.
///
/// # Errors
/// Propagates SQLite errors.
pub fn unconfirmed_dispatch(conn: &Connection, session: SessionId) -> Result<Option<TurnId>> {
    Ok(conn
        .query_row(
            "SELECT turn_id FROM session_dispatch_unconfirmed WHERE session_id = ?1 \
             ORDER BY rowid DESC LIMIT 1",
            params![session.as_bytes()],
            |row| Ok(TurnId::from_uuid(uuid::Uuid::from_bytes(row.get(0)?))),
        )
        .optional()?)
}

/// Whether a dispatch is unconfirmed for this exact native conversation.
/// # Errors
/// Propagates SQLite and serialization errors.
pub fn unconfirmed_in_conversation(
    conn: &Connection,
    session: SessionId,
    harness: &HarnessRef,
    native_id: &str,
) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_dispatch_unconfirmed WHERE session_id = ?1 \
         AND native_harness = ?2 AND native_id = ?3)",
        params![
            session.as_bytes(),
            serde_json::to_string(harness)?,
            native_id
        ],
        |row| row.get(0),
    )?)
}
