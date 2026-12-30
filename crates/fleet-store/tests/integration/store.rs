#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

use crate::common;

use common::*;
use fleet_core::event::{Item, ToolStatus, TurnOutcome};
use fleet_core::model::{DelegationStatus, SessionState, WorktreeOrigin, WorktreeState};
use fleet_core::{OperationId, SessionId, Timestamp, TurnId, WorktreeId};
use fleet_store::{
    Cursor, HistoryMarkerOwner, HistoryProcess, HistoryWriteFailure, ItemRow, Operation,
    OperationState, Page, SessionFilter, SessionStateTag, Store, StoreConfig, StoreError,
    TurnRecord, WriteCmd, delegations, endpoint_profiles, items, kv, operations, projects,
    sessions, turns, worktrees,
};

#[cfg(target_os = "linux")]
#[tokio::test]
async fn session_deletion_needs_proof_for_each_unfinished_job() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let current = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
    let other = uuid::Uuid::now_v7().to_string();
    let mut kept = Vec::new();
    for boot in [None, Some(current.trim()), Some(other.as_str())] {
        let row = session();
        let id = row.id;
        let key = format!("agent-job:{id}:pending");
        let value = match boot {
            None => 5_i64.to_le_bytes().to_vec(),
            Some(boot) => serde_json::to_vec(&serde_json::json!({
                "version": 1, "state": "intent", "boot": boot, "since": 5, "worktree": "tree"
            }))
            .unwrap(),
        };
        store.write(WriteCmd::UpsertSession(row)).await.unwrap();
        store.write(WriteCmd::PutKv { key, value }).await.unwrap();
        let result = store.write(WriteCmd::DeleteSession(id)).await;
        if boot == Some(other.as_str()) {
            result.unwrap();
        } else {
            let text = result.unwrap_err().to_string();
            assert!(text.contains("pending") && text.contains("1970"), "{text}");
            let advice = boot.map_or("boot ID", |_| "restart of the computer");
            assert!(text.contains(advice), "{text}");
            kept.push(id);
        }
    }
    let mixed = kept[1];
    store
        .write(WriteCmd::PutKv {
            key: format!("agent-job:{mixed}:old"),
            value: 5_i64.to_le_bytes().to_vec(),
        })
        .await
        .unwrap();
    let result = store.write(WriteCmd::DeleteSession(mixed)).await;
    let scoped = |text: &str| text.contains("this job") || text.contains("boot ID");
    assert!(scoped(&result.unwrap_err().to_string()));
    store
        .read(move |conn| {
            let warnings = kv::job_warnings(conn, &format!("agent-job:{mixed}:*"))?;
            assert_eq!(warnings.len(), 2);
            assert!(warnings.iter().all(|text| scoped(text)));
            let rows = kv::entries_with_prefix(conn, "agent-job:")?;
            assert_eq!(rows.len(), 3);
            for id in kept {
                assert!(rows.iter().any(|(key, _)| key.contains(&id.to_string())));
                assert!(sessions::get(conn, id)?.is_some());
            }
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_lost_job_stays_until_it_is_told() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let row = session();
    let id = row.id;
    store.write(WriteCmd::UpsertSession(row)).await.unwrap();
    // Unreadable records: SQLite reads the second one, but it is not standard JSON.
    let unreadable = ["{stored", "{\"state\":\"finished\",}"];
    for (n, value) in unreadable.into_iter().enumerate() {
        let (key, value) = (format!("agent-job:{id}:bad{n}"), value.into());
        store.write(WriteCmd::PutKv { key, value }).await.unwrap();
    }
    let job = |name: String, data| store.write(WriteCmd::AgentJob(id, name, data));
    let lost = serde_json::json!({"state": "finished", "cause": "shutdown"});
    for n in 0..=100 {
        let intent = serde_json::json!({"state": "intent"});
        job(format!("{n:03}"), intent).await.unwrap();
        job(format!("{n:03}"), lost.clone()).await.unwrap();
    }
    let read = || store.read(move |conn| kv::lost_jobs(conn, id, 1));
    let (lines, marks) = read().await.unwrap();
    assert_eq!((marks.len(), lines.lines().count()), (101, 1), "{lines}");
    assert!(
        lines.starts_with("101 background commands were lost"),
        "{lines}"
    );

    // All of them have ended, so the line must not say that some can run.
    let says = |text| lines.contains(text);
    assert!(
        says("output and results") && !says("can still run"),
        "{lines}"
    );

    store.write(WriteCmd::Batch(marks)).await.unwrap();
    let intent = serde_json::json!({"state": "intent"});
    job("new".into(), intent).await.unwrap();
    let keys = store.read(|conn| kv::entries_with_prefix(conn, "agent-job:"));
    let rows = keys.await.unwrap();
    assert_eq!(rows.len(), 100);
    let kept = |value: &str| rows.iter().any(|(_, row)| row == value.as_bytes());
    assert!(
        unreadable.into_iter().all(kept),
        "an unreadable record stays"
    );
}

#[tokio::test]
async fn turnless_exit_requires_both_pid_and_start_time() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let open = OperationId::new();
    let owner = HistoryProcess {
        pid: 123,
        start_time: 456,
    };
    let reused_pid = HistoryProcess {
        start_time: 457,
        ..owner
    };
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::MarkTurnlessHistoryWriteFailed(
                id,
                HistoryWriteFailure::Transcript,
                HistoryMarkerOwner::Opening(open),
            ),
            WriteCmd::BindTurnlessHistory(id, open, owner),
        ]))
        .await
        .unwrap();
    let proof = |process| WriteCmd::ConfirmTurnlessHistoryExit {
        session: id,
        owner: Some(HistoryMarkerOwner::Opened { open, process }),
        required: true,
    };
    assert!(matches!(
        store.write(proof(reused_pid)).await,
        Err(StoreError::Refused(_))
    ));
    let pending = || store.read(move |conn| fleet_store::forks::handoff_history_pending(conn, id));
    assert!(pending().await.unwrap(), "a reused PID does not prove exit");
    store.write(proof(owner)).await.unwrap();
    store.write(proof(owner)).await.unwrap();
    assert!(!pending().await.unwrap());
}

#[tokio::test]
async fn retrying_a_marker_failure_preserves_the_process_binding() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let open = OperationId::new();
    let process = HistoryProcess {
        pid: 123,
        start_time: 456,
    };
    let failure = WriteCmd::MarkTurnlessHistoryWriteFailed(
        id,
        HistoryWriteFailure::Transcript,
        HistoryMarkerOwner::Opening(open),
    );
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            failure.clone(),
            WriteCmd::BindTurnlessHistory(id, open, process),
            failure,
            WriteCmd::MarkHistoryWriteFailed(id, None, HistoryWriteFailure::Transcript),
        ]))
        .await
        .unwrap();
    let bound = store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT process_pid, process_start_time FROM session_history_pending \
             WHERE session_id = ?1 AND turn_id IS NULL",
                [id.as_bytes()],
                |row| {
                    Ok((
                        row.get::<_, Option<u32>>(0)?,
                        row.get::<_, Option<[u8; 8]>>(1)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        bound,
        (Some(process.pid), Some(process.start_time.to_le_bytes()))
    );
}

type MarkerRow = (
    Option<[u8; 16]>,
    Option<u32>,
    Option<[u8; 8]>,
    bool,
    i64,
    bool,
);

async fn marker_row(store: &Store, id: SessionId, turn: Option<TurnId>) -> MarkerRow {
    store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT marker_open, process_pid, process_start_time, process_exited, \
                 write_failed, transcript_complete FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id IS ?2",
                rusqlite::params![id.as_bytes(), turn.map(|turn| *turn.as_bytes())],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap()
}

/// A turnless marker bound to its process, with its exit proven when `proven`.
async fn bound_marker(store: &Store, proven: bool) -> (SessionId, HistoryMarkerOwner) {
    let source = session();
    let id = source.id;
    let open = OperationId::new();
    let process = HistoryProcess {
        pid: 123,
        start_time: 456,
    };
    let mut writes = vec![
        WriteCmd::UpsertSession(source),
        WriteCmd::MarkTurnlessHistoryWriteFailed(
            id,
            HistoryWriteFailure::EndRecord,
            HistoryMarkerOwner::Opening(open),
        ),
        WriteCmd::BindTurnlessHistory(id, open, process),
    ];
    let owner = HistoryMarkerOwner::Opened { open, process };
    if proven {
        writes.push(WriteCmd::ConfirmTurnlessHistoryExit {
            session: id,
            owner: Some(owner),
            required: true,
        });
    }
    store.write(WriteCmd::Batch(writes)).await.unwrap();
    (id, owner)
}

async fn proven_marker_after(write: impl FnOnce(SessionId, HistoryMarkerOwner) -> WriteCmd) {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let (id, owner) = bound_marker(&store, true).await;
    let before = marker_row(&store, id, None).await;
    assert!(before.3);
    store.write(write(id, owner)).await.unwrap();
    assert_eq!(marker_row(&store, id, None).await, before);
}

fn other_owner() -> HistoryMarkerOwner {
    HistoryMarkerOwner::Opened {
        open: OperationId::new(),
        process: HistoryProcess {
            pid: 789,
            start_time: 1011,
        },
    }
}

// A proven turnless marker stays as it is for a write of the same owner.
#[tokio::test]
async fn a_proven_turnless_marker_stays_as_it_is_for_a_write_of_the_same_owner() {
    proven_marker_after(|id, owner| {
        WriteCmd::MarkTurnlessHistoryWriteFailed(id, HistoryWriteFailure::Transcript, owner)
    })
    .await;
}

// A proven turnless marker stays as it is for a write of another owner.
#[tokio::test]
async fn a_proven_turnless_marker_stays_as_it_is_for_a_write_of_another_owner() {
    proven_marker_after(|id, _| {
        WriteCmd::MarkTurnlessHistoryWriteFailed(id, HistoryWriteFailure::Transcript, other_owner())
    })
    .await;
}

// A proven turnless marker stays as it is for a write without an owner.
#[tokio::test]
async fn a_proven_turnless_marker_stays_as_it_is_for_a_write_without_an_owner() {
    proven_marker_after(|id, _| {
        WriteCmd::MarkHistoryWriteFailed(id, None, HistoryWriteFailure::Transcript)
    })
    .await;
}

/// A proven turnless marker with no write failure, then `write`.
async fn proven_clean_marker_after(
    store: &Store,
    write: impl FnOnce(SessionId, HistoryMarkerOwner) -> WriteCmd,
) -> SessionId {
    let source = session();
    let id = source.id;
    let open = OperationId::new();
    let process = HistoryProcess {
        pid: 123,
        start_time: 456,
    };
    let owner = HistoryMarkerOwner::Opened { open, process };
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::BeginTurnlessHistory(id, HistoryMarkerOwner::Opening(open)),
            WriteCmd::BindTurnlessHistory(id, open, process),
            WriteCmd::ConfirmTurnlessHistoryExit {
                session: id,
                owner: Some(owner),
                required: true,
            },
        ]))
        .await
        .unwrap();
    let clean = marker_row(store, id, None).await;
    assert!(clean.3 && clean.4 == 0);
    store.write(write(id, owner)).await.unwrap();
    id
}

async fn proven_clean_marker_failure(
    write: impl FnOnce(SessionId, HistoryMarkerOwner) -> WriteCmd,
) {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let id = proven_clean_marker_after(&store, write).await;
    assert_eq!(marker_row(&store, id, None).await.4, 1);
}

// A proven clean turnless marker records a failure of another owner.
#[tokio::test]
async fn a_proven_clean_turnless_marker_records_a_failure_of_another_owner() {
    proven_clean_marker_failure(|id, _| {
        WriteCmd::MarkTurnlessHistoryWriteFailed(id, HistoryWriteFailure::Transcript, other_owner())
    })
    .await;
}

// A proven clean turnless marker records a failure of the same owner.
#[tokio::test]
async fn a_proven_clean_turnless_marker_records_a_failure_of_the_same_owner() {
    proven_clean_marker_failure(|id, owner| {
        WriteCmd::MarkTurnlessHistoryWriteFailed(id, HistoryWriteFailure::Transcript, owner)
    })
    .await;
}

// A proven clean turnless marker records a failure without an owner.
#[tokio::test]
async fn a_proven_clean_turnless_marker_records_a_failure_without_an_owner() {
    proven_clean_marker_failure(|id, _| {
        WriteCmd::MarkHistoryWriteFailed(id, None, HistoryWriteFailure::Transcript)
    })
    .await;
}

// A failure recorded on a proven clean turnless marker stays through the settle and holds the handoff.
#[tokio::test]
async fn a_failure_on_a_proven_clean_turnless_marker_stays_through_the_settle() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let id = proven_clean_marker_after(&store, |id, _| {
        WriteCmd::MarkTurnlessHistoryWriteFailed(id, HistoryWriteFailure::Transcript, other_owner())
    })
    .await;
    store.write(WriteCmd::SettleHistory(id)).await.unwrap();
    let state = store
        .read(move |conn| {
            let rows: u32 = conn.query_row(
                "SELECT count(*) FROM session_history_pending \
                 WHERE session_id = ?1 AND turn_id IS NULL AND write_failed != 0",
                [id.as_bytes()],
                |row| row.get(0),
            )?;
            Ok((
                rows,
                fleet_store::forks::handoff_history_pending(conn, id)?,
                fleet_store::forks::handoff_transcript_gap(conn, id)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(state, (1, true, None));
}

// An unproven turnless marker follows the write.
#[tokio::test]
async fn an_unproven_turnless_marker_follows_the_write() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let (id, _) = bound_marker(&store, false).await;
    store
        .write(WriteCmd::MarkTurnlessHistoryWriteFailed(
            id,
            HistoryWriteFailure::Transcript,
            other_owner(),
        ))
        .await
        .unwrap();
    assert_eq!(
        marker_row(&store, id, None).await,
        (None, None, None, false, 1, false)
    );
}

// A failure write on a turn marker keeps its exit proof.
#[tokio::test]
async fn a_turn_marker_failure_keeps_its_exit_proof() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let turn = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::BeginHistory(id, Some(turn)),
            WriteCmd::MarkHistoryWriteFailed(id, Some(turn), HistoryWriteFailure::EndRecord),
            WriteCmd::ConfirmHistoryExit(id, turn),
            WriteCmd::MarkHistoryWriteFailed(id, Some(turn), HistoryWriteFailure::Transcript),
        ]))
        .await
        .unwrap();
    assert_eq!(
        marker_row(&store, id, Some(turn)).await,
        (None, None, None, true, 1, false)
    );
}

#[tokio::test]
async fn two_unconfirmed_dispatches_keep_both_turn_ids() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let session = session();
    let id = session.id;
    let first = TurnId::new();
    let second = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(session),
            WriteCmd::BeginHistory(id, Some(first)),
            WriteCmd::RecordUnconfirmedDispatch(id, first),
            WriteCmd::BeginHistory(id, Some(second)),
            WriteCmd::RecordUnconfirmedDispatch(id, second),
            WriteCmd::RecordUnconfirmedDispatch(id, first),
        ]))
        .await
        .unwrap();
    let (count, latest) = store
        .read(move |conn| {
            let count: u32 = conn.query_row(
                "SELECT count(*) FROM session_dispatch_unconfirmed WHERE session_id = ?1",
                [id.as_bytes()],
                |row| row.get(0),
            )?;
            Ok((count, fleet_store::forks::unconfirmed_dispatch(conn, id)?))
        })
        .await
        .unwrap();
    assert_eq!((count, latest), (2, Some(second)));
}

#[tokio::test]
async fn reconciling_a_dispatch_removes_its_resolved_report_only() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let unresolved = TurnId::new();
    let resolved = TurnId::new();
    let now = Timestamp::now();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::BeginHistory(id, Some(unresolved)),
            WriteCmd::RecordUnconfirmedDispatch(id, unresolved),
            WriteCmd::BeginHistory(id, Some(resolved)),
            WriteCmd::RecordUnconfirmedDispatch(id, resolved),
            WriteCmd::UpsertTurn(TurnRecord {
                session: id,
                turn: resolved,
                started_at: now,
                ended_at: Some(now),
                outcome: Some(TurnOutcome::Interrupted),
                native_end: Some(fleet_store::NativeTurnEnd::Local),
                token_usage: None,
            }),
        ]))
        .await
        .unwrap();
    let read = || store.read(move |conn| fleet_store::forks::unconfirmed_dispatch(conn, id));
    assert!(matches!(
        store
            .write(WriteCmd::FinishDispatchRecovery(id, resolved, None))
            .await,
        Err(StoreError::GuardRefused)
    ));
    assert_eq!(read().await.unwrap(), Some(resolved));
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ConfirmHistoryExit(id, resolved),
            WriteCmd::FinishDispatchRecovery(id, resolved, None),
        ]))
        .await
        .unwrap();
    assert_eq!(read().await.unwrap(), Some(unresolved));
}

#[tokio::test]
async fn repairing_an_older_dispatch_preserves_the_later_dispatch() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let older = TurnId::new();
    let later = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::BeginHistory(id, Some(older)),
            WriteCmd::BeginHistory(id, Some(later)),
            WriteCmd::ConfirmHistoryExit(id, older),
            WriteCmd::FinishDispatchRecovery(id, older, None),
        ]))
        .await
        .unwrap();
    assert_eq!(
        store
            .read(move |conn| fleet_store::forks::pending_turn(conn, id))
            .await
            .unwrap(),
        Some(later)
    );
}

#[tokio::test]
async fn dispatch_checkpoint_evidence_is_scoped_to_its_identity() {
    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let id = source.id;
    let first = TurnId::new();
    let next = TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            WriteCmd::BeginHistory(id, Some(first)),
            WriteCmd::ConfirmHistoryExit(id, first),
            WriteCmd::RecordUnconfirmedDispatch(id, first),
            WriteCmd::FinishDispatchRecovery(id, first, None),
            WriteCmd::BeginHistory(id, Some(next)),
            WriteCmd::ConfirmHistoryStart(id, first),
            WriteCmd::ConfirmHistoryExit(id, first),
            WriteCmd::EndHistoryTurn(id, first),
            WriteCmd::SettleHistory(id),
        ]))
        .await
        .unwrap();
    let (after, unconfirmed) = store
        .read(move |conn| {
            Ok((
                fleet_store::forks::pending_dispatch(conn, id)?.unwrap(),
                fleet_store::forks::unconfirmed_dispatch(conn, id)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(after.turn, next);
    assert!(!after.process_exited);
    assert!(!after.native_started);
    assert_eq!(unconfirmed, Some(first));
    for stale in [first, next] {
        let result = store
            .write(WriteCmd::Batch(vec![
                WriteCmd::RecordUnconfirmedDispatch(id, next),
                WriteCmd::FinishDispatchRecovery(id, stale, None),
            ]))
            .await;
        assert!(matches!(result, Err(StoreError::GuardRefused)));
    }
    assert_eq!(
        store
            .read(move |conn| fleet_store::forks::unconfirmed_dispatch(conn, id))
            .await
            .unwrap(),
        Some(first),
    );
}

#[tokio::test]
async fn fork_copy_abort_is_isolated_from_adjacent_writes() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    use std::time::Duration;
    use tokio::time::{Instant, timeout};

    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let child = SessionId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source.clone()),
            WriteCmd::ReserveFork {
                child,
                source: source.id,
                endpoint: source.endpoint,
            },
        ]))
        .await
        .unwrap();
    let (blocked, blocking) = tokio::sync::oneshot::channel();
    let blocked = Mutex::new(Some(blocked));
    let (unblock, blocking_release) = mpsc::channel();
    let blocking_release = Mutex::new(blocking_release);
    let blocker = store.write_if(
        WriteCmd::SetSessionEventSeq {
            session: source.id,
            seq: 1,
        },
        move || {
            blocked.lock().unwrap().take().unwrap().send(()).unwrap();
            blocking_release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .is_ok()
        },
    );
    tokio::pin!(blocker);
    assert!(futures::poll!(blocker.as_mut()).is_pending());
    timeout(Duration::from_secs(10), blocking)
        .await
        .unwrap()
        .unwrap();
    let earlier = session();
    store
        .write_nowait(WriteCmd::UpsertSession(earlier.clone()))
        .await
        .unwrap();
    let fence = Arc::new(fleet_store::forks::CommitFence::new(
        Instant::now() + Duration::from_secs(10),
    ));
    let writer_fence = Arc::clone(&fence);
    let (entered, reached) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let checks = AtomicUsize::new(0);
    let authority = fleet_store::forks::ForkAuthority::new(Arc::default(), move || {
        if checks.fetch_add(1, Ordering::Relaxed) == 0 {
            return true;
        }
        entered.lock().unwrap().take().unwrap().send(()).unwrap();
        resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .is_ok()
    });
    let copy = store.write_fork(
        WriteCmd::RecordForkCommit(child),
        writer_fence,
        Some(authority),
    );
    tokio::pin!(copy);
    assert!(futures::poll!(copy.as_mut()).is_pending());
    unblock.send(()).unwrap();
    timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    let earlier = earlier.id;
    let prior_is_visible = timeout(
        Duration::from_secs(10),
        store.read(move |conn| {
            Ok(sessions::get(conn, earlier)?.is_some()
                && !fleet_store::forks::committed(conn, child)?)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        prior_is_visible,
        "the previous write committed before the private transaction"
    );
    let unrelated = session();
    store
        .write_nowait(WriteCmd::UpsertSession(unrelated.clone()))
        .await
        .unwrap();
    assert!(fence.abort());
    release.send(()).unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(10), copy).await.unwrap(),
        Err(StoreError::Refused(_))
    ));
    timeout(Duration::from_secs(10), blocker)
        .await
        .unwrap()
        .unwrap();
    store.flush().await.unwrap();
    let (has_receipt, has_unrelated) = store
        .read(move |conn| {
            Ok((
                fleet_store::forks::committed(conn, child)?,
                sessions::get(conn, unrelated.id)?.is_some(),
            ))
        })
        .await
        .unwrap();
    assert!(!has_receipt);
    assert!(has_unrelated);
}

#[tokio::test]
async fn fork_claim_serializes_a_floor_change_inside_the_epoch_check() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    use std::time::Duration;
    use tokio::time::{Instant, timeout};

    let temp = tempfile::tempdir().unwrap();
    let store = open(&temp);
    let source = session();
    let child = SessionId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source.clone()),
            WriteCmd::ReserveFork {
                child,
                source: source.id,
                endpoint: source.endpoint,
            },
        ]))
        .await
        .unwrap();
    let serial = Arc::new(parking_lot::Mutex::new(()));
    let epoch = Arc::new(AtomicUsize::new(0));
    let writer_epoch = Arc::clone(&epoch);
    let (checked, reached) = tokio::sync::oneshot::channel();
    let checked = Mutex::new(Some(checked));
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let checks = AtomicUsize::new(0);
    let authority = fleet_store::forks::ForkAuthority::new(Arc::clone(&serial), move || {
        let current = writer_epoch.load(Ordering::SeqCst) == 0;
        if checks.fetch_add(1, Ordering::Relaxed) == 1 {
            checked.lock().unwrap().take().unwrap().send(()).unwrap();
            resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
        current
    });
    let fence = Arc::new(fleet_store::forks::CommitFence::new(
        Instant::now() + Duration::from_secs(10),
    ));
    let (committed, changed_inside_claim) = tokio::join!(
        store.write_fork(WriteCmd::RecordForkCommit(child), fence, Some(authority)),
        async {
            timeout(Duration::from_secs(10), reached)
                .await
                .unwrap()
                .unwrap();
            let changed = serial.try_lock().is_some_and(|_floor_change| {
                epoch.store(1, Ordering::SeqCst);
                true
            });
            release.send(()).unwrap();
            changed
        }
    );
    committed.unwrap();
    assert!(
        !changed_inside_claim,
        "floor changed after the epoch check but before the commit claim"
    );
    let _floor_change = serial.lock();
    epoch.store(1, Ordering::SeqCst);
}

// ---- CRUD round-trips ----------------------------------------------------

#[tokio::test]
async fn project_crud() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut p = project("alpha");
    let out = store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    assert_eq!(out.rows, 1);

    let got = store.read(move |c| projects::get(c, p.id)).await.unwrap();
    assert_eq!(got.as_ref(), Some(&p));

    // Update in place (same id), including the slug.
    p.name = "alpha-renamed".into();
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let slug = p.slug.to_string();
    let by_slug = store
        .read(move |c| projects::get_by_slug(c, &slug))
        .await
        .unwrap();
    assert_eq!(by_slug.as_ref(), Some(&p));

    let listed = store
        .read(|c| projects::list(c, &Page::default()))
        .await
        .unwrap();
    assert_eq!(listed.rows, vec![p.clone()]);
    assert!(listed.next.is_none());

    store.write(WriteCmd::DeleteProject(p.id)).await.unwrap();
    assert!(
        store
            .read(move |c| projects::get(c, p.id))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn worktree_crud_and_foreign_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();

    let mut w = worktree(p.id);
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    w.state = WorktreeState::Archived;
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();

    let (wid, pid, slug) = (w.id, p.id, w.slug.to_string());
    assert_eq!(
        store
            .read(move |c| worktrees::get(c, wid))
            .await
            .unwrap()
            .as_ref(),
        Some(&w)
    );
    let by_slug = store
        .read(move |c| worktrees::get_by_slug(c, pid, &slug))
        .await
        .unwrap();
    assert_eq!(by_slug.as_ref(), Some(&w));
    let state: String = store
        .read(move |c| Ok(c.query_row("SELECT state FROM worktrees", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(state, "archived");

    // A project with worktrees cannot be deleted.
    let err = store
        .write(WriteCmd::DeleteProject(p.id))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Constraint(_)), "{err:?}");
    // A worktree for an unknown project is rejected.
    let err = store
        .write(WriteCmd::UpsertWorktree(worktree(
            fleet_core::ProjectId::new(),
        )))
        .await;
    assert!(matches!(err, Err(StoreError::Constraint(_))), "{err:?}");

    // (project, slug) is unique.
    let mut dup = worktree(p.id);
    dup.slug = w.slug.clone();
    let err = store
        .write(WriteCmd::UpsertWorktree(dup))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Constraint(_)), "{err:?}");

    store.write(WriteCmd::DeleteWorktree(w.id)).await.unwrap();
    store.write(WriteCmd::DeleteProject(p.id)).await.unwrap();
}

#[tokio::test]
async fn worktrees_page_by_project_with_cursor_continuity() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (a, b) = (project("a"), project("b"));
    store
        .write(WriteCmd::UpsertProject(a.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertProject(b.clone()))
        .await
        .unwrap();
    let mut expected = Vec::new();
    for i in 0..25 {
        let w = worktree(a.id);
        expected.push(w.id);
        store
            .write_nowait(WriteCmd::UpsertWorktree(w))
            .await
            .unwrap();
        if i % 5 == 0 {
            store
                .write_nowait(WriteCmd::UpsertWorktree(worktree(b.id)))
                .await
                .unwrap();
        }
    }
    store.flush().await.unwrap();

    let mut seen = Vec::new();
    let mut page = Page::first(10);
    let mut pages = 0;
    loop {
        let (pid, p) = (a.id, page.clone());
        let got = store
            .read(move |c| worktrees::list_by_project(c, pid, &p, false))
            .await
            .unwrap();
        seen.extend(got.rows.iter().map(|w| w.id));
        pages += 1;
        match got.next {
            Some(next) => page = Page::after(next, 10),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(
        seen, expected,
        "creation order, no gaps, no dupes, only project a"
    );
}

/// Early rows have no checkout ID. The files of an attached worktree stay, so there they are free.
#[tokio::test]
async fn a_worktree_finds_the_sessions_of_its_folder() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    let mut w = worktree(p.id);
    let mut write = vec![WriteCmd::UpsertProject(p)];
    let mut want = Vec::new();
    for (cwd, age, checkout, found) in [
        ("/else", -1, Some(w.id), true),
        ("/tmp/wt", 0, None, true),
        ("/tmp/wt/sub", 1, None, true),
        ("/tmp/wt-2", 1, None, false),
        ("/tmp/wt", -1, None, false),
        ("/tmp/wt", 1, Some(WorktreeId::new()), false),
    ] {
        let mut row = session();
        (row.cwd, row.checkout) = (cwd.into(), checkout);
        row.created_at = Timestamp(w.created_at.0 + age);
        want.extend(found.then_some(row.id));
        write.push(WriteCmd::UpsertSession(row));
    }
    let id = w.id;
    for want in [&want[..], &want[..1]] {
        write.push(WriteCmd::UpsertWorktree(w.clone()));
        let batch = WriteCmd::Batch(std::mem::take(&mut write));
        store.write(batch).await.unwrap();
        let read = store.read(move |conn| sessions::in_worktree(conn, id));
        let found: std::collections::HashSet<_> = read.await.unwrap().into_iter().collect();
        assert_eq!(found, want.iter().copied().collect());
        w.origin = WorktreeOrigin::Attached;
    }
}

#[tokio::test]
async fn session_crud_and_filters() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let w = worktree(p.id);
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();

    let mut root = session();
    root.project_id = Some(p.id);
    root.worktree_id = Some(w.id);
    let mut child = session();
    child.parent = Some(root.id);
    child.root = root.id;
    child.depth = 1;
    child.project_id = Some(p.id);
    child.state = SessionState::Running {
        turn: TurnId::new(),
    };
    let mut other_tree = session();
    other_tree.state = SessionState::Parked;
    for s in [&root, &child, &other_tree] {
        store
            .write(WriteCmd::UpsertSession(s.clone()))
            .await
            .unwrap();
    }

    let (rid, cid) = (root.id, child.id);
    assert_eq!(
        store
            .read(move |c| sessions::get(c, rid))
            .await
            .unwrap()
            .as_ref(),
        Some(&root)
    );
    assert_eq!(
        store
            .read(move |c| sessions::get(c, cid))
            .await
            .unwrap()
            .as_ref(),
        Some(&child)
    );

    let list = |f: SessionFilter| {
        let store = store.clone();
        async move {
            store
                .read(move |c| sessions::list(c, &f, &Page::default()))
                .await
                .unwrap()
                .rows
                .into_iter()
                .map(|s| s.id)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        list(SessionFilter::default()).await,
        vec![root.id, child.id, other_tree.id]
    );
    let by_project = SessionFilter {
        project: Some(p.id),
        ..Default::default()
    };
    assert_eq!(list(by_project).await, vec![root.id, child.id]);
    let by_wt = SessionFilter {
        worktree: Some(w.id),
        ..Default::default()
    };
    assert_eq!(list(by_wt).await, vec![root.id]);
    let by_parent = SessionFilter {
        parent: Some(root.id),
        ..Default::default()
    };
    assert_eq!(list(by_parent).await, vec![child.id]);
    let by_root = SessionFilter {
        root: Some(root.id),
        ..Default::default()
    };
    assert_eq!(list(by_root).await, vec![root.id, child.id]);
    let by_states = SessionFilter {
        states: vec![SessionStateTag::Running, SessionStateTag::Parked],
        ..Default::default()
    };
    assert_eq!(list(by_states).await, vec![child.id, other_tree.id]);
    let combined = SessionFilter {
        project: Some(p.id),
        states: vec![SessionStateTag::Idle],
        ..Default::default()
    };
    assert_eq!(list(combined).await, vec![root.id]);

    // A state change moves the session between filtered views.
    let mut idle_child = child.clone();
    idle_child.state = SessionState::Idle;
    store
        .write(WriteCmd::UpsertSession(idle_child))
        .await
        .unwrap();
    let running = SessionFilter {
        states: vec![SessionStateTag::Running],
        ..Default::default()
    };
    assert_eq!(list(running).await.len(), 0);

    // Delete takes the session's turns and items with it.
    let item = message_item("hi");
    store
        .write(WriteCmd::UpsertItem {
            session: root.id,
            item: item.clone(),
        })
        .await
        .unwrap();
    let account_key = items::account_state_key(root.id);
    store
        .write(WriteCmd::PutKv {
            key: account_key.clone(),
            value: b"[\"cpa\",\"aabbccdd\"]".to_vec(),
        })
        .await
        .unwrap();
    store.write(WriteCmd::DeleteSession(root.id)).await.unwrap();
    assert!(
        store
            .read(move |c| fleet_store::kv::get(c, &account_key))
            .await
            .unwrap()
            .is_none(),
        "deleting a session also removes its last-account index"
    );
    assert!(
        store
            .read(move |c| sessions::get(c, rid))
            .await
            .unwrap()
            .is_none()
    );
    let page = store
        .read(move |c| items::page(c, rid, &Page::default()))
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 0);
}

#[tokio::test]
async fn session_paging_clamps_limit() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for _ in 0..620 {
        store
            .write_nowait(WriteCmd::UpsertSession(session()))
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    let got = store
        .read(|c| sessions::list(c, &SessionFilter::default(), &Page::first(10_000)))
        .await
        .unwrap();
    assert_eq!(got.rows.len(), 500);
    assert!(got.next.is_some());
    let zero = store
        .read(|c| sessions::list(c, &SessionFilter::default(), &Page::first(0)))
        .await
        .unwrap();
    assert_eq!(zero.rows.len(), 1, "limit 0 is clamped up to 1");
}

#[tokio::test]
async fn fork_copy_skips_prepared_label_ids_and_ignores_payloads_past_the_boundary() {
    use fleet_core::event::ItemBody;
    use rusqlite::params;

    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (from, to) = (SessionId::new(), SessionId::new());
    let turn = TurnRecord {
        session: from,
        turn: TurnId::new(),
        started_at: Timestamp(1),
        ended_at: Some(Timestamp(2)),
        outcome: Some(TurnOutcome::Completed),
        token_usage: None,
        native_end: None,
    };
    let mut message = message_item("keep the conversation");
    message.turn = Some(turn.turn);
    let mut label = message_item("");
    label.body = ItemBody::SessionLabels {
        at: Timestamp(3),
        labels: serde_json::from_value(serde_json::json!({"phase": "build"})).unwrap(),
    };
    let later = TurnRecord {
        turn: TurnId::new(),
        ..turn.clone()
    };
    let mut outside = message_item("outside the captured turn");
    outside.turn = Some(later.turn);
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertTurn(turn.clone()),
            WriteCmd::UpsertItem {
                session: from,
                item: message.clone(),
            },
            WriteCmd::UpsertItem {
                session: from,
                item: label.clone(),
            },
            WriteCmd::UpsertTurn(later),
            WriteCmd::UpsertItem {
                session: from,
                item: outside.clone(),
            },
        ]))
        .await
        .unwrap();

    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let poison = |item: &Item| {
        assert_eq!(
            conn.execute(
                "UPDATE items SET data = X'02' WHERE session_id = ?1 AND item_id = ?2",
                params![from.as_bytes(), item.id.as_bytes()],
            )
            .unwrap(),
            1
        );
    };
    poison(&outside);
    let copy = store
        .prepare_transcript_copy(from, to, Some(turn.turn), None)
        .await
        .unwrap();
    // The writer skips the label by ID and copies the message as opaque bytes.
    poison(&label);
    poison(&message);
    let outcome = store.write(copy).await.unwrap();

    assert_eq!(outcome.rows, 2, "one ended turn and one opaque item");
    let copied: Vec<u8> = conn
        .query_row(
            "SELECT data FROM items WHERE session_id = ?1 AND item_id = ?2",
            params![to.as_bytes(), message.id.as_bytes()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(copied, [0x02]);
}

#[tokio::test]
async fn fork_copy_preserves_oversized_messages_and_omits_labels() {
    use fleet_core::event::{ContentBlock, ItemBody, Role};
    use fleet_store::codec;

    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut source = session();
    source.labels = serde_json::from_value(serde_json::json!({"phase": "build"})).unwrap();
    let from = source.id;
    let to = SessionId::new();
    let turn = TurnId::new();
    let message = Item {
        turn: Some(turn),
        body: ItemBody::Message {
            role: Role::User,
            content: vec![ContentBlock::Text {
                text: "x".repeat(64 << 20),
            }],
        },
        ..message_item("")
    };
    let message_id = message.id;
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::create_session(source),
            WriteCmd::UpsertTurn(TurnRecord {
                session: from,
                turn,
                started_at: Timestamp(1),
                ended_at: Some(Timestamp(2)),
                outcome: Some(TurnOutcome::Completed),
                token_usage: None,
                native_end: None,
            }),
            WriteCmd::UpsertItem {
                session: from,
                item: message,
            },
        ]))
        .await
        .unwrap();

    let raw_message = |session: SessionId| {
        store.read(move |conn| {
            Ok(conn.query_row(
                "SELECT data FROM items WHERE session_id = ?1 AND item_id = ?2",
                [session.as_bytes(), message_id.as_bytes()],
                |row| row.get::<_, Vec<u8>>(0),
            )?)
        })
    };
    let original = raw_message(from).await.unwrap();
    assert_eq!(original[0], codec::TAG_ZSTD);
    assert!(codec::decoded_len(&original).unwrap() > (64 << 20));

    let copy = store
        .prepare_transcript_copy(from, to, Some(turn), None)
        .await
        .unwrap();
    assert_eq!(store.write(copy).await.unwrap().rows, 2, "turn and message");
    assert_eq!(raw_message(to).await.unwrap(), original);
}

#[tokio::test]
async fn copy_transcript_gives_the_target_the_source_history_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (from, to) = (SessionId::new(), SessionId::new());
    let turn = TurnRecord {
        native_end: Some(fleet_store::NativeTurnEnd::Native {
            conversation: None,
            fork_point: Some("synthetic-native-boundary".into()),
        }),
        token_usage: None,
        session: from,
        turn: TurnId::new(),
        started_at: Timestamp(1_000),
        ended_at: Some(Timestamp(2_000)),
        outcome: Some(TurnOutcome::Completed),
    };
    store
        .write(WriteCmd::UpsertTurn(turn.clone()))
        .await
        .unwrap();
    for text in ["one", "two"] {
        let mut item = message_item(text);
        item.turn = Some(turn.turn);
        store
            .write(WriteCmd::UpsertItem {
                session: from,
                item,
            })
            .await
            .unwrap();
    }
    // A turn still running, with an item: neither is copied.
    let open_turn = TurnRecord {
        native_end: None,
        token_usage: None,
        session: from,
        turn: TurnId::new(),
        started_at: Timestamp(3_000),
        ended_at: None,
        outcome: None,
    };
    store
        .write(WriteCmd::UpsertTurn(open_turn.clone()))
        .await
        .unwrap();
    let mut streaming = message_item("half a reply");
    streaming.turn = Some(open_turn.turn);
    store
        .write(WriteCmd::UpsertItem {
            session: from,
            item: streaming,
        })
        .await
        .unwrap();
    let tail = TurnId::new();
    let mut after_boundary = message_item("after the capture boundary");
    after_boundary.turn = Some(tail);
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertTurn(TurnRecord {
                turn: tail,
                native_end: Some(fleet_store::NativeTurnEnd::Local),
                started_at: Timestamp(500),
                ended_at: Some(Timestamp(750)),
                outcome: Some(TurnOutcome::Interrupted),
                ..open_turn
            }),
            WriteCmd::UpsertItem {
                session: from,
                item: after_boundary,
            },
        ]))
        .await
        .unwrap();
    let copy = store
        .prepare_transcript_copy(from, to, Some(turn.turn), None)
        .await
        .unwrap();
    store.write(copy).await.unwrap();
    // The target's next item numbers above the copied ones.
    let later = message_item("three");
    store
        .write(WriteCmd::UpsertItem {
            session: to,
            item: later.clone(),
        })
        .await
        .unwrap();

    let source = store
        .read(move |c| items::page(c, from, &Page::default()))
        .await
        .unwrap();
    let copy = store
        .read(move |c| items::page(c, to, &Page::default()))
        .await
        .unwrap();
    assert_eq!(source.rows.len(), 4, "the source keeps its history");
    assert_eq!(copy.rows.len(), 3, "open and later turns are not copied");
    let turns = store
        .read(move |conn| fleet_store::turns::list(conn, to, &Page::default()))
        .await
        .unwrap();
    assert_eq!(turns.rows.len(), 1);
    assert_eq!(turns.rows[0].turn, turn.turn);
    assert_eq!(turns.rows[0].native_end, turn.native_end);
    assert_eq!(copy.rows[..2], source.rows[..2]);
    assert_eq!(copy.rows[2].item.id, later.id);
    assert!(copy.rows[2].seq > copy.rows[1].seq);
    // A fork of legacy history reserves creation before copying: sequence 1
    // must not collide with (and silently discard) the source's first message.
    let prefaced = SessionId::new();
    store
        .write(WriteCmd::UpsertItem {
            session: prefaced,
            item: Item::session_created(prefaced, Timestamp(4_000)),
        })
        .await
        .unwrap();
    let copy = store
        .prepare_transcript_copy(from, prefaced, Some(turn.turn), None)
        .await
        .unwrap();
    store.write(copy).await.unwrap();
    let prefaced = store
        .read(move |c| items::page(c, prefaced, &Page::default()))
        .await
        .unwrap();
    assert_eq!(prefaced.rows.len(), 3);
    assert!(matches!(
        prefaced.rows[0].item.body,
        fleet_core::event::ItemBody::SessionCreated {
            at: Timestamp(4_000)
        }
    ));
    for (original, inherited) in source.rows[..2].iter().zip(&prefaced.rows[1..]) {
        assert_eq!(inherited.item.id, original.item.id);
        assert_eq!(inherited.item.body, original.item.body);
        assert_eq!(inherited.seq, original.seq + 1);
    }

    let open_id = open_turn.turn;
    assert_eq!(
        store
            .read(move |c| turns::get(c, to, open_id))
            .await
            .unwrap(),
        None
    );
    let tid = turn.turn;
    let copied = store.read(move |c| turns::get(c, to, tid)).await.unwrap();
    assert_eq!(
        copied,
        Some(TurnRecord {
            session: to,
            ..turn
        })
    );
}

#[tokio::test]
async fn turn_crud() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = SessionId::new();
    let mut t = TurnRecord {
        native_end: None,
        token_usage: None,
        session: s,
        turn: TurnId::new(),
        started_at: Timestamp(1_000),
        ended_at: None,
        outcome: None,
    };
    store.write(WriteCmd::UpsertTurn(t.clone())).await.unwrap();
    let tid = t.turn;
    assert_eq!(
        store
            .read(move |c| turns::get(c, s, tid))
            .await
            .unwrap()
            .as_ref(),
        Some(&t)
    );

    t.ended_at = Some(Timestamp(2_000));
    t.outcome = Some(TurnOutcome::Failed {
        message: "boom".into(),
        retryable: true,
    });
    store.write(WriteCmd::UpsertTurn(t.clone())).await.unwrap();
    let t2 = TurnRecord {
        turn: TurnId::new(),
        started_at: Timestamp(3_000),
        ended_at: None,
        outcome: None,
        ..t.clone()
    };
    store.write(WriteCmd::UpsertTurn(t2.clone())).await.unwrap();

    let listed = store
        .read(move |c| turns::list(c, s, &Page::default()))
        .await
        .unwrap();
    assert_eq!(listed.rows, vec![t, t2]);
}

#[tokio::test]
async fn delegation_operation_endpoint_and_kv_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);

    // delegations
    let parent = SessionId::new();
    let kids: Vec<_> = (0..3).map(|_| SessionId::new()).collect();
    for k in &kids {
        store
            .write(WriteCmd::UpsertDelegation(delegation(
                parent,
                *k,
                DelegationStatus::Running,
            )))
            .await
            .unwrap();
    }
    store
        .write(WriteCmd::UpsertDelegation(delegation(
            SessionId::new(),
            SessionId::new(),
            DelegationStatus::Queued,
        )))
        .await
        .unwrap();
    let done = delegation(parent, kids[1], DelegationStatus::Completed);
    store
        .write(WriteCmd::UpsertDelegation(done.clone()))
        .await
        .unwrap();
    let kid = kids[1];
    assert_eq!(
        store
            .read(move |c| delegations::get(c, kid))
            .await
            .unwrap()
            .as_ref(),
        Some(&done)
    );
    let children = store
        .read(move |c| delegations::children(c, parent, &Page::default()))
        .await
        .unwrap();
    assert_eq!(
        children.rows.iter().map(|d| d.child).collect::<Vec<_>>(),
        kids
    );
    assert_eq!(children.rows[1].status, DelegationStatus::Completed);

    // operations + idempotency
    let op = Operation {
        id: OperationId::new(),
        kind: "worktree.create".into(),
        idempotency_key: Some("req-1".into()),
        state: OperationState::Accepted,
        data: serde_json::json!({"slug": "x"}),
        created_at: Timestamp(10),
        updated_at: Timestamp(10),
    };
    store
        .write(WriteCmd::UpsertOperation(op.clone()))
        .await
        .unwrap();
    let found = store
        .read(|c| operations::by_idempotency_key(c, "req-1"))
        .await
        .unwrap();
    assert_eq!(found.as_ref(), Some(&op));
    assert!(
        store
            .read(|c| operations::by_idempotency_key(c, "nope"))
            .await
            .unwrap()
            .is_none()
    );
    let mut done = op.clone();
    done.state = OperationState::Succeeded;
    done.updated_at = Timestamp(20);
    store
        .write(WriteCmd::UpsertOperation(done.clone()))
        .await
        .unwrap();
    let opid = op.id;
    assert_eq!(
        store
            .read(move |c| operations::get(c, opid))
            .await
            .unwrap()
            .as_ref(),
        Some(&done)
    );
    // A different operation cannot reuse the key.
    let clash = Operation {
        id: OperationId::new(),
        ..op
    };
    let err = store
        .write(WriteCmd::UpsertOperation(clash))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Constraint(_)), "{err:?}");

    // endpoint profiles
    let ep = endpoint("local-proxy");
    store
        .write(WriteCmd::UpsertEndpointProfile(ep.clone()))
        .await
        .unwrap();
    let epid = ep.id;
    assert_eq!(
        store
            .read(move |c| endpoint_profiles::get(c, epid))
            .await
            .unwrap()
            .as_ref(),
        Some(&ep)
    );
    let by_name = store
        .read(|c| endpoint_profiles::get_by_name(c, "local-proxy"))
        .await
        .unwrap();
    assert_eq!(by_name.as_ref(), Some(&ep));
    let all = store
        .read(|c| endpoint_profiles::list(c, &Page::default()))
        .await
        .unwrap();
    assert_eq!(all.rows.len(), 1);
    let err = store
        .write(WriteCmd::UpsertEndpointProfile(endpoint("local-proxy")))
        .await;
    assert!(
        matches!(err, Err(StoreError::Constraint(_))),
        "name is unique"
    );
    store
        .write(WriteCmd::DeleteEndpointProfile(ep.id))
        .await
        .unwrap();
    assert!(
        store
            .read(move |c| endpoint_profiles::get(c, epid))
            .await
            .unwrap()
            .is_none()
    );

    // kv
    store
        .write(WriteCmd::PutKv {
            key: "k".into(),
            value: vec![1, 2, 3],
        })
        .await
        .unwrap();
    assert_eq!(
        store.read(|c| kv::get(c, "k")).await.unwrap(),
        Some(vec![1, 2, 3])
    );
    store
        .write(WriteCmd::PutKv {
            key: "k".into(),
            value: vec![9],
        })
        .await
        .unwrap();
    assert_eq!(
        store.read(|c| kv::get(c, "k")).await.unwrap(),
        Some(vec![9])
    );
    store.write(WriteCmd::DeleteKv("k".into())).await.unwrap();
    assert_eq!(store.read(|c| kv::get(c, "k")).await.unwrap(), None);
}

// ---- items ----------------------------------------------------------------

#[tokio::test]
async fn item_round_trips_through_msgpack() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = SessionId::new();
    let msg = message_item("hello");
    let tool = tool_item(ToolStatus::Running);
    for item in [&msg, &tool] {
        store
            .write(WriteCmd::UpsertItem {
                session: s,
                item: item.clone(),
            })
            .await
            .unwrap();
    }
    let (m, t) = (msg.id, tool.id);
    let got_m = store
        .read(move |c| items::get(c, s, m))
        .await
        .unwrap()
        .unwrap();
    let got_t = store
        .read(move |c| items::get(c, s, t))
        .await
        .unwrap()
        .unwrap();
    // Reads carry the stored position in `order` and the first-insert time
    // in `created_at`; the body carries neither.
    assert!(got_m.item.created_at.is_some() && got_t.item.created_at.is_some());
    assert_eq!(
        got_m.item,
        Item {
            order: Some(1),
            created_at: got_m.item.created_at,
            ..msg
        }
    );
    assert_eq!(
        got_t.item,
        Item {
            order: Some(2),
            created_at: got_t.item.created_at,
            ..tool
        }
    );
    assert_eq!((got_m.seq, got_t.seq), (1, 2));
}

async fn put_with_order(
    store: &Store,
    session: SessionId,
    item: Item,
    order: Option<u64>,
) -> fleet_store::ItemRow {
    let id = item.id;
    store
        .write(WriteCmd::UpsertItem {
            session,
            item: Item { order, ..item },
        })
        .await
        .unwrap();
    store
        .read(move |c| items::get(c, session, id))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_requested_order_becomes_the_seq_only_when_it_is_above_every_seq_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let session = SessionId::new();
    let first = put_with_order(&store, session, message_item("a"), Some(1_000)).await;
    assert_eq!((first.seq, first.item.order), (1_000, Some(1_000)));
    // Not above what is in use: falls back to the next free number.
    let low = put_with_order(&store, session, message_item("b"), Some(500)).await;
    assert_eq!(low.seq, 1_001);
    let auto = put_with_order(&store, session, message_item("c"), None).await;
    assert_eq!(auto.seq, 1_002);
    let high = put_with_order(&store, session, message_item("d"), Some(5_000)).await;
    assert_eq!(high.seq, 5_000);
    // An update never moves an item, whatever it asks for.
    let again = put_with_order(
        &store,
        session,
        Item {
            id: first.item.id,
            ..message_item("a2")
        },
        Some(9_000),
    )
    .await;
    assert_eq!(again.seq, 1_000);
    assert_eq!(
        store
            .read(move |c| items::max_seq(c, session))
            .await
            .unwrap(),
        5_000
    );
}

#[tokio::test]
async fn item_upsert_keeps_original_seq() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = SessionId::new();
    let mut first = tool_item(ToolStatus::Pending);
    let second = message_item("later");
    store
        .write(WriteCmd::UpsertItem {
            session: s,
            item: first.clone(),
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertItem {
            session: s,
            item: second.clone(),
        })
        .await
        .unwrap();

    // Update the first item after the second appeared.
    first.body = tool_item(ToolStatus::Completed).body;
    store
        .write(WriteCmd::UpsertItem {
            session: s,
            item: first.clone(),
        })
        .await
        .unwrap();

    let page = store
        .read(move |c| items::page(c, s, &Page::default()))
        .await
        .unwrap();
    let order: Vec<_> = page.rows.iter().map(|r| (r.id(), r.seq)).collect();
    assert_eq!(order, vec![(first.id, 1), (second.id, 2)]);
    assert!(page.rows[0].item.created_at.is_some());
    assert_eq!(
        page.rows[0].item,
        Item {
            order: Some(1),
            created_at: page.rows[0].item.created_at,
            ..first.clone()
        },
        "content was updated"
    );

    // A new item continues the sequence.
    let third = message_item("third");
    store
        .write(WriteCmd::UpsertItem {
            session: s,
            item: third.clone(),
        })
        .await
        .unwrap();
    let tid = third.id;
    let got = store
        .read(move |c| items::get(c, s, tid))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.seq, 3);
}

#[tokio::test]
async fn transcript_paging_is_ordered_and_continuous() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (s, other) = (SessionId::new(), SessionId::new());
    let mut ids = Vec::new();
    for i in 0..95 {
        let item = message_item(&format!("m{i}"));
        ids.push(item.id);
        store
            .write_nowait(WriteCmd::UpsertItem { session: s, item })
            .await
            .unwrap();
        store
            .write_nowait(WriteCmd::UpsertItem {
                session: other,
                item: message_item("x"),
            })
            .await
            .unwrap();
    }
    store.flush().await.unwrap();

    let mut seen = Vec::new();
    let mut page = Page::first(30);
    let mut sizes = Vec::new();
    loop {
        let p = page.clone();
        let got = store.read(move |c| items::page(c, s, &p)).await.unwrap();
        sizes.push(got.rows.len());
        seen.extend(got.rows.iter().map(|r| (r.seq, r.id())));
        match got.next {
            Some(next) => page = Page::after(next, 30),
            None => break,
        }
    }
    assert_eq!(sizes, vec![30, 30, 30, 5]);
    assert_eq!(seen.iter().map(|(_, id)| *id).collect::<Vec<_>>(), ids);
    assert!(
        seen.windows(2).all(|w| w[0].0 + 1 == w[1].0),
        "dense, increasing seq"
    );

    // Tail-follow: a cursor built from the last seq sees only newer items.
    let late = message_item("late");
    store
        .write(WriteCmd::UpsertItem {
            session: s,
            item: late.clone(),
        })
        .await
        .unwrap();
    let after = Page::after(Cursor::from_seq(seen.last().unwrap().0), 100);
    let got = store
        .read(move |c| items::page(c, s, &after))
        .await
        .unwrap();
    assert_eq!(
        got.rows.iter().map(ItemRow::id).collect::<Vec<_>>(),
        vec![late.id]
    );
    assert!(got.next.is_none());
}

#[tokio::test]
async fn malformed_cursor_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let err = store
        .read(|c| {
            items::page(
                c,
                SessionId::new(),
                &Page::after(Cursor::from_token("zzz"), 10),
            )
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::BadCursor), "{err:?}");
    let err = store
        .read(|c| projects::list(c, &Page::after(Cursor::from_token("xyz"), 10)))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::BadCursor), "{err:?}");
}

// ---- batching semantics ------------------------------------------------------

#[tokio::test]
async fn failing_command_does_not_poison_siblings() {
    let dir = tempfile::tempdir().unwrap();
    // Wide batches make it likely that siblings share a transaction.
    let store = open(&dir);
    let p = project("alpha");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let w = worktree(p.id);
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();

    for _ in 0..50 {
        let good_a = project("good-a");
        let good_b = project("good-b");
        let mut bad = worktree(p.id);
        bad.slug = w.slug.clone(); // violates UNIQUE(project_id, slug)
        let (ra, rbad, rb, rmulti) = tokio::join!(
            store.write(WriteCmd::UpsertProject(good_a.clone())),
            store.write(WriteCmd::UpsertWorktree(bad)),
            store.write(WriteCmd::UpsertProject(good_b.clone())),
            // A multi-statement command that fails midway rolls back by itself.
            store.write(WriteCmd::Batch(vec![
                WriteCmd::UpsertProject(project("rolled-back")),
                WriteCmd::UpsertWorktree({
                    let mut b = worktree(p.id);
                    b.slug = w.slug.clone();
                    b
                }),
            ])),
        );
        ra.unwrap();
        rb.unwrap();
        assert!(matches!(rbad, Err(StoreError::Constraint(_))), "{rbad:?}");
        assert!(
            matches!(rmulti, Err(StoreError::Constraint(_))),
            "{rmulti:?}"
        );
    }
    let n: i64 = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM projects", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(
        n,
        1 + 100,
        "good siblings committed; rolled-back batches left nothing"
    );
    assert_eq!(store.stats().failed_ops, 100);
}

#[tokio::test]
async fn batch_is_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    let w = worktree(p.id);
    let mut dup = worktree(p.id);
    dup.slug = w.slug.clone();

    let err = store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertProject(p.clone()),
            WriteCmd::UpsertWorktree(w.clone()),
            WriteCmd::UpsertWorktree(dup),
        ]))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Constraint(_)), "{err:?}");
    let pid = p.id;
    assert!(
        store
            .read(move |c| projects::get(c, pid))
            .await
            .unwrap()
            .is_none()
    );

    let out = store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertProject(p.clone()),
            WriteCmd::Batch(vec![WriteCmd::UpsertWorktree(w.clone())]),
            WriteCmd::PutKv {
                key: "a".into(),
                value: vec![],
            },
        ]))
        .await
        .unwrap();
    assert_eq!(out.rows, 3);
    let wid = w.id;
    assert!(
        store
            .read(move |c| worktrees::get(c, wid))
            .await
            .unwrap()
            .is_some()
    );
}

// ---- open / migrate ----------------------------------------------------------

#[cfg(any(unix, windows))]
fn older_database_with_main_and_wal_rows(path: &std::path::Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0001_init.sql"))
        .unwrap();
    conn.execute_batch(
        "PRAGMA user_version=1;
         PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         CREATE TABLE alias_sentinel(value TEXT);
         INSERT INTO alias_sentinel VALUES('main');
         PRAGMA wal_checkpoint(TRUNCATE);
         INSERT INTO alias_sentinel VALUES('wal');",
    )
    .unwrap();
    conn
}

#[cfg(unix)]
#[test]
fn database_leaf_aliases_refuse_both_homes_before_migration_or_backup_changes() {
    for kind in ["directory", "fifo", "socket", "symlink", "hardlink"] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        let conn = older_database_with_main_and_wal_rows(&source);
        let homes = [dir.path().join("home-a"), dir.path().join("home-b")];
        let mut listeners = Vec::new();
        for home in &homes {
            std::fs::create_dir(home).unwrap();
            let alias = home.join("fleet.db");
            match kind {
                "directory" => std::fs::create_dir(alias).unwrap(),
                "fifo" => assert!(
                    std::process::Command::new("mkfifo")
                        .arg("-m")
                        .arg("600")
                        .arg(&alias)
                        .status()
                        .unwrap()
                        .success()
                ),
                "socket" => {
                    listeners.push(std::os::unix::net::UnixListener::bind(alias).unwrap());
                }
                "symlink" => std::os::unix::fs::symlink(&source, alias).unwrap(),
                "hardlink" => std::fs::hard_link(&source, alias).unwrap(),
                _ => unreachable!("unknown database-leaf fixture"),
            }
        }
        let before: Vec<_> = ["", "-wal", "-shm"]
            .map(|suffix| dir.path().join(format!("source.db{suffix}")))
            .into_iter()
            .map(|path| {
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
        for home in &homes {
            let alias = home.join("fleet.db");
            assert!(matches!(
                Store::open_read_only(&alias),
                Err(StoreError::Io(error)) if error.kind() == std::io::ErrorKind::InvalidInput
            ));
            let error = Store::open(&alias, StoreConfig::default()).unwrap_err();
            let StoreError::Io(error) = error else {
                panic!("expected {kind} refusal for {}: {error}", alias.display());
            };
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{kind}");
            let message = error.to_string();
            assert!(message.contains(&alias.display().to_string()), "{message}");
            assert!(
                message.contains("stop"),
                "missing offline remedy: {message}"
            );
            let entries: Vec<_> = std::fs::read_dir(home)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            assert_eq!(entries, [std::ffi::OsString::from("fleet.db")]);
        }
        for (path, bytes) in &before {
            assert_eq!(std::fs::read(path).unwrap(), *bytes, "{}", path.display());
        }
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1, "aliased source must not migrate");
        let count: i64 = conn
            .query_row("SELECT count(*) FROM alias_sentinel", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2, "main and WAL rows survive refusal");
        let mut entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            [
                "home-a",
                "home-b",
                "source.db",
                "source.db-shm",
                "source.db-wal"
            ]
            .map(std::ffi::OsString::from),
            "no backup or ownership registry may be created at the source"
        );
    }
}

#[cfg(unix)]
#[test]
fn unsafe_store_open_locks_refuse_without_touching_foreign_files_or_database() {
    use std::os::unix::fs::MetadataExt as _;

    for kind in ["symlink", "fifo", "hardlink", "directory"] {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        let conn = older_database_with_main_and_wal_rows(&path);
        let foreign = dir.path().join("foreign-lock-sentinel");
        std::fs::write(&foreign, b"foreign lock sentinel").unwrap();
        let lock = dir.path().join("fleet.db.open-lock");
        match kind {
            "symlink" => std::os::unix::fs::symlink(&foreign, &lock).unwrap(),
            "fifo" => assert!(
                std::process::Command::new("mkfifo")
                    .arg("-m")
                    .arg("600")
                    .arg(&lock)
                    .status()
                    .unwrap()
                    .success()
            ),
            "hardlink" => std::fs::hard_link(&foreign, &lock).unwrap(),
            "directory" => std::fs::create_dir(&lock).unwrap(),
            _ => unreachable!("unknown store-open-lock fixture"),
        }
        let before_lock = std::fs::symlink_metadata(&lock).unwrap();
        let before: Vec<_> = ["", "-wal", "-shm"]
            .map(|suffix| dir.path().join(format!("fleet.db{suffix}")))
            .into_iter()
            .map(|path| {
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
        let before_names: std::collections::BTreeSet<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        let (done, wait) = std::sync::mpsc::sync_channel(1);
        let opener = std::thread::spawn(move || {
            done.send(Store::open(path, StoreConfig::default()).map(drop))
                .unwrap();
        });
        let result = wait
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unsafe store-open lock must refuse without blocking");
        opener.join().unwrap();
        let error = result.unwrap_err();
        assert!(matches!(error, StoreError::Io(_)), "{kind}: {error}");
        let message = error.to_string();
        assert!(message.contains(&lock.display().to_string()), "{message}");
        assert!(
            message.contains("stop"),
            "missing offline remedy: {message}"
        );
        let after_lock = std::fs::symlink_metadata(&lock).unwrap();
        assert_eq!(
            (
                after_lock.dev(),
                after_lock.ino(),
                after_lock.mode(),
                after_lock.nlink()
            ),
            (
                before_lock.dev(),
                before_lock.ino(),
                before_lock.mode(),
                before_lock.nlink()
            ),
            "foreign {kind} lock must remain untouched"
        );
        assert_eq!(std::fs::read(foreign).unwrap(), b"foreign lock sentinel");
        for (path, bytes) in &before {
            assert_eq!(std::fs::read(path).unwrap(), *bytes, "{}", path.display());
        }
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1, "unsafe lock must not authorize migration");
        let after_names: std::collections::BTreeSet<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            after_names, before_names,
            "no backup or registry allocation"
        );
    }
}

#[cfg(unix)]
#[test]
fn parent_directory_aliases_serialize_fresh_opens_and_label_one_older_snapshot() {
    for older in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let alias = dir.path().join("home-alias");
        std::os::unix::fs::symlink(&home, &alias).unwrap();
        let path = home.join("fleet.db");
        let _source = older.then(|| older_database_with_main_and_wal_rows(&path));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
        let threads: Vec<_> = (0..6)
            .map(|index| {
                let path = if index % 2 == 0 { &home } else { &alias }.join("fleet.db");
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    Store::open(
                        path,
                        StoreConfig {
                            wal_presize_bytes: 0,
                            ..StoreConfig::default()
                        },
                    )
                    .map(drop)
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap().unwrap();
        }
        let conn = rusqlite::Connection::open(&path).unwrap();
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, fleet_store::SCHEMA_VERSION);
        let namespace = home.join("fleet.db.fleet-backup-state");
        let registry_path = namespace.join("registry.json");
        let snapshots: Vec<_> = if registry_path.exists() {
            let registry: serde_json::Value =
                serde_json::from_slice(&std::fs::read(registry_path).unwrap()).unwrap();
            assert_eq!(registry["format"], 2);
            registry["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    assert_eq!(entry["phase"], "complete");
                    (
                        entry["version"].as_u64().unwrap(),
                        namespace.join(entry["destination"].as_str().unwrap()),
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        assert_eq!(snapshots.len(), usize::from(older));
        if older {
            assert_eq!(snapshots[0].0, 1, "registered source version is correct");
            let snapshot = rusqlite::Connection::open(&snapshots[0].1).unwrap();
            let version: u32 = snapshot
                .pragma_query_value(None, "user_version", |row| row.get(0))
                .unwrap();
            assert_eq!(version, 1, "snapshot label must match its actual schema");
            let count: i64 = snapshot
                .query_row("SELECT count(*) FROM alias_sentinel", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 2, "snapshot includes committed WAL rows");
        }
    }
}

#[cfg(windows)]
#[test]
fn win_database_and_sidecar_aliases_refuse_before_changes() {
    let read_db_set = |base: &std::path::Path, prefix: &str| -> Vec<_> {
        ["", "-wal", "-shm"]
            .into_iter()
            .map(|s| {
                let p = base.join(format!("{prefix}{s}"));
                let bytes = std::fs::read(&p).unwrap();
                (p, bytes)
            })
            .collect()
    };
    for kind in ["directory", "hardlink", "symlink", "dir_symlink"] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        let conn = older_database_with_main_and_wal_rows(&source);
        let target_dir = dir.path().join("target-dir");
        std::fs::create_dir(&target_dir).unwrap();
        let homes = [dir.path().join("home-a"), dir.path().join("home-b")];
        let mut skipped = false;
        for home in &homes {
            std::fs::create_dir(home).unwrap();
            let alias = home.join("fleet.db");
            let res = match kind {
                "directory" => std::fs::create_dir(&alias),
                "hardlink" => std::fs::hard_link(&source, &alias),
                "symlink" => std::os::windows::fs::symlink_file(&source, &alias),
                "dir_symlink" => std::os::windows::fs::symlink_dir(&target_dir, &alias),
                _ => unreachable!("unknown database-leaf fixture"),
            };
            if let Err(error) = res {
                assert_eq!(error.raw_os_error(), Some(1314), "{kind}: {error}");
                skipped = true;
                break;
            }
        }
        if skipped {
            continue;
        }
        let before = read_db_set(dir.path(), "source.db");
        for home in &homes {
            let alias = home.join("fleet.db");
            assert!(matches!(
                Store::open_read_only(&alias),
                Err(StoreError::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput
            ));
            let StoreError::Io(err) = Store::open(&alias, StoreConfig::default()).unwrap_err()
            else {
                panic!("expected {kind} refusal for {}", alias.display());
            };
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{kind}");
            let msg = err.to_string();
            let canon = std::fs::canonicalize(home).unwrap().join("fleet.db");
            assert!(
                msg.contains(&canon.display().to_string()) && msg.contains("stop"),
                "{msg}"
            );
            let entries: Vec<_> = std::fs::read_dir(home)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(entries, [std::ffi::OsString::from("fleet.db")]);
        }
        for (path, bytes) in &before {
            assert_eq!(std::fs::read(path).unwrap(), *bytes, "{}", path.display());
        }
        let ver: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        let cnt: i64 = conn
            .query_row("SELECT count(*) FROM alias_sentinel", [], |r| r.get(0))
            .unwrap();
        assert_eq!((ver, cnt), (1, 2));
    }

    for suffix in ["-wal", "-shm"] {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        let foreign = dir.path().join("foreign-sidecar");
        std::fs::write(&foreign, b"sidecar sentinel").unwrap();
        std::fs::hard_link(&foreign, dir.path().join(format!("fleet.db{suffix}"))).unwrap();
        let StoreError::Io(err) = Store::open(&path, StoreConfig::default()).unwrap_err() else {
            panic!("expected {suffix} hardlink refusal");
        };
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{suffix}");
        assert_eq!(std::fs::read(&foreign).unwrap(), b"sidecar sentinel");
        assert!(!path.exists());
    }
}

#[cfg(windows)]
#[test]
fn win_foreign_store_open_locks_refuse_without_touching_foreign_files_or_database() {
    for kind in ["hardlink", "directory", "symlink"] {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        let conn = older_database_with_main_and_wal_rows(&path);
        let foreign = dir.path().join("foreign-lock-sentinel");
        std::fs::write(&foreign, b"foreign lock sentinel").unwrap();
        let lock = dir.path().join("fleet.db.open-lock");
        let res = match kind {
            "hardlink" => std::fs::hard_link(&foreign, &lock),
            "directory" => std::fs::create_dir(&lock),
            "symlink" => std::os::windows::fs::symlink_file(&foreign, &lock),
            _ => unreachable!("unknown store-open-lock kind"),
        };
        if let Err(error) = res {
            assert_eq!(error.raw_os_error(), Some(1314), "{kind}: {error}");
            continue;
        }
        let before: Vec<_> = ["", "-wal", "-shm"]
            .into_iter()
            .map(|s| {
                let p = dir.path().join(format!("fleet.db{s}"));
                let bytes = std::fs::read(&p).unwrap();
                (p, bytes)
            })
            .collect();
        let before_names: std::collections::BTreeSet<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        let (done, wait) = std::sync::mpsc::sync_channel(1);
        let open_path = path.clone();
        let opener = std::thread::spawn(move || {
            done.send(Store::open(open_path, StoreConfig::default()).map(drop))
                .unwrap();
        });
        let result = wait
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("foreign store-open lock must refuse without blocking");
        opener.join().unwrap();
        let error = result.unwrap_err();
        assert!(matches!(error, StoreError::Io(_)), "{kind}: {error}");
        let msg = error.to_string();
        let expected_lock = std::fs::canonicalize(dir.path())
            .unwrap()
            .join("fleet.db.open-lock");
        assert!(
            msg.contains(&expected_lock.display().to_string()) && msg.contains("stop"),
            "{msg}"
        );
        assert_eq!(std::fs::read(&foreign).unwrap(), b"foreign lock sentinel");
        for (p, bytes) in &before {
            assert_eq!(std::fs::read(p).unwrap(), *bytes, "{}", p.display());
        }
        let ver: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(ver, 1);
        let after_names: std::collections::BTreeSet<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(after_names, before_names);
    }
}

#[cfg(windows)]
#[tokio::test]
async fn win_inherited_open_and_writer_locks_upgrade_in_place_on_store_open() {
    use fleet_core::{win_fs, win_ipc_acl};

    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("upgraded-store");
    std::fs::create_dir(&store_dir).unwrap();
    let path = store_dir.join("fleet.db");
    let open_lock = store_dir.join("fleet.db.open-lock");
    let writer_lock = store_dir.join("fleet.db.writer-lock");
    std::fs::write(&open_lock, b"").unwrap();
    std::fs::write(&writer_lock, b"").unwrap();

    let probe_id = |p: &std::path::Path| {
        let h = win_fs::open_file_walk_no_follow(
            p,
            win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE,
            win_fs::SHARE_ALL,
        )
        .unwrap();
        let priv_ok = win_ipc_acl::verify_private_handle(&h, false).is_ok();
        let id = win_fs::file_identity(&h).unwrap().stable_id().unwrap();
        (id, priv_ok)
    };
    let (open_before_id, open_before_priv) = probe_id(&open_lock);
    let (writer_before_id, writer_before_priv) = probe_id(&writer_lock);
    assert!(!open_before_priv, "open lock starts with inherited DACL");
    assert!(
        !writer_before_priv,
        "writer lock starts with inherited DACL"
    );

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (open_after_id, open_after_priv) = probe_id(&open_lock);
    assert_eq!(open_after_id, open_before_id);
    assert!(open_after_priv, "open lock upgraded in place");
    store.close().await.unwrap();

    let (broker_store, issuer) =
        Store::open_with_broker_reservations(&path, &StoreConfig::default()).unwrap();
    let (writer_after_id, writer_after_priv) = probe_id(&writer_lock);
    assert_eq!(writer_after_id, writer_before_id);
    assert!(writer_after_priv, "writer lock upgraded in place");
    assert!(matches!(
        Store::open_with_broker_reservations(&path, &StoreConfig::default()),
        Err(StoreError::Refused(_))
    ));
    assert!(
        win_ipc_acl::verify_private_handle(
            &win_fs::open_dir_walk_no_follow(&store_dir).unwrap(),
            true
        )
        .is_err(),
        "parent store directory keeps its inherited DACL"
    );
    drop(issuer);
    broker_store.close().await.unwrap();

    // Multi-link writer lock is still refused without touching the foreign file.
    let foreign = store_dir.join("foreign-writer");
    std::fs::write(&foreign, b"foreign").unwrap();
    std::fs::remove_file(&writer_lock).unwrap();
    std::fs::hard_link(&foreign, &writer_lock).unwrap();
    assert!(matches!(
        Store::open_with_broker_reservations(&path, &StoreConfig::default()),
        Err(StoreError::Io(_))
    ));
    assert_eq!(std::fs::read(&foreign).unwrap(), b"foreign");

    // Concurrent store opens over an existing inherited open lock all succeed cleanly.
    let concurrent_dir = dir.path().join("concurrent-upgraded-store");
    std::fs::create_dir(&concurrent_dir).unwrap();
    let concurrent_db = concurrent_dir.join("fleet.db");
    let concurrent_lock = concurrent_dir.join("fleet.db.open-lock");
    std::fs::write(&concurrent_lock, b"").unwrap();
    let (concurrent_before_id, concurrent_before_priv) = probe_id(&concurrent_lock);
    assert!(
        !concurrent_before_priv,
        "concurrent open lock starts with inherited DACL"
    );
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let db = concurrent_db.clone();
            let b = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                b.wait();
                let cfg = StoreConfig {
                    wal_presize_bytes: 0,
                    ..StoreConfig::default()
                };
                Store::open(db, cfg).map(drop)
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap().unwrap();
    }
    let (concurrent_after_id, concurrent_after_priv) = probe_id(&concurrent_lock);
    assert_eq!(concurrent_after_id, concurrent_before_id);
    assert!(
        concurrent_after_priv,
        "concurrent open lock upgraded in place"
    );
}

#[cfg(windows)]
#[test]
fn win_parent_directory_alias_serializes_fresh_concurrent_opens() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let alias = dir.path().join("home-alias");
    if let Err(error) = std::os::windows::fs::symlink_dir(&home, &alias) {
        assert_eq!(error.raw_os_error(), Some(1314), "{error}");
        return;
    }
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
    let threads: Vec<_> = (0..6)
        .map(|i| {
            let p = if i % 2 == 0 { &home } else { &alias }.join("fleet.db");
            let b = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                b.wait();
                let cfg = StoreConfig {
                    wal_presize_bytes: 0,
                    ..StoreConfig::default()
                };
                Store::open(p, cfg).map(drop)
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap().unwrap();
    }
    let conn = rusqlite::Connection::open(home.join("fleet.db")).unwrap();
    let ver: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(ver, fleet_store::SCHEMA_VERSION);
}

#[tokio::test]
async fn fresh_database_is_wal_at_current_version_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (mode, version, fk): (String, u32, i64) = store
        .read(|c| {
            Ok((
                c.pragma_query_value(None, "journal_mode", |r| r.get(0))?,
                c.pragma_query_value(None, "user_version", |r| r.get(0))?,
                c.pragma_query_value(None, "foreign_keys", |r| r.get(0))?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
    assert_eq!(fk, 1);

    let p = project("persisted");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();

    let reopened = open(&dir);
    let pid = p.id;
    assert_eq!(
        reopened.read(move |c| projects::get(c, pid)).await.unwrap(),
        Some(p)
    );
    assert!(
        !dir.path().join("fleet.db.bak-v1").exists(),
        "no migration, no backup"
    );
}

#[test]
fn read_only_open_does_not_create_a_missing_database() {
    let dir = tempfile::tempdir().unwrap();
    assert!(Store::open_read_only(db_path(&dir)).unwrap().is_none());
    assert!(
        Store::open_read_only(dir.path().join("missing/fleet.db"))
            .unwrap()
            .is_none()
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn read_only_open_refuses_an_older_schema_without_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA user_version = 1;").unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        Store::open_read_only(&path),
        Err(StoreError::SchemaTooOld)
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn read_only_open_reads_current_data_without_changing_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let store = open(&dir);
    store
        .write(WriteCmd::PutKv {
            key: "sample".into(),
            value: vec![1, 2, 3],
        })
        .await
        .unwrap();
    store.close().await.unwrap();
    let before = std::fs::read(&path).unwrap();
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    let conn = Store::open_read_only(&path).unwrap().unwrap();
    assert_eq!(kv::get(&conn, "sample").unwrap(), Some(vec![1, 2, 3]));
    drop(conn);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(
        std::fs::metadata(&path).unwrap().modified().unwrap(),
        modified
    );
}

#[test]
fn newer_schema_is_refused_and_left_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE future (x); PRAGMA user_version = 999;")
            .unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        Store::open_read_only(&path),
        Err(StoreError::SchemaTooNew { found: 999, supported })
            if supported == fleet_store::SCHEMA_VERSION
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let err = Store::open(&path, StoreConfig::default()).unwrap_err();
    assert!(
        matches!(err, StoreError::SchemaTooNew { found: 999, supported }
            if supported == fleet_store::SCHEMA_VERSION),
        "{err:?}"
    );
    let conn = rusqlite::Connection::open(&path).unwrap();
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 999);
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_ne!(mode, "wal", "refusal must not rewrite the file");
}

// ---- concurrency, backpressure, shutdown --------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_concurrent_writers_are_all_acked_and_present() {
    const TASKS: usize = 64;
    const PER_TASK: usize = 1000;
    const PER_TASK_I64: i64 = 1000;
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);

    let mut handles = Vec::new();
    for t in 0..TASKS {
        let store = store.clone();
        handles.push(tokio::spawn(async move {
            let session = SessionId::new();
            for i in 0..PER_TASK {
                let item = message_item(&format!("t{t} i{i}"));
                // Alternate acked and fire-and-forget submissions.
                if t % 2 == 0 {
                    store
                        .write(WriteCmd::UpsertItem { session, item })
                        .await
                        .unwrap();
                } else {
                    store
                        .write_nowait(WriteCmd::UpsertItem { session, item })
                        .await
                        .unwrap();
                }
            }
            session
        }));
    }
    let mut sessions = Vec::new();
    for h in handles {
        sessions.push(h.await.unwrap());
    }
    store.flush().await.unwrap();

    for s in sessions {
        let (count, max_seq): (i64, i64) = store
            .read(move |c| {
                Ok(c.query_row(
                    "SELECT count(*), max(seq) FROM items WHERE session_id = ?1",
                    [&s.as_bytes()[..]],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .await
            .unwrap();
        assert_eq!((count, max_seq), (PER_TASK_I64, PER_TASK_I64));
    }
    let stats = store.stats();
    assert_eq!(
        stats.ops,
        (TASKS * PER_TASK) as u64 + 1,
        "+1 for the flush barrier"
    );
    assert_eq!(stats.failed_ops, 0);
    assert!(
        stats.max_batch_size > 1,
        "group commit should have batched: {stats:?}"
    );
    assert!(stats.batches < stats.ops);
}

#[tokio::test]
async fn try_write_nowait_applies_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(
        &dir,
        StoreConfig {
            queue_capacity: 2,
            ..StoreConfig::default()
        },
    );
    let s = SessionId::new();
    let mut accepted = 0u64;
    let mut saw_full = false;
    for _ in 0..200_000 {
        match store.try_write_nowait(WriteCmd::UpsertItem {
            session: s,
            item: message_item("x"),
        }) {
            Ok(()) => accepted += 1,
            Err(StoreError::Full) => {
                saw_full = true;
                break;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(saw_full, "a 2-slot queue must push back");
    store.flush().await.unwrap();
    let n: i64 = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM items", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(
        u64::try_from(n).unwrap(),
        accepted,
        "every accepted write landed; the rejected one did not"
    );
}

#[tokio::test]
async fn close_drains_pending_writes_and_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = SessionId::new();
    for i in 0..5000 {
        store
            .write_nowait(WriteCmd::UpsertItem {
                session: s,
                item: message_item(&format!("{i}")),
            })
            .await
            .unwrap();
    }
    let other = store.clone();
    store.close().await.unwrap(); // no flush: close itself must drain
    let err = other
        .write(WriteCmd::DeleteKv("x".into()))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Closed), "{err:?}");
    drop(other);

    let wal = dir.path().join("fleet.db-wal");
    assert!(
        !wal.exists() || std::fs::metadata(&wal).unwrap().len() == 0,
        "WAL must be truncated at shutdown"
    );
    let reopened = open(&dir);
    let n: i64 = reopened
        .read(|c| Ok(c.query_row("SELECT count(*) FROM items", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(n, 5000);
}

#[tokio::test]
async fn dropping_last_clone_drains_pending_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for i in 0..2000 {
        store
            .write_nowait(WriteCmd::PutKv {
                key: format!("k{i}"),
                value: vec![0; 8],
            })
            .await
            .unwrap();
    }
    // Dropping joins the writer thread, so keep it off the async worker.
    tokio::task::spawn_blocking(move || drop(store))
        .await
        .unwrap();

    let reopened = open(&dir);
    let n: i64 = reopened
        .read(|c| Ok(c.query_row("SELECT count(*) FROM kv", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(n, 2000);
}

#[test]
fn read_blocking_and_stats() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(store.write(WriteCmd::PutKv {
        key: "a".into(),
        value: vec![7],
    }))
    .unwrap();
    assert_eq!(
        store.read_blocking(|c| kv::get(c, "a")).unwrap(),
        Some(vec![7])
    );
    let stats = store.stats();
    assert_eq!((stats.batches, stats.ops, stats.last_batch_size), (1, 1, 1));
    assert_eq!(stats.queue_capacity, 4096);
    drop(rt);
    drop(store);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_run_concurrently_with_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(
        &dir,
        StoreConfig {
            read_pool_size: 2,
            ..StoreConfig::default()
        },
    );
    let s = SessionId::new();
    let writer = {
        let store = store.clone();
        tokio::spawn(async move {
            for i in 0..2000 {
                store
                    .write_nowait(WriteCmd::UpsertItem {
                        session: s,
                        item: message_item(&format!("{i}")),
                    })
                    .await
                    .unwrap();
            }
            store.flush().await.unwrap();
        })
    };
    let mut readers = Vec::new();
    for _ in 0..16 {
        let store = store.clone();
        readers.push(tokio::spawn(async move {
            for _ in 0..20 {
                let page = store
                    .read(move |c| items::page(c, s, &Page::first(50)))
                    .await
                    .unwrap();
                // Whatever snapshot we see is a dense prefix.
                for (i, row) in page.rows.iter().enumerate() {
                    assert_eq!(row.seq, i as u64 + 1);
                }
            }
        }));
    }
    writer.await.unwrap();
    for r in readers {
        r.await.unwrap();
    }
}

#[test]
fn concurrent_opens_of_a_fresh_database_all_succeed() {
    for _ in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
        let threads: Vec<_> = (0..6)
            .map(|_| {
                let (path, barrier) = (path.clone(), std::sync::Arc::clone(&barrier));
                std::thread::spawn(move || {
                    barrier.wait();
                    Store::open(&path, StoreConfig::default()).map(drop)
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap().unwrap();
        }
        let conn = rusqlite::Connection::open(&path).unwrap();
        let v: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(v, fleet_store::SCHEMA_VERSION);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_checkpointer_keeps_data_and_close_empties_wal() {
    use std::time::Duration;

    // Keep checkpoints hot and repeat both shutdown paths: signaling stop is
    // not enough if a pass already owns SQLite's checkpoint lock.
    for explicit_close in [true, false] {
        for attempt in 0..16 {
            let dir = tempfile::tempdir().unwrap();
            let store = open_with(
                &dir,
                StoreConfig {
                    wal_checkpoint_interval: Duration::ZERO,
                    wal_checkpoint_idle_interval: Duration::ZERO,
                    wal_restart_pages: 1,
                    wal_restart_after_intervals: 1,
                    ..StoreConfig::default()
                },
            );
            for i in 0..200_u8 {
                store
                    .write_nowait(WriteCmd::PutKv {
                        key: format!("k{i}"),
                        value: vec![i; 512],
                    })
                    .await
                    .unwrap();
            }
            store.flush().await.unwrap();
            await_restart_after(&store, 0).await;
            // Keep a read-only connection open so SQLite's last-connection
            // cleanup cannot conceal a missed final checkpoint.
            let reader = rusqlite::Connection::open_with_flags(
                db_path(&dir),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            assert_eq!(kv::get(&reader, "k199").unwrap(), Some(vec![199; 512]));
            if explicit_close {
                store.close().await.unwrap();
            } else {
                tokio::task::spawn_blocking(move || drop(store))
                    .await
                    .unwrap();
            }
            let wal = dir.path().join("fleet.db-wal");
            let len = std::fs::metadata(wal).map_or(0, |m| m.len());
            assert_eq!(len, 0, "explicit_close={explicit_close}, attempt={attempt}");
            // The main file alone must hold every acknowledged write.
            let copy = dir.path().join("checkpointed.db");
            std::fs::copy(db_path(&dir), &copy).unwrap();
            let checkpointed = rusqlite::Connection::open(copy).unwrap();
            for i in 0..200_u8 {
                assert_eq!(
                    kv::get(&checkpointed, &format!("k{i}")).unwrap(),
                    Some(vec![i; 512])
                );
            }
        }
    }
}

struct WriterRun {
    written: u32,
    failures: Vec<String>,
    slowest: std::time::Duration,
    elapsed: std::time::Duration,
}

async fn write_kv_for(store: &Store, run: std::time::Duration, key_prefix: &str) -> WriterRun {
    use std::time::Instant;

    let started = Instant::now();
    let mut failures = Vec::new();
    let mut slowest = std::time::Duration::ZERO;
    let mut written = 0_u32;
    while started.elapsed() < run {
        let at = Instant::now();
        let result = store
            .write(WriteCmd::PutKv {
                key: format!("{key_prefix}{}", written % 64),
                value: vec![7; 200],
            })
            .await;
        slowest = slowest.max(at.elapsed());
        match result {
            Ok(_) => written += 1,
            Err(err) => failures.push(err.to_string()),
        }
        tokio::time::sleep(std::time::Duration::from_micros(500)).await;
    }

    WriterRun {
        written,
        failures,
        slowest,
        elapsed: started.elapsed(),
    }
}

/// Gate 6 review, SHOULD-FIX 1: a read that pins a snapshot for much longer than
/// the busy timeout, while the writer commits without pause. The checkpointer's
/// `RESTART` cannot finish while the reader lives, and it holds the write lock
/// while it waits. The writer must not fail a batch, wait for a busy timeout, or
/// lose more than 35% of its progress against a same-process control run.
///
/// The timings are the production ones divided by ten (busy timeout 500 ms
/// instead of 5 s, checkpoint every 25 ms instead of 250 ms), and the reads
/// last three times the busy timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_held_reader_neither_fails_nor_stalls_the_writer() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let config = StoreConfig {
        busy_timeout: Duration::from_millis(500),
        wal_presize_bytes: 0,
        wal_checkpoint_interval: Duration::from_millis(25),
        wal_checkpoint_idle_interval: Duration::from_millis(25),
        wal_restart_pages: 1,
        wal_restart_wait: Duration::from_millis(5),
        wal_restart_after_intervals: 3,
        wal_restart_long_wait: Duration::from_millis(100),
        ..StoreConfig::default()
    };
    let store = open_with(&dir, config.clone());
    let control_dir = tempfile::tempdir().unwrap();
    let control = open_with(&control_dir, config);

    // Measure normal writer progress in the same process and time window.
    // This controls for CPU scheduling and system load.
    let run = Duration::from_millis(3500);
    let hold = Duration::from_millis(1500);
    let readers: Vec<_> = [100_u64, 1800]
        .into_iter()
        .map(|start_ms| {
            let store = store.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(start_ms));
                store
                    .read_blocking(|c| {
                        // A read transaction pins the log from its first read.
                        c.execute_batch("BEGIN")?;
                        c.query_row("SELECT count(*) FROM kv", [], |r| r.get::<_, i64>(0))?;
                        std::thread::sleep(hold);
                        c.execute_batch("COMMIT")?;
                        Ok(())
                    })
                    .unwrap();
            })
        })
        .collect();

    let control_store = control.clone();
    let control_task =
        tokio::spawn(async move { write_kv_for(&control_store, run, "control-").await });
    let reader_run = write_kv_for(&store, run, "reader-").await;
    for reader in readers {
        reader.join().unwrap();
    }
    let control_run = control_task.await.unwrap();

    let stats = store.stats();
    assert!(
        control_run.written > 0,
        "the control writer made no progress"
    );
    assert!(
        control_run.failures.is_empty(),
        "control writes failed: {:?}",
        control_run.failures
    );
    assert!(
        reader_run.failures.is_empty(),
        "writes failed: {:?}",
        reader_run.failures
    );
    assert_eq!(stats.failed_ops, 0);
    assert!(
        reader_run.written > 200,
        "the writer made progress: {} writes",
        reader_run.written
    );
    let control_equivalent = f64::from(control_run.written) * reader_run.elapsed.as_secs_f64()
        / control_run.elapsed.as_secs_f64();
    let progress = f64::from(reader_run.written) / control_equivalent;
    // Preserve the original 35% stall budget as a relative loss in commits.
    assert!(
        progress >= 0.65,
        "the writer committed {} writes while readers were held ({:.0}% of \
         {:.0} control-equivalent writes; {:?} in BEGIN of {:?}, slowest write {:?}, \
         {} slow batches)",
        reader_run.written,
        progress * 100.0,
        control_equivalent,
        Duration::from_micros(stats.begin_micros),
        reader_run.elapsed,
        reader_run.slowest,
        stats.slow_batches
    );
    assert!(
        reader_run.slowest < Duration::from_millis(500),
        "a write waited {:?}, the busy timeout is 500 ms",
        reader_run.slowest
    );
}

/// Gate 6 review, SHOULD-FIX 1: `BEGIN IMMEDIATE` that times out must not drop
/// the fire-and-forget writes of its batch (a streaming item's final version
/// is one: nobody waits for it, a failure is only logged).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_lock_held_past_the_busy_timeout_does_not_lose_queued_writes() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let store = open_with(
        &dir,
        StoreConfig {
            busy_timeout: Duration::from_millis(150),
            wal_checkpoint_interval: Duration::from_secs(3600),
            wal_checkpoint_idle_interval: Duration::from_secs(3600),
            ..StoreConfig::default()
        },
    );
    // Someone else (a second process, a shell) holds the write lock for more
    // than one busy timeout.
    let other = rusqlite::Connection::open(db_path(&dir)).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    store
        .write_nowait(WriteCmd::PutKv {
            key: "queued".into(),
            value: vec![1; 32],
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    other.execute_batch("ROLLBACK").unwrap();

    store.flush().await.unwrap();
    assert_eq!(
        store.read(|c| kv::get(c, "queued")).await.unwrap(),
        Some(vec![1; 32]),
        "the writer tried again instead of failing the batch"
    );
    assert_eq!(store.stats().failed_ops, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wal_is_presized_when_the_store_opens_and_never_shrunk() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("fleet.db-wal");
    let size = 3 << 20;
    // No checkpointer pass for the length of the test: the files stay as the
    // writes left them.
    let quiet = |presize| StoreConfig {
        wal_presize_bytes: presize,
        wal_checkpoint_interval: Duration::from_secs(3600),
        wal_checkpoint_idle_interval: Duration::from_secs(3600),
        ..StoreConfig::default()
    };
    let store = open_with(&dir, quiet(size));
    store
        .write(WriteCmd::PutKv {
            key: "k".into(),
            value: vec![7; 64],
        })
        .await
        .unwrap();
    assert!(
        std::fs::metadata(&wal).unwrap().len() >= size,
        "the log file is extended up front, and writing into it does not shrink it"
    );
    assert_eq!(
        store.read(|c| kv::get(c, "k")).await.unwrap(),
        Some(vec![7; 64])
    );

    // What a SIGKILL leaves: the database and its pre-sized log (frames, then
    // zeros), without the `-shm` index. Recovery stops at the first frame that
    // does not check out, which is where the zeros begin. (The daemon-level
    // crash drills, `fleetd/tests/drills.rs`, cover a real kill.)
    let crashed = tempfile::tempdir().unwrap();
    for name in ["fleet.db", "fleet.db-wal"] {
        std::fs::copy(dir.path().join(name), crashed.path().join(name)).unwrap();
    }
    assert!(
        std::fs::metadata(crashed.path().join("fleet.db-wal"))
            .unwrap()
            .len()
            >= size
    );
    let recovered = open_with(&crashed, StoreConfig::default());
    assert_eq!(
        recovered.read(|c| kv::get(c, "k")).await.unwrap(),
        Some(vec![7; 64]),
        "a log with bytes past its last frame recovers like any other"
    );

    // A second open of the live database asking for less leaves the log alone:
    // the pre-size only ever grows the file.
    let again = open_with(&dir, quiet(1 << 20));
    assert!(std::fs::metadata(&wal).unwrap().len() >= size);
    assert_eq!(
        again.read(|c| kv::get(c, "k")).await.unwrap(),
        Some(vec![7; 64])
    );
}

/// Waits for a background `RESTART` to complete after `seen` restarts, and
/// returns the new count. The deadline is generous: the checkpointer can be
/// starved on a busy host. A log that is never restarted fails here.
async fn await_restart_after(store: &Store, seen: u64) -> u64 {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let now = store.stats().wal_restarts;
        if now > seen {
            return now;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no RESTART completed in 30 s after {seen}: the log was never started over"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_checkpointer_starts_the_log_over_instead_of_letting_it_grow() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_with(
        &dir,
        StoreConfig {
            wal_presize_bytes: 0,
            wal_checkpoint_interval: std::time::Duration::from_millis(15),
            wal_checkpoint_idle_interval: std::time::Duration::from_millis(15),
            wal_restart_pages: 32,
            ..StoreConfig::default()
        },
    );
    assert_eq!(store.writer_load_permille(), 0, "nothing has been written");
    // Bursts, as a writer that is busy but not saturated sees them. After each
    // one, wait for the checkpointer to complete a RESTART (the log starting
    // over) instead of pausing for a fixed time a loaded host can overrun.
    // Without a restart each burst appends to the log (several MB in all); with
    // one each starts over.
    let value = vec![9_u8; 1024];
    let mut written = 0_u64;
    let mut restarts = store.stats().wal_restarts;
    for burst in 0..12_u32 {
        for i in 0..300_u32 {
            store
                .write_nowait(WriteCmd::PutKv {
                    key: format!("b{burst}-{i}"),
                    value: value.clone(),
                })
                .await
                .unwrap();
            written += value.len() as u64;
        }
        store.flush().await.unwrap();
        restarts = await_restart_after(&store, restarts).await;
    }
    let wal = std::fs::metadata(dir.path().join("fleet.db-wal"))
        .unwrap()
        .len();
    assert!(
        wal < written / 2,
        "the log reached {wal} bytes for {written} bytes written"
    );
    assert_eq!(
        store.read(|c| kv::get(c, "b11-299")).await.unwrap(),
        Some(value),
        "nothing was lost to the restarts"
    );
}

#[tokio::test]
async fn delegation_broker_queries_count_trees_and_find_held_notices() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);

    let mut parked_parent = session();
    parked_parent.state = SessionState::Parked;
    let mut stopped_parent = session();
    stopped_parent.state = SessionState::Stopped;
    let mut hidden_parent = session();
    hidden_parent.state = SessionState::Parked;
    hidden_parent.hidden = true;
    for s in [&parked_parent, &stopped_parent, &hidden_parent] {
        store
            .write(WriteCmd::UpsertSession(s.clone()))
            .await
            .unwrap();
    }

    let put = |parent: SessionId, status: DelegationStatus, notified: bool| {
        let store = store.clone();
        async move {
            let mut d = delegation(parent, SessionId::new(), status);
            d.root = parent;
            d.notified = notified;
            store
                .write(WriteCmd::UpsertDelegation(d.clone()))
                .await
                .unwrap();
            d
        }
    };
    let held = put(parked_parent.id, DelegationStatus::Completed, false).await;
    put(parked_parent.id, DelegationStatus::Completed, true).await;
    let running = put(parked_parent.id, DelegationStatus::Running, true).await;
    let queued = put(parked_parent.id, DelegationStatus::Queued, true).await;
    // Parents that can no longer take a notice are not listed.
    put(stopped_parent.id, DelegationStatus::Failed, false).await;
    put(hidden_parent.id, DelegationStatus::Stopped, false).await;

    let root = parked_parent.id;
    assert_eq!(
        store
            .read(move |c| delegations::count_in_tree(c, root))
            .await
            .unwrap(),
        4
    );
    let held_rows = store
        .read(|c| delegations::held_notices(c, 100))
        .await
        .unwrap();
    assert_eq!(held_rows, vec![(parked_parent.id, held.child)]);
    // Paging: after the last one there is nothing, from the start there is one.
    let after_held = store
        .read(move |c| delegations::held_notices_after(c, Some(held.child), 100))
        .await
        .unwrap();
    assert_eq!(after_held, vec![]);
    let from_start = store
        .read(|c| delegations::held_notices_after(c, None, 1))
        .await
        .unwrap();
    assert_eq!(from_start, vec![(parked_parent.id, held.child)]);
    // A reopened parent pages through its undelivered ones, stopped or not.
    let stopped = stopped_parent.id;
    let mut second = put(stopped, DelegationStatus::Completed, false).await;
    let first_page = store
        .read(move |c| delegations::undelivered_of_after(c, stopped, None, 1))
        .await
        .unwrap();
    assert_eq!(first_page.len(), 1);
    let after = first_page[0].child;
    let rest = store
        .read(move |c| delegations::undelivered_of_after(c, stopped, Some(after), 10))
        .await
        .unwrap();
    assert_eq!(rest.len(), 1, "the other one, once");
    assert_ne!(rest[0].child, after);
    second.notified = true;
    store
        .write(WriteCmd::UpsertDelegation(second))
        .await
        .unwrap();
    let all = store
        .read(move |c| delegations::undelivered_of(c, stopped, 10))
        .await
        .unwrap();
    assert_eq!(all.len(), 1, "a delivered one is not listed");
    let active: Vec<_> = store
        .read(|c| delegations::active(c, 100))
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.child)
        .collect();
    assert_eq!(active, vec![running.child, queued.child]);
}
