#![allow(clippy::unwrap_used, reason = "store contract fixtures")]

use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use fleet_core::Timestamp;
use fleet_core::model::{DelegationPhase, DelegationStatus, MAX_RESULT_HISTORY};

use super::legacy::proof;
use super::*;
use crate::slot_reservation::ReservationIssuer;
use crate::{Store, StoreConfig, WriteCmd};

const WAIT: Duration = Duration::from_secs(10);

struct ReservedInsertGate {
    id: ReservationId,
    validated: tokio::sync::oneshot::Sender<()>,
    proceed: mpsc::Receiver<()>,
}

static RESERVED_INSERT_GATE: parking_lot::Mutex<Option<ReservedInsertGate>> =
    parking_lot::Mutex::new(None);

struct InputClaimGate {
    operation: Uuid,
    admitted: tokio::sync::oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

static INPUT_CLAIM_GATES: parking_lot::Mutex<Vec<InputClaimGate>> =
    parking_lot::Mutex::new(Vec::new());

pub(super) fn pause_input_after_writer_claim(operation: Uuid) {
    let gate = {
        let mut pending = INPUT_CLAIM_GATES.lock();
        pending
            .iter()
            .position(|gate| gate.operation == operation)
            .map(|index| pending.swap_remove(index))
    };
    if let Some(gate) = gate {
        gate.admitted.send(()).unwrap();
        gate.release.recv_timeout(WAIT).unwrap();
    }
}

pub(super) fn pause_reserved_insert(id: ReservationId) {
    let gate = {
        let mut pending = RESERVED_INSERT_GATE.lock();
        if pending.as_ref().is_some_and(|gate| gate.id == id) {
            pending.take()
        } else {
            None
        }
    };
    if let Some(gate) = gate {
        gate.validated.send(()).unwrap();
        gate.proceed.recv_timeout(WAIT).unwrap();
    }
}

fn record(
    parent: SessionId,
    child: SessionId,
    generation: u32,
    status: DelegationStatus,
) -> Delegation {
    let result = DelegationResult {
        unconfirmed_children: Vec::new(),
        generation,
        status,
        item: None,
        excerpt: format!("generation {generation}"),
        reason: None,
        finished_at: Timestamp(i64::from(generation) * 10),
    };
    Delegation {
        parent,
        child,
        generation,
        status,
        root: parent,
        depth: 1,
        description: "synthetic child".into(),
        created_at: Timestamp(1),
        updated_at: result.finished_at,
        project: None,
        tool_item: None,
        reason: None,
        phase: if status.is_terminal() {
            DelegationPhase::Idle
        } else {
            DelegationPhase::Running
        },
        results: if status.is_terminal() {
            vec![result]
        } else {
            Vec::new()
        },
        notified: false,
        waiting_on: None,
        silent: false,
    }
}

fn fixture(path: &Path, version: usize, sessions: &[SessionId]) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    crate::migrate::run(&mut conn, path, &crate::migrate::STEPS[..version]).unwrap();
    for id in sessions {
        insert_session(&conn, *id);
    }
    conn
}

fn insert_session(conn: &Connection, id: SessionId) {
    conn.execute(
        "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at)
         VALUES (?1, ?1, 'fake', 'stopped', '{}', 1, 1)",
        [id.as_bytes().as_slice()],
    )
    .unwrap();
}

fn legacy(conn: &Connection, record: &Delegation) {
    conn.execute(
        crate::delegations::UPSERT_SQL,
        params![
            record.child.as_bytes(),
            record.parent.as_bytes(),
            record.root.as_bytes(),
            crate::ops::delegation_status_tag(record.status),
            record.notified,
            serde_json::to_string(record).unwrap(),
            record.updated_at.as_millis(),
        ],
    )
    .unwrap();
}

async fn write(store: &Store, command: Write) -> Result<()> {
    write_cmd(store, WriteCmd::BrokerDelivery(Box::new(command))).await
}

async fn write_cmd(store: &Store, command: WriteCmd) -> Result<()> {
    tokio::time::timeout(WAIT, store.write(command))
        .await
        .unwrap()
        .map(drop)
}

async fn close(store: Store) {
    tokio::time::timeout(WAIT, store.close())
        .await
        .unwrap()
        .unwrap();
}

fn open(path: &Path) -> Store {
    Store::open(path, StoreConfig::default()).unwrap()
}

fn open_reserved(path: &Path) -> (Store, ReservationIssuer) {
    Store::open_with_broker_reservations(path, &StoreConfig::default()).unwrap()
}

fn acceptance(id: GenerationId) -> Acceptance {
    Acceptance {
        parent: id.parent,
        target: InputTarget {
            turn: TurnId::new(),
            steer: None,
        },
        input: TurnInput::text("synthetic accepted input"),
        reports: vec![id],
    }
}

fn fenced_proof(import: Uuid, record: &Delegation) -> Write {
    Write::RecordFencedSettlement {
        import,
        generation: GenerationId::from(record),
        result: record.result_of(record.generation).unwrap().clone(),
    }
}

fn repair_proof(import: Uuid, record: &Delegation) -> Write {
    Write::RecordRepairProof {
        import,
        generation: GenerationId::from(record),
        result: record.result_of(record.generation).unwrap().clone(),
    }
}

fn retained_history(parent: SessionId, child: SessionId) -> Delegation {
    let end = u32::try_from(MAX_RESULT_HISTORY).unwrap() + 1;
    let mut latest = record(parent, child, end, DelegationStatus::Completed);
    latest.results = (2..=end)
        .map(|generation| {
            record(parent, child, generation, DelegationStatus::Completed)
                .results
                .remove(0)
        })
        .collect();
    latest
}

async fn imported_fixture(
    path: &Path,
    source: &Delegation,
    sessions: &[SessionId],
) -> (Store, Uuid) {
    let conn = fixture(path, 20, sessions);
    legacy(&conn, source);
    drop(conn);
    let store = open(path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(
        &store,
        Write::ImportLegacy {
            import,
            child: source.child,
        },
    )
    .await
    .unwrap();
    (store, import)
}

async fn refused_write(store: &Store, command: Write) {
    let result = write(store, command).await;
    assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
}

async fn assert_missing_child(store: &Store, command: Write) {
    let result = write(store, command).await;
    assert!(
        matches!(&result, Err(StoreError::Refused(message)) if message == "child session does not exist"),
        "{result:?}"
    );
}

fn remove_session_keep_delivery_fixture(path: &Path, child: SessionId) {
    let mut conn = Connection::open(path).unwrap();
    let transaction = conn.transaction().unwrap();
    let trigger: String = transaction
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = 'broker_delivery_session_deleted'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    transaction
        .execute_batch("DROP TRIGGER broker_delivery_session_deleted")
        .unwrap();
    assert_eq!(
        transaction
            .execute(
                "DELETE FROM sessions WHERE id = ?1",
                [child.as_bytes().as_slice()]
            )
            .unwrap(),
        1
    );
    transaction.execute_batch(&trigger).unwrap();
    transaction.commit().unwrap();
}

#[tokio::test]
async fn upgrade_recovers_identifiable_legacy_unread_reports() {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("fleet.db");
    let parent = SessionId::new();
    let waiting_parent = SessionId::new();
    let proven = record(parent, SessionId::new(), 1, DelegationStatus::Completed);
    let stale = record(
        waiting_parent,
        SessionId::new(),
        2,
        DelegationStatus::Running,
    );
    let historical = record(parent, SessionId::new(), 1, DelegationStatus::Completed);
    let ambiguous = record(parent, SessionId::new(), 2, DelegationStatus::Completed);
    let conn = fixture(
        &path,
        20,
        &[
            parent,
            waiting_parent,
            proven.child,
            stale.child,
            historical.child,
            ambiguous.child,
        ],
    );
    assert_eq!(crate::migrate::user_version(&conn).unwrap(), 20);
    let tables: (bool, bool) = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'acp_session_operations'),
                    EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name GLOB 'broker_delivery_*')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        tables,
        (true, false),
        "schema 20 contains ACP lifecycle only"
    );
    let mut stale_with_history = stale.clone();
    stale_with_history.results =
        record(waiting_parent, stale.child, 1, DelegationStatus::Completed).results;
    for row in [
        proven.clone(),
        stale_with_history,
        historical.clone(),
        ambiguous.clone(),
    ] {
        legacy(&conn, &row);
    }
    drop(conn);

    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(crate::migrate::user_version(conn)?, crate::SCHEMA_VERSION);
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'acp_session_operations')",
                [],
                |row| row.get::<_, bool>(0),
            )?);
            assert_eq!(activation(conn)?, Activation::Inactive);
            assert_eq!(
                crate::delegations::active(conn, 10)?,
                vec![{
                    let mut expected = stale.clone();
                    expected.results =
                        record(waiting_parent, stale.child, 1, DelegationStatus::Completed).results;
                    expected
                }]
            );
            Ok(())
        })
        .unwrap();
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    let id = GenerationId::from(&proven);
    write(
        &store,
        Write::ImportLegacy {
            import,
            child: proven.child,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        write(&store, Write::Activate(import)).await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?, []);
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::DeliveryUnknown(UnknownReason::Unproven)
            );
            Ok(())
        })
        .unwrap();
    close(store).await;

    let store = open(&path);
    for child in [stale.child, historical.child, ambiguous.child] {
        write(&store, Write::ImportLegacy { import, child })
            .await
            .unwrap();
    }
    write(
        &store,
        Write::RecordFencedSettlement {
            import,
            generation: id,
            result: proven.results[0].clone(),
        },
    )
    .await
    .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Active(import));
            assert_eq!(active(conn, None, None, 10)?, []);
            assert_eq!(active(conn, Some(waiting_parent), None, 10)?, []);
            assert_eq!(count_active_children(conn, waiting_parent)?, 0);
            assert_eq!(
                unread(conn, parent, None, 10)?
                    .iter()
                    .map(|g| GenerationId::from(&g.record))
                    .collect::<Vec<_>>(),
                [id]
            );
            assert_eq!(unread(conn, waiting_parent, None, 10)?, []);
            for row in [&stale, &historical, &ambiguous] {
                assert_eq!(
                    generation(conn, GenerationId::from(row))?.unwrap().state,
                    GenerationState::DeliveryUnknown(UnknownReason::Unproven)
                );
            }
            let older = generation(
                conn,
                GenerationId {
                    generation: 1,
                    ..GenerationId::from(&stale)
                },
            )?
            .unwrap();
            assert_eq!(
                (older.state, older.report),
                (
                    GenerationState::DeliveryUnknown(UnknownReason::Unproven),
                    false
                )
            );
            assert!(
                older
                    .record
                    .results
                    .iter()
                    .any(|result| result.generation == 1)
            );
            assert!(crate::delegations::get(conn, stale.child)?.is_some());
            Ok(())
        })
        .unwrap();

    write(
        &store,
        Write::Start(record(parent, proven.child, 2, DelegationStatus::Running)),
    )
    .await
    .unwrap();
    let operation = Uuid::now_v7();
    let accepted = acceptance(id);
    write(
        &store,
        Write::Accept {
            operation,
            acceptance: accepted.clone(),
        },
    )
    .await
    .unwrap();
    close(store).await;
    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, operation)?, Some(accepted));
            assert_eq!(generation(conn, id)?.unwrap().accepted_by, Some(operation));
            assert_eq!(unread(conn, parent, None, 10)?, []);
            assert_eq!(count_active_children(conn, parent)?, 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

async fn cutover_report(store: &Store, parent: SessionId, child: SessionId) -> GenerationId {
    write(
        store,
        Write::Start(record(parent, child, 1, DelegationStatus::Running)),
    )
    .await
    .unwrap();
    let terminal = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&terminal);
    write(
        store,
        Write::Settle {
            operation: Uuid::now_v7(),
            record: terminal,
            report: true,
        },
    )
    .await
    .unwrap();
    id
}

#[tokio::test]
async fn cutover_refuses_unowned_acceptance_after_owner_activation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child) = (SessionId::new(), SessionId::new());
    drop(fixture(&path, 28, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let report = cutover_report(&store, parent, child).await;
    let operation = Uuid::now_v7();
    let result = write(
        &store,
        Write::Accept {
            operation,
            acceptance: acceptance(report),
        },
    )
    .await;
    assert!(matches!(result, Err(StoreError::Refused(reason)) if reason == "turn_owner_required"));
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert_eq!(unread(conn, parent, None, 10)?.len(), 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_refuses_legacy_reserved_start_after_owner_activation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child) = (SessionId::new(), SessionId::new());
    drop(fixture(&path, 28, &[parent, child]));
    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let grant = issuer.grant(&running);
    let id = GenerationId::from(&running);
    let result = write(
        &store,
        Write::StartReserved {
            record: running,
            reservation: grant.proof(),
        },
    )
    .await;
    assert!(matches!(result, Err(StoreError::Refused(reason)) if reason == "turn_owner_required"));
    store
        .read_blocking(|conn| {
            assert!(generation(conn, id)?.is_none());
            assert!(!owner_snapshot(conn, child)?.unwrap().slot_held);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_input_receipt_takes_precedence_over_a_stale_claim() {
    use cutover::{InputCommit, commit_owned_input};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child) = (SessionId::new(), SessionId::new());
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let owner = install_input_life(&store, parent).await;
    let id = cutover_report(&store, parent, child).await;
    let input = acceptance(id);
    let operation = Uuid::now_v7();
    let commit = |input, eligible| {
        commit_owned_input(
            &store,
            operation,
            input,
            owner,
            InputConditions::default(),
            move || eligible,
        )
    };

    assert_eq!(commit(input.clone(), false).await, InputCommit::Rejected,);
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?.len(), 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(commit(input.clone(), true).await, InputCommit::Committed,);
    assert_eq!(commit(input.clone(), false).await, InputCommit::Committed,);
    let mut changed = input.clone();
    changed.target.turn = TurnId::new();
    assert_eq!(
        commit(changed, true).await,
        InputCommit::Refused("operation_mismatch".into())
    );
    close(store).await;
    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, operation)?, Some(input));
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_input_cancelled_before_writer_ownership_stays_unread() {
    use cutover::{InputCommit, commit_input};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child, other) = (SessionId::new(), SessionId::new(), SessionId::new());
    drop(fixture(&path, 21, &[parent, child, other]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let id = cutover_report(&store, parent, child).await;
    let input = acceptance(id);
    let operation = Uuid::now_v7();

    let (reached, started) = tokio::sync::oneshot::channel();
    let (released, release) = std::sync::mpsc::channel();
    let gate = parking_lot::Mutex::new(Some((reached, release)));
    let blocker = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .write_if(
                    WriteCmd::BrokerDelivery(Box::new(Write::Start(record(
                        parent,
                        other,
                        1,
                        DelegationStatus::Running,
                    )))),
                    move || {
                        gate.lock().take().is_some_and(|(reached, release)| {
                            reached.send(()).is_ok() && release.recv_timeout(WAIT).is_ok()
                        })
                    },
                )
                .await
        }
    });
    tokio::time::timeout(WAIT, started).await.unwrap().unwrap();
    {
        let attempt = commit_input(&store, operation, input.clone(), || true);
        tokio::pin!(attempt);
        assert!(futures::poll!(&mut attempt).is_pending());
    }
    released.send(()).unwrap();
    tokio::time::timeout(WAIT, blocker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        commit_input(&store, operation, input, || false).await,
        InputCommit::Rejected,
    );
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert_eq!(unread(conn, parent, None, 10)?.len(), 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_settlement_verdict_matches_the_exact_intent_after_a_lost_reply() {
    use cutover::SettlementCommit;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    write(
        &store,
        Write::Start(record(parent, child, 1, DelegationStatus::Running)),
    )
    .await
    .unwrap();
    let terminal = record(parent, child, 1, DelegationStatus::Completed);
    let operation = Uuid::now_v7();
    let (reached, started) = tokio::sync::oneshot::channel();
    let (released, release) = std::sync::mpsc::channel();
    let gate = parking_lot::Mutex::new(Some((reached, release)));
    let job = tokio::spawn({
        let store = store.clone();
        let record = terminal.clone();
        async move {
            store
                .write_if(
                    WriteCmd::BrokerDelivery(Box::new(Write::Settle {
                        operation,
                        record,
                        report: true,
                    })),
                    move || {
                        gate.lock().take().is_some_and(|(reached, release)| {
                            reached.send(()).is_ok() && release.recv_timeout(WAIT).is_ok()
                        })
                    },
                )
                .await
        }
    });
    tokio::time::timeout(WAIT, started).await.unwrap().unwrap();
    job.abort();
    assert!(
        tokio::time::timeout(WAIT, job)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    released.send(()).unwrap();

    assert_eq!(
        cutover::commit_settlement(&store, operation, terminal.clone(), true).await,
        SettlementCommit::Committed { report: true },
    );
    assert_eq!(
        cutover::commit_settlement(&store, operation, terminal, false).await,
        SettlementCommit::Refused,
    );
    assert_eq!(
        cutover::commit_settlement(
            &store,
            operation,
            record(parent, child, 1, DelegationStatus::Failed),
            true,
        )
        .await,
        SettlementCommit::Refused,
    );
    close(store).await;
}

fn steer_identity(claim: DispatchOwner, method: steer::Method) -> steer::Identity {
    steer::Identity {
        operation: Uuid::now_v7(),
        parent: claim.session,
        owner: claim.owner,
        stamp: claim.turn,
        steer: Uuid::now_v7(),
        method,
    }
}

fn steer_acceptance(id: GenerationId, identity: steer::Identity) -> Acceptance {
    let mut echo = acceptance(id);
    echo.target = InputTarget {
        turn: identity.turn(),
        steer: Some(identity.steer),
    };
    echo
}

#[tokio::test]
async fn steer_writer_refuses_stale_reserve_submission_and_echo() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let children = [SessionId::new(), SessionId::new(), SessionId::new()];
    drop(fixture(
        &path,
        27,
        &[parent, children[0], children[1], children[2]],
    ));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let claim = running_dispatch_fixture(&store, parent).await;

    let mut batch = Vec::new();
    for child in children {
        let id = cutover_report(&store, parent, child).await;
        batch.push((id, steer_identity(claim, steer::Method::NativeWait)));
    }
    let [(echoed, echo), (reserved, submit), (unreserved, reserve)] = batch.try_into().unwrap();
    for (report, identity) in [(echoed, echo), (reserved, submit)] {
        write(
            &store,
            Write::Steer(steer::Write::Reserve {
                identity,
                reports: vec![report],
            }),
        )
        .await
        .unwrap();
    }
    write(&store, Write::Steer(steer::Write::Submit(echo)))
        .await
        .unwrap();
    write(
        &store,
        Write::EndOwner(Box::new(EndOwner {
            operation: Uuid::now_v7(),
            session: parent,
            owner: claim.owner,
            turn: claim.turn,
            evidence: EndEvidence::Confirmed(DispatchAttempt::First),
            disposition: EndDisposition::Idle,
        })),
    )
    .await
    .unwrap();

    let reserve_result = write(
        &store,
        Write::Steer(steer::Write::Reserve {
            identity: reserve,
            reports: vec![unreserved],
        }),
    )
    .await;
    let submit_result = write(&store, Write::Steer(steer::Write::Submit(submit))).await;
    let echo_result = write(
        &store,
        Write::Steer(steer::Write::Echo {
            identity: echo,
            acceptance: steer_acceptance(echoed, echo),
        }),
    )
    .await;
    for (event, result) in [
        ("reserve", reserve_result),
        ("submit", submit_result),
        ("echo", echo_result),
    ] {
        assert!(
            matches!(&result, Err(StoreError::Refused(reason)) if reason == "turn_owner_mismatch"),
            "{event} for an ended local turn: {result:?}"
        );
    }
    write(
        &store,
        Write::Steer(steer::Write::Resolve {
            identity: submit,
            verdict: steer::Verdict::NeverSubmitted,
        }),
    )
    .await
    .unwrap();
    write(
        &store,
        Write::Steer(steer::Write::Resolve {
            identity: echo,
            verdict: steer::Verdict::Unresolved,
        }),
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(generation(conn, echoed)?.unwrap().accepted_by, None);
            assert_eq!(steer::unresolved(conn, parent, None, 10)?, [echoed]);
            assert!(owner_snapshot(conn, parent)?.unwrap().turn.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_steer_echo_requires_a_submission_fence() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let id = cutover_report(&store, parent, child).await;
    let mut echo = acceptance(id);
    echo.target.steer = Some(Uuid::now_v7());
    let result = write(
        &store,
        Write::Accept {
            operation: Uuid::now_v7(),
            acceptance: echo,
        },
    )
    .await;
    assert!(matches!(result, Err(StoreError::Refused(_))));
    assert_eq!(
        store
            .read_blocking(|conn| unread(conn, parent, None, 10))
            .unwrap()
            .len(),
        1
    );
    close(store).await;
}

#[tokio::test]
async fn steer_submission_crash_before_echo_commit() {
    for method in [steer::Method::NativeWait, steer::Method::CodexTransport] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let parent = SessionId::new();
        let crossed = SessionId::new();
        let not_crossed = SessionId::new();
        let unrelated = SessionId::new();
        drop(fixture(
            &path,
            21,
            &[parent, crossed, not_crossed, unrelated],
        ));
        let store = open(&path);
        cutover::activate_store(&store).await.unwrap();
        let submitted = cutover_report(&store, parent, crossed).await;
        let reserved = cutover_report(&store, parent, not_crossed).await;
        let other = cutover_report(&store, parent, unrelated).await;
        let claim = running_dispatch_fixture(&store, parent).await;
        let first = steer_identity(claim, method);
        let second = steer_identity(claim, method);
        for (identity, id) in [(first, submitted), (second, reserved)] {
            write(
                &store,
                Write::Steer(steer::Write::Reserve {
                    identity,
                    reports: vec![id],
                }),
            )
            .await
            .unwrap();
        }
        write(&store, Write::Steer(steer::Write::Submit(first)))
            .await
            .unwrap();
        close(store).await;

        let store = open(&path);
        cutover::recover_steers(&store).await.unwrap();
        cutover::recover_steers(&store).await.unwrap();
        store
            .read_blocking(|conn| {
                assert_eq!(steer::pending(conn, None, 10)?, []);
                assert_eq!(steer::unresolved(conn, parent, None, 10)?, [submitted]);
                assert_eq!(acceptance_receipt(conn, first.operation)?, None);
                let fenced = generation(conn, submitted)?.unwrap();
                assert!(fenced.report);
                assert_eq!(fenced.accepted_by, None);
                let available = unread(conn, parent, None, 10)?;
                assert_eq!(available.len(), 2);
                for id in [reserved, other] {
                    assert!(
                        available
                            .iter()
                            .any(|row| GenerationId::from(&row.record) == id)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            write(&store, Write::Steer(steer::Write::Submit(second))).await,
            Err(StoreError::Refused(_))
        ));
        assert!(matches!(
            write(
                &store,
                Write::Steer(steer::Write::Echo {
                    identity: first,
                    acceptance: steer_acceptance(submitted, first),
                }),
            )
            .await,
            Err(StoreError::Refused(_))
        ));
        write(
            &store,
            Write::EndOwner(Box::new(EndOwner {
                operation: Uuid::now_v7(),
                session: parent,
                owner: claim.owner,
                turn: claim.turn,
                evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                disposition: EndDisposition::Idle,
            })),
        )
        .await
        .unwrap();
        let owner = store
            .read(move |conn| owner_snapshot(conn, parent))
            .await
            .unwrap()
            .unwrap()
            .key;
        assert!(matches!(
            write(
                &store,
                Write::AcceptOwned {
                    operation: Uuid::now_v7(),
                    acceptance: acceptance(submitted),
                    owner,
                    conditions: InputConditions::default(),
                },
            )
            .await,
            Err(StoreError::Refused(_))
        ));
        write(
            &store,
            Write::AcceptOwned {
                operation: Uuid::now_v7(),
                acceptance: acceptance(other),
                owner,
                conditions: InputConditions::default(),
            },
        )
        .await
        .unwrap();
        close(store).await;
    }
}

#[tokio::test]
async fn cutover_steer_echo_matches_life_turn_and_steer_and_preserves_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let id = cutover_report(&store, parent, child).await;
    let claim = running_dispatch_fixture(&store, parent).await;
    let identity = steer_identity(claim, steer::Method::NativeWait);
    write(
        &store,
        Write::Steer(steer::Write::Reserve {
            identity,
            reports: vec![id],
        }),
    )
    .await
    .unwrap();
    write(&store, Write::Steer(steer::Write::Submit(identity)))
        .await
        .unwrap();
    assert!(matches!(
        write(&store, Write::Steer(steer::Write::Submit(identity))).await,
        Err(StoreError::Refused(_))
    ));
    let receipt = steer_acceptance(id, identity);
    for wrong in [
        steer::Identity {
            stamp: TurnStamp {
                life: identity.stamp.life + 1,
                ..identity.stamp
            },
            ..identity
        },
        steer::Identity {
            stamp: TurnStamp {
                turn: TurnId::new(),
                ..identity.stamp
            },
            ..identity
        },
        steer::Identity {
            owner: InputOwner {
                revision: identity.owner.revision + 1,
                ..identity.owner
            },
            ..identity
        },
        steer::Identity {
            steer: Uuid::now_v7(),
            ..identity
        },
    ] {
        assert!(matches!(
            write(
                &store,
                Write::Steer(steer::Write::Echo {
                    identity: wrong,
                    acceptance: steer_acceptance(id, wrong),
                }),
            )
            .await,
            Err(StoreError::Refused(_))
        ));
    }
    write(
        &store,
        Write::Steer(steer::Write::Echo {
            identity,
            acceptance: receipt.clone(),
        }),
    )
    .await
    .unwrap();
    close(store).await;

    let store = open(&path);
    cutover::recover_steers(&store).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, identity.operation)?, Some(receipt));
            assert_eq!(steer::unresolved(conn, parent, None, 10)?, []);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_steer_releases_only_on_matching_adapter_proof() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let children = [(); 4].map(|()| SessionId::new());
    drop(fixture(&path, 21, &[&[parent][..], &children].concat()));
    let mut children = children.into_iter();
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let claim = running_dispatch_fixture(&store, parent).await;
    for (method, right, wrong) in [
        (
            steer::Method::NativeWait,
            steer::Verdict::NativeWaitNotSubmitted,
            steer::Verdict::CodexTransportNotReached,
        ),
        (
            steer::Method::CodexTransport,
            steer::Verdict::CodexTransportNotReached,
            steer::Verdict::NativeWaitNotSubmitted,
        ),
        (
            steer::Method::CodexTransport,
            steer::Verdict::CodexEndedWithoutEcho,
            steer::Verdict::NativeWaitNotSubmitted,
        ),
        (
            steer::Method::NativeWait,
            steer::Verdict::CodexEndedWithoutEcho,
            steer::Verdict::CodexTransportNotReached,
        ),
    ] {
        let id = cutover_report(&store, parent, children.next().unwrap()).await;
        let read = || store.read_blocking(|conn| unread_generation(conn, id));
        let identity = steer_identity(claim, method);
        write(
            &store,
            Write::Steer(steer::Write::Reserve {
                identity,
                reports: vec![id],
            }),
        )
        .await
        .unwrap();
        write(&store, Write::Steer(steer::Write::Submit(identity)))
            .await
            .unwrap();
        for verdict in [wrong, steer::Verdict::NeverSubmitted] {
            assert!(matches!(
                write(
                    &store,
                    Write::Steer(steer::Write::Resolve { identity, verdict }),
                )
                .await,
                Err(StoreError::Refused(_))
            ));
        }
        assert_eq!(read().unwrap(), None);
        let taken = store.read_blocking(|conn| accepted(conn, &[id]));
        assert_eq!(taken.unwrap(), []);
        write(
            &store,
            Write::Steer(steer::Write::Resolve {
                identity,
                verdict: right,
            }),
        )
        .await
        .unwrap();
        // The report may have arrived: the store knows it, and takes no second steer for it.
        let repeat = right == steer::Verdict::CodexEndedWithoutEcho;
        assert_eq!(read().unwrap().unwrap().repeat, repeat);
        if repeat {
            let (identity, reports) = (steer_identity(claim, method), vec![id]);
            let again = Write::Steer(steer::Write::Reserve { identity, reports });
            assert!(write(&store, again).await.is_err());
        }
    }
    close(store).await;
}

#[tokio::test]
async fn cutover_inspects_older_generations_without_rearming_unresolved_ids() {
    use fleet_core::model::DelegationDeliveryState as View;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let queued = SessionId::new();
    let stranger = SessionId::new();
    let conn = fixture(&path, 21, &[parent, child, stranger]);
    legacy(&conn, &record(parent, child, 1, DelegationStatus::Running));
    legacy(&conn, &record(parent, queued, 1, DelegationStatus::Queued));
    drop(conn);
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    write(
        &store,
        Write::Start(record(parent, child, 2, DelegationStatus::Running)),
    )
    .await
    .unwrap();
    let terminal = record(parent, child, 2, DelegationStatus::Completed);
    let id = GenerationId::from(&terminal);
    write(
        &store,
        Write::Settle {
            operation: Uuid::now_v7(),
            record: terminal,
            report: true,
        },
    )
    .await
    .unwrap();
    let claim = running_dispatch_fixture(&store, parent).await;
    let identity = steer_identity(claim, steer::Method::CodexTransport);
    write(
        &store,
        Write::Steer(steer::Write::Reserve {
            identity,
            reports: vec![id],
        }),
    )
    .await
    .unwrap();
    write(&store, Write::Steer(steer::Write::Submit(identity)))
        .await
        .unwrap();
    cutover::recover_steers(&store).await.unwrap();
    write(
        &store,
        Write::EndOwner(Box::new(EndOwner {
            operation: Uuid::now_v7(),
            session: parent,
            owner: claim.owner,
            turn: claim.turn,
            evidence: EndEvidence::Confirmed(DispatchAttempt::First),
            disposition: EndDisposition::Idle,
        })),
    )
    .await
    .unwrap();
    close(store).await;

    let store = open(&path);
    store
        .read_blocking(|conn| {
            let mut rows = Vec::new();
            let mut page = crate::Page::first(1);
            for _ in 0..3 {
                let found = cutover::outcomes(conn, parent, &page)?;
                assert_eq!(found.rows.len(), 1);
                rows.extend(
                    found
                        .rows
                        .into_iter()
                        .map(|row| (row.child, row.generation, row.outcome)),
                );
                page.after = found.next;
            }
            assert_eq!(page.after, None);
            let mut expected = vec![
                (child, 1, View::DeliveryUnknown),
                (queued, 1, View::RequiresNewRequest),
                (child, 2, View::DeliveryUnresolved),
            ];
            expected.sort_by_key(|(child, generation, _)| (*child, *generation));
            assert_eq!(rows, expected);
            assert_eq!(cutover::outcomes(conn, stranger, &page)?.rows, []);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(parent))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                cutover::outcomes(conn, parent, &crate::Page::first(10))?.rows,
                []
            );
            let row = generation(conn, id)?.unwrap();
            assert_eq!(row.state, GenerationState::Settled);
            assert!(!row.report);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_activation_keeps_legacy_proof_inspection_only() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let terminal = record(parent, child, 1, DelegationStatus::Completed);
    let key = GenerationId::from(&terminal);
    let (store, import) = imported_fixture(&path, &terminal, &[parent, child]).await;
    write(&store, fenced_proof(import, &terminal))
        .await
        .unwrap();
    write(&store, Write::ActivateCutover(import)).await.unwrap();
    close(store).await;

    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Active(import));
            assert_eq!(generation(conn, key)?.unwrap().record, terminal);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_resumes_import_and_retires_legacy_waits() {
    use super::cutover::{Disposition, activate_store, disposition};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let running = record(parent, SessionId::new(), 1, DelegationStatus::Running);
    let mut queued = record(parent, SessionId::new(), 3, DelegationStatus::Queued);
    queued.results = record(parent, queued.child, 2, DelegationStatus::Completed).results;
    let conn = fixture(&path, 21, &[parent, running.child, queued.child]);
    legacy(&conn, &running);
    legacy(&conn, &queued);
    drop(conn);

    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(
        &store,
        Write::ImportLegacy {
            import,
            child: running.child,
        },
    )
    .await
    .unwrap();
    close(store).await;

    let store = open(&path);
    assert_eq!(activate_store(&store).await.unwrap(), import);
    assert_eq!(activate_store(&store).await.unwrap(), import);
    store
        .read_blocking(|conn| {
            let running_id = GenerationId::from(&running);
            let queued_id = GenerationId::from(&queued);
            assert_eq!(
                disposition(conn, running_id)?,
                Some(Disposition::DeliveryUnknown)
            );
            assert_eq!(
                disposition(conn, queued_id)?,
                Some(Disposition::RequiresNewRequest)
            );
            assert!(generation(conn, queued_id)?.is_none());
            assert!(
                generation(
                    conn,
                    GenerationId {
                        generation: 2,
                        ..queued_id
                    }
                )?
                .is_some()
            );
            assert_eq!(count_active_children(conn, parent)?, 0);
            assert_eq!(crate::delegations::active(conn, 10)?, []);
            assert_eq!(
                crate::delegations::children_by(conn, parent, &crate::Page::default(), true)?.rows,
                []
            );
            Ok(())
        })
        .unwrap();
    refused_write(
        &store,
        Write::ImportLegacy {
            import,
            child: running.child,
        },
    )
    .await;
    start_generation(&store, parent, queued.child, queued.generation).await;
    store
        .read_blocking(|conn| {
            assert_eq!(disposition(conn, GenerationId::from(&queued))?, None);
            assert_eq!(count_active_children(conn, parent)?, 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn upgrade_installs_cutover_after_reservations_and_fork_inputs() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let installed = |conn: &Connection| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'turn_inputs'),
                    EXISTS(SELECT 1 FROM pragma_table_info('broker_delivery_generations') WHERE name = 'reservation_id'),
                    (SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name IN
                     ('broker_delivery_cutover_dispositions', 'broker_delivery_turn_owners',
                      'broker_delivery_owner_operations'))",
            [],
            |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?, row.get::<_, i64>(2)?)),
        )
    };
    let conn = fixture(&path, 21, &[]);
    assert_eq!(installed(&conn).unwrap(), (false, false, 0));
    drop(conn);
    let conn = fixture(&path, 22, &[]);
    assert_eq!(installed(&conn).unwrap(), (true, false, 0));
    drop(conn);
    let (parent, child) = (SessionId::new(), SessionId::new());
    let reservation = ReservationId::new();
    let turn = TurnId::new();
    let echo = Uuid::now_v7();
    let active = record(parent, child, 1, DelegationStatus::Running);
    let key = GenerationId::from(&active);
    let conn = fixture(&path, 23, &[]);
    assert_eq!(installed(&conn).unwrap(), (true, true, 0));
    drop(conn);
    let conn = fixture(&path, 27, &[parent, child]);
    let fork_child = SessionId::new();
    assert_eq!(installed(&conn).unwrap(), (true, true, 0));
    assert_eq!(crate::migrate::user_version(&conn).unwrap(), 27);
    assert!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'session_fork_inputs')",
        [],
        |row| row.get::<_, bool>(0),
    ).unwrap());
    conn.execute(
        "INSERT INTO session_forks (child, source, source_data)
         SELECT ?1, id, data FROM sessions WHERE id = ?2",
        params![fork_child.as_uuid(), parent.as_uuid()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO broker_delivery_consumed_reservations (id) VALUES (?1)",
        [reservation.as_uuid()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data, reservation_id)
         VALUES (?1, ?2, 1, 'active', ?3, ?4)",
        params![parent.as_uuid(), child.as_uuid(), serde_json::to_string(&active).unwrap(), reservation.as_uuid()],
    ).unwrap();
    conn.execute(
        "INSERT INTO turn_inputs (session_id, after_seq, n, turn_id, echo_id, data)
         VALUES (?1, 17, 0, ?2, ?3, X'112233')",
        params![child.as_uuid(), turn.as_uuid(), echo],
    )
    .unwrap();
    drop(conn);

    let store = open(&path);
    store
        .read_blocking(move |conn| {
            assert_eq!(crate::migrate::user_version(conn)?, crate::SCHEMA_VERSION);
            assert_eq!(installed(conn)?, (true, true, 3));
            let has_turn_life: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('broker_delivery_turn_owners')
                   WHERE name = 'turn_life_id' AND type = 'INTEGER' AND \"notnull\" = 0)",
                [],
                |row| row.get(0),
            )?;
            assert!(has_turn_life, "0028 must install a nullable turn_life_id");
            let legacy_turn_life: Option<i64> = conn.query_row(
                "SELECT turn_life_id FROM broker_delivery_turn_owners WHERE session_id = ?1",
                [child.as_uuid()],
                |row| row.get(0),
            )?;
            assert_eq!(legacy_turn_life, None);
            let lineage: u32 = conn.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('broker_delivery_owner_operations')
                 WHERE name IN ('parent_id', 'parent_incarnation', 'root_id', 'root_incarnation', 'generation')",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(lineage, 5);
            let fork_reservation: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('broker_delivery_owner_operations')
                   WHERE name = 'fork_reservation_id' AND type = 'BLOB' AND \"notnull\" = 0)",
                [],
                |row| row.get(0),
            )?;
            assert!(fork_reservation, "0028 must install the fork reservation column");
            let existing_fork: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_forks WHERE child = ?1 AND source = ?2)",
                params![fork_child.as_uuid(), parent.as_uuid()],
                |row| row.get(0),
            )?;
            assert!(existing_fork, "0028 keeps pending 0027 reservations for cleanup");
            let indexed: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_index_list('broker_delivery_owner_operations')
                   WHERE name = 'broker_delivery_pending_grants_parent' AND partial = 1)",
                [],
                |row| row.get(0),
            )?;
            assert!(indexed);
            let stored = generation(conn, key)?.unwrap();
            assert_eq!(stored.record, active);
            assert_eq!(stored.reservation, Some(reservation));
            assert_eq!(stored.state, GenerationState::Active);
            let consumed: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM broker_delivery_consumed_reservations WHERE id = ?1)",
                [reservation.as_uuid()],
                |row| row.get(0),
            )?;
            assert!(consumed);
            let input = conn.query_row(
                "SELECT after_seq, turn_id, echo_id, data FROM turn_inputs WHERE session_id = ?1",
                [child.as_uuid()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Uuid>(1)?, row.get::<_, Uuid>(2)?, row.get::<_, Vec<u8>>(3)?)),
            )?;
            assert_eq!(input, (17, turn.as_uuid(), echo, vec![0x11, 0x22, 0x33]));
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[test]
fn upgrade_fences_pending_dispatches_before_the_session_leaves_idle() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child, ordinary, transcript_gap) = (
        SessionId::new(),
        SessionId::new(),
        SessionId::new(),
        SessionId::new(),
    );
    let conn = fixture(&path, 27, &[parent, child, ordinary, transcript_gap]);
    conn.execute("UPDATE sessions SET state = 'idle'", [])
        .unwrap();
    conn.execute(
        "UPDATE sessions SET root_id = ?2 WHERE id = ?1",
        params![child.as_uuid(), parent.as_uuid()],
    )
    .unwrap();
    let active = record(parent, child, 1, DelegationStatus::Running);
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
         VALUES (?1, ?2, 1, 'active', ?3)",
        params![
            parent.as_uuid(),
            child.as_uuid(),
            serde_json::to_string(&active).unwrap()
        ],
    )
    .unwrap();
    for session in [child, ordinary] {
        conn.execute(
            "INSERT INTO session_history_pending (session_id, turn_id) VALUES (?1, ?2)",
            params![session.as_uuid(), TurnId::new().as_uuid()],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO session_history_pending (session_id) VALUES (?1)",
        [transcript_gap.as_uuid()],
    )
    .unwrap();
    drop(conn);

    let conn = fixture(&path, 28, &[]);
    let charged = owner_snapshot(&conn, child).unwrap().unwrap();
    assert_eq!(charged.phase, OwnerPhase::RecoveryOnly);
    assert_eq!(charged.key.parent, Some(parent));
    assert_eq!(charged.key.generation, Some(1));
    assert!(charged.slot_held);
    assert_eq!(charged.turn, None, "the seed must not invent a turn stamp");

    let ordinary = owner_snapshot(&conn, ordinary).unwrap().unwrap();
    assert_eq!(ordinary.phase, OwnerPhase::RecoveryOnly);
    assert_eq!(ordinary.key.generation, None);
    assert!(!ordinary.slot_held);
    for session in [parent, transcript_gap] {
        let idle = owner_snapshot(&conn, session).unwrap().unwrap();
        assert_eq!(idle.phase, OwnerPhase::Idle);
        assert!(!idle.slot_held);
    }
}

#[test]
fn provisional_fork_life_requires_a_reservation() {
    let directory = tempfile::tempdir().unwrap();
    let child = SessionId::new();
    let conn = fixture(&directory.path().join("fleet.db"), 28, &[]);
    let result = conn.execute(
        "INSERT INTO broker_delivery_owner_operations
             (operation_id, session_id, session_incarnation, kind, outcome)
         VALUES (?1, ?2, 1, 'provisional_fork_life', 'pending')",
        params![Uuid::now_v7(), child.as_uuid()],
    );
    assert!(
        matches!(result, Err(rusqlite::Error::SqliteFailure(error, _))
        if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
    );
}

#[test]
fn owner_turn_requires_an_immutable_life() {
    let directory = tempfile::tempdir().unwrap();
    let receiver = SessionId::new();
    let conn = fixture(&directory.path().join("fleet.db"), 28, &[receiver]);
    let turn = TurnId::new();
    let missing = conn.execute(
        "UPDATE broker_delivery_turn_owners
         SET life_id = 1, revision = 2, turn_id = ?2, turn_revision = 2, phase = 'waiting'
         WHERE session_id = ?1",
        params![receiver.as_uuid(), turn.as_uuid()],
    );
    assert!(
        matches!(missing, Err(rusqlite::Error::SqliteFailure(error, _))
        if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK),
        "the current actor life is not a turn stamp: {missing:?}"
    );
}

#[test]
fn launch_grant_requires_lineage() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let conn = fixture(&path, 28, &[]);
    let child = SessionId::new();
    let reservation = ReservationId::new();
    let missing = conn.execute(
        "INSERT INTO broker_delivery_owner_operations
           (operation_id, session_id, session_incarnation, reservation_id, kind, outcome)
         VALUES (?1, ?2, 1, ?3, 'launch_grant', 'pending')",
        params![Uuid::now_v7(), child.as_uuid(), reservation.as_uuid()],
    );
    assert!(
        matches!(missing, Err(rusqlite::Error::SqliteFailure(error, _))
        if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
    );
}

#[tokio::test]
async fn upgrade_separates_potential_execution_from_idle_owners() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let idle_child = SessionId::new();
    let running_child = SessionId::new();
    let ordinary = SessionId::new();
    let compacting = SessionId::new();
    let endpoint = fleet_core::EndpointId::new();
    let conn = fixture(
        &path,
        27,
        &[parent, idle_child, running_child, ordinary, compacting],
    );
    for child in [idle_child, running_child] {
        let record = record(parent, child, 1, DelegationStatus::Running);
        legacy(&conn, &record);
        conn.execute(
            "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
             VALUES (?1, ?2, 1, 'active', ?3)",
            params![
                parent.as_bytes(),
                child.as_bytes(),
                serde_json::to_string(&record).unwrap()
            ],
        )
        .unwrap();
    }
    for session in [running_child, ordinary] {
        conn.execute(
            "UPDATE sessions SET state = 'running' WHERE id = ?1",
            [session.as_bytes()],
        )
        .unwrap();
    }
    let identity_fixture = serde_json::json!({
        "harness": {"kind": "fake", "agent": "test-agent", "token": "not-a-real-token"},
        "endpoint": endpoint,
        "endpoint_url": "https://fixture.invalid/",
        "credentials": { "api_key": "not-a-real-key" },
        "native": {"id": "fixture-native-session", "extra": {"token": "not-a-real-token"}}
    });
    conn.execute(
        "UPDATE sessions SET data = ?2 WHERE id = ?1",
        params![running_child.as_uuid(), identity_fixture.to_string()],
    )
    .unwrap();
    conn.execute(
        "UPDATE sessions SET data = ?2 WHERE id = ?1",
        params![
            idle_child.as_uuid(),
            serde_json::json!({
                "endpoint": "https://fixture.invalid/?token=not-a-real-token",
                "native": {"id": "wrong-route-native-session"}
            })
            .to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO turns (session_id, turn_id, started_at) VALUES (?1, ?2, 1)",
        params![compacting.as_bytes(), TurnId::new().as_bytes()],
    )
    .unwrap();
    drop(conn);

    let store = open(&path);
    store
        .read_blocking(|conn| {
            let owner = |session: SessionId| {
                conn.query_row(
                    "SELECT phase, generation, slot_held, revision, life_id IS NULL,
                    reservation_id IS NULL, session_incarnation, legacy_harness_session
                    FROM broker_delivery_turn_owners
             WHERE session_id = ?1",
                    [session.as_bytes()],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<u32>>(1)?,
                            row.get::<_, bool>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, bool>(4)?,
                            row.get::<_, bool>(5)?,
                            row.get::<_, i64>(6)?,
                            row.get::<_, Option<String>>(7)?,
                        ))
                    },
                )
            };
            let mut incarnations = std::collections::BTreeSet::new();
            for (session, phase, generation, charged) in [
                (parent, "idle", None, false),
                (idle_child, "idle", None, false),
                (running_child, "recovery_only", Some(1), true),
                (ordinary, "recovery_only", None, false),
                (compacting, "recovery_only", None, false),
            ] {
                let entry = owner(session)?;
                assert_eq!(
                    (&*entry.0, entry.1, entry.2, entry.3, entry.4, entry.5),
                    (phase, generation, charged, 0, true, true)
                );
                assert!(incarnations.insert(entry.6));
                let expected = if session == running_child {
                    Some(serde_json::json!({
                        "harness": "fake", "agent": "test-agent", "endpoint": endpoint,
                        "native_id": "fixture-native-session"
                    }))
                } else if session == idle_child {
                    Some(serde_json::json!({
                        "harness": "fake", "agent": null, "endpoint": null, "native_id": null
                    }))
                } else {
                    None
                };
                assert_eq!(
                    entry.7.map(|identity| serde_json::from_str(&identity).unwrap()),
                    expected,
                    "copy only identifier fields; never copy credentials, provider extra data or a URL"
                );
            }
            let original: String = conn.query_row(
                "SELECT data FROM sessions WHERE id = ?1",
                [running_child.as_uuid()],
                |row| row.get(0),
            )?;
            let mut expected = identity_fixture;
            expected["labels"] = serde_json::json!({});
            assert_eq!(serde_json::from_str::<serde_json::Value>(&original)?, expected);
            Ok(())
        })
        .unwrap();
    close(store).await;

    let conn = Connection::open(&path).unwrap();
    let missing = conn.execute(
        "UPDATE broker_delivery_turn_owners
         SET phase = 'recovery_only', parent_id = ?2, generation = 1 WHERE session_id = ?1",
        params![ordinary.as_uuid(), parent.as_uuid()],
    );
    assert!(
        matches!(missing, Err(rusqlite::Error::SqliteFailure(error, _))
        if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
    );
    conn.execute(
        "UPDATE sessions SET data = '{}' WHERE id = ?1",
        [running_child.as_uuid()],
    )
    .unwrap();
    let captured: String = conn
        .query_row(
            "SELECT json_extract(legacy_harness_session, '$.native_id')
             FROM broker_delivery_turn_owners WHERE session_id = ?1",
            [running_child.as_uuid()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(captured, "fixture-native-session");
    assert!(
        conn.execute(
            "UPDATE broker_delivery_turn_owners SET legacy_harness_session = NULL WHERE session_id = ?1",
            [running_child.as_uuid()],
        )
        .is_err(),
        "even a direct update cannot replace the upgrade snapshot"
    );
}

#[tokio::test]
async fn refused_input_stays_refused_when_receipt_read_fails() {
    use fleet_core::event::TurnInput;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let conn = fixture(&path, 28, &[parent]);
    conn.execute("DROP TABLE broker_delivery_inputs", [])
        .unwrap();
    drop(conn);

    let store = open(&path);
    let operation = Uuid::now_v7();
    assert!(
        store
            .read(move |conn| acceptance_receipt(conn, operation))
            .await
            .is_err()
    );
    let result = cutover::commit_input(
        &store,
        operation,
        Acceptance {
            parent,
            target: InputTarget {
                turn: TurnId::new(),
                steer: None,
            },
            input: TurnInput::text("synthetic notice"),
            reports: Vec::new(),
        },
        || false,
    )
    .await;
    assert_eq!(result, cutover::InputCommit::Rejected);
    close(store).await;
}

#[tokio::test]
async fn upgrade_refuses_multiple_active_owners_for_one_child() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let other_parent = SessionId::new();
    let child = SessionId::new();
    let conn = fixture(&path, 27, &[parent, other_parent, child]);
    conn.execute(
        "UPDATE sessions SET state = 'running' WHERE id = ?1",
        [child.as_bytes()],
    )
    .unwrap();
    for candidate in [parent, other_parent] {
        let record = record(candidate, child, 1, DelegationStatus::Running);
        conn.execute(
            "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
             VALUES (?1, ?2, 1, 'active', ?3)",
            params![
                candidate.as_bytes(),
                child.as_bytes(),
                serde_json::to_string(&record).unwrap()
            ],
        )
        .unwrap();
    }
    drop(conn);

    let store = open(&path);
    let result = cutover::activate_store(&store).await;
    assert!(
        matches!(result, Err(StoreError::Refused(reason)) if reason.ends_with("owner_ambiguous"))
    );
    assert!(matches!(
        store.read_blocking(activation).unwrap(),
        Activation::Importing(_)
    ));
    close(store).await;
}

#[tokio::test]
async fn unused_wake_restores_the_predecessor_wait_on_a_new_actor_life() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let root = SessionId::new();
    let receiver = SessionId::new();
    let conn = fixture(&path, 28, &[root, receiver]);
    let incarnation = |session: SessionId| {
        conn.query_row(
            "SELECT session_incarnation FROM broker_delivery_turn_owners WHERE session_id = ?1",
            [session.as_bytes()],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    let predecessor = InputOwner {
        incarnation: incarnation(receiver),
        parent: Some(root),
        parent_incarnation: Some(incarnation(root)),
        reservation: Some(ReservationId::new()),
        generation: Some(1),
        revision: 1,
        life: Some(1),
    };
    let waiting = WaitingTurn {
        stamp: TurnStamp {
            life: 1,
            turn: TurnId::new(),
            revision: 1,
        },
        wait: Uuid::now_v7(),
    };
    let record = record(root, receiver, 1, DelegationStatus::Running);
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data, report)
         VALUES (?1, ?2, 1, 'active', ?3, 0)",
        params![root.as_bytes(), receiver.as_bytes(), serde_json::to_string(&record).unwrap()],
    )
    .unwrap();
    conn.execute(
        "UPDATE broker_delivery_turn_owners SET phase = 'waiting', parent_id = ?2, root_id = ?2,
         parent_incarnation = ?3, root_incarnation = ?3, generation = 1, reservation_id = ?4,
         revision = ?5, life_id = ?6, turn_life_id = ?7, turn_id = ?8, turn_revision = ?9, wait_id = ?10
         WHERE session_id = ?1",
        params![receiver.as_uuid(), root.as_uuid(), predecessor.parent_incarnation,
            predecessor.reservation.unwrap().as_uuid(), predecessor.revision, predecessor.life,
            waiting.stamp.life, waiting.stamp.turn.as_uuid(), waiting.stamp.revision, waiting.wait],
    )
    .unwrap();
    drop(conn);

    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let snapshot = || {
        store
            .read_blocking(|conn| owner_snapshot(conn, receiver))
            .unwrap()
            .unwrap()
    };
    let reopen = |expected, update| {
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: receiver,
            expected,
            update,
        }))
    };
    let waiting_owner = snapshot();
    assert_eq!(waiting_owner.key, predecessor);
    write(&store, reopen(waiting_owner, ReopenUpdate::Begin))
        .await
        .unwrap();
    let abandoned = snapshot();
    write(&store, reopen(abandoned, ReopenUpdate::Abort))
        .await
        .unwrap();
    let after_abort = snapshot();
    assert_eq!(after_abort.key.revision, predecessor.revision + 1);
    assert_eq!(after_abort.key.life, predecessor.life);
    refused_write(&store, reopen(abandoned, ReopenUpdate::InstallLife)).await;
    let predecessor = after_abort.key;
    let grant = issuer.grant(&record);
    let wake = WakeReservation {
        operation: Uuid::now_v7(),
        receiver,
        predecessor,
        waiting,
        reservation: grant.id(),
    };
    let claim = Write::ClaimWake {
        person: None,
        wake,
        proof: grant.proof(),
    };
    let current = InputOwner {
        reservation: Some(grant.id()),
        revision: predecessor.revision + 1,
        ..predecessor
    };
    write(&store, claim.clone()).await.unwrap();
    let assert_wait = |owner: InputOwner, phase: &str, charged: bool| {
        store
            .read_blocking(|conn| {
                let state = conn.query_row(
                    "SELECT revision, life_id, reservation_id, phase, slot_held,
                        turn_life_id, turn_id, turn_revision, wait_id
                 FROM broker_delivery_turn_owners WHERE session_id = ?1",
                    [receiver.as_uuid()],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, Uuid>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, bool>(4)?,
                            row.get::<_, i64>(5)?,
                            row.get::<_, Uuid>(6)?,
                            row.get::<_, i64>(7)?,
                            row.get::<_, Uuid>(8)?,
                        ))
                    },
                )?;
                assert_eq!(
                    state,
                    (
                        owner.revision,
                        owner.life,
                        owner.reservation.unwrap().as_uuid(),
                        phase.to_owned(),
                        charged,
                        waiting.stamp.life,
                        waiting.stamp.turn.as_uuid(),
                        waiting.stamp.revision,
                        waiting.wait
                    )
                );
                Ok(())
            })
            .unwrap();
    };
    assert_wait(current, "reserved", true);
    write(&store, reopen(snapshot(), ReopenUpdate::Begin))
        .await
        .unwrap();
    write(&store, reopen(snapshot(), ReopenUpdate::InstallLife))
        .await
        .unwrap();
    let current = snapshot().key;
    assert_eq!(current.life, Some(current.revision));
    assert_ne!(current.life, Some(waiting.stamp.life));
    assert_wait(current, "reserved", true);
    let operation = Uuid::now_v7();
    let refusal = write(
        &store,
        Write::AcceptOwned {
            operation,
            acceptance: Acceptance {
                parent: receiver,
                target: InputTarget {
                    turn: TurnId::new(),
                    steer: None,
                },
                input: TurnInput::text("synthetic notice"),
                reports: Vec::new(),
            },
            owner: current,
            conditions: InputConditions {
                waiting: Some(waiting),
                deadline: Some(Instant::now()),
                ..InputConditions::default()
            },
        },
    )
    .await;
    assert!(
        matches!(&refusal, Err(StoreError::Refused(reason)) if reason == "reopen_timeout"),
        "{refusal:?}"
    );
    assert!(
        store
            .read_blocking(|conn| acceptance_receipt(conn, operation))
            .unwrap()
            .is_none()
    );
    assert_wait(current, "reserved", true);

    let stale = write(
        &store,
        Write::UndoWake {
            operation: Uuid::now_v7(),
            wake,
            owner: InputOwner {
                life: Some(waiting.stamp.life),
                ..current
            },
        },
    )
    .await;
    assert!(
        matches!(&stale, Err(StoreError::Refused(reason)) if reason == "turn_owner_mismatch"),
        "{stale:?}"
    );
    assert_wait(current, "reserved", true);

    let undo = Write::UndoWake {
        operation: Uuid::now_v7(),
        wake,
        owner: current,
    };
    write(&store, undo.clone()).await.unwrap();
    write(&store, undo).await.unwrap();
    write(&store, claim).await.unwrap();
    let restored = InputOwner {
        revision: current.revision + 1,
        life: current.life,
        ..predecessor
    };
    assert_wait(restored, "waiting", false);

    let next_grant = issuer.grant(&record);
    let next_wake = WakeReservation {
        operation: Uuid::now_v7(),
        predecessor: restored,
        reservation: next_grant.id(),
        ..wake
    };
    write(
        &store,
        Write::ClaimWake {
            person: None,
            wake: next_wake,
            proof: next_grant.proof(),
        },
    )
    .await
    .unwrap();
    let next_owner = InputOwner {
        reservation: Some(next_grant.id()),
        revision: restored.revision + 1,
        ..restored
    };
    let input = Acceptance {
        parent: receiver,
        target: InputTarget {
            turn: TurnId::new(),
            steer: None,
        },
        input: TurnInput::text("synthetic retry notice"),
        reports: Vec::new(),
    };
    let accept = |operation, waiting| Write::AcceptOwned {
        operation,
        acceptance: input.clone(),
        owner: next_owner,
        conditions: InputConditions {
            waiting: Some(waiting),
            ..InputConditions::default()
        },
    };
    refused_write(
        &store,
        accept(
            Uuid::now_v7(),
            WaitingTurn {
                wait: Uuid::now_v7(),
                ..waiting
            },
        ),
    )
    .await;
    assert_wait(next_owner, "reserved", true);
    let accepted = Uuid::now_v7();
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            accepted,
            input.clone(),
            next_owner,
            InputConditions {
                waiting: Some(waiting),
                ..InputConditions::default()
            },
            || true
        )
        .await,
        cutover::InputCommit::Committed
    );
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            accepted,
            input.clone(),
            next_owner,
            InputConditions {
                waiting: Some(waiting),
                ..InputConditions::default()
            },
            || false
        )
        .await,
        cutover::InputCommit::Committed
    );
    let committed = snapshot();
    let reopen_refusal = write(&store, reopen(committed, ReopenUpdate::Begin)).await;
    assert!(
        matches!(&reopen_refusal, Err(StoreError::Refused(reason)) if reason == "receiver_busy"),
        "{reopen_refusal:?}"
    );
    assert_eq!(snapshot(), committed);
    refused_write(
        &store,
        Write::UndoWake {
            operation: Uuid::now_v7(),
            wake: next_wake,
            owner: next_owner,
        },
    )
    .await;
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, accepted)?, Some(input.clone()));
            assert!(conn.query_row(
                "SELECT phase = 'input_committed' AND slot_held = 1 AND life_id = ?2
                AND turn_life_id = ?2 AND turn_id = ?3 AND turn_revision = ?4 AND wait_id IS NULL
             FROM broker_delivery_turn_owners WHERE session_id = ?1",
                params![
                    receiver.as_uuid(),
                    next_owner.life,
                    input.target.turn.as_uuid(),
                    next_owner.revision
                ],
                |row| row.get::<_, bool>(0),
            )?);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn reservation_replacement_commit_wins_before_old_input_acceptance() {
    unused_reservation_acceptance_order(false).await;
}

#[tokio::test]
async fn committed_input_blocks_unused_reservation_replacement() {
    unused_reservation_acceptance_order(true).await;
}

async fn unused_reservation_acceptance_order(acceptance_first: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child, reporter) = (SessionId::new(), SessionId::new(), SessionId::new());
    let conn = fixture(&path, 28, &[parent, child, reporter]);
    drop(conn);
    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let owner = |session| {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    write(
        &store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: child,
            expected: owner(child),
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    let active = record(parent, child, 1, DelegationStatus::Running);
    let grant = issuer.grant(&active);
    let start = owner(child).key;
    let parent_incarnation = owner(parent).key.incarnation;
    write(
        &store,
        Write::StartOwned {
            operation: Uuid::now_v7(),
            record: active.clone(),
            reservation: grant.proof(),
            reservation_id: grant.id(),
            expected: StartOwner {
                incarnation: start.incarnation,
                revision: start.revision,
                life: start.life,
                parent_incarnation,
                root_incarnation: parent_incarnation,
                predecessor: None,
            },
        },
    )
    .await
    .unwrap();

    let expected = owner(child).key;
    let replacement = issuer.grant(&active);
    let replace = Write::ReplaceUnusedReservation {
        operation: Uuid::now_v7(),
        child,
        expected,
        replacement: replacement.id(),
        proof: replacement.proof(),
    };
    let report = cutover_report(&store, child, reporter).await;
    let input = acceptance(report);
    let operation = Uuid::now_v7();
    let accept = Write::AcceptOwned {
        operation,
        acceptance: input.clone(),
        owner: expected,
        conditions: InputConditions::default(),
    };
    if acceptance_first {
        write(&store, accept).await.unwrap();
        let result = write(&store, replace).await;
        assert!(
            matches!(&result, Err(StoreError::Refused(reason)) if reason == "receiver_busy"),
            "{result:?}"
        );
        let current = owner(child);
        assert_eq!(current.key, expected);
        assert_eq!(current.phase, OwnerPhase::InputCommitted);
        assert_eq!(current.turn.unwrap().turn, input.target.turn);
    } else {
        write(&store, replace.clone()).await.unwrap();
        let current = owner(child);
        assert_eq!(current.key.reservation, Some(replacement.id()));
        assert_eq!(current.key.revision, expected.revision + 1);
        assert!(current.slot_held);
        assert!(current.turn.is_none());
        let result = write(&store, accept).await;
        assert!(
            matches!(&result, Err(StoreError::Refused(reason)) if reason == "reservation_stale"),
            "{result:?}"
        );
        write(&store, replace).await.unwrap();
        assert_eq!(owner(child), current);
    }
    store
        .read_blocking(|conn| {
            assert_eq!(
                generation(conn, GenerationId::from(&active))?
                    .unwrap()
                    .reservation,
                Some(grant.id())
            );
            assert_eq!(
                acceptance_receipt(conn, operation)?,
                acceptance_first.then_some(input)
            );
            assert_eq!(
                generation(conn, report)?.unwrap().accepted_by,
                acceptance_first.then_some(operation)
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn owned_acceptance_rolls_back_when_the_reservation_was_replaced() {
    use fleet_core::event::TurnInput;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let root = SessionId::new();
    let receiver = SessionId::new();
    let child = SessionId::new();
    let attempt = ReservationId::new();
    let successor = ReservationId::new();
    let conn = fixture(&path, 28, &[root, receiver, child]);
    let handoff = HandoffInput {
        due: ItemId::new(),
        echo: ItemId::new(),
    };
    let followup = Uuid::now_v7();
    conn.execute(
        "UPDATE sessions SET data = json_set(data, '$.handoff', json_object('due', ?2))
         WHERE id = ?1",
        params![receiver.as_bytes(), handoff.due.to_string()],
    )
    .unwrap();
    let conditions = InputConditions {
        handoff: Some(handoff),
        followups: Arc::from([followup]),
        ..InputConditions::default()
    };
    let followup_state = |conn: &Connection| -> Result<String> {
        Ok(conn.query_row(
            "SELECT outcome FROM broker_delivery_owner_operations WHERE operation_id = ?1",
            [followup],
            |row| row.get(0),
        )?)
    };
    let stored_echo = |conn: &Connection| -> Result<Option<String>> {
        Ok(conn.query_row(
            "SELECT json_extract(data, '$.handoff.due_sent') FROM sessions WHERE id = ?1",
            [receiver.as_bytes()],
            |row| row.get(0),
        )?)
    };
    let incarnation = |session: SessionId| -> i64 {
        conn.query_row(
            "SELECT session_incarnation FROM broker_delivery_turn_owners WHERE session_id = ?1",
            [session.as_bytes()],
            |row| row.get(0),
        )
        .unwrap()
    };
    let expected = InputOwner {
        incarnation: incarnation(receiver),
        parent: Some(root),
        parent_incarnation: Some(incarnation(root)),
        reservation: Some(attempt),
        generation: Some(1),
        revision: 1,
        life: Some(1),
    };
    let active = record(root, receiver, 1, DelegationStatus::Running);
    let report = record(receiver, child, 1, DelegationStatus::Completed);
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data, report, operation)
         VALUES (?1, ?2, 1, 'active', ?3, 0, NULL), (?2, ?4, 1, 'settled', ?5, 1, ?6)",
        params![root.as_bytes(), receiver.as_bytes(), serde_json::to_string(&active).unwrap(),
            child.as_bytes(), serde_json::to_string(&report).unwrap(), Uuid::now_v7()],
    ).unwrap();
    conn.execute(
        "UPDATE broker_delivery_turn_owners SET phase = 'reserved', parent_id = ?2, root_id = ?2,
         parent_incarnation = ?3, root_incarnation = ?3, generation = 1, reservation_id = ?4,
         slot_held = 1, revision = 2, life_id = 1 WHERE session_id = ?1",
        params![
            receiver.as_bytes(),
            root.as_bytes(),
            incarnation(root),
            successor.as_bytes()
        ],
    )
    .unwrap();
    drop(conn);

    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    write(
        &store,
        Write::HoldFollowup {
            id: followup,
            sender: root,
            target: receiver,
        },
    )
    .await
    .unwrap();
    let operation = Uuid::now_v7();
    let report_id = GenerationId::from(&report);
    let mut input = TurnInput::text("synthetic notice with handoff context");
    input.meta.set_echo(handoff.echo);
    let acceptance = Acceptance {
        parent: receiver,
        target: InputTarget {
            turn: TurnId::new(),
            steer: None,
        },
        input,
        reports: vec![report_id],
    };
    let stale = write(
        &store,
        Write::AcceptOwned {
            operation,
            owner: expected,
            acceptance: acceptance.clone(),
            conditions: conditions.clone(),
        },
    )
    .await;
    assert!(
        matches!(&stale, Err(StoreError::Refused(reason)) if reason == "reservation_stale"),
        "{stale:?}"
    );
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            operation,
            acceptance.clone(),
            expected,
            conditions.clone(),
            || true
        )
        .await,
        cutover::InputCommit::Refused("reservation_stale".into()),
        "the writer's exact refusal must reach the caller"
    );
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert!(generation(conn, report_id)?.unwrap().accepted_by.is_none());
            assert_eq!(stored_echo(conn)?, None);
            assert_eq!(followup_state(conn)?, "held");
            Ok(())
        })
        .unwrap();

    let owner = InputOwner {
        reservation: Some(successor),
        revision: 2,
        ..expected
    };
    let stale_debt = write(
        &store,
        Write::AcceptOwned {
            operation,
            owner,
            acceptance: acceptance.clone(),
            conditions: InputConditions {
                handoff: Some(HandoffInput {
                    due: ItemId::new(),
                    ..handoff
                }),
                ..conditions.clone()
            },
        },
    )
    .await;
    assert!(
        matches!(stale_debt, Err(StoreError::Refused(reason)) if reason == "handoff_debt_changed")
    );
    let mixed = Write::AcceptOwned {
        operation,
        owner,
        conditions: conditions.clone(),
        acceptance: Acceptance {
            reports: vec![
                report_id,
                GenerationId {
                    generation: 2,
                    ..report_id
                },
            ],
            ..acceptance.clone()
        },
    };
    refused_write(&store, mixed).await;
    store
        .read_blocking(|conn| {
            let phase: String = conn.query_row(
                "SELECT phase FROM broker_delivery_turn_owners WHERE session_id = ?1",
                [receiver.as_bytes()],
                |row| row.get(0),
            )?;
            assert_eq!(phase, "reserved");
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert!(generation(conn, report_id)?.unwrap().accepted_by.is_none());
            assert_eq!(stored_echo(conn)?, None);
            assert_eq!(followup_state(conn)?, "held");
            Ok(())
        })
        .unwrap();

    let operation = Uuid::now_v7();
    let accepted = Write::AcceptOwned {
        operation,
        owner,
        acceptance: acceptance.clone(),
        conditions: conditions.clone(),
    };
    write(&store, accepted.clone()).await.unwrap();
    write(&store, accepted).await.unwrap();
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            operation,
            acceptance.clone(),
            expected,
            conditions.clone(),
            || false
        )
        .await,
        cutover::InputCommit::Rejected,
        "an identical input receipt is not proof of the stale owner's acceptance"
    );
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            operation,
            acceptance.clone(),
            owner,
            conditions.clone(),
            || false
        )
        .await,
        cutover::InputCommit::Committed,
        "the exact committed ownership verdict survives loss of the live claim"
    );
    assert_eq!(
        cutover::commit_owned_input(
            &store,
            operation,
            acceptance.clone(),
            owner,
            InputConditions::default(),
            || false
        )
        .await,
        cutover::InputCommit::Rejected,
        "a receipt for input with handoff is not proof for input without it"
    );
    let mismatch = write(
        &store,
        Write::AcceptOwned {
            operation,
            owner: expected,
            acceptance: acceptance.clone(),
            conditions,
        },
    )
    .await;
    assert!(matches!(mismatch, Err(StoreError::Refused(reason)) if reason == "operation_mismatch"));
    cutover::recover_held_followups(&store).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(followup_state(conn)?, "admitted");
            assert!(crate::items::get(conn, root, ItemId::from_uuid(followup))?.is_none());
            assert_eq!(stored_echo(conn)?, Some(handoff.echo.to_string()));
            assert_eq!(
                acceptance_receipt(conn, operation)?,
                Some(acceptance.clone())
            );
            assert_eq!(
                generation(conn, report_id)?.unwrap().accepted_by,
                Some(operation)
            );
            let claimed: (String, Uuid, i64, i64) = conn.query_row(
                "SELECT phase, turn_id, turn_revision, turn_life_id
             FROM broker_delivery_turn_owners WHERE session_id = ?1",
                [receiver.as_bytes()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            assert_eq!(
                claimed,
                (
                    "input_committed".into(),
                    acceptance.target.turn.as_uuid(),
                    owner.revision,
                    owner.life.unwrap()
                )
            );
            Ok(())
        })
        .unwrap();

    let turn = TurnStamp {
        life: owner.life.unwrap(),
        turn: acceptance.target.turn,
        revision: owner.revision,
    };
    let submit = DispatchOwner {
        operation: Uuid::now_v7(),
        session: receiver,
        owner,
        turn,
        attempt: DispatchAttempt::First,
        update: DispatchUpdate::Submit,
    };
    write(&store, Write::DispatchOwner(Box::new(submit)))
        .await
        .unwrap();
    let end = Write::EndOwner(Box::new(EndOwner {
        operation: Uuid::now_v7(),
        session: receiver,
        owner,
        turn,
        evidence: EndEvidence::DefinitelyUnsent(Some(DispatchAttempt::First)),
        disposition: EndDisposition::Settle {
            record: Box::new(record(root, receiver, 1, DelegationStatus::Failed)),
            report: true,
        },
    }));
    refused_write(&store, end.clone()).await;
    assert_eq!(
        store.read_blocking(stored_echo).unwrap(),
        Some(handoff.echo.to_string()),
        "a submission claim is not refusal evidence"
    );
    write(
        &store,
        Write::DispatchOwner(Box::new(DispatchOwner {
            operation: Uuid::now_v7(),
            update: DispatchUpdate::Resolve(DispatchVerdict::DefinitelyRefused),
            ..submit
        })),
    )
    .await
    .unwrap();
    write(&store, end).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                stored_echo(conn)?,
                None,
                "the exact refusal leaves the context owed"
            );
            assert_eq!(
                conn.query_row(
                    "SELECT json_extract(data, '$.handoff.due') FROM sessions WHERE id = ?1",
                    [receiver.as_bytes()],
                    |row| row.get::<_, String>(0),
                )?,
                handoff.due.to_string()
            );
            assert_eq!(
                generation(conn, report_id)?.unwrap().accepted_by,
                Some(operation)
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

async fn keyed_input(
    store: &Store,
    session: SessionId,
    owner: InputOwner,
    operation: Uuid,
    turn: TurnId,
    text: &str,
) -> cutover::InputCommit {
    cutover::commit_owned_input(
        store,
        operation,
        Acceptance {
            parent: session,
            target: InputTarget { turn, steer: None },
            input: TurnInput::text(text),
            reports: Vec::new(),
        },
        owner,
        InputConditions {
            send: Some(SendBinding {
                hosted: false,
                hosted_message: None,
                key: [7; 32],
                request: ownership::fingerprint(text).unwrap(),
            }),
            ..InputConditions::default()
        },
        || true,
    )
    .await
}

#[tokio::test]
async fn keyed_input_binding_failure_rolls_back_the_input_and_owner() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    drop(fixture(&path, 36, &[session]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let owner = install_input_life(&store, session).await;
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_key BEFORE INSERT ON broker_delivery_owner_operations
         WHEN NEW.person_key IS NOT NULL BEGIN SELECT RAISE(ABORT, 'key failed'); END;
         CREATE TRIGGER fail_late_key BEFORE UPDATE OF person_key ON broker_delivery_owner_operations
         WHEN NEW.person_key IS NOT NULL BEGIN SELECT RAISE(ABORT, 'key failed'); END;",
    )
    .unwrap();
    let operation = Uuid::now_v7();
    let result = keyed_input(&store, session, owner, operation, TurnId::new(), "one").await;
    assert!(acceptance_receipt(&db, operation).unwrap().is_none());
    let current = owner_snapshot(&db, session).unwrap().unwrap();
    assert_eq!(current.phase, OwnerPhase::Idle);
    let verdict = person_verdict(&db, session, [7; 32], [0; 32]).unwrap();
    assert!(verdict.is_none());
    assert_eq!(result, cutover::InputCommit::Rejected);
    close(store).await;
}

#[tokio::test]
async fn keyed_input_replays_only_its_receiver_and_request_until_seven_days_after_end() {
    use cutover::InputCommit;
    use ownership::wake::person_verdict_at;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (first, second) = (SessionId::new(), SessionId::new());
    drop(fixture(&path, 36, &[first, second]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let db = Connection::open(&path).unwrap();
    let request = ownership::fingerprint("one").unwrap();
    let lookup = |session| person_verdict(&db, session, [7; 32], request).unwrap();
    for session in [first, second] {
        let owner = install_input_life(&store, session).await;
        let operation = Uuid::now_v7();
        let turn = TurnId::new();
        assert!(lookup(session).is_none());
        assert_eq!(
            keyed_input(&store, session, owner, operation, turn, "one").await,
            InputCommit::Committed
        );
        assert!(matches!(lookup(session), Some(PersonVerdict::Unknown)));
        let changed = ownership::fingerprint("two").unwrap();
        assert!(matches!(
            person_verdict(&db, session, [7; 32], changed).unwrap(),
            Some(PersonVerdict::Mismatch)
        ));
        let stamp = owner_snapshot(&db, session).unwrap().unwrap().turn.unwrap();
        let dispatch = DispatchOwner {
            operation: Uuid::now_v7(),
            session,
            owner,
            turn: stamp,
            attempt: DispatchAttempt::First,
            update: DispatchUpdate::Submit,
        };
        write(&store, Write::DispatchOwner(Box::new(dispatch)))
            .await
            .unwrap();
        if session == second {
            write_cmd(&store, WriteCmd::ConfirmPersonStart(session, turn))
                .await
                .unwrap();
        }
        let end = EndOwner {
            operation: Uuid::now_v7(),
            session,
            owner,
            turn: stamp,
            evidence: EndEvidence::Confirmed(DispatchAttempt::First),
            disposition: EndDisposition::Idle,
        };
        write(&store, Write::EndOwner(Box::new(end))).await.unwrap();
        if session == first {
            assert!(matches!(lookup(session), Some(PersonVerdict::Unknown)));
        } else {
            assert!(matches!(lookup(session), Some(PersonVerdict::Sent(id)) if id == turn));
        }
    }
    write_cmd(&store, WriteCmd::DeleteSession(first))
        .await
        .unwrap();
    assert!(lookup(first).is_none());
    let owner = owner_snapshot(&db, second).unwrap().unwrap().key;
    let operation = Uuid::now_v7();
    let turn = TurnId::new();
    let retry = || keyed_input(&store, second, owner, operation, turn, "two");
    assert!(matches!(retry().await, InputCommit::Refused(_)));
    assert!(acceptance_receipt(&db, operation).unwrap().is_none());
    let ended: i64 = db
        .query_row(
            "SELECT person_ended_at FROM broker_delivery_owner_operations WHERE person_key IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let expiry = ended + 604_800_000;
    let at = |now| person_verdict_at(&db, second, [7; 32], request, Timestamp(now)).unwrap();
    assert!(matches!(at(expiry - 1), Some(PersonVerdict::Sent(_))));
    assert!(at(expiry).is_none());
    db.execute(
        "UPDATE broker_delivery_owner_operations SET person_ended_at = 1 WHERE person_key IS NOT NULL",
        [],
    )
    .unwrap();
    assert_eq!(retry().await, InputCommit::Committed);
    assert!(matches!(lookup(second), Some(PersonVerdict::Mismatch)));
    close(store).await;
}

#[tokio::test]
async fn a_send_key_is_free_only_after_a_proved_unsent_end() {
    use DispatchVerdict::{DefinitelyRefused as Refused, Unknown};
    use EndEvidence::{DefinitelyUnsent, RestartCessation};
    let attempts = [DispatchAttempt::First, DispatchAttempt::Retry];
    for (verdicts, case, free) in [
        (&[Some(Refused)][..], "", true),
        (&[Some(Refused), Some(Refused)][..], "", true),
        (&[Some(Refused)][..], "start before the end", false),
        (&[Some(Refused)][..], "start after the end", false),
        (&[Some(Refused)][..], "hosted", false),
        (&[Some(Unknown)][..], "", false),
        (&[Some(Refused), Some(Unknown)][..], "", false),
        (&[None][..], "", false),
    ] {
        let last = attempts[verdicts.len() - 1];
        let unsent = DefinitelyUnsent(Some(last));
        let refused = verdicts.last() == Some(&Some(Refused));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let (store, mut claim) = accepted_dispatch_fixture(&path).await;
        let turn = claim.turn.turn;
        let db = Connection::open(&path).unwrap();
        let bind = "UPDATE broker_delivery_owner_operations SET person_key = zeroblob(32),
                    person_turn = ?1 WHERE kind = 'accept_input'";
        assert_eq!(db.execute(bind, [turn.as_uuid()]).unwrap(), 1);
        if case == "hosted" {
            let key = crate::kv::hosted_message_key(claim.session, turn);
            let bind = "INSERT INTO kv(key, value) VALUES (?1, CAST('msg' AS BLOB))";
            assert_eq!(db.execute(bind, [key]).unwrap(), 1);
        }
        let submit = claim.update;
        for (attempt, verdict) in attempts.into_iter().zip(verdicts) {
            claim.attempt = attempt;
            for update in [Some(submit), verdict.map(DispatchUpdate::Resolve)] {
                let Some(update) = update else { continue };
                (claim.operation, claim.update) = (Uuid::now_v7(), update);
                let change = Write::DispatchOwner(Box::new(claim));
                write(&store, change).await.unwrap();
            }
        }
        let mut end = EndOwner {
            operation: Uuid::now_v7(),
            session: claim.session,
            owner: claim.owner,
            turn: claim.turn,
            evidence: unsent,
            disposition: EndDisposition::Idle,
        };
        if !refused {
            refused_write(&store, Write::EndOwner(Box::new(end.clone()))).await;
            end.evidence = RestartCessation(last);
        }
        let start = || write_cmd(&store, WriteCmd::ConfirmPersonStart(claim.session, turn));
        if case == "start before the end" {
            start().await.unwrap();
        }
        let end = Write::EndOwner(Box::new(end));
        write(&store, end).await.unwrap();
        if case == "start after the end" {
            start().await.unwrap();
        }
        let found = person_wake_session(&db, [0; 32]).unwrap();
        assert_eq!(found.is_none(), free, "{verdicts:?}, {case}");
        close(store).await;
    }
}

#[tokio::test]
async fn dispatch_permission_is_exact_and_is_not_reissued_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, claim) = accepted_dispatch_fixture(&path).await;
    let submit = |claim| WriteCmd::BrokerDelivery(Box::new(Write::DispatchOwner(Box::new(claim))));

    let stale = DispatchOwner {
        turn: TurnStamp {
            turn: TurnId::new(),
            ..claim.turn
        },
        ..claim
    };
    assert!(matches!(
        store.write(submit(stale)).await,
        Err(StoreError::Refused(reason)) if reason == "turn_owner_mismatch"
    ));
    assert_eq!(store.write(submit(claim)).await.unwrap().rows, 1);
    close(store).await;

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let owner = store
        .read(move |conn| owner_snapshot(conn, claim.session))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::Submitting);
    assert_eq!(owner.turn, Some(claim.turn));
    assert_eq!(
        store
            .read(move |conn| dispatch_receipt_matches(conn, claim))
            .await
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        store
            .read(move |conn| dispatch_receipt_matches(conn, stale))
            .await
            .unwrap(),
        Some(false)
    );
    assert_eq!(store.write(submit(claim)).await.unwrap().rows, 0);
    assert!(matches!(
        store.write(submit(DispatchOwner {
            operation: Uuid::now_v7(),
            ..claim
        })).await,
        Err(StoreError::Refused(reason)) if reason == "dispatch_attempt_already_claimed"
    ));
    close(store).await;
}

#[tokio::test]
async fn dispatch_retry_requires_the_exact_definite_refusal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, claim) = accepted_dispatch_fixture(&path).await;
    let dispatch = |claim| Write::DispatchOwner(Box::new(claim));
    let retry = DispatchOwner {
        operation: Uuid::now_v7(),
        attempt: DispatchAttempt::Retry,
        ..claim
    };
    assert!(matches!(
        write(&store, dispatch(retry)).await,
        Err(StoreError::Refused(reason)) if reason == "dispatch_retry_not_proven"
    ));
    write(&store, dispatch(claim)).await.unwrap();
    assert!(matches!(
        write(&store, dispatch(retry)).await,
        Err(StoreError::Refused(reason)) if reason == "dispatch_retry_not_proven"
    ));
    let refusal = DispatchOwner {
        operation: Uuid::now_v7(),
        update: DispatchUpdate::Resolve(DispatchVerdict::DefinitelyRefused),
        ..claim
    };
    write(&store, dispatch(refusal)).await.unwrap();
    assert_eq!(
        store
            .read(move |conn| dispatch_receipt_matches(conn, refusal))
            .await
            .unwrap(),
        Some(true)
    );
    write(&store, dispatch(retry)).await.unwrap();
    assert!(matches!(
        write(&store, dispatch(DispatchOwner { operation: Uuid::now_v7(), ..refusal })).await,
        Err(StoreError::Refused(reason)) if reason == "turn_owner_mismatch"
    ));
    write(
        &store,
        dispatch(DispatchOwner {
            operation: Uuid::now_v7(),
            update: DispatchUpdate::Resolve(DispatchVerdict::Unknown),
            ..retry
        }),
    )
    .await
    .unwrap();
    let owner = store
        .read(move |conn| owner_snapshot(conn, claim.session))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::Unresolved);
    assert_eq!(owner.turn, Some(claim.turn));
    assert!(matches!(
        write(&store, dispatch(DispatchOwner { operation: Uuid::now_v7(), ..retry })).await,
        Err(StoreError::Refused(reason)) if reason == "dispatch_attempt_already_claimed"
    ));
    close(store).await;
}

#[tokio::test]
async fn uncharged_timeout_retires_its_stamp_without_proving_non_submission() {
    let directory = tempfile::tempdir().unwrap();
    let (store, claim) = accepted_dispatch_fixture(&directory.path().join("fleet.db")).await;
    let dispatch = |claim| Write::DispatchOwner(Box::new(claim));
    write(&store, dispatch(claim)).await.unwrap();
    let timeout = DispatchOwner {
        operation: Uuid::now_v7(),
        update: DispatchUpdate::Resolve(DispatchVerdict::RetireUnchargedUnknown),
        ..claim
    };
    write(&store, dispatch(timeout)).await.unwrap();
    let (idle, verdict) = store
        .read(move |conn| {
            Ok((
                owner_snapshot(conn, claim.session)?.unwrap(),
                conn.query_row(
                    "SELECT outcome FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                    [timeout.operation],
                    |row| row.get::<_, String>(0),
                )?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(verdict, "submission_unknown");
    assert_eq!(idle.phase, OwnerPhase::Idle);
    assert!(idle.turn.is_none());
    assert!(idle.key.revision > claim.owner.revision);

    let next = TurnId::new();
    write(
        &store,
        Write::AcceptOwned {
            operation: Uuid::now_v7(),
            acceptance: Acceptance {
                parent: claim.session,
                target: InputTarget {
                    turn: next,
                    steer: None,
                },
                input: TurnInput::text("new input after unknown delivery"),
                reports: Vec::new(),
            },
            owner: idle.key,
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    write(&store, dispatch(timeout)).await.unwrap();
    let old_end = EndOwner {
        operation: Uuid::now_v7(),
        session: claim.session,
        owner: claim.owner,
        turn: claim.turn,
        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
        disposition: EndDisposition::Idle,
    };
    refused_write(&store, Write::EndOwner(Box::new(old_end))).await;
    let current = store
        .read_blocking(|conn| owner_snapshot(conn, claim.session))
        .unwrap()
        .unwrap();
    assert_eq!(current.turn.unwrap().turn, next);
    assert_eq!(current.phase, OwnerPhase::InputCommitted);
    close(store).await;
}

#[tokio::test]
async fn owned_end_before_transport_reply_retires_only_its_exact_turn() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, claim) = accepted_dispatch_fixture(&path).await;
    let send = |claim| Write::DispatchOwner(Box::new(claim));
    let end = |end| Write::EndOwner(Box::new(end));
    let finish = EndOwner {
        operation: Uuid::now_v7(),
        session: claim.session,
        owner: claim.owner,
        turn: claim.turn,
        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
        disposition: EndDisposition::Idle,
    };
    write(&store, send(claim)).await.unwrap();
    let refused = EndOwner {
        operation: Uuid::now_v7(),
        evidence: EndEvidence::DefinitelyUnsent(Some(DispatchAttempt::First)),
        ..finish.clone()
    };
    assert!(
        matches!(write(&store, end(refused)).await, Err(StoreError::Refused(reason)) if reason == "end_unconfirmed")
    );
    write(&store, end(finish.clone())).await.unwrap();
    let idle = store
        .read_blocking(|conn| owner_snapshot(conn, claim.session))
        .unwrap()
        .unwrap();
    assert_eq!(idle.phase, OwnerPhase::Idle);
    assert!(idle.turn.is_none());
    assert!(idle.key.revision > claim.owner.revision);
    assert!(matches!(
        write(
            &store,
            send(DispatchOwner {
                operation: Uuid::now_v7(),
                update: DispatchUpdate::Resolve(DispatchVerdict::Sent),
                ..claim
            })
        )
        .await,
        Err(StoreError::Refused(_))
    ));
    let successor_turn = TurnId::new();
    write(
        &store,
        Write::AcceptOwned {
            operation: Uuid::now_v7(),
            acceptance: Acceptance {
                parent: claim.session,
                target: InputTarget {
                    turn: successor_turn,
                    steer: None,
                },
                input: TurnInput::text("the successor"),
                reports: Vec::new(),
            },
            owner: idle.key,
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    write(&store, end(finish.clone())).await.unwrap();
    assert!(matches!(
        write(
            &store,
            end(EndOwner {
                operation: Uuid::now_v7(),
                ..finish
            })
        )
        .await,
        Err(StoreError::Refused(_))
    ));
    let current = store
        .read_blocking(|conn| owner_snapshot(conn, claim.session))
        .unwrap()
        .unwrap();
    assert_eq!(current.phase, OwnerPhase::InputCommitted);
    assert_eq!(current.key, idle.key);
    assert_eq!(current.turn.unwrap().turn, successor_turn);
    close(store).await;
}

async fn charged_reservation_fixture(
    path: &Path,
) -> (Store, ReservationIssuer, Delegation, OwnerSnapshot) {
    let (parent, child) = (SessionId::new(), SessionId::new());
    drop(fixture(path, 28, &[parent, child]));
    let (store, issuer) = open_reserved(path);
    cutover::activate_store(&store).await.unwrap();
    let read_owner = |session| {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    let running = record(parent, child, 1, DelegationStatus::Running);
    let grant = issuer.grant(&running);
    let before = read_owner(child);
    write(
        &store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: child,
            expected: before,
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    let before = read_owner(child).key;
    let parent_incarnation = read_owner(parent).key.incarnation;
    write(
        &store,
        Write::StartOwned {
            operation: Uuid::now_v7(),
            record: running.clone(),
            reservation: grant.proof(),
            reservation_id: grant.id(),
            expected: StartOwner {
                incarnation: before.incarnation,
                revision: before.revision,
                life: before.life,
                parent_incarnation,
                root_incarnation: parent_incarnation,
                predecessor: None,
            },
        },
    )
    .await
    .unwrap();
    let reserved = read_owner(child);
    (store, issuer, running, reserved)
}

async fn charged_input_fixture(
    path: &Path,
) -> (Store, ReservationIssuer, Delegation, OwnerSnapshot) {
    let (store, issuer, running, reserved) = charged_reservation_fixture(path).await;
    let child = running.child;
    let turn = TurnId::new();
    write(
        &store,
        Write::AcceptOwned {
            operation: Uuid::now_v7(),
            acceptance: Acceptance {
                parent: child,
                target: InputTarget { turn, steer: None },
                input: TurnInput::text("complete one delegation"),
                reports: Vec::new(),
            },
            owner: reserved.key,
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    let before_end = store
        .read_blocking(|conn| owner_snapshot(conn, child))
        .unwrap()
        .unwrap();
    (store, issuer, running, before_end)
}

#[tokio::test]
async fn reopen_marker_restart_clears_an_unreserved_begin_without_rolling_back_revision() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    drop(fixture(&path, 28, &[session]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let snapshot = |store: &Store| {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    let idle = snapshot(&store);
    assert_eq!(idle.phase, OwnerPhase::Idle);
    assert!(!idle.slot_held && idle.turn.is_none() && idle.key.reservation.is_none());
    let reopen = |expected, update| {
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session,
            expected,
            update,
        }))
    };
    write(&store, reopen(idle, ReopenUpdate::Begin))
        .await
        .unwrap();
    let begun = snapshot(&store);
    assert!(begun.reopening);
    assert_eq!(begun.key.revision, idle.key.revision + 1);
    close(store).await;

    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    for now in [Timestamp(20), Timestamp(30)] {
        let errors = cutover::recover_generations_after_restart(&store, import, now, [])
            .await
            .unwrap();
        assert_eq!(errors, []);
        assert_eq!(
            snapshot(&store),
            OwnerSnapshot {
                reopening: false,
                ..begun
            }
        );
    }
    write(&store, reopen(snapshot(&store), ReopenUpdate::Begin))
        .await
        .unwrap();
    let newer = snapshot(&store);
    assert_eq!(newer.key.revision, begun.key.revision + 1);
    write(&store, reopen(begun, ReopenUpdate::Abort))
        .await
        .unwrap();
    assert_eq!(snapshot(&store), newer);
    write(&store, reopen(newer, ReopenUpdate::InstallLife))
        .await
        .unwrap();
    assert_eq!(snapshot(&store).key.life, Some(newer.key.revision));
    close(store).await;
}

#[tokio::test]
async fn reopen_marker_abort_preserves_a_racing_provider_observation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    drop(fixture(&path, 28, &[session]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let snapshot = || {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    let reopen = |expected, update| {
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session,
            expected,
            update,
        }))
    };
    write(&store, reopen(snapshot(), ReopenUpdate::InstallFreshLife))
        .await
        .unwrap();
    write(&store, reopen(snapshot(), ReopenUpdate::Begin))
        .await
        .unwrap();
    let begun = snapshot();
    assert!(begun.reopening);
    let turn = TurnId::new();
    write(
        &store,
        Write::ProviderFence(Box::new(ProviderFence {
            operation: Uuid::now_v7(),
            session,
            owner: begun.key,
            turn,
            update: ProviderFenceUpdate::Start(None),
        })),
    )
    .await
    .unwrap();
    let observed = snapshot();
    assert_eq!(observed.provider_fence, Some(turn.as_uuid()));
    refused_write(&store, reopen(begun, ReopenUpdate::InstallLife)).await;
    let abort = reopen(begun, ReopenUpdate::Abort);
    for _ in 0..2 {
        write(&store, abort.clone()).await.unwrap();
        assert_eq!(
            snapshot(),
            OwnerSnapshot {
                reopening: false,
                ..observed
            }
        );
    }
    close(store).await;
}

#[tokio::test]
async fn reopen_marker_clears_when_exact_settlement_wins_before_install() {
    let directory = tempfile::tempdir().unwrap();
    for waiting in [false, true] {
        let path = directory
            .path()
            .join(if waiting { "wait.db" } else { "reserved.db" });
        let (store, running, wait) = if waiting {
            let (store, _issuer, record, accepted) = charged_input_fixture(&path).await;
            let turn = accepted.turn.unwrap();
            let wait = Uuid::now_v7();
            write(
                &store,
                Write::DispatchOwner(Box::new(DispatchOwner {
                    operation: Uuid::now_v7(),
                    session: record.child,
                    owner: accepted.key,
                    turn,
                    attempt: DispatchAttempt::First,
                    update: DispatchUpdate::Submit,
                })),
            )
            .await
            .unwrap();
            write(
                &store,
                Write::EndOwner(Box::new(EndOwner {
                    operation: Uuid::now_v7(),
                    session: record.child,
                    owner: accepted.key,
                    turn,
                    evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                    disposition: EndDisposition::Wait(wait),
                })),
            )
            .await
            .unwrap();
            (store, record, Some((turn, wait)))
        } else {
            let (store, _issuer, record, _) = charged_reservation_fixture(&path).await;
            (store, record, None)
        };
        let session = running.child;
        let snapshot = || {
            store
                .read_blocking(|conn| owner_snapshot(conn, session))
                .unwrap()
                .unwrap()
        };
        let reopen = |expected, update| {
            Write::ReopenOwner(Box::new(ReopenOwner {
                operation: Uuid::now_v7(),
                session,
                expected,
                update,
            }))
        };
        write(&store, reopen(snapshot(), ReopenUpdate::Begin))
            .await
            .unwrap();
        let begun = snapshot();
        assert!(begun.reopening);
        let stopped = record(
            running.parent,
            session,
            running.generation,
            DelegationStatus::Stopped,
        );
        let settlement = if let Some((turn, wait)) = wait {
            Write::EndOwner(Box::new(EndOwner {
                operation: Uuid::now_v7(),
                session,
                owner: begun.key,
                turn,
                evidence: EndEvidence::Waiting(wait),
                disposition: EndDisposition::Settle {
                    record: Box::new(stopped),
                    report: false,
                },
            }))
        } else {
            Write::SettleUnused {
                operation: Uuid::now_v7(),
                record: stopped,
                owner: begun.key,
                report: false,
                restart: false,
            }
        };
        write(&store, settlement).await.unwrap();
        let settled = snapshot();
        assert_eq!(settled.phase, OwnerPhase::Idle);
        assert_eq!(settled.key.revision, begun.key.revision + 1);
        assert!(!settled.reopening && !settled.slot_held && settled.turn.is_none());
        refused_write(&store, reopen(begun, ReopenUpdate::InstallLife)).await;
        write(&store, reopen(settled, ReopenUpdate::Begin))
            .await
            .unwrap();
        let newer = snapshot();
        write(&store, reopen(begun, ReopenUpdate::Abort))
            .await
            .unwrap();
        assert_eq!(snapshot(), newer);
        write(&store, reopen(newer, ReopenUpdate::InstallLife))
            .await
            .unwrap();
        close(store).await;
    }
}

#[tokio::test]
async fn restart_settles_an_unused_charged_start_once() {
    restart_settles_unused(1, "daemon_restarted_not_started", None).await;
    restart_settles_unused(2, "daemon_restarted", Some(true)).await;
}

/// Only run 1 had no task before. A later run keeps the mark of its cut turn.
async fn restart_settles_unused(n: u32, word: &str, mid_turn: Option<bool>) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, _issuer, running, reserved) = charged_reservation_fixture(&path).await;
    let mut key = GenerationId::from(&running);
    key.generation = n;
    assert_eq!(reserved.phase, OwnerPhase::Reserved);
    assert!(reserved.slot_held);
    assert_eq!(reserved.turn, None);
    close(store).await;
    let edit = format!(
        r#"UPDATE sessions SET data = '{{"interrupted":{{"mid_turn":true}}}}';
        UPDATE broker_delivery_turn_owners SET generation = {n} WHERE generation = 1;
        UPDATE broker_delivery_generations SET generation = {n}, data = json_set(data, '$.generation', {n});"#
    );
    let db = Connection::open(&path).unwrap();
    db.execute_batch(&edit).unwrap();

    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    for now in [Timestamp(20), Timestamp(30)] {
        let errors = cutover::recover_generations_after_restart(&store, import, now, [])
            .await
            .unwrap();
        assert_eq!(errors, []);
        store
            .read_blocking(|conn| {
                let owner = owner_snapshot(conn, key.child)?.unwrap();
                assert_eq!(owner.phase, OwnerPhase::Idle);
                assert!(!owner.slot_held);
                let receipt = generation(conn, key)?.unwrap();
                assert_eq!(receipt.state, GenerationState::Settled);
                assert_eq!(receipt.record.status, DelegationStatus::Stopped);
                assert_eq!(receipt.record.reason.as_deref(), Some("daemon_restarted"));
                assert_eq!(receipt.record.updated_at, Timestamp(20));
                assert_eq!(receipt.record.results.len(), 1);
                assert_eq!(receipt.record.results[0].reason.as_deref(), Some(word));
                let mark = "SELECT data ->> '$.interrupted.mid_turn' FROM sessions WHERE id = ?1";
                let mark = conn.query_row(mark, [key.child.as_bytes()], |row| row.get(0))?;
                assert_eq!(mid_turn, mark);
                let reports = unread(conn, key.parent, None, 2)?;
                assert_eq!(reports.len(), 1);
                assert_eq!(reports[0].record, receipt.record);
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

/// The word that the start writes: who tells the parent of a cut run, and if a follow-up is lost.
#[tokio::test]
async fn the_start_marks_the_last_cut_run_and_its_lost_follow_up() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, ..) = charged_input_fixture(&path).await;
    close(store).await;
    let db = Connection::open(&path).unwrap();
    let hold = "INSERT INTO broker_delivery_owner_operations (operation_id, session_id,
        session_incarnation, kind, followup_target) SELECT min(id), min(id), 1, 'held_followup', min(id)
        FROM sessions";
    db.execute(hold, []).unwrap();
    // The row of the delegate, if its turn was cut, its word and time, the follow-up, its runs.
    for (state, cut, word, at, journal, runs, want) in [
        ("running", 0, "", 2, "held", "[1]", "_unsent"),
        ("parked", 1, "", 2, "held", "[1]", "_unsent"),
        ("idle", 0, "", 2, "held", "[1]", "_left_unsent"),
        // 2: cut, and its row has an open usage limit.
        ("parked", 2, "", 2, "held", "[1]", "_left_unsent"),
        ("parked", 0, "_waiting", 2, "held", "[1]", "_waiting_unsent"),
        ("parked", 0, "_again", 2, "held", "[1]", "_again_unsent"),
        ("parked", 1, "", 2, "admitted", "[1]", ""),
        ("idle", 0, "", 1, "held", "[1]", ""),
        ("running", 0, "", 2, "held", "[1,2]", ""),
    ] {
        let (cause, cut) = [("crash", cut), ("usage_limit", 1)][usize::from(cut == 2)];
        db.execute_batch(&format!(
            r#"UPDATE sessions SET state = '{state}', data = '{{"interrupted":{{"cause":"{cause}","mid_turn":{cut}}}}}';
            UPDATE broker_delivery_owner_operations SET outcome = '{journal}' WHERE kind = 'held_followup';
            DELETE FROM broker_delivery_generations;
            INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data, report)
            SELECT sessions.id, sessions.id, value, 'settled', '{{"status":"stopped","results":[{{"reason":
                "daemon_restarted{word}","finished_at":{at}}}]}}', value = 1
            FROM sessions, json_each('{runs}');"#
        ))
        .unwrap();
        for _ in 0..2 {
            cutover::tell_left(&db, Timestamp(1)).unwrap();
            let word = "SELECT group_concat(data ->> '$.results[0].reason') FROM
                (SELECT data FROM broker_delivery_generations WHERE report = 1 ORDER BY child_id)";
            let word: String = db.query_row(word, [], |row| row.get(0)).unwrap();
            // The second delegate is cut in the same way, and no follow-up waited for it.
            let other = want.trim_end_matches("_unsent");
            let want = format!("daemon_restarted{want},daemon_restarted{other}");
            assert_eq!(word, want, "{state} {cut} {at} {journal} {runs}");
        }
    }
}

#[tokio::test]
async fn restart_input_committed_ignores_unsent_continuation_mark() {
    for (continued, expected) in [
        (false, "daemon_restarted"),
        (true, "daemon_restarted_again"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let (store, _issuer, running, accepted) = charged_input_fixture(&path).await;
        let key = GenerationId::from(&running);
        let turn = accepted.turn.unwrap().turn;
        assert_eq!(accepted.phase, OwnerPhase::InputCommitted);
        write_cmd(&store, WriteCmd::ClaimRestartTurn(key.child, turn))
            .await
            .unwrap();
        close(store).await;
        let db = Connection::open(&path).unwrap();
        // A stop writes the mark. After a crash only the state shows the turn.
        let data = serde_json::json!({
            "interrupted": { "mid_turn": continued, "continued": continued }
        })
        .to_string();
        db.execute(
            "UPDATE sessions SET data = ?2, state = 'running' WHERE id = ?1",
            params![key.child.as_bytes(), data],
        )
        .unwrap();

        let store = open(&path);
        let import = cutover::activate_store(&store).await.unwrap();
        for now in [Timestamp(20), Timestamp(30)] {
            let errors = cutover::recover_generations_after_restart(&store, import, now, [])
                .await
                .unwrap();
            assert_eq!(errors, [], "continued={continued}");
            // The delegate went on. The next start does not change this old report.
            db.execute("UPDATE sessions SET state='idle'", []).unwrap();
            store
                .read_blocking(|conn| {
                    let owner = owner_snapshot(conn, key.child)?.unwrap();
                    assert_eq!(owner.phase, OwnerPhase::Idle);
                    assert!(!owner.slot_held && owner.turn.is_none());
                    assert_eq!(crate::sessions::restart_turn(conn, key.child)?, None);
                    let receipt = generation(conn, key)?.unwrap();
                    assert_eq!(receipt.state, GenerationState::Settled);
                    assert_eq!(receipt.record.status, DelegationStatus::Stopped);
                    assert_eq!(
                        receipt.record.reason.as_deref(),
                        Some(expected),
                        "continued={continued}"
                    );
                    // The store accepted the input, and no program got it.
                    assert_eq!(receipt.record.results[0].reason, receipt.record.reason);
                    let reports = unread(conn, key.parent, None, 2)?;
                    assert_eq!(reports.len(), 1);
                    Ok(())
                })
                .unwrap();
        }
        close(store).await;
    }
}

#[tokio::test]
async fn restart_unused_reservation_clears_unsent_continuation_mark() {
    for (continued, expected) in [
        (false, "daemon_restarted"),
        (true, "daemon_restarted_again"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let (store, _issuer, running, reserved) = charged_reservation_fixture(&path).await;
        let key = GenerationId::from(&running);
        let claimed = TurnId::new();
        assert_eq!(reserved.phase, OwnerPhase::Reserved);
        assert!(reserved.slot_held && reserved.turn.is_none());
        write_cmd(&store, WriteCmd::ClaimRestartTurn(key.child, claimed))
            .await
            .unwrap();
        assert_eq!(
            store
                .read_blocking(|conn| crate::sessions::restart_turn(conn, key.child))
                .unwrap(),
            Some(claimed)
        );
        close(store).await;
        let db = Connection::open(&path).unwrap();
        let data = serde_json::json!({
            "interrupted": { "mid_turn": true, "continued": continued }
        })
        .to_string();
        db.execute(
            "UPDATE sessions SET data = ?2 WHERE id = ?1",
            params![key.child.as_bytes(), data],
        )
        .unwrap();
        drop(db);

        let store = open(&path);
        let import = cutover::activate_store(&store).await.unwrap();
        for now in [Timestamp(20), Timestamp(30)] {
            let errors = cutover::recover_generations_after_restart(&store, import, now, [])
                .await
                .unwrap();
            assert_eq!(errors, [], "continued={continued}");
            store
                .read_blocking(|conn| {
                    let owner = owner_snapshot(conn, key.child)?.unwrap();
                    assert_eq!(owner.phase, OwnerPhase::Idle);
                    assert!(!owner.slot_held && owner.turn.is_none());
                    assert_eq!(
                        crate::sessions::restart_turn(conn, key.child)?,
                        None,
                        "continued={continued}"
                    );
                    let receipt = generation(conn, key)?.unwrap();
                    assert_eq!(receipt.state, GenerationState::Settled);
                    assert_eq!(receipt.record.status, DelegationStatus::Stopped);
                    assert_eq!(
                        receipt.record.reason.as_deref(),
                        Some(expected),
                        "continued={continued}"
                    );
                    let reports = unread(conn, key.parent, None, 2)?;
                    assert_eq!(reports.len(), 1);
                    Ok(())
                })
                .unwrap();
        }
        close(store).await;
    }
}

#[tokio::test]
async fn live_settle_unused_keeps_restart_mark_while_recovery_clears_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("live.db");
    let (store, _issuer, running, reserved) = charged_reservation_fixture(&path).await;
    let key = GenerationId::from(&running);
    let claimed = TurnId::new();
    write_cmd(&store, WriteCmd::ClaimRestartTurn(key.child, claimed))
        .await
        .unwrap();
    let operation = Uuid::now_v7();
    let stopped = record(
        running.parent,
        key.child,
        running.generation,
        DelegationStatus::Stopped,
    );
    write(
        &store,
        Write::SettleUnused {
            operation,
            record: stopped.clone(),
            owner: reserved.key,
            report: true,
            restart: false,
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            let owner = owner_snapshot(conn, key.child)?.unwrap();
            assert_eq!(owner.phase, OwnerPhase::Idle);
            assert!(!owner.slot_held);
            assert_eq!(
                crate::sessions::restart_turn(conn, key.child)?,
                Some(claimed)
            );
            Ok(())
        })
        .unwrap();
    refused_write(
        &store,
        Write::SettleUnused {
            operation,
            record: stopped,
            owner: reserved.key,
            report: true,
            restart: true,
        },
    )
    .await;
    close(store).await;

    let recovery_path = directory.path().join("recovery.db");
    let (store, _issuer, running, _reserved) = charged_reservation_fixture(&recovery_path).await;
    let key = GenerationId::from(&running);
    write_cmd(&store, WriteCmd::ClaimRestartTurn(key.child, TurnId::new()))
        .await
        .unwrap();
    close(store).await;
    let store = open(&recovery_path);
    let import = cutover::activate_store(&store).await.unwrap();
    let errors = cutover::recover_generations_after_restart(&store, import, Timestamp(20), [])
        .await
        .unwrap();
    assert_eq!(errors, []);
    store
        .read_blocking(|conn| {
            assert_eq!(crate::sessions::restart_turn(conn, key.child)?, None);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

/// A delegate whose turn ended while it waits (`wait`) for its own delegates.
async fn charged_wait_fixture(
    path: &Path,
    wait: Uuid,
) -> (Store, ReservationIssuer, Delegation, TurnStamp) {
    let (store, issuer, running, accepted) = charged_input_fixture(path).await;
    let turn = accepted.turn.unwrap();
    write(
        &store,
        Write::DispatchOwner(Box::new(DispatchOwner {
            operation: Uuid::now_v7(),
            session: running.child,
            owner: accepted.key,
            turn,
            attempt: DispatchAttempt::First,
            update: DispatchUpdate::Submit,
        })),
    )
    .await
    .unwrap();
    write(
        &store,
        Write::EndOwner(Box::new(EndOwner {
            operation: Uuid::now_v7(),
            session: running.child,
            owner: accepted.key,
            turn,
            evidence: EndEvidence::Confirmed(DispatchAttempt::First),
            disposition: EndDisposition::Wait(wait),
        })),
    )
    .await
    .unwrap();
    (store, issuer, running, turn)
}

/// A bad receipt ends the run once and stays as it is. A database error ends nothing.
#[tokio::test]
async fn restart_ends_a_claimed_wake_without_a_readable_receipt() {
    const ROW: &str = "SELECT hex(outcome) || hex(request_fingerprint)
        FROM broker_delivery_owner_operations WHERE kind = 'claim_wake'";
    const FAILING: &str = "ALTER TABLE broker_delivery_owner_operations RENAME outcome TO kept;
        ALTER TABLE broker_delivery_owner_operations RENAME TO base;
        CREATE VIEW broker_delivery_owner_operations AS
            SELECT *, abs(-9223372036854775807 - 1) AS outcome FROM base;
        CREATE TRIGGER put INSTEAD OF INSERT ON broker_delivery_owner_operations
            BEGIN SELECT 1; END";
    for (name, change) in [
        ("good", "SET outcome = outcome"),
        ("no JSON", "SET outcome = '{'"),
        ("other JSON", "SET outcome = '{}'"),
        ("no text", "SET outcome = x'7b7d'"),
        ("no UTF-8", "SET outcome = CAST(x'22ff22' AS TEXT)"),
        (
            "changed",
            "SET outcome = json_set(outcome, '$.predecessor.revision', 99)",
        ),
        ("no fingerprint", "SET request_fingerprint = NULL"),
        ("missing", "SET kind = 'gone'"),
        ("database error", "SET outcome = outcome"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let wait = Uuid::now_v7();
        let (store, issuer, running, stamp) = charged_wait_fixture(&path, wait).await;
        let id = GenerationId::from(&running);
        let find = |conn: &Connection| owner_snapshot(conn, id.child);
        let grant = issuer.grant(&running);
        let wake = WakeReservation {
            operation: Uuid::now_v7(),
            receiver: id.child,
            predecessor: store.read_blocking(find).unwrap().unwrap().key,
            waiting: WaitingTurn { stamp, wait },
            reservation: grant.id(),
        };
        let (proof, person) = (grant.proof(), None);
        let claim = Write::ClaimWake {
            wake,
            proof,
            person,
        };
        write(&store, claim).await.unwrap();
        let reserved = store.read_blocking(find).unwrap().unwrap();
        let live = Write::SettleUnused {
            operation: Uuid::now_v7(),
            record: record(id.parent, id.child, 1, DelegationStatus::Stopped),
            owner: reserved.key,
            report: true,
            restart: false,
        };
        refused_write(&store, live).await;
        close(store).await;
        let db = Connection::open(&path).unwrap();
        let change = format!(
            "UPDATE sessions SET state = 'parked';
             UPDATE broker_delivery_owner_operations {change} WHERE kind = 'claim_wake'"
        );
        db.execute_batch(&change).unwrap();
        let row = || db.query_row(ROW, [], |row| row.get::<_, String>(0)).ok();
        let before = row();
        let store = open(&path);
        let import = cutover::activate_store(&store).await.unwrap();
        let recover =
            || cutover::recover_generations_after_restart(&store, import, Timestamp::now(), []);
        if name == "database error" {
            db.execute_batch(FAILING).unwrap();
            assert_eq!(recover().await.unwrap(), [id]);
            assert_eq!(store.read_blocking(find).unwrap(), Some(reserved));
            continue;
        }
        for _ in 0..2 {
            assert_eq!(recover().await.unwrap(), [], "{name}");
            let end = store.read_blocking(find).unwrap().unwrap();
            assert!(end.phase == OwnerPhase::Idle && !end.slot_held, "{name}");
            assert!(end.turn.is_none() && end.wait.is_none(), "{name}");
            let reports = store.read_blocking(|conn| unread(conn, id.parent, None, 2));
            let [Generation { record, .. }] = &reports.unwrap()[..] else {
                panic!("{name}: not one report")
            };
            let failed = record.status == DelegationStatus::Failed
                && record.reason.as_deref().unwrap().ends_with("was not sent");
            assert_eq!(failed, name != "good", "{name}");
        }
        assert_eq!(row() == before, name != "good", "{name}");
        close(store).await;
    }
}

/// The parent hears only of a wait of the last run, and only while both
/// sessions are in use. A turn cut under any other wait is not continued. A
/// start that could not end a wait leaves the limit as it was for the next.
#[tokio::test]
async fn restart_ends_an_open_wait_and_reports_only_the_last_run() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let now = Timestamp::now();
    for (name, age, last_start, child_state, parent_state, report) in [
        ("new", 1, None, "parked", "idle", true),
        ("too old", 2 * DAY, None, "parked", "idle", false),
        ("long", 2 * DAY, Some(3 * DAY), "parked", "idle", true),
        ("before the last start", 2, Some(1), "parked", "idle", false),
        ("stopped parent", 1, None, "parked", "stopped", false),
        ("failed delegate", 1, None, "failed", "idle", false),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let began = u64::try_from(now.as_millis() - age).unwrap();
        let wait = uuid::Builder::from_unix_timestamp_millis(began, &[0; 10]).into_uuid();
        let (store, _, running, _) = charged_wait_fixture(&path, wait).await;
        let id = GenerationId::from(&running);
        close(store).await;
        let db = Connection::open(&path).unwrap();
        if let Some(ago) = last_start {
            let at = (now.as_millis() - ago).to_string().into_bytes();
            db.execute("INSERT INTO kv VALUES ('broker.run-started', ?1)", [at])
                .unwrap();
        }
        db.execute(
            "UPDATE sessions SET state = IIF(id = ?1, ?2, ?3),
                 data = '{\"interrupted\":{\"mid_turn\":true}}'",
            params![id.child.as_bytes(), child_state, parent_state],
        )
        .unwrap();
        db.execute_batch(
            "CREATE TRIGGER blocked BEFORE UPDATE ON broker_delivery_turn_owners
             BEGIN SELECT RAISE(ABORT, 'blocked'); END",
        )
        .unwrap();

        let store = open(&path);
        let import = cutover::activate_store(&store).await.unwrap();
        let recover = || cutover::recover_generations_after_restart(&store, import, now, []);
        assert_eq!(recover().await.unwrap(), [id], "{name}");
        db.execute_batch("DROP TRIGGER blocked").unwrap();
        assert_eq!(recover().await.unwrap(), [], "{name}");
        store
            .read_blocking(|conn| {
                let ended = generation(conn, id)?.unwrap();
                assert_eq!(ended.state, GenerationState::Settled, "{name}");
                assert_eq!(ended.record.reason.as_deref(), Some("daemon_restarted"));
                let reports = unread(conn, id.parent, None, 2)?.len();
                assert_eq!(reports, usize::from(report), "{name}");
                let left: bool = conn.query_row(
                    "SELECT json_extract(data, '$.interrupted.continued') IS 1
                     FROM sessions WHERE id = ?1",
                    [id.child.as_bytes().as_slice()],
                    |row| row.get(0),
                )?;
                assert_eq!(left, !report, "{name}");
                let started = crate::kv::get(conn, "broker.run-started")?.unwrap();
                assert_eq!(started, now.as_millis().to_string().into_bytes());
                Ok(())
            })
            .unwrap();
        close(store).await;
    }
}

#[tokio::test]
async fn restart_undoes_an_unused_charged_wake_and_ends_its_wait_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let reporting_child = SessionId::new();
    drop(fixture(&path, 28, &[reporting_child]));
    let wait = Uuid::now_v7();
    let (store, issuer, running, turn) = charged_wait_fixture(&path, wait).await;
    let child = running.child;
    let waiting = store
        .read_blocking(|conn| owner_snapshot(conn, child))
        .unwrap()
        .unwrap();
    let owed = cutover_report(&store, child, reporting_child).await;
    let grant = issuer.grant(&running);
    write(
        &store,
        Write::ClaimWake {
            person: None,
            wake: WakeReservation {
                operation: Uuid::now_v7(),
                receiver: child,
                predecessor: waiting.key,
                waiting: WaitingTurn { stamp: turn, wait },
                reservation: grant.id(),
            },
            proof: grant.proof(),
        },
    )
    .await
    .unwrap();
    let reserved = store
        .read_blocking(|conn| owner_snapshot(conn, child))
        .unwrap()
        .unwrap();
    assert_eq!(reserved.phase, OwnerPhase::Reserved);
    assert!(reserved.slot_held);
    close(store).await;

    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    for now in [Timestamp(20), Timestamp(30)] {
        let errors = cutover::recover_generations_after_restart(&store, import, now, [])
            .await
            .unwrap();
        assert_eq!(errors, []);
        store
            .read_blocking(|conn| {
                let ended = owner_snapshot(conn, child)?.unwrap();
                assert_eq!(ended.phase, OwnerPhase::Idle);
                assert_eq!(ended.key.revision, reserved.key.revision + 2);
                assert_eq!((ended.turn, ended.wait), (None, None));
                let run = generation(conn, GenerationId::from(&running))?.unwrap();
                assert_eq!(run.state, GenerationState::Settled);
                assert_eq!(run.record.updated_at, Timestamp(20));
                let reason = run.record.reason.as_deref();
                assert_eq!(reason, Some("daemon_restarted_waiting"));
                assert_eq!(unread(conn, running.parent, None, 2)?, []);
                let reports = unread(conn, child, None, 2)?;
                assert_eq!(reports.len(), 1);
                assert_eq!(GenerationId::from(&reports[0].record), owed);
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

/// What the store proves of a run in which nothing works: what a restart takes as a proof, and the
/// end that the agent reported in place of its exit.
#[tokio::test]
async fn a_stuck_run_has_the_proofs_of_a_restart_or_the_end_of_its_agent() {
    use cutover::{StuckRun, stuck_run};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, _issuer, running, owner) = charged_input_fixture(&path).await;
    let (id, turn) = (GenerationId::from(&running), owner.turn.unwrap());
    let ask = |id| store.read_blocking(|conn| stuck_run(conn, id)).unwrap();
    let db = Connection::open(&path).unwrap();
    db.busy_timeout(WAIT).unwrap();
    let wait = Uuid::now_v7();
    let unsent = Some(EndEvidence::DefinitelyUnsent(None));
    let over = Some(EndEvidence::Confirmed(DispatchAttempt::First));
    let waiting = Some(EndEvidence::Waiting(wait));
    let (local, native) = (r#""Local""#, r#"{"Native":{"fork_point":null}}"#);
    let mark = "INSERT OR REPLACE INTO turns (session_id, turn_id, started_at, native_end)
                VALUES (?1, ?2, 1, ?3)";
    // `None`: nothing proves an end.
    for (columns, end, want) in [
        ("phase = 'input_committed'", local, unsent),
        ("phase = 'submitting', dispatch_attempt = 1", local, None),
        ("phase = 'submitting'", native, over),
        ("phase = 'running'", native, over),
        ("phase = 'unresolved'", native, over),
        ("reopening = 1", native, None),
        ("reopening = 0", native, over),
        ("provider_fence_id = zeroblob(16)", native, None),
        ("provider_fence_id = NULL", native, over),
        ("dispatch_attempt = NULL", native, None),
        ("phase = 'waiting', wait_id = ?2", local, waiting),
        ("phase = 'reserved'", local, None),
    ] {
        let sql = format!(
            "UPDATE broker_delivery_turn_owners SET {columns}
             WHERE session_id = ?1 AND ?2 IS NOT NULL"
        );
        let changed = db.execute(&sql, params![id.child.as_uuid(), wait]);
        assert_eq!(changed.unwrap(), 1, "{columns}");
        db.execute(
            mark,
            params![id.child.as_bytes(), turn.turn.as_bytes(), end],
        )
        .unwrap();
        match (ask(id), want) {
            (StuckRun::Proved(key, stamp, evidence), Some(want)) => {
                assert_eq!((key, stamp, evidence), (owner.key, turn, want), "{columns}");
            }
            (StuckRun::Open, None) => {}
            (found, want) => panic!("{columns}: {found:?}, not {want:?}"),
        }
    }
    // The slot of the next run has no turn. A turn of the session outside that run can be open.
    let mut other = id;
    other.generation = 2;
    for (fence, reopening, phase, unused) in [
        ("NULL", 0, "reserved", true),
        ("zeroblob(16)", 0, "reserved", false),
        ("NULL", 1, "reserved", false),
        ("NULL", 0, "unresolved", false),
    ] {
        let sql = format!(
            "UPDATE broker_delivery_turn_owners SET provider_fence_id = {fence},
             reopening = {reopening}, phase = '{phase}' WHERE session_id = ?1"
        );
        assert_eq!(db.execute(&sql, [id.child.as_uuid()]).unwrap(), 1);
        let found = match ask(other) {
            StuckRun::Unused => true,
            StuckRun::Open => false,
            found => panic!("{fence} {reopening} {phase}: {found:?}"),
        };
        assert_eq!(found, unused, "{fence} {reopening} {phase}");
    }
    // A run that the store put aside has no end.
    for (state, status, ended) in [
        ("quarantined", "running", false),
        ("settled", "failed", true),
    ] {
        let sql = "UPDATE broker_delivery_generations SET state = ?1,
                   data = json_set(data, '$.status', ?2)";
        db.execute(sql, [state, status]).unwrap();
        assert_eq!(matches!(ask(id), StuckRun::Ended(_)), ended, "{state}");
    }
    close(store).await;
}

#[tokio::test]
async fn restart_recovery_ignores_an_unrelated_survivor() {
    let own = TransportProcess {
        pid: 11,
        start_time: 101,
    };
    assert_restart_transport(Some(DispatchTransport::Process(own)), [own], true).await;
}

#[tokio::test]
async fn restart_recovery_keeps_the_charge_for_its_own_surviving_child() {
    let own = TransportProcess {
        pid: 12,
        start_time: 102,
    };
    let recycled_pid = TransportProcess {
        start_time: 101,
        ..own
    };
    assert_restart_transport(Some(DispatchTransport::Process(own)), [recycled_pid], false).await;
}

#[tokio::test]
async fn restart_recovery_releases_an_in_process_turn_without_sweep_records() {
    assert_restart_transport(Some(DispatchTransport::InProcess), [], true).await;
}

#[tokio::test]
async fn restart_recovery_keeps_the_charge_without_a_recorded_identity() {
    assert_restart_transport(
        None,
        [TransportProcess {
            pid: 11,
            start_time: 101,
        }],
        false,
    )
    .await;
}

async fn assert_restart_transport(
    transport: Option<DispatchTransport>,
    gone: impl IntoIterator<Item = TransportProcess>,
    settled: bool,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, _issuer, running, accepted) = charged_input_fixture(&path).await;
    let key = GenerationId::from(&running);
    write(
        &store,
        Write::DispatchOwner(Box::new(DispatchOwner {
            operation: Uuid::now_v7(),
            session: key.child,
            owner: accepted.key,
            turn: accepted.turn.unwrap(),
            attempt: DispatchAttempt::First,
            update: transport.map_or(DispatchUpdate::Submit, DispatchUpdate::SubmitWithTransport),
        })),
    )
    .await
    .unwrap();
    let before = store
        .read_blocking(|conn| owner_snapshot(conn, key.child))
        .unwrap()
        .unwrap();
    assert_eq!(before.phase, OwnerPhase::Submitting);
    assert!(before.slot_held);
    close(store).await;

    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    let gone: std::collections::HashSet<_> = gone.into_iter().collect();
    for now in [Timestamp(20), Timestamp(30)] {
        let errors = cutover::recover_generations_after_restart(&store, import, now, gone.clone())
            .await
            .unwrap();
        assert_eq!(errors, []);
    }
    store
        .read_blocking(|conn| {
            let current = owner_snapshot(conn, key.child)?.unwrap();
            let recovered = generation(conn, key)?.unwrap();
            let reports = unread(conn, key.parent, None, 2)?;
            if settled {
                assert_eq!(recovered.state, GenerationState::Settled);
                assert_eq!(recovered.record.status, DelegationStatus::Stopped);
                assert_eq!(recovered.record.reason.as_deref(), Some("daemon_restarted"));
                assert_eq!(recovered.record.updated_at, Timestamp(20));
                assert_eq!(recovered.record.results.len(), 1);
                assert_eq!(reports.len(), 1);
                assert_eq!(reports[0].record, recovered.record);
                assert!(!current.slot_held && current.turn.is_none());
            } else {
                assert_eq!(current, before);
                assert_eq!(recovered.state, GenerationState::Active);
                assert_eq!(reports, []);
            }
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_stored_process_of_another_boot_is_gone() {
    let (pid, start_time, other) = (11, 101, Uuid::from_u128(1));
    let leader = TransportProcess { pid, start_time };
    let process = DispatchTransport::Process(leader);
    assert_eq!(process.of_boot(Some(other), None), process);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, mut claim) = accepted_dispatch_fixture(&path).await;
    claim.update = DispatchUpdate::SubmitWithTransport(process);
    let fence = ProviderFence {
        operation: Uuid::now_v7(),
        session: claim.session,
        owner: claim.owner,
        turn: TurnId::new(),
        update: ProviderFenceUpdate::Start(Some(process)),
    };
    let (claimed, fenced) = (Box::new(claim), Box::new(fence));
    write(&store, Write::DispatchOwner(claimed)).await.unwrap();
    write(&store, Write::ProviderFence(fenced)).await.unwrap();
    let db = Connection::open(&path).unwrap();
    let none = std::collections::HashSet::new();
    let later = || cutover::process_recovery_write(&db, claim.session, &none, Timestamp(20));
    assert!(later().unwrap().is_none());
    let sql = "UPDATE broker_delivery_owner_operations SET outcome = replace(outcome, ?1, ?2)
        WHERE instr(outcome, ?1)";
    let owner = owner_snapshot(&db, claim.session).unwrap().unwrap();
    let named = |boot: Uuid| format!("\"boot\":\"{boot}\"");
    let mut stored = named(crate::kv::BOOT.unwrap());
    for (boot, left) in [
        ("\"old row\":1".to_owned(), Some(leader)),
        ("\"boot\":7".to_owned(), Some(leader)),
        ("\"boot\":\"no ID\"".to_owned(), Some(leader)),
        (named(Uuid::nil()), Some(leader)),
        (named(other), None),
    ] {
        let changed = db.execute(sql, (&stored, &boot));
        assert_eq!(changed.unwrap(), 2, "each record names its boot");
        for provider_fence in [None, owner.provider_fence] {
            let record = OwnerSnapshot {
                provider_fence,
                ..owner
            };
            let read = cutover::owner_process(&db, claim.session, record);
            assert_eq!(read.unwrap(), left, "{boot} {provider_fence:?}");
        }
        stored = boot;
    }
    assert!(later().unwrap().is_some());
    let import = cutover::activate_store(&store).await.unwrap();
    let start = cutover::recover_generations_after_restart(&store, import, Timestamp(20), []);
    assert_eq!(start.await.unwrap(), []);
    let owner = owner_snapshot(&db, claim.session).unwrap().unwrap();
    assert!(!owner.has_execution_fence(), "{owner:?}");
    close(store).await;
}

#[tokio::test]
async fn charged_timeout_cannot_use_the_ordinary_retirement_transition() {
    let directory = tempfile::tempdir().unwrap();
    let (store, _issuer, running, before) =
        charged_input_fixture(&directory.path().join("fleet.db")).await;
    let claim = DispatchOwner {
        operation: Uuid::now_v7(),
        session: running.child,
        owner: before.key,
        turn: before.turn.unwrap(),
        attempt: DispatchAttempt::First,
        update: DispatchUpdate::Submit,
    };
    let dispatch = |claim| Write::DispatchOwner(Box::new(claim));
    write(&store, dispatch(claim)).await.unwrap();
    let timeout = DispatchOwner {
        operation: Uuid::now_v7(),
        update: DispatchUpdate::Resolve(DispatchVerdict::RetireUnchargedUnknown),
        ..claim
    };
    assert!(matches!(
        write(&store, dispatch(timeout)).await,
        Err(StoreError::Refused(reason)) if reason == "receiver_busy"
    ));
    let current = store
        .read_blocking(|conn| owner_snapshot(conn, claim.session))
        .unwrap()
        .unwrap();
    assert_eq!(current.turn, Some(claim.turn));
    assert_eq!(current.phase, OwnerPhase::Submitting);
    assert!(current.slot_held);
    close(store).await;
}

#[tokio::test]
async fn owned_end_and_generation_settlement_commit_together() {
    let directory = tempfile::tempdir().unwrap();
    let (store, _issuer, running, before_end) =
        charged_input_fixture(&directory.path().join("fleet.db")).await;
    let (parent, child) = (running.parent, running.child);
    let read_owner = |session| {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    let end = EndOwner {
        operation: Uuid::now_v7(),
        session: child,
        owner: before_end.key,
        turn: before_end.turn.unwrap(),
        evidence: EndEvidence::DefinitelyUnsent(None),
        disposition: EndDisposition::Settle {
            record: Box::new(running.clone()),
            report: true,
        },
    };
    refused_write(&store, Write::EndOwner(Box::new(end.clone()))).await;
    assert_eq!(read_owner(child), before_end);
    let exact = GenerationId::from(&running);
    assert!(
        store
            .read_blocking(|conn| settlement_receipt(conn, end.operation))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .read_blocking(|conn| generation(conn, exact))
            .unwrap()
            .unwrap()
            .state,
        GenerationState::Active
    );

    let settled = record(parent, child, 1, DelegationStatus::Failed);
    for unowned in [
        Write::Settle {
            operation: Uuid::now_v7(),
            record: settled.clone(),
            report: true,
        },
        Write::SettleBroker {
            operation: Uuid::now_v7(),
            record: settled.clone(),
            report: true,
        },
        Write::Quarantine {
            operation: Uuid::now_v7(),
            generation: exact,
        },
    ] {
        assert!(
            matches!(write(&store, unowned).await, Err(StoreError::Refused(reason))
                if reason == "turn_owner_mismatch"),
            "a write without the turn stamp and exact end proof must not settle this owner"
        );
        assert_eq!(read_owner(child), before_end);
    }
    let end = EndOwner {
        disposition: EndDisposition::Settle {
            record: Box::new(settled.clone()),
            report: true,
        },
        ..end
    };
    write(&store, Write::EndOwner(Box::new(end.clone())))
        .await
        .unwrap();
    let idle = read_owner(child);
    assert_eq!(idle.phase, OwnerPhase::Idle);
    assert!(!idle.slot_held);
    assert!(idle.key.reservation.is_none());
    assert!(idle.turn.is_none());
    let receipt = store
        .read_blocking(|conn| settlement_receipt(conn, end.operation))
        .unwrap()
        .unwrap();
    assert_eq!(receipt.record, settled);
    assert!(receipt.report);
    write(&store, Write::EndOwner(Box::new(end))).await.unwrap();
    assert_eq!(read_owner(child), idle);
    assert_eq!(
        store
            .read_blocking(|conn| unread(conn, parent, None, 3))
            .unwrap()
            .len(),
        1
    );
    close(store).await;
}

#[tokio::test]
async fn confirmed_owned_end_releases_charge_and_retains_exact_wait_for_settlement() {
    let directory = tempfile::tempdir().unwrap();
    let (store, issuer, running, committed) =
        charged_input_fixture(&directory.path().join("fleet.db")).await;
    let (parent, child) = (running.parent, running.child);
    let turn = committed.turn.unwrap();
    let wait = Uuid::now_v7();
    let snapshot = || {
        store
            .read_blocking(|conn| owner_snapshot(conn, child))
            .unwrap()
            .unwrap()
    };
    let end = |end| Write::EndOwner(Box::new(end));
    let waiting = EndOwner {
        operation: Uuid::now_v7(),
        session: child,
        owner: committed.key,
        turn,
        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
        disposition: EndDisposition::Wait(wait),
    };
    refused_write(&store, end(waiting.clone())).await;
    assert_eq!(
        snapshot(),
        committed,
        "an unsubmitted input cannot enter a wait"
    );
    write(
        &store,
        Write::DispatchOwner(Box::new(DispatchOwner {
            operation: Uuid::now_v7(),
            session: child,
            owner: committed.key,
            turn,
            attempt: DispatchAttempt::First,
            update: DispatchUpdate::Submit,
        })),
    )
    .await
    .unwrap();
    write(&store, end(waiting.clone())).await.unwrap();
    let retained = snapshot();
    assert_eq!(retained.phase, OwnerPhase::Waiting);
    assert_eq!(retained.key.revision, committed.key.revision + 1);
    assert_eq!(retained.key.reservation, committed.key.reservation);
    assert_eq!(retained.turn, Some(turn));
    assert_eq!(retained.wait, Some(wait));
    assert!(!retained.slot_held);
    assert!(retained.dispatch_attempt.is_none());
    write(&store, end(waiting)).await.unwrap();
    assert_eq!(snapshot(), retained);
    let settlement = EndOwner {
        operation: Uuid::now_v7(),
        session: child,
        owner: retained.key,
        turn,
        evidence: EndEvidence::Waiting(wait),
        disposition: EndDisposition::Settle {
            record: Box::new(record(parent, child, 1, DelegationStatus::Completed)),
            report: true,
        },
    };
    refused_write(
        &store,
        end(EndOwner {
            evidence: EndEvidence::Waiting(Uuid::now_v7()),
            ..settlement.clone()
        }),
    )
    .await;
    assert_eq!(snapshot(), retained);
    let grant = issuer.grant(&running);
    let wake = WakeReservation {
        operation: Uuid::now_v7(),
        receiver: child,
        predecessor: retained.key,
        waiting: WaitingTurn { stamp: turn, wait },
        reservation: grant.id(),
    };
    write(
        &store,
        Write::ClaimWake {
            person: None,
            wake,
            proof: grant.proof(),
        },
    )
    .await
    .unwrap();
    let reserved = snapshot();
    assert!(reserved.slot_held);
    refused_write(&store, end(settlement.clone())).await;
    assert_eq!(
        snapshot(),
        reserved,
        "the predecessor cannot release the wake's charge"
    );
    write(
        &store,
        Write::UndoWake {
            operation: Uuid::now_v7(),
            wake,
            owner: reserved.key,
        },
    )
    .await
    .unwrap();
    let restored = snapshot();
    assert_eq!(restored.phase, OwnerPhase::Waiting);
    assert_eq!(restored.turn, Some(turn));
    assert_eq!(restored.wait, Some(wait));
    assert!(!restored.slot_held);
    let operation = settlement.operation;
    write(
        &store,
        end(EndOwner {
            owner: restored.key,
            ..settlement
        }),
    )
    .await
    .unwrap();
    let idle = snapshot();
    assert_eq!(idle.phase, OwnerPhase::Idle);
    assert!(idle.turn.is_none() && idle.wait.is_none());
    assert!(idle.key.generation.is_none() && idle.key.reservation.is_none());
    assert!(
        store
            .read_blocking(|conn| settlement_receipt(conn, operation))
            .unwrap()
            .unwrap()
            .report
    );
    close(store).await;
}

mod parked_timeout {
    use super::*;
    use fleet_core::model::{DelegationWait, SessionState};

    const TIMEOUT: &str = "background_wait_timeout";
    const PARKED_DATA: &str = r#"{"state":{"state":"parked"},"unrelated":{"keep":17}}"#;

    struct ParkedWait {
        store: Store,
        issuer: ReservationIssuer,
        db: Connection,
        end: EndOwner,
        witness: Uuid,
        wait: Uuid,
        id: GenerationId,
    }

    impl ParkedWait {
        async fn new(path: &Path) -> Self {
            let (store, issuer, running, before) = charged_input_fixture(path).await;
            let session = running.child;
            let turn = before.turn.unwrap();
            let wait = Uuid::now_v7();
            write(
                &store,
                Write::DispatchOwner(Box::new(DispatchOwner {
                    operation: Uuid::now_v7(),
                    session,
                    owner: before.key,
                    turn,
                    attempt: DispatchAttempt::First,
                    update: DispatchUpdate::Submit,
                })),
            )
            .await
            .unwrap();
            write(
                &store,
                Write::EndOwner(Box::new(EndOwner {
                    operation: Uuid::now_v7(),
                    session,
                    owner: before.key,
                    turn,
                    evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                    disposition: EndDisposition::Wait(wait),
                })),
            )
            .await
            .unwrap();
            let db = Connection::open(path).unwrap();
            db.execute_batch("PRAGMA foreign_keys = ON").unwrap();
            db.execute(
                "UPDATE sessions SET state = 'parked', data = ?2 WHERE id = ?1",
                params![session.as_uuid(), PARKED_DATA],
            )
            .unwrap();
            let id = GenerationId::from(&running);
            let mut prior = record(id.parent, id.child, 0, DelegationStatus::Completed)
                .results
                .remove(0);
            prior.item = Some(fleet_core::ItemId::new());
            let mut running = running;
            running.results.push(prior.clone());
            db.execute(
                "UPDATE broker_delivery_generations SET data = ?2 WHERE child_id = ?1",
                params![session.as_uuid(), serde_json::to_string(&running).unwrap()],
            )
            .unwrap();
            let mut result = record(id.parent, id.child, id.generation, DelegationStatus::Failed);
            result.reason = Some(TIMEOUT.into());
            result.results[0].reason = result.reason.clone();
            result.results[0].excerpt.clear();
            result.results.insert(0, prior);
            let owner = owner_snapshot(&db, session).unwrap().unwrap().key;
            let witness = Uuid::now_v7();
            let parked = Self {
                store,
                issuer,
                db,
                witness,
                wait,
                id,
                end: EndOwner {
                    operation: Uuid::now_v7(),
                    session,
                    owner,
                    turn,
                    evidence: EndEvidence::ConfirmedIdlePark { wait, witness },
                    disposition: EndDisposition::Settle {
                        record: Box::new(result),
                        report: false,
                    },
                },
            };
            parked.save_witness(owner, turn, wait);
            parked
        }

        fn save_witness(&self, owner: InputOwner, turn: TurnStamp, wait: Uuid) {
            let fingerprint =
                ownership::fingerprint((owner, WaitingTurn { stamp: turn, wait })).unwrap();
            self.db
                .execute(
                    "INSERT OR REPLACE INTO broker_delivery_owner_operations
                 (operation_id, session_id, session_incarnation, reservation_id, root_id,
                  root_incarnation, kind, request_fingerprint)
                 SELECT ?1, session_id, session_incarnation, reservation_id, root_id,
                        root_incarnation, 'confirmed_idle_park', ?2
                 FROM broker_delivery_turn_owners WHERE session_id = ?3",
                    params![
                        self.witness,
                        fingerprint.as_slice(),
                        self.id.child.as_uuid()
                    ],
                )
                .unwrap();
        }

        fn owner_sql(&self, change: &str) {
            self.db
                .execute(
                    &format!(
                        "UPDATE broker_delivery_turn_owners SET {change} WHERE session_id = ?1"
                    ),
                    [self.id.child.as_uuid()],
                )
                .unwrap();
        }

        fn current(&self) -> OwnerSnapshot {
            owner_snapshot(&self.db, self.id.child).unwrap().unwrap()
        }

        fn reopen_stamp(&self) -> Uuid {
            self.db
                .query_row(
                    "SELECT reopen_generation FROM sessions WHERE id = ?1",
                    [self.id.child.as_uuid()],
                    |row| row.get(0),
                )
                .unwrap()
        }

        fn row(&self) -> (String, serde_json::Value, i64) {
            self.db
                .query_row(
                    "SELECT state, data, last_active_at FROM sessions WHERE id = ?1",
                    [self.id.child.as_uuid()],
                    |row| {
                        Ok((
                            row.get(0)?,
                            serde_json::from_str(&row.get::<_, String>(1)?).unwrap(),
                            row.get(2)?,
                        ))
                    },
                )
                .unwrap()
        }

        fn receipt(&self) -> Option<Generation> {
            settlement_receipt(&self.db, self.end.operation).unwrap()
        }

        fn effect(&self) -> Option<i64> {
            self.db.query_row("SELECT pending_effects FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                [self.end.operation], |row| row.get(0)).optional().unwrap()
        }

        async fn submit(&self, end: EndOwner) -> Result<u64> {
            tokio::time::timeout(
                WAIT,
                self.store
                    .write(WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(
                        Box::new(end),
                    )))),
            )
            .await
            .unwrap()
            .map(|outcome| outcome.rows)
        }

        async fn commit(&self, report: bool) -> Generation {
            let stamp = self.reopen_stamp();
            assert_eq!(self.submit(self.end.clone()).await.unwrap(), 1);
            assert_ne!(
                self.reopen_stamp(),
                stamp,
                "timeout kept the old reopen stamp"
            );
            let receipt = self.receipt().unwrap();
            let EndDisposition::Settle { record, .. } = &self.end.disposition else {
                unreachable!()
            };
            assert_eq!(&receipt.record, record.as_ref());
            assert_eq!(receipt.state, GenerationState::Settled);
            assert_eq!(receipt.report, report);
            assert_eq!(
                generation(&self.db, self.id).unwrap(),
                Some(receipt.clone())
            );
            assert_eq!(
                unread(&self.db, self.id.parent, None, 10).unwrap().len(),
                usize::from(report)
            );
            let owner = self.current();
            assert_eq!(owner.phase, OwnerPhase::Idle);
            assert_eq!(owner.key.revision, self.end.owner.revision + 1);
            assert_eq!(owner.wait, None);
            assert_eq!(owner.turn, None);
            assert!(!owner.slot_held);
            assert_eq!(
                self.row(),
                (
                    "failed".into(),
                    serde_json::json!({
                        "state": SessionState::Failed { reason: TIMEOUT.into() }, "unrelated": { "keep": 17 }
                    }),
                    1
                )
            );
            assert_eq!(self.effect(), Some(legacy::EFFECT_PROJECT_SETTLEMENT));
            receipt
        }

        async fn refuse(&self, case: &str) -> bool {
            let stamp = self.reopen_stamp();
            let before = (
                self.current(),
                self.row(),
                generation(&self.db, self.id).unwrap(),
            );
            match self.submit(self.end.clone()).await {
                Err(StoreError::Refused(_)) => {}
                Ok(1) => return false,
                other => panic!("{case}: unexpected result: {other:?}"),
            }
            assert_eq!(
                (
                    self.current(),
                    self.row(),
                    generation(&self.db, self.id).unwrap()
                ),
                before,
                "{case}"
            );
            assert_eq!(self.receipt(), None, "{case}");
            assert_eq!(self.effect(), None, "{case}");
            assert_eq!(self.reopen_stamp(), stamp, "{case}");
            true
        }

        async fn refuse_consumed_wait(&self) {
            let outcome = self.submit(self.end.clone()).await;
            assert!(
                matches!(&outcome, Err(StoreError::Refused(reason)) if reason == "reservation_stale"),
                "expected reservation_stale, got {outcome:?}"
            );
            assert_eq!(self.receipt(), None);
            assert_eq!(self.effect(), None);
            assert_eq!(unread(&self.db, self.id.parent, None, 10).unwrap(), []);
        }
    }

    #[tokio::test]
    async fn released_wait_timeout_keeps_session() {
        let directory = tempfile::tempdir().unwrap();
        let mut live = ParkedWait::new(&directory.path().join("fleet.db")).await;
        live.db
            .execute(
                "UPDATE sessions SET state = 'idle', data = json_set(data, '$.state.state', 'idle')
             WHERE id = ?1",
                [live.id.child.as_uuid()],
            )
            .unwrap();
        live.end.evidence = EndEvidence::Waiting(live.wait);
        let mut settle = live.end.clone();
        live.end.operation = Uuid::now_v7();
        live.end.disposition = EndDisposition::FailReleasedWait;
        for (change, undo) in [
            ("revision = revision + 1", "revision = revision - 1"),
            ("slot_held = 1", "slot_held = 0"),
            (
                "provider_fence_id = randomblob(16)",
                "provider_fence_id = NULL",
            ),
            ("reopening = 1", "reopening = 0"),
        ] {
            live.owner_sql(change);
            assert!(live.refuse(change).await);
            live.owner_sql(undo);
        }
        assert_eq!(live.submit(live.end.clone()).await.unwrap(), 1);
        assert_eq!(live.submit(live.end.clone()).await.unwrap(), 0);
        settle.owner.revision += 1;
        assert_eq!(live.submit(settle.clone()).await.unwrap(), 1);
        assert_eq!(live.submit(settle).await.unwrap(), 0);
        let result = generation(&live.db, live.id).unwrap().unwrap().record;
        assert_eq!(result.results.len(), 2);
        assert_eq!(
            result.latest_result().unwrap().reason.as_deref(),
            Some(TIMEOUT)
        );
        assert_eq!(live.current().phase, OwnerPhase::Idle);
        assert_eq!(live.row().0, "idle");
        assert!(!wait_expired(&live.db, live.id.child).unwrap());
        close(live.store).await;
    }

    #[tokio::test]
    async fn exact_wait_commits_once_and_replays_the_original_receipt() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        let receipt = parked.commit(true).await;
        parked
            .db
            .execute(
                "DELETE FROM sessions WHERE id = ?1",
                [parked.id.parent.as_uuid()],
            )
            .unwrap();
        assert_eq!(parked.submit(parked.end.clone()).await.unwrap(), 0);
        assert_eq!(parked.receipt(), Some(receipt));
        let mut changed = parked.end.clone();
        let EndDisposition::Settle { report, .. } = &mut changed.disposition else {
            unreachable!()
        };
        *report = true;
        assert!(
            matches!(parked.submit(changed).await, Err(StoreError::Refused(reason)) if reason == "operation_mismatch")
        );
        let late = EndOwner {
            operation: Uuid::now_v7(),
            ..parked.end.clone()
        };
        assert!(matches!(
            parked.submit(late).await,
            Err(StoreError::Refused(_))
        ));
        assert_eq!(parked.current().key.revision, parked.end.owner.revision + 1);
        close(parked.store).await;
    }

    #[tokio::test]
    async fn mismatched_park_witness_refuses() {
        let directory = tempfile::tempdir().unwrap();
        let mut failures = Vec::new();
        for case in [
            "life",
            "revision",
            "reservation",
            "generation",
            "turn",
            "turn life",
            "turn revision",
            "wait",
            "session incarnation",
            "indexed session incarnation",
            "indexed reservation",
            "parent",
            "parent incarnation",
            "root",
            "root incarnation",
            "session",
            "kind",
            "operation",
            "missing",
        ] {
            let mut parked = ParkedWait::new(&directory.path().join(format!("{case}.db"))).await;
            let (mut owner, mut turn, mut wait) = (parked.end.owner, parked.end.turn, parked.wait);
            let journal = match case {
                "life" => {
                    owner.life = owner.life.map(|life| life + 1);
                    None
                }
                "revision" => {
                    owner.revision += 1;
                    None
                }
                "reservation" => {
                    owner.reservation = None;
                    None
                }
                "generation" => {
                    owner.generation = Some(2);
                    None
                }
                "turn" => {
                    turn.turn = TurnId::new();
                    None
                }
                "turn life" => {
                    turn.life += 1;
                    None
                }
                "turn revision" => {
                    turn.revision += 1;
                    None
                }
                "wait" => {
                    wait = Uuid::now_v7();
                    None
                }
                "session incarnation" => {
                    owner.incarnation += 1;
                    None
                }
                "indexed session incarnation" => {
                    Some("session_incarnation = session_incarnation + 1")
                }
                "indexed reservation" => Some("reservation_id = randomblob(16)"),
                "parent" => {
                    owner.parent = Some(SessionId::new());
                    None
                }
                "parent incarnation" => {
                    owner.parent_incarnation = owner.parent_incarnation.map(|value| value + 1);
                    None
                }
                "root" => Some("root_id = randomblob(16)"),
                "root incarnation" => Some("root_incarnation = root_incarnation + 1"),
                "session" => Some("session_id = randomblob(16)"),
                "kind" => Some("kind = 'unconfirmed_park'"),
                "operation" => {
                    parked.end.evidence = EndEvidence::ConfirmedIdlePark {
                        wait: parked.wait,
                        witness: Uuid::now_v7(),
                    };
                    None
                }
                "missing" => {
                    parked
                        .db
                        .execute(
                            "DELETE FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                            [parked.witness],
                        )
                        .unwrap();
                    None
                }
                _ => unreachable!(),
            };
            if let Some(journal) = journal {
                parked.db.execute(&format!("UPDATE broker_delivery_owner_operations SET {journal} WHERE operation_id = ?1"), [parked.witness]).unwrap();
            } else if case != "missing" {
                parked.save_witness(owner, turn, wait);
            }
            if !parked.refuse(case).await {
                failures.push(case);
            }
            close(parked.store).await;
        }
        assert_eq!(
            failures,
            Vec::<&str>::new(),
            "witness mismatches did not refuse"
        );
    }

    #[tokio::test]
    async fn changed_owner_or_row_refuses_parked_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let mut failures = Vec::new();
        for (case, change) in [
            ("reopening", "reopening = 1"),
            ("successor revision", "revision = revision + 1"),
            ("provider fence", "provider_fence_id = randomblob(16)"),
            ("dispatch attempt", "dispatch_attempt = 1"),
            ("slot", "slot_held = 1"),
            ("phase", "phase = 'wait_closed'"),
            ("successor turn", "turn_id = randomblob(16)"),
            ("successor wait", "wait_id = randomblob(16)"),
            ("missing life", "life_id = NULL"),
            ("zero life", "life_id = 0, turn_life_id = 0"),
            ("missing reservation", "reservation_id = NULL"),
            ("missing parent incarnation", "parent_incarnation = NULL"),
            ("missing generation", ""),
            ("inactive generation", ""),
            ("indexed state", ""),
            ("json state", ""),
        ] {
            let mut parked = ParkedWait::new(&directory.path().join(format!("{case}.db"))).await;
            match case {
                "missing generation" => {
                    parked
                        .db
                        .execute(
                            "DELETE FROM broker_delivery_generations WHERE child_id = ?1",
                            [parked.id.child.as_uuid()],
                        )
                        .unwrap();
                }
                "inactive generation" => {
                    parked.db.execute("UPDATE broker_delivery_generations SET state = 'settled' WHERE child_id = ?1",
                        [parked.id.child.as_uuid()]).unwrap();
                }
                "indexed state" => {
                    parked
                        .db
                        .execute(
                            "UPDATE sessions SET state = 'idle' WHERE id = ?1",
                            [parked.id.child.as_uuid()],
                        )
                        .unwrap();
                }
                "json state" => {
                    parked.db.execute("UPDATE sessions SET data = json_set(data, '$.state.state', 'idle') WHERE id = ?1", [parked.id.child.as_uuid()]).unwrap();
                }
                _ => parked.owner_sql(change),
            }
            if matches!(
                case,
                "missing life" | "zero life" | "missing reservation" | "missing parent incarnation"
            ) {
                let current = parked.current();
                parked.end.owner = current.key;
                parked.end.turn = current.turn.unwrap();
                parked.save_witness(parked.end.owner, parked.end.turn, parked.wait);
            }
            if !parked.refuse(case).await {
                failures.push(case);
            }
            close(parked.store).await;
        }
        assert_eq!(
            failures,
            Vec::<&str>::new(),
            "changed owners or rows did not refuse"
        );
    }

    #[tokio::test]
    async fn other_dispositions_and_results_refuse_parked_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let mut failures = Vec::new();
        for case in [
            "quarantine",
            "live expiry",
            "live close",
            "ordinary waiting",
            "status",
            "reason",
            "result status",
            "result reason",
            "saved item",
            "saved excerpt",
            "duplicate result",
            "saved current result",
            "no result",
            "wrong result generation",
            "older history",
            "other child",
            "other parent",
            "other generation",
            "other root",
            "other depth",
            "other project",
            "other description",
            "other creation time",
            "other tool item",
            "running phase",
            "queued limit",
            "already notified",
            "other update time",
        ] {
            let mut parked = ParkedWait::new(&directory.path().join(format!("{case}.db"))).await;
            let EndDisposition::Settle { record, .. } = &mut parked.end.disposition else {
                unreachable!()
            };
            match case {
                "quarantine" => parked.end.disposition = EndDisposition::Quarantine,
                "live expiry" => parked.end.disposition = EndDisposition::ExpireWait(None),
                "live close" => {
                    parked.owner_sql("phase = 'wait_expiring'");
                    parked.end.disposition = EndDisposition::ConfirmExpiredWaitClose;
                }
                "ordinary waiting" => parked.end.evidence = EndEvidence::Waiting(parked.wait),
                "status" => {
                    record.status = DelegationStatus::Completed;
                    record.results[1].status = record.status;
                }
                "reason" => {
                    record.reason = Some("stopped_by_parent".into());
                    record.results[1].reason = record.reason.clone();
                }
                "result status" => record.results[1].status = DelegationStatus::Completed,
                "result reason" => record.results[1].reason = None,
                "saved item" => record.results[1].item = Some(fleet_core::ItemId::new()),
                "saved excerpt" => record.results[1].excerpt = "saved success".into(),
                "duplicate result" => record.results.insert(1, record.results[1].clone()),
                "saved current result" => {
                    let mut active = generation(&parked.db, parked.id).unwrap().unwrap().record;
                    active.results.push(record.results[1].clone());
                    parked
                        .db
                        .execute(
                            "UPDATE broker_delivery_generations SET data = ?2 WHERE child_id = ?1",
                            params![
                                parked.id.child.as_uuid(),
                                serde_json::to_string(&active).unwrap()
                            ],
                        )
                        .unwrap();
                    record.results.insert(1, record.results[1].clone());
                }
                "no result" => {
                    record.results.clear();
                }
                "wrong result generation" => record.results[1].generation += 1,
                "older history" => {
                    record.results.remove(0);
                }
                "other child" => record.child = SessionId::new(),
                "other parent" => record.parent = SessionId::new(),
                "other generation" => record.generation += 1,
                "other root" => record.root = SessionId::new(),
                "other depth" => record.depth += 1,
                "other project" => record.project = Some(fleet_core::ProjectId::new()),
                "other description" => record.description = "other task".into(),
                "other creation time" => record.created_at = Timestamp(2),
                "other tool item" => record.tool_item = Some(fleet_core::ItemId::new()),
                "running phase" => record.phase = DelegationPhase::Running,
                "queued limit" => record.waiting_on = Some(DelegationWait::TreeConcurrency),
                "already notified" => record.notified = true,
                "other update time" => record.updated_at = Timestamp(30),
                _ => unreachable!(),
            }
            if !parked.refuse(case).await {
                failures.push(case);
            }
            close(parked.store).await;
        }
        assert_eq!(
            failures,
            Vec::<&str>::new(),
            "other dispositions or results did not refuse"
        );
    }

    #[tokio::test]
    async fn reopen_and_parked_timeout_use_one_wait() {
        let directory = tempfile::tempdir().unwrap();
        for expiry_first in [false, true] {
            let parked =
                ParkedWait::new(&directory.path().join(format!("{expiry_first}.db"))).await;
            let reopen = Write::ReopenOwner(Box::new(ReopenOwner {
                operation: Uuid::now_v7(),
                session: parked.id.child,
                expected: parked.current(),
                update: ReopenUpdate::Begin,
            }));
            if expiry_first {
                let receipt = parked.commit(true).await;
                refused_write(&parked.store, reopen).await;
                assert_eq!(parked.receipt(), Some(receipt));
            } else {
                write(&parked.store, reopen).await.unwrap();
                assert!(parked.current().reopening);
                assert!(parked.refuse("reopen first").await);
            }
            close(parked.store).await;
        }
    }

    #[tokio::test]
    async fn parked_timeout_preserves_the_owned_storage_error() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        write(
            &parked.store,
            Write::RecordOwnedSettlementError {
                generation: parked.id,
                owner: parked.end.owner,
                turn: parked.end.turn,
            },
        )
        .await
        .unwrap();
        let marker = || cutover::disposition(&parked.db, parked.id).unwrap();
        assert_eq!(marker(), Some(cutover::Disposition::StorageError));
        assert_eq!(parked.current().wait, Some(parked.wait));
        assert_eq!(
            generation(&parked.db, parked.id).unwrap().unwrap().state,
            GenerationState::Active
        );
        assert!(
            parked.refuse("owned storage error").await,
            "timeout cleared the storage error"
        );
        assert_eq!(marker(), Some(cutover::Disposition::StorageError));
        close(parked.store).await;
    }

    #[tokio::test]
    async fn parked_timeout_preserves_a_dispatch_failure() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        let failure = (TurnId::new(), Uuid::now_v7());
        parked
            .db
            .execute(
                "INSERT INTO session_dispatch_failure VALUES (?1, ?2, ?3)",
                params![parked.id.child.as_uuid(), failure.0.as_uuid(), failure.1],
            )
            .unwrap();
        assert!(
            parked.refuse("dispatch failure").await,
            "timeout deleted the dispatch failure"
        );
        let retained = parked
            .db
            .query_row(
                "SELECT turn_id, transition FROM session_dispatch_failure WHERE session_id = ?1",
                [parked.id.child.as_uuid()],
                |row| Ok((row.get::<_, Uuid>(0)?, row.get::<_, Uuid>(1)?)),
            )
            .unwrap();
        assert_eq!(retained, (failure.0.as_uuid(), failure.1));
        close(parked.store).await;
    }

    #[tokio::test]
    async fn parent_stop_keeps_its_result_before_parked_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        let mut stopped = generation(&parked.db, parked.id).unwrap().unwrap().record;
        stopped.status = DelegationStatus::Stopped;
        stopped.phase = DelegationPhase::Idle;
        stopped.reason = Some("stopped_by_parent".into());
        stopped.notified = true;
        stopped.push_result(DelegationResult {
            unconfirmed_children: Vec::new(),
            generation: parked.id.generation,
            status: stopped.status,
            reason: stopped.reason.clone(),
            item: None,
            excerpt: String::new(),
            finished_at: Timestamp(20),
        });
        let operation = Uuid::now_v7();
        assert_eq!(
            parked
                .submit(EndOwner {
                    operation,
                    evidence: EndEvidence::Waiting(parked.wait),
                    disposition: EndDisposition::Settle {
                        record: Box::new(stopped.clone()),
                        report: false
                    },
                    ..parked.end.clone()
                })
                .await
                .unwrap(),
            1
        );
        let receipt = settlement_receipt(&parked.db, operation).unwrap().unwrap();
        assert_eq!(receipt.record, stopped);
        assert!(!receipt.report);
        let before = (parked.current(), parked.row(), parked.reopen_stamp());
        parked.refuse_consumed_wait().await;
        assert_eq!(
            settlement_receipt(&parked.db, operation).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(generation(&parked.db, parked.id).unwrap(), Some(receipt));
        assert_eq!(
            (parked.current(), parked.row(), parked.reopen_stamp()),
            before
        );
        close(parked.store).await;
    }

    #[tokio::test]
    async fn continuation_keeps_its_turn_before_parked_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        let active = generation(&parked.db, parked.id).unwrap().unwrap();
        let grant = parked.issuer.grant(&active.record);
        let waiting = WaitingTurn {
            stamp: parked.end.turn,
            wait: parked.wait,
        };
        write(
            &parked.store,
            Write::ClaimWake {
                person: None,
                wake: WakeReservation {
                    operation: Uuid::now_v7(),
                    receiver: parked.id.child,
                    predecessor: parked.end.owner,
                    waiting,
                    reservation: grant.id(),
                },
                proof: grant.proof(),
            },
        )
        .await
        .unwrap();
        let owner = parked.current().key;
        let operation = Uuid::now_v7();
        let turn = TurnId::new();
        let acceptance = Acceptance {
            parent: parked.id.child,
            target: InputTarget { turn, steer: None },
            input: TurnInput::text("continue the wait"),
            reports: Vec::new(),
        };
        write(
            &parked.store,
            Write::AcceptOwned {
                operation,
                acceptance: acceptance.clone(),
                owner,
                conditions: InputConditions {
                    waiting: Some(waiting),
                    ..InputConditions::default()
                },
            },
        )
        .await
        .unwrap();
        let successor = parked.current();
        assert_eq!(successor.phase, OwnerPhase::InputCommitted);
        assert_eq!(successor.key.reservation, Some(grant.id()));
        assert_eq!(successor.key.generation, Some(parked.id.generation));
        assert_eq!(successor.turn.unwrap().turn, turn);
        assert_eq!(successor.wait, None);
        assert!(successor.slot_held);
        let before = (parked.row(), parked.reopen_stamp());
        parked.refuse_consumed_wait().await;
        assert_eq!(parked.current(), successor);
        assert_eq!(generation(&parked.db, parked.id).unwrap(), Some(active));
        assert_eq!(
            acceptance_receipt(&parked.db, operation).unwrap(),
            Some(acceptance)
        );
        assert_eq!((parked.row(), parked.reopen_stamp()), before);
        close(parked.store).await;
    }

    #[tokio::test]
    async fn absent_and_replaced_parent_get_no_parked_timeout_report() {
        let directory = tempfile::tempdir().unwrap();
        for replace in [false, true] {
            let parked = ParkedWait::new(&directory.path().join(format!("{replace}.db"))).await;
            parked
                .db
                .execute(
                    "DELETE FROM sessions WHERE id = ?1",
                    [parked.id.parent.as_uuid()],
                )
                .unwrap();
            if replace {
                insert_session(&parked.db, parked.id.parent);
            }
            parked.commit(false).await;
            close(parked.store).await;
        }
    }

    #[tokio::test]
    async fn parked_timeout_write_failure_rolls_back() {
        let directory = tempfile::tempdir().unwrap();
        let parked = ParkedWait::new(&directory.path().join("fleet.db")).await;
        let stamp = parked.reopen_stamp();
        let before = (
            parked.current(),
            parked.row(),
            generation(&parked.db, parked.id).unwrap(),
        );
        parked.db.execute_batch(
            "CREATE TABLE parked_timeout_fault (enabled INTEGER, old_stamp BLOB);
             INSERT INTO parked_timeout_fault SELECT 1, reopen_generation FROM sessions WHERE state = 'parked';
             CREATE TRIGGER refuse_parked_timeout_receipt AFTER INSERT ON broker_delivery_owner_operations
             WHEN NEW.kind = 'end_owner' AND NEW.pending_effects = 1
                  AND EXISTS (SELECT 1 FROM parked_timeout_fault WHERE enabled = 1)
                  AND EXISTS (SELECT 1 FROM sessions WHERE id = NEW.session_id AND state = 'failed'
                              AND reopen_generation IS NOT (SELECT old_stamp FROM parked_timeout_fault))
                  AND EXISTS (SELECT 1 FROM broker_delivery_turn_owners WHERE session_id = NEW.session_id AND phase = 'idle')
                  AND EXISTS (SELECT 1 FROM broker_delivery_generations WHERE child_id = NEW.session_id AND state = 'settled')
             BEGIN SELECT RAISE(FAIL, 'scripted receipt failure'); END;",
        ).unwrap();
        assert!(matches!(parked.submit(parked.end.clone()).await,
            Err(StoreError::Constraint(reason)) if reason == "scripted receipt failure"));
        assert_eq!(
            parked.reopen_stamp(),
            stamp,
            "rollback changed the reopen stamp"
        );
        assert_eq!(
            (
                parked.current(),
                parked.row(),
                generation(&parked.db, parked.id).unwrap()
            ),
            before
        );
        assert_eq!(parked.receipt(), None);
        assert_eq!(parked.effect(), None);
        assert_eq!(unread(&parked.db, parked.id.parent, None, 10).unwrap(), []);
        parked
            .db
            .execute("UPDATE parked_timeout_fault SET enabled = 0", [])
            .unwrap();
        parked.commit(true).await;
        close(parked.store).await;
    }
}

async fn accepted_dispatch_fixture(path: &Path) -> (Store, DispatchOwner) {
    let session = SessionId::new();
    let conn = fixture(path, 28, &[session]);
    drop(conn);
    let store = Store::open(path, StoreConfig::default()).unwrap();
    cutover::activate_store(&store).await.unwrap();
    let dispatch = claim_dispatch_fixture(&store, session).await;
    (store, dispatch)
}

async fn install_input_life(store: &Store, session: SessionId) -> InputOwner {
    let expected = store
        .read(move |conn| owner_snapshot(conn, session))
        .await
        .unwrap()
        .unwrap();
    write(
        store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session,
            expected,
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    store
        .read(move |conn| owner_snapshot(conn, session))
        .await
        .unwrap()
        .unwrap()
        .key
}

async fn claim_dispatch_fixture(store: &Store, session: SessionId) -> DispatchOwner {
    let owner = install_input_life(store, session).await;
    let turn = TurnStamp {
        life: owner.life.unwrap(),
        turn: TurnId::new(),
        revision: owner.revision,
    };
    write(
        store,
        Write::AcceptOwned {
            operation: Uuid::now_v7(),
            acceptance: Acceptance {
                parent: session,
                target: InputTarget {
                    turn: turn.turn,
                    steer: None,
                },
                input: TurnInput::text("send exactly once"),
                reports: Vec::new(),
            },
            owner,
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    DispatchOwner {
        operation: Uuid::now_v7(),
        session,
        owner,
        turn,
        attempt: DispatchAttempt::First,
        update: DispatchUpdate::Submit,
    }
}

async fn running_dispatch_fixture(store: &Store, session: SessionId) -> DispatchOwner {
    let claim = claim_dispatch_fixture(store, session).await;
    write(store, Write::DispatchOwner(Box::new(claim)))
        .await
        .unwrap();
    write(
        store,
        Write::DispatchOwner(Box::new(DispatchOwner {
            operation: Uuid::now_v7(),
            update: DispatchUpdate::Resolve(DispatchVerdict::Sent),
            ..claim
        })),
    )
    .await
    .unwrap();
    claim
}

#[tokio::test]
async fn cutover_keeps_exact_input_pending_after_the_writer_claims_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, child) = (SessionId::new(), SessionId::new());
    drop(fixture(&path, 28, &[parent, child]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let expected = store
        .read_blocking(|conn| owner_snapshot(conn, parent))
        .unwrap()
        .unwrap();
    write(
        &store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: parent,
            expected,
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    let owner = store
        .read_blocking(|conn| owner_snapshot(conn, parent))
        .unwrap()
        .unwrap()
        .key;
    let report = cutover_report(&store, parent, child).await;
    for expire in [true, false] {
        let operation = Uuid::now_v7();
        let input = acceptance(report);
        let conditions = InputConditions {
            deadline: expire.then(|| std::time::Instant::now() + Duration::from_secs(5)),
            ..InputConditions::default()
        };
        let (admitted, claimed) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel();
        INPUT_CLAIM_GATES.lock().push(InputClaimGate {
            operation,
            admitted,
            release: released,
        });
        let mut attempt = Box::pin(cutover::commit_owned_input(
            &store,
            operation,
            input.clone(),
            owner,
            conditions,
            || true,
        ));
        tokio::select! {
            claimed = claimed => claimed.unwrap(),
            verdict = &mut attempt => panic!("input resolved before its writer claim: {verdict:?}"),
        }
        let early_verdict = tokio::time::timeout(Duration::from_secs(6), &mut attempt).await;
        let before = store
            .read_blocking(|conn| acceptance_receipt(conn, operation))
            .unwrap();
        release.send(()).unwrap();
        assert!(
            early_verdict.is_err(),
            "input resolved before its writer: {early_verdict:?}"
        );
        assert_eq!(before, None);
        let verdict = tokio::time::timeout(WAIT, &mut attempt).await.unwrap();
        let (expected, receipt) = if expire {
            (cutover::InputCommit::Refused("reopen_timeout".into()), None)
        } else {
            (cutover::InputCommit::Committed, Some(input))
        };
        assert_eq!(verdict, expected);
        store
            .read_blocking(|conn| {
                assert_eq!(acceptance_receipt(conn, operation)?, receipt);
                assert_eq!(unread(conn, parent, None, 10)?.len(), usize::from(expire));
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

#[tokio::test]
async fn shutdown_does_not_turn_a_claimed_input_into_a_refusal() {
    use cutover::{InputCommit, commit_owned_input_until_shutdown};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, _issuer, record, reserved) = charged_reservation_fixture(&path).await;
    let operation = Uuid::now_v7();
    let acceptance = Acceptance {
        parent: record.child,
        target: InputTarget {
            turn: TurnId::new(),
            steer: None,
        },
        input: TurnInput::text("commit during shutdown"),
        reports: Vec::new(),
    };
    let (admitted, claimed) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    INPUT_CLAIM_GATES.lock().push(InputClaimGate {
        operation,
        admitted,
        release: released,
    });
    let (shutdown, cancelled) = tokio::sync::oneshot::channel();
    let mut attempt = Box::pin(commit_owned_input_until_shutdown(
        &store,
        operation,
        acceptance.clone(),
        reserved.key,
        InputConditions::default(),
        || true,
        async { cancelled.await.unwrap() },
    ));
    tokio::select! {
        claimed = claimed => claimed.unwrap(),
        verdict = &mut attempt => panic!("input resolved before its writer claim: {verdict:?}"),
    }
    shutdown.send(()).unwrap();
    let verdict = tokio::time::timeout(Duration::from_secs(1), &mut attempt).await;
    release.send(()).unwrap();
    drop(attempt);
    store.flush().await.unwrap();
    assert_eq!(verdict.unwrap(), InputCommit::Unresolved);
    assert_eq!(
        store
            .read_blocking(|conn| acceptance_receipt(conn, operation))
            .unwrap(),
        Some(acceptance)
    );
    close(store).await;
}

#[tokio::test]
async fn owned_acceptance_rechecks_deadline_at_commit() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use crate::ops::{GuardedOp, Op};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (receiver, child) = (SessionId::new(), SessionId::new());
    let conn = fixture(&path, 28, &[receiver, child]);
    let incarnation = conn
        .query_row(
            "UPDATE broker_delivery_turn_owners SET life_id = 1, revision = 1
             WHERE session_id = ?1 RETURNING session_incarnation",
            [receiver.as_bytes()],
            |row| row.get(0),
        )
        .unwrap();
    drop(conn);
    let store = Store::open(
        &path,
        StoreConfig {
            read_pool_size: 1,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    cutover::activate_store(&store).await.unwrap();
    let report = cutover_report(&store, receiver, child).await;
    let input = acceptance(report);
    let operation = Uuid::now_v7();
    let owner = InputOwner {
        incarnation,
        parent: None,
        parent_incarnation: None,
        reservation: None,
        generation: None,
        revision: 1,
        life: Some(1),
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    let accept = |operation, deadline| {
        WriteCmd::BrokerDelivery(Box::new(Write::AcceptOwned {
            operation,
            acceptance: input.clone(),
            owner,
            conditions: InputConditions {
                deadline,
                ..InputConditions::default()
            },
        }))
    };
    let applied_before_expiry = Arc::new(AtomicBool::new(false));
    let witness = Arc::clone(&applied_before_expiry);
    let pause_commit = Op::Guarded(Box::new(GuardedOp {
        op: Op::Batch(Vec::new()),
        check: Box::new(move || {
            let now = Instant::now();
            witness.store(now < deadline, Ordering::Relaxed);
            std::thread::sleep(deadline.saturating_duration_since(now));
            true
        }),
    }));
    let result = tokio::time::timeout(
        WAIT,
        store.submit_prepared_for_test(Op::Batch(vec![
            accept(operation, Some(deadline))
                .prepare(Timestamp::now())
                .unwrap(),
            pause_commit,
        ])),
    )
    .await
    .unwrap();
    assert!(applied_before_expiry.load(Ordering::Relaxed));
    assert!(matches!(result, Err(StoreError::Refused(reason)) if reason == "reopen_timeout"));
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert!(generation(conn, report)?.unwrap().accepted_by.is_none());
            assert_eq!(
                ownership::input_receipt_matches(
                    conn,
                    operation,
                    &input,
                    owner,
                    &InputConditions::default(),
                )?,
                None
            );
            Ok(())
        })
        .unwrap();
    let successful = Uuid::now_v7();
    let (holding, held) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    let reader = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .read(move |_| {
                    holding.send(()).unwrap();
                    released.recv_timeout(WAIT).unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        }
    });
    tokio::time::timeout(WAIT, held).await.unwrap().unwrap();
    let denied = tokio::time::timeout(
        WAIT,
        cutover::commit_owned_input(
            &store,
            operation,
            input.clone(),
            owner,
            InputConditions {
                deadline: Some(deadline),
                ..InputConditions::default()
            },
            || true,
        ),
    )
    .await;
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, reader).await.unwrap().unwrap();
    store
        .read_blocking(|conn| {
            assert!(generation(conn, report)?.unwrap().accepted_by.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        denied.unwrap(),
        cutover::InputCommit::Refused("reopen_timeout".into())
    );
    write_cmd(&store, accept(successful, None)).await.unwrap();
    write_cmd(&store, accept(successful, Some(deadline)))
        .await
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn owned_start_does_not_consume_a_grant_under_a_committed_turn() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, receiver, child) = (SessionId::new(), SessionId::new(), SessionId::new());
    let conn = fixture(&path, 28, &[parent, receiver, child]);
    let incarnation = |session: SessionId| -> i64 {
        conn.query_row(
            "SELECT session_incarnation FROM broker_delivery_turn_owners WHERE session_id = ?1",
            [session.as_bytes()],
            |row| row.get(0),
        )
        .unwrap()
    };
    let expected = StartOwner {
        incarnation: incarnation(receiver),
        revision: 1,
        life: Some(1),
        parent_incarnation: incarnation(parent),
        root_incarnation: incarnation(parent),
        predecessor: None,
    };
    conn.execute(
        "UPDATE broker_delivery_turn_owners SET life_id = 1, revision = 1 WHERE session_id = ?1",
        [receiver.as_bytes()],
    )
    .unwrap();
    drop(conn);

    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let report = cutover_report(&store, receiver, child).await;
    let input = acceptance(report);
    let run = record(parent, receiver, 1, DelegationStatus::Running);
    let grant = issuer.grant(&run);
    let reservation_id = grant.id();
    let generation_id = GenerationId::from(&run);
    let start = Write::StartOwned {
        operation: Uuid::now_v7(),
        record: run,
        reservation: grant.proof(),
        reservation_id,
        expected,
    };
    let operation = Uuid::now_v7();
    write(
        &store,
        Write::AcceptOwned {
            operation,
            acceptance: input.clone(),
            owner: InputOwner {
                incarnation: expected.incarnation,
                parent: None,
                parent_incarnation: None,
                reservation: None,
                generation: None,
                revision: 1,
                life: Some(1),
            },
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    let result = write(&store, start).await;
    assert!(matches!(result, Err(StoreError::Refused(reason)) if reason == "receiver_busy"));
    store
        .read_blocking(|conn| {
            assert!(generation(conn, generation_id)?.is_none());
            let consumed: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM broker_delivery_consumed_reservations WHERE id = ?1)",
                [reservation_id.as_uuid()],
                |row| row.get(0),
            )?;
            assert!(!consumed);
            assert_eq!(acceptance_receipt(conn, operation)?, Some(input));
            assert_eq!(
                generation(conn, report)?.unwrap().accepted_by,
                Some(operation)
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn owned_start_revalidates_parent_incarnation_and_replays_exactly() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, receiver) = (SessionId::new(), SessionId::new());
    let conn = fixture(&path, 28, &[parent, receiver]);
    let incarnation = |session: SessionId| -> i64 {
        conn.query_row(
            "SELECT session_incarnation FROM broker_delivery_turn_owners WHERE session_id = ?1",
            [session.as_bytes()],
            |row| row.get(0),
        )
        .unwrap()
    };
    let old_parent = incarnation(parent);
    let receiver_incarnation = incarnation(receiver);
    conn.execute("DELETE FROM sessions WHERE id = ?1", [parent.as_bytes()])
        .unwrap();
    insert_session(&conn, parent);
    let new_parent = incarnation(parent);
    assert!(old_parent < new_parent);
    drop(conn);

    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let running = record(parent, receiver, 1, DelegationStatus::Running);
    let grant = issuer.grant(&running);
    let reservation_id = grant.id();
    let key = GenerationId::from(&running);
    let old = StartOwner {
        incarnation: receiver_incarnation,
        revision: 0,
        life: None,
        parent_incarnation: old_parent,
        root_incarnation: old_parent,
        predecessor: None,
    };
    let current = StartOwner {
        parent_incarnation: new_parent,
        root_incarnation: new_parent,
        ..old
    };
    let proof = grant.proof();
    let command = |operation, expected| Write::StartOwned {
        operation,
        record: running.clone(),
        reservation: proof.clone(),
        reservation_id,
        expected,
    };
    let result = write(&store, command(Uuid::now_v7(), old)).await;
    assert!(matches!(result, Err(StoreError::Refused(reason)) if reason == "reservation_stale"));
    let operation = Uuid::now_v7();
    write(&store, command(operation, current)).await.unwrap();
    drop(grant);
    write(&store, command(operation, current)).await.unwrap();
    let different = write(&store, command(operation, old)).await;
    assert!(
        matches!(different, Err(StoreError::Refused(reason)) if reason == "operation_mismatch")
    );
    store
        .read_blocking(|conn| {
            assert_eq!(
                generation(conn, key)?.unwrap().reservation,
                Some(reservation_id)
            );
            let owner: (String, i64, i64, Uuid) = conn.query_row(
                "SELECT phase, revision, parent_incarnation, reservation_id
             FROM broker_delivery_turn_owners WHERE session_id = ?1 AND slot_held = 1",
                [receiver.as_bytes()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            assert_eq!(
                owner,
                ("reserved".into(), 1, new_parent, reservation_id.as_uuid())
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_recovers_inspection_only_repair() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let terminal = record(parent, child, 1, DelegationStatus::Completed);
    let key = GenerationId::from(&terminal);
    let (store, import) = imported_fixture(&path, &terminal, &[parent, child]).await;
    write(&store, Write::ActivateCutover(import)).await.unwrap();
    write(&store, repair_proof(import, &terminal))
        .await
        .unwrap();
    close(store).await;

    let store = open(&path);
    cutover::recover_generations(&store, import, Timestamp(20))
        .await
        .unwrap();
    cutover::recover_generations(&store, import, Timestamp(30))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            let snapshot = generation(conn, key)?.unwrap();
            assert_eq!(snapshot.state, GenerationState::Settled);
            assert_eq!(snapshot.record, terminal);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_restart_keeps_a_potentially_executing_legacy_generation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let conn = fixture(&path, 27, &[parent, child]);
    let running = record(parent, child, 1, DelegationStatus::Running);
    legacy(&conn, &running);
    conn.execute(
        "UPDATE sessions SET state = 'running', root_id = ?2 WHERE id = ?1",
        params![child.as_uuid(), parent.as_uuid()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
         VALUES (?1, ?2, 1, 'active', ?3)",
        params![
            parent.as_uuid(),
            child.as_uuid(),
            serde_json::to_string(&running).unwrap()
        ],
    )
    .unwrap();
    drop(conn);

    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    let key = GenerationId::from(&running);
    for now in [Timestamp(20), Timestamp(30)] {
        assert_eq!(
            cutover::recover_generations(&store, import, now)
                .await
                .unwrap(),
            []
        );
        store
            .read_blocking(|conn| {
                let owner = owner_snapshot(conn, child)?.unwrap();
                assert_eq!(owner.phase, OwnerPhase::RecoveryOnly);
                assert!(owner.slot_held);
                assert_eq!(owner.turn, None);
                assert_eq!(
                    generation(conn, key)?.unwrap().state,
                    GenerationState::Active
                );
                assert_eq!(unread(conn, parent, None, 10)?, []);
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

#[tokio::test]
async fn legacy_release_requires_exact_proof_and_records_the_person_stop() {
    use fleet_core::model::HarnessKind;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let provider_child = SessionId::new();
    let person_child = SessionId::new();
    let conn = fixture(&path, 27, &[parent, provider_child, person_child]);
    for (child, record_active) in [(provider_child, true), (person_child, false)] {
        let running = record(parent, child, 1, DelegationStatus::Running);
        legacy(&conn, &running);
        conn.execute(
            "UPDATE sessions SET state = 'running', root_id = ?2,
             data = '{\"native\":{\"id\":\"legacy-native\"}}' WHERE id = ?1",
            params![child.as_uuid(), parent.as_uuid()],
        )
        .unwrap();
        if record_active {
            conn.execute(
                "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
                 VALUES (?1, ?2, 1, 'active', ?3)",
                params![parent.as_uuid(), child.as_uuid(), serde_json::to_string(&running).unwrap()],
            )
            .unwrap();
        }
    }
    drop(conn);
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let current = |child| {
        store
            .read_blocking(|conn| Ok(owner_snapshot(conn, child)?.unwrap().key))
            .unwrap()
    };
    let evidence = |native_id: &str| {
        LegacyReleaseEvidence::ConfirmedCessation(LegacyHarnessSession {
            harness: HarnessKind::Fake,
            agent: None,
            endpoint: None,
            native_id: Some(native_id.into()),
        })
    };
    let mut provider = ReleaseLegacyOwner {
        operation: Uuid::now_v7(),
        session: provider_child,
        owner: current(provider_child),
        evidence: evidence("replacement-native"),
        at: Timestamp(20),
    };
    let command =
        |release: &ReleaseLegacyOwner| Write::ReleaseLegacyOwner(Box::new(release.clone()));
    let mismatch = write(&store, command(&provider)).await;
    assert!(
        matches!(mismatch, Err(StoreError::Refused(reason)) if reason == "legacy_cessation_mismatch")
    );
    let unproved = write(
        &store,
        Write::Settle {
            operation: Uuid::now_v7(),
            record: record(parent, provider_child, 1, DelegationStatus::Stopped),
            report: false,
        },
    )
    .await;
    assert!(
        matches!(unproved, Err(StoreError::Refused(reason)) if reason == "legacy_owner_fenced")
    );
    provider.evidence = evidence("legacy-native");
    provider.owner.revision += 1;
    let stale = write(&store, command(&provider)).await;
    assert!(
        matches!(stale, Err(StoreError::Refused(reason)) if reason == "reopen_revision_changed")
    );
    provider.owner = current(provider_child);
    let person = ReleaseLegacyOwner {
        operation: Uuid::now_v7(),
        session: person_child,
        owner: current(person_child),
        evidence: LegacyReleaseEvidence::PersonStop { connection: 42 },
        at: Timestamp(30),
    };
    for release in [&provider, &person] {
        let first = store
            .write(WriteCmd::BrokerDelivery(Box::new(command(release))))
            .await
            .unwrap();
        let replay = store
            .write(WriteCmd::BrokerDelivery(Box::new(command(release))))
            .await
            .unwrap();
        assert_eq!(first.rows, 1);
        assert_eq!(replay.rows, 0);
        store
            .read_blocking(|conn| {
                let owner = owner_snapshot(conn, release.session)?.unwrap();
                assert!(!owner.slot_held);
                assert_eq!(owner.phase, OwnerPhase::Idle);
                assert_eq!(owner.key.revision, release.owner.revision + 1);
                let receipt = settlement_receipt(conn, release.operation)?.unwrap();
                assert_eq!(receipt.record.status, DelegationStatus::Stopped);
                assert_eq!(receipt.record.child, release.session);
                let audit: String = conn.query_row(
                    "SELECT outcome FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                    [release.operation],
                    |row| row.get(0),
                )?;
                let expected = match release.evidence {
                    LegacyReleaseEvidence::ConfirmedCessation(_) => serde_json::json!({
                        "actor": "provider", "reason": "legacy_provider_ceased", "at": 20
                    }),
                    LegacyReleaseEvidence::PersonStop { .. } => serde_json::json!({
                        "actor": "person", "connection": 42, "reason": "stale_legacy_owner_released", "at": 30
                    }),
                };
                assert_eq!(serde_json::from_str::<serde_json::Value>(&audit)?, expected);
                assert_eq!(unread(conn, parent, None, 10)?, []);
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

#[tokio::test]
async fn cutover_recovers_interrupted_generation_and_unprojected_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let interrupted = SessionId::new();
    let completed = SessionId::new();
    drop(fixture(&path, 21, &[parent, interrupted, completed]));
    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    let active = record(parent, interrupted, 1, DelegationStatus::Running);
    let key = GenerationId::from(&active);
    write(&store, Write::Start(active)).await.unwrap();
    let done = cutover_report(&store, parent, completed).await;
    assert_eq!(
        store
            .read_blocking(|conn| crate::delegations::get(conn, completed))
            .unwrap(),
        None
    );
    close(store).await;

    let store = open(&path);
    for now in [Timestamp(20), Timestamp(30)] {
        assert_eq!(
            cutover::recover_generations(&store, import, now)
                .await
                .unwrap(),
            []
        );
    }
    store
        .read_blocking(|conn| {
            assert_eq!(count_active_children(conn, parent)?, 0);
            let interrupted = generation(conn, key)?.unwrap();
            assert_eq!(interrupted.state, GenerationState::Settled);
            assert_eq!(
                interrupted.record.reason.as_deref(),
                Some("daemon_restarted")
            );
            assert_eq!(interrupted.record.updated_at, Timestamp(20));
            assert_eq!(
                crate::delegations::get(conn, key.child)?,
                Some(interrupted.record)
            );
            assert_eq!(
                crate::delegations::get(conn, completed)?,
                generation(conn, done)?.map(|row| row.record)
            );
            assert_eq!(unread(conn, parent, None, 10)?.len(), 2);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn cutover_recovers_other_trees_when_settlement_and_quarantine_fail() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let blocked_parent = SessionId::new();
    let blocked_child = SessionId::new();
    let healthy_parent = SessionId::new();
    let healthy_child = SessionId::new();
    let conn = fixture(
        &path,
        21,
        &[blocked_parent, blocked_child, healthy_parent, healthy_child],
    );
    conn.execute_batch("CREATE TABLE blocked_generation (child_id BLOB PRIMARY KEY);
        CREATE TRIGGER refuse_blocked_settlement BEFORE UPDATE OF state ON broker_delivery_generations
        WHEN NEW.state IN ('settled', 'quarantined')
            AND EXISTS (SELECT 1 FROM blocked_generation WHERE child_id = NEW.child_id)
        BEGIN SELECT RAISE(ABORT, 'synthetic write refusal'); END;").unwrap();
    conn.execute(
        "INSERT INTO blocked_generation VALUES (?1)",
        [blocked_child.as_bytes()],
    )
    .unwrap();
    drop(conn);
    let blocked = record(blocked_parent, blocked_child, 1, DelegationStatus::Running);
    let blocked_id = GenerationId::from(&blocked);
    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    write(&store, Write::Start(blocked)).await.unwrap();
    close(store).await;

    let store = open(&path);
    for generation_number in [1, 2] {
        let healthy = record(
            healthy_parent,
            healthy_child,
            generation_number,
            DelegationStatus::Running,
        );
        let healthy_id = GenerationId::from(&healthy);
        write(&store, Write::Start(healthy)).await.unwrap();
        assert_eq!(
            tokio::time::timeout(
                WAIT,
                cutover::recover_generations(&store, import, Timestamp(20))
            )
            .await
            .unwrap()
            .unwrap(),
            if generation_number == 1 {
                vec![blocked_id]
            } else {
                Vec::new()
            }
        );
        store
            .read_blocking(|conn| {
                assert_eq!(
                    generation(conn, blocked_id)?.unwrap().state,
                    GenerationState::Active
                );
                assert_eq!(unread(conn, blocked_parent, None, 10)?, []);
                assert_eq!(count_active_children(conn, blocked_parent)?, 0);
                assert_eq!(
                    cutover::disposition(conn, blocked_id)?,
                    Some(cutover::Disposition::StorageError)
                );
                assert_eq!(
                    generation(conn, healthy_id)?.unwrap().state,
                    GenerationState::Settled
                );
                assert_eq!(
                    unread(conn, healthy_parent, None, 10)?.len(),
                    generation_number as usize
                );
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

#[tokio::test]
async fn cutover_refuses_an_orphan_and_a_legacy_writer() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let running = record(parent, SessionId::new(), 1, DelegationStatus::Running);
    let conn = fixture(&path, 27, &[parent]);
    legacy(&conn, &running);
    drop(conn);

    let store = open(&path);
    let refusal = super::cutover::activate_store(&store).await.unwrap_err();
    assert!(
        matches!(refusal, StoreError::Refused(reason) if reason == "delivery import page: child session does not exist")
    );
    let phase = store.read_blocking(activation).unwrap();
    assert!(matches!(phase, Activation::Importing(_)));
    close(store).await;

    let mut legacy_conn = Connection::open(&path).unwrap();
    let refusal =
        crate::migrate::run(&mut legacy_conn, &path, &crate::migrate::STEPS[..27]).unwrap_err();
    assert!(matches!(
        refusal,
        StoreError::SchemaTooNew {
            found: crate::SCHEMA_VERSION,
            supported: 27
        }
    ));
    drop(legacy_conn);

    let store = open(&path);
    assert!(super::cutover::activate_store(&store).await.is_err());
    assert_eq!(store.read_blocking(activation).unwrap(), phase);
    close(store).await;
}

#[tokio::test]
async fn split_generations_restart_replays_only_unaccepted_reports() {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 19, &[parent, child]));
    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    let mut receipts = Vec::new();
    for generation in [1, 2] {
        write(
            &store,
            Write::Start(record(parent, child, generation, DelegationStatus::Running)),
        )
        .await
        .unwrap();
        let operation = Uuid::now_v7();
        let settled = record(parent, child, generation, DelegationStatus::Completed);
        let command = Write::Settle {
            operation,
            record: settled.clone(),
            report: true,
        };
        write(&store, command.clone()).await.unwrap();
        write(&store, command).await.unwrap();
        receipts.push((operation, settled));
    }
    let older = GenerationId::from(&receipts[0].1);
    let newer = GenerationId::from(&receipts[1].1);
    let (older_operation, older_record) = &receipts[0];
    let original_settlement = store
        .read_blocking(|conn| settlement_receipt(conn, *older_operation))
        .unwrap()
        .unwrap();
    close(store).await;
    let store = open(&path);
    store
        .read_blocking(|conn| {
            let first = unread(conn, parent, None, 1)?;
            let second = unread(conn, parent, Some(older), 1)?;
            assert_eq!(GenerationId::from(&first[0].record), older);
            assert_eq!(GenerationId::from(&second[0].record), newer);
            for (operation, record) in &receipts {
                assert_eq!(
                    settlement_receipt(conn, *operation)?.unwrap().record,
                    *record
                );
            }
            Ok(())
        })
        .unwrap();
    let operation = Uuid::now_v7();
    let accepted = acceptance(older);
    let mut invalid = accepted.clone();
    invalid.reports.push(GenerationId {
        generation: 3,
        ..newer
    });
    assert!(matches!(
        write(
            &store,
            Write::Accept {
                operation,
                acceptance: invalid
            }
        )
        .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert_eq!(unread(conn, parent, None, 10)?.len(), 2);
            Ok(())
        })
        .unwrap();
    let command = Write::Accept {
        operation,
        acceptance: accepted.clone(),
    };
    write(&store, command.clone()).await.unwrap();
    let update = record(parent, child, 3, DelegationStatus::Running);
    write_cmd(&store, WriteCmd::UpsertDelegation(update.clone()))
        .await
        .unwrap();
    close(store).await;

    let store = open(&path);
    write(&store, command).await.unwrap();
    write(
        &store,
        Write::Settle {
            operation: *older_operation,
            record: older_record.clone(),
            report: true,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        write(
            &store,
            Write::Accept {
                operation: Uuid::now_v7(),
                acceptance: acceptance(older)
            }
        )
        .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(crate::delegations::get(conn, child)?, Some(update));
            for (operation, record) in &receipts {
                assert_eq!(
                    settlement_receipt(conn, *operation)?.unwrap().record,
                    *record
                );
            }
            assert_eq!(acceptance_receipt(conn, operation)?, Some(accepted));
            assert_eq!(
                settlement_receipt(conn, *older_operation)?,
                Some(original_settlement)
            );
            assert_eq!(
                generation(conn, older)?.unwrap().accepted_by,
                Some(operation)
            );
            let pending = unread(conn, parent, None, 10)?;
            assert_eq!(pending.len(), 1);
            assert_eq!(GenerationId::from(&pending[0].record), newer);
            Ok(())
        })
        .unwrap();
    write(
        &store,
        Write::Accept {
            operation: Uuid::now_v7(),
            acceptance: acceptance(newer),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

async fn activate_empty(store: &Store) {
    let import = Uuid::now_v7();
    write(store, Write::BeginImport(import)).await.unwrap();
    write(store, Write::Activate(import)).await.unwrap();
}

async fn start_generation(store: &Store, parent: SessionId, child: SessionId, generation: u32) {
    write(
        store,
        Write::Start(record(parent, child, generation, DelegationStatus::Running)),
    )
    .await
    .unwrap();
}

fn settlement(parent: SessionId, child: SessionId, generation: u32) -> (Uuid, Write) {
    let operation = Uuid::now_v7();
    (
        operation,
        Write::Settle {
            operation,
            record: record(parent, child, generation, DelegationStatus::Completed),
            report: true,
        },
    )
}

#[tokio::test]
async fn admission_reservation_survives_restart_and_settlement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let other = SessionId::new();
    let conn = fixture(&path, 22, &[parent, child, other]);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM turn_inputs", [], |row| row
            .get::<_, u32>(0))
            .expect("migration 0022 provides turn inputs before the reservation upgrade"),
        0,
    );
    let older = record(parent, other, 1, DelegationStatus::Completed);
    conn.execute(
        "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
         VALUES (?1, ?2, 1, 'settled', ?3)",
        params![
            parent.as_bytes(),
            other.as_bytes(),
            serde_json::to_string(&older).unwrap()
        ],
    )
    .unwrap();
    drop(conn);
    let (store, issuer) = open_reserved(&path);
    activate_empty(&store).await;
    let running = record(parent, child, 1, DelegationStatus::Running);
    let grant = issuer.grant(&running);
    let reservation = grant.id();
    let start = Write::StartReserved {
        record: running.clone(),
        reservation: grant.proof(),
    };
    let batch = WriteCmd::Batch(vec![
        WriteCmd::BrokerDelivery(Box::new(start.clone())),
        WriteCmd::BrokerDelivery(Box::new(start.clone())),
    ]);
    write_cmd(&store, batch).await.unwrap();
    refused_write(&store, Write::Start(running.clone())).await;
    let different_grant = issuer.grant(&running);
    refused_write(
        &store,
        Write::StartReserved {
            record: running,
            reservation: different_grant.proof(),
        },
    )
    .await;
    refused_write(
        &store,
        Write::StartReserved {
            record: record(parent, other, 2, DelegationStatus::Running),
            reservation: grant.proof(),
        },
    )
    .await;
    close(store).await;
    drop(issuer);

    let (store, _replacement_issuer) = open_reserved(&path);
    refused_write(&store, start.clone()).await;
    drop(grant);
    refused_write(&store, start).await;
    store
        .read_blocking(|conn| {
            let active = active(conn, Some(parent), None, 10)?;
            assert_eq!(active.len(), 1);
            assert_eq!(active[0].reservation, Some(reservation));
            assert_eq!(
                generation(conn, GenerationId::from(&older))?
                    .unwrap()
                    .reservation,
                None
            );
            Ok(())
        })
        .unwrap();
    let (operation, settle) = settlement(parent, child, 1);
    write(&store, settle).await.unwrap();
    start_generation(&store, parent, child, 2).await;
    store
        .read_blocking(|conn| {
            let receipt = settlement_receipt(conn, operation)?.unwrap();
            assert_eq!(receipt.reservation, Some(reservation));
            assert_eq!(
                unread(conn, parent, None, 10)?[0].reservation,
                Some(reservation)
            );
            let newer = GenerationId {
                parent,
                child,
                generation: 2,
            };
            assert_eq!(generation(conn, newer)?.unwrap().reservation, None);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn release_after_validation_rolls_back_reserved_start() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let (store, issuer) = open_reserved(&path);
    activate_empty(&store).await;
    let running = record(parent, child, 1, DelegationStatus::Running);
    let generation_id = GenerationId::from(&running);
    let grant = issuer.grant(&running);
    let revoked = grant.id();
    let (validated, reached) = tokio::sync::oneshot::channel();
    let (proceed, resume) = mpsc::channel();
    *RESERVED_INSERT_GATE.lock() = Some(ReservedInsertGate {
        id: grant.id(),
        validated,
        proceed: resume,
    });
    let pending = tokio::spawn({
        let store = store.clone();
        let command = Write::StartReserved {
            record: running.clone(),
            reservation: grant.proof(),
        };
        async move { write(&store, command).await }
    });
    tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
    drop(grant);
    proceed.send(()).unwrap();
    let result = pending.await.unwrap();
    assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
    store
        .read_blocking(|conn| {
            assert!(generation(conn, generation_id)?.is_none());
            assert!(!reservation_consumed(conn, revoked)?);
            Ok(())
        })
        .unwrap();

    let replacement = issuer.grant(&running);
    write(
        &store,
        Write::StartReserved {
            record: running,
            reservation: replacement.proof(),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            let active = generation(conn, generation_id)?.unwrap();
            assert_eq!(active.state, GenerationState::Active);
            assert_eq!(active.reservation, Some(replacement.id()));
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn deleted_child_reservation_cannot_admit_a_different_child() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let other = SessionId::new();
    drop(fixture(&path, 21, &[parent, child, other]));
    let (store, issuer) = open_reserved(&path);
    activate_empty(&store).await;
    let original = record(parent, child, 1, DelegationStatus::Running);
    let original_id = GenerationId::from(&original);
    let grant = issuer.grant(&original);
    let unused = issuer.grant(&original);
    write(
        &store,
        Write::StartReserved {
            record: original,
            reservation: grant.proof(),
        },
    )
    .await
    .unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    assert!(
        store
            .read_blocking(|conn| generation(conn, original_id))
            .unwrap()
            .is_none()
    );

    refused_write(
        &store,
        Write::StartReserved {
            record: record(parent, other, 1, DelegationStatus::Running),
            reservation: unused.proof(),
        },
    )
    .await;
    let other_start = record(parent, other, 1, DelegationStatus::Running);
    let fresh = issuer.grant(&other_start);
    assert_ne!(grant.id(), fresh.id());
    write(
        &store,
        Write::StartReserved {
            record: other_start,
            reservation: fresh.proof(),
        },
    )
    .await
    .unwrap();
    close(store).await;
}

#[tokio::test]
async fn only_reservation_issuers_require_exclusive_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let config = StoreConfig::default();
    let (store, issuer) = open_reserved(&path);
    let refuses_broker = || {
        assert!(matches!(
            Store::open_with_broker_reservations(&path, &config),
            Err(StoreError::Refused(_))
        ));
    };
    refuses_broker();
    let reader =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_eq!(
        reader
            .query_row("SELECT count(*) FROM sessions", [], |row| row
                .get::<_, u32>(0))
            .unwrap(),
        0,
    );
    drop(reader);
    let ordinary = open(&path);
    close(store).await;
    refuses_broker();
    drop(issuer);

    let (next, issuer) = open_reserved(&path);
    drop(issuer);
    refuses_broker();
    close(next).await;
    close(ordinary).await;
}

#[tokio::test]
async fn a_second_reservation_issuer_is_refused_while_configuration_is_locked() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, issuer) = open_reserved(&path);
    let configure = std::fs::OpenOptions::new()
        .write(true)
        .open(directory.path().join("fleet.db.open-lock"))
        .unwrap();
    configure.lock().unwrap();

    let (result, receive) = mpsc::channel();
    let opener = std::thread::spawn(move || {
        let opened = Store::open_with_broker_reservations(&path, &StoreConfig::default());
        result
            .send(matches!(opened, Err(StoreError::Refused(_))))
            .unwrap();
    });
    let before_unlock = receive.recv_timeout(WAIT);
    drop(configure);
    opener.join().unwrap();
    assert_eq!(
        before_unlock,
        Ok(true),
        "second broker waited for configuration"
    );
    close(store).await;
    drop(issuer);
}

fn reservation_consumed(conn: &Connection, id: ReservationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM broker_delivery_consumed_reservations WHERE id = ?1)",
        [id.as_uuid()],
        |row| row.get(0),
    )?)
}

#[tokio::test]
async fn consumed_reservation_cannot_restart_a_restored_child() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let (store, issuer) = open_reserved(&path);
    activate_empty(&store).await;
    let running = record(parent, child, 1, DelegationStatus::Running);
    let grant = issuer.grant(&running);
    let consumed = grant.id();
    let original_id = GenerationId::from(&running);
    let start = Write::StartReserved {
        record: running.clone(),
        reservation: grant.proof(),
    };
    write(&store, start.clone()).await.unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    insert_session(&Connection::open(&path).unwrap(), child);
    let next = record(parent, child, 2, DelegationStatus::Running);
    refused_write(
        &store,
        Write::StartReserved {
            record: next.clone(),
            reservation: grant.proof(),
        },
    )
    .await;
    refused_write(&store, start).await;

    let fresh = issuer.grant(&next);
    write(
        &store,
        Write::StartReserved {
            record: next,
            reservation: fresh.proof(),
        },
    )
    .await
    .unwrap();
    close(store).await;
    drop(issuer);

    let (reopened, _issuer) = open_reserved(&path);
    reopened
        .read_blocking(|conn| {
            assert!(generation(conn, original_id)?.is_none());
            assert!(reservation_consumed(conn, consumed)?);
            Ok(())
        })
        .unwrap();
    close(reopened).await;
}

#[tokio::test]
async fn reservation_start_rejects_a_different_parent_or_root() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let root = SessionId::new();
    let other = SessionId::new();
    drop(fixture(&path, 21, &[parent, child, root, other]));
    let (store, issuer) = open_reserved(&path);
    activate_empty(&store).await;
    let mut running = record(parent, child, 1, DelegationStatus::Running);
    running.root = root;
    let grant = issuer.grant(&running);
    let wrong_parent = Delegation {
        parent: other,
        ..running.clone()
    };
    let wrong_root = Delegation {
        root: other,
        ..running.clone()
    };
    let wrong_generation = Delegation {
        generation: 2,
        ..running.clone()
    };
    for record in [wrong_parent, wrong_root, wrong_generation] {
        refused_write(
            &store,
            Write::StartReserved {
                record,
                reservation: grant.proof(),
            },
        )
        .await;
    }
    write(
        &store,
        Write::StartReserved {
            record: running,
            reservation: grant.proof(),
        },
    )
    .await
    .unwrap();
    close(store).await;
}

#[tokio::test]
async fn hidden_parent_holds_its_report_until_reopened() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let id = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let conn = fixture(&path, 20, &[parent, child]);
    conn.execute("UPDATE sessions SET hidden = 1", []).unwrap();
    drop(conn);
    let store = open(&path);
    activate_empty(&store).await;
    start_generation(&store, parent, child, 1).await;
    let (operation, command) = settlement(parent, child, 1);
    write(&store, command).await.unwrap();
    store
        .read_blocking(|conn| {
            let receipt = settlement_receipt(conn, operation)?.unwrap();
            assert_eq!((receipt.report, receipt.accepted_by), (true, None));
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    let accepted = acceptance(id);
    let acceptance_operation = Uuid::now_v7();
    let command = Write::Accept {
        operation: acceptance_operation,
        acceptance: accepted.clone(),
    };
    assert!(matches!(
        write(&store, command.clone()).await,
        Err(StoreError::Refused(_))
    ));
    close(store).await;

    Connection::open(&path)
        .unwrap()
        .execute("UPDATE sessions SET hidden = 0", [])
        .unwrap();
    let store = open(&path);
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(GenerationId::from(&reports[0].record), id);
            Ok(())
        })
        .unwrap();
    write(&store, command).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acceptance_receipt(conn, acceptance_operation)?,
                Some(accepted)
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn session_deletion_refuses_committed_input() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    drop(fixture(&path, 28, &[session]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let owner = || {
        store
            .read_blocking(|conn| owner_snapshot(conn, session))
            .unwrap()
            .unwrap()
    };
    write(
        &store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session,
            expected: owner(),
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    let operation = Uuid::now_v7();
    write(
        &store,
        Write::AcceptOwned {
            operation,
            acceptance: Acceptance {
                parent: session,
                target: InputTarget {
                    turn: TurnId::new(),
                    steer: None,
                },
                input: TurnInput::text("synthetic committed input"),
                reports: Vec::new(),
            },
            owner: owner().key,
            conditions: InputConditions::default(),
        },
    )
    .await
    .unwrap();
    let committed = owner();
    let deletion = write_cmd(&store, WriteCmd::DeleteSession(session)).await;
    assert!(
        matches!(&deletion, Err(StoreError::Refused(reason)) if reason == "dispatch_in_flight"),
        "{deletion:?}"
    );
    assert_eq!(owner(), committed);
    assert!(
        store
            .read_blocking(|conn| acceptance_receipt(conn, operation))
            .unwrap()
            .is_some()
    );
    close(store).await;
}

#[tokio::test]
async fn deleting_a_middle_parent_keeps_its_terminal_launch_in_the_root_count() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let root = SessionId::new();
    let parent = SessionId::new();
    let child = SessionId::new();
    let conn = fixture(&path, crate::migrate::STEPS.len(), &[root, parent]);
    conn.execute(
        "UPDATE sessions SET root_id = ?1, parent_id = ?1 WHERE id = ?2",
        params![root.as_uuid(), parent.as_uuid()],
    )
    .unwrap();
    drop(conn);
    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();
    let mut pending = record(parent, child, 1, DelegationStatus::Queued);
    pending.root = root;
    pending.depth = 2;
    let grant = issuer.grant(&pending);
    let operation = Uuid::now_v7();
    let lineage = store
        .read_blocking(|conn| launch_lineage(conn, parent, root))
        .unwrap()
        .unwrap();
    write(
        &store,
        Write::IssueLaunch(Box::new(LaunchAdmission {
            operation,
            record: pending,
            reservation: grant.proof(),
            lineage,
            followups: Arc::default(),
        })),
    )
    .await
    .unwrap();
    write(
        &store,
        Write::FinishRowlessLaunch {
            operation,
            reservation: grant.id(),
            failed: false,
            reason: "cancelled".into(),
        },
    )
    .await
    .unwrap();
    let count = || {
        store
            .read_blocking(|conn| crate::delegations::count_in_tree(conn, root))
            .unwrap()
    };
    assert_eq!(count(), 1);
    write_cmd(&store, WriteCmd::DeleteSession(parent))
        .await
        .unwrap();
    let listed: bool = store.read_blocking(|conn| {
        Ok(conn.query_row("SELECT EXISTS (SELECT 1 FROM broker_delivery_terminal_launches WHERE child_id = ?1)",
            [child.as_uuid()], |row| row.get(0))?)
    }).unwrap();
    assert!(
        !listed,
        "inspection must not reparent a deleted parent's work"
    );
    assert_eq!(
        count(),
        1,
        "deleting a middle parent cannot refund the lifetime cap"
    );
    close(store).await;
}

#[tokio::test]
async fn deleting_an_exact_parent_cancels_only_its_rowless_grants() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (store, issuer, running, committed) = charged_input_fixture(&path).await;
    let (parent, child) = (running.parent, running.child);
    let rowless = SessionId::new();
    let queued = record(parent, rowless, 1, DelegationStatus::Running);
    let grant = issuer.grant(&queued);
    let lineage = store
        .read_blocking(|conn| launch_lineage(conn, parent, parent))
        .unwrap()
        .unwrap();
    let admission = LaunchAdmission {
        operation: Uuid::now_v7(),
        record: queued,
        reservation: grant.proof(),
        lineage,
        followups: Arc::default(),
    };
    write(&store, Write::IssueLaunch(Box::new(admission.clone())))
        .await
        .unwrap();
    let parent_owner = store
        .read_blocking(|conn| owner_snapshot(conn, parent))
        .unwrap()
        .unwrap();
    let operation = Uuid::now_v7();
    let deletion = Write::DeleteOwnedSession {
        operation,
        session: parent,
        owner: parent_owner.key,
    };
    write(&store, deletion.clone()).await.unwrap();
    store
        .read_blocking(|conn| {
            assert!(owner_snapshot(conn, parent)?.is_none());
            assert_eq!(owner_snapshot(conn, child)?, Some(committed));
            assert!(committed.slot_held);
            let outcomes = |id| -> Result<String> {
                Ok(conn.query_row(
                    "SELECT outcome FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                    [id],
                    |row| row.get(0),
                )?)
            };
            assert_eq!(outcomes(operation)?, "session_deleted");
            assert_eq!(
                outcomes(admission.operation)?,
                "launch_cancelled_before_session"
            );
            assert_eq!(
                generation(conn, GenerationId::from(&admission.record))?,
                None
            );
            Ok(())
        })
        .unwrap();

    let recreate = Connection::open(&path).unwrap();
    insert_session(&recreate, parent);
    drop(recreate);
    write(&store, deletion).await.unwrap();
    let stale = write(
        &store,
        Write::DeleteOwnedSession {
            operation: Uuid::now_v7(),
            session: parent,
            owner: parent_owner.key,
        },
    )
    .await;
    assert!(
        matches!(&stale, Err(StoreError::Refused(reason)) if reason == "reservation_stale"),
        "{stale:?}"
    );
    let end = EndOwner {
        operation: Uuid::now_v7(),
        session: child,
        owner: committed.key,
        turn: committed.turn.unwrap(),
        evidence: EndEvidence::DefinitelyUnsent(None),
        disposition: EndDisposition::Settle {
            record: Box::new(record(
                parent,
                child,
                running.generation,
                DelegationStatus::Failed,
            )),
            report: true,
        },
    };
    write(&store, Write::EndOwner(Box::new(end.clone())))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_ne!(
                owner_snapshot(conn, parent)?.unwrap().key.incarnation,
                lineage.parent
            );
            assert_eq!(
                owner_snapshot(conn, child)?.unwrap().phase,
                OwnerPhase::Idle
            );
            assert!(!settlement_receipt(conn, end.operation)?.unwrap().report);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn deleting_parent_discards_delivery_records_but_keeps_settlements() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let sibling_parent = SessionId::new();
    let child = SessionId::new();
    let sibling = SessionId::new();
    let first = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let second = GenerationId {
        generation: 2,
        ..first
    };
    let third = GenerationId {
        generation: 3,
        ..first
    };
    drop(fixture(
        &path,
        20,
        &[parent, sibling_parent, child, sibling],
    ));
    let store = open(&path);
    activate_empty(&store).await;
    let mut settlements = Vec::new();
    for id in [first, second] {
        start_generation(&store, parent, child, id.generation).await;
        let (operation, command) = settlement(parent, child, id.generation);
        write(&store, command).await.unwrap();
        settlements.push((id, operation));
    }
    start_generation(&store, parent, child, 3).await;
    start_generation(&store, sibling_parent, sibling, 1).await;
    write(&store, settlement(sibling_parent, sibling, 1).1)
        .await
        .unwrap();
    let operation = Uuid::now_v7();
    write(
        &store,
        Write::Accept {
            operation,
            acceptance: acceptance(first),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_some());
            assert_eq!(
                generation(conn, first)?.unwrap().accepted_by,
                Some(operation)
            );
            assert_eq!(unread(conn, parent, None, 10)?.len(), 1);
            Ok(())
        })
        .unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(parent))
        .await
        .unwrap();
    let (late_operation, command) = settlement(parent, child, 3);
    write(&store, command).await.unwrap();
    settlements.push((third, late_operation));
    close(store).await;

    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert!(acceptance_receipt(conn, operation)?.is_none());
            assert_eq!(unread(conn, parent, None, 10)?, []);
            assert_eq!(unread(conn, sibling_parent, None, 10)?.len(), 1);
            for (id, settlement) in settlements {
                let row = generation(conn, id)?.unwrap();
                assert_eq!(row.record.status, DelegationStatus::Completed);
                assert_eq!(
                    (row.state, row.report, row.accepted_by),
                    (GenerationState::Settled, false, None)
                );
                let receipt = settlement_receipt(conn, settlement)?.unwrap();
                assert_eq!(receipt.record, row.record);
                assert_eq!(receipt.report, id != third);
                assert_eq!(receipt.accepted_by, None);
            }
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn deleting_child_removes_its_reports_and_proof() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let sibling = SessionId::new();
    let legacy_record = record(parent, child, 1, DelegationStatus::Completed);
    let legacy_id = GenerationId::from(&legacy_record);
    let current_id = GenerationId {
        generation: 2,
        ..legacy_id
    };
    let sibling_id = GenerationId {
        child: sibling,
        ..legacy_id
    };
    let conn = fixture(&path, 20, &[parent, child, sibling]);
    legacy(&conn, &legacy_record);
    drop(conn);

    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(
        &store,
        Write::RecordFencedSettlement {
            import,
            generation: legacy_id,
            result: legacy_record.results[0].clone(),
        },
    )
    .await
    .unwrap();
    write(&store, Write::ImportLegacy { import, child })
        .await
        .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    start_generation(&store, parent, child, 2).await;
    let (operation, command) = settlement(parent, child, 2);
    write(&store, command).await.unwrap();
    start_generation(&store, parent, sibling, 1).await;
    write(&store, settlement(parent, sibling, 1).1)
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?.len(), 3);
            assert!(proof(conn, legacy_id)?.is_some());
            Ok(())
        })
        .unwrap();

    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    close(store).await;
    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(
                unread(conn, parent, None, 10)?
                    .iter()
                    .map(|row| GenerationId::from(&row.record))
                    .collect::<Vec<_>>(),
                [sibling_id]
            );
            assert!(generation(conn, legacy_id)?.is_none());
            assert!(generation(conn, current_id)?.is_none());
            assert!(settlement_receipt(conn, operation)?.is_none());
            assert!(proof(conn, legacy_id)?.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn deleted_child_refuses_late_generation_writes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 20, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;
    start_generation(&store, parent, child, 1).await;

    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let id = GenerationId::from(&running);
    let start = write(&store, Write::Start(running)).await;
    let (operation, command) = settlement(parent, child, 1);
    let settled = write(&store, command).await;
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?, []);
            assert!(generation(conn, id)?.is_none());
            assert!(settlement_receipt(conn, operation)?.is_none());
            Ok(())
        })
        .unwrap();
    assert!(matches!(start, Err(StoreError::Refused(_))));
    assert!(matches!(settled, Err(StoreError::Refused(_))));
    close(store).await;
}

#[tokio::test]
async fn import_reconciles_terminal_write_before_proof() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let id = GenerationId::from(&running);
    let conn = fixture(&path, 20, &[parent, child]);
    legacy(&conn, &running);
    drop(conn);
    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(&store, Write::ImportLegacy { import, child })
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(generation(conn, id)?.unwrap().record, running);
            Ok(())
        })
        .unwrap();

    let mut settled = record(parent, child, 1, DelegationStatus::Completed);
    settled.results[0].excerpt = "synthetic final result".into();
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: settled.clone(),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            assert!(!generation(conn, id)?.unwrap().report);
            Ok(())
        })
        .unwrap();
    write(
        &store,
        Write::RecordFencedSettlement {
            import,
            generation: id,
            result: settled.results[0].clone(),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            let snapshot = generation(conn, id)?.unwrap();
            assert_eq!(snapshot.record, settled);
            assert!(snapshot.report);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].record, settled);
            assert_eq!(reports[0].state, GenerationState::Settled);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn import_reconciles_proof_before_terminal_write() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let conn = fixture(&path, 20, &[parent, child]);
    legacy(&conn, &running);
    drop(conn);
    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    write(&store, Write::ImportLegacy { import, child })
        .await
        .unwrap();
    write(
        &store,
        Write::RecordFencedSettlement {
            import,
            generation: id,
            result: settled.results[0].clone(),
        },
    )
    .await
    .unwrap();
    let early_activation = write(&store, Write::Activate(import)).await;
    assert!(matches!(early_activation, Err(StoreError::Refused(_))));
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: settled.clone(),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            let snapshot = generation(conn, id)?.unwrap();
            assert_eq!(snapshot.record, settled);
            assert!(snapshot.report);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?.len(), 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn all_delivery_writes_respect_child_deletion() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let sibling = SessionId::new();
    let sibling_source = record(parent, sibling, 1, DelegationStatus::Completed);
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &settled, &[parent, child, sibling]).await;
    let upsert = Write::UpsertLegacy {
        import,
        record: settled.clone(),
    };
    let snapshot = Write::ImportLegacy { import, child };
    for command in [
        upsert.clone(),
        snapshot.clone(),
        fenced_proof(import, &settled),
    ] {
        write(&store, command).await.unwrap();
    }
    store
        .read_blocking(|conn| {
            assert!(proof(conn, id)?.is_some());
            assert!(generation(conn, id)?.unwrap().report);
            Ok(())
        })
        .unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    for command in [upsert, snapshot, fenced_proof(import, &settled)] {
        refused_write(&store, command).await;
    }
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: sibling_source.clone(),
        },
    )
    .await
    .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    let active_id = GenerationId {
        child: sibling,
        generation: 2,
        ..id
    };
    let quarantine_id = GenerationId {
        generation: 3,
        ..active_id
    };
    let start = Write::Start(record(parent, sibling, 2, DelegationStatus::Running));
    write(&store, start.clone()).await.unwrap();
    let (settlement_operation, settle) = settlement(parent, sibling, 2);
    write(&store, settle.clone()).await.unwrap();
    start_generation(&store, parent, sibling, 3).await;
    let quarantine = Write::Quarantine {
        operation: Uuid::now_v7(),
        generation: quarantine_id,
    };
    write(&store, quarantine.clone()).await.unwrap();
    let stage = repair_proof(import, &sibling_source);
    let repair = Write::RepairLegacy {
        import,
        generation: GenerationId::from(&sibling_source),
    };
    write(&store, stage.clone()).await.unwrap();
    write(&store, repair.clone()).await.unwrap();
    let acceptance_operation = Uuid::now_v7();
    let committed = acceptance(active_id);
    write(
        &store,
        Write::Accept {
            operation: acceptance_operation,
            acceptance: committed.clone(),
        },
    )
    .await
    .unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(sibling))
        .await
        .unwrap();
    for command in [
        start,
        settle,
        quarantine,
        stage,
        repair,
        Write::Accept {
            operation: Uuid::now_v7(),
            acceptance: acceptance(active_id),
        },
    ] {
        refused_write(&store, command).await;
    }
    store
        .read_blocking(|conn| {
            assert!(proof(conn, id)?.is_none());
            assert!(proof(conn, GenerationId::from(&sibling_source))?.is_none());
            for key in [
                id,
                GenerationId::from(&sibling_source),
                active_id,
                quarantine_id,
            ] {
                assert!(generation(conn, key)?.is_none());
            }
            assert!(settlement_receipt(conn, settlement_operation)?.is_none());
            assert_eq!(
                acceptance_receipt(conn, acceptance_operation)?,
                Some(committed)
            );
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

async fn assert_earlier_generation_report(proof_first: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut current = record(parent, child, 2, DelegationStatus::Stopped);
    current.notified = true;
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    current.results.insert(0, settled.results[0].clone());
    let conn = fixture(&path, 20, &[parent, child]);
    legacy(&conn, &current);
    drop(conn);
    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    let snapshot = Write::ImportLegacy { import, child };
    let proof = Write::RecordFencedSettlement {
        import,
        generation: GenerationId::from(&settled),
        result: settled.results[0].clone(),
    };
    let commands = if proof_first {
        [proof, snapshot]
    } else {
        [snapshot, proof]
    };
    for command in commands {
        write(&store, command).await.unwrap();
    }
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].record, settled);
            let current = generation(conn, GenerationId::from(&current))?.unwrap();
            assert_eq!(
                current.state,
                GenerationState::DeliveryUnknown(UnknownReason::Unproven)
            );
            assert!(!current.report);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn import_keeps_proven_report_after_silent_generation() {
    assert_earlier_generation_report(true).await;
    assert_earlier_generation_report(false).await;
}

#[tokio::test]
async fn activation_distinguishes_pending_mismatched_and_pruned_proof() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &running, &[parent, child]).await;
    write(&store, fenced_proof(import, &settled)).await.unwrap();
    let pending = write(&store, Write::Activate(import)).await;
    assert!(matches!(pending, Err(StoreError::Refused(message)) if message.contains("waiting")));
    let mut mismatched = settled.clone();
    mismatched.results[0].excerpt.push_str(" revision");
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: mismatched,
        },
    )
    .await
    .unwrap();
    let conflict = write(&store, Write::Activate(import)).await;
    assert!(matches!(conflict, Err(StoreError::Refused(message)) if message.contains("differs")));
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: record(parent, child, 3, DelegationStatus::Completed),
        },
    )
    .await
    .unwrap();
    let missing = write(&store, Write::Activate(import)).await;
    assert!(matches!(missing, Err(StoreError::Refused(message)) if message.contains("waiting")));
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Importing(import));
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::DeliveryUnknown(UnknownReason::Unproven)
            );
            Ok(())
        })
        .unwrap();
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: retained_history(parent, child),
        },
    )
    .await
    .unwrap();
    let evicted_conflict = write(&store, Write::Activate(import)).await;
    assert!(
        matches!(evicted_conflict, Err(StoreError::Refused(message)) if message.contains("differs"))
    );
    close(store).await;

    let pruned_path = directory.path().join("pruned.db");
    let (store, import) = imported_fixture(&pruned_path, &running, &[parent, child]).await;
    write(&store, fenced_proof(import, &settled)).await.unwrap();
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: retained_history(parent, child),
        },
    )
    .await
    .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::DeliveryUnknown(UnknownReason::Pruned)
            );
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_keeps_matched_report_after_eviction() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &settled, &[parent, child]).await;
    write(&store, fenced_proof(import, &settled)).await.unwrap();
    let matched = store
        .read_blocking(|conn| generation(conn, id))
        .unwrap()
        .unwrap();
    assert!(matched.report);
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: retained_history(parent, child),
        },
    )
    .await
    .unwrap();
    close(store).await;
    let store = open(&path);
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert!(
                crate::delegations::get(conn, child)?
                    .unwrap()
                    .result_of(id.generation)
                    .is_none()
            );
            assert_eq!(unread(conn, parent, None, 10)?, [matched]);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn proof_after_eviction_checks_the_retained_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &settled, &[parent, child]).await;
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: retained_history(parent, child),
        },
    )
    .await
    .unwrap();
    let mut mismatched = settled.clone();
    mismatched.results[0].excerpt.push_str(" revision");
    refused_write(&store, fenced_proof(import, &mismatched)).await;
    store
        .read_blocking(|conn| {
            assert!(proof(conn, id)?.is_none());
            assert!(
                crate::delegations::get(conn, child)?
                    .unwrap()
                    .result_of(id.generation)
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
    write(&store, fenced_proof(import, &settled)).await.unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].record, settled);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn pruned_snapshot_refuses_repair() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &settled, &[parent, child]).await;
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: retained_history(parent, child),
        },
    )
    .await
    .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    refused_write(&store, repair_proof(import, &settled)).await;
    refused_write(
        &store,
        Write::RepairLegacy {
            import,
            generation: id,
        },
    )
    .await;
    store
        .read_blocking(|conn| {
            assert!(proof(conn, id)?.is_none());
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::DeliveryUnknown(UnknownReason::Pruned)
            );
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_skips_queued_child_without_session() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut queued = record(parent, child, 1, DelegationStatus::Queued);
    queued.phase = DelegationPhase::Queued;
    let id = GenerationId::from(&queued);
    let (store, import) = imported_fixture(&path, &queued, &[parent]).await;
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(crate::delegations::active(conn, 10)?, [queued]);
            assert!(generation(conn, id)?.is_none());
            assert_eq!(count_active_children(conn, parent)?, 0);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_refuses_running_and_terminal_children_without_sessions() {
    for status in [DelegationStatus::Running, DelegationStatus::Completed] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let parent = SessionId::new();
        let child = SessionId::new();
        let source = record(parent, child, 1, status);
        let (store, import) = imported_fixture(&path, &source, &[parent, child]).await;
        close(store).await;
        remove_session_keep_delivery_fixture(&path, child);
        let store = open(&path);
        assert_missing_child(&store, Write::Activate(import)).await;
        store
            .read_blocking(|conn| {
                assert_eq!(activation(conn)?, Activation::Importing(import));
                assert_eq!(
                    generation(conn, GenerationId::from(&source))?
                        .unwrap()
                        .record,
                    source
                );
                Ok(())
            })
            .unwrap();
        close(store).await;
    }
}

#[tokio::test]
async fn generation_model_missing_child_keeps_only_never_admitted_cancellation() {
    let directory = tempfile::tempdir().unwrap();
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut cancelled = record(parent, child, 1, DelegationStatus::Stopped);
    cancelled.reason = Some("stopped_by_parent".into());
    cancelled.results[0].reason.clone_from(&cancelled.reason);
    cancelled.results[0].excerpt.clear();
    let id = GenerationId::from(&cancelled);
    let path = directory.path().join("cancelled.db");
    let (store, import) = imported_fixture(&path, &cancelled, &[parent]).await;
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                crate::delegations::get(conn, child)?,
                Some(cancelled.clone())
            );
            assert!(generation(conn, id)?.is_none());
            assert_eq!(crate::delegations::active(conn, 10)?, []);
            assert_eq!(count_active_children(conn, parent)?, 0);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    assert_missing_child(
        &store,
        Write::Start(record(parent, child, 1, DelegationStatus::Running)),
    )
    .await;
    close(store).await;

    let path = directory.path().join("orphan.db");
    let (store, import) = imported_fixture(&path, &cancelled, &[parent, child]).await;
    close(store).await;
    remove_session_keep_delivery_fixture(&path, child);
    let store = open(&path);
    assert_missing_child(&store, Write::Activate(import)).await;
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Importing(import));
            assert!(generation(conn, id)?.is_some());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_keeps_terminal_startup_recovery_without_admission() {
    assert_terminal_legacy_only(DelegationStatus::Stopped, "daemon_restarted").await;
}

#[tokio::test]
async fn activation_keeps_terminal_launch_failure_without_admission() {
    assert_terminal_legacy_only(DelegationStatus::Failed, "launch_failed: synthetic error").await;
}

async fn assert_terminal_legacy_only(status: DelegationStatus, reason: &str) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut terminal = record(parent, child, 1, status);
    terminal.reason = Some(reason.into());
    terminal.results[0].reason.clone_from(&terminal.reason);
    terminal.results[0].excerpt.clear();
    let id = GenerationId::from(&terminal);
    let (store, import) = imported_fixture(&path, &terminal, &[parent]).await;
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Active(import));
            assert_eq!(crate::delegations::get(conn, child)?, Some(terminal));
            assert!(generation(conn, id)?.is_none());
            assert_eq!(count_active_children(conn, parent)?, 0);
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_refuses_terminal_missing_child_with_a_recorded_turn() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut stopped = record(parent, child, 1, DelegationStatus::Stopped);
    stopped.reason = Some("stopped_by_parent".into());
    stopped.results[0].reason.clone_from(&stopped.reason);
    stopped.results[0].excerpt.clear();
    let conn = fixture(&path, 20, &[parent]);
    legacy(&conn, &stopped);
    conn.execute(
        "INSERT INTO turns (session_id, turn_id, started_at) VALUES (?1, ?2, 1)",
        params![child.as_bytes(), TurnId::new().as_bytes()],
    )
    .unwrap();
    drop(conn);
    let store = open(&path);
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    assert_missing_child(&store, Write::Activate(import)).await;
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Importing(import));
            assert!(generation(conn, GenerationId::from(&stopped))?.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_refuses_legacy_rewrite_after_acp_child_deletion() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let conn = fixture(&path, 20, &[parent, child]);
    conn.execute(
        "INSERT INTO acp_session_operations
         (namespace, native_id, session_id, generation, attempt_id, kind, status)
         VALUES (json_array('antigravity', 'primary'), 'synthetic-native', ?1, ?2, ?3, 'detach', 'pending')",
        params![child.as_bytes(), Uuid::now_v7(), Uuid::now_v7()],
    )
    .unwrap();
    drop(conn);

    let store = open(&path);
    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    let mut terminal = record(parent, child, 1, DelegationStatus::Stopped);
    terminal.results[0].excerpt.clear();
    let id = GenerationId::from(&terminal);
    write_cmd(&store, WriteCmd::UpsertDelegation(terminal))
        .await
        .unwrap();
    let import = Uuid::now_v7();
    write(&store, Write::BeginImport(import)).await.unwrap();
    assert_missing_child(&store, Write::Activate(import)).await;
    store
        .read_blocking(|conn| {
            assert_eq!(activation(conn)?, Activation::Importing(import));
            assert!(generation(conn, id)?.is_none());
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn generation_model_queued_resume_can_start_after_activation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let mut queued = record(parent, child, 2, DelegationStatus::Queued);
    queued.phase = DelegationPhase::Queued;
    let previous = record(parent, child, 1, DelegationStatus::Completed);
    queued.results.clone_from(&previous.results);
    let id = GenerationId::from(&queued);
    let older = GenerationId {
        generation: 1,
        ..id
    };
    let (store, import) = imported_fixture(&path, &queued, &[parent, child]).await;
    store
        .read_blocking(|conn| {
            assert!(generation(conn, id)?.is_none());
            Ok(())
        })
        .unwrap();
    let mut starting = queued.clone();
    starting.status = DelegationStatus::Running;
    starting.phase = DelegationPhase::Starting;
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: starting,
        },
    )
    .await
    .unwrap();
    write(
        &store,
        Write::UpsertLegacy {
            import,
            record: queued,
        },
    )
    .await
    .unwrap();
    write(&store, fenced_proof(import, &previous))
        .await
        .unwrap();
    write(&store, Write::Activate(import)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert!(generation(conn, id)?.is_none());
            assert_eq!(
                generation(conn, older)?.unwrap().state,
                GenerationState::Settled
            );
            assert_eq!(count_active_children(conn, parent)?, 0);
            Ok(())
        })
        .unwrap();
    start_generation(&store, parent, child, 2).await;
    write(&store, settlement(parent, child, 2).1).await.unwrap();
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(
                reports
                    .iter()
                    .map(|report| GenerationId::from(&report.record))
                    .collect::<Vec<_>>(),
                [older, id]
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn generation_model_projection_refuses_stale_ordinary_writes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;
    start_generation(&store, parent, child, 2).await;
    let (operation, settled) = settlement(parent, child, 2);
    write(&store, settled).await.unwrap();
    let shadow = record(parent, child, 2, DelegationStatus::Running);
    let result = write_cmd(&store, WriteCmd::UpsertDelegation(shadow)).await;
    assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
    let id = GenerationId {
        parent,
        child,
        generation: 2,
    };
    let project = Write::ProjectSettlement {
        operation,
        generation: id,
    };
    write(&store, project).await.unwrap();
    for generation in [2, 1] {
        let stale = record(parent, child, generation, DelegationStatus::Running);
        let result = write_cmd(&store, WriteCmd::UpsertDelegation(stale)).await;
        assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
    }
    store
        .read_blocking(|conn| {
            assert_eq!(
                crate::delegations::get(conn, child)?,
                Some(settlement_receipt(conn, operation)?.unwrap().record)
            );
            Ok(())
        })
        .unwrap();
    let newer = record(parent, child, 4, DelegationStatus::Running);
    write_cmd(&store, WriteCmd::UpsertDelegation(newer.clone()))
        .await
        .unwrap();
    let view_only_stale = record(parent, child, 3, DelegationStatus::Running);
    let result = write_cmd(&store, WriteCmd::UpsertDelegation(view_only_stale)).await;
    assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
    store
        .read_blocking(|conn| {
            assert_eq!(crate::delegations::get(conn, child)?, Some(newer));
            assert_eq!(count_active_children(conn, parent)?, 0);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn generation_model_admits_only_one_active_generation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;
    let first = Write::Start(record(parent, child, 1, DelegationStatus::Running));
    let second = Write::Start(record(parent, child, 2, DelegationStatus::Running));
    let batch = WriteCmd::Batch(vec![
        WriteCmd::BrokerDelivery(Box::new(first.clone())),
        WriteCmd::BrokerDelivery(Box::new(second.clone())),
    ]);
    let result = write_cmd(&store, batch).await;
    assert!(matches!(result, Err(StoreError::Refused(_))), "{result:?}");
    write(&store, first.clone()).await.unwrap();
    write(&store, first.clone()).await.unwrap();
    let mut different = record(parent, child, 1, DelegationStatus::Running);
    different.description.push_str(" revision");
    refused_write(&store, Write::Start(different)).await;
    refused_write(&store, second.clone()).await;
    store
        .read_blocking(|conn| {
            assert_eq!(count_active_children(conn, parent)?, 1);
            assert!(
                generation(
                    conn,
                    GenerationId {
                        parent,
                        child,
                        generation: 2
                    }
                )?
                .is_none()
            );
            Ok(())
        })
        .unwrap();
    write(&store, settlement(parent, child, 1).1).await.unwrap();
    refused_write(&store, first).await;
    write(&store, second).await.unwrap();
    write(
        &store,
        Write::Quarantine {
            operation: Uuid::now_v7(),
            generation: GenerationId {
                parent,
                child,
                generation: 2,
            },
        },
    )
    .await
    .unwrap();
    start_generation(&store, parent, child, 3).await;
    store
        .read_blocking(|conn| {
            assert_eq!(count_active_children(conn, parent)?, 1);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn active_import_repairs_proven_snapshot_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&settled);
    let (store, import) = imported_fixture(&path, &settled, &[parent, child]).await;
    write(&store, Write::Activate(import)).await.unwrap();
    let repair = Write::RepairLegacy {
        import,
        generation: id,
    };
    refused_write(&store, repair.clone()).await;
    let mut mismatched = settled.clone();
    mismatched.results[0].excerpt.push_str(" revision");
    refused_write(&store, repair_proof(import, &mismatched)).await;
    write(&store, repair_proof(import, &settled)).await.unwrap();
    close(store).await;
    let store = open(&path);
    store
        .read_blocking(|conn| {
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::RepairPending
            );
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    write(&store, repair.clone()).await.unwrap();
    store
        .read_blocking(|conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].record, settled);
            Ok(())
        })
        .unwrap();
    let operation = Uuid::now_v7();
    write(
        &store,
        Write::Accept {
            operation,
            acceptance: acceptance(id),
        },
    )
    .await
    .unwrap();
    write(&store, repair).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(unread(conn, parent, None, 10)?, []);
            assert_eq!(generation(conn, id)?.unwrap().accepted_by, Some(operation));
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn activation_fences_late_import_writes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let running = record(parent, child, 1, DelegationStatus::Running);
    let settled = record(parent, child, 1, DelegationStatus::Completed);
    let (store, import) = imported_fixture(&path, &running, &[parent, child]).await;
    assert!(matches!(
        write_cmd(&store, WriteCmd::UpsertDelegation(settled.clone())).await,
        Err(StoreError::Refused(_))
    ));
    write(&store, Write::Activate(import)).await.unwrap();
    let late = write_cmd(&store, WriteCmd::UpsertDelegation(settled.clone())).await;
    assert!(matches!(late, Err(StoreError::Refused(_))), "{late:?}");
    refused_write(
        &store,
        Write::UpsertLegacy {
            import,
            record: settled.clone(),
        },
    )
    .await;
    refused_write(&store, Write::ImportLegacy { import, child }).await;
    refused_write(&store, fenced_proof(import, &settled)).await;
    store
        .read_blocking(|conn| {
            let id = GenerationId::from(&settled);
            assert_eq!(crate::delegations::get(conn, child)?, Some(running.clone()));
            assert_eq!(generation(conn, id)?.unwrap().record, running);
            assert!(proof(conn, id)?.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn active_projection_requires_the_exact_settlement_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;

    let running = record(parent, child, 1, DelegationStatus::Running);
    let id = GenerationId::from(&running);
    write_cmd(&store, WriteCmd::UpsertDelegation(running.clone()))
        .await
        .unwrap();
    start_generation(&store, parent, child, 1).await;
    let (operation, settled) = settlement(parent, child, 1);
    refused_write(
        &store,
        Write::ProjectSettlement {
            operation,
            generation: id,
        },
    )
    .await;
    write(&store, settled).await.unwrap();
    refused_write(
        &store,
        Write::ProjectSettlement {
            operation,
            generation: GenerationId {
                generation: 2,
                ..id
            },
        },
    )
    .await;
    let accepted = Uuid::now_v7();
    write(
        &store,
        Write::Accept {
            operation: accepted,
            acceptance: acceptance(id),
        },
    )
    .await
    .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(crate::delegations::get(conn, child)?, Some(running));
            Ok(())
        })
        .unwrap();

    let project = Write::ProjectSettlement {
        operation,
        generation: id,
    };
    write(&store, project.clone()).await.unwrap();
    write(&store, project).await.unwrap();
    store
        .read_blocking(|conn| {
            let receipt = settlement_receipt(conn, operation)?.unwrap();
            assert!(!receipt.record.notified);
            assert!(crate::delegations::get(conn, child)?.unwrap().notified);
            assert_eq!(receipt.accepted_by, None);
            assert_eq!(generation(conn, id)?.unwrap().accepted_by, Some(accepted));
            assert_eq!(unread(conn, parent, None, 10)?, []);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn broker_settlement_before_the_first_turn_keeps_the_matching_outcome() {
    use crate::broker_delivery::cutover::{SettlementCommit, commit_broker_settlement};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let admitted = SessionId::new();
    let rowless = SessionId::new();
    drop(fixture(&path, 21, &[parent, admitted]));
    let store = open(&path);
    activate_empty(&store).await;

    for child in [admitted, rowless] {
        let pending = record(parent, child, 1, DelegationStatus::Queued);
        let id = GenerationId::from(&pending);
        let mut outcome = record(parent, child, 1, DelegationStatus::Failed);
        outcome.results[0].excerpt.clear();
        let operation = Uuid::now_v7();
        refused_write(
            &store,
            Write::SettleBroker {
                operation,
                record: outcome.clone(),
                report: true,
            },
        )
        .await;
        write_cmd(&store, WriteCmd::UpsertDelegation(pending))
            .await
            .unwrap();
        let verdict = if child == admitted {
            SettlementCommit::Committed { report: true }
        } else {
            SettlementCommit::ClosedBeforeAdmission
        };
        for _ in 0..2 {
            assert_eq!(
                commit_broker_settlement(&store, operation, outcome.clone(), true).await,
                verdict
            );
        }
        store
            .read_blocking(move |conn| {
                if child == admitted {
                    assert_eq!(
                        settlement_receipt(conn, operation)?.unwrap().record,
                        outcome
                    );
                } else {
                    assert_eq!(crate::delegations::get(conn, child)?, Some(outcome));
                    assert!(generation(conn, id)?.is_none());
                }
                Ok(())
            })
            .unwrap();
    }
    store
        .read_blocking(move |conn| {
            let reports = unread(conn, parent, None, 10)?;
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].record.child, admitted);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[test]
fn only_a_delegate_without_a_session_is_reported_as_not_started() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let (parent, started) = (SessionId::new(), SessionId::new());
    let conn = fixture(&path, crate::migrate::STEPS.len(), &[parent, started]);
    for (child, reported) in [(started, false), (SessionId::new(), true)] {
        let mut ended = record(parent, child, 1, DelegationStatus::Stopped);
        ended.reason = Some("daemon_restarted".into());
        legacy(&conn, &ended);
        super::legacy::report_not_started(&conn, child).unwrap();
        let report = generation(&conn, GenerationId::from(&ended)).unwrap();
        assert_eq!(report.is_some_and(|row| row.report), reported);
    }
}

#[tokio::test]
async fn acceptance_projects_only_its_exact_generation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;

    for number in 1..=3 {
        start_generation(&store, parent, child, number).await;
        let (operation, settled) = settlement(parent, child, number);
        let id = GenerationId {
            parent,
            child,
            generation: number,
        };
        write(&store, settled).await.unwrap();
        write(
            &store,
            Write::ProjectSettlement {
                operation,
                generation: id,
            },
        )
        .await
        .unwrap();
    }

    let current = GenerationId {
        parent,
        child,
        generation: 3,
    };
    for (id, notified) in [
        (
            GenerationId {
                generation: 1,
                ..current
            },
            false,
        ),
        (current, true),
    ] {
        write(
            &store,
            Write::Accept {
                operation: Uuid::now_v7(),
                acceptance: acceptance(id),
            },
        )
        .await
        .unwrap();
        store
            .read_blocking(move |conn| {
                let projection = crate::delegations::get(conn, child)?.unwrap();
                assert_eq!(projection.generation, current.generation);
                assert_eq!(projection.notified, notified);
                let remaining: Vec<_> = unread(conn, parent, None, 10)?
                    .into_iter()
                    .map(|report| report.record.generation)
                    .collect();
                assert_eq!(remaining, if notified { vec![2] } else { vec![2, 3] });
                Ok(())
            })
            .unwrap();
    }
    close(store).await;
}

#[tokio::test]
async fn projection_requires_settlement_to_commit_in_an_earlier_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 21, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;
    start_generation(&store, parent, child, 1).await;
    let id = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let (operation, settled) = settlement(parent, child, 1);
    let project = Write::ProjectSettlement {
        operation,
        generation: id,
    };

    let batch = WriteCmd::Batch(vec![
        WriteCmd::BrokerDelivery(Box::new(settled.clone())),
        WriteCmd::BrokerDelivery(Box::new(project.clone())),
    ]);
    let result = write_cmd(&store, batch).await;
    assert!(
        matches!(&result, Err(StoreError::Refused(message)) if message == "projection requires a committed settlement receipt"),
        "{result:?}"
    );
    store
        .read_blocking(|conn| {
            assert!(settlement_receipt(conn, operation)?.is_none());
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::Active
            );
            assert!(crate::delegations::get(conn, child)?.is_none());
            Ok(())
        })
        .unwrap();

    write(&store, settled).await.unwrap();
    write(&store, project).await.unwrap();
    store
        .read_blocking(|conn| {
            let receipt = settlement_receipt(conn, operation)?.unwrap();
            assert_eq!(crate::delegations::get(conn, child)?, Some(receipt.record));
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn guarded_import_writes_refuse_a_missing_child_with_retained_rows() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let source = record(parent, child, 1, DelegationStatus::Completed);
    let id = GenerationId::from(&source);
    let (store, import) = imported_fixture(&path, &source, &[parent, child]).await;
    close(store).await;
    remove_session_keep_delivery_fixture(&path, child);
    let store = open(&path);
    for command in [
        fenced_proof(import, &source),
        Write::ImportLegacy { import, child },
        Write::UpsertLegacy {
            import,
            record: source.clone(),
        },
        Write::Activate(import),
    ] {
        assert_missing_child(&store, command).await;
    }
    store
        .read_blocking(|conn| {
            assert!(proof(conn, id)?.is_none());
            assert_eq!(crate::delegations::get(conn, child)?, Some(source.clone()));
            assert_eq!(generation(conn, id)?.unwrap().record, source);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn guarded_active_writes_refuse_a_missing_child_with_retained_rows() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let older = record(parent, child, 1, DelegationStatus::Completed);
    let mut source = record(parent, child, 2, DelegationStatus::Completed);
    source.results.insert(0, older.results[0].clone());
    let (store, import) = imported_fixture(&path, &source, &[parent, child]).await;
    write(&store, Write::Activate(import)).await.unwrap();
    write(&store, repair_proof(import, &source)).await.unwrap();
    start_generation(&store, parent, child, 3).await;
    let (settlement_operation, settled) = settlement(parent, child, 3);
    write(&store, settled).await.unwrap();
    start_generation(&store, parent, child, 4).await;
    close(store).await;
    remove_session_keep_delivery_fixture(&path, child);
    let store = open(&path);
    let pending = GenerationId::from(&source);
    let reported = GenerationId {
        generation: 3,
        ..pending
    };
    let running = GenerationId {
        generation: 4,
        ..pending
    };
    let acceptance_operation = Uuid::now_v7();
    for command in [
        Write::Start(record(parent, child, 4, DelegationStatus::Running)),
        settlement(parent, child, 4).1,
        Write::ProjectSettlement {
            operation: settlement_operation,
            generation: reported,
        },
        Write::Quarantine {
            operation: Uuid::now_v7(),
            generation: running,
        },
        repair_proof(import, &older),
        Write::RepairLegacy {
            import,
            generation: pending,
        },
    ] {
        assert_missing_child(&store, command).await;
    }
    let accept = Write::Accept {
        operation: acceptance_operation,
        acceptance: acceptance(reported),
    };
    refused_write(&store, accept).await;
    store
        .read_blocking(|conn| {
            assert!(proof(conn, GenerationId::from(&older))?.is_none());
            assert_eq!(
                generation(conn, pending)?.unwrap().state,
                GenerationState::RepairPending
            );
            assert_eq!(
                generation(conn, running)?.unwrap().state,
                GenerationState::Active
            );
            assert!(
                settlement_receipt(conn, settlement_operation)?
                    .unwrap()
                    .report
            );
            assert!(acceptance_receipt(conn, acceptance_operation)?.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn mixed_acceptance_rolls_back_and_receipt_replays_after_delete() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let sibling = SessionId::new();
    drop(fixture(&path, 20, &[parent, child, sibling]));
    let store = open(&path);
    activate_empty(&store).await;
    for delegate in [child, sibling] {
        start_generation(&store, parent, delegate, 1).await;
        write(&store, settlement(parent, delegate, 1).1)
            .await
            .unwrap();
    }
    let deleted = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let surviving = GenerationId {
        child: sibling,
        ..deleted
    };
    let original = acceptance(deleted);
    let receipt_operation = Uuid::now_v7();
    let retry = Write::Accept {
        operation: receipt_operation,
        acceptance: original.clone(),
    };
    write(&store, retry.clone()).await.unwrap();
    write_cmd(&store, WriteCmd::DeleteSession(child))
        .await
        .unwrap();
    let mixed_operation = Uuid::now_v7();
    let mut mixed = acceptance(surviving);
    mixed.reports.push(deleted);
    refused_write(
        &store,
        Write::Accept {
            operation: mixed_operation,
            acceptance: mixed.clone(),
        },
    )
    .await;
    write(&store, retry).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, receipt_operation)?, Some(original));
            assert!(acceptance_receipt(conn, mixed_operation)?.is_none());
            assert_eq!(generation(conn, surviving)?.unwrap().accepted_by, None);
            assert!(generation(conn, deleted)?.is_none());
            Ok(())
        })
        .unwrap();
    mixed.reports.pop();
    write(
        &store,
        Write::Accept {
            operation: mixed_operation,
            acceptance: mixed,
        },
    )
    .await
    .unwrap();
    close(store).await;
}

#[tokio::test]
async fn acceptance_replay_checks_target_and_report_ids() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    drop(fixture(&path, 20, &[parent, child]));
    let store = open(&path);
    activate_empty(&store).await;
    for generation in [1, 2] {
        start_generation(&store, parent, child, generation).await;
        write(&store, settlement(parent, child, generation).1)
            .await
            .unwrap();
    }
    let first = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let second = GenerationId {
        generation: 2,
        ..first
    };
    let original = acceptance(first);
    let operation = Uuid::now_v7();
    write(
        &store,
        Write::Accept {
            operation,
            acceptance: original.clone(),
        },
    )
    .await
    .unwrap();
    let mut changed_turn = original.clone();
    changed_turn.target.turn = TurnId::new();
    let mut changed_steer = original.clone();
    changed_steer.target.steer = Some(Uuid::now_v7());
    let mut changed_reports = original.clone();
    changed_reports.reports = vec![second];
    for acceptance in [changed_turn, changed_steer, changed_reports] {
        refused_write(
            &store,
            Write::Accept {
                operation,
                acceptance,
            },
        )
        .await;
    }
    store
        .read_blocking(|conn| {
            assert_eq!(acceptance_receipt(conn, operation)?, Some(original));
            assert_eq!(
                generation(conn, first)?.unwrap().accepted_by,
                Some(operation)
            );
            assert_eq!(
                unread(conn, parent, None, 10)?,
                [generation(conn, second)?.unwrap()]
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn rejected_settlement_preserves_prior_report_and_allows_quarantine() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let older = GenerationId {
        parent,
        child,
        generation: 1,
    };
    let newer = GenerationId {
        generation: 2,
        ..older
    };
    let missing = GenerationId {
        generation: 3,
        ..older
    };
    let conn = fixture(&path, 21, &[parent, child]);
    conn.execute_batch(
        "CREATE TRIGGER reject_second_settlement AFTER UPDATE ON broker_delivery_generations
         WHEN NEW.generation = 2 AND NEW.state = 'settled'
         BEGIN SELECT RAISE(FAIL, 'synthetic settlement error'); END;",
    )
    .unwrap();
    drop(conn);
    let store = open(&path);
    activate_empty(&store).await;
    start_generation(&store, parent, child, 1).await;
    let (committed, command) = settlement(parent, child, 1);
    write(&store, command).await.unwrap();
    start_generation(&store, parent, child, 2).await;
    let (rejected, command) = settlement(parent, child, 2);
    assert!(matches!(
        write(&store, command).await,
        Err(StoreError::Constraint(message)) if message == "synthetic settlement error"
    ));
    let quarantine = Uuid::now_v7();
    assert!(matches!(
        write(
            &store,
            Write::Quarantine {
                operation: quarantine,
                generation: missing
            }
        )
        .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert!(settlement_receipt(conn, rejected)?.is_none());
            assert_eq!(
                generation(conn, newer)?.unwrap().state,
                GenerationState::Active
            );
            assert!(generation(conn, missing)?.is_none());
            Ok(())
        })
        .unwrap();
    write(
        &store,
        Write::Quarantine {
            operation: quarantine,
            generation: newer,
        },
    )
    .await
    .unwrap();
    close(store).await;

    let store = open(&path);
    store
        .read_blocking(|conn| {
            let receipt = settlement_receipt(conn, committed)?.unwrap();
            assert_eq!(GenerationId::from(&receipt.record), older);
            assert_eq!(unread(conn, parent, None, 10)?, [receipt]);
            assert!(settlement_receipt(conn, rejected)?.is_none());
            assert_eq!(
                generation(conn, newer)?.unwrap().state,
                GenerationState::Quarantined
            );
            assert!(generation(conn, missing)?.is_none());
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn materialized_launch_keeps_followups_held_until_first_input_commit() {
    use fleet_core::SessionSpeed;
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let parent = SessionId::new();
    let child = SessionId::new();
    let conn = fixture(&path, crate::migrate::STEPS.len(), &[parent]);
    drop(conn);
    let (store, issuer) = open_reserved(&path);
    cutover::activate_store(&store).await.unwrap();

    let followup = Uuid::now_v7();
    write(
        &store,
        Write::HoldFollowup {
            id: followup,
            sender: parent,
            target: child,
        },
    )
    .await
    .unwrap();

    let mut pending = record(parent, child, 1, DelegationStatus::Running);
    pending.phase = DelegationPhase::Starting;
    let grant = issuer.grant(&pending);
    let lineage = store
        .read_blocking(|conn| launch_lineage(conn, parent, parent))
        .unwrap()
        .unwrap();
    let admission = Box::new(LaunchAdmission {
        operation: Uuid::now_v7(),
        record: pending,
        reservation: grant.proof(),
        lineage,
        followups: Arc::from([followup]),
    });
    write(&store, Write::IssueLaunch(admission.clone()))
        .await
        .unwrap();
    let now = Timestamp::now();
    let session = Session {
        pinned: false,
        open_questions: 0,
        focus: false,
        id: child,
        parent: Some(parent),
        root: parent,
        depth: 1,
        project_id: None,
        worktree_id: None,
        cwd: ".".into(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        speed: SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "synthetic child".into(),
        state: SessionState::Starting,
        native: NativeRef::default(),
        created_at: now,
        last_active_at: now,
        tab_order: 0,
        hidden: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        last_turn: None,
        interrupted: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        checkout: None,
    };
    write(
        &store,
        Write::MaterializeLaunch {
            admission,
            session: Box::new(session),
        },
    )
    .await
    .unwrap();

    let outcome = || {
        store
            .read_blocking(|conn| {
                Ok(conn.query_row(
                    "SELECT outcome FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                    [followup],
                    |row| row.get::<_, String>(0),
                )?)
            })
            .unwrap()
    };
    assert_eq!(outcome(), "held");
    let held = store
        .read_blocking(|conn| held_followups(conn, child, followup))
        .unwrap();
    assert_eq!(held, [followup]);

    let materialized = store
        .read_blocking(|conn| owner_snapshot(conn, child))
        .unwrap()
        .unwrap();
    write(
        &store,
        Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: child,
            expected: materialized,
            update: ReopenUpdate::InstallFreshLife,
        })),
    )
    .await
    .unwrap();
    let owner = store
        .read_blocking(|conn| owner_snapshot(conn, child))
        .unwrap()
        .unwrap()
        .key;
    let acceptance = Acceptance {
        parent: child,
        target: InputTarget {
            turn: TurnId::new(),
            steer: None,
        },
        input: TurnInput::text("first task\n\nmerged followup"),
        reports: Vec::new(),
    };
    write(
        &store,
        Write::AcceptOwned {
            operation: Uuid::now_v7(),
            acceptance,
            owner,
            conditions: InputConditions {
                followups: Arc::from([followup]),
                ..InputConditions::default()
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(outcome(), "admitted");
    let held = store
        .read_blocking(|conn| held_followups(conn, child, followup))
        .unwrap();
    assert_eq!(held.len(), 0);
    close(store).await;
}

#[tokio::test]
async fn non_hosted_send_binding_keeps_fingerprint_bytes_and_hosted_persists_in_kv() {
    #[derive(serde::Serialize)]
    struct LegacySendBinding {
        key: [u8; 32],
        request: [u8; 32],
    }

    let key = [3_u8; 32];
    let request = [9_u8; 32];
    let binding = SendBinding {
        hosted: false,
        hosted_message: None,
        key,
        request,
    };
    let legacy = LegacySendBinding { key, request };
    assert_eq!(
        serde_json::to_vec(&binding).unwrap(),
        serde_json::to_vec(&legacy).unwrap(),
        "non-hosted SendBinding must serialize to the exact legacy fingerprint bytes"
    );

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    let turn = TurnId::new();
    drop(fixture(&path, 36, &[session]));
    let store = open(&path);
    cutover::activate_store(&store).await.unwrap();
    let owner = install_input_life(&store, session).await;
    let committed = cutover::commit_owned_input(
        &store,
        Uuid::now_v7(),
        Acceptance {
            parent: session,
            target: InputTarget { turn, steer: None },
            input: TurnInput::text("hosted prompt"),
            reports: Vec::new(),
        },
        owner,
        InputConditions {
            send: Some(SendBinding {
                hosted: true,
                hosted_message: Some("web-msg-99".into()),
                key,
                request,
            }),
            ..InputConditions::default()
        },
        || true,
    )
    .await;
    assert_eq!(committed, cutover::InputCommit::Committed);
    let stamp = store
        .read_blocking(move |conn| {
            assert_eq!(
                crate::kv::hosted_message(conn, session, turn)?,
                Some("web-msg-99".into())
            );
            Ok(owner_snapshot(conn, session)?.unwrap().turn.unwrap())
        })
        .unwrap();

    let dispatch = DispatchOwner {
        operation: Uuid::now_v7(),
        session,
        owner,
        turn: stamp,
        attempt: DispatchAttempt::First,
        update: DispatchUpdate::Submit,
    };
    write(&store, Write::DispatchOwner(Box::new(dispatch)))
        .await
        .unwrap();
    write_cmd(&store, WriteCmd::ConfirmPersonStart(session, turn))
        .await
        .unwrap();
    let end = EndOwner {
        operation: Uuid::now_v7(),
        session,
        owner,
        turn: stamp,
        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
        disposition: EndDisposition::Idle,
    };
    write(&store, Write::EndOwner(Box::new(end))).await.unwrap();
    store
        .read_blocking(move |conn| {
            assert_eq!(
                crate::kv::hosted_message(conn, session, turn)?,
                Some("web-msg-99".into())
            );
            Ok(())
        })
        .unwrap();

    write_cmd(&store, WriteCmd::DeleteSession(session))
        .await
        .unwrap();
    store
        .read_blocking(move |conn| {
            assert_eq!(crate::kv::hosted_message(conn, session, turn)?, None);
            Ok(())
        })
        .unwrap();
    close(store).await;
}

#[tokio::test]
async fn hosted_message_id_uniqueness_refuses_reuse_and_cleans_up_bindings() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.db");
    let session = SessionId::new();
    let other_session = SessionId::new();
    drop(fixture(&path, 36, &[session, other_session]));
    let store = open(&path);
    let import = cutover::activate_store(&store).await.unwrap();
    let owner = install_input_life(&store, session).await;
    let other_owner = install_input_life(&store, other_session).await;

    let accept_hosted = |target_session: SessionId,
                         target_owner: InputOwner,
                         turn: TurnId,
                         key: [u8; 32],
                         request: [u8; 32],
                         message: &str| {
        let store = store.clone();
        let message = message.to_owned();
        async move {
            cutover::commit_owned_input(
                &store,
                Uuid::now_v7(),
                Acceptance {
                    parent: target_session,
                    target: InputTarget { turn, steer: None },
                    input: TurnInput::text("hosted prompt"),
                    reports: Vec::new(),
                },
                target_owner,
                InputConditions {
                    send: Some(SendBinding {
                        hosted: true,
                        hosted_message: Some(message),
                        key,
                        request,
                    }),
                    ..InputConditions::default()
                },
                || true,
            )
            .await
        }
    };

    let settle = |target_session: SessionId, target_owner: InputOwner, turn: TurnId| {
        let store = store.clone();
        async move {
            let stamp = store
                .read_blocking(move |conn| {
                    Ok(owner_snapshot(conn, target_session)?.unwrap().turn.unwrap())
                })
                .unwrap();
            let dispatch = DispatchOwner {
                operation: Uuid::now_v7(),
                session: target_session,
                owner: target_owner,
                turn: stamp,
                attempt: DispatchAttempt::First,
                update: DispatchUpdate::Submit,
            };
            write(&store, Write::DispatchOwner(Box::new(dispatch)))
                .await
                .unwrap();
            write_cmd(&store, WriteCmd::ConfirmPersonStart(target_session, turn))
                .await
                .unwrap();
            let end = EndOwner {
                operation: Uuid::now_v7(),
                session: target_session,
                owner: target_owner,
                turn: stamp,
                evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                disposition: EndDisposition::Idle,
            };
            write(&store, Write::EndOwner(Box::new(end))).await.unwrap();
        }
    };

    // First hosted send binds the message ID to turn1 within `session`.
    let turn1 = TurnId::new();
    assert_eq!(
        accept_hosted(session, owner, turn1, [1; 32], [11; 32], "web-msg-unique").await,
        cutover::InputCommit::Committed
    );
    settle(session, owner, turn1).await;

    // A different chat can use the same message ID independently.
    let other_turn = TurnId::new();
    assert_eq!(
        accept_hosted(
            other_session,
            other_owner,
            other_turn,
            [2; 32],
            [12; 32],
            "web-msg-unique",
        )
        .await,
        cutover::InputCommit::Committed
    );
    settle(other_session, other_owner, other_turn).await;

    // Conflicting reuse in the same chat with a different command key is refused
    // and leaves no durable state behind.
    let current = store
        .read_blocking(move |conn| Ok(owner_snapshot(conn, session)?.unwrap().key))
        .unwrap();
    let turn2 = TurnId::new();
    assert_eq!(
        accept_hosted(session, current, turn2, [3; 32], [13; 32], "web-msg-unique").await,
        cutover::InputCommit::Refused("hosted_message_in_use".into())
    );
    store
        .read_blocking(move |conn| {
            let snap = owner_snapshot(conn, session)?.unwrap();
            assert_eq!(snap.phase, OwnerPhase::Idle);
            assert_eq!(snap.turn, None);
            assert!(person_verdict(conn, session, [3; 32], [13; 32])?.is_none());
            assert_eq!(crate::kv::hosted_message(conn, session, turn2)?, None);
            assert_eq!(
                crate::kv::hosted_message(conn, session, turn1)?,
                Some("web-msg-unique".into())
            );
            assert_eq!(
                crate::kv::get(
                    conn,
                    &crate::kv::hosted_message_owner_key(session, "web-msg-unique"),
                )?,
                Some(turn1.as_bytes().to_vec())
            );
            Ok(())
        })
        .unwrap();

    // Cleanup path 1: DefinitelyUnsent removes both forward alias and reverse binding.
    let turn_unsent = TurnId::new();
    assert_eq!(
        accept_hosted(
            session,
            current,
            turn_unsent,
            [4; 32],
            [14; 32],
            "web-msg-retry"
        )
        .await,
        cutover::InputCommit::Committed
    );
    let errors = cutover::recover_generations_after_restart(&store, import, Timestamp::now(), [])
        .await
        .unwrap();
    assert_eq!(errors.len(), 0);
    store
        .read_blocking(move |conn| {
            assert_eq!(crate::kv::hosted_message(conn, session, turn_unsent)?, None);
            assert_eq!(
                crate::kv::get(
                    conn,
                    &crate::kv::hosted_message_owner_key(session, "web-msg-retry"),
                )?,
                None
            );
            Ok(())
        })
        .unwrap();

    // Cleanup path 2: RefusePersonStart removes both forward alias and reverse binding.
    let current = store
        .read_blocking(move |conn| Ok(owner_snapshot(conn, session)?.unwrap().key))
        .unwrap();
    let turn_refused = TurnId::new();
    assert_eq!(
        accept_hosted(
            session,
            current,
            turn_refused,
            [5; 32],
            [15; 32],
            "web-msg-retry"
        )
        .await,
        cutover::InputCommit::Committed
    );
    write_cmd(&store, WriteCmd::RefusePersonStart(session, turn_refused))
        .await
        .unwrap();
    store
        .read_blocking(move |conn| {
            assert_eq!(
                crate::kv::hosted_message(conn, session, turn_refused)?,
                None
            );
            assert_eq!(
                crate::kv::get(
                    conn,
                    &crate::kv::hosted_message_owner_key(session, "web-msg-retry"),
                )?,
                None
            );
            Ok(())
        })
        .unwrap();
    let errors = cutover::recover_generations_after_restart(&store, import, Timestamp::now(), [])
        .await
        .unwrap();
    assert_eq!(errors.len(), 0);

    // The freed message ID can now be bound cleanly by a fresh command key.
    let current = store
        .read_blocking(move |conn| Ok(owner_snapshot(conn, session)?.unwrap().key))
        .unwrap();
    let turn_reused = TurnId::new();
    assert_eq!(
        accept_hosted(
            session,
            current,
            turn_reused,
            [6; 32],
            [16; 32],
            "web-msg-retry"
        )
        .await,
        cutover::InputCommit::Committed
    );
    settle(session, current, turn_reused).await;

    // Cleanup path 3: DeleteSession removes both forward and reverse prefixes for `session`
    // without disturbing another session's bindings.
    write_cmd(&store, WriteCmd::DeleteSession(session))
        .await
        .unwrap();
    store
        .read_blocking(move |conn| {
            let forward =
                crate::kv::entries_with_prefix(conn, &format!("remote.hosted-message/{session}/"))?;
            let reverse = crate::kv::entries_with_prefix(
                conn,
                &format!("remote.hosted-message-id/{session}/"),
            )?;
            assert_eq!(forward.len(), 0);
            assert_eq!(reverse.len(), 0);
            assert_eq!(
                crate::kv::hosted_message(conn, other_session, other_turn)?,
                Some("web-msg-unique".into())
            );
            assert_eq!(
                crate::kv::get(
                    conn,
                    &crate::kv::hosted_message_owner_key(other_session, "web-msg-unique"),
                )?,
                Some(other_turn.as_bytes().to_vec())
            );
            Ok(())
        })
        .unwrap();
    close(store).await;
}
