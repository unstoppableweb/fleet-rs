#![allow(clippy::unwrap_used, reason = "integration tests")]

use std::num::NonZeroU32;
use std::time::Duration;

use fleet_core::model::{HarnessKind, Session, SessionState};
use fleet_core::{EndpointId, OperationId, Timestamp};
use fleet_store::acp_lifecycle::{
    self, IdentityLookup, Namespace, NativeKey, NativeStore, Operation, OperationChange,
    OperationFailure, OperationKind, OperationState, Reconciliation,
};
use fleet_store::{Store, StoreConfig, StoreError, WriteCmd, codec, items, sessions};
use rusqlite::{Connection, params};

use crate::common::{db_path, message_item, open, session};

fn key(agent: &str, store: NativeStore, native_id: &str) -> NativeKey {
    NativeKey {
        namespace: Namespace {
            agent: agent.to_owned(),
            store,
        },
        native_id: native_id.to_owned(),
    }
}

fn acp_session(agent: Option<&str>, native_id: &str) -> Session {
    let mut row = session();
    row.harness.kind = HarnessKind::Acp;
    row.harness.agent = agent.map(Into::into);
    row.native.id = Some(native_id.to_owned());
    row
}

#[tokio::test]
async fn confirmed_binding_repair_cannot_take_a_saved_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = acp_session(Some("synthetic"), "synthetic-ambiguous-id");
    let mut row = acp_session(Some("synthetic"), "synthetic-old-id");
    store
        .write(WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    row.native.id = owner.native.id.clone();
    row.native.extra = serde_json::json!({
        "acp_namespace": {"agent": "synthetic", "store": "primary"},
        "provider_state": [1, 2],
    });
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let session = row.id;
    let native_key = key("synthetic", NativeStore::Primary, "synthetic-ambiguous-id");
    assert!(matches!(
        store.write(WriteCmd::RepairAcpBinding(session)).await,
        Err(StoreError::Refused(_))
    ));
    store
        .write(WriteCmd::DeleteSession(owner.id))
        .await
        .unwrap();
    let lookup = native_key.clone();
    assert_eq!(
        store
            .read(move |conn| acp_lifecycle::identity(conn, &lookup))
            .await
            .unwrap(),
        IdentityLookup::Ambiguous
    );
    store
        .write(WriteCmd::RepairAcpBinding(session))
        .await
        .unwrap();
    let (binding, saved) = store
        .read(move |conn| {
            Ok((
                acp_lifecycle::binding(conn, session)?,
                sessions::get(conn, session)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(binding.unwrap().key, native_key);
    assert_eq!(saved.unwrap().native, row.native);
}

#[tokio::test]
async fn acp_reopen_keeps_the_old_binding_until_exact_generation_commits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut old = acp_session(Some("synthetic-source"), "synthetic-old-id");
    old.state = SessionState::Parked;
    store
        .write(WriteCmd::UpsertSession(old.clone()))
        .await
        .unwrap();
    let session = old.id;
    let target = key("synthetic-target", NativeStore::Primary, "synthetic-new-id");
    let mut replacement = old.clone();
    replacement.harness.agent = Some(target.namespace.agent.clone().into());
    replacement.native.id = Some(target.native_id.clone());
    let read_old = || {
        store.read(move |conn| {
            Ok((
                sessions::get(conn, session)?,
                acp_lifecycle::binding(conn, session)?,
            ))
        })
    };
    let original = read_old().await.unwrap();
    assert!(original.1.is_some());
    let generation = || store.read(move |conn| acp_lifecycle::row_generation(conn, session));
    let reserve = |attempt, row_generation| {
        WriteCmd::ReserveAcpNew(acp_lifecycle::NewReservation {
            session,
            attempt,
            namespace: target.namespace.clone(),
            endpoint: None,
            row_generation,
        })
    };
    let publish = |attempt| WriteCmd::CommitAcpOpen {
        attempt,
        key: target.clone(),
        row: replacement.clone(),
    };
    let staged = OperationId::new();
    let original_generation = generation().await.unwrap();
    store
        .write(reserve(staged, original_generation))
        .await
        .unwrap();
    store
        .write(WriteCmd::StageAcpReopen(session, staged, target.clone()))
        .await
        .unwrap();
    assert_eq!(read_old().await.unwrap(), original);
    assert_eq!(
        store
            .write(WriteCmd::ReleaseAcpNew(session, OperationId::new()))
            .await
            .unwrap()
            .rows,
        0
    );
    assert_eq!(
        store
            .write(WriteCmd::ReleaseAcpNew(session, staged))
            .await
            .unwrap()
            .rows,
        1
    );
    assert_eq!(read_old().await.unwrap(), original);

    let losing_attempt = OperationId::new();
    store
        .write(reserve(losing_attempt, original_generation))
        .await
        .unwrap();
    store
        .write(WriteCmd::StageAcpReopen(
            session,
            losing_attempt,
            target.clone(),
        ))
        .await
        .unwrap();
    old.hidden = !old.hidden;
    store
        .write(WriteCmd::UpsertSession(old.clone()))
        .await
        .unwrap();
    assert!(matches!(
        store.write(publish(losing_attempt)).await,
        Err(StoreError::Refused(_))
    ));
    assert_eq!(read_old().await.unwrap(), (Some(old), original.1));
    store
        .write(WriteCmd::ReleaseAcpNew(session, losing_attempt))
        .await
        .unwrap();
    assert!(matches!(
        store
            .write(reserve(losing_attempt, original_generation))
            .await,
        Err(StoreError::Refused(_))
    ));
    assert!(
        store
            .read(move |conn| acp_lifecycle::new_reservation(conn, session))
            .await
            .unwrap()
            .is_none()
    );

    let winning_attempt = OperationId::new();
    store
        .write(reserve(winning_attempt, generation().await.unwrap()))
        .await
        .unwrap();
    store
        .write(WriteCmd::StageAcpReopen(
            session,
            winning_attempt,
            target.clone(),
        ))
        .await
        .unwrap();
    store.write(publish(winning_attempt)).await.unwrap();
    let (row, binding) = read_old().await.unwrap();
    assert_eq!(row, Some(replacement));
    let binding = binding.unwrap();
    assert_eq!(binding.key, target);
    assert_eq!(&binding.generation, winning_attempt.as_bytes());
}

#[tokio::test]
async fn guarded_open_pins_the_returned_identity_without_replacing_a_row() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("antigravity"), "synthetic-new-id");
    row.endpoint = Some(EndpointId::new());
    let key = key("antigravity", NativeStore::Primary, "synthetic-new-id");
    let attempt = OperationId::new();
    store
        .write(WriteCmd::ReserveAcpNew(acp_lifecycle::NewReservation {
            session: row.id,
            attempt,
            namespace: key.namespace.clone(),
            endpoint: row.endpoint,
            row_generation: None,
        }))
        .await
        .unwrap();
    store
        .write(WriteCmd::CommitAcpOpen {
            attempt,
            key: key.clone(),
            row: row.clone(),
        })
        .await
        .unwrap();
    let saved = store
        .read(move |conn| acp_lifecycle::binding(conn, row.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.key, key);
    assert_eq!(saved.endpoint, row.endpoint);

    let mut replacement = row.clone();
    replacement.native.id = Some("synthetic-replacement".into());
    let replacement_key = NativeKey {
        native_id: "synthetic-replacement".into(),
        namespace: key.namespace.clone(),
    };
    assert!(matches!(
        store
            .write(WriteCmd::CommitAcpOpen {
                attempt,
                key: replacement_key,
                row: replacement
            })
            .await,
        Err(StoreError::Refused(_))
    ));
    let owner = store
        .read(move |conn| acp_lifecycle::identity(conn, &key))
        .await
        .unwrap();
    assert_eq!(owner, IdentityLookup::Session(row.id));
}

#[tokio::test]
async fn acp_new_reservation_survives_restart_until_matching_publication() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let native = key(
        "antigravity",
        NativeStore::Routed,
        "synthetic-published-target",
    );
    let mut row = acp_session(Some("antigravity"), &native.native_id);
    row.endpoint = Some(EndpointId::new());
    let session = row.id;
    let attempt = OperationId::new();
    let publish = |attempt| WriteCmd::CommitAcpOpen {
        key: native.clone(),
        row: row.clone(),
        attempt,
    };
    assert!(matches!(
        store.write(publish(attempt)).await,
        Err(StoreError::Refused(_))
    ));
    let reservation = acp_lifecycle::NewReservation {
        session,
        attempt,
        namespace: native.namespace.clone(),
        endpoint: row.endpoint,
        row_generation: None,
    };
    store
        .write(WriteCmd::ReserveAcpNew(reservation.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    let (unbound, saved) = store
        .read(move |conn| {
            Ok((
                acp_lifecycle::new_reservation(conn, session)?,
                sessions::get(conn, session)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(unbound, Some(reservation));
    assert!(saved.is_none());
    assert!(matches!(
        store.write(publish(OperationId::new())).await,
        Err(StoreError::Refused(_))
    ));
    store.write(publish(attempt)).await.unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    let (unbound, owner) = store
        .read(move |conn| {
            Ok((
                acp_lifecycle::new_reservation(conn, session)?,
                acp_lifecycle::identity(conn, &native)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(unbound, None);
    assert_eq!(owner, IdentityLookup::Session(session));
}

fn create_v19(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    for migration in [
        include_str!("../../src/migrations/0001_init.sql"),
        include_str!("../../src/migrations/0002_tabs.sql"),
        include_str!("../../src/migrations/0003_delegations.sql"),
        include_str!("../../src/migrations/0004_attach.sql"),
        include_str!("../../src/migrations/0005_plugins.sql"),
        include_str!("../../src/migrations/0006_tab_order_index.sql"),
        include_str!("../../src/migrations/0007_session_event_seq.sql"),
        include_str!("../../src/migrations/0008_item_blobs.sql"),
        include_str!("../../src/migrations/0009_attach_git.sql"),
        include_str!("../../src/migrations/0010_worktree_label.sql"),
        include_str!("../../src/migrations/0011_order.sql"),
        include_str!("../../src/migrations/0012_mcp_servers.sql"),
        include_str!("../../src/migrations/0013_session_interrupted.sql"),
        include_str!("../../src/migrations/0014_scheduled_sends.sql"),
        include_str!("../../src/migrations/0015_scheduled_sends_prune.sql"),
        include_str!("../../src/migrations/0016_canopy_outbox.sql"),
        include_str!("../../src/migrations/0017_worktree_groups.sql"),
        include_str!("../../src/migrations/0018_turn_token_usage.sql"),
        include_str!("../../src/migrations/0019_watches.sql"),
    ] {
        conn.execute_batch(migration).unwrap();
    }
    conn.pragma_update(None, "user_version", 19).unwrap();
    conn
}

fn insert_v19(conn: &Connection, row: &Session) {
    conn.execute(
        "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at, hidden) \
         VALUES (?1, ?1, 'acp', 'idle', ?2, ?3, ?3, ?4)",
        params![row.id.as_bytes(), serde_json::to_string(row).unwrap(), row.created_at.as_millis(), row.hidden],
    )
    .unwrap();
}

#[test]
fn v19_upgrade_preserves_legacy_rows_without_recording_an_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let native = acp_session(Some("antigravity"), "synthetic-native-id");
    let mut routed = acp_session(Some("antigravity"), "synthetic-native-id");
    routed.endpoint = Some(EndpointId::new());
    routed.hidden = true;
    let item = message_item("saved transcript");
    {
        let conn = create_v19(&path);
        insert_v19(&conn, &native);
        insert_v19(&conn, &routed);
        insert_v19(&conn, &acp_session(Some("custom"), "synthetic-native-id"));
        insert_v19(&conn, &acp_session(Some("custom"), "synthetic-native-id"));
        insert_v19(&conn, &acp_session(None, "synthetic-unqualified-id"));
        conn.execute(
            "INSERT INTO items (session_id, item_id, seq, data, updated_at) VALUES (?1, ?2, 1, ?3, 0)",
            params![native.id.as_bytes(), item.id.as_bytes(), codec::encode_item(&item).unwrap()],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
                fleet_store::SCHEMA_VERSION
            );
            for (session, store) in [
                (&native, NativeStore::Primary),
                (&routed, NativeStore::Routed),
            ] {
                let key = key("antigravity", store, "synthetic-native-id");
                assert_eq!(
                    acp_lifecycle::identity(conn, &key)?,
                    IdentityLookup::Session(session.id)
                );
                assert_eq!(acp_lifecycle::operation(conn, &key)?, None);
                assert_eq!(sessions::get(conn, session.id)?.as_ref(), Some(session));
            }
            for (agent, native_id, expected) in [
                ("custom", "synthetic-native-id", IdentityLookup::Ambiguous),
                ("another", "synthetic-native-id", IdentityLookup::Missing),
                (
                    "another",
                    "synthetic-unqualified-id",
                    IdentityLookup::Ambiguous,
                ),
            ] {
                assert_eq!(
                    acp_lifecycle::identity(conn, &key(agent, NativeStore::Primary, native_id))?,
                    expected
                );
            }
            let saved = items::get(conn, native.id, item.id)?.unwrap();
            assert_eq!(saved.item.body, item.body);
            assert_eq!(saved.seq, 1);
            assert_eq!(
                conn.query_row("SELECT count(*) FROM acp_session_operations", [], |row| {
                    row.get::<_, i64>(0)
                })?,
                0
            );
            Ok(())
        })
        .unwrap();
}

fn change(key: &NativeKey, change: OperationChange) -> WriteCmd {
    WriteCmd::ChangeAcpOperation {
        key: key.clone(),
        change,
    }
}

fn begin(key: &NativeKey, operation: &Operation) -> WriteCmd {
    change(
        key,
        OperationChange::Begin {
            session: operation.session,
            generation: None,
            attempt: operation.attempt,
            kind: operation.kind,
            reply_deadline: operation.reply_deadline,
        },
    )
}

fn finish_close(
    key: &NativeKey,
    attempt: OperationId,
    row: &Session,
    outcome: Result<(), OperationFailure>,
) -> WriteCmd {
    WriteCmd::FinishAcpClose {
        key: key.clone(),
        attempt,
        row: row.clone(),
        outcome,
    }
}

fn commit_fork(source: &NativeKey, attempt: OperationId, target: &Session) -> WriteCmd {
    WriteCmd::CommitAcpFork {
        source: source.clone(),
        attempt,
        target: target.clone(),
    }
}

fn pending(row: &Session, kind: OperationKind) -> Operation {
    Operation {
        session: row.id,
        attempt: OperationId::new(),
        kind,
        state: OperationState::Pending,
        reply_deadline: (kind == OperationKind::Close).then_some(Timestamp(i64::MAX)),
    }
}

#[tokio::test]
async fn fork_target_check_keeps_a_parked_owner_and_unowned_fork_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let source = acp_session(Some("synthetic"), "synthetic-source");
    let mut owner = acp_session(Some("synthetic"), "synthetic-parked");
    owner.state = SessionState::Parked;
    let child = fleet_core::SessionId::new();
    let source_key = key("synthetic", NativeStore::Primary, "synthetic-source");
    let target_key = key("synthetic", NativeStore::Primary, "synthetic-parked");
    let fork = pending(&source, OperationKind::Fork);
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source.clone()),
            WriteCmd::UpsertSession(owner.clone()),
            WriteCmd::ReserveFork {
                child,
                source: source.id,
                endpoint: None,
            },
            begin(&source_key, &fork),
            WriteCmd::ReserveAcpForkOpen {
                child,
                source: source_key.clone(),
                attempt: fork.attempt,
            },
            WriteCmd::RecordForkNative(child, owner.native.clone()),
        ]))
        .await
        .unwrap();
    assert!(matches!(
        store
            .write(WriteCmd::CheckAcpForkTarget {
                child,
                source: source_key.clone(),
                attempt: fork.attempt,
                target: target_key.clone(),
            })
            .await,
        Err(StoreError::Refused(reason)) if reason == fleet_core::acp_lifecycle::BINDING_CONFLICT
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, owner.id)?, Some(owner.clone()));
            assert_eq!(
                acp_lifecycle::identity(conn, &target_key)?,
                IdentityLookup::Session(owner.id)
            );
            assert_eq!(acp_lifecycle::operation(conn, &source_key)?, Some(fork));
            assert!(sessions::get(conn, child)?.is_none());
            let reservation = fleet_store::forks::reservation(conn, child)?.unwrap();
            assert_eq!(reservation.native, Some(owner.native));
            assert!(!reservation.acp_cleanup_owned);
            assert!(!reservation.acp_late_cleanup);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn fork_receipt_reconciles_once_only_with_the_exact_pending_source_intent() {
    for (source_removed, superseded, settled) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, false),
        (true, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(&dir);
        let source = acp_session(Some("synthetic"), "synthetic-source");
        let target = acp_session(Some("synthetic"), "synthetic-target");
        let source_key = key("synthetic", NativeStore::Primary, "synthetic-source");
        let target_key = key("synthetic", NativeStore::Primary, "synthetic-target");
        let fork = pending(&source, OperationKind::Fork);
        let close = pending(&source, OperationKind::Close);
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertSession(source.clone()),
                WriteCmd::ReserveFork {
                    child: target.id,
                    source: source.id,
                    endpoint: None,
                },
                begin(&source_key, &fork),
                WriteCmd::ReserveAcpForkOpen {
                    child: target.id,
                    source: source_key.clone(),
                    attempt: fork.attempt,
                },
                WriteCmd::RecordForkNative(target.id, target.native.clone()),
                WriteCmd::CheckAcpForkTarget {
                    child: target.id,
                    source: source_key.clone(),
                    attempt: fork.attempt,
                    target: target_key.clone(),
                },
                WriteCmd::RecordAcpForkCommit {
                    child: target.id,
                    source: source_key.clone(),
                    attempt: fork.attempt,
                    target: target_key.clone(),
                },
            ]))
            .await
            .unwrap();
        if superseded {
            store.write(begin(&source_key, &close)).await.unwrap();
        }
        if settled {
            store
                .write(change(
                    &source_key,
                    OperationChange::Reconcile {
                        attempt: fork.attempt,
                        proof: Reconciliation::Settled,
                    },
                ))
                .await
                .unwrap();
        }
        if source_removed {
            store
                .write(WriteCmd::DeleteSession(source.id))
                .await
                .unwrap();
        }
        let publish = || WriteCmd::PublishAcpFork {
            session: target.clone(),
            life_operation: None,
            source: source_key.clone(),
            attempt: fork.attempt,
        };
        let should_publish = !superseded && !settled;
        if should_publish {
            store.write(publish()).await.unwrap();
        }
        assert!(matches!(
            store.write(publish()).await,
            Err(StoreError::Refused(_))
        ));
        store
            .read_blocking(|conn| {
                assert_eq!(
                    acp_lifecycle::operation(conn, &source_key)?,
                    superseded.then_some(close),
                );
                assert_eq!(sessions::get(conn, source.id)?.is_none(), source_removed);
                assert_eq!(
                    acp_lifecycle::identity(conn, &target_key)?,
                    if should_publish {
                        IdentityLookup::Session(target.id)
                    } else {
                        IdentityLookup::Missing
                    },
                );
                assert_eq!(sessions::get(conn, target.id)?.is_some(), should_publish);
                assert_eq!(
                    fleet_store::forks::reserved(conn, target.id)?,
                    !should_publish
                );
                if !should_publish {
                    let reservation = fleet_store::forks::reservation(conn, target.id)?.unwrap();
                    assert!(reservation.acp_cleanup_owned);
                    assert_eq!(reservation.native.unwrap().id, target.native.id);
                }
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test]
async fn failed_close_requires_a_distinct_retry_and_cannot_be_cleared_by_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("custom"), "synthetic-close");
    let key = key("custom", NativeStore::Primary, "synthetic-close");
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let attempt = pending(&row, OperationKind::Close);
    store.write(begin(&key, &attempt)).await.unwrap();
    row.state = SessionState::Stopped;
    let failure = OperationFailure {
        reason: "synthetic failure".into(),
        settled: false,
    };
    store
        .write(finish_close(
            &key,
            attempt.attempt,
            &row,
            Err(failure.clone()),
        ))
        .await
        .unwrap();
    let retry = pending(&row, OperationKind::Close);
    let retry_cmd = |new_id| {
        change(
            &key,
            OperationChange::RetryClose {
                previous: attempt.attempt,
                attempt: new_id,
                reply_deadline: retry.reply_deadline.unwrap(),
            },
        )
    };
    for refused in [
        begin(&key, &retry),
        retry_cmd(retry.attempt),
        finish_close(&key, attempt.attempt, &row, Ok(())),
        change(
            &key,
            OperationChange::CompleteRestore {
                attempt: attempt.attempt,
            },
        ),
        change(
            &key,
            OperationChange::Reconcile {
                attempt: attempt.attempt,
                proof: Reconciliation::NotDispatched,
            },
        ),
    ] {
        assert!(matches!(
            store.write(refused).await,
            Err(StoreError::Refused(_))
        ));
    }
    store
        .write(change(
            &key,
            OperationChange::Reconcile {
                attempt: attempt.attempt,
                proof: Reconciliation::Settled,
            },
        ))
        .await
        .unwrap();
    assert!(matches!(
        store.write(retry_cmd(attempt.attempt)).await,
        Err(StoreError::Refused(_))
    ));
    let failure = Operation {
        reply_deadline: None,
        state: OperationState::Failed {
            reason: failure.reason,
            settled: true,
        },
        ..attempt.clone()
    };
    assert_eq!(
        store
            .read_blocking(|conn| acp_lifecycle::operation(conn, &key))
            .unwrap(),
        Some(failure.clone())
    );
    store.write(retry_cmd(retry.attempt)).await.unwrap();
    assert!(matches!(
        store
            .write(finish_close(&key, attempt.attempt, &row, Ok(())))
            .await,
        Err(StoreError::Refused(_))
    ));
    store.close().await.unwrap();
    let store = open(&dir);
    assert_eq!(
        store
            .read_blocking(|conn| acp_lifecycle::operation(conn, &key))
            .unwrap(),
        Some(retry.clone())
    );
    store
        .write(change(
            &key,
            OperationChange::Reconcile {
                attempt: retry.attempt,
                proof: Reconciliation::NotDispatched,
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        store
            .read_blocking(|conn| acp_lifecycle::operation(conn, &key))
            .unwrap(),
        Some(failure)
    );
    let successful_retry = OperationId::new();
    store.write(retry_cmd(successful_retry)).await.unwrap();
    store
        .write(finish_close(&key, successful_retry, &row, Ok(())))
        .await
        .unwrap();
    assert_eq!(
        store
            .read_blocking(|conn| acp_lifecycle::operation(conn, &key))
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn fork_rejects_existing_fleet_row() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let source = acp_session(Some("custom"), "synthetic-source");
    let source_key = key("custom", NativeStore::Primary, "synthetic-source");
    let original = acp_session(Some("custom"), "synthetic-original");
    let mut target = original.clone();
    target.native.id = Some("synthetic-target".into());
    let fork = pending(&source, OperationKind::Fork);
    store.write(WriteCmd::UpsertSession(source)).await.unwrap();
    store
        .write(WriteCmd::UpsertSession(original.clone()))
        .await
        .unwrap();
    store.write(begin(&source_key, &fork)).await.unwrap();
    assert!(matches!(
        store
            .write(commit_fork(&source_key, fork.attempt, &target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, original.id)?.as_ref(), Some(&original));
            assert_eq!(acp_lifecycle::operation(conn, &source_key)?, Some(fork));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn close_publication_requires_the_matching_close_and_keeps_the_identity() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let row = acp_session(Some("custom"), "synthetic-close");
    let key = key("custom", NativeStore::Primary, "synthetic-close");
    let mut final_row = row.clone();
    final_row.state = SessionState::Stopped;
    let restore = pending(&row, OperationKind::Restore);
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.write(begin(&key, &restore)).await.unwrap();
    assert!(matches!(
        store
            .write(finish_close(&key, restore.attempt, &final_row, Ok(())))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .write(change(
            &key,
            OperationChange::CompleteRestore {
                attempt: restore.attempt,
            },
        ))
        .await
        .unwrap();
    let close = pending(&row, OperationKind::Close);
    store.write(begin(&key, &close)).await.unwrap();
    final_row.native.id = Some("synthetic-other".into());
    assert!(matches!(
        store
            .write(finish_close(&key, close.attempt, &final_row, Ok(())))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&row));
            assert_eq!(acp_lifecycle::operation(conn, &key)?, Some(close));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn close_publication_requires_the_configured_agent_to_match_the_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("synthetic-agent"), "synthetic-close");
    let key = key("synthetic-agent", NativeStore::Primary, "synthetic-close");
    row.native.extra = serde_json::json!({"acp_namespace": key.namespace});
    let close = pending(&row, OperationKind::Close);
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.write(begin(&key, &close)).await.unwrap();

    let mut final_row = row.clone();
    final_row.harness.agent = Some("synthetic-other-agent".into());
    final_row.state = SessionState::Stopped;
    for extra in [row.native.extra.clone(), serde_json::Value::Null] {
        final_row.native.extra = extra;
        let result = store
            .write(finish_close(&key, close.attempt, &final_row, Ok(())))
            .await;
        assert!(
            matches!(result, Err(StoreError::Refused(_))),
            "close publication with native extra {} returned {result:?}",
            final_row.native.extra
        );
        store
            .read_blocking(|conn| {
                assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&row));
                assert_eq!(acp_lifecycle::operation(conn, &key)?.as_ref(), Some(&close));
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test]
async fn ownership_revision_close_rejects_an_explicit_store_change() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let key = key("antigravity", NativeStore::Primary, "synthetic-label");
    let mut row = acp_session(Some("antigravity"), &key.native_id);
    row.native.extra = serde_json::json!({"acp_namespace": key.namespace});
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let attempt = pending(&row, OperationKind::Close);
    store.write(begin(&key, &attempt)).await.unwrap();
    let mut final_row = row.clone();
    final_row.native.extra["acp_namespace"]["store"] = "routed".into();
    final_row.endpoint = Some(EndpointId::new());
    assert!(matches!(
        store
            .write(finish_close(&key, attempt.attempt, &final_row, Ok(())))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, row.id)?, Some(row.clone()));
            assert_eq!(acp_lifecycle::operation(conn, &key)?, Some(attempt.clone()));
            Ok(())
        })
        .unwrap();
    final_row.native.extra = serde_json::Value::Null;
    final_row.endpoint = row.endpoint;
    store
        .write(finish_close(&key, attempt.attempt, &final_row, Ok(())))
        .await
        .unwrap();
}

#[test]
fn ownership_revision_upgrade_classifies_agent_mismatch_as_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    let mut row = acp_session(Some("custom-b"), "synthetic-mismatch");
    let former = key("custom-a", NativeStore::Primary, "synthetic-mismatch");
    let current = key("custom-b", NativeStore::Primary, "synthetic-mismatch");
    row.native.extra = serde_json::json!({"acp_namespace": former.namespace});
    insert_v19(&create_v19(&db_path(&dir)), &row);
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &former)?,
                IdentityLookup::Ambiguous
            );
            assert_eq!(
                acp_lifecycle::identity(conn, &current)?,
                IdentityLookup::Ambiguous
            );
            assert_eq!(sessions::get(conn, row.id)?, Some(row.clone()));
            assert_eq!(acp_lifecycle::operation(conn, &former)?, None);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn endpointless_routed_binding_does_not_reserve_the_native_key() {
    let dir = tempfile::tempdir().unwrap();
    let key = key("antigravity", NativeStore::Routed, "synthetic-endpointless");
    let mut legacy = acp_session(Some("antigravity"), &key.native_id);
    legacy.native.extra = serde_json::json!({"acp_namespace": key.namespace});
    insert_v19(&create_v19(&db_path(&dir)), &legacy);
    let store = open(&dir);
    let identity = store
        .read_blocking(|conn| acp_lifecycle::identity(conn, &key))
        .unwrap();
    let rejected = store
        .write(begin(&key, &pending(&legacy, OperationKind::Close)))
        .await;
    store
        .write(WriteCmd::DeleteSession(legacy.id))
        .await
        .unwrap();
    assert!(matches!(
        (identity, rejected),
        (IdentityLookup::Ambiguous, Err(StoreError::Refused(_)))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Missing
            );
            assert_eq!(acp_lifecycle::operation(conn, &key)?, None);
            Ok(())
        })
        .unwrap();

    let mut owner = acp_session(Some("antigravity"), &key.native_id);
    owner.endpoint = Some(EndpointId::new());
    store
        .write(WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();
    let close = pending(&owner, OperationKind::Close);
    store.write(begin(&key, &close)).await.unwrap();
    store
        .write(finish_close(
            &key,
            close.attempt,
            &owner,
            Err(OperationFailure {
                reason: "synthetic close error".into(),
                settled: true,
            }),
        ))
        .await
        .unwrap();
    store
        .write(WriteCmd::DeleteSession(owner.id))
        .await
        .unwrap();
    store
        .write(change(
            &key,
            OperationChange::RetryClose {
                previous: close.attempt,
                attempt: OperationId::new(),
                reply_deadline: Timestamp(i64::MAX),
            },
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn routed_fork_requires_a_target_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let source = key("antigravity", NativeStore::Routed, "synthetic-fork-source");
    let mut owner = acp_session(Some("antigravity"), &source.native_id);
    owner.endpoint = Some(EndpointId::new());
    store
        .write(WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();
    let fork = pending(&owner, OperationKind::Fork);
    store.write(begin(&source, &fork)).await.unwrap();
    let mut target = acp_session(Some("antigravity"), "synthetic-fork-target");
    target.native.extra = serde_json::json!({"acp_namespace": source.namespace});
    assert!(matches!(
        store
            .write(commit_fork(&source, fork.attempt, &target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, target.id)?, None);
            assert_eq!(acp_lifecycle::operation(conn, &source)?, Some(fork));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn clearing_endpoint_preserves_pinned_primary_binding() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("antigravity"), "synthetic-pinned-primary");
    let primary = key(
        "antigravity",
        NativeStore::Primary,
        "synthetic-pinned-primary",
    );
    let routed = key(
        "antigravity",
        NativeStore::Routed,
        "synthetic-pinned-primary",
    );
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let id = row.id;
    let binding = || {
        store
            .read_blocking(|conn| {
                assert_eq!(
                    acp_lifecycle::identity(conn, &primary)?,
                    IdentityLookup::Session(id)
                );
                assert_eq!(
                    acp_lifecycle::identity(conn, &routed)?,
                    IdentityLookup::Missing
                );
                Ok(conn.query_row(
                    "SELECT acp_generation FROM sessions WHERE id = ?1",
                    [id.as_bytes()],
                    |record| record.get::<_, [u8; 16]>(0),
                )?)
            })
            .unwrap()
    };
    let original = binding();
    row.endpoint = Some(EndpointId::new());
    row.native.extra = serde_json::json!({"acp_namespace": routed.namespace, "cursor": [42]});
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    assert_eq!(binding(), original);

    row.endpoint = None;
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    assert_eq!(binding(), original);
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, id)?.as_ref(), Some(&row));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn ownership_revision_endpoint_edit_preserves_binding_but_rekey_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("antigravity"), "synthetic-endpoint");
    row.native.extra = serde_json::json!(["synthetic provider cursor", 42]);
    let primary = key("antigravity", NativeStore::Primary, "synthetic-endpoint");
    let routed = key("antigravity", NativeStore::Routed, "synthetic-endpoint");
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let generation = || {
        store
            .read_blocking(|conn| {
                Ok(conn.query_row(
                    "SELECT acp_generation FROM sessions WHERE id = ?1",
                    [row.id.as_bytes()],
                    |record| record.get::<_, [u8; 16]>(0),
                )?)
            })
            .unwrap()
    };
    let original_generation = generation();
    row.endpoint = Some(EndpointId::new());
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    assert_eq!(generation(), original_generation);
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &primary)?,
                IdentityLookup::Session(row.id)
            );
            assert_eq!(
                acp_lifecycle::identity(conn, &routed)?,
                IdentityLookup::Missing
            );
            assert_eq!(sessions::get(conn, row.id)?.unwrap().native, row.native);
            Ok(())
        })
        .unwrap();
    row.harness.agent = Some("custom".into());
    row.native.extra = serde_json::json!({"acp_namespace": primary.namespace});
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            let edited = key("custom", NativeStore::Primary, "synthetic-endpoint");
            assert_eq!(
                acp_lifecycle::identity(conn, &primary)?,
                IdentityLookup::Ambiguous
            );
            assert_eq!(
                acp_lifecycle::identity(conn, &edited)?,
                IdentityLookup::Ambiguous
            );
            Ok(())
        })
        .unwrap();
    row.native.id = Some("synthetic-rekey".into());
    row.native.extra = serde_json::Value::Null;
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();
    open(&dir)
        .read_blocking(|conn| {
            let rekey = key("custom", NativeStore::Primary, "synthetic-rekey");
            assert_eq!(
                acp_lifecycle::identity(conn, &rekey)?,
                IdentityLookup::Ambiguous
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn ownership_revision_restore_rejects_a_recreated_owner() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let row = acp_session(Some("custom"), "synthetic-restored");
    let key = key("custom", NativeStore::Primary, "synthetic-restored");
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let attempt = pending(&row, OperationKind::Restore);
    store.write(begin(&key, &attempt)).await.unwrap();
    store.write(WriteCmd::DeleteSession(row.id)).await.unwrap();
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    assert!(matches!(
        store
            .write(change(
                &key,
                OperationChange::CompleteRestore {
                    attempt: attempt.attempt,
                }
            ))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Session(row.id)
            );
            assert_eq!(acp_lifecycle::operation(conn, &key)?, Some(attempt.clone()));
            Ok(())
        })
        .unwrap();
    let mut moved = row.clone();
    moved.native.id = None;
    store.write(WriteCmd::UpsertSession(moved)).await.unwrap();
    store.write(WriteCmd::UpsertSession(row)).await.unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Ambiguous
            );
            assert_eq!(acp_lifecycle::operation(conn, &key)?, Some(attempt.clone()));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn ownership_revision_orphan_close_reconciles_without_touching_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let key = key("antigravity", NativeStore::Routed, "synthetic-orphan");
    let mut owner = acp_session(Some("antigravity"), &key.native_id);
    owner.endpoint = Some(EndpointId::new());
    let mut replacement = acp_session(Some("antigravity"), &key.native_id);
    replacement.endpoint = Some(EndpointId::new());
    store
        .write(WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();
    let original_endpoint = owner.endpoint;
    owner.endpoint = None;
    store
        .write(WriteCmd::UpsertSession(owner.clone()))
        .await
        .unwrap();
    assert_eq!(
        store
            .read_blocking(|conn| sessions::get(conn, owner.id))
            .unwrap(),
        Some(owner.clone())
    );
    let attempt = Operation {
        reply_deadline: Some(Timestamp(0)),
        ..pending(&owner, OperationKind::Close)
    };
    store.write(begin(&key, &attempt)).await.unwrap();
    store
        .write(WriteCmd::DeleteSession(owner.id))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertSession(replacement.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    let original_record = store
        .read_blocking(|conn| {
            let page = acp_lifecycle::list_operations(conn, None, NonZeroU32::MIN)?;
            let [(found_key, record)] = page.as_slice() else {
                panic!("expected one pending close")
            };
            assert_eq!(found_key, &key);
            assert_eq!(record.endpoint, original_endpoint);
            assert_eq!(record.operation, attempt);
            let fences = acp_lifecycle::list_fences(conn, None, NonZeroU32::MIN)?;
            let [fence] = fences.as_slice() else {
                panic!("expected one rowless fence")
            };
            assert_eq!(fence.session, owner.id);
            assert_eq!(fence.attempt, attempt.attempt);
            assert!(!fence.row_retained);
            assert_eq!(
                fence.next_action,
                fleet_core::acp_lifecycle::FenceAction::AwaitProof
            );
            assert_eq!(
                acp_lifecycle::operation_by_attempt(conn, fence.attempt)?,
                Some((key.clone(), record.clone()))
            );
            assert_eq!(
                acp_lifecycle::list_operations(conn, Some(found_key), NonZeroU32::MIN)?,
                []
            );
            Ok(record.clone())
        })
        .unwrap();
    assert!(matches!(
        store
            .write(change(
                &key,
                OperationChange::FinishOrphanClose {
                    attempt: attempt.attempt,
                    outcome: Ok(()),
                }
            ))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .write(change(
            &key,
            OperationChange::Reconcile {
                attempt: attempt.attempt,
                proof: Reconciliation::Settled,
            },
        ))
        .await
        .unwrap();
    let retry = OperationId::new();
    let retry_cmd = || {
        change(
            &key,
            OperationChange::RetryClose {
                previous: attempt.attempt,
                attempt: retry,
                reply_deadline: Timestamp(i64::MAX),
            },
        )
    };
    assert!(matches!(
        store.write(retry_cmd()).await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, owner.id)?, None);
            assert_eq!(
                sessions::get(conn, replacement.id)?,
                Some(replacement.clone())
            );
            assert!(matches!(
                acp_lifecycle::operation(conn, &key)?.unwrap().state,
                OperationState::Failed { settled: true, .. }
            ));
            Ok(())
        })
        .unwrap();
    store
        .write(WriteCmd::DeleteSession(replacement.id))
        .await
        .unwrap();
    store.write(retry_cmd()).await.unwrap();
    assert!(matches!(
        store
            .write(change(
                &key,
                OperationChange::FinishOrphanClose {
                    attempt: attempt.attempt,
                    outcome: Ok(()),
                }
            ))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            let record = acp_lifecycle::operation_record(conn, &key)?.unwrap();
            assert_eq!(record.endpoint, original_record.endpoint);
            assert_eq!(record.generation, original_record.generation);
            assert_eq!(record.operation.attempt, retry);
            let fences = acp_lifecycle::list_fences(conn, None, NonZeroU32::MIN)?;
            let [fence] = fences.as_slice() else {
                panic!("expected one rowless retry");
            };
            assert_eq!(fence.attempt, retry);
            assert_eq!(
                fence.next_action,
                fleet_core::acp_lifecycle::FenceAction::AwaitProof
            );
            Ok(())
        })
        .unwrap();
    store
        .write(change(
            &key,
            OperationChange::FinishOrphanClose {
                attempt: retry,
                outcome: Ok(()),
            },
        ))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(acp_lifecycle::operation(conn, &key)?, None);
            assert_eq!(sessions::get(conn, owner.id)?, None);
            assert_eq!(sessions::get(conn, replacement.id)?, None);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn later_writer_commands_cannot_delay_close_publication_past_its_deadline() {
    fn writer_gate() -> (
        impl Fn() -> bool,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, arrived) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let entered = std::sync::Mutex::new(Some(entered));
        let gate = std::sync::Mutex::new(gate);
        let check = move || {
            entered.lock().unwrap().take().unwrap().send(()).unwrap();
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .is_ok()
        };
        (check, arrived, release)
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(
        db_path(&dir),
        StoreConfig {
            max_batch_ops: 8,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let owner = acp_session(Some("custom"), "synthetic-group-owner");
    let orphan = acp_session(Some("custom"), "synthetic-group-orphan");
    let owner_key = key("custom", NativeStore::Primary, "synthetic-group-owner");
    let orphan_key = key("custom", NativeStore::Primary, "synthetic-group-orphan");
    for row in [&owner, &orphan] {
        store
            .write(WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
    }
    let deadline = Timestamp(Timestamp::now().as_millis() + 2_000);
    let owner_close = Operation {
        reply_deadline: Some(deadline),
        ..pending(&owner, OperationKind::Close)
    };
    let orphan_close = Operation {
        reply_deadline: Some(deadline),
        ..pending(&orphan, OperationKind::Close)
    };
    store.write(begin(&owner_key, &owner_close)).await.unwrap();
    store
        .write(begin(&orphan_key, &orphan_close))
        .await
        .unwrap();
    store
        .write(WriteCmd::DeleteSession(orphan.id))
        .await
        .unwrap();

    let (first_gate, first_arrived, release_first) = writer_gate();
    let mut first = std::pin::pin!(store.write_if(WriteCmd::Batch(vec![]), first_gate));
    assert!(futures::poll!(first.as_mut()).is_pending());
    tokio::time::timeout(Duration::from_secs(5), first_arrived)
        .await
        .unwrap()
        .unwrap();

    let mut final_row = owner.clone();
    final_row.state = SessionState::Stopped;
    let mut finish_owner = std::pin::pin!(store.write_if(
        WriteCmd::Batch(vec![finish_close(
            &owner_key,
            owner_close.attempt,
            &final_row,
            Ok(())
        )]),
        || true
    ));
    let mut finish_orphan = std::pin::pin!(store.write(change(
        &orphan_key,
        OperationChange::FinishOrphanClose {
            attempt: orphan_close.attempt,
            outcome: Ok(())
        }
    )));
    let trailing_row = acp_session(Some("custom"), "synthetic-trailing-write");
    let (later_gate, later_arrived, release_later) = writer_gate();
    let mut later =
        std::pin::pin!(store.write_if(WriteCmd::UpsertSession(trailing_row.clone()), later_gate));
    assert!(futures::poll!(finish_owner.as_mut()).is_pending());
    assert!(futures::poll!(finish_orphan.as_mut()).is_pending());
    assert!(futures::poll!(later.as_mut()).is_pending());
    release_first.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), later_arrived)
        .await
        .unwrap()
        .unwrap();
    assert!(
        Timestamp::now() < deadline,
        "the writer reached the trailing command before expiry"
    );
    let committed_before_expiry = store
        .read_blocking(|conn| {
            Ok(acp_lifecycle::operation(conn, &owner_key)?.is_none()
                && acp_lifecycle::operation(conn, &orphan_key)?.is_none())
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while Timestamp::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    release_later.send(()).unwrap();
    let (first, finish_owner, finish_orphan, later) =
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(first, finish_owner, finish_orphan, later)
        })
        .await
        .unwrap();
    first.unwrap();
    later.unwrap();
    finish_owner.unwrap();
    finish_orphan.unwrap();
    assert!(
        committed_before_expiry,
        "a later writer command delayed the close commit past its deadline"
    );
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, owner.id)?.as_ref(), Some(&final_row));
            assert_eq!(sessions::get(conn, orphan.id)?, None);
            assert_eq!(
                sessions::get(conn, trailing_row.id)?.as_ref(),
                Some(&trailing_row)
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn queued_close_success_must_reach_the_writer_before_its_reply_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(
        db_path(&dir),
        StoreConfig {
            queue_capacity: 1,
            max_batch_ops: 1,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let owner = acp_session(Some("custom"), "synthetic-queued-owner");
    let orphan = acp_session(Some("custom"), "synthetic-queued-orphan");
    let owner_key = key("custom", NativeStore::Primary, "synthetic-queued-owner");
    let orphan_key = key("custom", NativeStore::Primary, "synthetic-queued-orphan");
    for row in [&owner, &orphan] {
        store
            .write(WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
    }
    let deadline = Timestamp(Timestamp::now().as_millis() + 2_000);
    let owner_close = Operation {
        reply_deadline: Some(deadline),
        ..pending(&owner, OperationKind::Close)
    };
    let orphan_close = Operation {
        reply_deadline: Some(deadline),
        ..pending(&orphan, OperationKind::Close)
    };
    store.write(begin(&owner_key, &owner_close)).await.unwrap();
    store
        .write(begin(&orphan_key, &orphan_close))
        .await
        .unwrap();
    store
        .write(WriteCmd::DeleteSession(orphan.id))
        .await
        .unwrap();

    let lock = Connection::open(db_path(&dir)).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    for key in ["synthetic-writer-blocked", "synthetic-queue-full"] {
        tokio::time::timeout(
            Duration::from_secs(1),
            store.write_nowait(WriteCmd::PutKv {
                key: key.into(),
                value: vec![1],
            }),
        )
        .await
        .unwrap()
        .unwrap();
    }
    assert!(!store.has_room(1));
    let mut final_row = owner.clone();
    final_row.state = SessionState::Stopped;
    let mut finish_owner = std::pin::pin!(store.write(finish_close(
        &owner_key,
        owner_close.attempt,
        &final_row,
        Ok(()),
    )));
    let mut finish_orphan = std::pin::pin!(store.write(change(
        &orphan_key,
        OperationChange::FinishOrphanClose {
            attempt: orphan_close.attempt,
            outcome: Ok(())
        },
    )));
    assert!(futures::poll!(finish_owner.as_mut()).is_pending());
    assert!(futures::poll!(finish_orphan.as_mut()).is_pending());
    assert!(
        Timestamp::now() < deadline,
        "both writes were submitted before expiry"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while Timestamp::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!store.has_room(1));
    lock.execute_batch("ROLLBACK").unwrap();

    let (owner_result, orphan_result) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(finish_owner, finish_orphan)
    })
    .await
    .unwrap();
    for result in [owner_result, orphan_result] {
        assert!(
            matches!(&result, Err(StoreError::Refused(reason)) if reason == "ACP close reply deadline expired"),
            "{result:?}"
        );
    }
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, owner.id)?.as_ref(), Some(&owner));
            assert_eq!(sessions::get(conn, orphan.id)?, None);
            assert_eq!(
                acp_lifecycle::operation(conn, &owner_key)?,
                Some(owner_close)
            );
            assert_eq!(
                acp_lifecycle::operation(conn, &orphan_key)?,
                Some(orphan_close)
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn recovered_pending_close_cannot_complete_past_its_reply_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let row = acp_session(Some("custom"), "synthetic-expired");
    let key = key("custom", NativeStore::Primary, "synthetic-expired");
    let attempt = Operation {
        reply_deadline: Some(Timestamp(0)),
        ..pending(&row, OperationKind::Close)
    };
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.write(begin(&key, &attempt)).await.unwrap();
    store.close().await.unwrap();

    let store = open(&dir);
    let mut final_row = row.clone();
    final_row.state = SessionState::Stopped;
    assert!(matches!(
        store
            .write(finish_close(&key, attempt.attempt, &final_row, Ok(())))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&row));
            assert_eq!(acp_lifecycle::operation(conn, &key)?, Some(attempt.clone()));
            Ok(())
        })
        .unwrap();
    store
        .write(finish_close(
            &key,
            attempt.attempt,
            &final_row,
            Err(OperationFailure {
                reason: "synthetic reply deadline".into(),
                settled: true,
            }),
        ))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&final_row));
            assert!(matches!(
                acp_lifecycle::operation(conn, &key)?.unwrap().state,
                OperationState::Failed { settled: true, .. }
            ));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn fork_publication_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let source = acp_session(Some("custom"), "synthetic-source");
    let source_key = key("custom", NativeStore::Primary, "synthetic-source");
    let fork = pending(&source, OperationKind::Fork);
    let occupied = acp_session(Some("custom"), "synthetic-occupied");
    let collision = acp_session(Some("custom"), "synthetic-occupied");
    let occupied_key = key("custom", NativeStore::Primary, "synthetic-occupied");
    let target = acp_session(Some("custom"), "synthetic-target");
    let target_key = key("custom", NativeStore::Primary, "synthetic-target");
    let wrong_namespace = key("other", NativeStore::Primary, "synthetic-target");
    let mut wrong_target = target.clone();
    wrong_target.harness.agent = Some("other".into());
    store.write(WriteCmd::UpsertSession(source)).await.unwrap();
    store
        .write(WriteCmd::UpsertSession(occupied.clone()))
        .await
        .unwrap();
    store.write(begin(&source_key, &fork)).await.unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::operation(conn, &source_key)?,
                Some(fork.clone())
            );
            assert_eq!(sessions::get(conn, target.id)?, None);
            assert_eq!(
                acp_lifecycle::identity(conn, &target_key)?,
                IdentityLookup::Missing
            );
            Ok(())
        })
        .unwrap();
    let collided = store
        .write(commit_fork(&source_key, fork.attempt, &collision))
        .await;
    assert!(matches!(
        store
            .write(commit_fork(&source_key, fork.attempt, &wrong_target))
            .await,
        Err(StoreError::Refused(_))
    ));
    let mut conflicting_target = wrong_target;
    conflicting_target.native.extra = serde_json::json!({"acp_namespace": &source_key.namespace});
    assert!(matches!(
        store
            .write(commit_fork(&source_key, fork.attempt, &conflicting_target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store.close().await.unwrap();
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &occupied_key)?,
                IdentityLookup::Session(occupied.id)
            );
            assert_eq!(sessions::get(conn, collision.id)?, None);
            assert_eq!(sessions::get(conn, target.id)?, None);
            assert_eq!(
                acp_lifecycle::identity(conn, &wrong_namespace)?,
                IdentityLookup::Missing
            );
            assert_eq!(
                acp_lifecycle::operation(conn, &source_key)?,
                Some(fork.clone())
            );
            Ok(())
        })
        .unwrap();
    assert!(matches!(collided, Err(StoreError::Refused(_))));
    store
        .write(commit_fork(&source_key, fork.attempt, &target))
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            assert_eq!(acp_lifecycle::operation(conn, &source_key)?, None);
            assert_eq!(sessions::get(conn, target.id)?.as_ref(), Some(&target));
            assert_eq!(
                acp_lifecycle::identity(conn, &target_key)?,
                IdentityLookup::Session(target.id)
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_target_with_only_an_operation_record_is_not_free() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let source = acp_session(Some("custom"), "synthetic-source");
    let source_key = key("custom", NativeStore::Primary, "synthetic-source");
    let fork = pending(&source, OperationKind::Fork);
    let target = acp_session(Some("custom"), "synthetic-unconfirmed");
    let target_key = key("custom", NativeStore::Primary, "synthetic-unconfirmed");
    let restore = pending(&target, OperationKind::Restore);
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(source),
            begin(&source_key, &fork),
            WriteCmd::UpsertSession(target.clone()),
            begin(&target_key, &restore),
            WriteCmd::DeleteSession(target.id),
        ]))
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = open(&dir);
    assert!(matches!(
        store
            .write(commit_fork(&source_key, fork.attempt, &target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, target.id)?, None);
            assert_eq!(
                acp_lifecycle::identity(conn, &target_key)?,
                IdentityLookup::Missing
            );
            assert_eq!(acp_lifecycle::operation(conn, &target_key)?, Some(restore));
            assert_eq!(acp_lifecycle::operation(conn, &source_key)?, Some(fork));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn ordinary_upsert_preserves_the_explicit_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("antigravity"), "synthetic-route");
    let key = key("antigravity", NativeStore::Routed, "synthetic-route");
    row.native.extra = serde_json::json!({"acp_namespace": key.namespace});
    row.endpoint = Some(EndpointId::new());
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    row.endpoint = None;
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Session(row.id)
            );
            assert_eq!(sessions::get(conn, row.id)?, Some(row.clone()));
            Ok(())
        })
        .unwrap();
    row.native.extra = serde_json::Value::Null;
    row.state = SessionState::Stopped;
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Session(row.id)
            );
            assert_eq!(
                sessions::get(conn, row.id)?.unwrap().state,
                SessionState::Stopped
            );
            Ok(())
        })
        .unwrap();
    row.native.extra = serde_json::json!({"acp_namespace": {"agent": "antigravity", "store": "primary"}, "preserve": true});
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::identity(conn, &key)?,
                IdentityLookup::Session(row.id)
            );
            assert_eq!(sessions::get(conn, row.id)?, Some(row.clone()));
            Ok(())
        })
        .unwrap();
}

#[test]
fn v19_upgrade_does_not_index_a_custom_agent_as_routed() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let mut row = acp_session(Some("custom"), "synthetic-invalid");
    let routed = key("custom", NativeStore::Routed, "synthetic-invalid");
    row.native.extra = serde_json::json!({"acp_namespace": routed.namespace});
    insert_v19(&create_v19(&path), &row);
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            let namespace: Option<String> =
                conn.query_row("SELECT acp_namespace FROM sessions", [], |row| row.get(0))?;
            assert_eq!(namespace, None);
            assert!(matches!(
                acp_lifecycle::identity(conn, &routed),
                Err(StoreError::Refused(_))
            ));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn ordinary_upsert_accepts_a_legacy_row_with_an_unresolved_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let mut row = acp_session(Some("custom"), "synthetic-invalid");
    let routed = key("custom", NativeStore::Routed, "synthetic-invalid");
    row.native.extra = serde_json::json!({"acp_namespace": routed.namespace});
    insert_v19(&create_v19(&db_path(&dir)), &row);
    let store = open(&dir);
    row.state = SessionState::Stopped;
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&row));
            let primary = key("custom", NativeStore::Primary, "synthetic-invalid");
            assert_eq!(
                acp_lifecycle::identity(conn, &primary)?,
                IdentityLookup::Ambiguous
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn pending_retry_reserves_its_predecessor_attempt_across_keys() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut row = acp_session(Some("custom"), "synthetic-close");
    let key = key("custom", NativeStore::Primary, "synthetic-close");
    let attempt = pending(&row, OperationKind::Close);
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    store.write(begin(&key, &attempt)).await.unwrap();
    row.state = SessionState::Stopped;
    let failure = OperationFailure {
        reason: "synthetic failure".into(),
        settled: true,
    };
    store
        .write(finish_close(
            &key,
            attempt.attempt,
            &row,
            Err(failure.clone()),
        ))
        .await
        .unwrap();
    let retry = OperationId::new();
    store
        .write(change(
            &key,
            OperationChange::RetryClose {
                previous: attempt.attempt,
                attempt: retry,
                reply_deadline: Timestamp(i64::MAX),
            },
        ))
        .await
        .unwrap();
    let conn = Connection::open(db_path(&dir)).unwrap();
    let occupied = conn.execute(
        "INSERT INTO acp_session_operations (namespace, native_id, session_id, generation, attempt_id, kind, status) \
         VALUES ('[\"custom\",\"primary\"]', 'synthetic-elsewhere', ?1, randomblob(16), ?2, 'restore', 'pending')",
        params![row.id.as_bytes(), attempt.attempt.as_bytes()]
    );
    assert_eq!(
        occupied.unwrap_err().sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    store
        .write(change(
            &key,
            OperationChange::Reconcile {
                attempt: retry,
                proof: Reconciliation::NotDispatched,
            },
        ))
        .await
        .unwrap();
    store
        .read_blocking(|conn| {
            assert_eq!(
                acp_lifecycle::operation(conn, &key)?,
                Some(Operation {
                    state: OperationState::Failed {
                        reason: failure.reason,
                        settled: true
                    },
                    reply_deadline: None,
                    ..attempt
                })
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn operation_sql_constraints_check_outcomes_and_attempt_reservations() {
    let dir = tempfile::tempdir().unwrap();
    open(&dir).close().await.unwrap();
    let conn = Connection::open(db_path(&dir)).unwrap();
    let session = acp_session(Some("custom"), "synthetic-source").id;
    let active = OperationId::new();
    let prior = OperationId::new();
    let insert = |native: &str,
                  attempt: OperationId,
                  kind: &str,
                  status: &str,
                  failure: Option<&str>,
                  settled: Option<i64>,
                  predecessor: Option<OperationId>,
                  deadline: Option<i64>| {
        conn.execute(
            "INSERT INTO acp_session_operations \
             (namespace, native_id, session_id, generation, attempt_id, kind, status, failure, settled, prior_attempt_id, reply_deadline) \
             VALUES ('[\"custom\",\"primary\"]', ?1, ?2, randomblob(16), ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![native, session.as_bytes(), attempt.as_bytes(), kind, status, failure, settled,
                    predecessor.as_ref().map(OperationId::as_bytes), deadline],
        )
    };
    let assert_constraint = |result: rusqlite::Result<usize>| {
        assert_eq!(
            result.unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
    };
    let native = "synthetic-constraint";
    let reason = Some("synthetic failure");
    let settled = Some(1);
    let deadline = Some(100);
    for (kind, status, failure, settled, predecessor, deadline) in [
        ("close", "pending", None, None, None, None),
        ("close", "pending", None, None, None, Some(-1)),
        ("restore", "pending", None, None, None, deadline),
        ("restore", "pending", reason, settled, None, None),
        ("restore", "failed", None, settled, None, None),
        ("fork", "failed", reason, Some(2), None, None),
        ("close", "failed", reason, settled, None, deadline),
        ("close", "pending", reason, Some(0), Some(prior), deadline),
        ("close", "pending", reason, settled, Some(active), deadline),
        ("detach", "pending", reason, settled, Some(prior), None),
    ] {
        assert_constraint(insert(
            native,
            active,
            kind,
            status,
            failure,
            settled,
            predecessor,
            deadline,
        ));
    }
    insert(
        native,
        active,
        "close",
        "pending",
        reason,
        settled,
        Some(prior),
        deadline,
    )
    .unwrap();
    assert_constraint(insert(
        "synthetic-duplicate",
        prior,
        "restore",
        "pending",
        None,
        None,
        None,
        None,
    ));
    assert_constraint(insert(
        "synthetic-duplicate",
        OperationId::new(),
        "close",
        "pending",
        reason,
        settled,
        Some(prior),
        deadline,
    ));
    assert_constraint(insert(
        "synthetic-duplicate",
        OperationId::new(),
        "close",
        "pending",
        reason,
        settled,
        Some(active),
        deadline,
    ));
    insert(
        "synthetic-update",
        OperationId::new(),
        "fork",
        "pending",
        None,
        None,
        None,
        None,
    )
    .unwrap();
    assert_constraint(conn.execute(
        "UPDATE acp_session_operations SET attempt_id = ?1 WHERE native_id = 'synthetic-update'",
        [prior.as_bytes()],
    ));
}

#[tokio::test]
async fn pending_failed_and_settled_outcomes_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut cases = Vec::new();
    for native_id in ["synthetic-pending", "synthetic-failed", "synthetic-settled"] {
        let mut row = acp_session(Some("custom"), native_id);
        let key = if native_id == "synthetic-failed" {
            row.harness.agent = Some("antigravity".into());
            row.endpoint = Some(EndpointId::new());
            let key = key("antigravity", NativeStore::Routed, native_id);
            row.native.extra = serde_json::json!({ "acp_namespace": &key.namespace });
            key
        } else {
            key("custom", NativeStore::Primary, native_id)
        };
        let item = message_item("saved transcript");
        store
            .write(WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
        store
            .write(WriteCmd::UpsertItem {
                session: row.id,
                item: item.clone(),
            })
            .await
            .unwrap();
        let mut attempt = pending(&row, OperationKind::Close);
        store.write(begin(&key, &attempt)).await.unwrap();
        let expected = match native_id {
            "synthetic-failed" => {
                let failure = OperationFailure {
                    reason: "synthetic rejection".into(),
                    settled: true,
                };
                row.state = SessionState::Stopped;
                row.endpoint = None;
                store
                    .write(finish_close(
                        &key,
                        attempt.attempt,
                        &row,
                        Err(failure.clone()),
                    ))
                    .await
                    .unwrap();
                attempt.state = OperationState::Failed {
                    reason: failure.reason,
                    settled: failure.settled,
                };
                attempt.reply_deadline = None;
                Some(attempt)
            }
            "synthetic-settled" => {
                row.state = SessionState::Stopped;
                store
                    .write(finish_close(&key, attempt.attempt, &row, Ok(())))
                    .await
                    .unwrap();
                None
            }
            _ => Some(attempt),
        };
        cases.push((key, row, item, expected));
    }
    store.close().await.unwrap();
    let store = open(&dir);
    store
        .read_blocking(|conn| {
            for (key, row, item, expected) in cases {
                assert_eq!(acp_lifecycle::operation(conn, &key)?, expected);
                assert_eq!(
                    acp_lifecycle::identity(conn, &key)?,
                    IdentityLookup::Session(row.id)
                );
                assert_eq!(sessions::get(conn, row.id)?.as_ref(), Some(&row));
                assert_eq!(
                    items::get(conn, row.id, item.id)?.unwrap().item.body,
                    item.body
                );
            }
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn fork_intent_is_scoped_to_the_matching_attempt_kind_and_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let row = acp_session(Some("custom"), "synthetic-source");
    let source_key = key("custom", NativeStore::Primary, "synthetic-source");
    store
        .write(WriteCmd::UpsertSession(row.clone()))
        .await
        .unwrap();
    let previous = pending(&row, OperationKind::Restore);
    let current = pending(&row, OperationKind::Fork);
    store.write(begin(&source_key, &previous)).await.unwrap();
    let target = acp_session(Some("custom"), "synthetic-target");
    let target_key = key("custom", NativeStore::Primary, "synthetic-target");
    assert!(matches!(
        store
            .write(commit_fork(&source_key, previous.attempt, &target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .write(change(
            &source_key,
            OperationChange::CompleteRestore {
                attempt: previous.attempt,
            },
        ))
        .await
        .unwrap();
    store.write(begin(&source_key, &current)).await.unwrap();
    for stale in [
        begin(&source_key, &previous),
        commit_fork(&source_key, previous.attempt, &target),
        change(
            &source_key,
            OperationChange::CompleteRestore {
                attempt: current.attempt,
            },
        ),
    ] {
        assert!(matches!(
            store.write(stale).await,
            Err(StoreError::Refused(_))
        ));
    }

    let failure = OperationFailure {
        reason: "synthetic fork failure".into(),
        settled: false,
    };
    store
        .write(change(
            &source_key,
            OperationChange::FailOpen {
                attempt: current.attempt,
                failure: failure.clone(),
            },
        ))
        .await
        .unwrap();
    assert!(matches!(
        store
            .write(commit_fork(&source_key, current.attempt, &target))
            .await,
        Err(StoreError::Refused(_))
    ));
    store
        .read_blocking(|conn| {
            let failed = Operation {
                state: OperationState::Failed {
                    reason: failure.reason,
                    settled: failure.settled,
                },
                ..current
            };
            assert_eq!(acp_lifecycle::operation(conn, &source_key)?, Some(failed));
            assert_eq!(
                acp_lifecycle::identity(conn, &target_key)?,
                IdentityLookup::Missing
            );
            assert_eq!(sessions::get(conn, target.id)?, None);
            Ok(())
        })
        .unwrap();
}
