//! Watch store contracts (migration 0019): dedupe, atomic ticks and claims,
//! batch states, restart, paging, retention and admission limits.
#![allow(clippy::unwrap_used, reason = "store contract fixtures")]

use crate::common::{db_path, open, session};
use fleet_core::watch::{
    Watch, WatchBatchError, WatchBatchState, WatchCreator, WatchEndReason, WatchEvent,
    WatchEventKind, WatchOptions, WatchRowLimits, WatchScope, WatchState, WatchTree,
};
use fleet_core::{SessionId, Timestamp, WatchBatchId, WatchId};
use fleet_store::watches::{self, BatchFilter, WatchFilter, WatchTick};
use fleet_store::{Page, Store, StoreConfig, StoreError, WriteCmd};

const DAY: i64 = 24 * 60 * 60 * 1000;

fn watch(watcher: SessionId, creator: WatchCreator) -> Watch {
    Watch {
        id: WatchId::new(),
        watcher,
        scope: WatchScope::Trees {
            roots: vec![SessionId::new()],
        },
        options: WatchOptions::default(),
        creator,
        state: WatchState::Active,
        generation: 0,
        created_at: Timestamp(1),
        revision: 1,
    }
}

fn event(w: WatchId, kind: WatchEventKind, key: &str) -> WatchEvent {
    WatchEvent {
        seq: 0,
        watch: w,
        at: Timestamp(10),
        kind,
        root: None,
        session: None,
        key: key.into(),
        line: format!("{} {key}", kind.as_str()),
        batch: None,
        batch_state: None,
    }
}

fn tick(w: WatchId, generation: u64, events: Vec<WatchEvent>) -> WatchTick {
    WatchTick {
        watch: w,
        generation,
        events,
        trees: Vec::new(),
        dropped: Vec::new(),
        overflow: 0,
        limits: WatchRowLimits::default(),
        at: Timestamp(10),
    }
}

fn tree(root: SessionId) -> WatchTree {
    WatchTree {
        root,
        busy_gen: 1,
        settled_since: None,
        settled_fired_gen: None,
        queued: 0,
        active: 0,
        sessions: Vec::new(),
        observed_at: Timestamp(10),
    }
}

async fn create(store: &Store, w: &Watch) {
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(w.clone()),
            members: 1,
        })
        .await
        .unwrap();
}

async fn apply(store: &Store, t: WatchTick) -> fleet_store::Result<u64> {
    store
        .write(WriteCmd::ApplyWatchTick(Box::new(t)))
        .await
        .map(|o| o.rows)
}

async fn claim(store: &Store, w: WatchId, through: u64, at: i64) -> WatchBatchId {
    let batch = WatchBatchId::new();
    store
        .write(WriteCmd::ClaimWatchBatch {
            batch,
            watch: w,
            through_seq: through,
            announces: Vec::new(),
            at: Timestamp(at),
        })
        .await
        .unwrap();
    batch
}

async fn mv(
    store: &Store,
    batch: WatchBatchId,
    from: WatchBatchState,
    to: WatchBatchState,
    at: i64,
) -> fleet_store::Result<u64> {
    store
        .write(WriteCmd::MoveWatchBatch {
            batch,
            from,
            to,
            turn: None,
            error: None,
            announces: Vec::new(),
            at: Timestamp(at),
        })
        .await
        .map(|o| o.rows)
}

async fn end(store: &Store, w: WatchId, at: i64) -> WatchBatchId {
    let final_batch = WatchBatchId::new();
    store
        .write(WriteCmd::EndWatch {
            watch: w,
            reason: WatchEndReason::Removed,
            at: Timestamp(at),
            final_batch,
            line: "ENDED".into(),
        })
        .await
        .unwrap();
    final_batch
}

async fn events(store: &Store, w: WatchId, after: u64, undelivered: bool) -> Vec<WatchEvent> {
    store
        .read(move |c| watches::events(c, w, after, 500, undelivered))
        .await
        .unwrap()
}

#[test]
fn migration_0019_applies_on_a_v18_database_with_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let conn = rusqlite::Connection::open(&path).unwrap();
    for sql in [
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
    ] {
        conn.execute_batch(sql).unwrap();
    }
    conn.execute("INSERT INTO kv (key, value) VALUES ('old', x'01')", [])
        .unwrap();
    conn.pragma_update(None, "user_version", 18).unwrap();
    drop(conn);

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let w = watch(SessionId::new(), WatchCreator::Person);
    let id = w.id;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        create(&store, &w).await;
        apply(
            &store,
            tick(id, 1, vec![event(id, WatchEventKind::State, "state:a")]),
        )
        .await
        .unwrap();
    });
    store
        .read_blocking(move |c| {
            assert_eq!(
                c.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?,
                fleet_store::SCHEMA_VERSION
            );
            let old: u32 = c.query_row("SELECT count(*) FROM kv WHERE key = 'old'", [], |r| {
                r.get(0)
            })?;
            assert_eq!(old, 1);
            assert_eq!(watches::get(c, id)?.unwrap().generation, 1);
            assert_eq!(watches::events(c, id, 0, 10, false)?.len(), 1);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_tick_dedupes_by_key_and_is_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let root = SessionId::new();

    let mut first = tick(
        w.id,
        3,
        vec![event(w.id, WatchEventKind::Settled, "settled:a:1")],
    );
    first.trees.push(tree(root));
    assert_eq!(apply(&store, first).await.unwrap(), 2);

    // The same key again writes nothing for it; only the new key is logged.
    let again = tick(
        w.id,
        3,
        vec![
            event(w.id, WatchEventKind::Settled, "settled:a:1"),
            event(w.id, WatchEventKind::Stopped, "stop:b:2"),
        ],
    );
    assert_eq!(apply(&store, again).await.unwrap(), 1);
    let logged = events(&store, w.id, 0, false).await;
    assert_eq!(
        logged.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["settled:a:1", "stop:b:2"]
    );

    // A lower generation is refused, and neither its events nor its trees stay.
    let mut stale = tick(
        w.id,
        2,
        vec![event(w.id, WatchEventKind::Failed, "stop:c:3")],
    );
    stale.trees.push(tree(SessionId::new()));
    stale.dropped.push(root);
    assert!(matches!(
        apply(&store, stale).await,
        Err(StoreError::Refused(_))
    ));
    assert_eq!(events(&store, w.id, 0, false).await.len(), 2);
    let id = w.id;
    let stored = store.read(move |c| watches::trees(c, id)).await.unwrap();
    assert_eq!(stored.iter().map(|t| t.root).collect::<Vec<_>>(), [root]);
    assert_eq!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .unwrap()
            .generation,
        3
    );
}

#[tokio::test]
async fn claims_batch_states_restart_and_paging() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let keys: Vec<String> = (0..5).map(|i| format!("approval:s:{i}")).collect();
    let evs = keys
        .iter()
        .map(|k| event(w.id, WatchEventKind::Approval, k))
        .collect();
    apply(&store, tick(w.id, 1, evs)).await.unwrap();
    let all = events(&store, w.id, 0, false).await;
    let seqs: Vec<u64> = all.iter().map(|e| e.seq).collect();
    assert!(seqs.windows(2).all(|p| p[0] < p[1]));
    // after_seq paging.
    let rest = events(&store, w.id, seqs[1], false).await;
    assert_eq!(rest.iter().map(|e| e.seq).collect::<Vec<_>>(), seqs[2..]);

    // A claim takes exactly the unclaimed events up to its seq, in one write.
    let first = claim(&store, w.id, seqs[2], 20).await;
    let after = events(&store, w.id, 0, false).await;
    for e in &after {
        let want = (e.seq <= seqs[2]).then_some(first);
        assert_eq!(e.batch, want, "{e:?}");
    }
    assert_eq!(after[0].batch_state, Some(WatchBatchState::Sending));
    // A claim with a batch id already used fails and claims nothing.
    let dup = store
        .write(WriteCmd::ClaimWatchBatch {
            batch: first,
            watch: w.id,
            through_seq: u64::MAX,
            announces: Vec::new(),
            at: Timestamp(21),
        })
        .await;
    assert!(dup.is_err());
    assert_eq!(events(&store, w.id, 0, true).await.len(), 5);
    assert!(
        events(&store, w.id, seqs[2], false)
            .await
            .iter()
            .all(|e| e.batch.is_none())
    );

    // Illegal moves are refused; a stale `from` changes nothing.
    for (from, to) in [
        (WatchBatchState::Delivered, WatchBatchState::Pending),
        (WatchBatchState::Failed, WatchBatchState::Sending),
        (WatchBatchState::Cancelled, WatchBatchState::Pending),
        (WatchBatchState::Pending, WatchBatchState::Delivered),
    ] {
        assert!(matches!(
            mv(&store, first, from, to, 22).await,
            Err(StoreError::Refused(_))
        ));
    }
    assert_eq!(
        mv(
            &store,
            first,
            WatchBatchState::Pending,
            WatchBatchState::Sending,
            22
        )
        .await
        .unwrap(),
        0
    );
    // Proven not sent: back to pending, events still claimed.
    assert_eq!(
        mv(
            &store,
            first,
            WatchBatchState::Sending,
            WatchBatchState::Pending,
            23
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(events(&store, w.id, 0, false).await[0].batch, Some(first));

    // A second batch is sending when fleetd stops: at start it fails, and
    // its events stay claimed and leave the undelivered list.
    let second = claim(&store, w.id, u64::MAX, 30).await;
    store
        .write(WriteCmd::FailSendingWatchBatches { at: Timestamp(40) })
        .await
        .unwrap();
    let b = store
        .read(move |c| watches::batch(c, second))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (b.state, b.error),
        (
            WatchBatchState::Failed,
            Some(WatchBatchError::DaemonStopped)
        )
    );
    let b = store
        .read(move |c| watches::batch(c, first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.state, WatchBatchState::Pending);
    assert_eq!(events(&store, w.id, 0, true).await.len(), 3);
    let id = w.id;
    let missed = store
        .read(move |c| watches::unannounced(c, id))
        .await
        .unwrap();
    assert_eq!(
        (missed[0].batch, missed[0].first, missed[0].last),
        (second, seqs[3], seqs[4])
    );

    // The next notice names the failed range; delivering it announces it.
    mv(
        &store,
        first,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        50,
    )
    .await
    .unwrap();
    let pointer = WatchBatchId::new();
    store
        .write(WriteCmd::ClaimWatchBatch {
            batch: pointer,
            watch: w.id,
            through_seq: u64::MAX,
            announces: vec![second],
            at: Timestamp(50),
        })
        .await
        .unwrap();
    mv(
        &store,
        pointer,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        51,
    )
    .await
    .unwrap();
    assert_eq!(
        store
            .read(move |c| watches::unannounced(c, id))
            .await
            .unwrap(),
        []
    );
    let open = store
        .read(move |c| {
            watches::batches(
                c,
                &BatchFilter {
                    watch: Some(id),
                    states: vec![WatchBatchState::Sending],
                    ..BatchFilter::default()
                },
                10,
            )
        })
        .await
        .unwrap();
    assert_eq!(open.iter().map(|b| b.id).collect::<Vec<_>>(), [first]);
}

#[tokio::test]
async fn ending_moves_open_events_into_the_final_batch() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let evs = ["a", "b", "c"]
        .map(|k| event(w.id, WatchEventKind::Stopped, k))
        .to_vec();
    apply(&store, tick(w.id, 1, evs)).await.unwrap();
    let seqs: Vec<u64> = events(&store, w.id, 0, false)
        .await
        .iter()
        .map(|e| e.seq)
        .collect();
    let pending = claim(&store, w.id, seqs[0], 20).await;
    mv(
        &store,
        pending,
        WatchBatchState::Sending,
        WatchBatchState::Pending,
        21,
    )
    .await
    .unwrap();
    let sending = claim(&store, w.id, seqs[1], 22).await;

    let final_batch = end(&store, w.id, 30).await;
    // Ending twice is a no-op; a tick on an ended watch is refused.
    assert_eq!(
        store
            .write(WriteCmd::EndWatch {
                watch: w.id,
                reason: WatchEndReason::Cycle,
                at: Timestamp(31),
                final_batch: WatchBatchId::new(),
                line: "ENDED".into(),
            })
            .await
            .unwrap()
            .rows,
        0
    );
    assert!(matches!(
        apply(&store, tick(w.id, 9, Vec::new())).await,
        Err(StoreError::Refused(_))
    ));

    let logged = events(&store, w.id, 0, false).await;
    let batch_of: Vec<_> = logged.iter().map(|e| (e.key.as_str(), e.batch)).collect();
    assert_eq!(
        batch_of,
        [
            ("a", Some(final_batch)),
            ("b", Some(sending)),
            ("c", Some(final_batch)),
            ("store:ended", Some(final_batch)),
        ]
    );
    let id = w.id;
    let ended = store
        .read(move |c| watches::get(c, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.state,
        WatchState::Ended {
            reason: WatchEndReason::Removed,
            at: Timestamp(30)
        }
    );
    let b = store
        .read(move |c| watches::batch(c, pending))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.state, WatchBatchState::Cancelled);
    let b = store
        .read(move |c| watches::batch(c, final_batch))
        .await
        .unwrap()
        .unwrap();
    assert!(b.last && b.state == WatchBatchState::Pending);
}

#[tokio::test]
async fn prune_keeps_held_rows_and_drops_old_delivered_ones() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let evs = ["a", "b", "c", "d"]
        .map(|k| event(w.id, WatchEventKind::Approval, k))
        .to_vec();
    apply(&store, tick(w.id, 1, evs)).await.unwrap();
    let seqs: Vec<u64> = events(&store, w.id, 0, false)
        .await
        .iter()
        .map(|e| e.seq)
        .collect();
    // a: delivered at day 1; b: failed, never announced; c: pending; d: unclaimed.
    let delivered = claim(&store, w.id, seqs[0], DAY).await;
    mv(
        &store,
        delivered,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        DAY,
    )
    .await
    .unwrap();
    let failed = claim(&store, w.id, seqs[1], DAY).await;
    mv(
        &store,
        failed,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        DAY,
    )
    .await
    .unwrap();
    let pending = claim(&store, w.id, seqs[2], DAY).await;
    mv(
        &store,
        pending,
        WatchBatchState::Sending,
        WatchBatchState::Pending,
        DAY,
    )
    .await
    .unwrap();

    let prune = |now| WriteCmd::PruneWatches {
        now: Timestamp(now),
    };
    store.write(prune(7 * DAY)).await.unwrap();
    assert_eq!(
        events(&store, w.id, 0, false).await.len(),
        4,
        "not 7 days yet"
    );
    store.write(prune(30 * DAY)).await.unwrap();
    let left: Vec<String> = events(&store, w.id, 0, false)
        .await
        .into_iter()
        .map(|e| e.key)
        .collect();
    assert_eq!(left, ["b", "c", "d"]);
    assert!(
        store
            .read(move |c| watches::batch(c, delivered))
            .await
            .unwrap()
            .is_none()
    );

    // An ended watch stays while it holds rows, and goes once they are pruned.
    end(&store, w.id, 30 * DAY).await;
    store.write(prune(60 * DAY)).await.unwrap();
    let id = w.id;
    assert!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(events(&store, w.id, 0, false).await.len(), 4);
    // The triggers' row count equals the limited rows left.
    let (counted, real): (i64, i64) = store
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT n FROM watch_row_counts WHERE scope = x'00'), \
                 (SELECT count(*) FROM watch_events \
                  WHERE kind NOT IN ('state', 'overflow', 'ended'))",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(counted, real);
}

#[tokio::test]
async fn row_limits_count_overflow_and_spare_mandatory_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let limits = WatchRowLimits {
        total: 2,
        ..WatchRowLimits::default()
    };
    let mut t = tick(
        w.id,
        1,
        vec![
            event(w.id, WatchEventKind::State, "state:a"),
            event(w.id, WatchEventKind::Approval, "x1"),
            event(w.id, WatchEventKind::Approval, "x2"),
            event(w.id, WatchEventKind::Approval, "x3"),
            event(w.id, WatchEventKind::Approval, "x4"),
            event(w.id, WatchEventKind::State, "state:b"),
        ],
    );
    t.limits = limits;
    apply(&store, t).await.unwrap();
    // The daemon-wide cap is full: a new watch can still be created, gets
    // its STATE rows and its `ended` row, and counts what it cannot log.
    let other = watch(session().id, WatchCreator::Person);
    create(&store, &other).await;
    let mut t = tick(
        other.id,
        1,
        vec![
            event(other.id, WatchEventKind::State, "state:c"),
            event(other.id, WatchEventKind::Stopped, "y1"),
        ],
    );
    t.limits = limits;
    t.overflow = 2;
    apply(&store, t).await.unwrap();
    end(&store, other.id, 40).await;

    let lines = |evs: Vec<WatchEvent>| evs.into_iter().map(|e| e.line).collect::<Vec<_>>();
    assert_eq!(
        lines(events(&store, w.id, 0, false).await),
        [
            "state state:a",
            "approval x1",
            "approval x2",
            "state state:b",
            "2 events not logged (backlog full)"
        ]
    );
    assert_eq!(
        lines(events(&store, other.id, 0, false).await),
        [
            "state state:c",
            "3 events not logged (backlog full)",
            "ENDED"
        ]
    );
    // A known key past the limit is a duplicate, not an overflow; a new
    // overflow adds to the open overflow row.
    let mut t = tick(
        w.id,
        2,
        vec![
            event(w.id, WatchEventKind::Approval, "x1"),
            event(w.id, WatchEventKind::Approval, "x5"),
        ],
    );
    t.limits = limits;
    apply(&store, t).await.unwrap();
    let last = events(&store, w.id, 0, false).await.pop().unwrap();
    assert_eq!(last.line, "3 events not logged (backlog full)");

    // The per-watch undelivered limit applies the same way.
    let third = watch(session().id, WatchCreator::Person);
    create(&store, &third).await;
    let mut t = tick(
        third.id,
        1,
        (0..3)
            .map(|i| event(third.id, WatchEventKind::Stalled, &format!("s{i}")))
            .collect(),
    );
    t.limits = WatchRowLimits {
        undelivered_per_watch: 1,
        ..WatchRowLimits::default()
    };
    apply(&store, t).await.unwrap();
    assert_eq!(
        lines(events(&store, third.id, 0, false).await),
        ["stalled s0", "2 events not logged (backlog full)"]
    );
}

#[tokio::test]
async fn admission_limits_and_protected_ended_watches() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    // 255 ended watches that still hold an undelivered final batch.
    let mut cmds = Vec::new();
    for _ in 0..255 {
        let w = watch(watcher, WatchCreator::Person);
        cmds.push(WriteCmd::CreateWatch {
            watch: Box::new(w.clone()),
            members: 1,
        });
        cmds.push(WriteCmd::EndWatch {
            watch: w.id,
            reason: WatchEndReason::Removed,
            at: Timestamp(5),
            final_batch: WatchBatchId::new(),
            line: "ENDED".into(),
        });
    }
    store.write(WriteCmd::Batch(cmds)).await.unwrap();
    // Several active watches, then one more ended: 256 ended.
    let mut active = Vec::new();
    for _ in 0..3 {
        let w = watch(watcher, WatchCreator::Person);
        create(&store, &w).await;
        active.push(w);
    }
    let last_final = end(&store, active[0].id, 10).await;

    // Every ended watch holds rows: a new create is refused.
    let next = watch(watcher, WatchCreator::Person);
    let refused = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(next.clone()),
            members: 1,
        })
        .await;
    assert!(
        matches!(refused, Err(StoreError::Exhausted(_))),
        "{refused:?}"
    );

    // Once one final batch is delivered, that watch is pruned for room.
    mv(
        &store,
        last_final,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        11,
    )
    .await
    .unwrap();
    mv(
        &store,
        last_final,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        12,
    )
    .await
    .unwrap();
    // Delivered is not enough: its rows are kept for 7 days (README D5).
    let early = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(next.clone()),
            members: 1,
        })
        .await;
    assert!(matches!(early, Err(StoreError::Exhausted(_))), "{early:?}");
    let mut next = next;
    next.created_at = Timestamp(12 + 7 * DAY + 1);
    create(&store, &next).await;
    let gone = active[0].id;
    assert!(
        store
            .read(move |c| watches::get(c, gone))
            .await
            .unwrap()
            .is_none()
    );
    let filter = WatchFilter {
        watcher: Some(watcher),
        active: Some(true),
    };
    let listed = store
        .read(move |c| watches::list(c, &filter, &Page::first(100)))
        .await
        .unwrap();
    assert_eq!(listed.rows.len(), 3);

    // Membership and per-watcher caps.
    let big = watch(SessionId::new(), WatchCreator::Person);
    let too_big = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(big),
            members: 513,
        })
        .await;
    assert!(matches!(too_big, Err(StoreError::Exhausted(_))));
    let other = SessionId::new();
    let mut cmds = Vec::new();
    for _ in 0..64 {
        cmds.push(WriteCmd::CreateWatch {
            watch: Box::new(watch(other, WatchCreator::Person)),
            members: 1,
        });
    }
    store.write(WriteCmd::Batch(cmds)).await.unwrap();
    let past = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(other, WatchCreator::Person)),
            members: 1,
        })
        .await;
    assert!(matches!(past, Err(StoreError::Exhausted(_))));
}

#[tokio::test]
async fn a_claim_rolls_back_when_a_later_statement_fails() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    apply(
        &store,
        tick(w.id, 1, vec![event(w.id, WatchEventKind::Stopped, "boom")]),
    )
    .await
    .unwrap();
    // Fail the event update, which runs after the batch insert.
    rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER boom BEFORE UPDATE OF batch_id ON watch_events \
             WHEN NEW.key = 'boom' BEGIN SELECT RAISE(ABORT, 'boom'); END;",
        )
        .unwrap();
    let batch = WatchBatchId::new();
    let failed = store
        .write(WriteCmd::ClaimWatchBatch {
            batch,
            watch: w.id,
            through_seq: u64::MAX,
            announces: Vec::new(),
            at: Timestamp(20),
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(
        store.read(move |c| watches::batch(c, batch)).await.unwrap(),
        None
    );
    assert_eq!(events(&store, w.id, 0, false).await[0].batch, None);
}

#[tokio::test]
async fn a_watcher_lost_after_the_end_releases_the_watch() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    apply(
        &store,
        tick(w.id, 1, vec![event(w.id, WatchEventKind::Failed, "e1")]),
    )
    .await
    .unwrap();
    let b1 = claim(&store, w.id, u64::MAX, DAY).await;
    mv(
        &store,
        b1,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        DAY,
    )
    .await
    .unwrap();
    let last = end(&store, w.id, DAY).await;
    mv(
        &store,
        last,
        WatchBatchState::Pending,
        WatchBatchState::Cancelled,
        DAY,
    )
    .await
    .unwrap();
    let prune = |now| WriteCmd::PruneWatches {
        now: Timestamp(now),
    };
    // The unannounced failed range holds the watch while the watcher exists.
    store.write(prune(30 * DAY)).await.unwrap();
    let id = w.id;
    assert!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .is_some()
    );
    store
        .write(WriteCmd::MarkWatcherGone {
            watcher: w.watcher,
            at: Timestamp(30 * DAY),
        })
        .await
        .unwrap();
    store.write(prune(36 * DAY)).await.unwrap();
    assert!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .is_some()
    );
    store.write(prune(38 * DAY)).await.unwrap();
    assert!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.read(move |c| watches::batch(c, b1)).await.unwrap(),
        None
    );
    assert_eq!(events(&store, w.id, 0, false).await, []);
    // Its counter rows went with its last limited row.
    let counters: i64 = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM watch_row_counts", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(counters, 0);
}

#[tokio::test]
async fn moves_name_failed_ranges_and_join_the_final_batch() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let evs = ["a", "b", "c"]
        .map(|k| event(w.id, WatchEventKind::Approval, k))
        .to_vec();
    apply(&store, tick(w.id, 1, evs)).await.unwrap();
    let seqs: Vec<u64> = events(&store, w.id, 0, false)
        .await
        .iter()
        .map(|e| e.seq)
        .collect();
    // a fails; b waits pending (proven not sent) and then names a's range.
    let failed = claim(&store, w.id, seqs[0], 10).await;
    mv(
        &store,
        failed,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        11,
    )
    .await
    .unwrap();
    let pending = claim(&store, w.id, seqs[1], 12).await;
    mv(
        &store,
        pending,
        WatchBatchState::Sending,
        WatchBatchState::Pending,
        13,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::MoveWatchBatch {
            batch: pending,
            from: WatchBatchState::Pending,
            to: WatchBatchState::Sending,
            turn: None,
            error: None,
            announces: vec![failed],
            at: Timestamp(14),
        })
        .await
        .unwrap();
    mv(
        &store,
        pending,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        15,
    )
    .await
    .unwrap();
    let id = w.id;
    assert_eq!(
        store
            .read(move |c| watches::unannounced(c, id))
            .await
            .unwrap(),
        []
    );

    // c is sending when the watch ends, then proven not sent: it joins the
    // pending final batch and its own batch is cancelled.
    let sending = claim(&store, w.id, u64::MAX, 20).await;
    let last = end(&store, w.id, 21).await;
    mv(
        &store,
        sending,
        WatchBatchState::Sending,
        WatchBatchState::Pending,
        22,
    )
    .await
    .unwrap();
    let logged = events(&store, w.id, 0, false).await;
    assert_eq!(
        logged
            .iter()
            .map(|e| (e.key.as_str(), e.batch))
            .collect::<Vec<_>>(),
        [
            ("a", Some(failed)),
            ("b", Some(pending)),
            ("c", Some(last)),
            ("store:ended", Some(last)),
        ]
    );
    let b = store
        .read(move |c| watches::batch(c, sending))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.state, WatchBatchState::Cancelled);
}

#[tokio::test]
async fn overflow_rows_per_watch_are_capped_and_the_rest_waits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let overflow = |n| {
        let mut t = tick(w.id, 1, Vec::new());
        t.overflow = n;
        t
    };
    let state = || {
        store.read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT count(*) FROM watch_events WHERE kind = 'overflow'), \
                 (SELECT overflow_due FROM watches)",
                [],
                |r| Ok((r.get::<_, u32>(0)?, r.get::<_, i64>(1)?)),
            )?)
        })
    };
    // One overflow row per watch: once it is claimed, more overflow waits.
    apply(&store, overflow(1)).await.unwrap();
    let first = claim(&store, w.id, u64::MAX, 0).await;
    apply(&store, overflow(1)).await.unwrap();
    assert_eq!(state().await.unwrap(), (1, 1));
    // A tick without new overflow and without room keeps the count waiting.
    apply(&store, tick(w.id, 1, Vec::new())).await.unwrap();
    assert_eq!(state().await.unwrap(), (1, 1));
    // Prune frees the row and logs the waiting count in the same write.
    mv(
        &store,
        first,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        0,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(8 * DAY),
        })
        .await
        .unwrap();
    assert_eq!(state().await.unwrap(), (1, 0));
    let open_row = events(&store, w.id, 0, true).await.pop().unwrap();
    assert_eq!(
        (open_row.line.as_str(), open_row.batch),
        ("1 events not logged (backlog full)", None)
    );
    // Full again: the end puts the waiting count on the `ended` line, so the
    // watch keeps two mandatory rows at most.
    claim(&store, w.id, u64::MAX, 8 * DAY).await;
    apply(&store, overflow(2)).await.unwrap();
    assert_eq!(state().await.unwrap(), (1, 2));
    let last = end(&store, w.id, 8 * DAY).await;
    let ended = events(&store, w.id, 0, false).await.pop().unwrap();
    assert_eq!(
        (ended.line.as_str(), ended.batch),
        ("ENDED; 2 events not logged (backlog full)", Some(last))
    );
    assert_eq!(state().await.unwrap(), (1, 0));
}

#[tokio::test]
async fn an_emptied_ended_watch_is_kept_7_days_more() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let last = end(&store, w.id, DAY).await;
    mv(
        &store,
        last,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        DAY,
    )
    .await
    .unwrap();
    mv(
        &store,
        last,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        DAY,
    )
    .await
    .unwrap();
    let prune = |now| WriteCmd::PruneWatches {
        now: Timestamp(now),
    };
    let id = w.id;
    let exists = || store.read(move |c| watches::get(c, id));
    // Its rows are prunable from day 8; the row and the whole log stay 7
    // days more, so both go after day 15.
    store.write(prune(9 * DAY)).await.unwrap();
    assert_eq!(events(&store, w.id, 0, false).await.len(), 1);
    assert!(exists().await.unwrap().is_some(), "prunable, kept");
    store.write(prune(15 * DAY)).await.unwrap();
    assert!(exists().await.unwrap().is_some(), "not 7 days yet");
    store.write(prune(15 * DAY + 1)).await.unwrap();
    assert!(exists().await.unwrap().is_none());
    assert_eq!(events(&store, w.id, 0, false).await, []);

    // The clock runs from the rows, not from the first prune: a watch whose
    // first prune comes on day 30 goes at once.
    let late = watch(session().id, WatchCreator::Person);
    create(&store, &late).await;
    let last = end(&store, late.id, DAY).await;
    mv(
        &store,
        last,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        DAY,
    )
    .await
    .unwrap();
    mv(
        &store,
        last,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        DAY,
    )
    .await
    .unwrap();
    store.write(prune(30 * DAY)).await.unwrap();
    let late_id = late.id;
    assert!(
        store
            .read(move |c| watches::get(c, late_id))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_retry_names_only_what_it_names_now() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let evs = ["a", "b"]
        .map(|k| event(w.id, WatchEventKind::Approval, k))
        .to_vec();
    apply(&store, tick(w.id, 1, evs)).await.unwrap();
    let seqs: Vec<u64> = events(&store, w.id, 0, false)
        .await
        .iter()
        .map(|e| e.seq)
        .collect();
    let failed = claim(&store, w.id, seqs[0], 10).await;
    mv(
        &store,
        failed,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        11,
    )
    .await
    .unwrap();
    // The first attempt names the failed range, then is proven not sent.
    let retry = WatchBatchId::new();
    store
        .write(WriteCmd::ClaimWatchBatch {
            batch: retry,
            watch: w.id,
            through_seq: u64::MAX,
            announces: vec![failed],
            at: Timestamp(12),
        })
        .await
        .unwrap();
    mv(
        &store,
        retry,
        WatchBatchState::Sending,
        WatchBatchState::Pending,
        13,
    )
    .await
    .unwrap();
    // The retry names nothing; its delivery must not announce the range.
    mv(
        &store,
        retry,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        14,
    )
    .await
    .unwrap();
    mv(
        &store,
        retry,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        15,
    )
    .await
    .unwrap();
    let id = w.id;
    let missed = store
        .read(move |c| watches::unannounced(c, id))
        .await
        .unwrap();
    assert_eq!(missed.iter().map(|u| u.batch).collect::<Vec<_>>(), [failed]);
}

#[tokio::test]
async fn state_rows_of_ended_watches_hold_the_membership_caps() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let first = watch(watcher, WatchCreator::Person);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(first.clone()),
            members: 512,
        })
        .await
        .unwrap();
    let states = (0..512)
        .map(|i| event(first.id, WatchEventKind::State, &format!("state:{i}")))
        .collect();
    apply(&store, tick(first.id, 1, states)).await.unwrap();
    end(&store, first.id, 10).await;
    // 512 retained STATE rows + 512 new memberships fill the 1,024 cap.
    let second = watch(watcher, WatchCreator::Person);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(second),
            members: 512,
        })
        .await
        .unwrap();
    let third = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 1,
        })
        .await;
    assert!(matches!(third, Err(StoreError::Exhausted(_))), "{third:?}");
    // Once the first watch's rows are prunable, the create reclaims it.
    let first_final = store
        .read(move |c| {
            watches::batches(
                c,
                &BatchFilter {
                    watch: Some(first.id),
                    ..BatchFilter::default()
                },
                10,
            )
        })
        .await
        .unwrap()[0]
        .id;
    mv(
        &store,
        first_final,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        20,
    )
    .await
    .unwrap();
    mv(
        &store,
        first_final,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        20,
    )
    .await
    .unwrap();
    // A membership cap reclaims only what prune itself would delete: rows
    // prunable from day 7, the log kept 7 days more.
    let mut early = watch(watcher, WatchCreator::Person);
    early.created_at = Timestamp(21 + 7 * DAY);
    let refused = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(early),
            members: 1,
        })
        .await;
    assert!(
        matches!(refused, Err(StoreError::Exhausted(_))),
        "{refused:?}"
    );
    let mut later = watch(watcher, WatchCreator::Person);
    later.created_at = Timestamp(21 + 14 * DAY);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(later),
            members: 1,
        })
        .await
        .unwrap();
    let gone = first.id;
    assert!(
        store
            .read(move |c| watches::get(c, gone))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn dropped_roots_keep_their_state_rows_in_the_caps() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let first = watch(watcher, WatchCreator::Person);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(first.clone()),
            members: 512,
        })
        .await
        .unwrap();
    // 512 STATE rows, but the scope shrinks to one tree.
    let mut t = tick(
        first.id,
        1,
        (0..512)
            .map(|i| event(first.id, WatchEventKind::State, &format!("state:{i}")))
            .collect(),
    );
    t.trees.push(tree(SessionId::new()));
    apply(&store, t).await.unwrap();
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 512,
        })
        .await
        .unwrap();
    let past = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 1,
        })
        .await;
    assert!(matches!(past, Err(StoreError::Exhausted(_))), "{past:?}");
}

#[tokio::test]
async fn a_membership_reclaim_takes_only_a_watch_that_frees_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let ended = |members: u32, states: usize| {
        let store = &store;
        async move {
            let w = watch(watcher, WatchCreator::Person);
            store
                .write(WriteCmd::CreateWatch {
                    watch: Box::new(w.clone()),
                    members,
                })
                .await
                .unwrap();
            let rows = (0..states)
                .map(|i| event(w.id, WatchEventKind::State, &format!("state:{i}")))
                .collect();
            apply(store, tick(w.id, 1, rows)).await.unwrap();
            let last = end(store, w.id, DAY).await;
            mv(
                store,
                last,
                WatchBatchState::Pending,
                WatchBatchState::Sending,
                DAY,
            )
            .await
            .unwrap();
            mv(
                store,
                last,
                WatchBatchState::Sending,
                WatchBatchState::Delivered,
                DAY,
            )
            .await
            .unwrap();
            w.id
        }
    };
    // The older ended watch holds no STATE row; the newer one holds 512.
    let older = ended(1, 0).await;
    let newer = ended(512, 512).await;
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 512,
        })
        .await
        .unwrap();
    let mut next = watch(watcher, WatchCreator::Person);
    next.created_at = Timestamp(30 * DAY);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(next),
            members: 1,
        })
        .await
        .unwrap();
    let kept = store.read(move |c| watches::get(c, older)).await.unwrap();
    let gone = store.read(move |c| watches::get(c, newer)).await.unwrap();
    assert!(kept.is_some() && gone.is_none(), "{kept:?} {gone:?}");
}

#[tokio::test]
async fn empty_failed_batches_of_an_ended_watch_are_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    apply(
        &store,
        tick(w.id, 1, vec![event(w.id, WatchEventKind::Failed, "e1")]),
    )
    .await
    .unwrap();
    // A failed range holds the ended watch; a failed pointer-only notice
    // (no events) holds nothing.
    let held = claim(&store, w.id, u64::MAX, DAY).await;
    mv(
        &store,
        held,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        DAY,
    )
    .await
    .unwrap();
    end(&store, w.id, DAY).await;
    let empty = claim(&store, w.id, u64::MAX, DAY).await;
    mv(
        &store,
        empty,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        DAY,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(9 * DAY),
        })
        .await
        .unwrap();
    let get = |b| store.read(move |c| watches::batch(c, b));
    assert!(get(empty).await.unwrap().is_none());
    assert!(get(held).await.unwrap().is_some());
    assert_eq!(events(&store, w.id, 0, false).await.len(), 2);
}

#[tokio::test]
async fn a_key_stays_deduped_after_its_event_is_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let approval = || vec![event(w.id, WatchEventKind::Approval, "approval:s:r1")];
    apply(&store, tick(w.id, 1, approval())).await.unwrap();
    let b = claim(&store, w.id, u64::MAX, 0).await;
    mv(
        &store,
        b,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        0,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(8 * DAY),
        })
        .await
        .unwrap();
    assert_eq!(events(&store, w.id, 0, false).await, []);
    // The root left the scope and came back with the same pending request:
    // the key is known, so nothing is logged or sent again.
    assert_eq!(apply(&store, tick(w.id, 2, approval())).await.unwrap(), 0);
    assert_eq!(events(&store, w.id, 0, false).await, []);
}

#[tokio::test]
async fn a_tick_is_held_to_the_store_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let first = watch(watcher, WatchCreator::Person);
    create(&store, &first).await;
    // A 513th tree is refused, and the tick writes nothing.
    let mut t = tick(first.id, 1, Vec::new());
    t.trees = (0..513).map(|_| tree(SessionId::new())).collect();
    let refused = apply(&store, t).await;
    assert!(
        matches!(refused, Err(StoreError::Exhausted(_))),
        "{refused:?}"
    );
    let id = first.id;
    assert_eq!(
        store.read(move |c| watches::trees(c, id)).await.unwrap(),
        []
    );
    // STATE rows that would take the watcher past 1,024 are refused.
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 512,
        })
        .await
        .unwrap();
    let states = (0..513)
        .map(|i| event(first.id, WatchEventKind::State, &format!("state:{i}")))
        .collect();
    let refused = apply(&store, tick(first.id, 1, states)).await;
    assert!(
        matches!(refused, Err(StoreError::Exhausted(_))),
        "{refused:?}"
    );
    assert_eq!(events(&store, first.id, 0, false).await, []);
    // `overflow` and `ended` rows come only from the store.
    for kind in [WatchEventKind::Overflow, WatchEventKind::Ended] {
        let refused = apply(&store, tick(first.id, 1, vec![event(first.id, kind, "k")])).await;
        assert!(
            matches!(refused, Err(StoreError::Refused(_))),
            "{refused:?}"
        );
    }
}

#[tokio::test]
async fn admission_and_prune_agree_on_empty_failed_batches() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let old = watch(watcher, WatchCreator::Person);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(old.clone()),
            members: 512,
        })
        .await
        .unwrap();
    let states = (0..512)
        .map(|i| event(old.id, WatchEventKind::State, &format!("state:{i}")))
        .collect();
    apply(&store, tick(old.id, 1, states)).await.unwrap();
    // Final batch delivered on day 1; a pointer-only notice fails on day 7.
    let last = end(&store, old.id, DAY).await;
    mv(
        &store,
        last,
        WatchBatchState::Pending,
        WatchBatchState::Sending,
        DAY,
    )
    .await
    .unwrap();
    mv(
        &store,
        last,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        DAY,
    )
    .await
    .unwrap();
    let pointer = claim(&store, old.id, u64::MAX, 7 * DAY).await;
    mv(
        &store,
        pointer,
        WatchBatchState::Sending,
        WatchBatchState::Failed,
        7 * DAY,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(watch(watcher, WatchCreator::Person)),
            members: 512,
        })
        .await
        .unwrap();
    // Day 16, before any prune: prune would delete the empty batch (7 days)
    // and then the watch (14 days), so admission reclaims it too.
    let mut next = watch(watcher, WatchCreator::Person);
    next.created_at = Timestamp(16 * DAY);
    store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(next),
            members: 1,
        })
        .await
        .unwrap();
    let id = old.id;
    assert!(
        store
            .read(move |c| watches::get(c, id))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn session_created_watches_have_their_own_share() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let watcher = session().id;
    let w = watch(
        watcher,
        WatchCreator::Session {
            session: watcher,
            tree: vec![watcher],
            floor: fleet_core::model::PermissionMode::Ask,
            process: None,
        },
    );
    create(&store, &w).await;
    let mut t = tick(
        w.id,
        1,
        ["a", "b"]
            .map(|k| event(w.id, WatchEventKind::Approval, k))
            .to_vec(),
    );
    t.limits = WatchRowLimits {
        session_created: 1,
        ..WatchRowLimits::default()
    };
    apply(&store, t).await.unwrap();
    let lines: Vec<String> = events(&store, w.id, 0, false)
        .await
        .into_iter()
        .map(|e| e.line)
        .collect();
    assert_eq!(lines, ["approval a", "1 events not logged (backlog full)"]);
    let (session, watcher_rows): (i64, i64) = store
        .read(move |c| {
            Ok(c.query_row(
                "SELECT (SELECT n FROM watch_row_counts WHERE scope = x'01'), \
                 (SELECT n FROM watch_row_counts WHERE scope = ?1)",
                [watcher.as_bytes().as_slice()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!((session, watcher_rows), (1, 1));
}

#[tokio::test]
async fn a_revision_at_the_integer_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut w = watch(session().id, WatchCreator::Person);
    w.revision = i64::MAX as u64;
    let refused = store
        .write(WriteCmd::CreateWatch {
            watch: Box::new(w),
            members: 1,
        })
        .await;
    assert!(
        matches!(refused, Err(StoreError::Refused(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn the_key_limit_never_lets_an_old_key_back_in() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let limits = WatchRowLimits {
        keys_per_watch: 2,
        ..WatchRowLimits::default()
    };
    let approvals = |generation, keys: &[&str]| {
        let mut t = tick(
            w.id,
            generation,
            keys.iter()
                .map(|k| event(w.id, WatchEventKind::Approval, k))
                .collect(),
        );
        t.limits = limits;
        t
    };
    apply(&store, approvals(1, &["approval:s:r1", "approval:s:r2"]))
        .await
        .unwrap();
    let b = claim(&store, w.id, u64::MAX, 0).await;
    mv(
        &store,
        b,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        0,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(8 * DAY),
        })
        .await
        .unwrap();
    assert_eq!(events(&store, w.id, 0, false).await, []);
    // Past the limit: a new key counts as overflow, and the old pending
    // request that comes back is still known, so it is neither logged nor
    // counted.
    apply(&store, approvals(2, &["approval:s:r3", "approval:s:r1"]))
        .await
        .unwrap();
    let lines: Vec<String> = events(&store, w.id, 0, false)
        .await
        .into_iter()
        .map(|e| e.line)
        .collect();
    assert_eq!(lines, ["1 events not logged (backlog full)"]);
    let keys: i64 = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM watch_keys", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(keys, 2);
}

#[tokio::test]
async fn an_overflow_key_is_never_used_twice() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let overflow = || {
        let mut t = tick(w.id, 1, Vec::new());
        t.overflow = 1;
        t
    };
    apply(&store, overflow()).await.unwrap();
    let first = events(&store, w.id, 0, false).await.pop().unwrap().key;
    let b = claim(&store, w.id, u64::MAX, 0).await;
    mv(
        &store,
        b,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        0,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(8 * DAY),
        })
        .await
        .unwrap();
    assert_eq!(events(&store, w.id, 0, false).await, []);
    apply(&store, overflow()).await.unwrap();
    let second = events(&store, w.id, 0, false).await.pop().unwrap().key;
    assert_ne!(first, second);
}

#[tokio::test]
async fn pruned_state_rows_do_not_use_the_key_limit() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let limits = WatchRowLimits {
        keys_per_watch: 1,
        ..WatchRowLimits::default()
    };
    apply(
        &store,
        tick(w.id, 1, vec![event(w.id, WatchEventKind::State, "state:a")]),
    )
    .await
    .unwrap();
    let b = claim(&store, w.id, u64::MAX, 0).await;
    mv(
        &store,
        b,
        WatchBatchState::Sending,
        WatchBatchState::Delivered,
        0,
    )
    .await
    .unwrap();
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(8 * DAY),
        })
        .await
        .unwrap();
    // The STATE row is pruned; its key stays (the replayed STATE is skipped)
    // but does not use the one slot (the approval takes it).
    let mut t = tick(
        w.id,
        2,
        vec![
            event(w.id, WatchEventKind::State, "state:a"),
            event(w.id, WatchEventKind::Approval, "approval:s:r1"),
        ],
    );
    t.limits = limits;
    apply(&store, t).await.unwrap();
    let lines: Vec<String> = events(&store, w.id, 0, false)
        .await
        .into_iter()
        .map(|e| e.line)
        .collect();
    assert_eq!(lines, ["approval approval:s:r1"]);
}

#[tokio::test]
async fn a_tick_key_cannot_take_a_store_row_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    let limits = WatchRowLimits {
        keys_per_watch: 2,
        ..WatchRowLimits::default()
    };
    // One limited key and an open overflow row; one slot is free.
    let mut t = tick(w.id, 1, vec![event(w.id, WatchEventKind::Approval, "a")]);
    t.limits = limits;
    t.overflow = 1;
    apply(&store, t).await.unwrap();
    // A key that looks like an overflow row's takes the free slot as an
    // ordinary event; the next one overflows, so the limit holds.
    let mut t = tick(
        w.id,
        2,
        ["overflow:1", "b"]
            .map(|k| event(w.id, WatchEventKind::Approval, k))
            .to_vec(),
    );
    t.limits = limits;
    apply(&store, t).await.unwrap();
    let lines: Vec<String> = events(&store, w.id, 0, false)
        .await
        .into_iter()
        .map(|e| e.line)
        .collect();
    assert_eq!(
        lines,
        [
            "approval a",
            "2 events not logged (backlog full)",
            "approval overflow:1"
        ]
    );
    let keys: i64 = store
        .read(|c| Ok(c.query_row("SELECT keys FROM watches", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(keys, 2);
    // The store's own key space is closed to ticks.
    let refused = apply(
        &store,
        tick(
            w.id,
            2,
            vec![event(w.id, WatchEventKind::Stopped, "store:x")],
        ),
    )
    .await;
    assert!(
        matches!(refused, Err(StoreError::Refused(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn prune_never_trims_keys_past_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let w = watch(session().id, WatchCreator::Person);
    create(&store, &w).await;
    // More keys than MAX_KEYS_PER_WATCH, none with a live event.
    let over = i64::from(fleet_core::watch::MAX_KEYS_PER_WATCH) + 1;
    let mut conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let tx = conn.transaction().unwrap();
    tx.execute(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?2) \
         INSERT INTO watch_keys (watch_id, key, limited) SELECT ?1, 'k' || i, 1 FROM n",
        rusqlite::params![w.id.as_bytes().as_slice(), over],
    )
    .unwrap();
    tx.commit().unwrap();
    drop(conn);
    store
        .write(WriteCmd::PruneWatches {
            now: Timestamp(30 * DAY),
        })
        .await
        .unwrap();
    let kept: i64 = store
        .read(|c| Ok(c.query_row("SELECT count(*) FROM watch_keys", [], |r| r.get(0))?))
        .await
        .unwrap();
    assert_eq!(kept, over);
}
