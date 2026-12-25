//! Migration 0002 (tabs), tab-ordered session listing, the descendant walk,
//! and item payload encoding as seen through the store.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::event::{Item, ToolStatus};
use fleet_core::model::{Session, SessionState};
use fleet_core::{ItemId, SessionId, WorktreeId};
use fleet_store::{Cursor, Page, SessionFilter, Store, StoreConfig, WriteCmd, items, sessions};

fn tab(worktree: WorktreeId, order: i64, title: &str) -> Session {
    Session {
        worktree_id: Some(worktree),
        tab_order: order,
        title: title.into(),
        ..session()
    }
}

fn tabs_filter(worktree: WorktreeId) -> SessionFilter {
    SessionFilter {
        worktree: Some(worktree),
        top_level: true,
        ..SessionFilter::default()
    }
}

async fn put(store: &Store, session: &Session) {
    store
        .write(WriteCmd::UpsertSession(session.clone()))
        .await
        .unwrap();
}

async fn list(store: &Store, filter: SessionFilter, page: Page) -> fleet_store::Paged<Session> {
    store
        .read(move |c| sessions::list(c, &filter, &page))
        .await
        .unwrap()
}

#[test]
fn migration_0002_backfills_tab_order_from_created_at_and_keeps_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let wt = WorktreeId::new();
    let old = Session {
        worktree_id: Some(wt),
        created_at: fleet_core::Timestamp(1_700_000_123_456),
        ..session()
    };
    {
        // A v1 database: the original schema and a session row whose JSON
        // predates `tab_order`/`hidden`.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(include_str!("../../src/migrations/0001_init.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 1).unwrap();
        let mut json = serde_json::to_value(&old).unwrap();
        let object = json.as_object_mut().unwrap();
        object.remove("tab_order");
        object.remove("hidden");
        object.remove("speed");
        object.remove("disable_native_subagents");
        object.remove("select");
        conn.execute(
            "INSERT INTO sessions (id, parent_id, root_id, project_id, worktree_id, harness, state, \
             data, created_at, last_active_at) VALUES (?1, NULL, ?1, NULL, ?2, 'fake', 'idle', ?3, ?4, ?4)",
            rusqlite::params![
                old.id.as_bytes().as_slice(),
                wt.as_bytes().as_slice(),
                json.to_string(),
                old.created_at.as_millis()
            ],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v1")
            .exists()
    );
    let (column, hidden, version): (i64, i64, u32) = store
        .read_blocking(|c| {
            Ok((
                c.query_row("SELECT tab_order FROM sessions", [], |r| r.get(0))?,
                c.query_row("SELECT hidden FROM sessions", [], |r| r.get(0))?,
                c.pragma_query_value(None, "user_version", |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(column, 1_700_000_123_456);
    assert_eq!(hidden, 0);
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
    // The entity JSON carries the backfilled order too.
    let id = old.id;
    let got = store
        .read_blocking(|c| sessions::get(c, id))
        .unwrap()
        .unwrap();
    assert_eq!(got.tab_order, 1_700_000_123_456);
    assert!(!got.hidden);
    assert_eq!(got.speed, fleet_core::SessionSpeed::Normal);
    assert!(got.select.is_none());
    assert_eq!(got.title, old.title);
}

#[tokio::test]
async fn tabs_list_in_tab_order_and_page_by_keyset() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let wt = WorktreeId::new();
    // Stored out of order; ties on tab_order break by id.
    let orders = [5, 1, 3, 3, 2, 4, 0];
    let mut all = Vec::new();
    for (i, order) in orders.into_iter().enumerate() {
        let s = tab(wt, order, &format!("tab-{i}"));
        put(&store, &s).await;
        all.push(s);
    }
    // Another worktree and a child session must not show up.
    put(&store, &tab(WorktreeId::new(), 0, "elsewhere")).await;
    let parent = all[0].id;
    put(
        &store,
        &Session {
            parent: Some(parent),
            root: parent,
            depth: 1,
            ..tab(wt, -1, "child")
        },
    )
    .await;

    let mut expected = all.clone();
    expected.sort_by_key(|s| (s.tab_order, s.id));
    let expected_ids: Vec<_> = expected.iter().map(|s| s.id).collect();

    let whole = list(&store, tabs_filter(wt), Page::first(100)).await;
    assert_eq!(
        whole.rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        expected_ids
    );
    assert!(whole.next.is_none());

    // Page two at a time: no row repeated or skipped.
    let mut seen = Vec::new();
    let mut page = Page::first(2);
    loop {
        let got = list(&store, tabs_filter(wt), page.clone()).await;
        seen.extend(got.rows.iter().map(|s| s.id));
        match got.next {
            Some(cursor) => page = Page::after(cursor, 2),
            None => break,
        }
    }
    assert_eq!(seen, expected_ids);
}

#[tokio::test]
async fn hidden_sessions_are_excluded_unless_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let wt = WorktreeId::new();
    let shown = tab(wt, 1, "shown");
    let closed = Session {
        hidden: true,
        ..tab(wt, 0, "closed")
    };
    put(&store, &shown).await;
    put(&store, &closed).await;

    let tabs = list(&store, tabs_filter(wt), Page::first(10)).await;
    assert_eq!(tabs.rows.len(), 1);
    assert_eq!(tabs.rows[0].id, shown.id);

    let with_hidden = SessionFilter {
        include_hidden: true,
        ..tabs_filter(wt)
    };
    let tabs = list(&store, with_hidden, Page::first(10)).await;
    assert_eq!(
        tabs.rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        vec![closed.id, shown.id]
    );

    // The default (non-tab) listing hides them too, in id order.
    let plain = SessionFilter {
        worktree: Some(wt),
        ..SessionFilter::default()
    };
    let rows = list(&store, plain, Page::first(10)).await;
    assert_eq!(rows.rows.len(), 1);

    // The flag round-trips through the entity JSON and the column.
    let id = closed.id;
    let got = store.read(move |c| sessions::get(c, id)).await.unwrap();
    assert!(got.unwrap().hidden);
}

#[tokio::test]
async fn upserting_a_tab_change_moves_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let wt = WorktreeId::new();
    let a = tab(wt, 1, "a");
    let mut b = tab(wt, 2, "b");
    put(&store, &a).await;
    put(&store, &b).await;
    b.tab_order = 0;
    put(&store, &b).await;
    let rows = list(&store, tabs_filter(wt), Page::first(10)).await;
    assert_eq!(
        rows.rows
            .iter()
            .map(|s| s.title.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
}

#[tokio::test]
async fn tab_listing_uses_the_tabs_index_without_a_sort() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let wt = WorktreeId::new();
    for i in 0..5 {
        put(&store, &tab(wt, i, "t")).await;
    }
    let plan: Vec<String> = store
        .read_blocking(|c| {
            let mut stmt = c.prepare(
                "EXPLAIN QUERY PLAN SELECT data FROM sessions WHERE (tab_order, id) > (?1, ?2) \
                 AND worktree_id = ?3 AND parent_id IS NULL AND hidden = 0 \
                 ORDER BY tab_order, id LIMIT 101",
            )?;
            let rows = stmt.query_map(
                rusqlite::params![0i64, [0u8; 16].as_slice(), wt.as_bytes().as_slice()],
                |r| r.get::<_, String>(3),
            )?;
            Ok(rows.map(Result::unwrap).collect())
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(plan.contains("sessions_tabs"), "{plan}");
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

#[tokio::test]
async fn hidden_inclusive_tab_listing_uses_its_own_index_without_a_sort() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let wt = WorktreeId::new();
    for i in 0..5 {
        put(
            &store,
            &Session {
                hidden: i % 2 == 0,
                ..tab(wt, i, "t")
            },
        )
        .await;
    }
    let plan: Vec<String> = store
        .read_blocking(|c| {
            // The exact shape `sessions::list` builds for
            // `top_level + worktree + include_hidden`.
            let mut stmt = c.prepare(
                "EXPLAIN QUERY PLAN SELECT data FROM sessions WHERE (tab_order, id) > (?1, ?2) \
                 AND worktree_id = ?3 AND parent_id IS NULL \
                 ORDER BY tab_order, id LIMIT 101",
            )?;
            let rows = stmt.query_map(
                rusqlite::params![0i64, [0u8; 16].as_slice(), wt.as_bytes().as_slice()],
                |r| r.get::<_, String>(3),
            )?;
            Ok(rows.map(Result::unwrap).collect())
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(plan.contains("sessions_tabs_all"), "{plan}");
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    // And the listing itself returns the hidden tabs, in order.
    let all = list(
        &store,
        SessionFilter {
            include_hidden: true,
            ..tabs_filter(wt)
        },
        Page::first(10),
    )
    .await;
    assert_eq!(all.rows.len(), 5);
    assert!(
        all.rows
            .windows(2)
            .all(|w| w[0].tab_order <= w[1].tab_order)
    );
}

#[tokio::test]
async fn descendants_walk_the_whole_subtree_breadth_first() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = session();
    put(&store, &root).await;
    // root -> 3 children -> 2 grandchildren each -> 1 great-grandchild under
    // the first of each.
    let mut expected = Vec::new();
    let mut unrelated_parent = session();
    unrelated_parent.title = "other tree".into();
    put(&store, &unrelated_parent).await;
    for _ in 0..3 {
        let child = Session {
            parent: Some(root.id),
            root: root.id,
            depth: 1,
            ..session()
        };
        put(&store, &child).await;
        expected.push((child.id, 1));
        for g in 0..2 {
            let grand = Session {
                parent: Some(child.id),
                root: root.id,
                depth: 2,
                state: SessionState::Stopped,
                ..session()
            };
            put(&store, &grand).await;
            expected.push((grand.id, 2));
            if g == 0 {
                let leaf = Session {
                    parent: Some(grand.id),
                    root: root.id,
                    depth: 3,
                    ..session()
                };
                put(&store, &leaf).await;
                expected.push((leaf.id, 3));
            }
        }
    }
    let rid = root.id;
    let (nodes, truncated) = store
        .read(move |c| sessions::descendants(c, rid, 1000))
        .await
        .unwrap();
    assert!(!truncated);
    let mut got: Vec<(SessionId, u32)> = nodes.iter().map(|n| (n.id, n.depth)).collect();
    let mut want = expected.clone();
    got.sort();
    want.sort();
    assert_eq!(got, want);
    // Breadth first: depths never decrease.
    assert!(nodes.windows(2).all(|w| w[0].depth <= w[1].depth));
    assert!(nodes.iter().any(|n| n.state.is_final()));

    let (some, truncated) = store
        .read(move |c| sessions::descendants(c, rid, 4))
        .await
        .unwrap();
    assert!(truncated);
    assert_eq!(some.len(), 4);

    let (none, truncated) = store
        .read(move |c| sessions::descendants(c, SessionId::new(), 10))
        .await
        .unwrap();
    assert!(none.is_empty() && !truncated);
}

// ---- item payloads -----------------------------------------------------------

#[tokio::test]
async fn large_items_are_compressed_at_rest_and_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    let big = message_item(&"streaming output line\n".repeat(4_000));
    let small = message_item("hi");
    for item in [&big, &small] {
        store
            .write(WriteCmd::UpsertItem {
                session: s.id,
                item: item.clone(),
            })
            .await
            .unwrap();
    }
    let raw: Vec<(Vec<u8>, ItemId)> = store
        .read_blocking(|c| {
            let mut stmt = c.prepare("SELECT data, item_id FROM items")?;
            let rows = stmt.query_map([], |r| {
                let id: Vec<u8> = r.get(1)?;
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    ItemId::from_uuid(uuid::Uuid::from_slice(&id).unwrap()),
                ))
            })?;
            Ok(rows.map(Result::unwrap).collect())
        })
        .unwrap();
    for (data, id) in &raw {
        if *id == big.id {
            assert_eq!(data[0], fleet_store::codec::TAG_ZSTD);
            assert!(data.len() < 2_000, "{} bytes", data.len());
        } else {
            assert_eq!(data[0], fleet_store::codec::TAG_MSGPACK);
        }
    }
    let sid = s.id;
    let page = store
        .read(move |c| items::page(c, sid, &Page::first(10)))
        .await
        .unwrap();
    assert_eq!(
        page.rows[0].item,
        Item {
            order: Some(1),
            created_at: page.rows[0].item.created_at,
            ..big
        }
    );
    assert_eq!(
        page.rows[1].item,
        Item {
            order: Some(2),
            created_at: page.rows[1].item.created_at,
            ..small
        }
    );
    assert!(page.rows.iter().all(|row| row.item.created_at.is_some()));
}

#[tokio::test]
async fn legacy_untagged_rows_in_the_table_still_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    let item = tool_item(ToolStatus::Completed);
    let mut bare = Vec::new();
    rmp_serde::encode::write_named(&mut bare, &item).unwrap();
    {
        // Written the way schema v1 builds did: no tag byte.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO items (session_id, item_id, seq, turn_id, data, updated_at) \
             VALUES (?1, ?2, 1, NULL, ?3, 0)",
            rusqlite::params![
                s.id.as_bytes().as_slice(),
                item.id.as_bytes().as_slice(),
                bare
            ],
        )
        .unwrap();
    }
    let newer = message_item("after the legacy row");
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: newer.clone(),
        })
        .await
        .unwrap();
    let (sid, iid) = (s.id, item.id);
    let got = store.read(move |c| items::get(c, sid, iid)).await.unwrap();
    assert_eq!(
        got.unwrap().item,
        Item {
            order: Some(1),
            ..item
        }
    );
    let rows = store
        .read(move |c| items::page(c, sid, &Page::first(10)))
        .await
        .unwrap();
    assert_eq!(rows.rows.len(), 2);
    // The schema v1 row has no known time; the row written now has one.
    assert_eq!(rows.rows[0].item.created_at, None);
    assert!(rows.rows[1].item.created_at.is_some());
    assert_eq!(
        rows.rows[1].item,
        Item {
            order: Some(2),
            created_at: rows.rows[1].item.created_at,
            ..newer
        }
    );
}

// ---- bounded walk (harness handoff context) -----------------------------------

/// `items::walk` reads only the `seq` range asked for, in the order asked
/// for, and never fetches or decodes a rejected row. The planted rows are
/// unreadable: one has a TEXT body of 700 two-byte characters (fetching it
/// fails on its type, so a walk that passes it never ran the body query; its
/// 1,400 bytes are over a 1,024-byte cap that its 700 characters are not, so
/// it is rejected only when the size is counted in bytes), one has a zstd
/// header that claims 5,000 decoded bytes over junk (decoding it fails).
#[tokio::test]
async fn walk_never_fetches_or_decodes_rejected_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    for i in 0..10 {
        store
            .write(WriteCmd::UpsertItem {
                session: s.id,
                item: message_item(&format!("m{i}")),
            })
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    let sid = s.id;
    let limits = |budget, max_stored, max_decoded, max_rows| items::WalkLimits {
        budget,
        max_stored,
        max_decoded,
        max_rows,
    };
    let walked = |range: (u64, u64), newest_first: bool, limits: items::WalkLimits| {
        let store = store.clone();
        async move {
            store
                .read(move |c| {
                    let mut seen: Vec<(u64, bool)> = Vec::new();
                    let before = match range.1 {
                        u64::MAX => items::Pos::END,
                        seq => items::Pos::item(seq),
                    };
                    let whole = items::walk(
                        c,
                        sid,
                        (range.0, before),
                        newest_first,
                        limits,
                        |pos, row| {
                            seen.push((
                                pos.seq,
                                matches!(row, items::Row::Item { item: Some(_), .. }),
                            ));
                            true
                        },
                    )?;
                    Ok((whole, seen))
                })
                .await
        }
    };
    let open_limits = limits(u64::MAX, u64::MAX, u64::MAX, u64::MAX);
    let (whole, all) = walked((0, u64::MAX), true, open_limits).await.unwrap();
    assert!(whole);
    let seqs: Vec<u64> = all.iter().map(|(seq, _)| *seq).collect();
    assert_eq!(seqs.len(), 10);
    assert!(
        seqs.windows(2).all(|w| w[0] > w[1]),
        "newest first: {seqs:?}"
    );
    // Exclusive bounds, oldest first: only the rows strictly inside.
    let (_, inside) = walked((seqs[7], seqs[2]), false, open_limits)
        .await
        .unwrap();
    let got: Vec<u64> = inside.iter().map(|(seq, _)| *seq).collect();
    assert_eq!(got, seqs[3..7].iter().rev().copied().collect::<Vec<_>>());
    // The row limit stops the walk before the next row.
    let (whole, two) = walked((0, u64::MAX), true, limits(u64::MAX, u64::MAX, u64::MAX, 2))
        .await
        .unwrap();
    assert!(!whole && two.len() == 2);

    let (claims, text) = (seqs[1], seqs[2]);
    let newest_size: u64 = {
        let conn = rusqlite::Connection::open(dir.path().join("fleet.db")).unwrap();
        let at = |seq: u64| i64::try_from(seq).unwrap();
        conn.execute(
            "UPDATE items SET data = X'0288130000FF' WHERE session_id = ?1 AND seq = ?2",
            rusqlite::params![sid.as_bytes().to_vec(), at(claims)],
        )
        .unwrap();
        conn.execute(
            "UPDATE items SET data = replace(hex(zeroblob(700)), '00', 'é') \
             WHERE session_id = ?1 AND seq = ?2",
            rusqlite::params![sid.as_bytes().to_vec(), at(text)],
        )
        .unwrap();
        let size: i64 = conn
            .query_row(
                "SELECT length(data) FROM items WHERE session_id = ?1 AND seq = ?2",
                rusqlite::params![sid.as_bytes().to_vec(), at(seqs[0])],
                |r| r.get(0),
            )
            .unwrap();
        u64::try_from(size).unwrap()
    };
    // Unlimited, the walk fails on them: they are really unreadable.
    assert!(walked((0, u64::MAX), true, open_limits).await.is_err());
    // Under per-row caps both pass as `None`: the TEXT row is never fetched,
    // the claiming row is fetched for its header but never decoded.
    let (whole, capped) = walked((0, u64::MAX), true, limits(u64::MAX, 1024, 1024, u64::MAX))
        .await
        .unwrap();
    assert!(whole);
    let skipped: Vec<u64> = capped.iter().filter(|(_, d)| !d).map(|(s, _)| *s).collect();
    assert_eq!(skipped, [claims, text]);
    // Rejected only by the remaining budget of decoded bytes: its stored
    // size fits, its 5,000 decoded bytes do not, so the walk stops there
    // without decoding it (and never reaches the TEXT row).
    let (whole, short) = walked(
        (0, u64::MAX),
        true,
        limits(newest_size + 100, u64::MAX, u64::MAX, u64::MAX),
    )
    .await
    .unwrap();
    assert!(!whole);
    assert_eq!(short, [(seqs[0], true)]);
}

/// Fleet's send records (`turn_inputs`) merge into the walk in place: after
/// the item they were sent after, in the order they were sent, under the
/// same row limit and per-row caps as items. A fork copies only the records
/// of the turns it inherits, at its items' offset; deleting the session
/// deletes them.
#[tokio::test]
async fn walk_merges_send_records_and_forks_copy_inherited_ones() {
    use fleet_core::handoff::{InputOrigin, SentInput, SentKind, SentPart};
    use fleet_core::{TurnId, event::TurnOutcome};

    fn unlimited() -> items::WalkLimits {
        items::WalkLimits {
            budget: u64::MAX,
            max_stored: u64::MAX,
            max_decoded: u64::MAX,
            max_rows: u64::MAX,
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    let (ended, open_turn) = (TurnId::new(), TurnId::new());
    for (turn, end) in [(ended, Some(2)), (open_turn, None)] {
        store
            .write(WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                session: s.id,
                turn,
                started_at: fleet_core::Timestamp(1),
                ended_at: end.map(fleet_core::Timestamp),
                outcome: end.map(|_| TurnOutcome::Completed),
                token_usage: None,
                native_end: None,
            }))
            .await
            .unwrap();
    }
    for i in 0..3 {
        store
            .write(WriteCmd::UpsertItem {
                session: s.id,
                item: Item {
                    turn: Some(ended),
                    ..message_item(&format!("m{i}"))
                },
            })
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    let sid = s.id;
    let seqs: Vec<u64> = store
        .read(move |c| {
            let mut v = Vec::new();
            items::walk(c, sid, (0, items::Pos::END), false, unlimited(), |p, _| {
                v.push(p.seq);
                true
            })?;
            Ok(v)
        })
        .await
        .unwrap();
    let echoes: Vec<ItemId> = (0..4).map(|_| ItemId::new()).collect();
    let record = |turn, echo, text: &str| SentInput {
        turn,
        echo,
        parts: vec![SentPart {
            origin: InputOrigin::Person,
            kind: SentKind::Text,
            text: Some(text.into()),
        }],
        source: None,
    };
    // Two sends after the first item (a start and a steer), one after the
    // last item, one in the open turn.
    for (echo, (after, n, turn, text)) in [
        (seqs[0], 0, ended, "first"),
        (seqs[0], 1, ended, "steer"),
        (seqs[2], 0, ended, "last"),
        (seqs[2], 1, open_turn, "open"),
    ]
    .into_iter()
    .enumerate()
    {
        store
            .write(WriteCmd::RecordInput {
                session: sid,
                after_seq: after,
                n,
                input: record(turn, echoes[echo], text),
            })
            .await
            .unwrap();
    }
    // One record per echo: a repeated write keeps the first.
    store
        .write(WriteCmd::RecordInput {
            session: sid,
            after_seq: seqs[2],
            n: 9,
            input: record(ended, echoes[0], "S-DUPLICATE"),
        })
        .await
        .unwrap();
    store.flush().await.unwrap();
    let walked = |session, range: (u64, items::Pos), newest_first, limits| {
        let store = store.clone();
        async move {
            store
                .read(move |c| {
                    let mut seen: Vec<String> = Vec::new();
                    let whole = items::walk(c, session, range, newest_first, limits, |_, row| {
                        seen.push(match row {
                            items::Row::Item {
                                item: Some(item), ..
                            } => {
                                format!("item {}", item.order.unwrap_or_default())
                            }
                            items::Row::Item { item: None, .. } => "item -".into(),
                            items::Row::Input { input: Some(i), .. } => {
                                i.parts[0].text.clone().unwrap_or_default()
                            }
                            items::Row::Input { input: None, .. } => "input -".into(),
                        });
                        true
                    })?;
                    Ok((whole, seen))
                })
                .await
                .unwrap()
        }
    };
    let item = |n: usize| format!("item {}", seqs[n]);
    let (whole, all) = walked(sid, (0, items::Pos::END), false, unlimited()).await;
    assert!(whole);
    assert_eq!(
        all,
        [
            item(0),
            "first".into(),
            "steer".into(),
            item(1),
            item(2),
            "last".into(),
            "open".into()
        ]
    );
    let (_, back) = walked(sid, (0, items::Pos::END), true, unlimited()).await;
    assert_eq!(back, all.iter().rev().cloned().collect::<Vec<_>>());
    // A return's range: records placed after the cutoff item are inside it;
    // `before` is exclusive at a record's place.
    let (_, cut) = walked(
        sid,
        (
            seqs[0],
            items::Pos {
                seq: seqs[2],
                input: Some(1),
            },
        ),
        false,
        unlimited(),
    )
    .await;
    assert_eq!(
        cut,
        [
            "first".to_owned(),
            "steer".into(),
            item(1),
            item(2),
            "last".into()
        ]
    );
    // One row limit for both tables.
    let (whole, two) = walked(
        sid,
        (0, items::Pos::END),
        false,
        items::WalkLimits {
            max_rows: 2,
            ..unlimited()
        },
    )
    .await;
    assert!(!whole);
    assert_eq!(two, [item(0), "first".into()]);
    // The per-row cap applies to records too: over it, never decoded.
    let (_, capped) = walked(
        sid,
        (0, items::Pos::END),
        false,
        items::WalkLimits {
            max_stored: 1,
            ..unlimited()
        },
    )
    .await;
    assert_eq!(capped.iter().filter(|r| *r == "input -").count(), 4);

    let recorded = |session, echo| {
        let store = store.clone();
        async move {
            store
                .read(move |c| items::input_recorded(c, session, echo))
                .await
                .unwrap()
        }
    };
    assert!(recorded(sid, echoes[0]).await && recorded(sid, echoes[3]).await);
    assert!(!recorded(sid, ItemId::new()).await);
    let fork = session();
    let fork_id = fork.id;
    let life_operation = uuid::Uuid::now_v7();
    store
        .write(WriteCmd::ReserveFork {
            child: fork.id,
            source: sid,
            endpoint: None,
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::StageForkLife(fork_id, life_operation))
        .await
        .unwrap();
    let incarnation = store
        .read(move |conn| {
            fleet_store::forks::provisional_incarnation(conn, fork_id, life_operation)
        })
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .write(WriteCmd::UpsertSession(fork.clone()))
            .await
            .is_err()
    );
    let (later_turn, later_echo) = (TurnId::new(), ItemId::new());
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                session: sid,
                turn: later_turn,
                started_at: fleet_core::Timestamp(0),
                ended_at: Some(fleet_core::Timestamp(1)),
                outcome: Some(TurnOutcome::Completed),
                token_usage: None,
                native_end: None,
            }),
            WriteCmd::RecordInput {
                session: sid,
                after_seq: seqs[2],
                n: 2,
                input: record(later_turn, later_echo, "after the copy point"),
            },
        ]))
        .await
        .unwrap();
    assert!(recorded(sid, later_echo).await);
    let copy = store
        .prepare_transcript_copy(sid, fork.id, Some(ended), None)
        .await
        .unwrap();
    store
        .write(WriteCmd::Batch(vec![
            copy,
            WriteCmd::RecordForkCommit(fork.id),
        ]))
        .await
        .unwrap();
    assert!(!recorded(fork.id, echoes[0]).await, "the copy is private");
    let late_echo = ItemId::new();
    store
        .write(WriteCmd::RecordInput {
            session: sid,
            after_seq: seqs[2],
            n: 10,
            input: record(ended, late_echo, "after staging the copy"),
        })
        .await
        .unwrap();
    let publish = |operation| WriteCmd::PublishFork {
        session: fork.clone(),
        life_operation: Some(operation),
    };
    assert!(matches!(store.write(publish(uuid::Uuid::now_v7())).await,
        Err(fleet_store::StoreError::Refused(reason)) if reason == "fork_reservation_stale"));
    store.write(publish(life_operation)).await.unwrap();
    assert!(matches!(store.write(publish(life_operation)).await,
        Err(fleet_store::StoreError::Refused(reason)) if reason == "fork_reservation_stale"));
    let owner = store
        .read(move |conn| fleet_store::broker_delivery::owner_snapshot(conn, fork_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.key.incarnation, incarnation);
    assert_eq!(owner.key.life, Some(fleet_store::forks::FIRST_ACTOR_LIFE));
    let (_, copied) = walked(fork.id, (0, items::Pos::END), false, unlimited()).await;
    let texts: Vec<&String> = copied.iter().filter(|r| !r.starts_with("item")).collect();
    assert_eq!(texts, ["first", "steer", "last"], "{copied:?}");
    // Each record still follows its own item (same offset as the items).
    assert_eq!(copied[1], "first");
    assert!(recorded(fork.id, echoes[0]).await);
    assert!(!recorded(fork.id, late_echo).await);
    assert!(
        !recorded(fork.id, echoes[3]).await && !recorded(fork.id, later_echo).await,
        "neither the open turn nor the later ended turn is inherited"
    );
    // Many records share one cutoff group: the bound inside it is exact,
    // and they walk in send order (`n`), not in the order they were stored.
    for n in (0..300).rev() {
        store
            .write(WriteCmd::RecordInput {
                session: sid,
                after_seq: seqs[1],
                n,
                input: record(ended, ItemId::new(), &format!("cut-{n}")),
            })
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    let (whole, cut) = walked(
        sid,
        (
            seqs[0],
            items::Pos {
                seq: seqs[1],
                input: Some(5),
            },
        ),
        false,
        unlimited(),
    )
    .await;
    assert!(whole);
    assert_eq!(
        cut,
        [
            "first",
            "steer",
            &item(1),
            "cut-0",
            "cut-1",
            "cut-2",
            "cut-3",
            "cut-4"
        ]
    );
    store.write(WriteCmd::DeleteSession(sid)).await.unwrap();
    store.flush().await.unwrap();
    assert!(!recorded(sid, echoes[0]).await);
    // A record that arrives after its session is gone is refused.
    assert!(
        store
            .write(WriteCmd::RecordInput {
                session: sid,
                after_seq: 1,
                n: 0,
                input: record(ended, ItemId::new(), "S-LATE"),
            })
            .await
            .is_err()
    );
    assert!(!recorded(sid, ItemId::new()).await);
}

// ---- backward paging ----------------------------------------------------------

#[tokio::test]
async fn backward_paging_walks_newest_to_oldest_without_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    let mut all = Vec::new();
    for i in 0..23 {
        let item = message_item(&format!("m{i}"));
        store
            .write(WriteCmd::UpsertItem {
                session: s.id,
                item: item.clone(),
            })
            .await
            .unwrap();
        all.push(item);
    }
    // Re-upserting an old item keeps its place (seq is first appearance).
    let mut edited = all[3].clone();
    edited.native_id = Some("edited".into());
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: edited.clone(),
        })
        .await
        .unwrap();
    all[3] = edited;

    let sid = s.id;
    let mut before: Option<Cursor> = None;
    let mut pages: Vec<Vec<ItemId>> = Vec::new();
    loop {
        let b = before.clone();
        let page = store
            .read(move |c| items::page_before(c, sid, b.as_ref(), 10))
            .await
            .unwrap();
        pages.push(page.rows.iter().map(fleet_store::ItemRow::id).collect());
        // Ascending within the page.
        assert!(page.rows.windows(2).all(|w| w[0].seq < w[1].seq));
        match page.next {
            Some(cursor) => before = Some(cursor),
            None => break,
        }
    }
    // Newest page first: 10, 10, 3.
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [10, 10, 3]);
    let mut replay: Vec<ItemId> = pages.into_iter().rev().flatten().collect();
    let want: Vec<ItemId> = all.iter().map(|i| i.id).collect();
    assert_eq!(replay, want);
    replay.clear();

    // An exact multiple ends cleanly (no empty trailing cursor).
    let page = store
        .read(move |c| items::page_before(c, sid, None, 24))
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 23);
    assert!(page.next.is_none());
    let empty = store
        .read(move |c| items::page_before(c, SessionId::new(), None, 5))
        .await
        .unwrap();
    assert!(empty.rows.is_empty() && empty.next.is_none());
}

// ---- event sequence floor -----------------------------------------------------

#[tokio::test]
async fn event_seq_floor_is_the_larger_of_the_recorded_seq_and_the_stored_items() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    let floor = |store: &Store, id: SessionId| {
        let store = store.clone();
        async move {
            store
                .read(move |c| sessions::event_seq_floor(c, id))
                .await
                .unwrap()
        }
    };
    // Unknown and brand-new sessions have no floor.
    assert_eq!(floor(&store, s.id).await, 0);
    put(&store, &s).await;
    assert_eq!(floor(&store, s.id).await, 0);

    store
        .write(WriteCmd::SetSessionEventSeq {
            session: s.id,
            seq: 7_000,
        })
        .await
        .unwrap();
    assert_eq!(floor(&store, s.id).await, 7_000);
    // Never lowers.
    store
        .write(WriteCmd::SetSessionEventSeq {
            session: s.id,
            seq: 10,
        })
        .await
        .unwrap();
    assert_eq!(floor(&store, s.id).await, 7_000);
    // Rewriting the row does not reset it.
    put(&store, &s).await;
    assert_eq!(floor(&store, s.id).await, 7_000);
    // A stored item above it counts too.
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: Item {
                order: Some(9_000),
                ..message_item("late")
            },
        })
        .await
        .unwrap();
    assert_eq!(floor(&store, s.id).await, 9_000);
}

// ---- blob references ------------------------------------------------------------

#[tokio::test]
async fn items_record_the_blob_their_output_lives_in() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    put(&store, &s).await;
    let digest = "a".repeat(64);
    let other = "b".repeat(64);
    let referenced = |store: &Store, digest: String| {
        let store = store.clone();
        async move {
            store
                .read(move |c| items::blob_referenced(c, &digest))
                .await
                .unwrap()
        }
    };
    assert!(!referenced(&store, digest.clone()).await);

    let mut item = tool_item(ToolStatus::Completed);
    let fleet_core::event::ItemBody::ToolCall(call) = &mut item.body else {
        unreachable!()
    };
    call.output_blob = Some(format!("sha256:{digest}").into());
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: item.clone(),
        })
        .await
        .unwrap();
    assert!(referenced(&store, digest.clone()).await);
    assert!(!referenced(&store, other.clone()).await);

    // A newer version pointing elsewhere releases the old blob.
    let fleet_core::event::ItemBody::ToolCall(call) = &mut item.body else {
        unreachable!()
    };
    call.output_blob = Some(format!("sha256:{other}").into());
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: item.clone(),
        })
        .await
        .unwrap();
    assert!(!referenced(&store, digest.clone()).await);
    assert!(referenced(&store, other.clone()).await);

    // Deleting the session releases what it held.
    store.write(WriteCmd::DeleteSession(s.id)).await.unwrap();
    assert!(!referenced(&store, other).await);
}

#[tokio::test]
async fn session_speed_survives_store_reopen() {
    use fleet_core::capabilities::HarnessSelection::{Acp, DisableNativeSubagents};
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let mut row = session();
    row.speed = fleet_core::SessionSpeed::Ultrafast;
    let choice = serde_json::from_str(r#"{"id":"other","value":"tiny"}"#).unwrap();
    row.select = Some(Box::new(Acp(choice)));
    let mut native = session();
    native.select = Some(Box::new(DisableNativeSubagents(false)));
    {
        let store = Store::open(&path, StoreConfig::default()).unwrap();
        put(&store, &row).await;
        put(&store, &native).await;
        store.close().await.unwrap();
    }
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let id = row.id;
    let read = store
        .read(move |c| sessions::get(c, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.speed, fleet_core::SessionSpeed::Ultrafast);
    let saved = store
        .read(move |conn| sessions::get(conn, native.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.select, native.select);
    assert_eq!(read.select, row.select);
}
