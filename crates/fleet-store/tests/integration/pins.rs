#![allow(clippy::unwrap_used, reason = "store contract fixtures")]
//! Pins: an older store upgrades with its rows unpinned; a pinned row round
//! trips; the `pinned` listings read only pinned rows (through their partial
//! indexes, before the page limit, so pages stay full while pinned rows
//! remain); `SetWorktreePinned` changes only `$.pinned`.
//!
//! The old store is built from the migration files up to 0031, so the test
//! pins neither this migration's number nor the latest version.

use fleet_core::model::{Session, Worktree};
use fleet_core::{ProjectId, WorktreeId};
use fleet_store::{Page, SessionFilter, Store, StoreConfig, WriteCmd, sessions, worktrees};
use rusqlite::{Connection, params};

use crate::common::{db_path, open, project, session, worktree};

/// The version of a store built by [`create_v31`].
const BEFORE: u32 = 31;

fn create_v31(path: &std::path::Path) -> Connection {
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
        include_str!("../../src/migrations/0020_acp_lifecycle.sql"),
        include_str!("../../src/migrations/0021_broker_delivery.sql"),
        include_str!("../../src/migrations/0022_turn_inputs.sql"),
        include_str!("../../src/migrations/0023_broker_reservation_ids.sql"),
        include_str!("../../src/migrations/0024_session_forks.sql"),
        include_str!("../../src/migrations/0025_dispatch_checkpoints.sql"),
        include_str!("../../src/migrations/0026_native_turn_end.sql"),
        include_str!("../../src/migrations/0027_fork_inputs.sql"),
        include_str!("../../src/migrations/0028_broker_cutover.sql"),
        include_str!("../../src/migrations/0029_dispatch_repair.sql"),
        include_str!("../../src/migrations/0030_acp_new_reservations.sql"),
        include_str!("../../src/migrations/0031_item_times_and_turn_user.sql"),
    ] {
        conn.execute_batch(migration).unwrap();
    }
    conn.pragma_update(None, "user_version", BEFORE).unwrap();
    conn
}

#[tokio::test]
async fn an_older_store_upgrades_with_unpinned_rows_and_the_pin_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let p = project("p");
    let w = worktree(p.id);
    let s = session();
    for json in [
        serde_json::to_string(&w).unwrap(),
        serde_json::to_string(&s).unwrap(),
    ] {
        assert!(!json.contains("pinned"), "an unpinned row writes no key");
    }
    {
        let conn = create_v31(&path);
        conn.execute(
            "INSERT INTO projects (id, slug, name, data, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                p.id.as_bytes(),
                p.slug.as_str(),
                p.name.as_str(),
                serde_json::to_string(&p).unwrap(),
                p.created_at.as_millis()
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO worktrees (id, project_id, slug, state, data, created_at, sort_key) \
             VALUES (?1, ?2, ?3, 'ready', ?4, ?5, ?5)",
            params![
                w.id.as_bytes(),
                p.id.as_bytes(),
                w.slug.as_str(),
                serde_json::to_string(&w).unwrap(),
                w.created_at.as_millis()
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at, hidden) \
             VALUES (?1, ?1, 'fake', 'idle', ?2, ?3, ?3, 0)",
            params![s.id.as_bytes(), serde_json::to_string(&s).unwrap(), s.created_at.as_millis()],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (wid, sid) = (w.id, s.id);
    let (version, indexes, old_w, old_s) = store
        .read_blocking(move |conn| {
            let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
            let mut names = conn.prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' \
                 AND name IN ('sessions_pinned', 'worktrees_pinned') ORDER BY name",
            )?;
            let indexes = names
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok((
                version,
                indexes,
                worktrees::get(conn, wid)?,
                sessions::get(conn, sid)?,
            ))
        })
        .unwrap();
    // Upgraded past the old store (not pinned to the latest version).
    assert!(version > BEFORE, "user_version {version}");
    assert_eq!(indexes, ["sessions_pinned", "worktrees_pinned"]);
    assert!(!old_w.unwrap().pinned);
    assert!(!old_s.unwrap().pinned);
    assert_eq!(pinned_session_ids(&store, 10).await, []);
    assert_eq!(pinned_worktree_ids(&store, p.id, 10).await, []);
}

/// Every page of the `pinned` session listing, `limit` rows at a time.
async fn pinned_session_pages(store: &Store, limit: u32) -> Vec<Vec<Session>> {
    let mut pages = Vec::new();
    let mut after = None;
    loop {
        let page = Page { after, limit };
        let paged = store
            .read(move |conn| {
                sessions::list(
                    conn,
                    &SessionFilter {
                        pinned: true,
                        ..SessionFilter::default()
                    },
                    &page,
                )
            })
            .await
            .unwrap();
        pages.push(paged.rows);
        match paged.next {
            Some(next) => after = Some(next),
            None => return pages,
        }
    }
}

async fn pinned_session_ids(store: &Store, limit: u32) -> Vec<fleet_core::SessionId> {
    let pages = pinned_session_pages(store, limit).await;
    pages.into_iter().flatten().map(|s| s.id).collect()
}

async fn pinned_worktree_pages(
    store: &Store,
    project: ProjectId,
    limit: u32,
) -> Vec<Vec<Worktree>> {
    let mut pages = Vec::new();
    let mut after = None;
    loop {
        let page = Page { after, limit };
        let paged = store
            .read(move |conn| worktrees::list_by_project(conn, project, &page, true))
            .await
            .unwrap();
        pages.push(paged.rows);
        match paged.next {
            Some(next) => after = Some(next),
            None => return pages,
        }
    }
}

async fn pinned_worktree_ids(store: &Store, project: ProjectId, limit: u32) -> Vec<WorktreeId> {
    let pages = pinned_worktree_pages(store, project, limit).await;
    pages.into_iter().flatten().map(|w| w.id).collect()
}

/// Full pages while pinned rows remain: only the last page may be short, and
/// none is empty unless nothing is pinned.
fn assert_full_pages<T>(pages: &[Vec<T>], limit: usize) {
    let (last, before) = pages.split_last().unwrap();
    assert!(before.iter().all(|p| p.len() == limit), "short middle page");
    assert!(!last.is_empty() || pages.len() == 1, "empty trailing page");
}

#[tokio::test]
async fn pinned_listings_page_only_pinned_rows_through_their_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("p");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();

    // 30 rows of each kind, every sixth one pinned: unpinned rows come
    // before, between and after the pinned ones.
    let mut want_sessions = Vec::new();
    let mut want_worktrees = Vec::new();
    for i in 0..30_i64 {
        let mut s = session();
        let mut w = worktree(p.id);
        w.slug = fleet_core::Slug::generate();
        w.rank = Some(i);
        if i % 6 == 3 {
            s.pinned = true;
            w.pinned = true;
            want_sessions.push(s.id);
            want_worktrees.push(w.id);
        }
        store.write(WriteCmd::UpsertSession(s)).await.unwrap();
        store.write(WriteCmd::UpsertWorktree(w)).await.unwrap();
    }
    want_sessions.sort();

    let pages = pinned_session_pages(&store, 2).await;
    assert_full_pages(&pages, 2);
    let got: Vec<_> = pages.iter().flatten().map(|s| s.id).collect();
    assert_eq!(got, want_sessions);
    assert!(pages.iter().flatten().all(|s| s.pinned));

    let pages = pinned_worktree_pages(&store, p.id, 2).await;
    assert_full_pages(&pages, 2);
    let got: Vec<_> = pages.iter().flatten().map(|w| w.id).collect();
    assert_eq!(got, want_worktrees, "user order, pinned only");

    // Without the filter, every row is listed, in the same order as before.
    let all = store
        .read(move |conn| {
            worktrees::list_by_project(
                conn,
                p.id,
                &Page {
                    after: None,
                    limit: 100,
                },
                false,
            )
        })
        .await
        .unwrap();
    assert_eq!(all.rows.len(), 30);

    // The real listings name their partial index (`INDEXED BY`), also a
    // pinned listing of interrupted sessions: without the indexes each one
    // is an error, while a listing without `pinned` still works.
    {
        let conn = Connection::open(db_path(&dir)).unwrap();
        conn.execute_batch("DROP INDEX sessions_pinned; DROP INDEX worktrees_pinned;")
            .unwrap();
    }
    for filter in [
        SessionFilter {
            pinned: true,
            ..SessionFilter::default()
        },
        SessionFilter {
            pinned: true,
            interrupted: true,
            ..SessionFilter::default()
        },
    ] {
        let error = store
            .read(move |conn| sessions::list(conn, &filter, &Page::default()))
            .await
            .expect_err("a pinned session listing needs sessions_pinned");
        assert!(error.to_string().contains("sessions_pinned"), "{error}");
    }
    let error = store
        .read(move |conn| worktrees::list_by_project(conn, p.id, &Page::default(), true))
        .await
        .expect_err("a pinned worktree listing needs worktrees_pinned");
    assert!(error.to_string().contains("worktrees_pinned"), "{error}");
    let all = store
        .read(move |conn| worktrees::list_by_project(conn, p.id, &Page::default(), false))
        .await
        .unwrap();
    assert_eq!(all.rows.len(), 30);
}

#[tokio::test]
async fn set_worktree_pinned_changes_only_the_pin() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("p");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let mut w = worktree(p.id);
    w.label = fleet_core::WorktreeLabel::parse("Keep me").unwrap();
    w.rank = Some(7);
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    let id = w.id;
    let data = |store: &Store| {
        store
            .read_blocking(move |c| {
                Ok(c.query_row(
                    "SELECT data FROM worktrees WHERE id = ?1",
                    [id.as_bytes().as_slice()],
                    |row| row.get::<_, String>(0),
                )?)
            })
            .unwrap()
    };
    let before: serde_json::Value = serde_json::from_str(&data(&store)).unwrap();

    store
        .write(WriteCmd::SetWorktreePinned { id, pinned: true })
        .await
        .unwrap();
    let mut pinned: serde_json::Value = serde_json::from_str(&data(&store)).unwrap();
    assert_eq!(pinned["pinned"], true);
    pinned.as_object_mut().unwrap().remove("pinned");
    assert_eq!(pinned, before, "nothing else changed");
    let row = store
        .read_blocking(move |c| worktrees::get(c, id))
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        Worktree {
            pinned: true,
            ..w.clone()
        }
    );
    assert_eq!(pinned_worktree_ids(&store, p.id, 10).await, [id]);

    // A whole-row write from a copy older than the pin keeps the stored pin,
    // as it keeps the stored group: only `SetWorktreePinned` changes it.
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    let kept = store
        .read_blocking(move |c| worktrees::get(c, id))
        .unwrap()
        .unwrap();
    assert!(kept.pinned, "a stale whole-row write keeps the pin");

    store
        .write(WriteCmd::SetWorktreePinned { id, pinned: false })
        .await
        .unwrap();
    let after: serde_json::Value = serde_json::from_str(&data(&store)).unwrap();
    assert_eq!(after, before, "an unpin removes the key");
    assert_eq!(pinned_worktree_ids(&store, p.id, 10).await, []);

    // Unknown worktree: a no-op, not an error.
    store
        .write(WriteCmd::SetWorktreePinned {
            id: WorktreeId::new(),
            pinned: true,
        })
        .await
        .unwrap();
}
