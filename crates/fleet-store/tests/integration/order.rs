//! Persisted project, worktree and parent-session ordering.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::model::{CreatedVia, CreationKind, Project, Session, Worktree, WorktreeCreation};
use fleet_core::order::{Place, plan_move};
use fleet_core::{ProjectId, Timestamp};
use fleet_store::{
    Page, SessionFilter, Store, StoreConfig, WriteCmd, projects, sessions, worktrees,
};
use std::path::Path;

fn open_v10(path: &Path, projects: &[Project], worktrees: &[Worktree]) {
    let conn = rusqlite::Connection::open(path).unwrap();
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
    ] {
        conn.execute_batch(sql).unwrap();
    }
    conn.pragma_update(None, "user_version", 10).unwrap();

    for project in projects {
        conn.execute(
            "INSERT INTO projects (id, slug, name, data, created_at, local_repo) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                project.id.as_bytes().as_slice(),
                project.slug.as_str(),
                project.name.as_str(),
                serde_json::to_string(project).unwrap(),
                project.created_at.as_millis(),
                project
                    .local_repo
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
            ],
        )
        .unwrap();
    }
    for worktree in worktrees {
        conn.execute(
            "INSERT INTO worktrees \
             (id, project_id, slug, state, origin, label, data, created_at) \
             VALUES (?1, ?2, ?3, 'ready', 'owned', NULL, ?4, ?5)",
            rusqlite::params![
                worktree.id.as_bytes().as_slice(),
                worktree.project_id.as_bytes().as_slice(),
                worktree.slug.as_str(),
                serde_json::to_string(worktree).unwrap(),
                worktree.created_at.as_millis(),
            ],
        )
        .unwrap();
    }
}

async fn put_project(store: &Store, project: &Project) {
    store
        .write(WriteCmd::UpsertProject(project.clone()))
        .await
        .unwrap();
}

async fn put_worktree(store: &Store, worktree: &Worktree) {
    store
        .write(WriteCmd::UpsertWorktree(worktree.clone()))
        .await
        .unwrap();
}

async fn project_page(store: &Store, page: Page) -> fleet_store::Paged<Project> {
    store
        .read(move |conn| projects::list(conn, &page))
        .await
        .unwrap()
}

async fn worktree_page(
    store: &Store,
    project: ProjectId,
    page: Page,
) -> fleet_store::Paged<Worktree> {
    store
        .read(move |conn| worktrees::list_by_project(conn, project, &page, false))
        .await
        .unwrap()
}

fn scratch_dir() -> tempfile::TempDir {
    #[cfg(unix)]
    {
        tempfile::tempdir_in("/tmp").unwrap()
    }
    #[cfg(not(unix))]
    {
        tempfile::tempdir().unwrap()
    }
}

#[tokio::test]
async fn migration_0011_backfills_creation_keys_and_keeps_existing_ranks() {
    let dir = scratch_dir();
    let path = db_path(&dir);
    let mut ranked_project = project("ranked");
    ranked_project.created_at = Timestamp(1_000);
    ranked_project.rank = Some(15);
    let mut early_project = project("early");
    early_project.created_at = Timestamp(10);
    let mut late_project = project("late");
    late_project.created_at = Timestamp(20);

    let mut ranked_worktree = worktree(ranked_project.id);
    ranked_worktree.created_at = Timestamp(1_000);
    ranked_worktree.rank = Some(15);
    let mut early_worktree = worktree(ranked_project.id);
    early_worktree.created_at = Timestamp(10);
    let mut late_worktree = worktree(ranked_project.id);
    late_worktree.created_at = Timestamp(20);
    open_v10(
        &path,
        &[
            ranked_project.clone(),
            early_project.clone(),
            late_project.clone(),
        ],
        &[
            ranked_worktree.clone(),
            early_worktree.clone(),
            late_worktree.clone(),
        ],
    );

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v10")
            .exists()
    );
    let all_projects = project_page(&store, Page::first(10)).await;
    assert_eq!(
        all_projects.rows.iter().map(|p| p.id).collect::<Vec<_>>(),
        [early_project.id, ranked_project.id, late_project.id]
    );
    let all_worktrees = worktree_page(&store, ranked_project.id, Page::first(10)).await;
    assert_eq!(
        all_worktrees.rows.iter().map(|w| w.id).collect::<Vec<_>>(),
        [early_worktree.id, ranked_worktree.id, late_worktree.id]
    );
    assert_eq!(all_projects.rows[1].rank, Some(15));
    assert_eq!(all_worktrees.rows[1].rank, Some(15));

    let (project_key, worktree_key, version): (i64, i64, u32) = store
        .read_blocking(move |conn| {
            Ok((
                conn.query_row(
                    "SELECT sort_key FROM projects WHERE id = ?1",
                    [ranked_project.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
                conn.query_row(
                    "SELECT sort_key FROM worktrees WHERE id = ?1",
                    [ranked_worktree.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
                conn.pragma_query_value(None, "user_version", |row| row.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!((project_key, worktree_key), (15, 15));
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
}

#[tokio::test]
async fn rank_writes_patch_rows_and_survive_reopen() {
    let dir = scratch_dir();
    let store = open(&dir);
    let project = project("rank writes");
    let first = Worktree {
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Gui,
            kind: CreationKind::Create,
            client: Some("fleet-gui 1.2.3".into()),
            session: None,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        }),
        ..worktree(project.id)
    };
    let second = worktree(project.id);
    let first_origin = first.created_by.clone();
    put_project(&store, &project).await;
    put_worktree(&store, &first).await;
    put_worktree(&store, &second).await;

    let project_write = store
        .write(WriteCmd::SetProjectRanks {
            ranks: vec![(project.id, -400)],
        })
        .await
        .unwrap();
    let worktree_write = store
        .write(WriteCmd::SetWorktreeRanks {
            ranks: vec![(first.id, 40), (second.id, -20)],
        })
        .await
        .unwrap();
    assert_eq!(project_write.rows, 1);
    assert_eq!(worktree_write.rows, 2);

    store.close().await.unwrap();
    let reopened = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let (got_project, got_first, got_second) = reopened
        .read(move |conn| {
            Ok((
                projects::get(conn, project.id)?,
                worktrees::get(conn, first.id)?,
                worktrees::get(conn, second.id)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(got_project.unwrap().rank, Some(-400));
    let got_first = got_first.unwrap();
    assert_eq!(got_first.rank, Some(40));
    assert_eq!(got_first.created_by, first_origin);
    assert_eq!(got_second.unwrap().rank, Some(-20));

    let (project_key, first_key, second_key): (i64, i64, i64) = reopened
        .read_blocking(move |conn| {
            Ok((
                conn.query_row(
                    "SELECT sort_key FROM projects WHERE id = ?1",
                    [project.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
                conn.query_row(
                    "SELECT sort_key FROM worktrees WHERE id = ?1",
                    [first.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
                conn.query_row(
                    "SELECT sort_key FROM worktrees WHERE id = ?1",
                    [second.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!((project_key, first_key, second_key), (-400, 40, -20));
}

#[tokio::test]
async fn stale_unranked_upserts_keep_ranks_and_explicit_ranks_replace_them() {
    let dir = scratch_dir();
    let store = open(&dir);
    let project = project("original");
    let worktree = worktree(project.id);
    put_project(&store, &project).await;
    put_worktree(&store, &worktree).await;
    store
        .write(WriteCmd::SetProjectRanks {
            ranks: vec![(project.id, 73)],
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::SetWorktreeRanks {
            ranks: vec![(worktree.id, 73)],
        })
        .await
        .unwrap();

    let mut stale_project = project.clone();
    stale_project.name = "updated from stale row".into();
    put_project(&store, &stale_project).await;
    let mut stale_worktree = worktree.clone();
    stale_worktree.branch = "updated-branch".into();
    put_worktree(&store, &stale_worktree).await;

    let (got_project, got_worktree) = store
        .read(move |conn| {
            Ok((
                projects::get(conn, project.id)?,
                worktrees::get(conn, worktree.id)?,
            ))
        })
        .await
        .unwrap();
    let got_project = got_project.unwrap();
    let got_worktree = got_worktree.unwrap();
    assert_eq!(got_project.name.as_str(), "updated from stale row");
    assert_eq!(got_project.rank, Some(73));
    assert_eq!(got_worktree.branch.as_str(), "updated-branch");
    assert_eq!(got_worktree.rank, Some(73));

    let mut explicit_project = got_project;
    explicit_project.rank = Some(-9);
    let mut explicit_worktree = got_worktree;
    explicit_worktree.rank = Some(-9);
    put_project(&store, &explicit_project).await;
    put_worktree(&store, &explicit_worktree).await;
    let (project_key, worktree_key): (i64, i64) = store
        .read_blocking(move |conn| {
            Ok((
                conn.query_row(
                    "SELECT sort_key FROM projects WHERE id = ?1",
                    [explicit_project.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
                conn.query_row(
                    "SELECT sort_key FROM worktrees WHERE id = ?1",
                    [explicit_worktree.id.as_bytes().as_slice()],
                    |row| row.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!((project_key, worktree_key), (-9, -9));
}

#[tokio::test]
async fn project_and_worktree_pages_follow_rank_keys_including_minimum() {
    let dir = scratch_dir();
    let store = open(&dir);
    let project_keys = [Some(i64::MIN), Some(4), None, Some(4), None];
    let project_created = [90, 80, 1, 70, 3];
    let mut all_projects = Vec::new();
    for (index, (rank, created_at)) in project_keys.into_iter().zip(project_created).enumerate() {
        let mut project = project(&format!("project-{index}"));
        project.rank = rank;
        project.created_at = Timestamp(created_at);
        put_project(&store, &project).await;
        all_projects.push(project);
    }
    all_projects.sort_by_key(Project::order_key);
    let expected_projects: Vec<_> = all_projects.iter().map(|p| p.id).collect();

    let mut seen_projects = Vec::new();
    let mut page = Page::first(2);
    loop {
        let got = project_page(&store, page.clone()).await;
        seen_projects.extend(got.rows.iter().map(|p| p.id));
        match got.next {
            Some(cursor) => page = Page::after(cursor, 2),
            None => break,
        }
    }
    assert_eq!(seen_projects, expected_projects);
    let first_page = project_page(&store, Page::first(2)).await;
    assert_eq!(first_page.next, Some(projects::cursor_of(&all_projects[1])));

    let parent = project("worktree parent");
    put_project(&store, &parent).await;
    let worktree_keys = [Some(i64::MIN), Some(4), None, Some(4), None];
    let worktree_created = [90, 80, 1, 70, 3];
    let mut all_worktrees = Vec::new();
    for (rank, created_at) in worktree_keys.into_iter().zip(worktree_created) {
        let mut worktree = worktree(parent.id);
        worktree.rank = rank;
        worktree.created_at = Timestamp(created_at);
        put_worktree(&store, &worktree).await;
        all_worktrees.push(worktree);
    }
    all_worktrees.sort_by_key(Worktree::order_key);
    let expected_worktrees: Vec<_> = all_worktrees.iter().map(|w| w.id).collect();

    let mut seen_worktrees = Vec::new();
    let mut page = Page::first(2);
    loop {
        let got = worktree_page(&store, parent.id, page.clone()).await;
        seen_worktrees.extend(got.rows.iter().map(|w| w.id));
        match got.next {
            Some(cursor) => page = Page::after(cursor, 2),
            None => break,
        }
    }
    assert_eq!(seen_worktrees, expected_worktrees);
    let first_page = worktree_page(&store, parent.id, Page::first(2)).await;
    assert_eq!(
        first_page.next,
        Some(worktrees::cursor_of(&all_worktrees[1]))
    );
}

#[tokio::test]
async fn parent_filtered_sessions_page_in_tab_order_and_use_the_parent_index() {
    let dir = scratch_dir();
    let store = open(&dir);
    let parent = session();
    store
        .write(WriteCmd::UpsertSession(parent.clone()))
        .await
        .unwrap();
    let mut children = Vec::new();
    for (order, title) in [
        (i64::MIN, "minimum"),
        (5, "first"),
        (5, "second"),
        (20, "last"),
    ] {
        let child = Session {
            parent: Some(parent.id),
            root: parent.id,
            depth: 1,
            tab_order: order,
            title: title.into(),
            ..session()
        };
        store
            .write(WriteCmd::UpsertSession(child.clone()))
            .await
            .unwrap();
        children.push(child);
    }
    children.sort_by_key(|session| (session.tab_order, session.id));
    let filter = SessionFilter {
        parent: Some(parent.id),
        ..SessionFilter::default()
    };
    assert!(filter.is_tab_order());

    let mut seen = Vec::new();
    let mut page = Page::first(2);
    loop {
        let (filter, page_for_read) = (filter.clone(), page.clone());
        let got = store
            .read(move |conn| sessions::list(conn, &filter, &page_for_read))
            .await
            .unwrap();
        seen.extend(got.rows.iter().map(|session| session.id));
        match got.next {
            Some(cursor) => page = Page::after(cursor, 2),
            None => break,
        }
    }
    assert_eq!(
        seen,
        children
            .iter()
            .map(|session| session.id)
            .collect::<Vec<_>>()
    );

    let parent_id = parent.id;
    let plan = store
        .read_blocking(move |conn| {
            let mut statement = conn.prepare(
                "EXPLAIN QUERY PLAN SELECT data FROM sessions \
                 WHERE (tab_order, id) > (?1, ?2) AND parent_id = ?3 \
                 ORDER BY tab_order, id LIMIT 3",
            )?;
            let rows = statement.query_map(
                rusqlite::params![
                    i64::MIN,
                    [0u8; 16].as_slice(),
                    parent_id.as_bytes().as_slice()
                ],
                |row| row.get::<_, String>(3),
            )?;
            Ok(rows.map(Result::unwrap).collect::<Vec<_>>().join(" | "))
        })
        .unwrap();
    assert!(plan.contains("sessions_parent_tabs"), "{plan}");
}

async fn assert_project_move_persists(
    keys: &[i64],
    moving: usize,
    anchor: usize,
    place: Place,
    expected: &[usize],
    rebalance: bool,
) {
    let dir = scratch_dir();
    let store = open(&dir);
    let mut all = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let mut project = project(&format!("move-{index}"));
        project.rank = Some(*key);
        put_project(&store, &project).await;
        all.push(project);
    }
    let siblings: Vec<_> = all
        .iter()
        .map(|project| (project.id, project.rank.unwrap()))
        .collect();
    let writes = plan_move(&siblings, all[moving].id, all[anchor].id, place, 1_000_000).unwrap();
    if rebalance {
        assert!(
            writes.len() > 1,
            "dense neighbours require a rebalance: {writes:?}"
        );
    } else {
        assert_eq!(writes.len(), 1, "a free gap should need one rank write");
    }
    store
        .write(WriteCmd::SetProjectRanks {
            ranks: writes.clone(),
        })
        .await
        .unwrap();
    let got = project_page(&store, Page::first(100)).await;
    assert_eq!(
        got.rows
            .iter()
            .map(|project| project.id)
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|&index| all[index].id)
            .collect::<Vec<_>>()
    );
    for (id, rank) in writes {
        let key = store
            .read_blocking(move |conn| {
                conn.query_row(
                    "SELECT sort_key FROM projects WHERE id = ?1",
                    [id.as_bytes().as_slice()],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(Into::into)
            })
            .unwrap();
        assert_eq!(key, rank);
    }

    let mut trees = Vec::new();
    for key in keys {
        let mut tree = worktree(all[0].id);
        tree.rank = Some(*key);
        put_worktree(&store, &tree).await;
        trees.push(tree);
    }
    let siblings: Vec<_> = trees
        .iter()
        .map(|tree| (tree.id, tree.rank.unwrap()))
        .collect();
    let ranks = plan_move(
        &siblings,
        trees[moving].id,
        trees[anchor].id,
        place,
        1_000_000,
    )
    .unwrap();
    store
        .write(WriteCmd::SetWorktreeRanks { ranks })
        .await
        .unwrap();

    let mut later_project = project("created after move");
    later_project.created_at = Timestamp(1_000_001);
    put_project(&store, &later_project).await;
    let mut later_tree = worktree(all[0].id);
    later_tree.created_at = Timestamp(1_000_001);
    put_worktree(&store, &later_tree).await;
    store.close().await.unwrap();

    let reopened = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let projects = project_page(&reopened, Page::first(100)).await;
    let mut expected_projects: Vec<_> = expected.iter().map(|&index| all[index].id).collect();
    expected_projects.push(later_project.id);
    assert_eq!(
        projects.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        expected_projects,
        "a project created after a move must still sort last after reopening"
    );
    let worktrees = worktree_page(&reopened, all[0].id, Page::first(100)).await;
    let mut expected_trees: Vec<_> = expected.iter().map(|&index| trees[index].id).collect();
    expected_trees.push(later_tree.id);
    assert_eq!(
        worktrees.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        expected_trees,
        "worktree edge moves and later inserts must persist in display order"
    );
}

#[tokio::test]
async fn plan_move_front_tail_and_dense_rebalance_are_persisted() {
    assert_project_move_persists(&[100, 200, 300], 2, 0, Place::Before, &[2, 0, 1], false).await;
    assert_project_move_persists(&[100, 200, 300], 0, 2, Place::After, &[1, 2, 0], false).await;
    assert_project_move_persists(
        &[100, 101, 102, 103],
        3,
        1,
        Place::Before,
        &[0, 3, 1, 2],
        true,
    )
    .await;
}
