//! Migration 0004 (attached worktrees): the new columns, the `local_repo`
//! backfill of local projects, and the origin round trip.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::model::{Project, ProjectSource, Worktree, WorktreeOrigin};
use fleet_store::{Store, StoreConfig, WriteCmd, projects, worktrees};

fn insert_v3_project(conn: &rusqlite::Connection, p: &Project) {
    // The JSON a build without `local_repo` wrote.
    let mut json = serde_json::to_value(p).unwrap();
    json.as_object_mut().unwrap().remove("local_repo");
    conn.execute(
        "INSERT INTO projects (id, slug, name, data, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            p.id.as_bytes().as_slice(),
            p.slug.as_str(),
            p.name.as_str(),
            json.to_string(),
            p.created_at.as_millis()
        ],
    )
    .unwrap();
}

#[test]
fn migration_0004_backfills_local_repo_for_local_projects_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let local = Project {
        source: ProjectSource::Local {
            path: "/home/u/code/repo".into(),
        },
        ..project("local")
    };
    let remote = project("remote");
    let wt = Worktree {
        project_id: local.id,
        ..worktree(local.id)
    };
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        for sql in [
            include_str!("../../src/migrations/0001_init.sql"),
            include_str!("../../src/migrations/0002_tabs.sql"),
            include_str!("../../src/migrations/0003_delegations.sql"),
        ] {
            conn.execute_batch(sql).unwrap();
        }
        conn.pragma_update(None, "user_version", 3).unwrap();
        insert_v3_project(&conn, &local);
        insert_v3_project(&conn, &remote);
        conn.execute(
            "INSERT INTO worktrees (id, project_id, slug, state, data, created_at) \
             VALUES (?1, ?2, ?3, 'ready', ?4, ?5)",
            rusqlite::params![
                wt.id.as_bytes().as_slice(),
                local.id.as_bytes().as_slice(),
                wt.slug.as_str(),
                serde_json::to_string(&wt).unwrap(),
                wt.created_at.as_millis()
            ],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v3")
            .exists()
    );
    let (lid, rid, wid) = (local.id, remote.id, wt.id);
    let got_local = store
        .read_blocking(|c| projects::get(c, lid))
        .unwrap()
        .unwrap();
    let got_remote = store
        .read_blocking(|c| projects::get(c, rid))
        .unwrap()
        .unwrap();
    assert_eq!(
        got_local.local_repo.as_deref(),
        Some(std::path::Path::new("/home/u/code/repo"))
    );
    assert_eq!(got_remote.local_repo, None);
    let column: Option<String> = store
        .read_blocking(|c| {
            Ok(c.query_row(
                "SELECT local_repo FROM projects WHERE id = ?1",
                [lid.as_bytes().as_slice()],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(column.as_deref(), Some("/home/u/code/repo"));
    let origin: String = store
        .read_blocking(|c| Ok(c.query_row("SELECT origin FROM worktrees", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(origin, "owned");
    let got_wt = store
        .read_blocking(|c| worktrees::get(c, wid))
        .unwrap()
        .unwrap();
    assert_eq!(got_wt.origin, WorktreeOrigin::Owned);
}

#[tokio::test]
async fn attached_origin_and_local_repo_round_trip_and_fill_the_columns() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let p = Project {
        local_repo: Some("/work/repo".into()),
        ..project("p")
    };
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let w = Worktree {
        origin: WorktreeOrigin::Attached,
        ..worktree(p.id)
    };
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    let id = w.id;
    let pid = p.id;
    let got = store
        .read(move |c| worktrees::get(c, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.origin, WorktreeOrigin::Attached);
    let got_p = store
        .read(move |c| projects::get(c, pid))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got_p.local_repo, p.local_repo);
    let attached: i64 = store
        .read(|c| {
            Ok(c.query_row(
                "SELECT count(*) FROM worktrees WHERE origin = 'attached'",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(attached, 1);
}
