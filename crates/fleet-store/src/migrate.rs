//! Forward-only, embedded schema migrations keyed by `PRAGMA user_version`.
//!
//! Step `n` (1-based) takes the schema from version `n - 1` to `n` and runs in
//! its own `BEGIN IMMEDIATE` transaction together with the `user_version`
//! bump; the version is re-read inside that transaction, so two processes
//! opening the same file race safely (the loser sees the step applied and
//! skips it). Foreign keys are switched off around the steps (the pragma is a
//! no-op inside a transaction, so it is toggled outside), checked with
//! `PRAGMA foreign_key_check` before each commit, and restored afterwards.
//! Before an
//! existing, non-empty database is moved to a newer version it is copied to
//! a registered, private snapshot. Existing backup names are never overwritten.
//! A database newer than this build is refused, never
//! treated as empty.

use std::path::{Path, PathBuf};
use std::time::Instant;

use rusqlite::{Connection, TransactionBehavior};

use crate::backup::Backups;
use crate::error::{Result, StoreError};

/// One embedded migration step.
pub(crate) struct Step {
    pub(crate) sql: &'static str,
}

/// All migrations known to this build, in order. Never edit a shipped step;
/// append a new one.
pub(crate) const STEPS: &[Step] = &[
    Step {
        sql: include_str!("migrations/0001_init.sql"),
    },
    Step {
        sql: include_str!("migrations/0002_tabs.sql"),
    },
    Step {
        sql: include_str!("migrations/0003_delegations.sql"),
    },
    Step {
        sql: include_str!("migrations/0004_attach.sql"),
    },
    Step {
        sql: include_str!("migrations/0005_plugins.sql"),
    },
    Step {
        sql: include_str!("migrations/0006_tab_order_index.sql"),
    },
    Step {
        sql: include_str!("migrations/0007_session_event_seq.sql"),
    },
    Step {
        sql: include_str!("migrations/0008_item_blobs.sql"),
    },
    Step {
        sql: include_str!("migrations/0009_attach_git.sql"),
    },
    Step {
        sql: include_str!("migrations/0010_worktree_label.sql"),
    },
    Step {
        sql: include_str!("migrations/0011_order.sql"),
    },
    Step {
        sql: include_str!("migrations/0012_mcp_servers.sql"),
    },
    Step {
        sql: include_str!("migrations/0013_session_interrupted.sql"),
    },
    Step {
        sql: include_str!("migrations/0014_scheduled_sends.sql"),
    },
    Step {
        sql: include_str!("migrations/0015_scheduled_sends_prune.sql"),
    },
    Step {
        sql: include_str!("migrations/0016_canopy_outbox.sql"),
    },
    Step {
        sql: include_str!("migrations/0017_worktree_groups.sql"),
    },
    Step {
        sql: include_str!("migrations/0018_turn_token_usage.sql"),
    },
    Step {
        sql: include_str!("migrations/0019_watches.sql"),
    },
    Step {
        sql: include_str!("migrations/0020_acp_lifecycle.sql"),
    },
    Step {
        sql: include_str!("migrations/0021_broker_delivery.sql"),
    },
    Step {
        sql: include_str!("migrations/0022_turn_inputs.sql"),
    },
    Step {
        sql: include_str!("migrations/0023_broker_reservation_ids.sql"),
    },
    Step {
        sql: include_str!("migrations/0024_session_forks.sql"),
    },
    Step {
        sql: include_str!("migrations/0025_dispatch_checkpoints.sql"),
    },
    Step {
        sql: include_str!("migrations/0026_native_turn_end.sql"),
    },
    Step {
        sql: include_str!("migrations/0027_fork_inputs.sql"),
    },
    Step {
        sql: include_str!("migrations/0028_broker_cutover.sql"),
    },
    Step {
        sql: include_str!("migrations/0029_dispatch_repair.sql"),
    },
    Step {
        sql: include_str!("migrations/0030_acp_new_reservations.sql"),
    },
    Step {
        sql: include_str!("migrations/0031_item_times_and_turn_user.sql"),
    },
    Step {
        sql: include_str!("migrations/0032_pins.sql"),
    },
    Step {
        sql: include_str!("migrations/0033_session_labels.sql"),
    },
    Step {
        sql: include_str!("migrations/0034_recurring_schedules.sql"),
    },
    Step { sql: "" },
    Step {
        sql: include_str!("migrations/0036_person_wake.sql"),
    },
    Step {
        sql: include_str!("migrations/0037_accepted_send.sql"),
    },
    Step {
        sql: include_str!("migrations/0038_extension_approvals.sql"),
    },
    Step {
        sql: include_str!("migrations/0039_extension_state.sql"),
    },
    Step {
        sql: include_str!("migrations/0040_extension_state_mark.sql"),
    },
];

pub(crate) const PERSON_WAKE_VERSION: usize = 36;

/// Highest schema version this build understands.
#[expect(
    clippy::cast_possible_truncation,
    reason = "STEPS is a handful of embedded migrations"
)]
pub const SCHEMA_VERSION: u32 = STEPS.len() as u32;

fn version_of(steps: &[Step]) -> u32 {
    u32::try_from(steps.len()).unwrap_or(u32::MAX)
}

pub(crate) fn user_version(conn: &Connection) -> Result<u32> {
    let v: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    u32::try_from(v).map_err(|_| StoreError::Corrupt(format!("user_version {v} out of range")))
}

fn is_empty(conn: &Connection) -> Result<bool> {
    let n: i64 = conn.query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))?;
    Ok(n == 0)
}

/// Path of the pre-migration copy for a database at `path` leaving `old`.
#[cfg(test)]
fn backup_path(path: &Path, old: u32) -> PathBuf {
    crate::backup::backup_path(path, old)
}

/// Reads the version without modifying anything; errors if newer than `steps`.
pub(crate) fn check_version(conn: &Connection, steps: &[Step]) -> Result<u32> {
    let found = user_version(conn)?;
    let supported = version_of(steps);
    if found > supported {
        return Err(StoreError::SchemaTooNew { found, supported });
    }
    Ok(found)
}

/// Brings the database to the newest version in `steps`.
pub(crate) fn run(conn: &mut Connection, path: &Path, steps: &[Step]) -> Result<()> {
    #[cfg(windows)]
    return crate::backup::with_migration_wait_budget(|| run_inner(conn, path, steps));
    #[cfg(not(windows))]
    run_inner(conn, path, steps)
}

fn run_inner(conn: &mut Connection, path: &Path, steps: &[Step]) -> Result<()> {
    let current = check_version(conn, steps)?;
    let target = version_of(steps);
    // Store::open holds OpenLock across recovery, snapshot and migration.
    // Recovery still runs after a prior migration reached the target, but
    // unverifiable backup state must not take a compatible store offline.
    if current == target {
        if let Err(error) =
            Backups::open(path, Some(conn)).and_then(|mut backups| backups.recover())
        {
            tracing::warn!(%error, database = %path.display(),
                "backup maintenance disabled; serving the current database schema");
        }
        return Ok(());
    }
    // A required migration keeps refusing unsafe backup state before any SQL.
    let empty = is_empty(conn)?;
    let mut backups = Backups::open(path, Some(conn))?;
    #[cfg(windows)]
    if !empty {
        backups.require_not_refs()?;
    }
    backups.recover()?;
    let snapshot = if empty {
        #[cfg(windows)]
        backups.warn_if_refs();
        None
    } else {
        Some(backup(&mut backups, conn, path, current, target)?)
    };
    // Table-rebuilding steps need FK enforcement off; the pragma only takes
    // effect outside a transaction, so toggle around the whole sequence.
    conn.pragma_update(None, "foreign_keys", "OFF")?;
    let mut known_sql_failure = false;
    let applied = apply_steps(conn, steps, current, &mut known_sql_failure);
    let restored = conn.pragma_update(None, "foreign_keys", "ON");
    if let Err(error) = applied {
        if known_sql_failure
            && let Some(snapshot) = snapshot
            && let Err(record_error) = backups.failed_attempt(&snapshot)
        {
            // A bookkeeping failure keeps the default protected provenance.
            // Never guess that an interrupted attempt failed.
            tracing::warn!(%record_error, "could not record failed migration backup provenance");
        }
        return Err(error);
    }
    restored?;
    if let Some(snapshot) = snapshot
        && let Err(error) = backups.retain(&snapshot)
    {
        // The migration is committed. Retention is best-effort: a file the
        // operator made read-only must not prevent the daemon from serving.
        tracing::warn!(%error, "could not prune pre-migration backups");
    }
    Ok(())
}

fn apply_steps(
    conn: &mut Connection,
    steps: &[Step],
    current: u32,
    known_sql_failure: &mut bool,
) -> Result<()> {
    for (idx, step) in steps.iter().enumerate().skip(current as usize) {
        let version = u32::try_from(idx).unwrap_or(u32::MAX) + 1;
        // IMMEDIATE takes the write lock up front, serializing concurrent openers.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| migration_err(version, &e))?;
        if user_version(&tx)? >= version {
            // Another process applied this step while we waited for the lock.
            continue;
        }
        let prepared = (|| -> Result<()> {
            tx.execute_batch(step.sql)
                .map_err(|e| migration_err(version, &e))?;
            tx.pragma_update(None, "user_version", version)
                .map_err(|e| migration_err(version, &e))?;
            foreign_key_check(&tx, version)
        })();
        if let Err(error) = prepared {
            // SQLite may already have rolled back (FULL/IOERR/NOMEM/BUSY).
            // Confirm autocommit as well as explicit rollback; earlier committed
            // steps and unresolved transaction outcomes remain protected.
            if tx.rollback().is_ok() || conn.is_autocommit() {
                *known_sql_failure = user_version(conn).is_ok_and(|version| version == current);
            }
            return Err(error);
        }
        tx.commit().map_err(|e| migration_err(version, &e))?;
        tracing::info!(version, "applied schema migration");
    }
    Ok(())
}

/// Fails (so the step rolls back) if the step left any dangling foreign key.
fn foreign_key_check(conn: &Connection, version: u32) -> Result<()> {
    let mut stmt = conn
        .prepare("PRAGMA foreign_key_check")
        .map_err(|e| migration_err(version, &e))?;
    let mut rows = stmt.query([]).map_err(|e| migration_err(version, &e))?;
    if let Some(row) = rows.next().map_err(|e| migration_err(version, &e))? {
        let table: String = row.get(0).map_err(|e| migration_err(version, &e))?;
        return Err(StoreError::Migration {
            version,
            reason: format!("foreign_key_check reported violations (first in table `{table}`)"),
        });
    }
    Ok(())
}

fn migration_err(version: u32, err: &rusqlite::Error) -> StoreError {
    StoreError::Migration {
        version,
        reason: err.to_string(),
    }
}

/// Copies a consistent SQLite snapshot, then durably records its publication.
fn backup(
    backups: &mut Backups,
    conn: &Connection,
    path: &Path,
    old: u32,
    target: u32,
) -> Result<PathBuf> {
    let database_bytes = std::fs::metadata(path)?.len();
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let wal_bytes = std::fs::metadata(PathBuf::from(wal)).map_or(0, |m| m.len());
    let started = Instant::now();
    tracing::info!(
        database_bytes,
        wal_bytes,
        from_version = old,
        to_version = target,
        "starting database backup before migration"
    );
    let dest = backups.copy(conn, old)?;
    tracing::info!(backup = %dest.display(), database_bytes, wal_bytes, from_version = old,
        to_version = target, duration_ms = started.elapsed().as_millis(),
        "finished database backup before migration");
    Ok(dest)
}

#[cfg(test)]
fn prune_backups(path: &Path, current: &Path) -> Result<()> {
    let mut backups = Backups::open(path, None)?;
    backups.recover()?;
    backups.retain(current)
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1: Step = Step {
        sql: "CREATE TABLE a (x INTEGER); INSERT INTO a VALUES (1);",
    };
    const V2: Step = Step {
        sql: "ALTER TABLE a ADD COLUMN y INTEGER DEFAULT 7;",
    };
    const BAD_V2: Step = Step {
        sql: "CREATE TABLE b (z); THIS IS NOT SQL;",
    };

    fn open(dir: &tempfile::TempDir) -> (PathBuf, Connection) {
        let path = dir.path().join("t.db");
        let conn = Connection::open(&path).unwrap();
        (path, conn)
    }

    fn legacy_backup_path(path: &Path, version: u32) -> PathBuf {
        let mut name = path.as_os_str().to_owned();
        name.push(format!(".bak-v{version}"));
        PathBuf::from(name)
    }

    #[test]
    fn unregistered_matching_files_are_never_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let (path, _conn) = open(&dir);
        let foreign: Vec<_> = [0, 1, 2, 999]
            .into_iter()
            .map(|version| legacy_backup_path(&path, version))
            .collect();
        for file in &foreign {
            std::fs::write(file, b"operator backup").unwrap();
        }
        prune_backups(&path, &legacy_backup_path(&path, 3)).unwrap();
        for file in foreign {
            assert_eq!(std::fs::read(file).unwrap(), b"operator backup");
        }
    }

    #[test]
    fn foreign_backup_destination_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &[V1]).unwrap();
        let foreign = legacy_backup_path(&path, 1);
        std::fs::write(&foreign, b"operator backup").unwrap();
        run(&mut conn, &path, &[V1, V2]).unwrap();
        assert_eq!(std::fs::read(foreign).unwrap(), b"operator backup");
        assert_eq!(user_version(&conn).unwrap(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn aliased_live_database_and_sidecars_are_never_pruned() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let (path, mut conn) = open(&dir);
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        run(&mut conn, &path, &[V1]).unwrap();
        let mut aliases = Vec::new();
        for (version, suffix) in [(0, ""), (1, "-wal"), (2, "-shm")] {
            let source = PathBuf::from(format!("{}{suffix}", path.display()));
            let alias = legacy_backup_path(&path, version);
            std::fs::hard_link(&source, &alias).unwrap();
            aliases.push((alias, std::fs::read(source).unwrap()));
        }
        // Force every live alias below the unrelated newest candidate.
        std::fs::write(legacy_backup_path(&path, 99), b"foreign").unwrap();
        prune_backups(&path, &legacy_backup_path(&path, 3)).unwrap();
        for (alias, bytes) in aliases {
            assert_eq!(std::fs::read(alias).unwrap(), bytes);
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_live_database_target_is_never_pruned() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let path = dir.path().join("t.db");
        let target = legacy_backup_path(&path, 0);
        let mut conn = Connection::open(&target).unwrap();
        run(&mut conn, &target, &[V1]).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        std::fs::write(legacy_backup_path(&path, 99), b"foreign").unwrap();
        prune_backups(&path, &legacy_backup_path(&path, 3)).unwrap();
        assert!(
            target.exists(),
            "resolved live database must survive retention"
        );
        assert_eq!(user_version(&conn).unwrap(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn publication_preserves_foreign_live_alias_destinations() {
        use std::os::unix::fs::MetadataExt as _;

        for suffix in ["", "-wal", "-shm"] {
            for symlink in [false, true] {
                let dir = tempfile::tempdir_in("/tmp").unwrap();
                let (path, mut conn) = open(&dir);
                conn.pragma_update(None, "journal_mode", "WAL").unwrap();
                conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
                run(&mut conn, &path, &[V1]).unwrap();
                let source = PathBuf::from(format!("{}{suffix}", path.display()));
                let foreign = legacy_backup_path(&path, 1);
                if symlink {
                    std::os::unix::fs::symlink(&source, &foreign).unwrap();
                } else {
                    std::fs::hard_link(&source, &foreign).unwrap();
                }
                let before = std::fs::symlink_metadata(&foreign).unwrap();
                run(&mut conn, &path, &[V1, V2]).unwrap();
                let after = std::fs::symlink_metadata(&foreign).unwrap();
                assert_eq!(
                    (after.dev(), after.ino(), after.file_type().is_symlink()),
                    (before.dev(), before.ino(), symlink),
                    "foreign destination alias changed: {suffix}, symlink={symlink}"
                );
            }
        }
    }

    #[test]
    fn unregistered_legacy_staging_files_are_never_adopted_or_removed() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &[V1]).unwrap();
        let foreign = dir.path().join("t.db.bak-v1.tmp-1-0000000000000001");
        std::fs::write(&foreign, b"unregistered interrupted copy").unwrap();
        run(&mut conn, &path, &[V1, V2]).unwrap();
        assert_eq!(
            std::fs::read(foreign).unwrap(),
            b"unregistered interrupted copy"
        );
    }

    #[test]
    fn empty_database_migrates_without_backup() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &[V1, V2]).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 2);
        assert!(!backup_path(&path, 0).exists());
    }

    #[test]
    fn non_empty_older_database_is_backed_up_then_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        run(&mut conn, &path, &[V1]).unwrap();
        conn.execute("INSERT INTO a VALUES (2)", []).unwrap();
        run(&mut conn, &path, &[V1, V2]).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 2);
        let y: i64 = conn.query_row("SELECT y FROM a", [], |r| r.get(0)).unwrap();
        assert_eq!(y, 7);

        let bak = Connection::open(backup_path(&path, 1)).unwrap();
        assert_eq!(user_version(&bak).unwrap(), 1);
        let n: i64 = bak
            .query_row("SELECT count(*) FROM a", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 2, "backup includes the committed WAL row");
        let integrity: String = bak
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        // The backup predates the v2 column.
        assert!(bak.prepare("SELECT y FROM a").is_err());
    }

    #[test]
    fn successful_migration_keeps_two_backups_and_always_protects_current() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        let steps = [V1, V2, Step { sql: "SELECT 1;" }, Step { sql: "SELECT 2;" }];
        for target in 1..=3 {
            run(&mut conn, &path, &steps[..target]).unwrap();
        }
        // An older backup with a future timestamp must never displace the
        // backup of the migration that just succeeded.
        std::fs::OpenOptions::new()
            .write(true)
            .open(backup_path(&path, 1))
            .unwrap()
            .set_modified(std::time::SystemTime::now() + std::time::Duration::from_hours(24))
            .unwrap();
        run(&mut conn, &path, &steps).unwrap();
        assert!(
            backup_path(&path, 3).is_file(),
            "current backup is protected"
        );
        assert!(
            backup_path(&path, 2).is_file(),
            "highest historical schema version retained regardless of mtime"
        );
        assert!(
            !backup_path(&path, 1).exists(),
            "older schema backup pruned"
        );
        let backup = Connection::open(backup_path(&path, 3)).unwrap();
        assert_eq!(user_version(&backup).unwrap(), 3);
    }

    #[test]
    fn up_to_date_database_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &[V1]).unwrap();
        run(&mut conn, &path, &[V1]).unwrap();
        assert!(!backup_path(&path, 1).exists());
    }

    #[cfg(unix)]
    #[test]
    fn current_store_serves_with_unverifiable_backup_state_but_migration_refuses() {
        use std::os::unix::fs::PermissionsExt as _;

        let mut failures = Vec::new();
        let faults = [
            "corrupt-registry",
            "namespace-mode",
            "missing-namespace",
            "missing-generation",
            "recovery-stage",
            #[cfg(target_os = "macos")]
            "namespace-acl",
        ];
        for fault in faults {
            let dir = tempfile::tempdir_in("/tmp").unwrap();
            let path = std::fs::canonicalize(dir.path()).unwrap().join("fleet.db");
            let config = crate::StoreConfig {
                wal_presize_bytes: 0,
                ..crate::StoreConfig::default()
            };
            drop(crate::Store::open(&path, config.clone()).unwrap());
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE regate_liveness(value BLOB); INSERT INTO regate_liveness VALUES(x'000102ff');").unwrap();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let snapshot = backups.copy(&conn, SCHEMA_VERSION).unwrap();
            backups.retain(&snapshot).unwrap();
            drop(backups);
            let namespace = path.with_file_name("fleet.db.fleet-backup-state");
            let root = path.with_file_name("fleet.db.fleet-backups.json");
            let registry = namespace.join("registry.json");
            let mut kept_snapshot = snapshot.clone();
            let mut kept_registry = registry.clone();
            let mut extra = None;
            match fault {
                "corrupt-registry" => std::fs::write(&registry, b"{interrupted").unwrap(),
                "namespace-mode" => {
                    std::fs::set_permissions(&namespace, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
                "missing-namespace" => {
                    let preserved = dir.path().join("preserved-backups");
                    std::fs::rename(&namespace, &preserved).unwrap();
                    kept_snapshot = preserved.join(snapshot.file_name().unwrap());
                    kept_registry = preserved.join("registry.json");
                }
                "missing-generation" => {
                    #[cfg(target_os = "macos")]
                    let attribute = "com.fleet.backup-generation";
                    #[cfg(not(target_os = "macos"))]
                    let attribute = "user.fleet.backup-generation";
                    let directory = std::fs::File::open(&namespace).unwrap();
                    rustix::fs::fremovexattr(&directory, attribute).unwrap();
                }
                "recovery-stage" => {
                    let mut state: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(&registry).unwrap()).unwrap();
                    state["pin"] = serde_json::Value::Null;
                    state["prune_plan"] = serde_json::Value::Null;
                    state["prune_pending"] = serde_json::json!(false);
                    state["entries"][0]["phase"] = serde_json::json!("copying");
                    let stage = namespace.join(state["entries"][0]["stage"].as_str().unwrap());
                    std::fs::write(&stage, b"foreign interrupted-stage bytes").unwrap();
                    std::fs::write(&registry, serde_json::to_vec(&state).unwrap()).unwrap();
                    extra = Some(stage);
                }
                #[cfg(target_os = "macos")]
                "namespace-acl" => assert!(
                    std::process::Command::new("chmod")
                        .args(["+a", "everyone allow list,search"])
                        .arg(&namespace)
                        .status()
                        .unwrap()
                        .success()
                ),
                _ => unreachable!("unknown liveness fault"),
            }
            let preserved: Vec<_> = [Some(root), Some(kept_snapshot), Some(kept_registry), extra]
                .into_iter()
                .flatten()
                .map(|file| {
                    let bytes = std::fs::read(&file).unwrap();
                    (file, bytes)
                })
                .collect();
            match crate::Store::open(&path, config.clone()) {
                Ok(store) => {
                    let payload: Vec<u8> = store
                        .read_blocking(|c| {
                            Ok(c.query_row("SELECT value FROM regate_liveness", [], |row| {
                                row.get(0)
                            })?)
                        })
                        .unwrap();
                    assert_eq!(payload, [0, 1, 2, 255], "{fault}");
                    drop(store);
                }
                Err(error) => failures.push(format!("{fault}: {error}")),
            }
            for (file, bytes) in &preserved {
                assert_eq!(
                    &std::fs::read(file).unwrap(),
                    bytes,
                    "{fault}: {}",
                    file.display()
                );
            }
            let mut newer: Vec<_> = STEPS.iter().map(|step| Step { sql: step.sql }).collect();
            newer.push(Step {
                sql: "CREATE TABLE regate_newer(value);",
            });
            assert!(
                crate::Store::open_with_steps(&path, &config, &newer).is_err(),
                "unsafe {fault} must refuse migration"
            );
            assert_eq!(user_version(&conn).unwrap(), SCHEMA_VERSION, "{fault}");
            for (file, bytes) in &preserved {
                assert_eq!(
                    &std::fs::read(file).unwrap(),
                    bytes,
                    "migration {fault}: {}",
                    file.display()
                );
            }
            #[cfg(target_os = "macos")]
            if fault == "namespace-acl" {
                assert!(
                    std::process::Command::new("chmod")
                        .arg("-N")
                        .arg(&namespace)
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
        assert!(
            failures.is_empty(),
            "current-schema service failed: {failures:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn current_store_defers_legacy_upgrade_until_a_copy_is_required() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let path = std::fs::canonicalize(dir.path()).unwrap().join("fleet.db");
        let config = crate::StoreConfig {
            wal_presize_bytes: 0,
            ..crate::StoreConfig::default()
        };
        drop(crate::Store::open(&path, config.clone()).unwrap());
        let root = path.with_file_name("fleet.db.fleet-backups.json");
        let namespace = path.with_file_name("fleet.db.fleet-backup-state");
        let legacy =
            br#"{"format":1,"entries":[],"pin":null,"prune_pending":false,"prune_plan":null}"#;
        std::fs::write(&root, legacy).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o600)).unwrap();
        drop(crate::Store::open(&path, config.clone()).unwrap());
        assert_eq!(
            std::fs::read(&root).unwrap(),
            legacy,
            "current schema must keep legacy bytes and downgrade compatibility"
        );
        assert!(
            !namespace.exists(),
            "create=false must not allocate or require xattrs"
        );
        let mut newer: Vec<_> = STEPS.iter().map(|step| Step { sql: step.sql }).collect();
        newer.push(Step {
            sql: "CREATE TABLE regate_upgrade(value);",
        });
        drop(crate::Store::open_with_steps(&path, &config, &newer).unwrap());
        assert!(std::fs::read(&root).unwrap().starts_with(legacy));
        assert_eq!(
            std::fs::read(namespace.join("legacy-v1.json")).unwrap(),
            legacy
        );
        assert!(namespace.join(format!(".bak-v{SCHEMA_VERSION}")).exists());
    }

    #[test]
    fn newer_database_is_refused_and_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        conn.pragma_update(None, "user_version", 9).unwrap();
        let err = run(&mut conn, &path, &[V1]).unwrap_err();
        assert!(
            matches!(
                err,
                StoreError::SchemaTooNew {
                    found: 9,
                    supported: 1
                }
            ),
            "{err:?}"
        );
        assert!(is_empty(&conn).unwrap());
    }

    #[test]
    fn person_send_migrates_a_copy_without_backfilling_keys() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut old) = open(&dir);
        let previous = &STEPS[..PERSON_WAKE_VERSION - 1];
        run(&mut old, &path, previous).unwrap();
        old.execute_batch(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at)
             VALUES (X'01', X'01', 'fake', 'parked', '{}', 0, 0);
             INSERT INTO broker_delivery_owner_operations
             (operation_id, session_id, session_incarnation, kind, outcome)
             VALUES (X'02', X'01', 1, 'claim_wake', 'input_committed'),
                    (X'03', X'01', 1, 'accept_input', 'input_committed');",
        )
        .unwrap();
        drop(old);
        let copy = dir.path().join("copy.db");
        std::fs::copy(&path, &copy).unwrap();
        let reopen = || drop(crate::Store::open(&copy, crate::StoreConfig::default()).unwrap());
        reopen();
        let conn = Connection::open(&copy).unwrap();
        let retained = || {
            conn.query_row(
                "SELECT count(*) = 2
                 FROM broker_delivery_owner_operations
                 WHERE operation_id IN (X'02', X'03') AND outcome = 'input_committed'
                   AND person_key IS NULL AND person_request IS NULL AND person_turn IS NULL
                   AND person_ended_at IS NULL AND person_verdict IS NULL",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        };
        assert!(retained());
        for ended in [Some(1_i64), None] {
            conn.execute(
                "UPDATE broker_delivery_owner_operations SET person_key = zeroblob(32),
                 person_request = zeroblob(32), person_turn = zeroblob(16), person_ended_at = ?1
                 WHERE operation_id = X'02'",
                [ended],
            )
            .unwrap();
            reopen();
            assert_eq!(retained(), ended.is_some());
        }
        conn.execute("DELETE FROM sessions WHERE id = X'01'", [])
            .unwrap();
        assert!(retained());
        assert_eq!(
            user_version(&Connection::open(path).unwrap()).unwrap(),
            version_of(previous)
        );
    }

    #[test]
    fn extension_state_upgrade_marks_existing_lists_and_refuses_old_readers() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &STEPS[..39]).unwrap();
        conn.execute_batch(
            "INSERT INTO sessions(id,root_id,harness,state,data,created_at,last_active_at)
             VALUES (zeroblob(16),zeroblob(16),'claude','idle','{}',1,1);
             INSERT INTO plugins VALUES ('notes','{}',1),('tasks','{}',1);
             INSERT INTO extension_state(session,plugin,revision,data,digest)
             SELECT zeroblob(16),name,3,X'01',zeroblob(32) FROM plugins;",
        )
        .unwrap();
        run(&mut conn, &path, STEPS).unwrap();
        let marks: i64 = conn.query_row(
            "SELECT count(DISTINCT mark) FROM extension_state WHERE length(mark)=16 AND revision=3 AND data=X'01'",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(marks, 2);
        drop(conn);
        assert!(matches!(
            crate::Store::open_with_steps(&path, &crate::StoreConfig::default(), &STEPS[..39]),
            Err(StoreError::SchemaTooNew { supported: 39, .. })
        ));
    }

    #[test]
    fn older_store_reader_refuses_the_extension_approval_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet.db");
        let config = crate::StoreConfig::default();
        drop(crate::Store::open_with_steps(&path, &config, STEPS).unwrap());
        let opened = crate::Store::open_with_steps(&path, &config, &STEPS[..37]);
        assert!(matches!(
            opened,
            Err(StoreError::SchemaTooNew { supported: 37, .. })
        ));
    }

    #[test]
    fn extension_approval_upgrade_preserves_choices_and_runs_once() {
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &STEPS[..37]).unwrap();
        let entry = json!({
            "name":"notes", "root":"first", "layouts":[], "added_at":1,
            "source":{"kind":"path", "path":"notes"},
            "inventory":{"extension":{"id":"notes", "executable":true, "grants":[]}}
        });
        let publish = |db: &Connection| {
            db.execute(
                "INSERT INTO plugins VALUES ('notes', ?1, 1)",
                [entry.to_string()],
            )
            .unwrap();
            crate::plugins::get(db, "notes").unwrap().unwrap()
        };
        let original = publish(&conn);
        let mut record = json!({
            "generation":7, "selection":{"enabled":["other"], "mcp_servers":["tools"], "extensions":[
                {"id":"notes", "digest":"first", "mode":"declared", "grants":[]},
                {"id":"second", "digest":"next", "mode":"stamped_declared", "grants":[],
                 "changed_at":12, "origin":"cli", "seen":true, "extra":{"items":[1,2]}}
            ]}
        });
        let insert = |scope: &str, id: u8, data: &serde_json::Value| {
            conn.execute(
                "INSERT INTO plugin_selections VALUES (?1, ?2, ?3, 0)",
                rusqlite::params![scope, [id; 16], data.to_string()],
            )
            .unwrap();
        };
        insert("session", 1, &record);
        insert("project", 2, &record);
        let ordinary = json!({"generation":3, "selection":{"enabled":["notes"]}});
        insert("session", 3, &ordinary);
        let mut stale = record.clone();
        for approval in stale["selection"]["extensions"].as_array_mut().unwrap() {
            approval["stale"] = json!(true);
        }
        insert("project", 4, &stale);
        let read = |db: &Connection, id: u8| -> serde_json::Value {
            let text: String = db
                .query_row(
                    "SELECT data FROM plugin_selections WHERE scope_id=?1",
                    [[id; 16]],
                    |row| row.get(0),
                )
                .unwrap();
            serde_json::from_str(&text).unwrap()
        };
        let matches = |db: &Connection, id, plugin: &fleet_core::plugins::PluginEntry| {
            let row: fleet_core::plugins::SelectionRecord =
                serde_json::from_value(read(db, id)).unwrap();
            row.selection.extensions[0].matches(plugin)
        };
        assert!(matches(&conn, 1, &original));
        conn.execute("DELETE FROM plugins", []).unwrap();
        run(&mut conn, &path, STEPS).unwrap();
        let restored = publish(&conn);
        assert_eq!(read(&conn, 3), ordinary);
        assert_eq!(read(&conn, 4), stale);
        stale["generation"] = json!(8);
        for id in [1, 2] {
            assert!(!matches(&conn, id, &restored), "old approval still matches");
            assert_eq!(read(&conn, id), stale);
        }
        record["generation"] = json!(9);
        conn.execute(
            "UPDATE plugin_selections SET data=?1 WHERE scope_id=?2",
            rusqlite::params![record.to_string(), [1_u8; 16]],
        )
        .unwrap();
        drop(conn);
        let mut reopened = Connection::open(&path).unwrap();
        run(&mut reopened, &path, STEPS).unwrap();
        assert!(matches(&reopened, 1, &restored));
        assert_eq!(read(&reopened, 1), record);
        assert_eq!(read(&reopened, 2), stale);
    }

    #[test]
    fn extension_approval_upgrade_retries_after_a_failed_write() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &STEPS[..37]).unwrap();
        conn.execute_batch(
            r#"INSERT INTO plugin_selections VALUES ('project', zeroblob(16),
                '{"selection":{"extensions":[{"id":"notes","digest":"first","mode":"declared","grants":[]}]}}', 0);
               INSERT INTO plugin_selections SELECT 'session', scope_id, data, 0 FROM plugin_selections;
               CREATE TRIGGER stop_upgrade AFTER UPDATE ON plugin_selections
               WHEN NEW.scope='session' BEGIN SELECT raise(ABORT,'stop upgrade'); END;"#,
        ).unwrap();
        assert!(matches!(
            run(&mut conn, &path, STEPS),
            Err(StoreError::Migration { version: 38, .. })
        ));
        assert_eq!(user_version(&conn).unwrap(), 37);
        for (_, _, row) in crate::plugins::selections(&conn).unwrap() {
            assert_eq!(row.generation, 0);
            assert!(!row.selection.extensions[0].stale);
        }
        conn.execute_batch("DROP TRIGGER stop_upgrade").unwrap();
        run(&mut conn, &path, STEPS).unwrap();
        let rows = crate::plugins::selections(&conn).unwrap();
        assert_eq!(rows.len(), 2);
        for (_, _, row) in rows {
            assert_eq!(row.generation, 1);
            assert!(row.selection.extensions[0].stale);
        }
    }

    #[test]
    fn older_store_reader_refuses_the_retry_wait_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet.db");
        let config = crate::StoreConfig::default();
        drop(crate::Store::open_with_steps(&path, &config, STEPS).unwrap());
        let opened = crate::Store::open_with_steps(&path, &config, &STEPS[..34]);
        assert!(matches!(opened, Err(StoreError::SchemaTooNew { .. })));
        assert!(matches!(
            opened,
            Err(StoreError::SchemaTooNew { found, supported: 34 }) if found == SCHEMA_VERSION
        ));
        let conn = Connection::open(&path).unwrap();
        assert_eq!(user_version(&conn).unwrap(), SCHEMA_VERSION);
        assert!(!is_empty(&conn).unwrap());
    }

    #[test]
    fn older_store_reader_opens_a_compatible_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fleet.db");
        let config = crate::StoreConfig::default();
        let compatible = &STEPS[..34];
        drop(crate::Store::open_with_steps(&path, &config, compatible).unwrap());
        let opened = crate::Store::open_with_steps(&path, &config, compatible);
        assert!(opened.is_ok());
        assert_eq!(opened.unwrap().read_blocking(user_version).unwrap(), 34);
    }

    #[test]
    fn failing_step_rolls_back_and_keeps_old_version() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &[V1]).unwrap();
        let err = run(&mut conn, &path, &[V1, BAD_V2]).unwrap_err();
        assert!(
            matches!(err, StoreError::Migration { version: 2, .. }),
            "{err:?}"
        );
        assert_eq!(user_version(&conn).unwrap(), 1);
        assert!(
            conn.prepare("SELECT * FROM b").is_err(),
            "partial DDL must roll back"
        );
        assert!(backup_path(&path, 1).exists());
    }

    #[test]
    fn foreign_key_violation_rolls_back_and_restores_enforcement() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        let p = Step {
            sql: "CREATE TABLE p (id INTEGER PRIMARY KEY); \
                  CREATE TABLE c (pid INTEGER REFERENCES p(id));",
        };
        let bad = Step {
            sql: "INSERT INTO c VALUES (42);",
        };
        let err = run(&mut conn, &path, &[p, bad]).unwrap_err();
        assert!(
            matches!(err, StoreError::Migration { version: 2, .. }),
            "{err:?}"
        );
        assert_eq!(
            user_version(&conn).unwrap(),
            1,
            "step 1 committed, step 2 rolled back"
        );
        let n: i64 = conn
            .query_row("SELECT count(*) FROM c", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
        let fk: i64 = conn
            .pragma_query_value(None, "foreign_keys", |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1);
    }

    #[test]
    fn shipped_schema_applies_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, STEPS).unwrap();
        assert_eq!(user_version(&conn).unwrap(), SCHEMA_VERSION);
    }

    #[test]
    fn migration_order_preserves_the_shipped_turn_input_schema() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        let mut shipped: Vec<_> = STEPS[..21]
            .iter()
            .map(|step| Step { sql: step.sql })
            .collect();
        shipped.push(Step {
            sql: include_str!("migrations/0022_turn_inputs.sql"),
        });
        run(&mut conn, &path, &shipped).unwrap();
        conn.execute_batch(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at)
             VALUES (X'01', X'01', 'codex', 'parked', '{}', 0, 0);
             INSERT INTO turn_inputs VALUES (X'01', 0, 0, X'02', X'03', X'04');",
        )
        .unwrap();

        run(&mut conn, &path, &STEPS[..27]).unwrap();
        assert!(user_version(&conn).unwrap() >= 27);
        let cutover_installed: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'broker_delivery_turn_owners')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            !cutover_installed,
            "0027 must not install cutover ownership"
        );
        conn.execute_batch(
            "INSERT INTO session_forks (child, source, source_data)
             VALUES (X'05', X'01', '{}');
             INSERT INTO session_fork_inputs (session_id, after_seq, n, turn_id, echo_id, data)
             VALUES (X'05', 0, 0, X'02', X'03', X'06');",
        )
        .unwrap();

        run(&mut conn, &path, &STEPS[..28]).unwrap();

        assert!(user_version(&conn).unwrap() >= 28);
        let reservation_installed: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'acp_new_reservations')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!reservation_installed);

        let record: Vec<u8> = conn
            .query_row(
                "SELECT data FROM turn_inputs WHERE session_id = X'01'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(record, [4]);
        conn.prepare("SELECT reap_confirmed FROM session_forks")
            .unwrap();
        conn.prepare(
            "SELECT native_started, process_exited, write_failed FROM session_history_pending",
        )
        .unwrap();
        conn.prepare("SELECT native_end, transcript_seq FROM turns")
            .unwrap();
        let fork_input: Vec<u8> = conn
            .query_row(
                "SELECT data FROM session_fork_inputs WHERE session_id = X'05'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(fork_input, [6]);
        conn.prepare("SELECT session_incarnation, revision FROM broker_delivery_turn_owners")
            .unwrap();
        assert!(
            conn.prepare("SELECT generation FROM session_dispatch_repair_fences")
                .is_err()
        );
        conn.execute_batch(
            "INSERT INTO session_history_pending (session_id, turn_id, process_exited, write_failed, process_pid, process_start_time)
             VALUES (X'01', NULL, 1, 1, 42, X'1100000000000000'), (X'01', X'04', 0, 0, NULL, NULL), (X'01', X'07', 1, 2, NULL, NULL);
             INSERT INTO session_dispatch_unconfirmed (session_id, turn_id, native_harness, native_id)
             VALUES (X'01', X'04', '{\"kind\":\"acp\"}', 'synthetic-dispatch');",
        ).unwrap();
        run(&mut conn, &path, STEPS).unwrap();
        assert!(user_version(&conn).unwrap() >= 30);
        conn.prepare("SELECT generation FROM session_dispatch_repair_fences")
            .unwrap();
        assert_acp_reservation_schema(&conn);
        let legacy_fork_unowned: bool = conn
            .query_row(
                "SELECT acp_fork_attempt IS NULL AND acp_fork_source IS NULL AND acp_late_cleanup = 0
                 FROM session_forks WHERE child = X'05'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(legacy_fork_unowned);
        let rows = conn.prepare(
            "SELECT hex(turn_id), process_exited, write_failed, process_pid, hex(process_start_time), length(repair_generation), repair_disposition
             FROM session_history_pending ORDER BY rowid",
        ).unwrap().query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?,
            row.get::<_, u32>(2)?, row.get::<_, Option<u32>>(3)?, row.get::<_, String>(4)?, row.get::<_, u32>(5)?, row.get::<_, bool>(6)?)))
        .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(
            rows,
            [
                (
                    String::new(),
                    true,
                    1,
                    Some(42),
                    "1100000000000000".into(),
                    16,
                    false
                ),
                ("04".into(), false, 0, None, String::new(), 16, false),
                ("07".into(), true, 2, None, String::new(), 16, false),
            ]
        );
        let native: String = conn
            .query_row(
                "SELECT native_id FROM session_dispatch_unconfirmed",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(native, "synthetic-dispatch");
    }

    fn assert_acp_reservation_schema(conn: &Connection) {
        conn.prepare(
            "SELECT session_id, attempt_id, agent, store, endpoint FROM acp_new_reservations",
        )
        .unwrap();
        conn.prepare(
            "SELECT session_id, attempt_id, agent, store, endpoint, native_id FROM acp_abandoned_news",
        )
        .unwrap();
    }

    #[test]
    fn migration_upgrades_dispatch_repair_v29_to_acp_reservations() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &STEPS[..29]).unwrap();
        assert!(user_version(&conn).unwrap() >= 29);
        conn.prepare("SELECT generation FROM session_dispatch_repair_fences")
            .unwrap();
        assert!(
            conn.prepare("SELECT session_id FROM acp_new_reservations")
                .is_err()
        );

        run(&mut conn, &path, STEPS).unwrap();
        assert!(user_version(&conn).unwrap() >= 30);
        assert_acp_reservation_schema(&conn);
        conn.prepare("SELECT generation FROM session_dispatch_repair_fences")
            .unwrap();
    }

    #[test]
    fn dispatch_checkpoint_upgrade_preserves_0024_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut conn) = open(&dir);
        run(&mut conn, &path, &STEPS[..24]).unwrap();
        conn.execute_batch(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at)
             VALUES (X'01', X'01', 'claude', 'parked', '{}', 0, 0),
                    (X'02', X'02', 'acp', 'parked', '{}', 0, 0);
             INSERT INTO session_history_pending (session_id, turn_id)
             VALUES (X'01', NULL), (X'02', X'03');",
        )
        .unwrap();
        run(&mut conn, &path, &STEPS[..25]).unwrap();
        conn.execute_batch(
            "INSERT INTO session_history_pending (session_id, turn_id)
             VALUES (X'01', X'04'), (X'02', X'05');
             INSERT INTO session_dispatch_unconfirmed (session_id, turn_id, native_harness, native_id)
             VALUES (X'01', X'06', '{\"kind\":\"acp\"}', 'synthetic-first'),
                    (X'01', X'07', '{\"kind\":\"acp\"}', 'synthetic-second');",
        )
        .unwrap();
        run(&mut conn, &path, STEPS).unwrap();
        let evidence = conn
            .prepare(
                "SELECT hex(turn_id) FROM session_history_pending ORDER BY session_id, turn_id",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(evidence, ["", "04", "03", "05"]);
        let legacy_owner: (Option<u32>, Option<[u8; 8]>, bool) = conn.query_row(
            "SELECT process_pid, process_start_time, process_exited FROM session_history_pending \
             WHERE session_id = X'01' AND turn_id IS NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        assert_eq!(legacy_owner, (None, None, false));
        let conversations = conn
            .prepare("SELECT native_id FROM session_dispatch_unconfirmed ORDER BY turn_id")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(conversations, ["synthetic-first", "synthetic-second"]);
    }
}
