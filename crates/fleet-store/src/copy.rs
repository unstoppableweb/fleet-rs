//! A copy of the database, made by the daemon itself (ARCHITECTURE §5):
//! `VACUUM INTO` on a read-only connection of its own, so no pooled read and no
//! write waits for it. The path is built here, never by a caller.

use std::fs::{self, DirBuilder, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fleet_core::Timestamp;
use fleet_core::store_copy::StoreCopy;
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags};
use tracing::{info, warn};

use crate::config::Counters;
use crate::error::{Result, StoreError};

/// MB that stay free on the disk beside the copy.
const FREE: u64 = 20_000;
/// Largest log of the database in MB, at the start of a copy and while it runs:
/// the log cannot start over before the copy lets go of its view.
const LOG_START: u64 = 128;
const LOG: u64 = 4_000;

/// Makes and shows the one copy, `copies/fleet.db` beside the database.
#[derive(Debug, Default)]
pub struct Copier {
    pub(crate) db: PathBuf,
    pub(crate) counters: Arc<Counters>,
    /// Set once, when the store closes.
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) failed: Mutex<Option<(String, Timestamp)>>,
}

impl Copier {
    fn path(&self) -> PathBuf {
        self.db.with_file_name("copies").join("fleet.db")
    }

    /// The finished copy and the last failure.
    pub fn status(&self) -> StoreCopy {
        let file = fs::metadata(self.path()).ok();
        let (failed, failed_at) = self.failed.lock().clone().unzip();
        let date = |file: &fs::Metadata| file.modified().ok()?.duration_since(UNIX_EPOCH).ok();
        let millis = |date: Duration| i64::try_from(date.as_millis()).unwrap_or(i64::MAX);
        StoreCopy {
            taken_at: file
                .as_ref()
                .and_then(date)
                .map(|date| Timestamp(millis(date))),
            bytes: file.as_ref().map(fs::Metadata::len),
            path: file.map(|_| self.path().display().to_string()),
            failed,
            failed_at,
        }
    }

    /// Ends a running copy and waits for that; no other one starts.
    pub(crate) fn end(&self) {
        self.stop.store(true, Relaxed);
        drop(self.counters.copying.lock());
    }

    /// Removes what is left of a copy that did not finish. Refuses a `copies`
    /// that is not a private folder, and leaves it as it is.
    #[cfg_attr(
        not(unix),
        expect(
            clippy::unnecessary_wraps,
            reason = "Unix checks the folder before cleaning"
        )
    )]
    pub(crate) fn clean(&self) -> Result<()> {
        let folder = self.db.with_file_name("copies");
        if fs::symlink_metadata(&folder).is_err() {
            return Ok(());
        }
        #[cfg(unix)]
        crate::backup::private_folder(&folder).map_err(|error| {
            let must = "must be a folder of this user with mode 0700, and no link";
            StoreError::Refused(format!("`copies` in the data folder {must} ({error})"))
        })?;
        for end in ["db.part", "db.part-journal"] {
            let _ = fs::remove_file(self.path().with_extension(end));
        }
        Ok(())
    }

    /// Makes a copy. This takes minutes: call it from `spawn_blocking`.
    /// `look` runs again and again in that time.
    pub fn copy(&self, look: impl FnMut() + Send + 'static) -> Result<()> {
        self.alone(|| self.write(FREE, LOG, look, File::sync_all))
    }

    /// Runs `copy` when no other one runs. Its failure is stored, and its success
    /// clears an older one.
    pub fn alone(&self, copy: impl FnOnce() -> Result<()>) -> Result<()> {
        let Some(_running) = self.counters.copying.try_lock() else {
            return Err(StoreError::CopyRuns);
        };
        let made = copy();
        *self.failed.lock() = made.as_ref().err().map(|error| {
            warn!(%error, "no new copy of the store");
            (error.to_string(), Timestamp::now())
        });
        made
    }

    /// Under the lock. `look` runs before each look at the limits: tests wait in it.
    fn write(
        &self,
        min_free: u64,
        max_log: u64,
        mut look: impl FnMut() + Send + 'static,
        sync: fn(&File) -> io::Result<()>,
    ) -> Result<()> {
        if self.stop.load(Relaxed) {
            return Err(StoreError::Closed);
        }
        self.clean()?; // before the look at the free disk
        let db = self.db.display().to_string();
        let size = mb(&db);
        room(&db, size + size / 5 + min_free, LOG_START)?;
        let read_only = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let mut conn = Connection::open_with_flags(&db, read_only)?;

        let reason = Arc::new(Mutex::new(None));
        let (stop, told) = (Arc::clone(&self.stop), Arc::clone(&reason));
        let mut looked: Option<Instant> = None;
        let ends = move || {
            look();
            if stop.load(Relaxed) {
                return true;
            }
            if looked.is_some_and(|at| at.elapsed() < Duration::from_secs(1)) {
                return false;
            }
            looked = Some(Instant::now());
            *told.lock() = room(&db, min_free, max_log).err();
            told.lock().is_some()
        };
        conn.progress_handler(1000, Some(ends))?;
        let done = self.path();
        let part = done.with_extension("db.part");
        make_private(&part)?;
        info!(mb = size, "copy of the store started");
        let (clock, taken_at) = (Instant::now(), SystemTime::now());
        let made = conn.execute("VACUUM INTO ?1", [part.to_str()]);
        let log_mb = mb(self.db.with_extension("db-wal")); // it can shrink after the drop
        drop(conn);
        let made = made.map_err(StoreError::from).and_then(|_| {
            let file = File::open(&part)?;
            file.set_modified(taken_at)?;
            sync(&file)?;
            #[cfg(unix)]
            crate::backup::private_folder(&self.db.with_file_name("copies"))?;
            Ok(fs::rename(&part, &done)?)
        });
        if let Err(error) = made {
            let _ = self.clean();
            return Err(reason.lock().take().unwrap_or(error));
        }
        let seconds = clock.elapsed().as_secs();
        info!(path = %done.display(), mb = mb(&done), log_mb, seconds, "copy of the store finished");
        Ok(())
    }
}

/// Whether the disk has `need` MB free and the log has at most `max_log` MB.
fn room(db: &str, need: u64, max_log: u64) -> Result<()> {
    let (free, log) = (free_mb(db)?, mb(format!("{db}-wal")));
    if free >= need && log <= max_log {
        return Ok(());
    }
    Err(StoreError::Refused(format!(
        "a copy needs {need} MB free on the disk, and {free} MB are free; \
         the log has {log} MB, and at most {max_log} MB are allowed"
    )))
}

/// SQLite writes into the empty file, so no byte is ever in a public one.
fn make_private(part: &Path) -> io::Result<()> {
    let (mut folder, mut file) = (DirBuilder::new(), File::options());
    #[cfg(unix)]
    {
        std::os::unix::fs::DirBuilderExt::mode(&mut folder, 0o700);
        std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o600);
    }
    folder.recursive(true).create(part.with_file_name(""))?;
    file.write(true).create_new(true).open(part).map(drop)
}

fn mb(path: impl AsRef<Path>) -> u64 {
    fs::metadata(path).map_or(0, |file| file.len() / 1_000_000)
}

#[cfg(unix)]
fn free_mb(path: &str) -> io::Result<u64> {
    let disk = rustix::fs::statvfs(path)?;
    Ok(disk.f_bavail.saturating_mul(disk.f_frsize) / 1_000_000)
}

#[cfg(not(unix))]
fn free_mb(_: &str) -> io::Result<u64> {
    Err(io::Error::other("no copy of the store on Windows"))
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(clippy::unwrap_used, reason = "test setup and assertions")]

    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::mpsc;

    use super::*;

    /// 20,000 rows, all in the log (about 3 MB). Keep the connection open.
    fn fill(dir: &Path) -> (Connection, Copier) {
        let db = dir.canonicalize().unwrap().join("fleet.db");
        let live = Connection::open(&db).unwrap();
        let sql = "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; \
             CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT, pad BLOB); \
             WITH RECURSIVE s(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM s WHERE n<20000) \
             INSERT INTO t SELECT n, 'old', zeroblob(100) FROM s;";
        live.execute_batch(sql).unwrap();
        let rest = Copier::default();
        (live, Copier { db, ..rest })
    }

    fn folder(dir: &Path, name: &str, mode: u32) -> PathBuf {
        let folder = dir.join(name);
        fs::create_dir(&folder).unwrap();
        fs::set_permissions(&folder, fs::Permissions::from_mode(mode)).unwrap();
        folder
    }

    fn names(dir: &Path) -> Vec<String> {
        let files = fs::read_dir(dir.join("copies")).unwrap();
        let name = |file: io::Result<fs::DirEntry>| file.unwrap().file_name();
        files.map(|f| name(f).into_string().unwrap()).collect()
    }

    #[test]
    fn a_copy_is_private_and_shows_its_start_while_a_writer_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let (live, copier) = fill(dir.path());
        let (entered, inside) = mpsc::channel();
        let (go, paused) = mpsc::channel::<()>();
        let look = move || {
            let _ = entered.send(Timestamp::now());
            let _ = paused.recv();
        };
        let looked_at = std::thread::scope(|scope| {
            let copy = scope.spawn(|| copier.alone(|| copier.write(0, LOG, look, File::sync_all)));
            let at = inside.recv().unwrap();
            assert_eq!(copier.status().path, None, "not finished");
            let sql = "DELETE FROM t WHERE k > 9000; UPDATE t SET v = 'new'; \
                 PRAGMA wal_checkpoint(PASSIVE);";
            live.execute_batch(sql).unwrap();
            let second = copier.copy(|| ()).unwrap_err().to_string();
            assert_eq!(second, "a copy of the store runs");
            assert_eq!(copier.status().failed, None, "no failure to show");
            drop(go);
            copy.join().unwrap().unwrap();
            at
        });
        assert_eq!(names(dir.path()), ["fleet.db"]);
        let status = copier.status();
        assert!(status.taken_at.unwrap() <= looked_at, "the start");
        let path = PathBuf::from(status.path.unwrap());
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let modes = || (mode(path.parent().unwrap()), mode(&path));
        assert_eq!(modes(), (0o700, 0o600));
        let copy = Connection::open(&path).unwrap();
        let text = |sql| copy.query_row(sql, [], |row| row.get::<_, String>(0));
        assert_eq!(text("PRAGMA quick_check").unwrap(), "ok");
        assert_eq!(text("PRAGMA journal_mode").unwrap(), "delete");
        let rows = text("SELECT count(*) || ' ' || sum(v = 'old') FROM t").unwrap();
        assert_eq!(rows, "20000 20000");

        // The next copy replaces the file under a reader, which reads on.
        let mut all = copy.prepare("SELECT v FROM t").unwrap();
        let mut old = all.query_map([], |row| row.get::<_, String>(0)).unwrap();
        assert_eq!(old.next().unwrap().unwrap(), "old");
        copier.write(0, LOG, || (), File::sync_all).unwrap();
        assert_eq!(old.filter(|v| v.as_ref().unwrap() == "old").count(), 19_999);
        assert_eq!(modes(), (0o700, 0o600));
        let copy = Connection::open(&path).unwrap();
        let new: i64 = copy
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(new, 9000);
    }

    #[test]
    fn two_requests_that_come_together_give_one_copy_and_no_failure() {
        let (copier, gate) = (Copier::default(), Mutex::new(Some(())));
        let (both, (tell, told)) = (std::sync::Barrier::new(2), mpsc::channel());
        std::thread::scope(|scope| {
            let held = gate.lock();
            for _ in 0..2 {
                let (copier, gate, both, tell) = (&copier, &gate, &both, tell.clone());
                let copy = move || gate.lock().ok_or(StoreError::Full);
                scope.spawn(move || {
                    both.wait();
                    tell.send(copier.alone(copy)).unwrap();
                });
            }
            // The copy waits at the gate, so the first answer is the refusal.
            assert!(matches!(told.recv().unwrap(), Err(StoreError::CopyRuns)));
            assert_eq!(copier.status().failed, None);
            drop(held);
            told.recv().unwrap().unwrap();
        });
    }

    #[test]
    fn a_limit_refuses_or_ends_a_copy_and_the_finished_one_stays() {
        let dir = tempfile::tempdir().unwrap();
        let (_live, copier) = fill(dir.path());
        copier.write(0, LOG, || (), File::sync_all).unwrap();
        let finished = copier.status();
        let refused = copier
            .write(1 << 60, LOG, || (), File::sync_all)
            .unwrap_err()
            .to_string();
        let need = "a copy needs 1152921504606846976 MB free on the disk, and ";
        assert!(refused.contains(need), "{refused}");
        let numbers = refused
            .split(' ')
            .filter(|word| word.parse::<u64>().is_ok());
        assert_eq!(numbers.count(), 4, "{refused}");
        let ended = copier
            .write(0, 0, || (), File::sync_all)
            .unwrap_err()
            .to_string();
        assert!(ended.contains("at most 0 MB are allowed"), "{ended}");
        assert_eq!(names(dir.path()), ["fleet.db"]);
        assert!(finished.path.is_some());
        assert_eq!(copier.status(), finished);
        copier.alone(|| Err(StoreError::Full)).unwrap_err();
        copier.alone(|| Ok(())).unwrap();
        assert_eq!(copier.status(), finished, "a good copy clears the failure");
    }

    #[test]
    fn a_copy_that_fails_late_leaves_no_part_file_and_the_next_one_works() {
        let dir = tempfile::tempdir().unwrap();
        let (_live, copier) = fill(dir.path());
        let good = || copier.write(0, LOG, || (), File::sync_all);
        let sync = |_: &File| Err::<(), _>(io::Error::other("no sync"));
        let failed = copier.write(0, LOG, || (), sync).unwrap_err();
        assert_eq!(failed.to_string(), "io error: no sync");
        assert_eq!(names(dir.path()).len(), 0, "after the sync failed");
        good().unwrap();

        // A file cannot replace a folder.
        fs::remove_file(copier.path()).unwrap();
        fs::create_dir(copier.path()).unwrap();
        assert!(matches!(good(), Err(StoreError::Io(_))));
        assert_eq!(names(dir.path()), ["fleet.db"], "after the rename failed");
        fs::remove_dir(copier.path()).unwrap();
        good().unwrap();

        let part = copier.path().with_extension("db.part");
        fs::write(part, "left").unwrap();
        let refused = copier.write(1 << 60, LOG, || (), File::sync_all);
        assert!(matches!(refused, Err(StoreError::Refused(_))));
        assert_eq!(names(dir.path()), ["fleet.db"], "gone before the look");
    }

    #[test]
    fn a_link_in_place_of_the_folder_is_refused_and_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let (_live, copier) = fill(dir.path());
        let other = folder(dir.path(), "other", 0o700);
        fs::write(other.join("fleet.db.part"), "mine").unwrap();
        std::os::unix::fs::symlink(&other, dir.path().join("copies")).unwrap();
        let refused = copier.copy(|| ()).unwrap_err().to_string();
        assert!(refused.contains("mode 0700, and no link"), "{refused}");
        assert_eq!(copier.status().failed, Some(refused));
        assert!(dir.path().join("copies").is_symlink());
        assert_eq!(names(dir.path()), ["fleet.db.part"], "nothing deleted");
    }

    #[test]
    fn a_folder_with_a_wider_mode_is_refused_and_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let (_live, copier) = fill(dir.path());
        let copies = folder(dir.path(), "copies", 0o755);
        fs::write(copies.join("fleet.db.part"), "mine").unwrap();
        let refused = copier.copy(|| ()).unwrap_err().to_string();
        assert!(refused.contains("mode 0700, and no link"), "{refused}");
        assert_eq!(copier.status().failed, Some(refused));
        let mode = fs::metadata(&copies).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755, "not changed");
        assert_eq!(names(dir.path()), ["fleet.db.part"], "nothing deleted");
    }

    #[tokio::test]
    async fn a_start_and_the_close_of_the_store_leave_no_half_copy() {
        let dir = tempfile::tempdir().unwrap();
        folder(dir.path(), "copies", 0o700);
        for left in ["fleet.db", "fleet.db.part", "fleet.db.part-journal"] {
            fs::write(dir.path().join("copies").join(left), "left").unwrap();
        }
        let (db, config) = (dir.path().join("fleet.db"), crate::StoreConfig::default());
        let (store, _issuer) = crate::Store::open_with_broker_reservations(db, &config).unwrap();
        assert_eq!(names(dir.path()), ["fleet.db"], "after a start");

        let _live = fill(dir.path());
        let (entered, inside) = mpsc::channel();
        let stop = Arc::clone(&store.copier().stop);
        let look = move || {
            let _ = entered.send(());
            while !stop.load(Relaxed) {
                std::thread::yield_now();
            }
        };
        let (open, one) = (store.clone(), store.clone());
        let copy = move || one.copier().write(0, LOG, look, File::sync_all);
        let copy = std::thread::spawn(move || open.copier().alone(copy));
        inside.recv().unwrap();
        let open = store.clone();
        store.close().await.unwrap();
        assert!(!open.copier().counters.copying.is_locked());
        assert!(copy.join().unwrap().is_err());
        assert_eq!(names(dir.path()), ["fleet.db"], "after the close");
        assert!(matches!(open.copier().copy(|| ()), Err(StoreError::Closed)));
        assert!(open.copier().status().failed.is_some());
    }
}
