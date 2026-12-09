//! Startup metadata must never block a readiness timeout.
#[cfg(unix)]
use std::io::Write as _;
#[cfg(unix)]
use std::sync::mpsc;
#[cfg(unix)]
use std::time::Duration;

use crate::Paths;

#[cfg(unix)]
#[test]
fn fifo_startup_marker_is_ignored_without_blocking() {
    let home = tempfile::Builder::new()
        .prefix("fl.")
        .tempdir_in("/tmp")
        .unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let marker = paths.run_dir.join("starting.json");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&marker)
            .status()
            .unwrap()
            .success()
    );
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || tx.send(paths.starting_pid()).unwrap());
    let result = rx.recv_timeout(Duration::from_millis(300));
    // Unblock the old implementation before asserting, so a regression cannot
    // strand a test thread in open/read on the FIFO.
    if result.is_err() {
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&marker)
            .unwrap();
        writer.write_all(b"{}").unwrap();
    }
    reader.join().unwrap();
    assert_eq!(
        result.unwrap(),
        None,
        "a FIFO is advisory metadata, never a wait"
    );
}

#[test]
fn oversized_startup_marker_is_ignored() {
    let home = tempfile::Builder::new().prefix("fl.").tempdir().unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(paths.run_dir.join("fleetd.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let mut marker = format!(r#"{{"pid":{},"state":"starting"}}"#, std::process::id()).into_bytes();
    marker.resize(8192, b' ');
    std::fs::write(paths.run_dir.join("starting.json"), marker).unwrap();
    assert_eq!(paths.starting_pid(), None);
}

#[cfg(windows)]
#[test]
fn windows_daemon_lock_and_starting_pid_contract() {
    let home = tempfile::Builder::new().prefix("fl.").tempdir().unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();

    // No lock file yet.
    assert!(!paths.daemon_is_locked().unwrap());
    assert_eq!(paths.starting_pid(), None);

    // Valid marker without held lock returns None.
    let marker = paths.run_dir.join("starting.json");
    std::fs::write(
        &marker,
        format!(r#"{{"pid":{},"state":"starting"}}"#, std::process::id()),
    )
    .unwrap();
    assert_eq!(paths.starting_pid(), None);

    // Holding exclusive lock makes daemon_is_locked and starting_pid report active.
    let lock_path = paths.run_dir.join("fleetd.lock");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    lock.try_lock().unwrap();
    assert!(paths.daemon_is_locked().unwrap());
    assert_eq!(paths.starting_pid(), Some(std::process::id()));

    // Dead PID (u32::MAX) is rejected even while lock is held.
    std::fs::write(
        &marker,
        format!(r#"{{"pid":{},"state":"starting"}}"#, u32::MAX),
    )
    .unwrap();
    assert_eq!(paths.starting_pid(), None);

    // Dropping the lock makes daemon_is_locked false again.
    drop(lock);
    assert!(!paths.daemon_is_locked().unwrap());
}
