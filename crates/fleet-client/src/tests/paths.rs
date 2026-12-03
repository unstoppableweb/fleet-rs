//! Startup metadata must never block a readiness timeout.
use std::io::Write as _;
use std::sync::mpsc;
use std::time::Duration;

use crate::Paths;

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
    let home = tempfile::Builder::new()
        .prefix("fl.")
        .tempdir_in("/tmp")
        .unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let lock = std::fs::File::create(paths.run_dir.join("fleetd.lock")).unwrap();
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();
    let mut marker = format!(r#"{{"pid":{},"state":"starting"}}"#, std::process::id()).into_bytes();
    marker.resize(8192, b' ');
    std::fs::write(paths.run_dir.join("starting.json"), marker).unwrap();
    assert_eq!(paths.starting_pid(), None);
}
