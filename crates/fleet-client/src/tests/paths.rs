//! Startup metadata must never block a readiness timeout.
#[cfg(unix)]
use std::{io::Write as _, sync::mpsc, time::Duration};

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
    let lock_path = paths.run_dir.join("fleetd.lock");
    #[cfg(windows)]
    let lock = fleet_core::win_ipc_acl::open_private_file(&lock_path, true).unwrap();
    #[cfg(not(windows))]
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    lock.try_lock().unwrap();
    let marker_path = paths.run_dir.join("starting.json");
    let mut marker = format!(r#"{{"pid":{},"state":"starting"}}"#, std::process::id()).into_bytes();
    std::fs::write(&marker_path, &marker).unwrap();
    assert_eq!(paths.starting_pid(), Some(std::process::id()));
    marker.resize(8192, b' ');
    std::fs::write(&marker_path, marker).unwrap();
    assert_eq!(paths.starting_pid(), None);
}

#[cfg(windows)]
#[test]
fn windows_daemon_lock_and_starting_pid_contract() {
    let home = tempfile::tempdir().unwrap();
    let (paths, pid) = (Paths::new(home.path()), std::process::id());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    assert!(!paths.daemon_is_locked().unwrap() && paths.starting_pid().is_none());
    let (marker, lp) = (
        paths.run_dir.join("starting.json"),
        paths.run_dir.join("fleetd.lock"),
    );
    let wr = |p| std::fs::write(&marker, format!(r#"{{"pid":{p},"state":"starting"}}"#)).unwrap();
    wr(pid);
    assert_eq!(paths.starting_pid(), None);
    std::fs::write(&lp, b"").unwrap();
    assert!(matches!(
        paths.daemon_is_locked().unwrap_err(),
        crate::ClientError::Io { ref source, .. } if source.kind() == std::io::ErrorKind::PermissionDenied
    ));
    std::fs::remove_file(&lp).unwrap();
    let lock = fleet_core::win_ipc_acl::open_private_file(&lp, true).unwrap();
    lock.try_lock().unwrap();
    assert!(paths.daemon_is_locked().unwrap() && paths.starting_pid() == Some(pid));
    wr(u32::MAX);
    assert_eq!(paths.starting_pid(), None);
    drop(lock);
    assert!(!paths.daemon_is_locked().unwrap());
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_discovery_and_token_reads_retry_sharing_violation_until_deadline() {
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    };
    use std::time::Duration;

    let home = tempfile::tempdir().unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let sample = crate::Discovery {
        pid: std::process::id(),
        started_at: fleet_core::Timestamp::now(),
        version: "0.1.0".into(),
        protocol: fleet_protocol::ProtocolRange::CURRENT,
        socket: std::path::PathBuf::from(r"\\.\pipe\fleet-test"),
        mcp_http: None,
    };
    std::fs::write(&paths.discovery, serde_json::to_vec(&sample).unwrap()).unwrap();
    std::fs::write(&paths.token, b"tok123\n").unwrap();

    let hold_exclusive = |path: std::path::PathBuf, hold: Duration| {
        let (tx, rx) = mpsc::channel();
        let t = std::thread::spawn(move || {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(&path)
                .unwrap();
            tx.send(()).unwrap();
            std::thread::sleep(hold);
            drop(f);
        });
        rx.recv().unwrap();
        t
    };

    // Transient sharing violation succeeds asynchronously while other tasks run.
    let ticks = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let ticker = {
        let (ticks, stop) = (Arc::clone(&ticks), Arc::clone(&stop));
        tokio::spawn(async move {
            while !stop.load(Ordering::Acquire) {
                ticks.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let t = hold_exclusive(paths.discovery.clone(), Duration::from_millis(50));
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    assert_eq!(paths.read_discovery_until(dl).await.unwrap(), Some(sample));
    t.join().unwrap();
    stop.store(true, Ordering::Release);
    ticker.await.unwrap();
    assert!(ticks.load(Ordering::Relaxed) >= 2);

    let t = hold_exclusive(paths.token.clone(), Duration::from_millis(40));
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    assert_eq!(
        paths.read_token_until(dl).await.unwrap(),
        Some(b"tok123".to_vec())
    );
    t.join().unwrap();

    // Sharing violation past the deadline stops at the deadline and returns OS error 32.
    let t = hold_exclusive(paths.discovery.clone(), Duration::from_millis(350));
    let sync_start = tokio::time::Instant::now();
    let sync_err = paths.read_discovery().unwrap_err();
    assert!(sync_start.elapsed() < Duration::from_millis(100));
    assert!(matches!(
        sync_err,
        crate::ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32)
    ));
    let mut opts = crate::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "test");
    opts.handshake_timeout = Duration::from_millis(60);
    let connector = crate::Connector::new(paths.clone(), opts);
    let started = tokio::time::Instant::now();
    let err = connector.connect().await.unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(50) && elapsed < Duration::from_millis(250),
        "unexpected deadline duration: {elapsed:?}"
    );
    assert!(
        matches!(
            err,
            crate::ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32)
        ),
        "{err}"
    );
    t.join().unwrap();

    // Non-sharing I/O errors fail without entering the retry loop.
    std::fs::remove_file(&paths.discovery).unwrap();
    std::fs::create_dir(&paths.discovery).unwrap();
    let started = tokio::time::Instant::now();
    let dl = started + Duration::from_secs(2);
    let err = paths.read_discovery_until(dl).await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "non-sharing error retried: {:?}",
        started.elapsed()
    );
    assert!(matches!(err, crate::ClientError::Io { .. }), "{err}");
    assert!(!err.is_retryable_connect());
    assert!(
        crate::ClientError::io("read", std::io::Error::from_raw_os_error(32))
            .is_retryable_connect()
    );
}
