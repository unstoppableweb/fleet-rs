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

#[cfg(windows)]
fn write_private_file(path: &std::path::Path, bytes: &[u8]) {
    use std::io::Write as _;
    let mut file = fleet_core::win_ipc_acl::open_private_file(path, true).unwrap();
    file.set_len(0).unwrap();
    file.write_all(bytes).unwrap();
}

#[cfg(windows)]
fn create_junction(junc: &std::path::Path, target: &std::path::Path) {
    use std::ffi::c_void;
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::AsRawHandle as _;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn DeviceIoControl(
            h: *mut c_void,
            code: u32,
            ib: *const u8,
            il: u32,
            ob: *mut c_void,
            ol: u32,
            br: *mut u32,
            ov: *mut c_void,
        ) -> i32;
    }

    std::fs::create_dir(junc).unwrap();
    let fh = OpenOptions::new()
        .write(true)
        .custom_flags(0x0220_0000)
        .open(junc)
        .unwrap();
    let canon = std::fs::canonicalize(target).unwrap();
    let raw = canon.to_string_lossy();
    let tr = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let enc16 = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
    let (sub, prt) = (enc16(&format!(r"\??\{tr}")), enc16(tr));
    let b2 = |v: &[u16]| u16::try_from(v.len() * 2).unwrap_or(0);
    let (sb, pb) = (b2(&sub), b2(&prt));
    let mut hdr = vec![0x0003u16, 0xA000, 12 + sb + pb, 0, 0, sb, sb + 2, pb];
    hdr.extend(sub.into_iter().chain([0]).chain(prt).chain([0]));
    let buf: Vec<u8> = hdr.into_iter().flat_map(u16::to_le_bytes).collect();
    let (rh, bp, z) = (fh.as_raw_handle(), buf.as_ptr(), std::ptr::null_mut());
    let (len, mut ret) = (u32::try_from(buf.len()).unwrap_or(0), 0u32);
    // SAFETY: `rh` is an open empty dir handle and `bp` holds `IO_REPARSE_TAG_MOUNT_POINT`.
    let ok = unsafe { DeviceIoControl(rh, 0x0009_00A4, bp, len, z, 0, &raw mut ret, z) };
    assert_ne!(ok, 0);
}

#[cfg(windows)]
fn open_bound_lock(
    run_dir: &std::path::Path,
    pid: u32,
    ct: u64,
    pipe: &str,
) -> (std::fs::File, std::fs::File) {
    use fleet_core::win_ipc_acl as acl;
    let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(run_dir).unwrap();
    let dl = std::time::Instant::now() + acl::SHARING_RETRY_BUDGET;
    let f = acl::open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)
        .unwrap();
    assert!(acl::try_lock_range(&f, acl::INSTANCE_MARKER_OFFSET, 1, true).unwrap());
    acl::LockHolder::new(pid, ct, pipe.into(), &[0x22; 32])
        .write_to_file(&f)
        .unwrap();
    assert!(acl::try_lock_range(&f, acl::LOCK_MARKER_OFFSET, 1, true).unwrap());
    (f, dir_h)
}

#[test]
fn oversized_startup_marker_is_ignored() {
    let home = tempfile::Builder::new().prefix("fl.").tempdir().unwrap();
    let paths = Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    #[cfg(windows)]
    let _lock = open_bound_lock(
        &paths.run_dir,
        std::process::id(),
        fleet_core::win_ipc_acl::current_process_creation_time().unwrap(),
        r"\\.\pipe\fleetd-0000000000000002",
    );
    #[cfg(not(windows))]
    let _lock = {
        let lock_path = paths.run_dir.join("fleetd.lock");
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap();
        lock.try_lock().unwrap();
        lock
    };
    let marker_path = paths.run_dir.join("starting.json");
    let mut marker = format!(r#"{{"pid":{},"state":"starting"}}"#, std::process::id()).into_bytes();
    #[cfg(windows)]
    write_private_file(&marker_path, &marker);
    #[cfg(not(windows))]
    std::fs::write(&marker_path, &marker).unwrap();
    assert_eq!(paths.starting_pid(), Some(std::process::id()));
    marker.resize(8192, b' ');
    #[cfg(windows)]
    write_private_file(&marker_path, &marker);
    #[cfg(not(windows))]
    std::fs::write(&marker_path, marker).unwrap();
    assert_eq!(paths.starting_pid(), None);
}

#[cfg(windows)]
#[test]
fn windows_daemon_lock_and_starting_pid_contract() {
    let base = tempfile::tempdir().unwrap();
    let home = base.path().join("home");
    let (paths, pid) = (Paths::new(&home), std::process::id());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    assert!(!paths.daemon_is_locked().unwrap() && paths.starting_pid().is_none());
    let (marker, lp) = (
        paths.run_dir.join("starting.json"),
        paths.run_dir.join("fleetd.lock"),
    );
    let wr = |p| {
        write_private_file(
            &marker,
            format!(r#"{{"pid":{p},"state":"starting"}}"#).as_bytes(),
        );
    };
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
    assert_eq!(
        std::fs::rename(&lp, paths.run_dir.join("fleetd.lock.moved"))
            .unwrap_err()
            .raw_os_error(),
        Some(32)
    );
    assert_eq!(
        std::fs::remove_file(&lp).unwrap_err().raw_os_error(),
        Some(32)
    );
    // Whole-file (unsupported format) lock reports locked, but starting_pid requires a Bound holder.
    assert!(paths.daemon_is_locked().unwrap() && paths.starting_pid().is_none());
    drop(lock);

    let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
    let dl = std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
    let lock = fleet_core::win_ipc_acl::open_exclusive_lock_file_in_dir(
        &dir_h,
        std::ffi::OsStr::new("fleetd.lock"),
        dl,
    )
    .unwrap();
    assert!(
        fleet_core::win_ipc_acl::try_lock_range(
            &lock,
            fleet_core::win_ipc_acl::INSTANCE_MARKER_OFFSET,
            1,
            true,
        )
        .unwrap()
    );
    // Starting (byte 4097 without readiness 4096) does not report an unverified starting_pid.
    assert!(paths.daemon_is_locked().unwrap() && paths.starting_pid().is_none());
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let bad_ct = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct.wrapping_add(1),
        r"\\.\pipe\fleetd-0000000000000001".into(),
        &[0x11; 32],
    );
    bad_ct.write_to_file(&lock).unwrap();
    assert!(
        fleet_core::win_ipc_acl::try_lock_range(
            &lock,
            fleet_core::win_ipc_acl::LOCK_MARKER_OFFSET,
            1,
            true,
        )
        .unwrap()
    );
    // Bound holder with wrong creation_time is rejected by starting_pid.
    assert_eq!(paths.starting_pid(), None);
    let good = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct,
        r"\\.\pipe\fleetd-0000000000000001".into(),
        &[0x11; 32],
    );
    good.write_to_file(&lock).unwrap();
    assert!(paths.daemon_is_locked().unwrap() && paths.starting_pid() == Some(pid));
    assert_eq!(Paths::read_starting_marker(&marker), Some(pid));

    // Hard-linked marker is rejected directly and while the lock is held.
    let hl = paths.run_dir.join("starting.hl");
    std::fs::hard_link(&marker, &hl).unwrap();
    assert_eq!(Paths::read_starting_marker(&marker), None);
    assert_eq!(paths.starting_pid(), None);
    std::fs::remove_file(&hl).unwrap();
    assert_eq!(Paths::read_starting_marker(&marker), Some(pid));
    assert_eq!(paths.starting_pid(), Some(pid));

    // Ancestor-junction marker path is rejected in isolation from lock probing.
    let junc = base.path().join("home-junc");
    create_junction(&junc, &home);
    let junc_marker = junc.join("run").join("starting.json");
    assert!(std::fs::read(&junc_marker).is_ok());
    assert_eq!(Paths::read_starting_marker(&junc_marker), None);
    assert_eq!(Paths::new(&junc).starting_pid(), None);
    let _ = std::fs::remove_dir(&junc);

    // Weak-DACL marker is rejected directly and while the lock is held.
    std::fs::remove_file(&marker).unwrap();
    std::fs::write(&marker, format!(r#"{{"pid":{pid},"state":"starting"}}"#)).unwrap();
    assert_eq!(Paths::read_starting_marker(&marker), None);
    assert_eq!(paths.starting_pid(), None);
    std::fs::remove_file(&marker).unwrap();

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
    write_private_file(&paths.discovery, &serde_json::to_vec(&sample).unwrap());
    write_private_file(&paths.token, b"tok123\n");

    let hold_exclusive = |path: std::path::PathBuf| {
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let t = std::thread::spawn(move || {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(&path)
                .unwrap();
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv();
            drop(f);
        });
        ready_rx.recv().unwrap();
        (release_tx, t)
    };

    // Transient sharing violation succeeds asynchronously while other tasks run.
    let (release_disc, t) = hold_exclusive(paths.discovery.clone());
    let ticks = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let ticker = {
        let (ticks, stop) = (Arc::clone(&ticks), Arc::clone(&stop));
        let mut release = Some(release_disc);
        tokio::spawn(async move {
            while !stop.load(Ordering::Acquire) {
                let n = ticks.fetch_add(1, Ordering::Relaxed) + 1;
                if n >= 3
                    && let Some(tx) = release.take()
                {
                    let _ = tx.send(());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    assert_eq!(paths.read_discovery_until(dl).await.unwrap(), Some(sample));
    t.join().unwrap();
    stop.store(true, Ordering::Release);
    ticker.await.unwrap();
    assert!(ticks.load(Ordering::Relaxed) >= 2);

    let (release_tok, t) = hold_exclusive(paths.token.clone());
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = release_tok.send(());
    });
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    assert_eq!(
        paths.read_token_until(dl).await.unwrap(),
        Some(b"tok123".to_vec())
    );
    releaser.await.unwrap();
    t.join().unwrap();

    // Sharing violation past the deadline stops at the deadline and returns OS error 32.
    let held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(0)
        .open(&paths.discovery)
        .unwrap();
    let sync_err = paths.read_discovery().unwrap_err();
    assert!(matches!(
        sync_err,
        crate::ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32)
    ));
    let mut opts = crate::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "test");
    opts.handshake_timeout = Duration::from_millis(250);
    let connector = crate::Connector::new(paths.clone(), opts);
    let started = tokio::time::Instant::now();
    let err = connector.connect().await.unwrap_err();
    let elapsed = started.elapsed();
    drop(held);
    assert!(
        elapsed >= Duration::from_millis(200),
        "returned before deadline: {elapsed:?}"
    );
    assert!(
        matches!(
            err,
            crate::ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32)
        ),
        "{err}"
    );

    // Non-sharing I/O errors fail on the first attempt without entering the retry loop.
    let non_share_calls = Arc::new(AtomicUsize::new(0));
    let non_share_in_op = Arc::clone(&non_share_calls);
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    let err = crate::paths::read_runtime_file_with(&paths.discovery, dl, move |_, _| {
        non_share_in_op.fetch_add(1, Ordering::AcqRel);
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    })
    .await
    .unwrap_err();
    assert_eq!(non_share_calls.load(Ordering::Acquire), 1);
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);

    std::fs::remove_file(&paths.discovery).unwrap();
    std::fs::create_dir(&paths.discovery).unwrap();
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    let err = paths.read_discovery_until(dl).await.unwrap_err();
    assert!(matches!(err, crate::ClientError::Io { .. }), "{err}");
    assert!(!err.is_retryable_connect());
    assert!(
        crate::ClientError::io("read", std::io::Error::from_raw_os_error(32))
            .is_retryable_connect()
    );
}
