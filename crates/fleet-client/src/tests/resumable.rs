//! Resumable subscriptions against a fake daemon on a real local socket or
//! Windows named pipe (the client reconnects by itself, so it needs a
//! discoverable daemon).

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
#[cfg(windows)]
use std::{path::PathBuf, sync::atomic::AtomicU64};

use fleet_core::Timestamp;
use fleet_protocol::{
    ProtocolRange, RequestBody, ResponseBody, SnapshotReason, SubscriptionFilter,
};
use tempfile::TempDir;
#[cfg(windows)]
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

use super::{Fake, Script, TOKEN, cursor, event, snapshot};
use crate::{
    ClientError, ConnectOptions, Connector, Discovery, Paths, ResumableSubscription, ResumeOptions,
    SubscriptionItem,
};

#[cfg(unix)]
type Stream = UnixStream;
#[cfg(windows)]
type Stream = NamedPipeServer;

#[cfg(windows)]
fn mk_pipe(p: &std::path::Path, first: bool) -> NamedPipeServer {
    ServerOptions::new()
        .first_pipe_instance(first)
        .reject_remote_clients(true)
        .create(p)
        .unwrap()
}

fn mk_disc(pid: u32, socket: std::path::PathBuf) -> Vec<u8> {
    let d = Discovery {
        pid,
        started_at: Timestamp(0),
        version: "fake".into(),
        protocol: ProtocolRange::CURRENT,
        socket,
        mcp_http: None,
    };
    serde_json::to_vec(&d).unwrap()
}

fn write_test_file(path: &std::path::Path, bytes: &[u8]) {
    #[cfg(windows)]
    super::write_private_test_file(path, bytes);
    #[cfg(not(windows))]
    std::fs::write(path, bytes).unwrap();
}

fn write_discovery_atomic(path: &std::path::Path, pid: u32, socket: std::path::PathBuf) {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.{}.{n}.tmp", std::process::id()));
    write_test_file(&tmp, &mk_disc(pid, socket));
    for attempt in 0..20 {
        match std::fs::rename(&tmp, path) {
            Ok(()) => return,
            Err(err) if attempt < 19 && matches!(err.raw_os_error(), Some(5 | 32)) => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(err) => {
                panic!(
                    "atomic discovery rename {} -> {}: {err}",
                    tmp.display(),
                    path.display()
                );
            }
        }
    }
}

struct FakeDaemon {
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(windows)]
    pipe: (PathBuf, tokio::sync::Mutex<Option<NamedPipeServer>>),
    #[cfg(windows)]
    instance_id: fleet_protocol::Nonce,
    #[cfg(windows)]
    lock: std::sync::Mutex<Option<std::fs::File>>,
    paths: Paths,
    _dir: TempDir,
}

#[cfg(windows)]
fn lock_fake_daemon(
    run_dir: &std::path::Path,
    pipe: &std::path::Path,
    instance_id: &fleet_protocol::Nonce,
) -> std::fs::File {
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN, INSTANCE_MARKER_OFFSET, LOCK_MARKER_LEN, LOCK_MARKER_OFFSET,
        LockHolder, SHARING_RETRY_BUDGET, current_process_creation_time,
        open_exclusive_lock_file_in_dir, try_lock_range,
    };
    write_test_file(
        &run_dir.join("pipe-name"),
        pipe.to_string_lossy().as_bytes(),
    );
    let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(run_dir).unwrap();
    let file = open_exclusive_lock_file_in_dir(
        &dir_h,
        std::ffi::OsStr::new("fleetd.lock"),
        std::time::Instant::now() + SHARING_RETRY_BUDGET,
    )
    .unwrap();
    assert!(try_lock_range(&file, INSTANCE_MARKER_OFFSET, INSTANCE_MARKER_LEN, true).unwrap());
    let ct = current_process_creation_time().unwrap();
    let holder = LockHolder::new(
        std::process::id(),
        ct,
        pipe.to_string_lossy().into_owned(),
        instance_id.as_bytes(),
    );
    holder.write_to_file(&file).unwrap();
    assert!(try_lock_range(&file, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, true).unwrap());
    file
}

impl FakeDaemon {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path());
        std::fs::create_dir_all(&paths.run_dir).unwrap();
        let tok = format!("{}\n", String::from_utf8_lossy(TOKEN));
        write_test_file(&paths.token, tok.as_bytes());
        #[cfg(unix)]
        let (listener, socket_path) = {
            let listener = UnixListener::bind(&paths.socket).unwrap();
            (listener, paths.socket.clone())
        };
        #[cfg(windows)]
        let (pipe, socket_path, instance_id, lock) = {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let (pid, n) = (std::process::id(), COUNTER.fetch_add(1, Ordering::Relaxed));
            let p = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:08x}{n:08x}"));
            let first = mk_pipe(&p, true);
            let inst = fleet_protocol::Nonce::random();
            let lk = lock_fake_daemon(&paths.run_dir, &p, &inst);
            (
                (p.clone(), tokio::sync::Mutex::new(Some(first))),
                p,
                inst,
                std::sync::Mutex::new(Some(lk)),
            )
        };
        write_discovery_atomic(&paths.discovery, std::process::id(), socket_path);
        Self {
            _dir: dir,
            #[cfg(unix)]
            listener,
            #[cfg(windows)]
            pipe,
            #[cfg(windows)]
            instance_id,
            #[cfg(windows)]
            lock,
            paths,
        }
    }

    #[cfg(windows)]
    fn start_private() -> Self {
        static PRIVATE_COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
        fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
        let tok = format!("{}\n", String::from_utf8_lossy(TOKEN));
        write_test_file(&paths.token, tok.as_bytes());
        let (pid, n) = (
            std::process::id(),
            PRIVATE_COUNTER.fetch_add(1, Ordering::Relaxed),
        );
        let p = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:08x}f{n:07x}"));
        let first = mk_pipe(&p, true);
        let inst = fleet_protocol::Nonce::random();
        let lk = lock_fake_daemon(&paths.run_dir, &p, &inst);
        write_discovery_atomic(&paths.discovery, pid, p.clone());
        Self {
            _dir: dir,
            pipe: (p, tokio::sync::Mutex::new(Some(first))),
            instance_id: inst,
            lock: std::sync::Mutex::new(Some(lk)),
            paths,
        }
    }

    #[cfg(windows)]
    fn drop_lock(&self) {
        drop(self.lock.lock().unwrap().take());
    }

    #[cfg(windows)]
    fn overwrite_lock_holder(&self, holder: &fleet_core::win_ipc_acl::LockHolder) {
        let g = self.lock.lock().unwrap();
        holder
            .write_to_file(g.as_ref().expect("lock held"))
            .unwrap();
    }

    async fn accept(&self) -> Fake<Stream> {
        #[cfg(windows)]
        let s = Script {
            daemon_pid: Some(std::process::id()),
            instance_id: Some(self.instance_id),
            ..Script::default()
        };
        #[cfg(not(windows))]
        let s = Script::default();
        self.accept_with(&s).await
    }

    async fn accept_with(&self, script: &Script) -> Fake<Stream> {
        Fake::accept(self.accept_stream().await, script)
            .await
            .expect("handshake")
    }

    async fn accept_stream(&self) -> Stream {
        let wait = Duration::from_secs(5);
        #[cfg(unix)]
        let stream = tokio::time::timeout(wait, self.listener.accept())
            .await
            .expect("client connect timeout")
            .unwrap()
            .0;
        #[cfg(windows)]
        let stream = {
            let mut g = self.pipe.1.lock().await;
            let server = g.take().unwrap_or_else(|| mk_pipe(&self.pipe.0, false));
            tokio::time::timeout(wait, server.connect())
                .await
                .expect("connect timeout")
                .unwrap();
            *g = Some(mk_pipe(&self.pipe.0, false));
            server
        };
        stream
    }

    fn connector(&self) -> Connector {
        let opts = ConnectOptions {
            session_credential: None,
            session_homes: Vec::new(),
            session_homes_unknown: false,
            ..ConnectOptions::default()
        };
        Connector::new(self.paths.clone(), opts)
    }

    #[cfg(windows)]
    fn connector_no_detach(&self) -> Connector {
        let opts = ConnectOptions {
            session_credential: None,
            session_homes: vec![self.paths.home.with_file_name("other-session-home")],
            session_homes_unknown: false,
            ..ConnectOptions::default()
        };
        Connector::new(self.paths.clone(), opts)
    }
}

fn quick() -> ResumeOptions {
    ResumeOptions {
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(20),
        ..ResumeOptions::default()
    }
}

/// Connects a resumable subscription and answers its first subscribe.
async fn start(daemon: &FakeDaemon, head: u64) -> (ResumableSubscription, Fake<Stream>) {
    let connector = daemon.connector();
    let (subscription, fake) = tokio::join!(
        ResumableSubscription::connect(&connector, SubscriptionFilter::default(), None, quick()),
        async {
            let mut fake = daemon.accept().await;
            fake.accept_subscribe(1, head).await;
            fake
        }
    );
    (subscription.unwrap(), fake)
}

#[tokio::test]
async fn connector_reports_a_missing_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let connector = Connector::new(Paths::new(dir.path()), ConnectOptions::default());
    let error = connector.connect().await.unwrap_err();
    assert!(error.is_not_running(), "{error:?}");
}

#[tokio::test]
async fn connector_reads_discovery_and_token_files() {
    let daemon = FakeDaemon::start();
    let connector = daemon.connector();
    let (client, _fake) = tokio::join!(connector.connect(), daemon.accept());
    let client = client.unwrap();
    #[cfg(windows)]
    assert_eq!(client.daemon().pid, std::process::id());
    #[cfg(not(windows))]
    assert_eq!(client.daemon().pid, 4242);
    assert!(client.connector().is_some());
}

#[tokio::test]
async fn resumes_from_the_last_delivered_cursor_after_a_disconnect() {
    let daemon = FakeDaemon::start();
    let (mut subscription, mut first) = start(&daemon, 10).await;
    first.send(event(1, 11)).await;
    first.send(event(1, 12)).await;
    for expected in [11, 12] {
        let Some(SubscriptionItem::Event(e)) = subscription.next().await else {
            panic!("expected an event");
        };
        assert_eq!(e.cursor.seq, expected);
    }
    assert_eq!(subscription.cursor(), Some(cursor(12)));

    drop(first); // the connection dies
    let consumer = tokio::spawn(async move {
        let item = subscription.next().await;
        (subscription, item)
    });
    let mut second = daemon.accept().await;
    let body = second.accept_subscribe(4, 12).await;
    assert!(
        matches!(body, RequestBody::Subscribe { after: Some(c), .. } if c == cursor(12)),
        "resubscribed with the last cursor, got {body:?}"
    );
    second.send(event(4, 13)).await;

    let (subscription, item) = consumer.await.unwrap();
    let Some(SubscriptionItem::Event(e)) = item else {
        panic!("expected the replayed event, got {item:?}");
    };
    assert_eq!(e.cursor.seq, 13);
    assert_eq!(subscription.reconnects(), 1);
}

#[tokio::test]
async fn a_restarted_daemon_is_reported_as_epoch_changed() {
    let daemon = FakeDaemon::start();
    let (mut subscription, first) = start(&daemon, 10).await;
    drop(first);
    let consumer = tokio::spawn(async move {
        let item = subscription.next().await;
        (subscription, item)
    });
    let mut second = daemon.accept().await;
    second.accept_subscribe(1, 99).await;
    // A restarted daemon cannot honour the old cursor: it subscribes live
    // and says so first.
    second
        .send(snapshot(1, 99, SnapshotReason::EpochChanged))
        .await;
    let (subscription, item) = consumer.await.unwrap();
    assert!(
        matches!(
            item,
            Some(SubscriptionItem::SnapshotRequired(
                SnapshotReason::EpochChanged
            ))
        ),
        "{item:?}"
    );
    assert_eq!(subscription.cursor(), Some(cursor(99)));
}

#[tokio::test]
async fn lagged_resubscribes_before_the_consumer_hears_about_it() {
    let daemon = FakeDaemon::start();
    let (mut subscription, mut fake) = start(&daemon, 10).await;
    fake.send(snapshot(1, 11, SnapshotReason::Lagged)).await;
    let consumer = tokio::spawn(async move { subscription.next().await });

    // The client drops the dead subscription and subscribes afresh (live,
    // from the head: no cursor).
    let resubscribe = loop {
        let request = fake.request().await;
        match request.body {
            RequestBody::Unsubscribe { .. } => fake.respond(request.id, ResponseBody::Ok).await,
            RequestBody::Subscribe { after, .. } => {
                assert_eq!(after, None, "a lost subscription restarts from the head");
                break request;
            }
            other => panic!("unexpected {other:?}"),
        }
    };
    // Until the new subscription is live, the notice is withheld: re-listing
    // now could miss changes.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!consumer.is_finished());

    fake.respond(
        resubscribe.id,
        ResponseBody::Subscribed {
            sub: fleet_protocol::SubscriptionId(2),
            cursor: cursor(11),
        },
    )
    .await;
    let item = consumer.await.unwrap();
    assert!(
        matches!(
            item,
            Some(SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged))
        ),
        "{item:?}"
    );
}

#[tokio::test]
async fn gives_up_after_max_attempts_and_says_why() {
    let daemon = FakeDaemon::start();
    let connector = daemon.connector();
    let options = ResumeOptions {
        max_attempts: Some(3),
        ..quick()
    };
    let (subscription, first) = tokio::join!(
        ResumableSubscription::connect(&connector, SubscriptionFilter::default(), None, options),
        async {
            let mut fake = daemon.accept().await;
            fake.accept_subscribe(1, 0).await;
            fake
        }
    );
    let mut subscription = subscription.unwrap();
    // The daemon goes away for good.
    let paths = daemon.paths.clone();
    drop(first);
    std::fs::remove_file(&paths.discovery).unwrap();

    assert!(subscription.next().await.is_none());
    let error = subscription.error().expect("an error is recorded");
    assert!(matches!(error, ClientError::NotRunning(_)), "{error:?}");
}

#[tokio::test]
async fn connect_or_spawn_fails_immediately_on_unauthorized_and_marks_server_identity_fatal() {
    use fleet_protocol::GoodbyeReason::Unauthorized;
    let ab = std::io::Error::new(std::io::ErrorKind::ConnectionAborted, "aborted");
    assert!(crate::resumable::is_fatal(&ClientError::ServerIdentity(
        "x".into()
    )));
    assert!(crate::resumable::is_fatal(
        &ClientError::SessionCredentialOnlyRejected(Unauthorized)
    ));
    assert!(!crate::resumable::is_fatal(&ClientError::io("v", ab)));
    let daemon = FakeDaemon::start();
    write_test_file(&daemon.paths.token, b"wrong-token\n");
    let opts = crate::SpawnOptions {
        timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let conn = daemon.connector();
    let (res, acc) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(2), conn.connect_or_spawn(&opts)),
        async {
            #[cfg(unix)]
            let s = daemon.listener.accept().await.unwrap().0;
            #[cfg(windows)]
            let s = {
                let s = daemon.pipe.1.lock().await.take().unwrap();
                s.connect().await.unwrap();
                s
            };
            let script = Script {
                token: b"wrong-token".to_vec(),
                reject_auth: true,
                #[cfg(windows)]
                daemon_pid: Some(std::process::id()),
                #[cfg(windows)]
                instance_id: Some(daemon.instance_id),
                ..Script::default()
            };
            Fake::accept(s, &script).await
        }
    );
    assert!(acc.is_err());
    let err = res.expect("must not wait for spawn deadline").unwrap_err();
    assert!(matches!(err, ClientError::Rejected(Unauthorized)));
}

#[cfg(windows)]
#[tokio::test]
async fn connector_rejects_remote_unc_pipe_paths() {
    use std::io::ErrorKind as K;
    let io_kind = |e| match e {
        ClientError::Io { source, .. } => source.kind(),
        other => panic!("expected io error, got {other:?}"),
    };
    let (daemon, real_pid) = (FakeDaemon::start(), std::process::id());
    let (conn, t3) = (daemon.connector(), Duration::from_secs(3));
    let wr = |pid, sock| write_discovery_atomic(&daemon.paths.discovery, pid, sock);
    let too_long = format!(r"\\.\pipe\fleetd-{}", "a".repeat(65));
    let hex_64 = format!(r"\\.\pipe\fleetd-{}", "0123456789abcdef".repeat(4));
    for bad in [
        r"\\server\pipe\fleetd-0123456789abcdef",
        r"\\?\pipe\fleetd-0123456789abcdef",
        r"\\.\pipe\",
        r"C:\Temp\not-a-pipe",
        r"\\.\pipe\..\UNC\host\share\x",
        r"\\.\pipe\FLEETD-0123456789abcdef",
        r"\\.\pipe\fleetd-0123456789abcdef\",
        r"\\.\pipe\fleetd-0123456789abcdef ",
        r"\\.\pipe\fleetd-..\x",
        r"\\.\pipe\fleetd-0123/x",
        r"\\.\pipe\fleetd-0123456789abcde",
        r"\\.\pipe\fleetd-0123456789abcdeg",
        r"\\.\pipe\fleetd-0123456789abcde:",
        r"\\.\pipe\fleetd-0123456789abcde.",
        r"\\.\pipe\other-0123456789abcdef",
        "\\\\.\\pipe\\fleetd-0123456789abcdef\0",
        too_long.as_str(),
    ] {
        wr(1, PathBuf::from(bad));
        assert_eq!(
            io_kind(conn.connect().await.unwrap_err()),
            K::InvalidInput,
            "path should be rejected: {bad:?}"
        );
    }
    let ok_p = |s| crate::client::validate_local_pipe_path(std::path::Path::new(s)).is_ok();
    for good in [
        r"\\.\pipe\fleetd-0123456789abcdef",
        r"\\.\PIPE\fleetd-0123456789abcdef",
        r"\\.\pipe\fleetd-0123456789abcdef0123456789abcdef",
        hex_64.as_str(),
    ] {
        assert!(ok_p(good), "path should be accepted: {good}");
    }

    // Genuine PID mismatch emits typed outdated discovery and retries cleanly.
    wr(real_pid.wrapping_add(4), daemon.pipe.0.clone());
    let err = conn.connect().await.unwrap_err();
    assert!(err.is_outdated_discovery());
    assert!(err.is_retryable_connect());
    assert_eq!(io_kind(err), K::ConnectionAborted);
    let opts = crate::SpawnOptions {
        timeout: t3,
        ..Default::default()
    };
    let (client, _fake) = tokio::join!(conn.connect_or_spawn(&opts), async {
        tokio::task::yield_now().await;
        wr(real_pid, daemon.pipe.0.clone());
        daemon.accept().await
    });
    assert_eq!(client.unwrap().daemon().pid, real_pid);

    // Welcome PID mismatch fails with ServerIdentity.
    let bad = Script {
        daemon_pid: Some(real_pid.wrapping_add(8)),
        challenge_pid: Some(real_pid),
        instance_id: Some(daemon.instance_id),
        ..Script::default()
    };
    let (res, _fake) = tokio::join!(conn.connect(), daemon.accept_with(&bad));
    assert!(matches!(res, Err(ClientError::ServerIdentity(_))));
    let sub_f = ResumableSubscription::connect(&conn, SubscriptionFilter::default(), None, quick());
    let (sub, _f2) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(2), sub_f),
        daemon.accept_with(&bad)
    );
    assert!(matches!(sub.unwrap(), Err(ClientError::ServerIdentity(_))));
}

#[cfg(windows)]
#[tokio::test]
async fn resumable_reconnect_stops_on_discovery_pid_zero_with_zero_pipe_opens() {
    use tokio::net::windows::named_pipe::ClientOptions;

    let daemon = FakeDaemon::start();
    let (mut subscription, first) = start(&daemon, 10).await;

    let pipe_opens = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&pipe_opens);
    let next_server = daemon.pipe.1.lock().await.take().unwrap();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let probe = tokio::spawn(async move {
        let _ = ready_tx.send(());
        if next_server.connect().await.is_ok() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    ready_rx.await.unwrap();
    tokio::task::yield_now().await;

    // Write discovery.pid == 0 before disconnecting the established subscription.
    write_discovery_atomic(&daemon.paths.discovery, 0, daemon.pipe.0.clone());
    drop(first);

    let item = tokio::time::timeout(Duration::from_secs(2), subscription.next())
        .await
        .expect("reconnect must stop immediately on pid 0");
    assert!(item.is_none());
    assert!(
        matches!(subscription.error(), Some(ClientError::ServerIdentity(_))),
        "{:?}",
        subscription.error()
    );
    assert_eq!(subscription.reconnects(), 0);
    assert_eq!(subscription.clients(), 0);

    // Replacing discovery with a valid record does not reopen a pipe on a later poll.
    write_discovery_atomic(
        &daemon.paths.discovery,
        std::process::id(),
        daemon.pipe.0.clone(),
    );
    let next_item = tokio::time::timeout(Duration::from_secs(2), subscription.next())
        .await
        .expect("later poll must return immediately after ServerIdentity");
    assert!(next_item.is_none());
    assert!(matches!(
        subscription.error(),
        Some(ClientError::ServerIdentity(_))
    ));
    assert_eq!(subscription.reconnects(), 0);
    assert_eq!(subscription.clients(), 0);

    // Drain pending tasks and open a sentinel client on the single listening pipe instance.
    // A prior client open consumes that instance and fails this open or completes probe early.
    tokio::task::yield_now().await;
    assert_eq!(pipe_opens.load(Ordering::SeqCst), 0);
    let sentinel = ClientOptions::new()
        .open(&daemon.pipe.0)
        .expect("single listening pipe instance must remain unconsumed after pid 0");
    tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .expect("sentinel connect must complete probe")
        .unwrap();
    drop(sentinel);
    assert_eq!(pipe_opens.load(Ordering::SeqCst), 1);
}

#[cfg(windows)]
#[tokio::test]
async fn resumable_reconnect_stops_after_one_attempt_on_welcome_pid_mismatch() {
    let daemon = FakeDaemon::start();
    let (mut subscription, first) = start(&daemon, 10).await;

    let bad = Script {
        daemon_pid: Some(std::process::id().wrapping_add(8)),
        challenge_pid: Some(std::process::id()),
        instance_id: Some(daemon.instance_id),
        ..Script::default()
    };
    let reconnect_attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reconnect_attempts);
    let pipe_path = daemon.pipe.0.clone();
    let first_pending = daemon.pipe.1.lock().await.take().unwrap();
    let server_task = tokio::spawn(async move {
        let mut srv = first_pending;
        for _ in 0..3 {
            if srv.connect().await.is_err() {
                break;
            }
            counter.fetch_add(1, Ordering::SeqCst);
            let next = mk_pipe(&pipe_path, false);
            let _ = Fake::accept(srv, &bad).await;
            srv = next;
        }
    });

    drop(first);
    let item = tokio::time::timeout(Duration::from_secs(2), subscription.next())
        .await
        .expect("reconnect must stop immediately on ServerIdentity");
    assert!(item.is_none());
    assert!(
        matches!(subscription.error(), Some(ClientError::ServerIdentity(_))),
        "{:?}",
        subscription.error()
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(reconnect_attempts.load(Ordering::SeqCst), 1);
    server_task.abort();
}

#[cfg(windows)]
#[tokio::test]
async fn connect_or_spawn_wait_loop_fails_fast_on_persistent_unauthorized() {
    use fleet_protocol::GoodbyeReason::Unauthorized;

    let daemon = FakeDaemon::start_private();
    write_test_file(&daemon.paths.token, b"wrong-token\n");
    // Remove discovery; the initial connect returns NotRunning and acquires spawn.lock.
    std::fs::remove_file(&daemon.paths.discovery).unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let pipe_path = daemon.pipe.0.clone();
    let disc_path = daemon.paths.discovery.clone();
    let spawn_lock_path = daemon.paths.spawn_lock.clone();
    let inst = daemon.instance_id;
    let first_pending = daemon.pipe.1.lock().await.take().unwrap();
    let server_task = tokio::spawn(async move {
        // Publish discovery only after connect_or_spawn holds spawn.lock.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(file) = fleet_core::win_ipc_acl::open_private_file(&spawn_lock_path, false)
                && matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "connect_or_spawn did not acquire spawn.lock"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        write_discovery_atomic(&disc_path, std::process::id(), pipe_path.clone());
        let mut srv = first_pending;
        for _ in 0..5 {
            if srv.connect().await.is_err() {
                break;
            }
            counter.fetch_add(1, Ordering::SeqCst);
            let next = mk_pipe(&pipe_path, false);
            let script = Script {
                token: b"wrong-token".to_vec(),
                reject_auth: true,
                daemon_pid: Some(std::process::id()),
                instance_id: Some(inst),
                ..Script::default()
            };
            let _ = Fake::accept(srv, &script).await;
            srv = next;
        }
    });

    let opts = crate::SpawnOptions {
        timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let conn = daemon.connector();
    let res = tokio::time::timeout(Duration::from_secs(2), conn.connect_or_spawn(&opts))
        .await
        .expect("persistent Unauthorized must not spin until spawn deadline");
    server_task.abort();

    let err = res.unwrap_err();
    assert!(
        matches!(err, ClientError::Rejected(Unauthorized)),
        "{err:?}"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[cfg(windows)]
#[tokio::test]
async fn connect_or_spawn_rejects_unexpected_server_pid_after_launching_child() {
    let daemon = FakeDaemon::start_private();
    daemon.drop_lock();
    // Remove discovery; connect_or_spawn acquires spawn.lock and launches the test binary.
    std::fs::remove_file(&daemon.paths.discovery).unwrap();

    let stderr_file = daemon.paths.run_dir.join("fleetd.stderr");
    let opts = crate::SpawnOptions::with_bin(std::env::current_exe().unwrap())
        .timeout(Duration::from_secs(5));
    let conn = daemon.connector_no_detach();

    let (res, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), conn.connect_or_spawn(&opts)),
        async {
            // Wait until launch() creates fleetd.stderr and spawns the child process.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !stderr_file.exists() {
                assert!(tokio::time::Instant::now() < deadline, "launch did not run");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Hold an unbound lock on fleetd.lock once launch runs.
            let lp = daemon.paths.run_dir.join("fleetd.lock");
            let f = fleet_core::win_ipc_acl::open_private_file(&lp, true).unwrap();
            f.set_len(0).unwrap();
            assert!(
                fleet_core::win_ipc_acl::try_lock_range(
                    &f,
                    fleet_core::win_ipc_acl::LOCK_MARKER_OFFSET,
                    fleet_core::win_ipc_acl::LOCK_MARKER_LEN,
                    true,
                )
                .unwrap()
            );
            *daemon.lock.lock().unwrap() = Some(f);
        }
    );

    let err = res.expect("connect_or_spawn timed out").unwrap_err();
    assert!(matches!(err, ClientError::ServerIdentity(_)), "{err:?}");
}

#[cfg(windows)]
#[tokio::test]
async fn connector_rejects_discovery_pid_zero_without_token_or_session_credential() {
    let daemon = FakeDaemon::start_private();
    std::fs::remove_file(&daemon.paths.token).unwrap();
    write_discovery_atomic(&daemon.paths.discovery, 0, daemon.pipe.0.clone());

    let conn = Connector::new(
        daemon.paths.clone(),
        ConnectOptions {
            session_credential: None,
            ..ConnectOptions::default()
        },
    );
    assert!(conn.options().session_credential.is_none());

    let connect_err = conn.connect().await.unwrap_err();
    assert!(
        matches!(connect_err, ClientError::ServerIdentity(_)),
        "expected ServerIdentity from connect, got {connect_err:?}"
    );

    let spawn_opts = crate::SpawnOptions::with_bin(daemon.paths.home.join("missing-fleetd"))
        .timeout(Duration::from_secs(2));
    let spawn_err = conn.connect_or_spawn(&spawn_opts).await.unwrap_err();
    assert!(
        matches!(spawn_err, ClientError::ServerIdentity(_)),
        "expected ServerIdentity from connect_or_spawn, got {spawn_err:?}"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn connector_omits_unvalidated_socket_from_pid_zero_server_identity_error() {
    let daemon = FakeDaemon::start_private();
    let raw_socket = "bad-pipe-marker\r\n\x1b[31minjected";
    write_discovery_atomic(&daemon.paths.discovery, 0, PathBuf::from(raw_socket));

    let err = daemon.connector().connect().await.unwrap_err();
    let ClientError::ServerIdentity(detail) = &err else {
        panic!("expected ServerIdentity, got {err:?}");
    };
    let rendered = err.to_string();
    assert!(!detail.contains("bad-pipe-marker"), "{detail:?}");
    assert!(!rendered.contains("bad-pipe-marker"), "{rendered:?}");
    assert!(
        !rendered.chars().any(char::is_control),
        "control characters in diagnostic: {rendered:?}"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn connector_omits_rejected_pipe_path_from_connection_diagnostic() {
    let daemon = FakeDaemon::start_private();
    let raw_socket = "pipe-name-a\r\nline-b\x1b[31m";
    write_discovery_atomic(&daemon.paths.discovery, 1, PathBuf::from(raw_socket));

    let err = daemon.connector().connect().await.unwrap_err();
    let ClientError::Io { source, .. } = &err else {
        panic!("expected io error, got {err:?}");
    };
    assert_eq!(source.kind(), std::io::ErrorKind::InvalidInput);
    let rendered = err.to_string();
    assert!(!rendered.contains("pipe-name-a"), "{rendered:?}");
    assert!(!rendered.contains("line-b"), "{rendered:?}");
    assert!(
        !rendered.chars().any(char::is_control),
        "control characters in diagnostic: {rendered:?}"
    );
}

fn spawn_timeout_err(after: Duration) -> ClientError {
    let log = String::new();
    ClientError::Spawn(crate::SpawnError::Timeout { after, log })
}

#[cfg(windows)]
#[tokio::test]
async fn token_rotation_retries_once_without_sending_auth_and_unchanged_fails_identity() {
    use fleet_protocol::{
        Challenge, ClientMessage, Codec, Nonce, ProtocolRange, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    let (daemon, pid, new_tok, t3) = (
        FakeDaemon::start_private(),
        std::process::id(),
        b"token-after-rotation",
        Duration::from_secs(3),
    );
    let inst1 = daemon.instance_id;

    // Case 1: token rotates on disk before Challenge during startup wait; attempt 1
    // sends zero Auth, marks Unauthorized, and wait_for_daemon succeeds on attempt 2.
    let (pipe_path, tok_path) = (daemon.pipe.0.clone(), daemon.paths.token.clone());
    let next1 = daemon.pipe.1.lock().await.take().unwrap();
    let (auth1_tx, auth1_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        next1.connect().await.unwrap();
        let next2 = mk_pipe(&pipe_path, false);
        let mut io = Framed::new(next1, ServerCodec::pre_auth(Codec::MessagePack));
        let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
            panic!("expected Hello");
        };
        io.codec_mut().set_codec(hello.codec);
        let cn = hello.client_nonce.expect("client sends client_nonce");
        std::fs::write(&tok_path, "token-after-rotation\n").unwrap();
        let (nonce, inst) = (Nonce::random(), inst1);
        io.send(ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: Some(pid),
            instance_id: Some(inst),
            server_proof: Some(fleet_protocol::server_token_proof(
                new_tok, &cn, &nonce, pid, &inst,
            )),
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        let _ = auth1_tx.send(io.next().await.is_some());
        drop(io);

        next2.connect().await.unwrap();
        let script = Script {
            token: new_tok.to_vec(),
            daemon_pid: Some(pid),
            instance_id: Some(inst1),
            ..Script::default()
        };
        Fake::accept(next2, &script).await.expect("retry handshake")
    });

    let (cn, sp) = (daemon.connector(), crate::SpawnOptions::default());
    let res = tokio::time::timeout(t3, cn.connect_or_spawn(&sp))
        .await
        .expect("rotated token retry timed out");
    assert!(res.is_ok(), "rotated token retry failed: {res:?}");
    assert!(!auth1_rx.await.unwrap(), "attempt 1 must send zero Auth");
    let _fake2 = server.await.unwrap();

    // Case 2: unchanged token on disk fails ServerIdentity with zero Auth and zero retries.
    let daemon2 = FakeDaemon::start_private();
    let inst2 = daemon2.instance_id;
    let (mut sub2, first2) = start(&daemon2, 10).await;
    let pipe_path2 = daemon2.pipe.0.clone();
    let next2 = daemon2.pipe.1.lock().await.take().unwrap();
    let attempts2 = Arc::new(AtomicUsize::new(0));
    let attempts2_c = Arc::clone(&attempts2);
    let (auth2_tx, auth2_rx) = tokio::sync::oneshot::channel();
    let server2 = tokio::spawn(async move {
        next2.connect().await.unwrap();
        attempts2_c.fetch_add(1, Ordering::SeqCst);
        let _spare = mk_pipe(&pipe_path2, false);
        let mut io = Framed::new(next2, ServerCodec::pre_auth(Codec::MessagePack));
        let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
            panic!("expected Hello");
        };
        io.codec_mut().set_codec(hello.codec);
        let cn = hello.client_nonce.expect("client sends client_nonce");
        let (nonce, inst) = (Nonce::random(), inst2);
        io.send(ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: Some(pid),
            instance_id: Some(inst),
            server_proof: Some(fleet_protocol::server_token_proof(
                b"other-token",
                &cn,
                &nonce,
                pid,
                &inst,
            )),
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        let _ = auth2_tx.send(io.next().await.is_some());
    });

    drop(first2);
    let item2 = tokio::time::timeout(t3, sub2.next())
        .await
        .expect("unchanged token must stop immediately");
    server2.await.unwrap();
    assert!(item2.is_none());
    assert!(matches!(sub2.error(), Some(ClientError::ServerIdentity(_))));
    assert!(!auth2_rx.await.unwrap(), "must send zero Auth");
    assert_eq!(attempts2.load(Ordering::SeqCst), 1);
}

#[cfg(windows)]
#[tokio::test]
async fn nested_agent_ancestor_uses_token_proof_while_issuer_requires_session_proof() {
    let ancestor = FakeDaemon::start_private();
    let issuer = FakeDaemon::start_private();
    let cred =
        fleet_core::session_credential::SessionCredential::generate(fleet_core::SessionId::new());
    let mut opts = ancestor.connector().options().clone();
    opts.session_credential = Some(cred);
    opts.session_homes = vec![issuer.paths.home.clone(), ancestor.paths.home.clone()];
    assert!(crate::targets_session_home(&opts, &ancestor.paths.home));
    assert!(crate::targets_session_home(&opts, &issuer.paths.home));

    let anc_script = Script {
        daemon_pid: Some(std::process::id()),
        instance_id: Some(ancestor.instance_id),
        ..Script::default()
    };
    let iss_script = Script {
        daemon_pid: Some(std::process::id()),
        instance_id: Some(issuer.instance_id),
        ..Script::default()
    };
    let anc_cn = Connector::new(ancestor.paths.clone(), opts.clone());
    let (anc_res, anc_acc) = tokio::join!(anc_cn.connect(), async {
        Fake::accept(ancestor.accept_stream().await, &anc_script).await
    });
    assert!(anc_res.is_ok() && anc_acc.is_ok(), "ancestor: {anc_res:?}");

    let iss_cn = Connector::new(issuer.paths.clone(), opts);
    let (iss_res, iss_acc) = tokio::join!(iss_cn.connect(), async {
        Fake::accept(issuer.accept_stream().await, &iss_script).await
    });
    assert!(matches!(iss_res, Err(ClientError::ServerIdentity(_))));
    assert!(iss_acc.is_err());
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn token_reread_sharing_violation_stays_retryable_instead_of_server_identity() {
    use fleet_protocol::{
        Challenge, ClientMessage, Codec, Nonce, ProtocolRange, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
    use tokio_util::codec::Framed;

    let (daemon, pid) = (FakeDaemon::start_private(), std::process::id());
    let inst = daemon.instance_id;
    let tok_path = daemon.paths.token.clone();
    let pipe = daemon.pipe.1.lock().await.take().unwrap();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        pipe.connect().await.unwrap();
        let mut io = Framed::new(pipe, ServerCodec::pre_auth(Codec::MessagePack));
        let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
            panic!("expected Hello");
        };
        io.codec_mut().set_codec(hello.codec);
        let cn = hello.client_nonce.expect("client_nonce");
        let _held = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&tok_path)
            .unwrap();
        let nonce = Nonce::random();
        io.send(ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: Some(pid),
            instance_id: Some(inst),
            server_proof: Some(fleet_protocol::server_token_proof(
                b"other-token",
                &cn,
                &nonce,
                pid,
                &inst,
            )),
            session_server_proof: None,
            remote_server_proof: None,
        }))
        .await
        .unwrap();
        let saw_auth = io.next().await.is_some();
        let _ = done_rx.await;
        saw_auth
    });

    let cn = daemon.connector();
    let dl = tokio::time::Instant::now() + Duration::from_millis(250);
    let err = cn.connect_until(dl).await.unwrap_err();
    let _ = done_tx.send(());
    assert!(!server.await.unwrap(), "must send zero Auth");
    assert!(
        matches!(&err, ClientError::Io { source, .. } if source.raw_os_error() == Some(32)),
        "expected raw sharing violation (32), got {err:?}"
    );
    assert!(err.is_retryable_connect(), "{err:?}");
    assert!(!crate::resumable::is_fatal(&err), "{err:?}");
    let exp = cn.connect_until(tokio::time::Instant::now()).await;
    assert!(matches!(exp, Err(ClientError::Timeout { .. })));
}

#[tokio::test]
async fn connect_or_spawn_does_not_retry_pre_challenge_unauthorized() {
    use fleet_protocol::{
        ClientMessage, Codec, GoodbyeReason::Unauthorized, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    let dm = Arc::new(FakeDaemon::start());
    let ac = Arc::new(AtomicUsize::new(0));
    let (sd, sa) = (Arc::clone(&dm), Arc::clone(&ac));
    let srv = tokio::spawn(async move {
        for _ in 0..3 {
            let cd = ServerCodec::pre_auth(Codec::MessagePack);
            let mut io = tokio_util::codec::Framed::new(sd.accept_stream().await, cd);
            sa.fetch_add(1, Ordering::SeqCst);
            let Some(Ok(Ok(ClientMessage::Hello(hl)))) = io.next().await else {
                panic!("Hello")
            };
            io.codec_mut().set_codec(hl.codec);
            let msg = ServerMessage::Goodbye {
                reason: Unauthorized,
            };
            io.send(msg).await.unwrap();
        }
    });
    let (cn, sp, t2) = (
        dm.connector(),
        crate::SpawnOptions::default(),
        Duration::from_secs(2),
    );
    let (mut ch, mut bd) = (None, crate::spawn::AuthBudget::new(1));
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    let fut =
        crate::spawn::wait_for_daemon(&cn, &mut ch, &sp, dl, &mut bd, || spawn_timeout_err(t2));
    let res = tokio::time::timeout(t2, fut).await.unwrap();
    srv.abort();
    let ok = matches!(res, Err(ClientError::Rejected(Unauthorized)));
    assert!(ok && ac.load(Ordering::SeqCst) == 1);
}

#[tokio::test]
async fn resumable_unauthorized_is_fatal() {
    use fleet_core::session_credential::SessionCredential;
    use fleet_protocol::{ClientKind, GoodbyeReason::Unauthorized};
    use tokio::time::timeout;
    fn assert_traits<T: Send + Sync + Unpin + std::fmt::Debug>() {}
    assert_traits::<ResumableSubscription>();

    let (rd, t2) = (FakeDaemon::start(), Duration::from_secs(2));
    let mut ro = ConnectOptions::new(ClientKind::Remote, "remote-test");
    (ro.session_credential, ro.session_homes_unknown) = (None, false);
    ro.session_homes.clear();
    let rc = Connector::new(rd.paths.clone(), ro);
    let mut bd = crate::spawn::AuthBudget::new(1);
    let reject_script = Script {
        reject_auth: true,
        #[cfg(windows)]
        daemon_pid: Some(std::process::id()),
        #[cfg(windows)]
        instance_id: Some(rd.instance_id),
        ..Script::default()
    };
    let (res, acc) = tokio::join!(rc.connect_detailed(&mut bd), async {
        Fake::accept(rd.accept_stream().await, &reject_script).await
    });
    let rej = matches!(res, Err(ClientError::Rejected(Unauthorized)));
    assert!(acc.is_err() && rej && !bd.rejected);

    let tok = format!("{}\n", String::from_utf8_lossy(TOKEN));
    for (sess, has_spawn) in [(true, false), (false, false), (false, true)] {
        #[cfg(windows)]
        let dm = Arc::new(FakeDaemon::start_private());
        #[cfg(not(windows))]
        let dm = Arc::new(FakeDaemon::start());
        let mut co = dm.connector().options().clone();
        let sess_cred = sess.then(|| SessionCredential::generate(fleet_core::SessionId::new()));
        co.session_credential = sess_cred.clone();
        let (cn, mut opts) = (Connector::new(dm.paths.clone(), co), quick());
        opts.spawn = has_spawn.then(Default::default);
        let init_s = Script {
            session: sess_cred.as_ref().map(|c| (*c.session(), *c.secret())),
            #[cfg(windows)]
            daemon_pid: Some(std::process::id()),
            #[cfg(windows)]
            instance_id: Some(dm.instance_id),
            ..Script::default()
        };
        let (sub, first) = tokio::join!(
            ResumableSubscription::connect(&cn, SubscriptionFilter::default(), None, opts),
            async {
                let mut fk = dm.accept_with(&init_s).await;
                fk.accept_subscribe(1, 10).await;
                fk
            }
        );
        let (mut sub, ac, sd) = (sub.unwrap(), Arc::new(AtomicUsize::new(0)), Arc::clone(&dm));
        if sess {
            std::fs::remove_file(&dm.paths.token).unwrap();
        }
        let disc = std::fs::read(&dm.paths.discovery).unwrap();
        if has_spawn {
            std::fs::remove_file(&dm.paths.discovery).unwrap();
        }
        #[cfg(not(windows))]
        let _lk = has_spawn.then(|| {
            let lp = dm.paths.run_dir.join("fleetd.lock");
            let f = std::fs::File::create(&lp).unwrap();
            f.try_lock().unwrap();
            f
        });
        let rej_s = Script {
            reject_auth: true,
            session: sess_cred.as_ref().map(|c| (*c.session(), *c.secret())),
            #[cfg(windows)]
            daemon_pid: Some(std::process::id()),
            #[cfg(windows)]
            instance_id: Some(dm.instance_id),
            ..Script::default()
        };
        let sn = Arc::clone(&ac);
        let srv = tokio::spawn(async move {
            for _ in 0..3 {
                let (s, _) = (sd.accept_stream().await, sn.fetch_add(1, Ordering::SeqCst));
                let _ = Fake::accept(s, &rej_s).await;
            }
        });
        drop(first);
        let hk = Arc::new(crate::spawn::WaitHook::default());
        let nxt = crate::spawn::WAIT_HOOK.scope(Arc::clone(&hk), sub.next());
        let run = async {
            let r = nxt.await;
            hk.n[3].notify_one();
            r
        };
        let pub_d = async {
            if has_spawn {
                tokio::select! { () = hk.n[0].notified() => {}, () = hk.n[3].notified() => panic!("no wait") }
                let tmp = dm.paths.discovery.with_extension("tmp");
                write_test_file(&tmp, &disc);
                std::fs::rename(&tmp, &dm.paths.discovery).unwrap();
            }
        };
        let j = futures::future::join(run, pub_d);
        let (item, ()) = timeout(t2, j).await.unwrap();
        assert!(item.is_none());
        let se = matches!(
            sub.error(),
            Some(ClientError::SessionCredentialOnlyRejected(Unauthorized))
        );
        let te = matches!(sub.error(), Some(ClientError::Rejected(Unauthorized)));
        assert!(se == sess && te != sess && ac.load(Ordering::SeqCst) == 1);
        write_test_file(&dm.paths.token, tok.as_bytes());
        assert!(timeout(t2, sub.next()).await.unwrap().is_none() && ac.load(Ordering::SeqCst) == 1);
        srv.abort();
    }
}

#[cfg(windows)]
#[tokio::test]
async fn windows_mismatched_discovery_pipe_fails_identity_before_open() {
    use tokio::net::windows::named_pipe::ClientOptions;

    let daemon = FakeDaemon::start_private();
    let other_path = PathBuf::from(format!(
        r"\\.\pipe\fleetd-{:08x}deadbeef",
        std::process::id()
    ));
    let other_pipe = mk_pipe(&other_path, true);
    let opens = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&opens);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let probe = tokio::spawn(async move {
        let _ = ready_tx.send(());
        if other_pipe.connect().await.is_ok() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    ready_rx.await.unwrap();
    tokio::task::yield_now().await;

    write_discovery_atomic(
        &daemon.paths.discovery,
        std::process::id(),
        other_path.clone(),
    );
    let err = daemon.connector().connect().await.unwrap_err();
    assert!(matches!(err, ClientError::ServerIdentity(_)), "{err:?}");
    assert_eq!(opens.load(Ordering::SeqCst), 0);

    // Sentinel open confirms the single listening alternate pipe instance stayed unconsumed.
    let sentinel = ClientOptions::new()
        .open(&other_path)
        .expect("alternate pipe must remain unconsumed");
    tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .unwrap()
        .unwrap();
    drop(sentinel);
    assert_eq!(opens.load(Ordering::SeqCst), 1);
}

#[cfg(windows)]
#[tokio::test]
async fn windows_discovery_pid_mismatch_retries_without_spending_unauthorized_budget() {
    let dm = Arc::new(FakeDaemon::start_private());
    let real_pid = std::process::id();
    let wrong_pid = real_pid.wrapping_add(4);
    write_discovery_atomic(&dm.paths.discovery, wrong_pid, dm.pipe.0.clone());

    let err = dm.connector().connect().await.unwrap_err();
    assert!(err.is_outdated_discovery(), "{err:?}");
    assert!(err.is_retryable_connect(), "{err:?}");

    let (t3, sd, ac) = (
        Duration::from_secs(3),
        Arc::clone(&dm),
        Arc::new(AtomicUsize::new(0)),
    );
    let sa = Arc::clone(&ac);
    let reject = Script {
        reject_auth: true,
        daemon_pid: Some(real_pid),
        instance_id: Some(dm.instance_id),
        ..Script::default()
    };
    let hk = Arc::new(crate::spawn::WaitHook::default());
    let hk_srv = Arc::clone(&hk);
    let srv = tokio::spawn(async move {
        // Wait until wait_for_daemon processes the mismatched-PID retry and confirms
        // the unauthorized retry budget stayed at zero, then publish the live PID.
        hk_srv.n[1].notified().await;
        assert!(hk_srv.outdated_seen.load(Ordering::Acquire) >= 1);
        assert_eq!(
            hk_srv.budget_retries_after_outdated.load(Ordering::Acquire),
            0
        );
        write_discovery_atomic(&sd.paths.discovery, real_pid, sd.pipe.0.clone());
        let _ = Fake::accept(sd.accept_stream().await, &reject).await;
        sa.fetch_add(1, Ordering::SeqCst);
        let _ok = sd.accept().await;
        sa.fetch_add(1, Ordering::SeqCst);
    });
    let (cn, sp, mut ch, mut bd) = (
        dm.connector(),
        crate::SpawnOptions::default(),
        None,
        crate::spawn::AuthBudget::new(1),
    );
    let dl = tokio::time::Instant::now() + t3;
    let fut =
        crate::spawn::wait_for_daemon(&cn, &mut ch, &sp, dl, &mut bd, || spawn_timeout_err(t3));
    let client = tokio::time::timeout(t3, crate::spawn::WAIT_HOOK.scope(hk, fut))
        .await
        .unwrap()
        .expect("outdated discovery must not spend Unauthorized budget");
    assert!(client.is_connected());
    drop(client);
    srv.await.unwrap();
    assert_eq!(ac.load(Ordering::SeqCst), 2);
}

#[cfg(windows)]
#[tokio::test]
async fn windows_spawned_child_exit_rejects_unbound_and_mismatched_lock_holder() {
    use fleet_core::win_ipc_acl::{
        LOCK_MARKER_LEN, LOCK_MARKER_OFFSET, LockHolder, current_process_creation_time,
        open_private_file, try_lock_range,
    };
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let t3 = Duration::from_secs(3);
    let spawn_exited = || {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--help")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .unwrap();
        let _ = child.wait();
        Some(child)
    };

    // Case 1: Unbound lock after spawned child exits fails ServerIdentity with zero pipe opens.
    let dm1 = FakeDaemon::start_private();
    dm1.drop_lock();
    let lp1 = dm1.paths.run_dir.join("fleetd.lock");
    let raw_lock = open_private_file(&lp1, true).unwrap();
    raw_lock.set_len(0).unwrap();
    assert!(try_lock_range(&raw_lock, LOCK_MARKER_OFFSET, LOCK_MARKER_LEN, true).unwrap());
    let (cn1, sp1, mut ch1, mut bd1) = (
        dm1.connector(),
        crate::SpawnOptions::default(),
        spawn_exited(),
        crate::spawn::AuthBudget::new(1),
    );
    let dl1 = tokio::time::Instant::now() + t3;
    let err1 = crate::spawn::wait_for_daemon(&cn1, &mut ch1, &sp1, dl1, &mut bd1, || {
        spawn_timeout_err(t3)
    })
    .await
    .unwrap_err();
    assert!(matches!(err1, ClientError::ServerIdentity(_)), "{err1:?}");
    drop(raw_lock);

    // Case 2: Mismatched creation_time in LockHolder fails ServerIdentity before handshake.
    let dm2 = FakeDaemon::start_private();
    let bad_ct = LockHolder::new(
        std::process::id(),
        current_process_creation_time().unwrap().wrapping_add(1),
        dm2.pipe.0.to_string_lossy().into_owned(),
        dm2.instance_id.as_bytes(),
    );
    dm2.overwrite_lock_holder(&bad_ct);
    let (cn2, sp2, mut ch2, mut bd2) = (
        dm2.connector(),
        crate::SpawnOptions::default(),
        spawn_exited(),
        crate::spawn::AuthBudget::new(1),
    );
    let dl2 = tokio::time::Instant::now() + t3;
    let err2 = crate::spawn::wait_for_daemon(&cn2, &mut ch2, &sp2, dl2, &mut bd2, || {
        spawn_timeout_err(t3)
    })
    .await
    .unwrap_err();
    assert!(matches!(err2, ClientError::ServerIdentity(_)), "{err2:?}");

    // Case 3: Challenge instance_id mismatch fails ServerIdentity with zero Auth sent.
    let dm3 = Arc::new(FakeDaemon::start_private());
    let sd3 = Arc::clone(&dm3);
    let wrong_inst = Script {
        daemon_pid: Some(std::process::id()),
        instance_id: Some(fleet_protocol::Nonce::random()),
        ..Script::default()
    };
    let srv3 =
        tokio::spawn(async move { Fake::accept(sd3.accept_stream().await, &wrong_inst).await });
    let (cn3, sp3, mut ch3, mut bd3) = (
        dm3.connector(),
        crate::SpawnOptions::default(),
        spawn_exited(),
        crate::spawn::AuthBudget::new(1),
    );
    let dl3 = tokio::time::Instant::now() + t3;
    let err3 = crate::spawn::wait_for_daemon(&cn3, &mut ch3, &sp3, dl3, &mut bd3, || {
        spawn_timeout_err(t3)
    })
    .await
    .unwrap_err();
    assert!(matches!(err3, ClientError::ServerIdentity(_)), "{err3:?}");
    assert!(
        srv3.await.unwrap().is_err(),
        "server must observe zero Auth"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_lock_holder_handoff_and_post_handshake_lock_drop() {
    use fleet_core::win_ipc_acl::{
        LockHolder, current_process_creation_time, is_process_handle_alive,
    };
    use std::os::windows::io::AsHandle as _;
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let t3 = Duration::from_secs(3);
    let spawn_live = || {
        let mut cmd = Command::new("sort.exe");
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd.creation_flags(0x0800_0000).spawn().unwrap()
    };

    // Case 1: Live child blocks alternate daemon handshake; once child exits, handoff succeeds.
    let dm = Arc::new(FakeDaemon::start_private());
    let ac = Arc::new(AtomicUsize::new(0));
    let (sd, sa) = (Arc::clone(&dm), Arc::clone(&ac));
    let srv = tokio::spawn(async move {
        let fake = sd.accept().await;
        sa.fetch_add(1, Ordering::SeqCst);
        fake
    });
    let mut ch = Some(spawn_live());
    let stdin = ch.as_mut().unwrap().stdin.take();
    let child_proc = ch
        .as_ref()
        .unwrap()
        .as_handle()
        .try_clone_to_owned()
        .unwrap();
    let (cn, sp, mut bd) = (
        dm.connector(),
        crate::SpawnOptions::default(),
        crate::spawn::AuthBudget::new(1),
    );
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    let hk = Arc::new(crate::spawn::WaitHook::default());
    let fut =
        crate::spawn::wait_for_daemon(&cn, &mut ch, &sp, dl, &mut bd, || spawn_timeout_err(t3));
    let mut wf = Box::pin(crate::spawn::WAIT_HOOK.scope(Arc::clone(&hk), fut));
    // Drive wait_for_daemon through a confirmed ExpectedPid mismatch retry while child stays alive.
    tokio::select! { _ = &mut wf => panic!("early exit"), () = hk.n[1].notified() => {} }
    assert!(hk.outdated_seen.load(Ordering::Acquire) >= 1);
    assert!(is_process_handle_alive(child_proc.as_handle()));
    assert_eq!(ac.load(Ordering::SeqCst), 0);
    drop(stdin);
    let client = tokio::time::timeout(t3, wf)
        .await
        .unwrap()
        .expect("lock holder handoff must succeed");
    assert_eq!(ac.load(Ordering::SeqCst), 1);
    drop(client);
    let _ = srv.await.unwrap();
    let _ = ch.unwrap().wait();

    // Case 2: Lock holder releases fleetd.lock before post-handshake re-check -> NotRunning.
    // Case 3: Lock holder changes instance_id before post-handshake re-check -> ServerIdentity.
    for swap_holder in [false, true] {
        let dm = Arc::new(FakeDaemon::start_private());
        let sd = Arc::clone(&dm);
        let srv = tokio::spawn(async move { sd.accept().await });
        let mut child = spawn_live();
        drop(child.stdin.take());
        let _ = child.wait();
        let mut ch = Some(child);
        let (cn, sp, mut bd) = (
            dm.connector(),
            crate::SpawnOptions::default(),
            crate::spawn::AuthBudget::new(1),
        );
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        let hk = Arc::new(crate::spawn::WaitHook::default());
        hk.pause.store(true, Ordering::Release);
        let fut =
            crate::spawn::wait_for_daemon(&cn, &mut ch, &sp, dl, &mut bd, || spawn_timeout_err(t3));
        let mut wf = Box::pin(crate::spawn::WAIT_HOOK.scope(Arc::clone(&hk), fut));
        tokio::select! { _ = &mut wf => panic!("early {swap_holder}"), () = hk.n[2].notified() => {} }
        if swap_holder {
            let other = LockHolder::new(
                std::process::id(),
                current_process_creation_time().unwrap(),
                dm.pipe.0.to_string_lossy().into_owned(),
                fleet_protocol::Nonce::random().as_bytes(),
            );
            dm.overwrite_lock_holder(&other);
        } else {
            dm.drop_lock();
        }
        hk.n[3].notify_one();
        let err = tokio::time::timeout(t3, wf).await.unwrap().unwrap_err();
        if swap_holder {
            assert!(matches!(err, ClientError::ServerIdentity(_)), "{err:?}");
        } else {
            assert!(matches!(err, ClientError::NotRunning(_)), "{err:?}");
        }
        let _ = srv.await.unwrap();
    }
}

#[tokio::test]
async fn connect_reconnects_once_on_confirmed_token_rotation() {
    use fleet_protocol::{Challenge, ClientMessage::Hello, Codec, Nonce, ServerCodec};
    use futures::{SinkExt as _, StreamExt as _};
    #[cfg(windows)]
    let daemon = Arc::new(FakeDaemon::start_private());
    #[cfg(not(windows))]
    let daemon = Arc::new(FakeDaemon::start());
    let (pid, nt, sd) = (std::process::id(), b"rotated-token", Arc::clone(&daemon));
    let srv = tokio::spawn(async move {
        let cd = ServerCodec::pre_auth(Codec::MessagePack);
        let mut io = tokio_util::codec::Framed::new(sd.accept_stream().await, cd);
        let Ok(Ok(Hello(h))) = io.next().await.unwrap() else {
            unreachable!()
        };
        io.codec_mut().set_codec(h.codec);
        std::fs::write(&sd.paths.token, "rotated-token\n").unwrap();
        #[cfg(windows)]
        let inst = sd.instance_id;
        #[cfg(not(windows))]
        let inst = Nonce::random();
        let (cn, nonce) = (h.client_nonce.unwrap(), Nonce::random());
        let sp = fleet_protocol::server_token_proof(nt, &cn, &nonce, pid, &inst);
        let msg = fleet_protocol::ServerMessage::Challenge(Challenge {
            nonce,
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: Some(pid),
            instance_id: Some(inst),
            server_proof: Some(sp),
            session_server_proof: None,
            remote_server_proof: None,
        });
        io.send(msg).await.unwrap();
        assert!(io.next().await.is_none());
        drop(io);
        let sc = Script {
            token: nt.to_vec(),
            #[cfg(windows)]
            daemon_pid: Some(pid),
            #[cfg(windows)]
            instance_id: Some(inst),
            ..Script::default()
        };
        Fake::accept(sd.accept_stream().await, &sc).await.unwrap()
    });
    let r = tokio::time::timeout(Duration::from_secs(3), daemon.connector().connect()).await;
    assert!(r.unwrap().is_ok());
    srv.await.unwrap();
}

#[tokio::test]
async fn connect_inputs_recheck_deadline_before_and_between_reads() {
    use crate::client::read_connect_inputs_until as read_in;
    use crate::client::{run_handshake_blocking as run_blk, run_if_unexpired};
    use std::sync::{atomic::AtomicBool, mpsc};
    struct W(AtomicBool);
    impl std::task::Wake for W {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    tokio::time::pause();
    let want = Duration::from_millis(75);
    let is_want = |r: &ClientError| matches!(r, ClientError::Timeout { method: "handshake", after } if *after == want);
    let ran = Arc::new(AtomicBool::new(false));
    let wk = Arc::new(W(AtomicBool::new(false)));
    let waker = std::task::Waker::from(Arc::clone(&wk));
    let mut cx = std::task::Context::from_waker(&waker);
    for mode in [0_u8, 1, 2, 3] {
        let ((tx, rx), (gx, gr)) = (mpsc::channel(), mpsc::channel::<()>());
        let (dg, tg) = match mode {
            1 | 3 => (Some((tx, gr)), None),
            2 => (None, Some((tx, gr))),
            _ => (None, None),
        };
        let mk = |g: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>, mark: bool, miss: bool| {
            let r = Arc::clone(&ran);
            move || {
                g.map(|(a, b)| (a.send(()), b.recv()));
                mark.then(|| r.store(true, Ordering::Release));
                Ok((!miss).then(Vec::new))
            }
        };
        let dl = tokio::time::Instant::now() + Duration::from_secs(u64::from(mode != 0));
        let (rd, rt) = (mk(dg, mode == 0, mode == 3), mk(tg, mode != 2, false));
        let mut fut = Box::pin(read_in((dl, want), None, "".into(), rd, rt));
        if mode != 0 {
            while rx.try_recv().is_err() {
                assert!(fut.as_mut().poll(&mut cx).is_pending());
                tokio::task::yield_now().await;
            }
            wk.0.store(false, Ordering::Release);
            gx.send(()).unwrap();
            while !wk.0.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            tokio::time::advance(Duration::from_secs(2)).await;
        }
        assert!(is_want(&fut.await.unwrap_err()) && !ran.load(Ordering::Acquire));
    }
    let rt = tokio::runtime::Handle::current();
    let now = tokio::time::Instant::now();
    let (rw, cr, fl) = (Arc::clone(&ran), Arc::clone(&ran), AtomicBool::new(false));
    let th = std::thread::spawn(move || {
        run_if_unexpired((&rt, now), &fl, || rw.store(true, Ordering::Release))
    });
    assert!(th.join().unwrap().is_none() && !ran.load(Ordering::Acquire));
    let sem = Arc::new(tokio::sync::Semaphore::new(1));
    let (dl, sp) = ((now + Duration::from_secs(1), want), Some(&sem));
    let ((tx, rx), (gx, gr)) = (mpsc::channel(), mpsc::channel::<()>());
    let mut rfut = Box::pin(run_blk("t", dl, sp, move |_| (tx.send(()), gr.recv())));
    assert!(rfut.as_mut().poll(&mut cx).is_pending() && rx.recv_timeout(want * 20).is_ok());
    let mut cap = Box::pin(run_blk("t", dl, sp, move |_| {
        cr.swap(true, Ordering::Release)
    }));
    assert!(cap.as_mut().poll(&mut cx).is_pending() && !ran.load(Ordering::Acquire));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(is_want(&cap.await.unwrap_err()) && !ran.load(Ordering::Acquire));
    assert!(is_want(&rfut.await.unwrap_err()));
    let _ = gx.send(());
    tokio::time::resume();
    let d2 = (tokio::time::Instant::now() + Duration::from_secs(5), want);
    let ok = read_in(d2, sp, "".into(), || Ok(Some(())), || Ok(None)).await;
    let pm = Arc::clone(&sem).try_acquire_owned().unwrap();
    let mut qf = Box::pin(run_blk("t", d2, sp, |_| ()));
    wk.0.store(false, Ordering::Release);
    assert!(ok.is_ok() && qf.as_mut().poll(&mut cx).is_pending());
    drop(pm);
    assert!(wk.0.load(Ordering::Acquire));
}

#[cfg(unix)]
#[tokio::test]
async fn unix_connect_retains_nonzero_handshake_timeout_on_silent_peer() {
    let (d, want) = (FakeDaemon::start(), Duration::from_millis(40));
    let opts = ConnectOptions::default().handshake_timeout(want);
    let cn = Connector::new(d.paths.clone(), opts);
    let acc = tokio::spawn(async move {
        let _s = d.accept_stream().await;
        futures::future::pending::<()>().await;
    });
    let err = cn.connect().await.unwrap_err();
    acc.abort();
    assert!(matches!(err, ClientError::Timeout { method: "handshake", after } if after == want));
}

#[cfg(windows)]
#[test]
fn windows_lock_holder_read_protocol_rejects_cross_owner_pairing_and_classifies_states() {
    use crate::paths::{LiveLockHolder as H, read_live_lock_holder_with_hook as read_h};
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, LOCK_HOLDER_LEN as HL,
        LOCK_HOLDER_OFFSET as HO, LOCK_MARKER_LEN as ML, LOCK_MARKER_OFFSET as MO, LockHolder,
        SHARING_RETRY_BUDGET, current_process_creation_time, ensure_private_dir,
        open_exclusive_lock_file_in_dir, open_private_file, try_lock_range as lock_r,
        unlock_range as unlock_r,
    };

    let base = tempfile::tempdir().unwrap();
    let paths = Paths::new(base.path().join("home"));
    ensure_private_dir(&paths.home).unwrap();
    ensure_private_dir(&paths.run_dir).unwrap();
    let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
    let lp = paths.run_dir.join("fleetd.lock");
    let open_excl = || {
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl).unwrap()
    };
    let (pid, ct) = (std::process::id(), current_process_creation_time().unwrap());
    let mk = |hex: char| {
        let pipe = format!(r"\\.\pipe\fleetd-{}", hex.to_string().repeat(32));
        LockHolder::new(pid, ct, pipe, fleet_protocol::Nonce::random().as_bytes())
    };
    let (holder_a, holder_b) = (mk('a'), mk('b'));
    let state = || read_h(&lp, &|| true, || {}).unwrap();

    // Holding write-exclusive fleetd.lock before byte 4097 is locked reports locked/Starting.
    let pre_marker = open_excl();
    assert!(paths.daemon_is_locked().unwrap() && state() == H::Starting);
    drop(pre_marker);
    assert!(!paths.daemon_is_locked().unwrap() && state() == H::Unlocked);

    // Owner A drops mid-read while shared [0, 4096) is held; successor B takes 4097
    // but cannot lock [0, 4096) or publish 4096 until the reader releases [0, 4096).
    let mut owner_a = Some(open_excl());
    {
        let a = owner_a.as_ref().unwrap();
        assert!(lock_r(a, IO, IL, true).unwrap() && lock_r(a, HO, HL, true).unwrap());
        holder_a.write_to_file(a).unwrap();
        assert!(lock_r(a, MO, ML, true).unwrap());
        unlock_r(a, HO, HL).unwrap();
    }
    let mut owner_b: Option<std::fs::File> = None;
    let res = read_h(&lp, &|| true, || {
        drop(owner_a.take());
        let b = open_excl();
        assert!(lock_r(&b, IO, IL, true).unwrap() && !lock_r(&b, HO, HL, true).unwrap());
        owner_b = Some(b);
    })
    .unwrap();
    assert_eq!(res, H::Starting);

    // After the reader drops shared [0, 4096), successor B publishes its record.
    let b = owner_b.take().unwrap();
    assert!(paths.daemon_is_locked().unwrap() && state() == H::Starting);
    assert!(lock_r(&b, HO, HL, true).unwrap());
    assert!(paths.daemon_is_locked().unwrap() && state() == H::Starting);
    holder_b.write_to_file(&b).unwrap();
    assert!(lock_r(&b, MO, ML, true).unwrap());
    unlock_r(&b, HO, HL).unwrap();
    assert_eq!(state(), H::Bound(holder_b));

    // Owner dropping mid-read without a successor yields Unlocked.
    let mut owner_b_opt = Some(b);
    assert_eq!(
        read_h(&lp, &|| true, || drop(owner_b_opt.take())).unwrap(),
        H::Unlocked
    );

    // Whole-file lock and byte-0-only lock both report UnsupportedFormat; marker-only is Unbound.
    let whole = open_private_file(&lp, true).unwrap();
    whole.try_lock().unwrap();
    assert!(paths.daemon_is_locked().unwrap() && state() == H::UnsupportedFormat);
    drop(whole);

    let byte0 = open_private_file(&lp, true).unwrap();
    assert!(lock_r(&byte0, HO, 1, true).unwrap());
    assert!(paths.daemon_is_locked().unwrap() && state() == H::UnsupportedFormat);
    drop(byte0);

    let unbound = open_private_file(&lp, true).unwrap();
    unbound.set_len(0).unwrap();
    assert!(lock_r(&unbound, MO, ML, true).unwrap());
    assert!(paths.daemon_is_locked().unwrap() && state() == H::Unbound);
    drop(unbound);
}

#[cfg(windows)]
#[test]
fn windows_lock_holder_requires_both_readiness_and_ownership_markers() {
    use crate::paths::{LiveLockHolder as H, read_live_lock_holder_with_hook as read_h};
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, LOCK_MARKER_LEN as ML,
        LOCK_MARKER_OFFSET as MO, LockHolder, current_process_creation_time, ensure_private_dir,
        open_private_file, try_lock_range as lock_r, unlock_range as unlock_r,
    };

    let base = tempfile::tempdir().unwrap();
    let paths = Paths::new(base.path().join("home"));
    ensure_private_dir(&paths.home).unwrap();
    ensure_private_dir(&paths.run_dir).unwrap();
    let lp = paths.run_dir.join("fleetd.lock");
    let pipe = format!(r"\\.\pipe\fleetd-{}", "c".repeat(32));
    let holder = LockHolder::new(
        std::process::id(),
        current_process_creation_time().unwrap(),
        pipe,
        fleet_protocol::Nonce::random().as_bytes(),
    );

    let owner = open_private_file(&lp, true).unwrap();
    holder.write_to_file(&owner).unwrap();
    assert!(lock_r(&owner, MO, ML, true).unwrap());
    assert_eq!(read_h(&lp, &|| true, || {}).unwrap(), H::Unbound);

    assert!(lock_r(&owner, IO, IL, true).unwrap());
    assert_eq!(read_h(&lp, &|| true, || {}).unwrap(), H::Bound(holder));

    assert_eq!(
        read_h(&lp, &|| true, || unlock_r(&owner, IO, IL).unwrap()).unwrap(),
        H::Unbound
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_startup_lock_waiting_unsupported_format_diagnostic_and_pipe_rotation_handoff() {
    use crate::client::ConnectTarget;
    use fleet_core::win_ipc_acl::{
        LOCK_HOLDER_LEN as HL, LOCK_HOLDER_OFFSET as HO, LOCK_MARKER_LEN as ML,
        LOCK_MARKER_OFFSET as MO, LockHolder, current_process_creation_time, open_private_file,
        try_lock_range as lock_r, unlock_range as unlock_r,
    };
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    async fn dial_old(cn: &Connector, h: &LockHolder, t3: Duration) -> ClientError {
        let t = ConnectTarget::ExpectedHolder(h.clone());
        let mut bd = crate::spawn::AuthBudget::new(1);
        cn.connect_with_target_until_detailed(tokio::time::Instant::now() + t3, &mut bd, &t)
            .await
            .unwrap_err()
    }

    let t3 = Duration::from_secs(3);

    // Case 1: Daemon holds byte 4097 before publishing byte 4096; wait_for_daemon
    // skips duplicate launch and connects once the holder record is published.
    let dm1 = Arc::new(FakeDaemon::start_private());
    unlock_r(dm1.lock.lock().unwrap().as_ref().unwrap(), MO, ML).unwrap();
    let err_start = dm1.connector().connect().await.unwrap_err();
    assert!(err_start.is_outdated_discovery() && err_start.is_retryable_connect());

    let hk = Arc::new(crate::spawn::WaitHook::default());
    let (hk_srv, sd1) = (Arc::clone(&hk), Arc::clone(&dm1));
    let srv1 = tokio::spawn(async move {
        // Wait until the no-child branch observes Starting and skips launch before publishing.
        hk_srv.n[2].notified().await;
        assert!(hk_srv.outdated_seen.load(Ordering::Acquire) >= 1);
        assert_eq!(
            hk_srv.budget_retries_after_outdated.load(Ordering::Acquire),
            0
        );
        assert!(lock_r(sd1.lock.lock().unwrap().as_ref().unwrap(), MO, ML, true).unwrap());
        sd1.accept().await
    });
    let (cn1, sp1, mut ch1, mut bd1) = (
        dm1.connector(),
        crate::SpawnOptions::with_bin(dm1.paths.home.join("missing-fleetd")),
        None,
        crate::spawn::AuthBudget::new(1),
    );
    let fut1 = crate::spawn::wait_for_daemon(
        &cn1,
        &mut ch1,
        &sp1,
        tokio::time::Instant::now() + t3,
        &mut bd1,
        || spawn_timeout_err(t3),
    );
    let c1 = tokio::time::timeout(t3, crate::spawn::WAIT_HOOK.scope(hk, fut1))
        .await
        .unwrap()
        .expect("startup lock holder must complete without duplicate launch");
    assert!(ch1.is_none());
    drop(c1);
    let _ = srv1.await.unwrap();

    // Case 2: Bind-time pipe rotation during ExpectedHolder handoff retries cleanly,
    // while a persistent mismatch with unchanged lock holder returns ServerIdentity.
    let (dm2, pid, ct) = (
        FakeDaemon::start_private(),
        std::process::id(),
        current_process_creation_time().unwrap(),
    );
    let old_holder = LockHolder::new(
        pid,
        ct,
        dm2.pipe.0.to_string_lossy().into_owned(),
        dm2.instance_id.as_bytes(),
    );
    let rotated_pipe = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:08x}98765432"));
    let rotated_srv = mk_pipe(&rotated_pipe, true);
    let cn2 = dm2.connector();

    write_discovery_atomic(&dm2.paths.discovery, pid, rotated_pipe.clone());
    assert!(matches!(
        dial_old(&cn2, &old_holder, t3).await,
        ClientError::ServerIdentity(_)
    ));

    // Missing run/pipe-name with unchanged holder returns ServerIdentity; while rotating it retries.
    let pipe_name_path = dm2.paths.run_dir.join("pipe-name");
    std::fs::remove_file(&pipe_name_path).unwrap();
    let is_id = |e: ClientError| matches!(e, ClientError::ServerIdentity(_));
    let is_rot = |e: ClientError| e.is_outdated_discovery() && e.is_retryable_connect();
    assert!(is_id(dial_old(&cn2, &old_holder, t3).await));

    // Mid-rotation (4097 + [0, 4096) held, 4096 unlocked) returns retryable outdated error.
    {
        let g = dm2.lock.lock().unwrap();
        let f = g.as_ref().unwrap();
        assert!(lock_r(f, HO, HL, true).unwrap());
        unlock_r(f, MO, ML).unwrap();
    }
    assert!(is_rot(dial_old(&cn2, &old_holder, t3).await));
    write_test_file(&pipe_name_path, rotated_pipe.to_string_lossy().as_bytes());
    assert!(is_rot(dial_old(&cn2, &old_holder, t3).await));

    // Complete rotation: same pid/creation_time/instance_id with new pipe path.
    let new_holder = LockHolder::new(
        pid,
        ct,
        rotated_pipe.to_string_lossy().into_owned(),
        dm2.instance_id.as_bytes(),
    );
    {
        let g = dm2.lock.lock().unwrap();
        let f = g.as_ref().unwrap();
        new_holder.write_to_file(f).unwrap();
        assert!(lock_r(f, MO, ML, true).unwrap());
        unlock_r(f, HO, HL).unwrap();
    }
    // Same-PID discovery with old pipe is retryable while verified starting.json is present,
    // and becomes fatal ServerIdentity once startup completes without updating discovery.
    write_discovery_atomic(&dm2.paths.discovery, pid, dm2.pipe.0.clone());
    let start_marker = dm2.paths.run_dir.join("starting.json");
    write_test_file(
        &start_marker,
        format!(r#"{{"pid":{pid},"state":"starting"}}"#).as_bytes(),
    );
    let rot_fresh = dm2.connector().connect().await.unwrap_err();
    assert!(rot_fresh.is_outdated_discovery() && rot_fresh.is_retryable_connect());
    assert!(matches!(
        dm2.paths
            .starting_marker_matches_holder_until(&new_holder, tokio::time::Instant::now())
            .await,
        Err(ClientError::Timeout {
            method: "connect",
            ..
        })
    ));
    std::fs::remove_file(&start_marker).unwrap();
    assert!(matches!(
        dm2.connector().connect().await.unwrap_err(),
        ClientError::ServerIdentity(_)
    ));
    write_discovery_atomic(&dm2.paths.discovery, pid, rotated_pipe.clone());
    let rot_err = dial_old(&cn2, &old_holder, t3).await;
    assert!(rot_err.is_outdated_discovery() && rot_err.is_retryable_connect());

    let inst2 = dm2.instance_id;
    let srv2 = tokio::spawn(async move {
        rotated_srv.connect().await.unwrap();
        let sc = Script {
            daemon_pid: Some(pid),
            instance_id: Some(inst2),
            ..Script::default()
        };
        Fake::accept(rotated_srv, &sc).await.unwrap()
    });
    let mut exited = Command::new(std::env::current_exe().unwrap())
        .arg("--help")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(0x0800_0000)
        .spawn()
        .unwrap();
    let _ = exited.wait();
    let (sp2, mut ch2, mut bd2) = (
        crate::SpawnOptions::default(),
        Some(exited),
        crate::spawn::AuthBudget::new(1),
    );
    let c2 = crate::spawn::wait_for_daemon(
        &cn2,
        &mut ch2,
        &sp2,
        tokio::time::Instant::now() + t3,
        &mut bd2,
        || spawn_timeout_err(t3),
    )
    .await
    .expect("handoff after pipe rotation must connect on rotated pipe");
    drop(c2);
    let _ = srv2.await.unwrap();
    let dm2_root = dm2.paths.home.clone();
    drop(dm2);
    assert!(!dm2_root.exists());

    // Case 3: Whole-file lock returns ServerIdentity with explicit recovery instructions.
    let is_unsup = |e: &ClientError| matches!(e, ClientError::ServerIdentity(m) if m.contains("unsupported lock format") && m.contains("stop"));
    let dm3 = FakeDaemon::start_private();
    dm3.drop_lock();
    let mut whole = Some(open_private_file(&dm3.paths.run_dir.join("fleetd.lock"), true).unwrap());
    whole.as_ref().unwrap().try_lock().unwrap();
    assert!(is_unsup(&dm3.connector().connect().await.unwrap_err()));
    std::fs::remove_file(&dm3.paths.discovery).unwrap();
    assert!(is_unsup(&dm3.connector().connect().await.unwrap_err()));
    write_test_file(&dm3.paths.discovery, b"{bad");
    assert!(matches!(
        dm3.connector().connect().await.unwrap_err(),
        ClientError::Protocol(_)
    ));
    std::fs::remove_file(&dm3.paths.discovery).unwrap();
    let (cn3, sp3, mut ch3, mut bd3) = (
        dm3.connector(),
        crate::SpawnOptions::with_bin(dm3.paths.home.join("missing-fleetd")),
        None,
        crate::spawn::AuthBudget::new(1),
    );
    let err_wait = crate::spawn::wait_for_daemon(
        &cn3,
        &mut ch3,
        &sp3,
        tokio::time::Instant::now() + t3,
        &mut bd3,
        || spawn_timeout_err(t3),
    )
    .await
    .unwrap_err();
    assert!(is_unsup(&err_wait) && ch3.is_none());
    // Short deadline inside the confirmation period times out instead of returning fatal ServerIdentity.
    assert!(matches!(
        dm3.paths
            .read_live_lock_holder_until(tokio::time::Instant::now() + Duration::from_millis(5))
            .await,
        Err(ClientError::Timeout {
            method: "connect",
            ..
        })
    ));
    // Releasing a transient whole-file lock during confirmation resolves cleanly to Unlocked.
    let transient = dm3
        .paths
        .read_live_lock_holder_until_on_unsupported(tokio::time::Instant::now() + t3, || {
            let _ = whole.take();
        })
        .await
        .unwrap();
    assert_eq!(transient, crate::paths::LiveLockHolder::Unlocked);

    // Case 4: Pipe creation-time mismatch re-reads the live lock before failing closed.
    let dm4 = Arc::new(FakeDaemon::start_private());
    let good_ct = LockHolder::new(
        pid,
        ct,
        dm4.pipe.0.to_string_lossy().into_owned(),
        dm4.instance_id.as_bytes(),
    );
    let bad_ct = LockHolder::new(
        pid,
        ct.wrapping_add(1),
        dm4.pipe.0.to_string_lossy().into_owned(),
        dm4.instance_id.as_bytes(),
    );
    dm4.overwrite_lock_holder(&bad_ct);
    let stable_ct = dm4.connector().connect().await.unwrap_err();
    assert!(
        matches!(&stable_ct, ClientError::ServerIdentity(m) if m.contains("creation time")),
        "{stable_ct:?}"
    );
    // Re-arm a fresh listening server instance on the same pipe name before re-dialing.
    let _srv4 = mk_pipe(&dm4.pipe.0, false);
    dm4.overwrite_lock_holder(&good_ct);
    let updated_ct = dial_old(&dm4.connector(), &bad_ct, t3).await;
    assert!(updated_ct.is_outdated_discovery() && updated_ct.is_retryable_connect());
    let _srv4b = mk_pipe(&dm4.pipe.0, false);
    dm4.drop_lock();
    assert!(matches!(
        dial_old(&dm4.connector(), &bad_ct, t3).await,
        ClientError::NotRunning(_)
    ));

    // Case 5: connect_or_spawn_with_status reports Existing for an already-running daemon.
    let dm5 = Arc::new(FakeDaemon::start_private());
    let sd5 = Arc::clone(&dm5);
    let srv5 = tokio::spawn(async move { sd5.accept().await });
    let (c5, status5) = dm5
        .connector()
        .connect_or_spawn_with_status(&crate::SpawnOptions::with_bin(
            dm5.paths.home.join("missing-fleetd"),
        ))
        .await
        .unwrap();
    assert_eq!(status5, crate::ConnectSpawnStatus::Existing);
    assert!(!status5.launched() && !status5.connected_to_spawned());
    drop(c5);
    let _ = srv5.await.unwrap();
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_welcome_then_exit_child_helper() {
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, LOCK_HOLDER_LEN as HL,
        LOCK_HOLDER_OFFSET as HO, LOCK_MARKER_LEN as ML, LOCK_MARKER_OFFSET as MO, LockHolder,
        SHARING_RETRY_BUDGET, current_process_creation_time, open_exclusive_lock_file_in_dir,
        try_lock_range as lock_r, unlock_range as unlock_r,
    };
    use std::io::{Read as _, Write as _};

    let Some(home) = std::env::var_os("FLEET_EXIT_AFTER_WELCOME_HOME") else {
        return;
    };
    let hold_lock = std::env::var_os("FLEET_EXIT_HOLD_LOCK").as_deref() == Some("1".as_ref());
    let wait_stdin = std::env::var_os("FLEET_EXIT_WAIT_STDIN").as_deref() == Some("1".as_ref());
    let paths = Paths::new(PathBuf::from(home));
    let (pid, ct) = (std::process::id(), current_process_creation_time().unwrap());
    let pipe = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:016x}"));
    let inst = fleet_protocol::Nonce([0x5a; 32]);
    let srv = mk_pipe(&pipe, true);
    let lock = if hold_lock {
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        let f = open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)
            .unwrap();
        assert!(lock_r(&f, IO, IL, true).unwrap() && lock_r(&f, HO, HL, true).unwrap());
        let h = LockHolder::new(
            pid,
            ct,
            pipe.to_string_lossy().into_owned(),
            inst.as_bytes(),
        );
        h.write_to_file(&f).unwrap();
        assert!(lock_r(&f, MO, ML, true).unwrap());
        unlock_r(&f, HO, HL).unwrap();
        Some((f, dir_h))
    } else {
        None
    };
    write_test_file(
        &paths.run_dir.join("pipe-name"),
        pipe.to_string_lossy().as_bytes(),
    );
    write_test_file(&paths.token, b"test-token\n");
    write_discovery_atomic(&paths.discovery, pid, pipe);
    let ready = format!("READY {pid} {ct}\n");
    std::io::stdout().write_all(ready.as_bytes()).unwrap();
    std::io::stdout().flush().unwrap();
    srv.connect().await.unwrap();
    let sc = Script {
        token: b"test-token".to_vec(),
        daemon_pid: Some(pid),
        instance_id: Some(inst),
        ..Script::default()
    };
    let _accepted = Fake::accept(srv, &sc).await;
    if wait_stdin {
        let mut buf = [0u8; 1];
        let _ = std::io::stdin().read(&mut buf);
    }
    drop(lock);
}

#[cfg(windows)]
#[tokio::test]
async fn windows_wait_routes_post_welcome_child_exit_and_rechecks_rival_after_lock_read() {
    use fleet_core::win_ipc_acl::{
        INSTANCE_MARKER_LEN as IL, INSTANCE_MARKER_OFFSET as IO, LOCK_HOLDER_LEN as HL,
        LOCK_HOLDER_OFFSET as HO, LOCK_MARKER_LEN as ML, LOCK_MARKER_OFFSET as MO, LockHolder,
        SHARING_RETRY_BUDGET, ensure_private_dir, is_process_handle_alive,
        open_exclusive_lock_file_in_dir, try_lock_range as lock_r, unlock_range as unlock_r,
        verify_process_same_user_access,
    };
    use std::io::BufRead as _;
    use std::os::windows::io::AsHandle as _;
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    struct ChildSlot(Option<std::process::Child>);
    impl Drop for ChildSlot {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    let t5 = Duration::from_secs(5);
    let inst = fleet_protocol::Nonce([0x5a; 32]);
    let spawn_helper = |home: &std::path::Path, hold_lock: bool, wait_stdin: bool| {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "tests::resumable::windows_welcome_then_exit_child_helper",
                "--exact",
                "--nocapture",
            ])
            .env("FLEET_EXIT_AFTER_WELCOME_HOME", home)
            .env("FLEET_EXIT_HOLD_LOCK", if hold_lock { "1" } else { "0" })
            .env("FLEET_EXIT_WAIT_STDIN", if wait_stdin { "1" } else { "0" })
            .stdin(if wait_stdin {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .unwrap();
        let mut out = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        let (pid, ct) = loop {
            line.clear();
            assert!(out.read_line(&mut line).unwrap() > 0, "helper exited early");
            if let Some(rest) = line.strip_prefix("READY ") {
                let mut parts = rest.split_whitespace();
                let pid: u32 = parts.next().unwrap().parse().unwrap();
                let ct: u64 = parts.next().unwrap().parse().unwrap();
                break (pid, ct);
            }
        };
        let proc_h = verify_process_same_user_access(pid, 0x0010_0000).unwrap();
        drop(out);
        (child, proc_h, pid, ct)
    };

    // Branch 1: ExpectedPid child sends Welcome then exits before wait_for_daemon returns;
    // the post-Welcome check routes through the post-exit state machine into SpawnError::Exited.
    {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        ensure_private_dir(&paths.home).unwrap();
        ensure_private_dir(&paths.run_dir).unwrap();
        let (child, proc_h, _pid, _ct) = spawn_helper(&paths.home, true, false);
        let mut ch = ChildSlot(Some(child));
        let (cn, sp, mut bd) = (
            Connector::new(paths, ConnectOptions::default()),
            crate::SpawnOptions::default(),
            crate::spawn::AuthBudget::new(1),
        );
        let hk = Arc::new(crate::spawn::WaitHook::default());
        hk.pause.store(true, Ordering::Release);
        let fut = crate::spawn::wait_for_daemon_with_status(
            &cn,
            &mut ch.0,
            &sp,
            tokio::time::Instant::now() + t5,
            &mut bd,
            || spawn_timeout_err(t5),
        );
        let mut wf = Box::pin(crate::spawn::WAIT_HOOK.scope(Arc::clone(&hk), fut));
        tokio::select! { _ = &mut wf => panic!("expected post-Welcome pause"), () = hk.n[2].notified() => {} }
        crate::process::wait_for_exit_handle(proc_h.as_handle(), t5)
            .await
            .unwrap();
        hk.n[3].notify_one();
        let err = tokio::time::timeout(t5, wf).await.unwrap().unwrap_err();
        assert!(
            matches!(err, ClientError::Spawn(crate::SpawnError::Exited { .. })),
            "{err:?}"
        );
    }

    // Branch 2: Rival handoff checks process liveness AFTER the final lock read;
    // the rival stays alive until after the final lock read completes, then exits.
    {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        ensure_private_dir(&paths.home).unwrap();
        ensure_private_dir(&paths.run_dir).unwrap();
        let (mut rival_child, proc_h, rpid, rct) = spawn_helper(&paths.home, false, true);
        let rival_stdin = rival_child.stdin.take().unwrap();
        let mut rival = ChildSlot(Some(rival_child));
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        let lf = open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)
            .unwrap();
        assert!(lock_r(&lf, IO, IL, true).unwrap() && lock_r(&lf, HO, HL, true).unwrap());
        let rpipe = format!(r"\\.\pipe\fleetd-{rpid:016x}");
        LockHolder::new(rpid, rct, rpipe, inst.as_bytes())
            .write_to_file(&lf)
            .unwrap();
        assert!(lock_r(&lf, MO, ML, true).unwrap());
        unlock_r(&lf, HO, HL).unwrap();

        let mut exited = Command::new(std::env::current_exe().unwrap())
            .arg("--help")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .unwrap();
        let _ = exited.wait();
        let mut ch = ChildSlot(Some(exited));
        let (cn, sp, mut bd) = (
            Connector::new(paths, ConnectOptions::default()),
            crate::SpawnOptions::default(),
            crate::spawn::AuthBudget::new(1),
        );
        let hk = Arc::new(crate::spawn::WaitHook::default());
        hk.pause_after_lock_read.store(true, Ordering::Release);
        let t2 = Duration::from_secs(2);
        let fut = crate::spawn::wait_for_daemon_with_status(
            &cn,
            &mut ch.0,
            &sp,
            tokio::time::Instant::now() + t2,
            &mut bd,
            || spawn_timeout_err(t2),
        );
        let mut wf = Box::pin(crate::spawn::WAIT_HOOK.scope(Arc::clone(&hk), fut));
        tokio::select! { _ = &mut wf => panic!("expected final lock read pause"), () = hk.n[2].notified() => {} }
        assert!(
            is_process_handle_alive(proc_h.as_handle()),
            "rival must still be alive after the final lock read completes"
        );
        drop(rival_stdin);
        crate::process::wait_for_exit_handle(proc_h.as_handle(), t5)
            .await
            .unwrap();
        if let Some(mut r) = rival.0.take() {
            let _ = r.wait();
        }
        assert!(!is_process_handle_alive(proc_h.as_handle()));
        hk.n[3].notify_one();
        let err = tokio::time::timeout(t5, wf).await.unwrap().unwrap_err();
        assert!(matches!(err, ClientError::NotRunning(_)), "{err:?}");
        drop((lf, dir_h));
    }

    // Branch 3: Live rival handoff after our launched child exited reports HandedOffAfterSpawn.
    {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path().join("home"));
        ensure_private_dir(&paths.home).unwrap();
        ensure_private_dir(&paths.run_dir).unwrap();
        let (mut rival_child, _proc_h, rpid, rct) = spawn_helper(&paths.home, false, true);
        let rival_stdin = rival_child.stdin.take().unwrap();
        let mut rival = ChildSlot(Some(rival_child));
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
        let dl = std::time::Instant::now() + SHARING_RETRY_BUDGET;
        let lf = open_exclusive_lock_file_in_dir(&dir_h, std::ffi::OsStr::new("fleetd.lock"), dl)
            .unwrap();
        assert!(lock_r(&lf, IO, IL, true).unwrap() && lock_r(&lf, HO, HL, true).unwrap());
        let rpipe = format!(r"\\.\pipe\fleetd-{rpid:016x}");
        LockHolder::new(rpid, rct, rpipe, inst.as_bytes())
            .write_to_file(&lf)
            .unwrap();
        assert!(lock_r(&lf, MO, ML, true).unwrap());
        unlock_r(&lf, HO, HL).unwrap();

        let mut exited = Command::new(std::env::current_exe().unwrap())
            .arg("--help")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .spawn()
            .unwrap();
        let _ = exited.wait();
        let mut ch = ChildSlot(Some(exited));
        let (cn, sp, mut bd) = (
            Connector::new(paths, ConnectOptions::default()),
            crate::SpawnOptions::default(),
            crate::spawn::AuthBudget::new(1),
        );
        let (client, status) = crate::spawn::wait_for_daemon_with_status(
            &cn,
            &mut ch.0,
            &sp,
            tokio::time::Instant::now() + t5,
            &mut bd,
            || spawn_timeout_err(t5),
        )
        .await
        .unwrap();
        assert_eq!(status, crate::ConnectSpawnStatus::HandedOffAfterSpawn);
        assert!(status.launched() && !status.connected_to_spawned());
        assert_eq!(client.daemon().pid, rpid);
        drop(client);
        drop(rival_stdin);
        if let Some(mut r) = rival.0.take() {
            let _ = r.wait();
        }
        drop((lf, dir_h));
    }
}

#[cfg(windows)]
#[tokio::test]
async fn windows_startup_state_distinguishes_ready_bound_holder_from_starting() {
    use crate::WindowsStartupState as S;
    use fleet_core::win_ipc_acl::LockHolder;

    let dm = FakeDaemon::start_private();
    let cur = std::process::id();
    let old = u32::from(cur == 1) + 1;
    let dl = || tokio::time::Instant::now() + Duration::from_secs(2);
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();

    // Live Bound holder with matching run/daemon.json + run/pipe-name is Ready.
    assert_eq!(
        dm.paths.windows_startup_state_until(dl()).await.unwrap(),
        S::Ready { pid: cur }
    );
    // Outdated pipe path, outdated PID, and missing discovery all classify as Starting.
    write_discovery_atomic(
        &dm.paths.discovery,
        cur,
        PathBuf::from(r"\\.\pipe\fleetd-000000000000cafe"),
    );
    assert_eq!(
        dm.paths.windows_startup_state_until(dl()).await.unwrap(),
        S::Starting { pid: Some(cur) }
    );
    write_discovery_atomic(&dm.paths.discovery, old, dm.pipe.0.clone());
    assert_eq!(
        dm.paths.windows_startup_state_until(dl()).await.unwrap(),
        S::Starting { pid: Some(cur) }
    );
    std::fs::remove_file(&dm.paths.discovery).unwrap();
    assert_eq!(
        dm.paths.windows_startup_state_until(dl()).await.unwrap(),
        S::Starting { pid: Some(cur) }
    );

    // Lock release during metadata reads classifies as NotRunning (both missing & matching).
    for remove_disc in [true, false] {
        let dm_exit = FakeDaemon::start_private();
        if remove_disc {
            std::fs::remove_file(&dm_exit.paths.discovery).unwrap();
        }
        let st = dm_exit
            .paths
            .windows_startup_state_until_after_metadata(dl(), || dm_exit.drop_lock())
            .await
            .unwrap();
        assert_eq!(st, S::NotRunning);
    }

    // Pipe rotation completing during metadata reads classifies the fresh holder as Ready.
    let dm_rot = FakeDaemon::start_private();
    write_discovery_atomic(&dm_rot.paths.discovery, old, dm_rot.pipe.0.clone());
    let rotated_pipe = PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}70020001"));
    let rotated = std::sync::atomic::AtomicBool::new(false);
    let fresh_holder = LockHolder::new(
        cur,
        ct,
        rotated_pipe.to_string_lossy().into_owned(),
        dm_rot.instance_id.as_bytes(),
    );
    let st_rot = dm_rot
        .paths
        .windows_startup_state_until_after_metadata(dl(), || {
            if !rotated.swap(true, Ordering::AcqRel) {
                dm_rot.overwrite_lock_holder(&fresh_holder);
                write_test_file(
                    &dm_rot.paths.run_dir.join("pipe-name"),
                    rotated_pipe.to_string_lossy().as_bytes(),
                );
                write_discovery_atomic(&dm_rot.paths.discovery, cur, rotated_pipe.clone());
            }
        })
        .await
        .unwrap();
    assert_eq!(st_rot, S::Ready { pid: cur });

    // Unverified holder liveness drops the PID; matching-metadata holder rotation reclassifies as Starting.
    let dm_dead = FakeDaemon::start_private();
    std::fs::remove_file(&dm_dead.paths.discovery).unwrap();
    let dead_holder = LockHolder::new(
        cur,
        ct.wrapping_add(1),
        dm_dead.pipe.0.to_string_lossy().into_owned(),
        dm_dead.instance_id.as_bytes(),
    );
    let dead_swapped = std::sync::atomic::AtomicBool::new(false);
    let st_dead = dm_dead
        .paths
        .windows_startup_state_until_after_metadata(dl(), || {
            if !dead_swapped.swap(true, Ordering::AcqRel) {
                dm_dead.overwrite_lock_holder(&dead_holder);
            }
        })
        .await
        .unwrap();
    assert_eq!(st_dead, S::Starting { pid: None });

    let dm_ready_rot = FakeDaemon::start_private();
    let rot_ready_pipe = PathBuf::from(format!(r"\\.\pipe\fleetd-{cur:08x}70020002"));
    let rot_ready_holder = LockHolder::new(
        cur,
        ct,
        rot_ready_pipe.to_string_lossy().into_owned(),
        dm_ready_rot.instance_id.as_bytes(),
    );
    let ready_rot_swapped = std::sync::atomic::AtomicBool::new(false);
    let st_ready_rot = dm_ready_rot
        .paths
        .windows_startup_state_until_after_metadata(dl(), || {
            if !ready_rot_swapped.swap(true, Ordering::AcqRel) {
                dm_ready_rot.overwrite_lock_holder(&rot_ready_holder);
            }
        })
        .await
        .unwrap();
    assert_eq!(st_ready_rot, S::Starting { pid: Some(cur) });
}

#[cfg(windows)]
mod paused_gate {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::oneshot::{Receiver, Sender};
    const WAIT_TIMEOUT: Duration = Duration::from_secs(30);
    pub(super) struct PausedGate([AtomicBool; 4]);
    impl std::task::Wake for PausedGate {
        fn wake(self: Arc<Self>) {
            self.0[0].store(true, Ordering::Release);
        }
    }
    impl PausedGate {
        pub(super) fn pair() -> (Arc<Self>, Arc<Self>) {
            let g = Arc::new(Self(std::array::from_fn(|_| AtomicBool::new(false))));
            (Arc::clone(&g), g)
        }
        pub(super) fn sl<T>(&self, v: T) -> T {
            let lim = std::time::Instant::now() + WAIT_TIMEOUT;
            while !self.0[3].load(Ordering::Acquire) {
                assert!(
                    std::time::Instant::now() < lim,
                    "paused driver did not enter wait"
                );
                std::thread::yield_now();
            }
            self.0[1].store(true, Ordering::Release);
            v
        }
        pub(super) fn st(&self, active: &dyn Fn() -> bool) {
            let lim = std::time::Instant::now() + WAIT_TIMEOUT;
            self.0[2].store(true, Ordering::Release);
            while active() {
                assert!(
                    std::time::Instant::now() < lim,
                    "stalled worker stayed active"
                );
                std::thread::yield_now();
            }
        }
    }
    pub(super) trait DrivePaused: std::future::Future + Sized {
        async fn paused(self, g: &Arc<PausedGate>) -> Self::Output {
            let (mut f, w) = (Box::pin(self), std::task::Waker::from(Arc::clone(g)));
            let mut cx = std::task::Context::from_waker(&w);
            loop {
                let mut adv = g.0[1].swap(false, Ordering::AcqRel);
                let _ = [0, 3].map(|i| g.0[i].store(false, Ordering::Release));
                if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                    return v;
                }
                g.0[3].store(true, Ordering::Release);
                let lim = std::time::Instant::now() + WAIT_TIMEOUT;
                while !g.0[0].load(Ordering::Acquire) {
                    assert!(std::time::Instant::now() < lim, "paused driver timed out");
                    adv |= g.0[2].swap(false, Ordering::AcqRel);
                    if adv {
                        tokio::time::advance(Duration::from_millis(1)).await;
                    } else {
                        std::thread::yield_now();
                    }
                }
            }
        }
        async fn after(self, got: Receiver<()>, rep: Option<(u64, Sender<()>)>) -> Self::Output {
            let (mut f, (g, _)) = (Box::pin(self), PausedGate::pair());
            let w = std::task::Waker::from(Arc::clone(&g));
            let mut cx = std::task::Context::from_waker(&w);
            assert!(f.as_mut().poll(&mut cx).is_pending());
            let ok = tokio::time::timeout(WAIT_TIMEOUT, got).await;
            ok.unwrap().unwrap();
            tokio::time::pause();
            if let Some((ms, tx)) = rep {
                tokio::time::advance(Duration::from_millis(ms)).await;
                let lim = std::time::Instant::now() + WAIT_TIMEOUT;
                g.0[0].store(false, Ordering::Release);
                tx.send(()).unwrap();
                while !g.0[0].load(Ordering::Acquire) {
                    assert!(
                        std::time::Instant::now() < lim,
                        "paused reply wait timed out"
                    );
                    tokio::task::yield_now().await;
                }
                assert!(f.as_mut().poll(&mut cx).is_pending());
            }
            let out = f.await;
            tokio::time::resume();
            out
        }
    }
    impl<F: std::future::Future> DrivePaused for F {}
}
#[cfg(windows)]
use paused_gate::{DrivePaused, PausedGate};

#[cfg(windows)]
#[tokio::test]
async fn windows_starting_pid_until_rechecks_live_lock_holder_after_marker() {
    let cur = std::process::id();
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let marker_json = format!(r#"{{"pid":{cur},"state":"starting"}}"#);

    // Stable live Bound holder with matching starting.json returns the verified PID.
    let dm_live = FakeDaemon::start_private();
    write_test_file(
        &dm_live.paths.run_dir.join("starting.json"),
        marker_json.as_bytes(),
    );
    let dl_live = tokio::time::Instant::now() + Duration::from_secs(2);
    assert_eq!(
        dm_live.paths.starting_pid_until(dl_live).await.unwrap(),
        Some(cur)
    );

    // Lock release after marker read returns None while the process remains alive.
    let dm_released = Arc::new(FakeDaemon::start_private());
    write_test_file(
        &dm_released.paths.run_dir.join("starting.json"),
        marker_json.as_bytes(),
    );
    let dl_released = tokio::time::Instant::now() + Duration::from_secs(2);
    let dm_rel_hook = Arc::clone(&dm_released);
    let pid_after_release = dm_released
        .paths
        .starting_pid_until_with(
            dl_released,
            move |p, a| {
                let bytes = crate::paths::read_starting_marker_bytes_checked(p, a)?;
                dm_rel_hook.drop_lock();
                Ok(bytes)
            },
            crate::paths::read_live_lock_holder_checked,
            |_| true,
        )
        .await
        .unwrap();
    assert_eq!(pid_after_release, None);

    // Same-PID successor (different creation_time or instance_id) across marker read returns None.
    let dl_changed = tokio::time::Instant::now() + Duration::from_secs(2);
    for (next_ct, mask) in [(ct.wrapping_add(1), 0xffu8), (ct, 0x5au8)] {
        let dm = Arc::new(FakeDaemon::start_private());
        write_test_file(
            &dm.paths.run_dir.join("starting.json"),
            marker_json.as_bytes(),
        );
        let mut next_inst = dm.instance_id.0;
        next_inst[0] ^= mask;
        let successor = fleet_core::win_ipc_acl::LockHolder::new(
            cur,
            next_ct,
            dm.pipe.0.to_string_lossy().into_owned(),
            &next_inst,
        );
        let dm_hook = Arc::clone(&dm);
        let pid_after = dm
            .paths
            .starting_pid_until_with(
                dl_changed,
                move |p, a| {
                    let bytes = crate::paths::read_starting_marker_bytes_checked(p, a)?;
                    dm_hook.overwrite_lock_holder(&successor);
                    Ok(bytes)
                },
                crate::paths::read_live_lock_holder_checked,
                |_| true,
            )
            .await
            .unwrap();
        assert_eq!(pid_after, None);
    }

    // Unreadable or sharing-blocked starting.json returns Err even when lock is unlocked/starting.
    tokio::time::pause();
    for lock_state in [
        crate::paths::LiveLockHolder::Unlocked,
        crate::paths::LiveLockHolder::Starting,
    ] {
        for (raw, dur) in [
            (None, Duration::from_secs(5)),
            (Some(32), Duration::from_millis(80)),
        ] {
            let ls = lock_state.clone();
            let (g, gc) = PausedGate::pair();
            let err = dm_live
                .paths
                .starting_pid_until_with(
                    tokio::time::Instant::now() + dur,
                    move |_, _| {
                        let _ = raw.map(|_| gc.sl(()));
                        Err(raw.map_or_else(
                            || std::io::Error::new(std::io::ErrorKind::PermissionDenied, "blocked"),
                            std::io::Error::from_raw_os_error,
                        ))
                    },
                    move |_, _| Ok(ls.clone()),
                    |_| true,
                )
                .paused(&g)
                .await
                .expect_err("marker read error must surface when lock is unlocked or publishing");
            if raw.is_some() {
                assert!(matches!(err, ClientError::Timeout { .. }), "{err:?}");
            } else {
                assert!(matches!(err, ClientError::Io { .. }), "{err:?}");
            }
        }
    }
}

#[cfg(windows)]
#[tokio::test(start_paused = true)]
async fn windows_unsupported_format_confirmation_caps_reads_to_50ms_budget() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(tmp.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();

    // Case 1a: An inconclusive 50 ms probe timeout while outer deadline remains
    // retries inside the outer deadline and succeeds once the lock settles.
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let (g, gc) = PausedGate::pair();
    let started = tokio::time::Instant::now();
    let settled = paths
        .read_live_lock_holder_until_with(started + Duration::from_secs(2), move |_p, active| {
            match calls_c.fetch_add(1, Ordering::AcqRel) {
                0 => gc.sl(Ok(crate::paths::LiveLockHolder::UnsupportedFormat)),
                1 => {
                    while active() {
                        gc.st(active);
                    }
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "confirmation read timed out",
                    ))
                }
                _ => Ok(crate::paths::LiveLockHolder::Unlocked),
            }
        })
        .paused(&g)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(settled, crate::paths::LiveLockHolder::Unlocked);
    assert!(
        elapsed == Duration::from_millis(50),
        "inconclusive confirmation probe exceeded 50 ms retry cap: {elapsed:?}"
    );
    assert_eq!(calls.load(Ordering::Acquire), 3);

    // Case 1b: Repeated inconclusive 50 ms probes keep retrying until the outer deadline
    // expires and only then return terminal Timeout.
    let outer_calls = Arc::new(AtomicUsize::new(0));
    let outer_calls_c = Arc::clone(&outer_calls);
    let (g, gc) = PausedGate::pair();
    let started = tokio::time::Instant::now();
    let err = paths
        .read_live_lock_holder_until_with(
            started + Duration::from_millis(180),
            move |_p, active| {
                if outer_calls_c
                    .fetch_add(1, Ordering::AcqRel)
                    .is_multiple_of(2)
                {
                    return gc.sl(Ok(crate::paths::LiveLockHolder::UnsupportedFormat));
                }
                while active() {
                    gc.st(active);
                }
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "confirmation read timed out",
                ))
            },
        )
        .paused(&g)
        .await
        .unwrap_err();
    let assert_timeout = |e: &ClientError| {
        assert!(
            matches!(
                e,
                ClientError::Timeout {
                    method: "connect",
                    ..
                }
            ),
            "{e:?}"
        );
    };
    let elapsed = started.elapsed();
    assert_timeout(&err);
    assert!(
        elapsed >= Duration::from_millis(150),
        "returned terminal Timeout before outer deadline expired: {elapsed:?}"
    );
    assert!(
        outer_calls.load(Ordering::Acquire) >= 3,
        "expected retry across multiple 50 ms probe periods"
    );

    // Case 2: Unconfirmed sharing-violation (OS error 32) retries during confirmation
    // cap each probe to 50 ms and return Timeout once the outer deadline expires.
    let share_calls = Arc::new(AtomicUsize::new(0));
    let share_calls_c = Arc::clone(&share_calls);
    let (g, gc) = PausedGate::pair();
    let started = tokio::time::Instant::now();
    let err = paths
        .read_live_lock_holder_until_with(
            started + Duration::from_millis(180),
            move |_p, _active| {
                gc.sl(());
                if share_calls_c.fetch_add(1, Ordering::AcqRel) == 0 {
                    return Ok(crate::paths::LiveLockHolder::UnsupportedFormat);
                }
                Err(std::io::Error::from_raw_os_error(32))
            },
        )
        .paused(&g)
        .await
        .unwrap_err();
    let elapsed = started.elapsed();
    assert_timeout(&err);
    assert!(
        elapsed < Duration::from_millis(450),
        "sharing-violation confirmation retries exceeded outer deadline: {elapsed:?}"
    );
    assert!(share_calls.load(Ordering::Acquire) >= 2);

    // Case 3: Confirmed UnsupportedFormat followed by a late poll timing out at the
    // confirmation deadline while outer deadline remains returns UnsupportedFormat.
    let late_calls = Arc::new(AtomicUsize::new(0));
    let late_calls_c = Arc::clone(&late_calls);
    let (g, gc) = PausedGate::pair();
    let started = tokio::time::Instant::now();
    let res = paths
        .read_live_lock_holder_until_with_budget(
            started + Duration::from_secs(2),
            Duration::from_millis(120),
            Duration::from_millis(5),
            move |_p, active| {
                let n = late_calls_c.fetch_add(1, Ordering::AcqRel);
                if n < 2 {
                    return gc.sl(Ok(crate::paths::LiveLockHolder::UnsupportedFormat));
                }
                while active() {
                    gc.st(active);
                }
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "late confirmation read timed out",
                ))
            },
        )
        .paused(&g)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(res, crate::paths::LiveLockHolder::UnsupportedFormat);
    assert!(
        elapsed < Duration::from_millis(450),
        "late confirmation read exceeded budget: {elapsed:?}"
    );
    assert!(late_calls.load(Ordering::Acquire) >= 3);

    // Case 4: Confirmed UnsupportedFormat followed by OS error 32 sharing-violation
    // exhaustion of the confirmation budget while outer deadline remains returns
    // UnsupportedFormat.
    let conf_share_calls = Arc::new(AtomicUsize::new(0));
    let conf_share_c = Arc::clone(&conf_share_calls);
    let (g, gc) = PausedGate::pair();
    let started = tokio::time::Instant::now();
    let res = paths
        .read_live_lock_holder_until_with_budget(
            started + Duration::from_secs(2),
            Duration::from_millis(120),
            Duration::from_millis(5),
            move |_p, _active| {
                gc.sl(());
                if conf_share_c.fetch_add(1, Ordering::AcqRel) < 2 {
                    return Ok(crate::paths::LiveLockHolder::UnsupportedFormat);
                }
                Err(std::io::Error::from_raw_os_error(32))
            },
        )
        .paused(&g)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(res, crate::paths::LiveLockHolder::UnsupportedFormat);
    assert!(
        elapsed < Duration::from_millis(450),
        "confirmed sharing-violation retries exceeded budget: {elapsed:?}"
    );
    assert!(conf_share_calls.load(Ordering::Acquire) >= 3);

    // Cases 5-6: Confirmed (threshold=2) and unconfirmed (threshold=1) OS error 32
    // sharing-violation retries reaching the clipped outer deadline both return Timeout.
    for (threshold, min_calls) in [(2usize, 3usize), (1, 2)] {
        let clipped_calls = Arc::new(AtomicUsize::new(0));
        let clipped_c = Arc::clone(&clipped_calls);
        let (g, gc) = PausedGate::pair();
        let started = tokio::time::Instant::now();
        let err = paths
            .read_live_lock_holder_until_with_budget(
                started + Duration::from_millis(200),
                Duration::from_secs(2),
                Duration::from_millis(5),
                move |_p, _active| {
                    gc.sl(());
                    if clipped_c.fetch_add(1, Ordering::AcqRel) < threshold {
                        return Ok(crate::paths::LiveLockHolder::UnsupportedFormat);
                    }
                    Err(std::io::Error::from_raw_os_error(32))
                },
            )
            .paused(&g)
            .await
            .unwrap_err();
        assert_timeout(&err);
        assert!(clipped_calls.load(Ordering::Acquire) >= min_calls);
    }
}

#[cfg(windows)]
#[tokio::test]
async fn windows_fallback_lock_probe_propagates_timeout_over_not_running() {
    use std::os::windows::fs::OpenOptionsExt as _;

    let dm = FakeDaemon::start_private();
    std::fs::remove_file(&dm.paths.discovery).unwrap();
    let err = crate::client::check_unsupported_lock_or(
        &dm.paths,
        tokio::time::Instant::now(),
        ClientError::NotRunning(dm.paths.socket.clone()),
    )
    .await;
    assert!(
        matches!(
            err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout on expired fallback lock probe, got {err:?}"
    );

    // Sharing violation on fleetd.lock while daemon.json is absent returns Timeout, not NotRunning.
    let tmp = tempfile::tempdir().unwrap();
    let held_paths = Paths::new(tmp.path());
    std::fs::create_dir_all(&held_paths.run_dir).unwrap();
    let lock_path = held_paths.run_dir.join("fleetd.lock");
    let exclusive = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .share_mode(0)
        .open(&lock_path)
        .unwrap();
    let sharing_hits = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&sharing_hits);
    let share_err = crate::client::check_unsupported_lock_or_with(
        &held_paths,
        tokio::time::Instant::now() + Duration::from_millis(250),
        ClientError::NotRunning(held_paths.socket.clone()),
        move |p, a| {
            let res = crate::paths::read_live_lock_holder_checked(p, a);
            if res.as_ref().is_err_and(|e| e.raw_os_error() == Some(32)) {
                hits.fetch_add(1, Ordering::AcqRel);
            }
            res
        },
    )
    .await;
    assert!(
        sharing_hits.load(Ordering::Acquire) >= 2,
        "expected at least two sharing violation error 32 attempts before deadline"
    );
    assert!(
        matches!(
            share_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout on locked fleetd.lock sharing violation, got {share_err:?}"
    );
    let lock_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let lock_violation_err = crate::client::check_unsupported_lock_or_with(
        &held_paths,
        lock_deadline,
        ClientError::NotRunning(held_paths.socket.clone()),
        |_, _| Err(std::io::Error::from_raw_os_error(33)),
    )
    .await;
    assert!(
        tokio::time::Instant::now() < lock_deadline,
        "lock violation check must complete before deadline"
    );
    assert!(
        matches!(
            lock_violation_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout on non-expiring lock violation error 33, got {lock_violation_err:?}"
    );
    let conn = crate::Connector::new(
        held_paths.clone(),
        crate::ConnectOptions {
            handshake_timeout: Duration::from_millis(250),
            ..crate::ConnectOptions::default()
        },
    );
    let conn_err = conn.connect().await.unwrap_err();
    assert!(
        matches!(
            conn_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout from connect on locked fleetd.lock, got {conn_err:?}"
    );
    drop(exclusive);

    let fallback = crate::client::check_unsupported_lock_or(
        &dm.paths,
        tokio::time::Instant::now() + Duration::from_secs(3),
        ClientError::NotRunning(dm.paths.socket.clone()),
    )
    .await;
    assert!(
        matches!(fallback, ClientError::NotRunning(_)),
        "{fallback:?}"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_starting_marker_sharing_violation_returns_timeout() {
    use std::os::windows::fs::OpenOptionsExt as _;

    let dm = FakeDaemon::start_private();
    let pid = std::process::id();
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let holder = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct,
        dm.pipe.0.to_string_lossy().into_owned(),
        dm.instance_id.as_bytes(),
    );
    let marker = dm.paths.run_dir.join("starting.json");
    write_test_file(
        &marker,
        format!(r#"{{"pid":{pid},"state":"starting"}}"#).as_bytes(),
    );
    let held = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&marker)
        .unwrap();
    let sharing_hits = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&sharing_hits);
    let marker_err = dm
        .paths
        .starting_marker_matches_holder_with(
            &holder,
            tokio::time::Instant::now() + Duration::from_millis(250),
            move |p, a| {
                let res = crate::paths::read_file_checked(p, a);
                if res.as_ref().is_err_and(|e| e.raw_os_error() == Some(32)) {
                    hits.fetch_add(1, Ordering::AcqRel);
                }
                res
            },
        )
        .await
        .unwrap_err();
    assert!(
        sharing_hits.load(Ordering::Acquire) >= 2,
        "expected at least two sharing violation error 32 attempts before deadline"
    );
    assert!(
        matches!(
            marker_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout on sharing violation, got {marker_err:?}"
    );
    let lock_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let marker_lock_err = dm
        .paths
        .starting_marker_matches_holder_with(&holder, lock_deadline, |_, _| {
            Err(std::io::Error::from_raw_os_error(33))
        })
        .await
        .unwrap_err();
    assert!(
        tokio::time::Instant::now() < lock_deadline,
        "marker lock violation check must complete before deadline"
    );
    assert!(
        matches!(
            marker_lock_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout on non-expiring marker lock violation error 33, got {marker_lock_err:?}"
    );
    let mismatch_err = crate::client::pipe_mismatch_error(
        &dm.paths,
        tokio::time::Instant::now() + Duration::from_millis(250),
        &holder,
        "mismatched discovery",
        true,
    )
    .await;
    assert!(
        matches!(
            mismatch_err,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "expected Timeout from pipe_mismatch_error on locked starting.json, got {mismatch_err:?}"
    );
    drop(held);

    // Corrupt and absent starting.json still return Ok(false).
    write_test_file(&marker, b"{bad");
    assert!(
        !dm.paths
            .starting_marker_matches_holder_until(
                &holder,
                tokio::time::Instant::now() + Duration::from_secs(3)
            )
            .await
            .unwrap()
    );
    std::fs::remove_file(&marker).unwrap();
    assert!(
        !dm.paths
            .starting_marker_matches_holder_until(
                &holder,
                tokio::time::Instant::now() + Duration::from_secs(3)
            )
            .await
            .unwrap()
    );
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_lock_payload_error_33_and_permission_denied_keep_error_contract() {
    use crate::paths::read_live_lock_holder_with_reader as read_r;
    use std::io::{Error, ErrorKind};
    use std::os::windows::fs::OpenOptionsExt as _;

    let dm = FakeDaemon::start_private();
    let lp = dm.paths.run_dir.join("fleetd.lock");
    let pid = std::process::id();
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let holder = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct,
        dm.pipe.0.to_string_lossy().into_owned(),
        dm.instance_id.as_bytes(),
    );

    // Payload read returning OS error 33 propagates as error 33, not Unbound.
    let err33 = read_r(
        &lp,
        &|| true,
        |_, _| Err(Error::from_raw_os_error(33)),
        || {},
    )
    .unwrap_err();
    assert_eq!(err33.raw_os_error(), Some(33));

    // Lock-holder probe normalizes payload OS error 33 to Timeout.
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    let normalized = dm
        .paths
        .read_live_lock_holder_until_with(dl, |p, a| {
            read_r(p, a, |_, _| Err(Error::from_raw_os_error(33)), || {})
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            normalized,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "{normalized:?}"
    );

    // Fallback lock probe keeps Timeout for payload error 33 and never returns NotRunning.
    let fb33 = crate::client::check_unsupported_lock_or_with(
        &dm.paths,
        dl,
        ClientError::NotRunning(dm.paths.socket.clone()),
        |p, a| read_r(p, a, |_, _| Err(Error::from_raw_os_error(33)), || {}),
    )
    .await;
    assert!(
        matches!(
            fb33,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "{fb33:?}"
    );

    // Non-private lock file PermissionDenied propagates from fallback probe instead of NotRunning.
    let tmp = tempfile::tempdir().unwrap();
    let bad_paths = Paths::new(tmp.path());
    std::fs::create_dir_all(&bad_paths.run_dir).unwrap();
    std::fs::write(bad_paths.run_dir.join("fleetd.lock"), b"").unwrap();
    let perm_err = crate::client::check_unsupported_lock_or(
        &bad_paths,
        dl,
        ClientError::NotRunning(bad_paths.socket.clone()),
    )
    .await;
    assert!(
        matches!(
            perm_err,
            ClientError::Io { ref source, .. } if source.kind() == ErrorKind::PermissionDenied
        ),
        "{perm_err:?}"
    );
    let conn = crate::Connector::new(bad_paths.clone(), ConnectOptions::default());
    let conn_perm = conn.connect().await.unwrap_err();
    assert!(
        matches!(
            conn_perm,
            ClientError::Io { ref source, .. } if source.kind() == ErrorKind::PermissionDenied
        ),
        "{conn_perm:?}"
    );

    // Pipe-mismatch lock re-probe normalizes contention (32, 33, WouldBlock) to Timeout
    // and keeps PermissionDenied intact.
    let lock_share = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(0)
        .open(bad_paths.run_dir.join("fleetd.lock"))
        .unwrap();
    let pm_share = crate::client::pipe_mismatch_error(
        &bad_paths,
        tokio::time::Instant::now() + Duration::from_millis(250),
        &holder,
        "mismatch",
        false,
    )
    .await;
    drop(lock_share);
    assert!(
        matches!(
            pm_share,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        ),
        "{pm_share:?}"
    );

    for err_kind in [
        Error::from_raw_os_error(33),
        Error::from(ErrorKind::WouldBlock),
    ] {
        let raw = err_kind.raw_os_error();
        let kind = err_kind.kind();
        let pm = crate::client::pipe_mismatch_error_with(
            &dm.paths,
            dl,
            &holder,
            "mismatch",
            false,
            move |_, _| Err(raw.map_or_else(|| Error::from(kind), Error::from_raw_os_error)),
        )
        .await;
        assert!(
            matches!(
                pm,
                ClientError::Timeout {
                    method: "connect",
                    ..
                }
            ),
            "{pm:?}"
        );
    }

    let pm_perm = crate::client::pipe_mismatch_error_with(
        &dm.paths,
        dl,
        &holder,
        "mismatch",
        false,
        |_, _| Err(Error::from(ErrorKind::PermissionDenied)),
    )
    .await;
    assert!(
        matches!(
            pm_perm,
            ClientError::Io { ref source, .. } if source.kind() == ErrorKind::PermissionDenied
        ),
        "{pm_perm:?}"
    );

    // Non-private starting.json propagates PermissionDenied instead of Ok(false).
    let marker = dm.paths.run_dir.join("starting.json");
    std::fs::write(&marker, format!(r#"{{"pid":{pid},"state":"starting"}}"#)).unwrap();
    let marker_perm = dm
        .paths
        .starting_marker_matches_holder_until(&holder, dl)
        .await
        .unwrap_err();
    assert!(
        matches!(
            marker_perm,
            ClientError::Io { ref source, .. } if source.kind() == ErrorKind::PermissionDenied
        ),
        "{marker_perm:?}"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_async_starting_marker_enforces_4kib_read_bound() {
    use crate::paths::{
        MAX_STARTING_MARKER_BYTES, read_bounded_limit, read_starting_marker_bytes_checked,
    };
    use std::io::ErrorKind;

    struct CountRd {
        reads: usize,
        bytes_read: usize,
        remaining: usize,
    }
    impl std::io::Read for CountRd {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = buf.len().min(self.remaining);
            self.reads += 1;
            self.bytes_read += n;
            self.remaining -= n;
            Ok(n)
        }
    }

    // Stream growing past 4 KiB stops at 4097 bytes (4 KiB + 1) in a single read.
    let mut rd = CountRd {
        reads: 0,
        bytes_read: 0,
        remaining: 65_537,
    };
    let err = read_bounded_limit(16, MAX_STARTING_MARKER_BYTES, &mut rd, &|| true).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(rd.reads, 1);
    assert_eq!(rd.bytes_read, 4097);

    // Declared length > 4 KiB rejects before issuing any read.
    let mut rd0 = CountRd {
        reads: 0,
        bytes_read: 0,
        remaining: 5_000,
    };
    let err0 = read_bounded_limit(4097, MAX_STARTING_MARKER_BYTES, &mut rd0, &|| true).unwrap_err();
    assert_eq!(err0.kind(), ErrorKind::InvalidData);
    assert_eq!(rd0.reads, 0);

    // Real 5 KiB private marker is rejected at read time (not after 64 KiB read).
    let dm = FakeDaemon::start_private();
    let pid = std::process::id();
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let holder = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct,
        dm.pipe.0.to_string_lossy().into_owned(),
        dm.instance_id.as_bytes(),
    );
    let marker = dm.paths.run_dir.join("starting.json");
    let mut oversized = format!(r#"{{"pid":{pid},"state":"starting"}}"#).into_bytes();
    oversized.resize(5 * 1024, b' ');
    write_test_file(&marker, &oversized);
    assert_eq!(
        read_starting_marker_bytes_checked(&marker, &|| true)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    assert!(
        !dm.paths
            .starting_marker_matches_holder_until(&holder, dl)
            .await
            .unwrap()
    );
    assert_eq!(dm.paths.starting_pid_until(dl).await.unwrap(), None);
}

#[cfg(windows)]
#[tokio::test]
async fn windows_status_probe_rechecks_discovery_after_unlocked_lock() {
    use crate::paths::read_live_lock_holder_checked;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(tmp.path());
    fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
    fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
    let discovery = crate::Discovery {
        pid: std::process::id(),
        started_at: fleet_core::Timestamp::now(),
        version: "0.1.0".into(),
        protocol: fleet_protocol::ProtocolRange::CURRENT,
        socket: std::path::PathBuf::from(format!(
            r"\\.\pipe\fleetd-{:016x}",
            std::process::id() ^ 0x4242
        )),
        mcp_http: None,
    };
    let disc_bytes = serde_json::to_vec(&discovery).unwrap();
    write_test_file(&paths.discovery, &disc_bytes);
    let conn = crate::Connector::new(paths.clone(), ConnectOptions::default());
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);

    // Clean shutdown removes discovery before releasing the lock.
    let removed = Arc::new(AtomicBool::new(false));
    let disc_path = paths.discovery.clone();
    let removed_in_lock = Arc::clone(&removed);
    let (client, has_discovery) = conn
        .probe_status_until_with_lock(dl, move |p, a| {
            if !removed_in_lock.swap(true, Ordering::AcqRel) {
                std::fs::remove_file(&disc_path).unwrap();
            }
            read_live_lock_holder_checked(p, a)
        })
        .await
        .unwrap();
    assert!(removed.load(Ordering::Acquire));
    assert!(client.is_none());
    assert!(!has_discovery);

    // Discovery still present after an unlocked lock probe stays classified as leftover.
    write_test_file(&paths.discovery, &disc_bytes);
    let (leftover_client, leftover_has_discovery) = conn
        .probe_status_until_with_lock(dl, read_live_lock_holder_checked)
        .await
        .unwrap();
    assert!(leftover_client.is_none());
    assert!(leftover_has_discovery);
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_starting_pid_until_rejects_verification_past_deadline() {
    use crate::paths::LiveLockHolder;
    use std::sync::{Arc, Mutex, mpsc};

    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(tmp.path());
    let pid = std::process::id();
    let ct = fleet_core::win_ipc_acl::current_process_creation_time().unwrap();
    let holder = fleet_core::win_ipc_acl::LockHolder::new(
        pid,
        ct,
        format!(r"\\.\pipe\fleetd-{pid:016x}"),
        &[7u8; 32],
    );
    let marker_bytes = format!(r#"{{"pid":{pid},"state":"starting"}}"#).into_bytes();

    // Verification that completes past the shared deadline returns Timeout, not Ok(Some(pid)).
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let release_rx = Arc::new(Mutex::new(release_rx));
    let marker_slow = marker_bytes.clone();
    let holder_slow = holder.clone();
    let dl = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut fut = Box::pin(tokio::time::timeout_at(
        dl,
        paths.starting_pid_until_with(
            dl,
            move |_, _| Ok(marker_slow.clone()),
            move |_, _| Ok(LiveLockHolder::Bound(holder_slow.clone())),
            move |_| {
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = release_rx.lock().unwrap();
                let _ = rx.recv();
                if let Some(tx) = done_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                true
            },
        ),
    ));
    let entered_wait = tokio::time::timeout(Duration::from_secs(5), entered_rx);
    tokio::select! {
        res = &mut fut => panic!("verification finished before deadline advance: {res:?}"),
        entered = entered_wait => entered.expect("verifier did not enter within watchdog").unwrap(),
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    let res = fut.await;
    tokio::time::resume();
    assert!(
        done_rx.try_recv().is_err(),
        "worker must stay blocked until release"
    );
    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("worker did not exit after release")
        .unwrap();
    assert!(
        matches!(
            res,
            Err(_)
                | Ok(Err(ClientError::Timeout {
                    method: "connect",
                    ..
                }))
        ),
        "late verification must time out: {res:?}"
    );

    // Verification that finishes within the deadline returns Ok(Some(pid)).
    let marker_ok = marker_bytes.clone();
    let holder_ok = holder.clone();
    let ok_dl = tokio::time::Instant::now() + Duration::from_secs(3);
    assert_eq!(
        paths
            .starting_pid_until_with(
                ok_dl,
                move |_, _| Ok(marker_ok.clone()),
                move |_, _| Ok(LiveLockHolder::Bound(holder_ok.clone())),
                |_| true,
            )
            .await
            .unwrap(),
        Some(pid)
    );
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_status_probe_retries_replaced_discovery_within_deadline() {
    use crate::paths::{LiveLockHolder, read_live_lock_holder_checked};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};

    // Replacement daemon publishes a distinct discovery record between an unlocked lock
    // observation and the discovery reread; probe retries within the same deadline and connects.
    let dm = Arc::new(FakeDaemon::start_private());
    let replacement_bytes = std::fs::read(&dm.paths.discovery).unwrap();
    let initial_pid = u32::from(std::process::id() == 1) + 1;
    write_discovery_atomic(
        &dm.paths.discovery,
        initial_pid,
        PathBuf::from(r"\\.\pipe\fleetd-000000000000beef"),
    );
    let conn = dm.connector();
    let dl = tokio::time::Instant::now() + Duration::from_secs(3);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_lock = Arc::clone(&calls);
    let disc_path = dm.paths.discovery.clone();
    let dm_srv = Arc::clone(&dm);
    let srv = tokio::spawn(async move { dm_srv.accept().await });
    let (connected, has_discovery) = conn
        .probe_status_until_with_lock(dl, move |p, a| {
            if calls_in_lock.fetch_add(1, Ordering::AcqRel) == 0 {
                write_test_file(&disc_path, &replacement_bytes);
                return Ok(LiveLockHolder::Unlocked);
            }
            read_live_lock_holder_checked(p, a)
        })
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::Acquire), 2);
    assert!(has_discovery);
    assert_eq!(connected.unwrap().daemon().pid, std::process::id());
    let _server = srv.await.unwrap();

    // An identical discovery record on reread classifies as leftover without retrying.
    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(tmp.path());
    fleet_core::win_ipc_acl::ensure_private_dir(&paths.home).unwrap();
    fleet_core::win_ipc_acl::ensure_private_dir(&paths.run_dir).unwrap();
    write_discovery_atomic(
        &paths.discovery,
        initial_pid,
        PathBuf::from(r"\\.\pipe\fleetd-000000000000cafe"),
    );
    let tmp_conn = crate::Connector::new(paths.clone(), ConnectOptions::default());
    let same_calls = Arc::new(AtomicUsize::new(0));
    let same_calls_in_lock = Arc::clone(&same_calls);
    let (same_client, same_has_discovery) = tmp_conn
        .probe_status_until_with_lock(dl, move |_, _| {
            same_calls_in_lock.fetch_add(1, Ordering::AcqRel);
            Ok(LiveLockHolder::Unlocked)
        })
        .await
        .unwrap();
    assert_eq!(same_calls.load(Ordering::Acquire), 1);
    assert!(same_client.is_none());
    assert!(same_has_discovery);

    // An already-expired deadline stops before probing.
    let expired_calls = Arc::new(AtomicUsize::new(0));
    let expired_calls_in_lock = Arc::clone(&expired_calls);
    let expired_res = tmp_conn
        .probe_status_until_with_lock(tokio::time::Instant::now(), move |_, _| {
            expired_calls_in_lock.fetch_add(1, Ordering::AcqRel);
            Ok(LiveLockHolder::Unlocked)
        })
        .await;
    assert_eq!(expired_calls.load(Ordering::Acquire), 0);
    assert!(
        matches!(
            expired_res,
            Err(ClientError::Timeout {
                method: "connect",
                ..
            })
        ),
        "expected Timeout on expired deadline, got {expired_res:?}"
    );

    // Repeating discovery changes stop when the shared deadline expires.
    let churn_calls = Arc::new(AtomicUsize::new(0));
    let churn_calls_in_lock = Arc::clone(&churn_calls);
    let (step2_tx, step2_rx) = tokio::sync::oneshot::channel();
    let (gate_tx, gate_rx) = mpsc::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let step2_tx = Arc::new(Mutex::new(Some(step2_tx)));
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let churn_disc = paths.discovery.clone();
    let churn_dl = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut churn_fut = Box::pin(
        tmp_conn.probe_status_until_with_lock(churn_dl, move |_, _| {
            let n = churn_calls_in_lock.fetch_add(1, Ordering::AcqRel);
            let next_pid = u32::try_from(10_000 + n).unwrap();
            write_discovery_atomic(
                &churn_disc,
                next_pid,
                PathBuf::from(format!(r"\\.\pipe\fleetd-{next_pid:016x}")),
            );
            if n == 1 {
                if let Some(tx) = step2_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = gate_rx.lock().unwrap();
                let _ = rx.recv();
                if let Some(tx) = done_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
            Ok(LiveLockHolder::Unlocked)
        }),
    );
    let step2_wait = tokio::time::timeout(Duration::from_secs(5), step2_rx);
    tokio::select! {
        res = &mut churn_fut => panic!("churn finished before deadline advance: {res:?}"),
        step2 = step2_wait => step2.expect("worker did not reach second probe").unwrap(),
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    let churn_res = churn_fut.await;
    tokio::time::resume();
    assert!(
        done_rx.try_recv().is_err(),
        "worker must stay blocked until gate release"
    );
    let _ = gate_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("worker did not exit after gate release")
        .unwrap();
    assert_eq!(churn_calls.load(Ordering::Acquire), 2);
    assert!(
        matches!(
            churn_res,
            Ok((None, true))
                | Err(ClientError::Timeout {
                    method: "connect",
                    ..
                })
        ),
        "expected deadline stop or leftover classification, got {churn_res:?}"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_shutdown_and_wait_shares_one_deadline_across_rpc_close_and_exit() {
    let assert_to = |e: &ClientError, m: &str| {
        assert!(
            matches!(e, ClientError::Timeout { method, .. } if *method == m),
            "{e:?}"
        );
    };

    // Case 1: Mock pipe server completes handshake and stalls without replying to Shutdown.
    let dm_stall = FakeDaemon::start_private();
    let conn_stall = dm_stall.connector();
    let (client_stall, mut fake_stall) = tokio::join!(conn_stall.connect(), dm_stall.accept());
    let (got_req_tx, got_req_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_stall = tokio::spawn(async move {
        assert!(matches!(
            fake_stall.request().await.body,
            RequestBody::Shutdown
        ));
        let _ = got_req_tx.send(());
        let _ = release_rx.await;
        drop(fake_stall);
    });
    let started = tokio::time::Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(2),
        client_stall
            .unwrap()
            .shutdown_and_wait(Duration::from_millis(150))
            .after(got_req_rx, None),
    )
    .await
    .expect("shutdown_and_wait must not hang on stalled Shutdown reply");
    let elapsed = started.elapsed();
    let _ = release_tx.send(());
    let _ = srv_stall.await;
    assert_to(&res.unwrap_err(), "shutdown");
    assert!(
        elapsed >= Duration::from_millis(120) && elapsed < Duration::from_millis(450),
        "{elapsed:?}"
    );

    // Cases 2-3: Reply arrives near deadline (pipe closed or held open); close and exit share
    // only the remaining budget (never doubling timeout).
    for hold_open in [false, true] {
        let dm = FakeDaemon::start_private();
        let conn = dm.connector();
        let (client, mut fake) = tokio::join!(conn.connect(), dm.accept());
        let (got_tx, got_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel::<()>();
        let (hold_tx, hold_rx) = tokio::sync::oneshot::channel::<()>();
        let srv = tokio::spawn(async move {
            let req = fake.request().await;
            assert!(matches!(req.body, RequestBody::Shutdown));
            let _ = (got_tx.send(()), reply_rx.await);
            fake.respond(req.id, ResponseBody::Ok).await;
            if hold_open {
                let _ = hold_rx.await;
            }
            drop(fake);
        });
        let started = tokio::time::Instant::now();
        let err = client
            .unwrap()
            .shutdown_and_wait(Duration::from_secs(2))
            .after(got_rx, Some((1_000, reply_tx)))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        let _ = hold_tx.send(());
        srv.await.unwrap();
        assert_to(&err, "daemon exit");
        assert!(
            elapsed >= Duration::from_secs(2) && elapsed < Duration::from_millis(2200),
            "{elapsed:?}"
        );
    }

    // Case 4: Zero timeout on a stalled server fails immediately without hanging.
    let dm_zero = FakeDaemon::start_private();
    let conn_zero = dm_zero.connector();
    let (client_zero, fake_zero) = tokio::join!(conn_zero.connect(), dm_zero.accept());
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let err_zero = client_zero
        .unwrap()
        .shutdown_and_wait(Duration::ZERO)
        .await
        .unwrap_err();
    let elapsed_zero = started.elapsed();
    drop(fake_zero);
    assert_to(&err_zero, "shutdown");
    assert!(
        elapsed_zero < Duration::from_millis(150),
        "{elapsed_zero:?}"
    );
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_connect_until_observing_holder_keeps_none_after_unlocked_replacement() {
    use crate::paths::{LiveLockHolder, read_live_lock_holder_checked};

    let dm = Arc::new(FakeDaemon::start_private());
    let replacement_bytes = std::fs::read(&dm.paths.discovery).unwrap();
    let stale_pid = u32::from(std::process::id() == 1) + 1;
    write_discovery_atomic(
        &dm.paths.discovery,
        stale_pid,
        PathBuf::from(r"\\.\pipe\fleetd-000000000000beef"),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let disc_path = dm.paths.discovery.clone();
    let dm_srv = Arc::clone(&dm);
    let srv = tokio::spawn(async move { dm_srv.accept().await });
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    let (res, observed) = dm
        .connector()
        .connect_until_observing_holder_with_lock(dl, move |p, a| {
            if calls_c.fetch_add(1, Ordering::AcqRel) == 0 {
                write_test_file(&disc_path, &replacement_bytes);
                return Ok(LiveLockHolder::Unlocked);
            }
            read_live_lock_holder_checked(p, a)
        })
        .await;
    let client = res.unwrap();
    assert_eq!(calls.load(Ordering::Acquire), 2);
    assert_eq!(
        client.windows_daemon_identity().unwrap().instance_id,
        dm.instance_id.0
    );
    assert_eq!(observed, None);
    drop(client);
    let _server = srv.await.unwrap();
}
