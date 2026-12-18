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

fn write_discovery_atomic(path: &std::path::Path, pid: u32, socket: std::path::PathBuf) {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.{}.{n}.tmp", std::process::id()));
    std::fs::write(&tmp, mk_disc(pid, socket)).unwrap();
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
    _dir: TempDir,
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(windows)]
    pipe: (PathBuf, tokio::sync::Mutex<Option<NamedPipeServer>>),
    paths: Paths,
}

impl FakeDaemon {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path());
        std::fs::create_dir_all(&paths.run_dir).unwrap();
        std::fs::write(
            &paths.token,
            format!("{}\n", String::from_utf8_lossy(TOKEN)),
        )
        .unwrap();
        #[cfg(unix)]
        let (listener, socket_path) = {
            let listener = UnixListener::bind(&paths.socket).unwrap();
            (listener, paths.socket.clone())
        };
        #[cfg(windows)]
        let (pipe, socket_path) = {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let (pid, n) = (std::process::id(), COUNTER.fetch_add(1, Ordering::Relaxed));
            let p = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:08x}{n:08x}"));
            let first = mk_pipe(&p, true);
            ((p.clone(), tokio::sync::Mutex::new(Some(first))), p)
        };
        write_discovery_atomic(&paths.discovery, std::process::id(), socket_path);
        Self {
            _dir: dir,
            #[cfg(unix)]
            listener,
            #[cfg(windows)]
            pipe,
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
        std::fs::write(
            &paths.token,
            format!("{}\n", String::from_utf8_lossy(TOKEN)),
        )
        .unwrap();
        let (pid, n) = (
            std::process::id(),
            PRIVATE_COUNTER.fetch_add(1, Ordering::Relaxed),
        );
        let p = PathBuf::from(format!(r"\\.\pipe\fleetd-{pid:08x}f{n:07x}"));
        let first = mk_pipe(&p, true);
        write_discovery_atomic(&paths.discovery, pid, p.clone());
        Self {
            _dir: dir,
            pipe: (p, tokio::sync::Mutex::new(Some(first))),
            paths,
        }
    }

    async fn accept_stream(&self) -> Stream {
        let wait = Duration::from_secs(5);
        #[cfg(unix)]
        {
            tokio::time::timeout(wait, self.listener.accept())
                .await
                .expect("timeout")
                .unwrap()
                .0
        }
        #[cfg(windows)]
        {
            let mut g = self.pipe.1.lock().await;
            let server = g.take().unwrap_or_else(|| mk_pipe(&self.pipe.0, false));
            tokio::time::timeout(wait, server.connect())
                .await
                .expect("timeout")
                .unwrap();
            *g = Some(mk_pipe(&self.pipe.0, false));
            server
        }
    }

    async fn accept(&self) -> Fake<Stream> {
        #[cfg(windows)]
        let s = Script {
            daemon_pid: Some(std::process::id()),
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
    std::fs::write(&daemon.paths.token, "wrong-token\n").unwrap();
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
            Fake::accept(s, &Script::default()).await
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
    *daemon.pipe.1.lock().await = Some(mk_pipe(&daemon.pipe.0, false));
    let opts = crate::SpawnOptions {
        timeout: t3,
        ..Default::default()
    };
    let (client, _fake) = tokio::join!(conn.connect_or_spawn(&opts), async {
        let first_pipe = daemon.pipe.1.lock().await.take().unwrap();
        tokio::time::timeout(t3, first_pipe.connect())
            .await
            .unwrap()
            .unwrap();
        *daemon.pipe.1.lock().await = Some(mk_pipe(&daemon.pipe.0, false));
        drop(first_pipe);
        wr(real_pid, daemon.pipe.0.clone());
        daemon.accept().await
    });
    assert_eq!(client.unwrap().daemon().pid, real_pid);

    // Welcome PID mismatch fails with ServerIdentity.
    let bad = Script {
        daemon_pid: Some(real_pid.wrapping_add(8)),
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
    std::fs::write(&daemon.paths.token, "wrong-token\n").unwrap();
    // Remove discovery; the initial connect returns NotRunning and acquires spawn.lock.
    std::fs::remove_file(&daemon.paths.discovery).unwrap();

    // Hold fleetd.lock; wait_for_daemon polls connect_before without launching a binary.
    let daemon_lock =
        fleet_core::win_ipc_acl::open_private_file(&daemon.paths.run_dir.join("fleetd.lock"), true)
            .unwrap();
    daemon_lock.try_lock().unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let pipe_path = daemon.pipe.0.clone();
    let disc_path = daemon.paths.discovery.clone();
    let spawn_lock_path = daemon.paths.spawn_lock.clone();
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
            let _ = Fake::accept(srv, &Script::default()).await;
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
    drop(daemon_lock);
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
    // Remove discovery; connect_or_spawn acquires spawn.lock and launches the test binary.
    std::fs::remove_file(&daemon.paths.discovery).unwrap();

    let stderr_file = daemon.paths.run_dir.join("fleetd.stderr");
    let disc_path = daemon.paths.discovery.clone();
    let pipe_path = daemon.pipe.0.clone();
    let opts = crate::SpawnOptions::with_bin(std::env::current_exe().unwrap())
        .timeout(Duration::from_secs(5));
    let conn = daemon.connector_no_detach();

    let (res, _fake) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), conn.connect_or_spawn(&opts)),
        async {
            // Wait until launch() creates fleetd.stderr and spawns the child process.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !stderr_file.exists() {
                assert!(tokio::time::Instant::now() < deadline, "launch did not run");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            write_discovery_atomic(&disc_path, std::process::id(), pipe_path);
            daemon.accept().await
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

#[tokio::test]
async fn connect_or_spawn_does_not_retry_pre_challenge_unauthorized() {
    use fleet_protocol::{
        ClientMessage, Codec, GoodbyeReason::Unauthorized, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    let open_lock = |p: &std::path::Path, c| {
        #[cfg(windows)]
        {
            fleet_core::win_ipc_acl::open_private_file(p, c)
        }
        #[cfg(not(windows))]
        {
            std::fs::OpenOptions::new().create(c).write(true).open(p)
        }
    };
    #[cfg(windows)]
    let daemon = Arc::new(FakeDaemon::start_private());
    #[cfg(not(windows))]
    let daemon = Arc::new(FakeDaemon::start());
    std::fs::remove_file(&daemon.paths.discovery).unwrap();
    let dlock = open_lock(&daemon.paths.run_dir.join("fleetd.lock"), true).unwrap();
    dlock.try_lock().unwrap();
    let (accepts, sd) = (Arc::new(AtomicUsize::new(0)), Arc::clone(&daemon));
    let sa = Arc::clone(&accepts);
    let srv = tokio::spawn(async move {
        let dl = tokio::time::Instant::now() + Duration::from_secs(2);
        while !matches!(
            open_lock(&sd.paths.spawn_lock, false).map(|f| f.try_lock()),
            Ok(Err(std::fs::TryLockError::WouldBlock))
        ) {
            assert!(tokio::time::Instant::now() < dl, "spawn.lock missed");
            tokio::task::yield_now().await;
        }
        #[cfg(windows)]
        let sock = sd.pipe.0.clone();
        #[cfg(not(windows))]
        let sock = sd.paths.socket.clone();
        write_discovery_atomic(&sd.paths.discovery, std::process::id(), sock);
        for _ in 0..3 {
            let mut io = tokio_util::codec::Framed::new(
                sd.accept_stream().await,
                ServerCodec::pre_auth(Codec::MessagePack),
            );
            sa.fetch_add(1, Ordering::SeqCst);
            let Some(Ok(Ok(ClientMessage::Hello(h)))) = io.next().await else {
                panic!("Hello");
            };
            io.codec_mut().set_codec(h.codec);
            io.send(ServerMessage::Goodbye {
                reason: Unauthorized,
            })
            .await
            .unwrap();
        }
    });
    let opts = crate::SpawnOptions {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        daemon.connector().connect_or_spawn(&opts),
    )
    .await
    .unwrap()
    .unwrap_err();
    drop(dlock);
    srv.abort();
    assert!(
        matches!(err, ClientError::Rejected(Unauthorized)),
        "{err:?}"
    );
    assert_eq!(accepts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resumable_unauthorized_limits_terminal_and_rotation() {
    use fleet_core::session_credential::SessionCredential;
    use fleet_protocol::GoodbyeReason::Unauthorized;
    let open_lock = |p: &std::path::Path, c| {
        #[cfg(windows)]
        {
            fleet_core::win_ipc_acl::open_private_file(p, c)
        }
        #[cfg(not(windows))]
        {
            std::fs::OpenOptions::new().create(c).write(true).open(p)
        }
    };
    let tok = format!("{}\n", String::from_utf8_lossy(TOKEN));
    let zero = |spawn| ResumeOptions {
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
        max_attempts: None,
        spawn,
    };
    let sp = Some(crate::SpawnOptions {
        timeout: Duration::from_secs(5),
        ..Default::default()
    });
    for (sess, spawn, want) in [(true, None, 1), (false, None, 2), (false, sp, 2)] {
        #[cfg(windows)]
        let d = Arc::new(FakeDaemon::start_private());
        #[cfg(not(windows))]
        let d = Arc::new(FakeDaemon::start());
        let conn = if sess {
            let c = SessionCredential::generate(fleet_core::SessionId::new());
            Connector::new(
                d.paths.clone(),
                ConnectOptions {
                    session_credential: Some(c),
                    session_homes: Vec::new(),
                    session_homes_unknown: false,
                    ..ConnectOptions::default()
                },
            )
        } else {
            d.connector()
        };
        let has_spawn = spawn.is_some();
        let (sub, first) = tokio::join!(
            ResumableSubscription::connect(&conn, SubscriptionFilter::default(), None, zero(spawn)),
            async {
                let mut f = d.accept().await;
                f.accept_subscribe(1, 10).await;
                f
            }
        );
        let mut sub = sub.unwrap();
        let dlock = has_spawn.then(|| {
            std::fs::remove_file(&d.paths.discovery).unwrap();
            let lock = open_lock(&d.paths.run_dir.join("fleetd.lock"), true).unwrap();
            lock.try_lock().unwrap();
            lock
        });
        if sess {
            std::fs::remove_file(&d.paths.token).unwrap();
        } else {
            std::fs::write(&d.paths.token, "bad\n").unwrap();
        }
        let (n, sd) = (Arc::new(AtomicUsize::new(0)), Arc::clone(&d));
        let sn = Arc::clone(&n);
        let srv = tokio::spawn(async move {
            if has_spawn {
                let dl = tokio::time::Instant::now() + Duration::from_secs(2);
                while !matches!(
                    open_lock(&sd.paths.spawn_lock, false).map(|f| f.try_lock()),
                    Ok(Err(std::fs::TryLockError::WouldBlock))
                ) {
                    assert!(tokio::time::Instant::now() < dl, "spawn.lock missed");
                    tokio::task::yield_now().await;
                }
                #[cfg(windows)]
                let sock = sd.pipe.0.clone();
                #[cfg(not(windows))]
                let sock = sd.paths.socket.clone();
                write_discovery_atomic(&sd.paths.discovery, std::process::id(), sock);
            }
            for _ in 0..4 {
                let s = sd.accept_stream().await;
                sn.fetch_add(1, Ordering::SeqCst);
                let _ = Fake::accept(s, &Script::default()).await;
            }
        });
        drop(first);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), sub.next())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            matches!(
                sub.error(),
                Some(ClientError::SessionCredentialOnlyRejected(Unauthorized))
            ),
            sess
        );
        assert_eq!(
            matches!(sub.error(), Some(ClientError::Rejected(Unauthorized))),
            !sess
        );
        assert_eq!(n.load(Ordering::SeqCst), want);
        std::fs::write(&d.paths.token, &tok).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), sub.next())
                .await
                .expect("terminal subscription must return immediately")
                .is_none()
        );
        assert_eq!(n.load(Ordering::SeqCst), want);
        drop(dlock);
        srv.abort();
    }
    let d = FakeDaemon::start();
    let conn = d.connector();
    let (sub, mut live) = tokio::join!(
        ResumableSubscription::connect(&conn, SubscriptionFilter::default(), None, zero(None)),
        async {
            let mut f = d.accept().await;
            f.accept_subscribe(1, 10).await;
            f
        }
    );
    let mut sub = sub.unwrap();
    for seq in [11u64, 12u64] {
        std::fs::write(&d.paths.token, format!("rot-{seq}\n")).unwrap();
        drop(live);
        let (item, nl) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(2), sub.next()),
            async {
                let s1 = d.accept_stream().await;
                std::fs::write(&d.paths.token, &tok).unwrap();
                assert!(Fake::accept(s1, &Script::default()).await.is_err());
                let mut f = d.accept().await;
                f.accept_subscribe(seq, seq - 1).await;
                f.send(event(seq, seq)).await;
                f
            }
        );
        assert!(matches!(item.unwrap(), Some(SubscriptionItem::Event(e)) if e.cursor.seq == seq));
        live = nl;
    }
    assert_eq!(sub.reconnects(), 2);
}

#[tokio::test]
async fn resumable_backoff_cancellation_keeps_unauthorized_budget() {
    use fleet_protocol::{
        Challenge, ClientKind, ClientMessage, Codec, GoodbyeReason::Unauthorized, Nonce,
        ProtocolRange, ServerCodec, ServerMessage,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    // ClientKind::Remote with no remote proof does not mark token_auth_rejected.
    let rd = FakeDaemon::start();
    std::fs::write(&rd.paths.token, "bad\n").unwrap();
    let rconn = Connector::new(
        rd.paths.clone(),
        ConnectOptions {
            session_credential: None,
            session_homes: Vec::new(),
            session_homes_unknown: false,
            ..ConnectOptions::new(ClientKind::Remote, "remote-test")
        },
    );
    let (mut retries, mut rejected) = (0, false);
    let (res, acc) = tokio::join!(rconn.connect_detailed(&mut retries, &mut rejected), async {
        Fake::accept(rd.accept_stream().await, &Script::default()).await
    });
    assert!(acc.is_err() && matches!(res, Err(ClientError::Rejected(Unauthorized))) && !rejected);

    // Dropping next() during backoff keeps the spent Unauthorized retry budget.
    let d = Arc::new(FakeDaemon::start());
    let opts = ResumeOptions {
        initial_backoff: Duration::from_secs(10),
        max_backoff: Duration::from_secs(10),
        max_attempts: None,
        spawn: None,
    };
    let conn = d.connector();
    let (sub, first) = tokio::join!(
        ResumableSubscription::connect(&conn, SubscriptionFilter::default(), None, opts),
        async {
            let mut f = d.accept().await;
            f.accept_subscribe(1, 10).await;
            f
        }
    );
    let mut sub = sub.unwrap();
    std::fs::write(&d.paths.token, "bad\n").unwrap();
    let (n, sd, (tx, rx)) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&d),
        tokio::sync::oneshot::channel(),
    );
    let sn = Arc::clone(&n);
    let srv = tokio::spawn(async move {
        let mut tx = Some(tx);
        for _ in 0..4 {
            let s = sd.accept_stream().await;
            sn.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = tx.take() {
                let mut io = Framed::new(s, ServerCodec::pre_auth(Codec::MessagePack));
                let Some(Ok(Ok(ClientMessage::Hello(h)))) = io.next().await else {
                    panic!("expected Hello");
                };
                io.codec_mut().set_codec(h.codec);
                let ch = Challenge {
                    nonce: Nonce::random(),
                    server_protocol: ProtocolRange::CURRENT,
                };
                io.send(ServerMessage::Challenge(ch)).await.unwrap();
                let Some(Ok(Ok(ClientMessage::Auth(_)))) = io.next().await else {
                    panic!("expected Auth");
                };
                io.send(ServerMessage::Goodbye {
                    reason: Unauthorized,
                })
                .await
                .unwrap();
                let _ = io.next().await;
                let _ = tx.send(());
            } else {
                let _ = Fake::accept(s, &Script::default()).await;
            }
        }
    });
    drop(first);
    {
        let next_fut = sub.next();
        tokio::pin!(next_fut);
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _ = &mut next_fut => panic!("remains in backoff"),
                res = rx => res.unwrap(),
            }
        })
        .await
        .expect("first rejection enters backoff");
    }
    assert_eq!(n.load(Ordering::SeqCst), 1);
    let item = tokio::time::timeout(Duration::from_secs(2), sub.next())
        .await
        .expect("second next uses remaining budget");
    assert!(item.is_none() && matches!(sub.error(), Some(ClientError::Rejected(Unauthorized))));
    assert_eq!(n.load(Ordering::SeqCst), 2);
    srv.abort();
}

#[tokio::test]
async fn resumable_in_flight_auth_retry_cancellation_does_not_rerun() {
    use fleet_protocol as fp;
    use futures::{SinkExt as _, StreamExt as _};
    use tokio::{sync::oneshot::channel, time::timeout};
    use tokio_util::codec::Framed;
    fn assert_traits<T: Send + Sync + Unpin + std::fmt::Debug>() {}
    assert_traits::<ResumableSubscription>();
    let (t2, unauth) = (Duration::from_secs(2), fp::GoodbyeReason::Unauthorized);
    for use_spawn in [false, true] {
        let (d, mut opts) = (Arc::new(FakeDaemon::start()), quick());
        opts.spawn = use_spawn.then(Default::default);
        let (c, flt) = (d.connector(), SubscriptionFilter::default());
        let (sub, first) =
            tokio::join!(ResumableSubscription::connect(&c, flt, None, opts), async {
                let mut f = d.accept().await;
                f.accept_subscribe(1, 10).await;
                f
            });
        let (mut sub, accepts, sd) = (sub.unwrap(), Arc::new(AtomicUsize::new(0)), Arc::clone(&d));
        std::fs::write(&d.paths.token, "bad\n").unwrap();
        let ((in_tx, in_rx), (rel_tx, rel_rx), sa) = (channel(), channel(), Arc::clone(&accepts));
        let srv = tokio::spawn(async move {
            let s1 = sd.accept_stream().await;
            sa.fetch_add(1, Ordering::SeqCst);
            let _ = Fake::accept(s1, &Script::default()).await;
            let s2 = sd.accept_stream().await;
            sa.fetch_add(1, Ordering::SeqCst);
            let mut io = Framed::new(s2, fp::ServerCodec::pre_auth(fp::Codec::MessagePack));
            let Some(Ok(Ok(fp::ClientMessage::Hello(h)))) = io.next().await else {
                panic!("Hello")
            };
            io.codec_mut().set_codec(h.codec);
            let (nonce, server_protocol) = (fp::Nonce::random(), ProtocolRange::CURRENT);
            io.send(fp::ServerMessage::Challenge(fp::Challenge {
                nonce,
                server_protocol,
            }))
            .await
            .unwrap();
            let msg = io.next().await;
            assert!(matches!(msg, Some(Ok(Ok(fp::ClientMessage::Auth(_))))));
            let _ = in_tx.send(());
            let _ = rel_rx.await;
            let _ = io.send(fp::ServerMessage::Goodbye { reason: unauth }).await;
            let s3 = sd.accept_stream().await;
            sa.fetch_add(1, Ordering::SeqCst);
            let _ = Fake::accept(s3, &Script::default()).await;
        });
        drop(first);
        {
            let fut = sub.next();
            tokio::pin!(fut);
            tokio::select! { _ = &mut fut => panic!(), r = timeout(t2, in_rx) => r.unwrap().unwrap() }
        }
        assert_eq!(accepts.load(Ordering::SeqCst), 2, "spawn={use_spawn}");
        let _ = rel_tx.send(());
        let item = timeout(t2, sub.next()).await.expect("end");
        let err = sub.error();
        assert!(item.is_none() && matches!(err, Some(ClientError::Rejected(r)) if *r == unauth));
        assert!(sub.next().await.is_none() && accepts.load(Ordering::SeqCst) == 2);
        srv.abort();
    }
}

#[tokio::test]
async fn resumable_retry_eof_subscribe_and_pre_challenge() {
    use fleet_protocol::{self as fp, Challenge, ClientMessage as Cm, ServerMessage as Sm};
    use futures::{SinkExt as _, StreamExt as _};
    use tokio::{sync::oneshot::channel, time::timeout};
    let (t2, mut bad) = (Duration::from_secs(2), Script::default());
    bad.token = b"other".to_vec();
    let is_ev = |it: Option<SubscriptionItem>| matches!(it, Some(SubscriptionItem::Event(_)));
    for mode in 0u8..5 {
        let (dm, ac) = (Arc::new(FakeDaemon::start()), Arc::new(AtomicUsize::new(0)));
        let (mut op, cn, flt) = (quick(), dm.connector(), SubscriptionFilter::default());
        op.spawn = matches!(mode, 1 | 4).then(Default::default);
        let (sub, first) =
            tokio::join!(ResumableSubscription::connect(&cn, flt, None, op), async {
                let mut fk = dm.accept().await;
                fk.accept_subscribe(1, 10).await;
                fk
            });
        let (mut sub, sd, sn, bs) = (sub.unwrap(), Arc::clone(&dm), Arc::clone(&ac), bad.clone());
        let ((stx, srx), (dtx, drx), (gtx, grx)) = (channel(), channel(), channel());
        let srv = tokio::spawn(async move {
            let (s1, _) = (sd.accept_stream().await, sn.fetch_add(1, Ordering::SeqCst));
            let _ = Fake::accept(s1, &bs).await;
            let _hold = if matches!(mode, 0 | 1 | 4) {
                let (s2, _) = (sd.accept_stream().await, sn.fetch_add(1, Ordering::SeqCst));
                let cd = fp::ServerCodec::pre_auth(fp::Codec::MessagePack);
                let mut io = tokio_util::codec::Framed::new(s2, cd);
                let Some(Ok(Ok(Cm::Hello(hl)))) = io.next().await else {
                    panic!()
                };
                if mode == 4 {
                    let _ = stx.send(());
                    Some(io)
                } else {
                    io.codec_mut().set_codec(hl.codec);
                    let (nonce, server_protocol) = (fp::Nonce::random(), ProtocolRange::CURRENT);
                    let ch = Challenge {
                        nonce,
                        server_protocol,
                    };
                    io.send(Sm::Challenge(ch)).await.unwrap();
                    assert!(matches!(io.next().await, Some(Ok(Ok(Cm::Auth(_))))));
                    None
                }
            } else {
                let (mut fk, _) = (sd.accept().await, sn.fetch_add(1, Ordering::SeqCst));
                let _ = (fk.request().await, stx.send(()));
                if mode == 2 {
                    fk.accept_subscribe(2, 11).await;
                    fk.send(event(2, 12)).await;
                }
                let _ = (drx.await, drop(fk), gtx.send(()));
                None
            };
            if mode != 4 {
                let (s3, _) = (sd.accept_stream().await, sn.fetch_add(1, Ordering::SeqCst));
                let _ = Fake::accept(s3, &bs).await;
            }
            if matches!(mode, 2 | 4) {
                let (mut fk, _) = (sd.accept().await, sn.fetch_add(1, Ordering::SeqCst));
                fk.accept_subscribe(3, 12).await;
                fk.send(event(3, 13)).await;
                std::future::pending::<()>().await;
            }
        });
        drop(first);
        let got = || ac.load(Ordering::SeqCst);
        if mode >= 2 {
            {
                let ft = sub.next();
                tokio::pin!(ft);
                tokio::select! { _ = &mut ft => panic!(), ok = timeout(t2, srx) => ok.unwrap().unwrap() }
            }
            assert!(sub.client().is_none() && got() == 2);
        }
        let mut dtx = Some(dtx);
        if mode == 3 {
            let _ = dtx.take().unwrap().send(());
            timeout(t2, grx).await.unwrap().unwrap();
        }
        let item = timeout(t2, sub.next()).await.unwrap();
        let disc = matches!(sub.error(), Some(ClientError::Disconnected(_)));
        match mode {
            2 => {
                assert!(is_ev(item) && sub.client().is_some() && got() == 2);
                let _ = dtx.take().unwrap().send(());
                assert!(is_ev(timeout(t2, sub.next()).await.unwrap()) && got() == 4);
            }
            4 => assert!(is_ev(item) && got() == 3),
            _ => assert!(item.is_none() && disc && got() == 2, "mode={mode}"),
        }
        srv.abort();
    }
}
