//! Resumable subscriptions against a fake daemon on a real local socket or
//! Windows named pipe (the client reconnects by itself, so it needs a
//! discoverable daemon).

#[cfg(windows)]
use std::path::PathBuf;
#[cfg(windows)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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

struct FakeDaemon {
    _dir: TempDir,
    #[cfg(unix)]
    listener: UnixListener,
    #[cfg(windows)]
    pipe_name: PathBuf,
    #[cfg(windows)]
    next: tokio::sync::Mutex<Option<NamedPipeServer>>,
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
        let (pipe_name, next, socket_path) = {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let pipe = PathBuf::from(format!(
                r"\\.\pipe\fleet-client-test-{}-{n}",
                std::process::id()
            ));
            let first = ServerOptions::new()
                .first_pipe_instance(true)
                .reject_remote_clients(true)
                .create(&pipe)
                .unwrap();
            (pipe.clone(), tokio::sync::Mutex::new(Some(first)), pipe)
        };
        let discovery = Discovery {
            pid: std::process::id(),
            started_at: Timestamp(0),
            version: "fake".into(),
            protocol: ProtocolRange::CURRENT,
            socket: socket_path,
            mcp_http: None,
        };
        std::fs::write(&paths.discovery, serde_json::to_vec(&discovery).unwrap()).unwrap();
        Self {
            _dir: dir,
            #[cfg(unix)]
            listener,
            #[cfg(windows)]
            pipe_name,
            #[cfg(windows)]
            next,
            paths,
        }
    }

    async fn accept(&self) -> Fake<Stream> {
        #[cfg(unix)]
        let stream = {
            let (stream, _) = tokio::time::timeout(Duration::from_secs(5), self.listener.accept())
                .await
                .expect("timed out waiting for the client to connect")
                .unwrap();
            stream
        };
        #[cfg(windows)]
        let stream = {
            let mut guard = self.next.lock().await;
            let mk = || {
                ServerOptions::new()
                    .reject_remote_clients(true)
                    .create(&self.pipe_name)
                    .unwrap()
            };
            let server = guard.take().unwrap_or_else(mk);
            tokio::time::timeout(Duration::from_secs(5), server.connect())
                .await
                .expect("timed out waiting for the client to connect")
                .unwrap();
            *guard = Some(mk());
            server
        };
        Fake::accept(stream, &Script::default())
            .await
            .expect("handshake")
    }

    fn connector(&self) -> Connector {
        Connector::new(self.paths.clone(), ConnectOptions::default())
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

#[cfg(windows)]
#[tokio::test]
async fn connector_rejects_remote_unc_pipe_paths() {
    let dir = tempfile::tempdir().unwrap();
    let paths = Paths::new(dir.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let tok = format!("{}\n", String::from_utf8_lossy(TOKEN));
    std::fs::write(&paths.token, tok).unwrap();
    for bad in [r"\\server\pipe\test", r"\\.\pipe\", r"C:\Temp\not-a-pipe"] {
        let d = Discovery {
            pid: 1,
            started_at: Timestamp(0),
            version: "fake".into(),
            protocol: ProtocolRange::CURRENT,
            socket: PathBuf::from(bad),
            mcp_http: None,
        };
        std::fs::write(&paths.discovery, serde_json::to_vec(&d).unwrap()).unwrap();
        let err = Connector::new(paths.clone(), ConnectOptions::default())
            .connect()
            .await
            .unwrap_err();
        let is_invalid = matches!(err, ClientError::Io { ref source, .. } if source.kind() == std::io::ErrorKind::InvalidInput);
        assert!(is_invalid, "{bad:?}: {err:?}");
    }
    for ok in [
        r"\\.\pipe\fleetd-0123456789abcdef",
        r"\\.\PIPE\fleetd-0123456789abcdef",
    ] {
        assert!(crate::client::validate_local_pipe_path(std::path::Path::new(ok)).is_ok());
    }
    // Discovery PID mismatch fails closed with PermissionDenied on connect.
    let daemon = FakeDaemon::start();
    let raw = std::fs::read(&daemon.paths.discovery).unwrap();
    let mut d: Discovery = serde_json::from_slice(&raw).unwrap();
    d.pid = std::process::id().wrapping_add(4);
    std::fs::write(&daemon.paths.discovery, serde_json::to_vec(&d).unwrap()).unwrap();
    let err = daemon.connector().connect().await.unwrap_err();
    let is_denied = matches!(err, ClientError::Io { ref source, .. } if source.kind() == std::io::ErrorKind::PermissionDenied);
    assert!(is_denied, "{err:?}");
}
