//! Connection-level behaviour against a duplex-backed fake daemon.

use std::time::Duration;

use fleet_core::{Change, SessionId, model::InterruptionCause};
use fleet_protocol::{
    ClientMessage, Codec, ErrorCode, Frame, FrameCodec, GoodbyeReason, Page, PageRequest,
    ProtoError, RequestBody, ResponseBody, ServerMessage, SessionFilter, SnapshotReason,
    SubscriptionFilter, SubscriptionId,
};
use futures::StreamExt as _;
use tokio::io::{AsyncWriteExt as _, DuplexStream};
use tokio_util::codec::Encoder as _;

use super::{Fake, Script, TOKEN, cursor, event, snapshot};
use crate::{Client, ClientError, ConnectOptions, DisconnectReason, SubscriptionItem};

async fn pair_with(script: Script, options: ConnectOptions) -> (Client, Fake<DuplexStream>) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let server = tokio::spawn(async move { Fake::accept(b, &script).await });
    let client = Client::handshake_over(a, TOKEN, &options)
        .await
        .expect("handshake");
    let fake = server.await.unwrap().expect("server accepted");
    (client, fake)
}

async fn pair() -> (Client, Fake<DuplexStream>) {
    let options = ConnectOptions {
        session_credential: None,
        ..ConnectOptions::default()
    };
    pair_with(Script::default(), options).await
}

#[cfg(unix)]
async fn connect_session_only(
    script: Script,
    options: ConnectOptions,
) -> (
    crate::Result<Client>,
    Result<Fake<tokio::net::UnixStream>, ()>,
) {
    let directory = tempfile::tempdir().unwrap();
    let paths = crate::Paths::new(directory.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let listener = tokio::net::UnixListener::bind(&paths.socket).unwrap();
    std::fs::write(
        &paths.discovery,
        serde_json::to_vec(&crate::Discovery {
            pid: 4242,
            started_at: fleet_core::Timestamp(0),
            version: "fake".into(),
            protocol: fleet_protocol::ProtocolRange::CURRENT,
            socket: paths.socket.clone(),
            mcp_http: None,
        })
        .unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        Fake::accept(stream, &script).await
    });
    let client = Client::connect_with(&paths, &options).await;
    let fake = server.await.unwrap();
    (client, fake)
}

#[tokio::test]
async fn handshake_exposes_welcome_and_requests_round_trip() {
    let (client, mut fake) = pair().await;
    assert_eq!(client.daemon().pid, 4242);
    assert_eq!(client.protocol(), 1);
    assert_eq!(client.epoch().0, 1);
    assert!(client.manifest().serves_method("ping"));
    assert_eq!(client.codec(), Codec::MessagePack);
    assert!(fake.auth.session.is_none());

    let ping = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn runtime_build_identity_preserves_legacy_and_unknown_comparisons() {
    use crate::BuildMatch;
    for (mine, theirs, expected) in [
        ("client-build", Some("client-build"), BuildMatch::Same),
        ("client-build", Some("daemon-build"), BuildMatch::Differs),
        ("client-build", None, BuildMatch::DaemonPredates),
        ("unknown", Some("daemon-build"), BuildMatch::Unknown),
        ("unknown", None, BuildMatch::Unknown),
        ("client-build", Some("unknown"), BuildMatch::Unknown),
    ] {
        let script = Script {
            build: theirs.map(Into::into),
            ..Script::default()
        };
        let options = ConnectOptions::default().build_id(mine);
        let (client, _fake) = pair_with(script, options).await;
        assert_eq!(client.build_match(), expected, "{mine}, {theirs:?}");
    }
}

#[tokio::test]
async fn session_credential_adds_a_verifiable_session_proof() {
    let session = SessionId::new();
    let secret = [0x5a; fleet_core::session_credential::SESSION_SECRET_LEN];
    let credential = fleet_core::session_credential::SessionCredential::new(session, secret);
    let options = ConnectOptions {
        build_id: "client-build".into(),
        session_credential: Some(credential),
        ..ConnectOptions::default()
    };
    let script = Script {
        session: Some((session, secret)),
        build: Some("daemon-build".into()),
        ..Script::default()
    };
    let (client, fake) = pair_with(script, options).await;
    assert_eq!(client.build_match(), crate::BuildMatch::Differs);
    let session_proof = fake.auth.session.expect("session proof");
    assert_eq!(session_proof.session, session);
    assert!(session_proof.proof.verify(&secret, &fake.nonce));
}

#[cfg(unix)]
#[tokio::test]
async fn session_only_connect_works_without_a_token_file() {
    let session = SessionId::new();
    let secret = [0x3c; fleet_core::session_credential::SESSION_SECRET_LEN];
    let options = ConnectOptions {
        session_credential: Some(fleet_core::session_credential::SessionCredential::new(
            session, secret,
        )),
        ..ConnectOptions::default()
    };
    let script = Script {
        session: Some((session, secret)),
        ..Script::default()
    };
    let (client, fake) = connect_session_only(script, options).await;
    let _client = client.expect("session-only connection");
    let fake = fake.expect("session proof accepted");
    assert_eq!(fake.auth.proof, fleet_protocol::Proof::ZERO);
    let proof = fake.auth.session.expect("session proof");
    assert_eq!(proof.session, session);
    assert!(proof.proof.verify(&secret, &fake.nonce));
}

#[cfg(unix)]
#[tokio::test]
async fn session_only_rejection_explains_credential_mode() {
    let options = ConnectOptions {
        session_credential: Some(fleet_core::session_credential::SessionCredential::new(
            SessionId::new(),
            [0x3c; fleet_core::session_credential::SESSION_SECRET_LEN],
        )),
        ..ConnectOptions::default()
    };
    let (client, fake) = connect_session_only(Script::default(), options).await;
    let error = client.expect_err("old daemon must reject the session-only proof");
    assert!(matches!(
        &error,
        ClientError::SessionCredentialOnlyRejected(GoodbyeReason::Unauthorized)
    ));
    assert!(error.to_string().contains("only a session credential"));
    assert!(fake.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn connect_or_spawn_does_not_spawn_when_session_home_matches() {
    session_home_spawn_policy("same").await;
}

#[tokio::test]
async fn connect_or_spawn_compares_raw_home_paths_when_they_do_not_exist() {
    session_home_spawn_policy("same-raw").await;
}

#[tokio::test]
async fn connect_or_spawn_reaches_spawn_path_for_another_home_with_a_credential() {
    session_home_spawn_policy("other").await;
}

#[tokio::test]
async fn connect_or_spawn_never_spawns_for_a_credential_without_a_chain() {
    session_home_spawn_policy("no-chain").await;
}

#[tokio::test]
async fn connect_or_spawn_never_spawns_under_an_unknown_chain_even_without_a_credential() {
    session_home_spawn_policy("unknown-chain").await;
}

async fn session_home_spawn_policy(mode: &str) {
    let directory = tempfile::tempdir().unwrap();
    let session_home = directory.path().join("session-home");
    let target_home = match mode {
        #[cfg(unix)]
        "same" => {
            let alias = directory.path().join("session-home-alias");
            std::fs::create_dir_all(&session_home).unwrap();
            std::os::unix::fs::symlink(&session_home, &alias).unwrap();
            alias
        }
        "same-raw" => session_home.clone(),
        _ => {
            let other = directory.path().join("target-home");
            std::fs::create_dir_all(&session_home).unwrap();
            #[cfg(windows)]
            fleet_core::win_ipc_acl::ensure_private_dir(&other).unwrap();
            #[cfg(not(windows))]
            std::fs::create_dir_all(&other).unwrap();
            other
        }
    };
    let paths = crate::Paths::new(target_home);
    let options = ConnectOptions {
        // An ACP agent holds no credential: an unknown chain must still stop it.
        session_credential: (mode != "unknown-chain").then(|| {
            fleet_core::session_credential::SessionCredential::new(
                SessionId::new(),
                [0x3c; fleet_core::session_credential::SESSION_SECRET_LEN],
            )
        }),
        session_homes: if matches!(mode, "no-chain" | "unknown-chain") {
            Vec::new()
        } else {
            vec![session_home]
        },
        session_homes_unknown: mode == "unknown-chain",
        ..ConnectOptions::default()
    };
    let spawn = crate::SpawnOptions::with_bin(paths.home.join("missing-fleetd"));
    let error = Client::connect_or_spawn_with(&paths, &options, &spawn)
        .await
        .expect_err("the nonexistent daemon must not connect");
    if mode == "other" {
        assert!(
            matches!(error, ClientError::Spawn(crate::SpawnError::Launch { .. })),
            "{error:?}"
        );
    } else {
        assert!(
            matches!(error, ClientError::NotRunningForSessionHome(_)),
            "{error:?}"
        );
        assert!(error.is_not_running(), "{error:?}");
        assert!(error.to_string().contains("the person must start fleet"));
        assert!(error.to_string().contains("agents must not start"));
    }
}

#[tokio::test]
async fn json_codec_can_be_selected() {
    let options = ConnectOptions::default().codec(Codec::Json);
    let (client, mut fake) = pair_with(Script::default(), options).await;
    let ping = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn wrong_token_is_rejected_as_unauthorized() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let script = Script {
        token: b"not-the-token".to_vec(),
        reject_auth: true,
        ..Script::default()
    };
    let server = tokio::spawn(async move { Fake::accept(b, &script).await.err() });
    let error = Client::handshake_over(a, b"not-the-token", &ConnectOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ClientError::Rejected(GoodbyeReason::Unauthorized)),
        "{error:?}"
    );
    assert_eq!(server.await.unwrap(), Some(()));
}

#[tokio::test(start_paused = true)]
async fn silent_daemon_times_out_the_handshake() {
    let (a, _b) = tokio::io::duplex(1024);
    let options = ConnectOptions::default().handshake_timeout(Duration::from_secs(2));
    let error = Client::handshake_over(a, TOKEN, &options)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Timeout {
                method: "handshake",
                ..
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn out_of_order_responses_reach_the_right_callers() {
    let (client, mut fake) = pair().await;
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let projects = tokio::spawn({
        let c = client.clone();
        async move { c.list_projects(PageRequest::default()).await }
    });
    let missing = tokio::spawn({
        let c = client.clone();
        async move { c.get_session(SessionId::new()).await }
    });

    // All three are in flight on one connection at once.
    let mut requests = vec![
        fake.request().await,
        fake.request().await,
        fake.request().await,
    ];
    // Answer in reverse arrival order.
    requests.reverse();
    for request in requests {
        match request.body {
            RequestBody::Ping => fake.respond(request.id, ResponseBody::Pong).await,
            RequestBody::ListProjects { .. } => {
                fake.respond(request.id, ResponseBody::Projects(Page::default()))
                    .await;
            }
            RequestBody::GetSession { .. } => {
                fake.fail(request.id, ProtoError::not_found("no such session"))
                    .await;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    ping.await.unwrap().unwrap();
    assert_eq!(projects.await.unwrap().unwrap().items.len(), 0);
    let error = missing.await.unwrap().unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::NotFound));
    assert!(error.is_not_found());
}

#[tokio::test]
async fn wrong_response_variant_is_an_unexpected_response_error() {
    let (client, mut fake) = pair().await;
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.daemon_status().await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    let error = ping.await.unwrap().unwrap_err();
    assert!(
        matches!(&error, ClientError::UnexpectedResponse { method: "daemon_status", got } if got == "Pong"),
        "{error:?}"
    );
}

#[tokio::test]
async fn goodbye_fails_pending_and_later_requests() {
    let (client, mut fake) = pair().await;
    let pending = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let _ = fake.request().await;
    fake.send(ServerMessage::Goodbye {
        reason: GoodbyeReason::Shutdown,
    })
    .await;

    let error = pending.await.unwrap().unwrap_err();
    assert!(
        matches!(
            &error,
            ClientError::Disconnected(DisconnectReason::Goodbye(GoodbyeReason::Shutdown))
        ),
        "{error:?}"
    );
    assert_eq!(
        client.closed().await,
        DisconnectReason::Goodbye(GoodbyeReason::Shutdown)
    );
    assert!(!client.is_connected());
    // New requests fail fast, with the same reason.
    let error = client.ping().await.unwrap_err();
    assert!(error.is_disconnected(), "{error:?}");
}

#[tokio::test]
async fn eof_fails_pending_requests() {
    let (client, mut fake) = pair().await;
    let pending = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let _ = fake.request().await;
    drop(fake);
    let error = pending.await.unwrap().unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Disconnected(DisconnectReason::Eof | DisconnectReason::Io(_))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn methods_missing_from_the_manifest_are_unsupported_and_never_sent() {
    let script = Script::default()
        .without_method("interrupt")
        .without_method("dismiss_plan");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let request = fleet_core::RequestId::new();
    let result = client.dismiss_plan(SessionId::new(), request).await;
    assert!(matches!(
        result,
        Err(ClientError::Unsupported {
            method: "dismiss_plan"
        })
    ));
    let error = client.interrupt(SessionId::new()).await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "interrupt"
            }
        ),
        "{error:?}"
    );
    // The next thing the daemon sees is the ping, not an interrupt.
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn endpoint_switch_sends_explicit_choices_and_requires_the_feature() {
    let (client, mut fake) = pair().await;
    for endpoint in [None, Some(fleet_core::EndpointId::new())] {
        let id = SessionId::new();
        let call = tokio::spawn({
            let client = client.clone();
            async move { client.update_session_endpoint(id, endpoint).await }
        });
        let request = fake.request().await;
        assert_eq!(
            request.body,
            RequestBody::UpdateSessionEndpoint { id, endpoint }
        );
        fake.fail(request.id, ProtoError::not_found("unknown session"))
            .await;
        assert!(call.await.unwrap().unwrap_err().is_not_found());
    }
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|f| f != fleet_protocol::handshake::feature::SESSION_ENDPOINT);
    let (old, mut fake) = pair_with(script, ConnectOptions::default()).await;
    assert!(matches!(
        old.update_session_endpoint(SessionId::new(), None).await,
        Err(ClientError::Unsupported {
            method: "update_session_endpoint"
        })
    ));
    let ping = tokio::spawn(async move { old.ping().await });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn interrupted_causes_require_the_feature_and_are_sent_when_supported() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::SESSIONS_USAGE_LIMITED);
    let (old, mut fake) = pair_with(script, ConnectOptions::default()).await;
    assert!(matches!(
        old.list_sessions(
            SessionFilter {
                interrupted: true,
                interrupted_cause: Some(InterruptionCause::UsageLimit),
                ..SessionFilter::default()
            },
            PageRequest::default(),
        )
        .await,
        Err(ClientError::Unsupported {
            method: "sessions.usage_limited"
        })
    ));
    assert!(matches!(
        old.resume_interrupted(None, true, Some(InterruptionCause::UsageLimit))
            .await,
        Err(ClientError::Unsupported {
            method: "sessions.usage_limited"
        })
    ));
    assert!(matches!(
        old.dismiss_interrupted(None, Some(InterruptionCause::UsageLimit))
            .await,
        Err(ClientError::Unsupported {
            method: "sessions.usage_limited"
        })
    ));
    let ping = tokio::spawn(async move { old.ping().await });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();

    let (client, mut fake) = pair().await;
    assert!(
        client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSIONS_USAGE_LIMITED)
    );
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .resume_interrupted(None, true, Some(InterruptionCause::UsageLimit))
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::ResumeInterrupted {
            sessions: Vec::new(),
            all: true,
            continue_turns: true,
            cause: Some(InterruptionCause::UsageLimit),
        }
    );
    fake.fail(request.id, ProtoError::not_found("unknown session"))
        .await;
    assert!(call.await.unwrap().unwrap_err().is_not_found());
}

#[tokio::test(start_paused = true)]
async fn request_timeout_is_local_and_the_connection_survives() {
    let (client, mut fake) = pair().await;
    let impatient = client.with_timeout(Some(Duration::from_millis(50)));
    let error = impatient.ping().await.unwrap_err();
    assert!(
        matches!(error, ClientError::Timeout { method: "ping", .. }),
        "{error:?}"
    );
    assert!(error.is_transient());
    // The late answer to the abandoned request is ignored...
    let abandoned = fake.request().await;
    fake.respond(abandoned.id, ResponseBody::Pong).await;
    // ...and the connection still works.
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

/// The connection stays open and the process (this test's own) lives on.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn shutdown_and_wait_takes_its_timeout_once() {
    let script = Script {
        daemon_pid: Some(std::process::id()),
        ..Script::default()
    };
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let (timeout, started) = (Duration::from_secs(10), tokio::time::Instant::now());
    let (stopped, ()) = tokio::join!(client.shutdown_and_wait(timeout), async {
        let request = fake.request().await;
        fake.respond(request.id, ResponseBody::Ok).await;
    });
    assert!(matches!(stopped, Err(ClientError::Timeout { .. })));
    assert!(started.elapsed() < timeout * 2);
}

#[tokio::test(start_paused = true)]
async fn idle_connection_renews_its_lease() {
    let (_client, mut fake) = pair().await;
    // No timeout here: virtual time must run past the 15 s lease interval.
    let message = fake.io.next().await.unwrap().unwrap().unwrap();
    assert_eq!(message, ClientMessage::LeaseRenew);
}

#[tokio::test]
async fn dropping_the_last_handle_says_goodbye() {
    let (client, mut fake) = pair().await;
    drop(client);
    fake.closed().await;
}

#[tokio::test]
async fn subscriptions_are_demultiplexed_and_track_cursors() {
    let (client, mut fake) = pair().await;
    let (first, ()) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        async {
            fake.accept_subscribe(7, 10).await;
        }
    );
    let mut first = first.unwrap();
    let (second, ()) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), Some(cursor(3))),
        async {
            let body = fake.accept_subscribe(9, 20).await;
            assert!(matches!(
                body,
                RequestBody::Subscribe { after: Some(c), .. } if c == cursor(3)
            ));
        }
    );
    let mut second = second.unwrap();
    assert_eq!(first.id(), SubscriptionId(7));
    assert_eq!(first.last_cursor(), cursor(10));
    // `after` is where a resumed subscription starts, not the head.
    assert_eq!(second.last_cursor(), cursor(3));

    for (sub, seq) in [(7, 11), (9, 21), (7, 12), (9, 22)] {
        fake.send(event(sub, seq)).await;
    }
    let mut seen_first = Vec::new();
    for _ in 0..2 {
        let Some(SubscriptionItem::Event(e)) = first.next().await else {
            panic!("expected an event");
        };
        seen_first.push(e.cursor.seq);
    }
    let mut seen_second = Vec::new();
    for _ in 0..2 {
        let Some(SubscriptionItem::Event(e)) = second.next().await else {
            panic!("expected an event");
        };
        seen_second.push(e.cursor.seq);
    }
    assert_eq!(seen_first, [11, 12]);
    assert_eq!(seen_second, [21, 22]);
    assert_eq!(first.last_cursor(), cursor(12));
    assert_eq!(second.last_cursor(), cursor(22));
}

#[tokio::test]
async fn daemon_snapshot_notices_surface_and_move_the_cursor() {
    let (client, mut fake) = pair().await;
    let (sub, ()) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), Some(cursor(1))),
        async {
            fake.accept_subscribe(3, 50).await;
            // The daemon could not honour the cursor: notice first, live after.
            fake.send(snapshot(3, 50, SnapshotReason::EpochChanged))
                .await;
            fake.send(event(3, 51)).await;
        }
    );
    let mut sub = sub.unwrap();
    assert!(matches!(
        sub.next().await,
        Some(SubscriptionItem::SnapshotRequired(
            SnapshotReason::EpochChanged
        ))
    ));
    assert_eq!(sub.last_cursor(), cursor(50));
    assert!(matches!(sub.next().await, Some(SubscriptionItem::Event(_))));
    assert_eq!(sub.last_cursor(), cursor(51));
}

#[tokio::test]
async fn lagged_notice_ends_the_subscription() {
    let (client, mut fake) = pair().await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(3, 1)
    );
    let mut sub = sub.unwrap();
    fake.send(event(3, 2)).await;
    fake.send(snapshot(3, 2, SnapshotReason::Lagged)).await;
    fake.send(event(3, 3)).await; // after the end: must not be delivered
    assert!(matches!(sub.next().await, Some(SubscriptionItem::Event(_))));
    assert!(matches!(
        sub.next().await,
        Some(SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged))
    ));
    assert!(sub.next().await.is_none());
    // The client told the daemon to drop it.
    let request = fake.request().await;
    assert!(matches!(request.body, RequestBody::Unsubscribe { sub } if sub == SubscriptionId(3)));
}

#[tokio::test]
async fn undecodable_event_becomes_snapshot_required_not_a_dead_connection() {
    let (client, mut fake) = pair().await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(3, 1)
    );
    let mut sub = sub.unwrap();

    // A well-framed event from "a newer daemon": unknown body type.
    let newer = serde_json::json!({
        "type": "event",
        "data": {
            "sub": 3,
            "cursor": { "epoch": 1, "seq": 2 },
            "body": { "type": "from_the_future", "data": {} }
        }
    });
    let frame = Frame::encode_message(Codec::Json, &newer).unwrap();
    let mut wire = bytes::BytesMut::new();
    FrameCodec::new().encode(frame, &mut wire).unwrap();
    fake.io.get_mut().write_all(&wire).await.unwrap();
    fake.send(event(3, 3)).await;

    assert!(matches!(
        sub.next().await,
        Some(SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged))
    ));
    // The subscription and the connection carry on.
    assert!(matches!(sub.next().await, Some(SubscriptionItem::Event(_))));
    assert!(client.is_connected());
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn undecodable_response_fails_only_that_request() {
    let (client, mut fake) = pair().await;
    let status = tokio::spawn({
        let c = client.clone();
        async move { c.daemon_status().await }
    });
    let request = fake.request().await;
    let newer = serde_json::json!({
        "type": "response",
        "data": { "id": request.id, "result": { "ok": { "type": "from_the_future" } } }
    });
    let frame = Frame::encode_message(Codec::Json, &newer).unwrap();
    let mut wire = bytes::BytesMut::new();
    FrameCodec::new().encode(frame, &mut wire).unwrap();
    fake.io.get_mut().write_all(&wire).await.unwrap();
    let error = status.await.unwrap().unwrap_err();
    assert!(matches!(error, ClientError::Protocol(_)), "{error:?}");
    assert!(client.is_connected());
}

#[tokio::test]
async fn dropping_a_subscription_unsubscribes() {
    let (client, mut fake) = pair().await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(5, 1)
    );
    drop(sub.unwrap());
    let request = fake.request().await;
    assert!(matches!(request.body, RequestBody::Unsubscribe { sub } if sub == SubscriptionId(5)));
    fake.respond(request.id, ResponseBody::Ok).await;
    assert!(client.is_connected());
}

#[tokio::test]
async fn explicit_unsubscribe_waits_for_the_daemon() {
    let (client, mut fake) = pair().await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(5, 1)
    );
    let unsubscribe = tokio::spawn(sub.unwrap().unsubscribe());
    let request = fake.request().await;
    assert!(matches!(request.body, RequestBody::Unsubscribe { sub } if sub == SubscriptionId(5)));
    fake.respond(request.id, ResponseBody::Ok).await;
    unsubscribe.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_slow_subscriber_is_cut_off_with_lagged_instead_of_buffering() {
    let options = ConnectOptions::default().subscription_queue(4);
    let (client, mut fake) = pair_with(Script::default(), options).await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(5, 0)
    );
    let mut sub = sub.unwrap();
    for seq in 1..=30 {
        fake.send(event(5, seq)).await;
    }
    // A ping round trip proves the reader has processed everything before it.
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    // The daemon sees the unsubscribe the reader queued, and the ping.
    let mut saw_unsubscribe = false;
    let ping_request = loop {
        let request = fake.request().await;
        match request.body {
            RequestBody::Unsubscribe { .. } => saw_unsubscribe = true,
            RequestBody::Ping => break request,
            other => panic!("unexpected {other:?}"),
        }
    };
    fake.respond(ping_request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
    assert!(saw_unsubscribe);

    let mut events = 0;
    loop {
        match sub.next().await {
            Some(SubscriptionItem::Event(_)) => events += 1,
            Some(SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged)) => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(events, 4, "exactly the queue's worth was kept");
    assert!(sub.next().await.is_none());
    // The connection itself is fine.
    assert!(client.is_connected());
}

#[tokio::test]
async fn deltas_yield_to_durable_events_when_the_queue_fills() {
    use fleet_core::event::Delta;
    use fleet_core::{ItemId, SessionId};
    use fleet_protocol::{DeltaBatch, DeltaEntry};

    let options = ConnectOptions::default().subscription_queue(8);
    let (client, mut fake) = pair_with(Script::default(), options).await;
    let (sub, _) = tokio::join!(
        client.subscribe(SubscriptionFilter::default(), None),
        fake.accept_subscribe(5, 0)
    );
    let mut sub = sub.unwrap();
    let batch = || {
        ServerMessage::Deltas(DeltaBatch {
            sub: SubscriptionId(5),
            after: cursor(0),
            items: vec![DeltaEntry {
                session: SessionId::new(),
                project: None,
                item: ItemId::new(),
                delta: Delta::Text { text: "x".into() },
            }],
        })
    };
    for _ in 0..100 {
        fake.send(batch()).await;
    }
    for seq in 1..=4 {
        fake.send(event(5, seq)).await;
    }
    let ping = tokio::spawn({
        let c = client.clone();
        async move { c.ping().await }
    });
    let request = fake.request().await;
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();

    // Deltas never evicted durable events: all four arrive, no Lagged.
    let mut events = 0;
    let mut deltas = 0;
    while events < 4 {
        match sub.next().await {
            Some(SubscriptionItem::Event(_)) => events += 1,
            Some(SubscriptionItem::Deltas(_)) => deltas += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(deltas <= 4, "deltas stop at half the queue ({deltas})");
    assert!(sub.dropped_deltas() >= 90);
}

/// The daemon refuses relative paths (its working directory is not ours), so
/// the client resolves them against its own before sending.
#[tokio::test]
async fn path_arguments_are_made_absolute_before_they_are_sent() {
    let (client, mut fake) = pair().await;
    let project = fleet_core::ProjectId::new();
    let cwd = std::env::current_dir().unwrap();

    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .update_project(project, Some("some/repo".into()), None)
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::UpdateProject {
            source: None,
            allow_unrelated_history: false,
            id: project,
            local_repo: Some(cwd.join("some/repo")),
            reuse: None,
        }
    );
    fake.fail(
        request.id,
        ProtoError::new(ErrorCode::InvalidRequest, "not a repository"),
    )
    .await;
    assert!(call.await.unwrap().is_err());

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.attach_worktree(project, "../wt", None).await }
    });
    let request = fake.request().await;
    let RequestBody::AttachWorktree { path, .. } = &request.body else {
        panic!("{:?}", request.body)
    };
    assert!(path.is_absolute(), "{}", path.display());
    assert_eq!(path, &std::path::absolute("../wt").unwrap());
    fake.fail(
        request.id,
        ProtoError::new(ErrorCode::NotFound, "no such path"),
    )
    .await;
    assert!(call.await.unwrap().is_err());

    // Already absolute paths pass through untouched.
    let absolute = cwd.join("keep");
    let call = tokio::spawn({
        let client = client.clone();
        let absolute = absolute.clone();
        async move { client.update_project(project, Some(absolute), None).await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::UpdateProject {
            source: None,
            allow_unrelated_history: false,
            id: project,
            local_repo: Some(absolute),
            reuse: None,
        }
    );
    fake.respond(request.id, ResponseBody::Pong).await;
    let _ = call.await.unwrap();
}

fn attached_entry(path: &std::path::Path) -> fleet_protocol::WorktreeEntry {
    use fleet_core::model::{Worktree, WorktreeOrigin, WorktreeState};
    fleet_protocol::WorktreeEntry {
        worktree: Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: fleet_core::WorktreeId::new(),
            project_id: fleet_core::ProjectId::new(),
            slug: fleet_core::Slug::generate(),
            branch: "feature".into(),
            base_ref: "main".into(),
            path: path.to_owned(),
            state: WorktreeState::Ready,
            created_at: fleet_core::Timestamp(0),
            origin: WorktreeOrigin::Attached,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        },
        status: None,
        pull_request: None,
        diff_provenance: None,
    }
}

#[tokio::test]
async fn a_worktree_label_is_sent_as_the_change_asked_for_and_gated_on_the_manifest() {
    let (client, mut fake) = pair().await;
    let entry = attached_entry(std::path::Path::new("/work/wt"));
    let id = entry.worktree.id;
    for change in [
        Change::Set("Fix login".to_owned()),
        Change::Reset,
        Change::Keep,
    ] {
        let call = tokio::spawn({
            let client = client.clone();
            let change = change.clone();
            async move { client.update_worktree(id, change).await }
        });
        let request = fake.request().await;
        assert_eq!(
            request.body,
            RequestBody::UpdateWorktree {
                id,
                label: change,
                pinned: None,
            }
        );
        fake.respond(request.id, ResponseBody::Worktree(entry.clone()))
            .await;
        assert_eq!(call.await.unwrap().unwrap(), entry);
    }

    // A daemon from before the method is never sent it.
    let script = Script::default().without_method("update_worktree");
    let (old, _fake) = pair_with(script, ConnectOptions::default()).await;
    let error = old.update_worktree(id, Change::Reset).await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "update_worktree"
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn move_methods_send_exact_requests_and_are_gated_on_the_manifest() {
    use fleet_core::order::Place;

    let (client, mut fake) = pair().await;
    let project = fleet_core::ProjectId::new();
    let project_anchor = fleet_core::ProjectId::new();
    let move_project = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .move_project(project, project_anchor, Place::Before)
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::MoveProject {
            project,
            anchor: project_anchor,
            place: Place::Before,
        }
    );
    fake.respond(request.id, ResponseBody::Ok).await;
    move_project.await.unwrap().unwrap();

    let worktree = fleet_core::WorktreeId::new();
    let worktree_anchor = fleet_core::WorktreeId::new();
    let move_worktree = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .move_worktree(worktree, worktree_anchor, Place::After)
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::MoveWorktree {
            worktree,
            anchor: worktree_anchor,
            place: Place::After,
        }
    );
    fake.respond(request.id, ResponseBody::Ok).await;
    move_worktree.await.unwrap().unwrap();

    let session = SessionId::new();
    let session_anchor = SessionId::new();
    let move_session = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .move_session(session, session_anchor, Place::Before)
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::MoveSession {
            session,
            anchor: session_anchor,
            place: Place::Before,
        }
    );
    fake.respond(request.id, ResponseBody::Ok).await;
    move_session.await.unwrap().unwrap();

    let (old, _fake) = pair_with(
        Script::default().without_method("move_project"),
        ConnectOptions::default(),
    )
    .await;
    let error = old
        .move_project(project, project_anchor, Place::Before)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "move_project"
            }
        ),
        "{error:?}"
    );

    let (old, _fake) = pair_with(
        Script::default().without_method("move_worktree"),
        ConnectOptions::default(),
    )
    .await;
    let error = old
        .move_worktree(worktree, worktree_anchor, Place::After)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "move_worktree"
            }
        ),
        "{error:?}"
    );

    let (old, _fake) = pair_with(
        Script::default().without_method("move_session"),
        ConnectOptions::default(),
    )
    .await;
    let error = old
        .move_session(session, session_anchor, Place::Before)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "move_session"
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn claude_setting_sources_are_read_set_and_reset_and_gated_on_the_manifest() {
    use fleet_core::setting_sources::SettingSources;
    use fleet_protocol::{ClaudeSettingSources, SettingSourcesOrigin};

    let (client, mut fake) = pair().await;
    let answer = ClaudeSettingSources {
        sources: "project".parse().unwrap(),
        origin: SettingSourcesOrigin::Stored,
        config: None,
    };
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.claude_setting_sources().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::GetClaudeSettingSources);
    fake.respond(request.id, ResponseBody::ClaudeSettingSources(answer))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), answer);

    for sources in [Some(SettingSources::NONE), None] {
        let call = tokio::spawn({
            let client = client.clone();
            async move { client.set_claude_setting_sources(sources).await }
        });
        let request = fake.request().await;
        assert_eq!(
            request.body,
            RequestBody::SetClaudeSettingSources { sources }
        );
        fake.respond(request.id, ResponseBody::ClaudeSettingSources(answer))
            .await;
        assert_eq!(call.await.unwrap().unwrap(), answer);
    }

    // A daemon from before the methods is never sent them.
    let script = Script::default()
        .without_method("get_claude_setting_sources")
        .without_method("set_claude_setting_sources");
    let (old, _fake) = pair_with(script, ConnectOptions::default()).await;
    let error = old.set_claude_setting_sources(None).await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "set_claude_setting_sources"
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn limits_are_read_and_changed_with_checked_values_and_gated_on_the_manifest() {
    use fleet_core::limits::{LimitKey, LimitSetting};
    use fleet_protocol::{LimitChange, LimitsInfo};

    let (client, mut fake) = pair().await;
    let answer = LimitsInfo::default();
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.limits().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::GetLimits);
    fake.respond(request.id, ResponseBody::Limits(answer.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), answer);

    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .set_limits([
                    LimitSetting::Set(LimitKey::MaxTreeConcurrency, 128),
                    LimitSetting::Reset(LimitKey::NoticeQuiet),
                ])
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::SetLimits {
            changes: vec![
                LimitChange {
                    key: "max_tree_concurrency".into(),
                    value: Some(128),
                },
                LimitChange {
                    key: "notice_quiet".into(),
                    value: None,
                },
            ],
        }
    );
    fake.respond(request.id, ResponseBody::Limits(answer.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), answer);

    // A daemon from before the methods is never sent them.
    let script = Script::default()
        .without_method("get_limits")
        .without_method("set_limits");
    let (old, _fake) = pair_with(script, ConnectOptions::default()).await;
    let error = old.limits().await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "get_limits"
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn the_account_proxy_is_read_set_tested_and_removed_and_gated_on_the_manifest() {
    use fleet_core::endpoint::SecretRef;
    use fleet_protocol::{AccountProxyResult, ProxyCheck};

    let (client, mut fake) = pair().await;
    let check = ProxyCheck {
        ok: true,
        failure: None,
        status: Some(200),
        version: Some("6.1.0".into()),
        models: Vec::new(),
        checked_at: fleet_core::Timestamp(1),
        elapsed_ms: 5,
        message: None,
    };
    let result = AccountProxyResult { check, proxy: None };

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.get_account_proxy().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::GetAccountProxy);
    fake.respond(request.id, ResponseBody::AccountProxy(None))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), None);

    let key = SecretRef("env:CPA_KEY".into());
    let call = tokio::spawn({
        let client = client.clone();
        let key = key.clone();
        async move {
            client
                .set_account_proxy("http://127.0.0.1:8317", Some(key))
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::SetAccountProxy {
            url: "http://127.0.0.1:8317".into(),
            key: Some(key),
        }
    );
    fake.respond(request.id, ResponseBody::AccountProxyResult(result.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), result);

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.test_account_proxy().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::TestAccountProxy);
    fake.respond(request.id, ResponseBody::AccountProxyResult(result.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), result);

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.remove_account_proxy().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::RemoveAccountProxy);
    fake.respond(request.id, ResponseBody::Ok).await;
    call.await.unwrap().unwrap();

    // A daemon from before the methods is never sent them.
    let script = Script::default().without_method("get_account_proxy");
    let (old, _fake) = pair_with(script, ConnectOptions::default()).await;
    let error = old.get_account_proxy().await.unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "get_account_proxy"
            }
        ),
        "{error:?}"
    );
}

fn abs_work(name: &str) -> std::path::PathBuf {
    let root = if cfg!(windows) { r"C:\work\" } else { "/work/" };
    std::path::PathBuf::from(format!("{root}{name}"))
}

/// More paths than one request may carry are sent as several, in order, and
/// the results come back as one list in the order asked.
#[tokio::test]
async fn bulk_attach_is_split_into_bounded_requests() {
    use fleet_protocol::MAX_ATTACH_PATHS;
    use fleet_protocol::response::{AttachOutcome, AttachResult};

    let (client, mut fake) = pair().await;
    let project = fleet_core::ProjectId::new();
    let total = MAX_ATTACH_PATHS * 2 + 3;
    let paths: Vec<std::path::PathBuf> = (0..total).map(|i| abs_work(&format!("wt{i}"))).collect();
    let call = tokio::spawn({
        let client = client.clone();
        let paths = paths.clone();
        async move { client.attach_worktrees(project, paths).await }
    });
    let mut sizes = Vec::new();
    for _ in 0..3 {
        let request = fake.request().await;
        let RequestBody::AttachWorktrees {
            project: asked,
            paths: chunk,
        } = request.body
        else {
            panic!("{:?}", request.body)
        };
        assert_eq!(asked, project);
        sizes.push(chunk.len());
        // Refuse every second path of the chunk, accept the others.
        let results = chunk
            .into_iter()
            .enumerate()
            .map(|(i, path)| AttachResult {
                outcome: if i % 2 == 0 {
                    AttachOutcome::Attached(attached_entry(&path))
                } else {
                    AttachOutcome::Failed(ProtoError::new(ErrorCode::InvalidRequest, "no"))
                },
                path,
            })
            .collect();
        fake.respond(request.id, ResponseBody::WorktreesAttached(results))
            .await;
    }
    assert_eq!(sizes, [MAX_ATTACH_PATHS, MAX_ATTACH_PATHS, 3]);
    let results = call.await.unwrap().unwrap();
    assert_eq!(results.len(), total);
    assert_eq!(
        results.iter().map(|r| r.path.clone()).collect::<Vec<_>>(),
        paths,
        "results are in request order"
    );
    assert!(results[0].outcome.entry().is_some());
    assert!(results[1].outcome.entry().is_none());
}

/// A daemon from before bulk attach lacks the method: the client attaches
/// path by path and reports each outcome the same way.
#[tokio::test]
async fn bulk_attach_falls_back_to_one_request_per_path_on_an_older_daemon() {
    use fleet_protocol::AttachOutcome as Outcome;

    let script = Script::default().without_method("attach_worktrees");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let project = fleet_core::ProjectId::new();
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .attach_worktrees(
                    project,
                    [
                        abs_work("already"),
                        abs_work("ok"),
                        abs_work("bad"),
                        // Named twice: settled once.
                        abs_work("ok"),
                    ],
                )
                .await
        }
    });
    // An older daemon cannot say what was already tracked: the client looks.
    let request = fake.request().await;
    let RequestBody::ListWorktrees {
        project: listed, ..
    } = &request.body
    else {
        panic!("{:?}", request.body)
    };
    assert_eq!(*listed, Some(project));
    fake.respond(
        request.id,
        ResponseBody::Worktrees(Page::last(vec![attached_entry(&abs_work("already"))])),
    )
    .await;
    for expected in ["already", "ok", "bad"] {
        let ep = abs_work(expected);
        let request = fake.request().await;
        let RequestBody::AttachWorktree { path, .. } = &request.body else {
            panic!("{:?}", request.body)
        };
        assert_eq!(path, &ep);
        if expected == "bad" {
            fake.fail(
                request.id,
                ProtoError::new(ErrorCode::InvalidRequest, "not a worktree"),
            )
            .await;
        } else {
            fake.respond(request.id, ResponseBody::Worktree(attached_entry(&ep)))
                .await;
        }
    }
    let results = call.await.unwrap().unwrap();
    assert!(matches!(results[0].outcome, Outcome::AlreadyAttached(_)));
    assert!(matches!(results[1].outcome, Outcome::Attached(_)));
    match &results[2].outcome {
        Outcome::Failed(e) => assert_eq!(e.code, ErrorCode::InvalidRequest),
        other => panic!("{other:?}"),
    }
    assert!(
        matches!(results[3].outcome, Outcome::AlreadyAttached(_)),
        "the second mention of a path is already attached, and sends no request"
    );
    assert_eq!(results.len(), 4);
}

/// `add_project` still reads an older daemon's `ProjectAdded` answer.
#[tokio::test]
async fn add_project_accepts_the_plain_and_the_legacy_answer() {
    let (client, mut fake) = pair().await;
    for legacy in [false, true] {
        let call = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .add_project(crate::AddProject::local("/work/repo"))
                    .await
            }
        });
        let request = fake.request().await;
        assert!(matches!(request.body, RequestBody::AddProject { .. }));
        let project = fleet_core::model::Project {
            rank: None,
            id: fleet_core::ProjectId::new(),
            slug: fleet_core::Slug::generate(),
            name: "repo".into(),
            source: fleet_core::model::ProjectSource::Local {
                path: "/work/repo".into(),
            },
            mirror_path: "/fleet/repos/repo.git".into(),
            default_branch: "main".into(),
            local_repo: Some("/work/repo".into()),
            state: fleet_core::model::ProjectState::Ready,
            created_at: fleet_core::Timestamp(0),
            reuse: fleet_core::model::WorktreeReuse::default(),
        };
        let body = if legacy {
            ResponseBody::ProjectAdded(fleet_protocol::ProjectAdded {
                project: project.clone(),
                candidates: Vec::new(),
            })
        } else {
            ResponseBody::Project(project.clone())
        };
        fake.respond(request.id, body).await;
        assert_eq!(call.await.unwrap().unwrap(), project);
    }
}

// ---- plugin management -----------------------------------------------------------

fn plugin(name: &str, root: &str) -> fleet_core::plugins::PluginEntry {
    fleet_core::plugins::PluginEntry {
        builtin: false,
        name: name.into(),
        version: None,
        description: None,
        source: fleet_core::plugins::PluginSource::Path {
            path: format!("/src/{name}").into(),
            root: None,
        },
        root: root.repeat(64),
        layouts: vec![fleet_core::plugins::PluginLayoutKind::Claude],
        agy_layout: false,
        inventory: fleet_core::plugins::PluginInventory::default(),
        warnings: Vec::new(),
        added_at: fleet_core::Timestamp(0),
    }
}

fn market() -> fleet_core::plugins::PluginSource {
    fleet_core::plugins::PluginSource::Path {
        path: "/src/market".into(),
        root: None,
    }
}

#[tokio::test]
async fn a_marketplace_choice_is_only_sent_to_a_daemon_that_honours_it() {
    // A daemon from before `preview_marketplace` ignores `only` and would add
    // everything: the client refuses to send a choice to it.
    let script = Script::default().without_method("preview_marketplace");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let error = client
        .add_marketplace_only(market(), vec!["ud-perf".into()])
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Unsupported {
                method: "preview_marketplace"
            }
        ),
        "{error:?}"
    );
    // No choice, no problem: the plain request still goes out, unfiltered.
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.add_marketplace_only(market(), Vec::new()).await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::AddMarketplace {
            source: market(),
            only: Vec::new()
        }
    );
    fake.respond(request.id, ResponseBody::Plugins(vec![plugin("a", "a")]))
        .await;
    assert_eq!(call.await.unwrap().unwrap().len(), 1);

    // A current daemon gets the choice.
    let (client, mut fake) = pair().await;
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .add_marketplace_only(market(), vec!["ud-perf".into()])
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::AddMarketplace {
            source: market(),
            only: vec!["ud-perf".into()]
        }
    );
    fake.respond(request.id, ResponseBody::Plugins(Vec::new()))
        .await;
    call.await.unwrap().unwrap();
}

#[tokio::test]
async fn updating_a_plugin_asks_the_daemon_or_adds_its_recorded_source_again() {
    // A current daemon does it in one request.
    let (client, mut fake) = pair().await;
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.update_plugin("a").await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::UpdatePlugin { name: "a".into() });
    fake.respond(
        request.id,
        ResponseBody::PluginUpdated(fleet_core::plugins::PluginUpdate {
            plugin: plugin("a", "b"),
            changed: true,
        }),
    )
    .await;
    assert!(call.await.unwrap().unwrap().changed);

    // An older one: look the plugin up, add its source again, compare roots.
    let script = Script::default().without_method("update_plugin");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    for (new_root, changed) in [("a", false), ("b", true)] {
        let call = tokio::spawn({
            let client = client.clone();
            async move { client.update_plugin("a").await }
        });
        let request = fake.request().await;
        assert_eq!(request.body, RequestBody::ListPlugins);
        fake.respond(request.id, ResponseBody::Plugins(vec![plugin("a", "a")]))
            .await;
        let request = fake.request().await;
        assert_eq!(
            request.body,
            RequestBody::AddPlugin {
                source: plugin("a", "a").source
            }
        );
        fake.respond(request.id, ResponseBody::Plugin(plugin("a", new_root)))
            .await;
        let update = call.await.unwrap().unwrap();
        assert_eq!(update.changed, changed);
        assert_eq!(update.plugin.root, new_root.repeat(64));
    }
    // An unknown plugin is the daemon's kind of error, without an add.
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.update_plugin("ghost").await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::ListPlugins);
    fake.respond(request.id, ResponseBody::Plugins(Vec::new()))
        .await;
    let error = call.await.unwrap().unwrap_err();
    assert!(
        matches!(&error, ClientError::Daemon(e) if e.code == ErrorCode::NotFound),
        "{error:?}"
    );
}

#[tokio::test]
async fn usage_and_previews_need_a_daemon_that_serves_them() {
    let script = Script::default()
        .without_method("list_plugin_usage")
        .without_method("preview_marketplace");
    let (client, _fake) = pair_with(script, ConnectOptions::default()).await;
    assert!(matches!(
        client.plugin_usage().await.unwrap_err(),
        ClientError::Unsupported {
            method: "list_plugin_usage"
        }
    ));
    assert!(matches!(
        client.preview_marketplace(market()).await.unwrap_err(),
        ClientError::Unsupported {
            method: "preview_marketplace"
        }
    ));
}

#[tokio::test]
async fn project_source_is_gated_even_when_an_old_daemon_serves_update_project() {
    let project = fleet_core::ProjectId::new();
    let url = "https://example.com/repo.git";
    let (client, mut fake) = pair().await;
    let call = tokio::spawn(async move { client.set_project_source(project, url.into()).await });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::UpdateProject {
            id: project,
            source: Some(url.into()),
            local_repo: None,
            allow_unrelated_history: false,
            reuse: None,
        }
    );
    fake.fail(
        request.id,
        ProtoError::new(ErrorCode::InvalidRequest, "test refusal"),
    )
    .await;
    assert!(call.await.unwrap().is_err());

    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|f| f != fleet_protocol::handshake::feature::UPDATE_PROJECT_SOURCE);
    let (old, mut fake) = pair_with(script, ConnectOptions::default()).await;
    assert!(old.manifest().serves_method("update_project"));
    let error = old
        .set_project_source(project, url.into())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::Unsupported));
    assert!(error.to_string().contains("daemon is too old"));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), fake.request())
            .await
            .is_err(),
        "old daemon must not receive the field it would ignore"
    );

    let mut script = Script::default();
    script.manifest.features.retain(|feature| {
        feature != fleet_protocol::handshake::feature::UPDATE_PROJECT_ALLOW_UNRELATED_HISTORY
            && feature != fleet_protocol::handshake::feature::REMOVE_PROJECT_FORCE
    });
    let (old, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let error = old.remove_project(project, true).await.unwrap_err();
    assert!(error.to_string().contains("remove_project.force"));
    let error = old
        .set_project_source_with_options(project, url.into(), None, true)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::Unsupported));
    assert!(error.to_string().contains("--allow-unrelated-history"));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), fake.request())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn consent_feature() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != "extensions.consent");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let patch: fleet_core::plugins::PluginPatch = serde_json::from_value(serde_json::json!({
        "enable":["notes"], "extensions":[{"op":"disable", "id":"notes"}]
    }))
    .unwrap();
    for body in [
        RequestBody::UpdateSessionPlugins {
            session: SessionId::new(),
            patch: patch.clone(),
        },
        RequestBody::UpdateProjectPlugins {
            project: fleet_core::ProjectId::new(),
            patch,
        },
    ] {
        let method = body.method();
        tokio::select! {
            result = client.request(body) => assert!(matches!(result,
                Err(ClientError::Unsupported { method: rejected }) if rejected == method)),
            sent = fake.request() => panic!("sent {} without consent support", sent.body.method()),
        }
    }
    let ping = tokio::spawn(async move { client.ping().await });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn project_replacements_send_only_ordinary_choices() {
    use fleet_core::plugins::PluginSelection;

    let (client, mut fake) = pair().await;
    let project = fleet_core::ProjectId::new();
    let original: PluginSelection = serde_json::from_value(serde_json::json!({
        "enabled": ["notes"], "mcp_servers": ["docs"],
        "extensions": [{"id":"notes", "digest":"1".repeat(64), "grants":[], "mode":"future"}]
    }))
    .unwrap();
    for explicit in [false, true] {
        let replace = async {
            if explicit {
                client
                    .set_project_plugins_with_mcp(project, original.clone(), None)
                    .await
            } else {
                client.set_project_plugins(project, original.clone()).await
            }
        };
        let respond = async {
            let request = fake.request().await;
            let RequestBody::SetProjectPlugins {
                selection,
                mcp_servers,
                ..
            } = request.body
            else {
                panic!("expected a replacement");
            };
            assert_eq!(selection.extensions.len(), 0);
            assert_eq!(selection.enabled, original.enabled);
            assert_eq!(
                mcp_servers,
                (!explicit).then(|| original.mcp_servers.clone())
            );
            let reply = ResponseBody::ProjectPlugins(original.clone().into());
            fake.respond(request.id, reply).await;
        };
        let (result, ()) = tokio::join!(replace, respond);
        assert_eq!(result.unwrap(), original);
    }
}

#[tokio::test]
async fn managed_mcp_values_require_selection_feature_before_sending() {
    use fleet_core::plugins::{PluginPatch, PluginSelection};
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::MCP_SERVERS_SELECTION);
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let session = SessionId::new();
    let project = fleet_core::ProjectId::new();
    let patch = PluginPatch {
        enable_mcp: vec!["docs".into()],
        ..Default::default()
    };
    for body in [
        RequestBody::SetSessionPlugins {
            session,
            enabled_plugins: vec![],
            disabled_skills: vec![],
            mcp_servers: Some(vec!["docs".into()]),
        },
        RequestBody::SetProjectPlugins {
            project,
            selection: PluginSelection::none(),
            mcp_servers: Some(vec!["docs".into()]),
        },
        RequestBody::UpdateSessionPlugins {
            session,
            patch: patch.clone(),
        },
        RequestBody::UpdateProjectPlugins { project, patch },
        RequestBody::UpdateSessionPlugins {
            session,
            patch: PluginPatch {
                disable_mcp: vec!["docs".into()],
                ..Default::default()
            },
        },
        RequestBody::SetProjectPlugins {
            project,
            selection: PluginSelection {
                mcp_servers: vec!["docs".into()],
                ..Default::default()
            },
            mcp_servers: None,
        },
        RequestBody::CreateSession(
            serde_json::from_value(
                serde_json::json!({ "harness": {"kind":"codex"}, "mcp_servers":["docs"] }),
            )
            .unwrap(),
        ),
    ] {
        let method = body.method();
        assert!(
            matches!(client.request(body).await, Err(ClientError::Unsupported { method: rejected }) if rejected == method)
        );
    }
    // The first request on the wire must be this ping: rejected choices sent nothing.
    let ping = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
    // An explicit empty choice is safe against an older daemon.
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .set_session_plugins_with_mcp(session, vec![], vec![], Some(vec![]))
                .await
        }
    });
    let request = fake.request().await;
    assert!(
        matches!(request.body, RequestBody::SetSessionPlugins { mcp_servers: Some(ref names), .. } if names.is_empty())
    );
    fake.respond(
        request.id,
        ResponseBody::SessionPlugins(fleet_core::plugins::SessionPluginsInfo {
            session,
            project: None,
            selection: PluginSelection::none(),
            generation: 0,
            pending: false,
            supported: true,
        }),
    )
    .await;
    assert!(call.await.unwrap().is_ok());
}

#[tokio::test]
async fn managed_mcp_oauth_methods_round_trip_and_require_feature() {
    use fleet_core::mcp_servers::{
        McpAuth, McpAuthState, McpServerConfig, McpServerEntry, McpServerSource, McpServerStatus,
        McpServerTransport, McpSignInResult, McpSignInStarted, McpSignOutResult, SecretSlot,
    };
    let (client, mut daemon) = pair().await;
    let name = "docs".parse().unwrap();
    let attempt = fleet_core::McpSignInId::new();
    let started = McpSignInStarted {
        attempt,
        authorize_url: "https://auth.example.com/authorize".into(),
        redirect_uri: "http://127.0.0.1:3118/callback".into(),
        expires_at: fleet_core::Timestamp(600_000),
    };
    let entry = McpServerEntry {
        config: McpServerConfig {
            name,
            description: None,
            transport: McpServerTransport::Http {
                url: "https://example.com/mcp".into(),
                headers: vec![],
            },
            auth: McpAuth::OAuth {
                scopes: vec![],
                client_id: Some("public".into()),
                client_secret: SecretSlot::Unset,
                callback: None,
            },
            source: McpServerSource::User,
        },
        revision: 1,
        created_at: fleet_core::Timestamp(0),
        updated_at: fleet_core::Timestamp(0),
        status: McpServerStatus::Ready,
        auth_state: McpAuthState::SignedIn {
            expires_at: None,
            scopes: vec![],
        },
    };
    let call = tokio::spawn({
        let client = client.clone();
        let name = entry.config.name.clone();
        async move { client.start_mcp_sign_in(name).await }
    });
    let request = daemon.request().await;
    assert!(matches!(request.body, RequestBody::StartMcpSignIn { .. }));
    daemon
        .respond(request.id, ResponseBody::McpSignInStarted(started.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), started);

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.wait_mcp_sign_in(attempt).await }
    });
    let request = daemon.request().await;
    assert!(matches!(request.body, RequestBody::WaitMcpSignIn { attempt: got } if got == attempt));
    let signed_in = McpSignInResult::SignedIn {
        entry: Box::new(entry.clone()),
    };
    daemon
        .respond(request.id, ResponseBody::McpSignInResult(signed_in.clone()))
        .await;
    assert_eq!(call.await.unwrap().unwrap(), signed_in);

    let callback = "http://127.0.0.1:3118/callback?code=example&state=example";
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.finish_mcp_sign_in(attempt, callback.into()).await }
    });
    let request = daemon.request().await;
    assert!(
        matches!(request.body, RequestBody::FinishMcpSignIn { callback_url, .. } if callback_url == callback)
    );
    daemon
        .respond(
            request.id,
            ResponseBody::McpSignInResult(McpSignInResult::Expired),
        )
        .await;
    assert_eq!(call.await.unwrap().unwrap(), McpSignInResult::Expired);

    let call = tokio::spawn({
        let client = client.clone();
        async move { client.cancel_mcp_sign_in(attempt).await }
    });
    let request = daemon.request().await;
    assert!(matches!(request.body, RequestBody::CancelMcpSignIn { .. }));
    daemon.respond(request.id, ResponseBody::Ok).await;
    call.await.unwrap().unwrap();

    let call = tokio::spawn({
        let client = client.clone();
        let name = entry.config.name.clone();
        async move { client.mcp_sign_out(name).await }
    });
    let request = daemon.request().await;
    assert!(matches!(request.body, RequestBody::McpSignOut { .. }));
    let signed_out = McpSignOutResult {
        entry,
        revoked: false,
    };
    daemon
        .respond(
            request.id,
            ResponseBody::McpSignOutResult(signed_out.clone()),
        )
        .await;
    assert_eq!(call.await.unwrap().unwrap(), signed_out);

    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|f| f != fleet_protocol::handshake::feature::MCP_SERVERS_OAUTH);
    let (old, mut daemon) = pair_with(script, ConnectOptions::default()).await;
    for body in [
        RequestBody::StartMcpSignIn {
            name: "docs".parse().unwrap(),
        },
        RequestBody::WaitMcpSignIn { attempt },
        RequestBody::FinishMcpSignIn {
            attempt,
            callback_url: callback.into(),
        },
        RequestBody::CancelMcpSignIn { attempt },
        RequestBody::McpSignOut {
            name: "docs".parse().unwrap(),
        },
    ] {
        assert!(matches!(
            old.request(body).await,
            Err(ClientError::Unsupported { .. })
        ));
    }
    let ping = tokio::spawn(async move { old.ping().await });
    let request = daemon.request().await;
    assert!(matches!(request.body, RequestBody::Ping));
    daemon.respond(request.id, ResponseBody::Pong).await;
    ping.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_old_daemon_does_not_receive_a_recurring_schedule() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != "scheduled_sends.recurring");
    let (old, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let request = serde_json::from_value(serde_json::json!({
        "method": "schedule_send",
        "params": {
            "session": SessionId::new(),
            "input": fleet_core::event::TurnInput::text("check the build"),
            "due_at": 1_700_000_000_000_i64,
            "every_s": 60,
        },
    }))
    .unwrap();
    tokio::select! {
        _ = fake.request() => panic!("the old daemon received a recurring schedule"),
        result = old.request(request) => {
            assert!(matches!(result, Err(ClientError::Unsupported { .. })), "{result:?}");
        }
    }
}

#[tokio::test]
async fn worktree_groups_are_refused_locally_by_a_daemon_without_the_feature() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::WORKTREE_GROUPS);
    script
        .manifest
        .methods
        .retain(|method| !method.contains("worktree_group"));
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let project = fleet_core::ProjectId::new();
    // A refusal is local and immediate; a request that reached the fake
    // daemon would wait forever for an answer, so bound each one.
    let within = Duration::from_secs(5);

    // A group on a create would be silently ignored by an older daemon (an
    // ungrouped worktree): refused before sending, on the typed path and on
    // a raw request alike.
    assert!(matches!(
        tokio::time::timeout(
            within,
            client.create_worktree(crate::CreateWorktree::new(project).group("In Progress"))
        )
        .await
        .unwrap_or_else(|_| panic!(
            "a typed grouped create was sent to the daemon instead of being refused locally"
        )),
        Err(ClientError::Unsupported {
            method: "worktree.groups"
        })
    ));
    assert!(matches!(
        tokio::time::timeout(
            within,
            client.request(RequestBody::CreateWorktree {
                project,
                slug: None,
                base_ref: None,
                branch: None,
                group: Some("In Progress".into()),
            })
        )
        .await
        .unwrap_or_else(|_| panic!(
            "a raw grouped create was sent to the daemon instead of being refused locally"
        )),
        Err(ClientError::Unsupported {
            method: "worktree.groups"
        })
    ));
    // The group methods are not in its manifest.
    assert!(matches!(
        tokio::time::timeout(within, client.list_worktree_groups(project))
            .await
            .unwrap_or_else(|_| panic!(
                "list_worktree_groups was sent to the daemon instead of being refused locally"
            )),
        Err(ClientError::Unsupported {
            method: "list_worktree_groups"
        })
    ));
    assert!(matches!(
        tokio::time::timeout(
            within,
            client.set_worktree_group(fleet_core::WorktreeId::new(), Some("x".into()), None)
        )
        .await
        .unwrap_or_else(|_| panic!(
            "set_worktree_group was sent to the daemon instead of being refused locally"
        )),
        Err(ClientError::Unsupported {
            method: "set_worktree_group"
        })
    ));

    // Nothing was sent; a create without a group still goes out unchanged.
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .create_worktree(crate::CreateWorktree::new(project))
                .await
        }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::CreateWorktree {
            project,
            slug: None,
            base_ref: None,
            branch: None,
            group: None,
        },
        "refused group requests must send nothing"
    );
    drop(call);
}

#[tokio::test]
async fn panel_requires_feature_before_sending() {
    let (client, mut fake) = pair().await;
    let body = serde_json::from_value(serde_json::json!({"method":"run_extension", "params":{
        "session":SessionId::new(), "action":{"kind":"panel", "extension":"checklist"}
    }}))
    .unwrap();
    assert!(matches!(
        client.request(body).await,
        Err(ClientError::Unsupported {
            method: "extensions.panel"
        })
    ));
    let press = serde_json::from_value(serde_json::json!({"method":"run_extension", "params":{
        "session":SessionId::new(), "action":{"kind":"press", "extension":"checklist",
        "tab":"main", "handle":7, "version":"new"}
    }}))
    .unwrap();
    assert!(matches!(
        client.request(press).await,
        Err(ClientError::Unsupported {
            method: "extensions.press"
        })
    ));
    let call = tokio::spawn(async move { client.ping().await });
    let request = fake.request().await;
    assert_eq!(request.body, RequestBody::Ping);
    fake.respond(request.id, ResponseBody::Pong).await;
    call.await.unwrap().unwrap();
}

#[tokio::test]
async fn session_handoff_requires_feature_before_sending_even_on_raw_requests() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::SESSION_HANDOFF);
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let body = RequestBody::UpdateSessionSettings {
        id: SessionId::new(),
        model: fleet_core::Change::Set("gpt-6.2-sol".into()),
        reasoning_effort: fleet_core::Change::Keep,
        permission_mode: None,
        speed: None,
        handoff: Some(fleet_protocol::HandoffChange::Cancel),
    };
    assert!(matches!(
        client.request(body).await,
        Err(ClientError::Unsupported {
            method: "session.handoff"
        })
    ));
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::Ping,
        "a refused handoff must send nothing, not even its model"
    );
    fake.respond(request.id, ResponseBody::Pong).await;
    call.await.unwrap().unwrap();
}

#[tokio::test]
async fn session_labels_requires_daemon_support_before_sending() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != "session.labels");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let params: fleet_protocol::request::CreateSession =
        serde_json::from_value(serde_json::json!({
            "harness": {"kind": "claude"}, "labels": {"task": "repo#4"},
        }))
        .unwrap();
    for body in [
        RequestBody::CreateSession(params.clone()),
        RequestBody::CreateSessionWithTurn(params.clone()),
    ] {
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_millis(100), client.request(body)).await,
            Ok(Err(ClientError::Unsupported {
                method: "session.labels"
            }))
        ));
    }
    assert!(matches!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            client.create_session_with_turn_and_subscribe(params)
        )
        .await,
        Ok(Err(ClientError::Unsupported {
            method: "session.labels"
        }))
    ));

    let empty = RequestBody::CreateSession(
        serde_json::from_value(serde_json::json!({
            "harness": {"kind": "claude"},
        }))
        .unwrap(),
    );
    let call = tokio::spawn({
        let client = client.clone();
        let empty = empty.clone();
        async move { client.request(empty).await }
    });
    let request = fake.request().await;
    assert_eq!(request.body, empty);
    fake.respond(request.id, ResponseBody::Ok).await;
    call.await.unwrap().unwrap();
}

/// A daemon without `session.handoff_named_force` could stop work nobody
/// was shown: a forced handoff is refused before anything is sent, while an
/// unforced one and a cancel still go.
#[tokio::test]
async fn a_forced_handoff_requires_the_named_force_feature() {
    let mut script = Script::default();
    script.manifest.features.retain(|feature| {
        feature != fleet_protocol::handshake::feature::SESSION_HANDOFF_NAMED_FORCE
    });
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let body = |force: bool| RequestBody::UpdateSessionSettings {
        id: SessionId::new(),
        model: fleet_core::Change::Keep,
        reasoning_effort: fleet_core::Change::Keep,
        permission_mode: None,
        speed: None,
        handoff: Some(fleet_protocol::HandoffChange::Queue {
            harness: fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex),
            force,
            covers: Some(Vec::new()),
        }),
    };
    // Refused locally: no daemon answer comes, so a send would hang.
    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.request(body(true)),
    )
    .await
    .expect("refused before sending")
    .expect_err("refused");
    assert!(
        matches!(refused, ClientError::NamedForceUnsupported),
        "{refused:?}"
    );
    assert_eq!(
        refused.to_string(),
        "this older daemon cannot limit a force to the tasks you name; it works after the person restarts Fleet"
    );
    // An unforced handoff still reaches the daemon (it was not refused).
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.request(body(false)).await }
    });
    let request = fake.request().await;
    assert!(
        matches!(
            &request.body,
            RequestBody::UpdateSessionSettings {
                handoff: Some(fleet_protocol::HandoffChange::Queue { force: false, .. }),
                ..
            }
        ),
        "the refused force sent nothing: {:?}",
        request.body
    );
    drop(call);
}

#[tokio::test]
async fn acp_select_old_daemon() {
    use RequestBody::{CreateSession, CreateSessionWithTurn, CreateSessionWithTurnAndSubscribe};
    let mut script = Script::default();
    script.manifest.features.clear();
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let raw = serde_json::json!({"harness":{"kind":"acp"},"select":{"id":"other","value":"tiny"}});
    let subscribe = CreateSessionWithTurnAndSubscribe;
    for form in [CreateSession, CreateSessionWithTurn, subscribe] {
        let call = client.request(form(serde_json::from_value(raw.clone()).unwrap()));
        let error = tokio::select! { result = call => result.err(), _ = fake.request() => None };
        let message = "This older daemon cannot set an ACP select option. It works after the person restarts Fleet.";
        assert_eq!(error.map(|err| err.to_string()).as_deref(), Some(message));
    }
}

#[tokio::test]
async fn native_subagent_overrides_require_a_supporting_daemon() {
    use RequestBody::{CreateSession, CreateSessionWithTurn, CreateSessionWithTurnAndSubscribe};
    let mut script = Script::default();
    script.manifest.features.clear();
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let subscribe = CreateSessionWithTurnAndSubscribe;
    for form in [CreateSession, CreateSessionWithTurn, subscribe] {
        let request = serde_json::from_value(serde_json::json!({
            "harness": {"kind": "codex"}, "disable_native_subagents": false
        }))
        .unwrap();
        let error = tokio::select! {
            result = client.request(form(request)) => result.err(),
            _ = fake.request() => None,
        };
        assert!(matches!(
            error,
            Some(ClientError::Unsupported {
                method: "session.disable_native_subagents"
            })
        ));
    }
}

#[tokio::test]
async fn session_speed_requires_feature_before_sending_even_on_raw_requests() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::SESSION_SPEED);
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    for body in [
        RequestBody::CreateSession(
            serde_json::from_value(serde_json::json!({
                "harness": {"kind": "codex"}, "speed": "fast"
            }))
            .unwrap(),
        ),
        RequestBody::UpdateSessionSettings {
            id: SessionId::new(),
            model: fleet_core::Change::Keep,
            reasoning_effort: fleet_core::Change::Keep,
            permission_mode: None,
            speed: Some(fleet_core::SessionSpeed::Normal),
            handoff: None,
        },
    ] {
        assert!(matches!(
            client.request(body).await,
            Err(ClientError::Unsupported {
                method: "session.speed"
            })
        ));
    }
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.ping().await }
    });
    let request = fake.request().await;
    assert_eq!(
        request.body,
        RequestBody::Ping,
        "rejected speeds must send nothing"
    );
    fake.respond(request.id, ResponseBody::Pong).await;
    call.await.unwrap().unwrap();

    // Older daemons can still receive ordinary settings without a speed field.
    let id = SessionId::new();
    let call = tokio::spawn(async move {
        client
            .update_session_settings(
                id,
                fleet_core::Change::Keep,
                fleet_core::Change::Set("high".into()),
                None,
                None,
            )
            .await
    });
    let request = fake.request().await;
    assert!(matches!(
        request.body,
        RequestBody::UpdateSessionSettings { speed: None, .. }
    ));
    assert!(
        serde_json::to_value(&request.body).unwrap()["params"]
            .get("speed")
            .is_none()
    );
    fake.fail(
        request.id,
        ProtoError::new(ErrorCode::InvalidRequest, "test refusal"),
    )
    .await;
    assert!(call.await.unwrap().is_err());
}

#[tokio::test]
async fn worktree_base_roundtrips_read_set_and_clear() {
    let (client, mut fake) = pair().await;
    let id = fleet_core::WorktreeId::new();
    for request in [
        RequestBody::GetWorktreeBase { id },
        RequestBody::SetWorktreeBase {
            id,
            base_branch: Some("feature/parent".into()),
        },
        RequestBody::SetWorktreeBase {
            id,
            base_branch: None,
        },
    ] {
        let expected = request.clone();
        let call = tokio::spawn({
            let client = client.clone();
            async move {
                match request {
                    RequestBody::GetWorktreeBase { id } => client.get_worktree_base(id).await,
                    RequestBody::SetWorktreeBase { id, base_branch } => {
                        client.set_worktree_base(id, base_branch).await
                    }
                    _ => unreachable!(),
                }
            }
        });
        let received = fake.request().await;
        assert_eq!(received.body, expected);
        let base = fleet_protocol::WorktreeBase {
            worktree: id,
            base_branch: None,
            effective_base: Some("refs/heads/main".into()),
        };
        fake.respond(received.id, ResponseBody::WorktreeBase(base.clone()))
            .await;
        assert_eq!(call.await.unwrap().unwrap(), base);
    }
}

#[tokio::test]
async fn worktree_base_requires_feature_before_sending_read_or_write() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|f| f != "worktree.base_branch");
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    for method in ["get_worktree_base", "set_worktree_base"] {
        let body = serde_json::from_value(serde_json::json!({
            "method": method,
            "params": {"id": fleet_core::WorktreeId::new(), "base_branch": null},
        }))
        .unwrap();
        assert!(matches!(
            client.request(body).await,
            Err(ClientError::Unsupported { .. })
        ));
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), fake.request())
            .await
            .is_err()
    );
}

/// A daemon without `pins` ignores a pin and a pinned filter (it would list
/// every row): the client refuses them before it sends anything, while an
/// unfiltered listing still goes to the daemon.
#[tokio::test]
async fn pins_and_pinned_listings_require_the_pins_feature() {
    let mut script = Script::default();
    script
        .manifest
        .features
        .retain(|feature| feature != fleet_protocol::handshake::feature::PINS);
    let (client, mut fake) = pair_with(script, ConnectOptions::default()).await;
    let pinned = SessionFilter {
        pinned: true,
        ..SessionFilter::default()
    };
    let wait = Duration::from_secs(5);
    let refused = |error: ClientError| {
        assert!(
            matches!(&error, ClientError::Daemon(e)
                if e.code == ErrorCode::Unsupported && e.message.contains("pinning is not supported")),
            "{error:?}"
        );
    };
    // Refused locally: no daemon answer comes, so a send would hang.
    refused(
        tokio::time::timeout(
            wait,
            client.list_sessions(pinned.clone(), PageRequest::default()),
        )
        .await
        .expect("refused before sending")
        .expect_err("refused"),
    );
    refused(
        tokio::time::timeout(wait, client.all_sessions(pinned))
            .await
            .expect("refused before sending")
            .expect_err("refused"),
    );
    refused(
        tokio::time::timeout(wait, client.set_session_pinned(SessionId::new(), true))
            .await
            .expect("refused before sending")
            .expect_err("refused"),
    );
    refused(
        tokio::time::timeout(
            wait,
            client.set_worktree_pinned(fleet_core::WorktreeId::new(), true),
        )
        .await
        .expect("refused before sending")
        .expect_err("refused"),
    );
    refused(
        tokio::time::timeout(wait, client.pinned_worktrees(None))
            .await
            .expect("refused before sending")
            .expect_err("refused"),
    );
    // An unfiltered listing still reaches the daemon.
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .list_sessions(SessionFilter::default(), PageRequest::default())
                .await
        }
    });
    let request = fake.request().await;
    assert!(
        matches!(&request.body, RequestBody::ListSessions { filter, .. } if !filter.pinned),
        "{:?}",
        request.body
    );
    fake.respond(
        request.id,
        ResponseBody::Sessions(Page {
            items: Vec::new(),
            next: None,
        }),
    )
    .await;
    call.await.unwrap().unwrap();
}

#[tokio::test]
async fn challenge_proof_failure_returns_server_identity_without_sending_auth() {
    use fleet_core::session_credential::SessionCredential;
    use fleet_protocol::{
        Challenge, ClientMessage, Codec, Nonce, Proof, ProtocolRange, ServerCodec,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    let cred = SessionCredential::new(
        SessionId::new(),
        [0x5a; fleet_core::session_credential::SESSION_SECRET_LEN],
    );
    let remote = std::sync::Arc::new(fleet_protocol::RemoteSecret::generate());
    let inst = Nonce([0x77; 32]);
    let pid = 4242_u32;

    for case in ["missing_token", "bad_token", "bad_session", "bad_remote"] {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let mut opts = ConnectOptions::default();
        if case == "bad_session" {
            opts.session_credential = Some(cred.clone());
        } else if case == "bad_remote" {
            opts = opts.remote(std::sync::Arc::clone(&remote), None);
        }
        let sid = *cred.session();
        let server = tokio::spawn(async move {
            let mut io = Framed::new(b, ServerCodec::pre_auth(Codec::MessagePack));
            let Some(Ok(Ok(ClientMessage::Hello(hello)))) = io.next().await else {
                panic!("expected Hello ({case})");
            };
            io.codec_mut().set_codec(hello.codec);
            let cn = hello.client_nonce.expect("client sends client_nonce");
            if case == "bad_session" {
                assert_eq!(hello.session, Some(sid));
            }
            let nonce = Nonce::random();
            let ok_tok = fleet_protocol::server_token_proof(TOKEN, &cn, &nonce, pid, &inst);
            let empty = Challenge {
                nonce,
                server_protocol: ProtocolRange::CURRENT,
                daemon_pid: None,
                instance_id: None,
                server_proof: None,
                session_server_proof: None,
                remote_server_proof: None,
            };
            let base = Challenge {
                daemon_pid: Some(pid),
                instance_id: Some(inst),
                server_proof: Some(ok_tok),
                ..empty.clone()
            };
            let ch = match case {
                "missing_token" if cfg!(windows) => Challenge {
                    server_proof: None,
                    ..base
                },
                "missing_token" => empty,
                "bad_token" => Challenge {
                    server_proof: Some(Proof([0xff; 32])),
                    ..base
                },
                "bad_session" => Challenge {
                    session_server_proof: Some(Proof([0xee; 32])),
                    ..base
                },
                _ => Challenge {
                    remote_server_proof: Some(Proof([0xdd; 32])),
                    ..base
                },
            };
            io.send(ServerMessage::Challenge(ch)).await.unwrap();
            if !cfg!(windows) && case == "missing_token" {
                let Some(Ok(Ok(ClientMessage::Auth(auth)))) = io.next().await else {
                    panic!("expected Auth on Unix pre-proof Challenge");
                };
                assert!(auth.proof.verify(TOKEN, &nonce));
                io.send(ServerMessage::Welcome(fleet_protocol::Welcome {
                    protocol: 1,
                    epoch: fleet_protocol::Epoch(1),
                    daemon: fleet_protocol::DaemonInfo {
                        pid,
                        version: "pre-proof".into(),
                        started_at: fleet_core::Timestamp(0),
                        build: None,
                    },
                    manifest: fleet_protocol::Manifest::current(),
                }))
                .await
                .unwrap();
                return None;
            }
            io.next().await
        });

        let res = Client::handshake_over(a, TOKEN, &opts).await;
        if cfg!(windows) || case != "missing_token" {
            let err = res.expect_err(case);
            assert!(
                matches!(err, ClientError::ServerIdentity(_)),
                "{case}: {err:?}"
            );
            assert!(
                server.await.unwrap().is_none(),
                "{case}: server must observe EOF and zero Auth"
            );
        } else {
            assert!(res.is_ok(), "{case}: {res:?}");
            assert!(server.await.unwrap().is_none());
        }
    }
}

#[test]
fn verify_challenge_proofs_enforces_strict_and_rollout_modes() {
    use crate::client::{ChallengeCheck, ChallengeCheckOutcome, verify_challenge_proofs};
    use fleet_core::session_credential::SessionCredential;
    use fleet_protocol::{Challenge, Nonce, Proof, ProtocolRange, RemoteSecret};

    let (cn, sn, inst, pid) = (
        Nonce([0x11; 32]),
        Nonce([0x22; 32]),
        Nonce([0x33; 32]),
        4242,
    );
    let cred = SessionCredential::new(
        SessionId::new(),
        [0x44; fleet_core::session_credential::SESSION_SECRET_LEN],
    );
    let remote = RemoteSecret::generate();
    let empty = Challenge {
        nonce: sn,
        server_protocol: ProtocolRange::CURRENT,
        daemon_pid: None,
        instance_id: None,
        server_proof: None,
        session_server_proof: None,
        remote_server_proof: None,
    };
    let full = Challenge {
        daemon_pid: Some(pid),
        instance_id: Some(inst),
        server_proof: Some(fleet_protocol::server_token_proof(
            TOKEN, &cn, &sn, pid, &inst,
        )),
        session_server_proof: Some(fleet_protocol::server_session_proof(
            cred.secret(),
            &cn,
            &sn,
            pid,
        )),
        remote_server_proof: Some(remote.server_proof(&cn, &sn, pid)),
        ..empty.clone()
    };
    let base = ChallengeCheck {
        strict: true,
        client_nonce: &cn,
        challenge: &empty,
        expected_pid: Some(pid),
        expected_instance_id: None,
        token: Some(TOKEN),
        session_credential: None,
        is_session_home: false,
        remote: None,
    };
    assert!(matches!(
        verify_challenge_proofs(&base),
        ChallengeCheckOutcome::IdentityMismatch(_)
    ));
    assert_eq!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &full,
            session_credential: Some(&cred),
            is_session_home: true,
            remote: Some(&remote),
            ..base
        }),
        ChallengeCheckOutcome::Ok
    );
    assert_eq!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &Challenge {
                server_proof: Some(Proof([0xaa; 32])),
                ..full.clone()
            },
            ..base
        }),
        ChallengeCheckOutcome::TokenProofMismatch
    );
    let no_sess = Challenge {
        session_server_proof: None,
        ..full.clone()
    };
    assert!(matches!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &no_sess,
            session_credential: Some(&cred),
            is_session_home: true,
            ..base
        }),
        ChallengeCheckOutcome::IdentityMismatch(_)
    ));
    assert!(matches!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &no_sess,
            token: None,
            session_credential: Some(&cred),
            ..base
        }),
        ChallengeCheckOutcome::IdentityMismatch(_)
    ));
    assert_eq!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &no_sess,
            session_credential: Some(&cred),
            is_session_home: false,
            ..base
        }),
        ChallengeCheckOutcome::Ok
    );
    let rollout = ChallengeCheck {
        strict: false,
        expected_pid: None,
        ..base
    };
    assert_eq!(verify_challenge_proofs(&rollout), ChallengeCheckOutcome::Ok);
    assert_eq!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &no_sess,
            token: None,
            session_credential: Some(&cred),
            ..rollout
        }),
        ChallengeCheckOutcome::Ok
    );
    assert_eq!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &Challenge {
                server_proof: Some(Proof([0xbb; 32])),
                ..full.clone()
            },
            ..rollout
        }),
        ChallengeCheckOutcome::TokenProofMismatch
    );
    assert!(matches!(
        verify_challenge_proofs(&ChallengeCheck {
            challenge: &Challenge {
                session_server_proof: Some(Proof([0xcc; 32])),
                ..full
            },
            session_credential: Some(&cred),
            ..rollout
        }),
        ChallengeCheckOutcome::IdentityMismatch(_)
    ));
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_connect_until_cancels_on_sharing_violation() {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;

    let home = tempfile::tempdir().unwrap();
    let paths = crate::Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let pipe = format!(
        r"\\.\pipe\fleet-absent-connect-until-{}",
        std::process::id()
    );
    let discovery = crate::Discovery {
        pid: std::process::id(),
        started_at: fleet_core::Timestamp::now(),
        version: "0.1.0".into(),
        protocol: fleet_protocol::ProtocolRange::CURRENT,
        socket: std::path::PathBuf::from(&pipe),
        mcp_http: None,
    };
    super::write_private_test_file(&paths.discovery, &serde_json::to_vec(&discovery).unwrap());
    super::write_private_test_file(&paths.token, b"tok-connect-until\n");
    let connector = crate::Connector::new(paths.clone(), ConnectOptions::default());
    let mut open = OpenOptions::new();
    let held = open.read(true).share_mode(0).open(&paths.discovery);
    let held = held.unwrap();
    let started = tokio::time::Instant::now();
    let timed_out = tokio::time::timeout(
        Duration::from_millis(250),
        connector.connect_until(started + Duration::from_secs(5)),
    )
    .await;
    let cancel_elapsed = started.elapsed();
    drop(held);
    assert!(timed_out.is_err());
    assert!(
        cancel_elapsed < Duration::from_secs(2),
        "cancellation stalled: {cancel_elapsed:?}"
    );
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_connect_until_bounds_handshake_by_deadline() {
    let (_home, paths, srv, _lock, _inst) = win_pipe_fixture(0);
    let (acc_tx, acc_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        srv.connect().await.unwrap();
        let _ = acc_tx.send(());
        std::future::pending::<()>().await;
    });
    let conn = crate::Connector::new(paths, ConnectOptions::default());
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut fut = Box::pin(conn.connect_until(dl));
    tokio::select! { res = &mut fut => panic!("early: {res:?}"), _ = acc_rx => {} }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    let err = fut.await.unwrap_err();
    server.abort();
    assert!(matches!(err, ClientError::Timeout { method, .. } if method == "handshake"));
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn windows_expired_deadline_stops_before_discovery_and_pipe_open() {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt as _;
    use tokio::net::windows::named_pipe::ServerOptions;
    let home = tempfile::tempdir().unwrap();
    let paths = crate::Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let pid = std::process::id();
    let pipe = format!(r"\\.\pipe\fleetd-{:016x}", pid ^ 0x5a5a);
    let _srv = ServerOptions::new().create(&pipe).unwrap();
    let disc = serde_json::json!({
        "pid": pid, "started_at": fleet_core::Timestamp(0),
        "version": "0.1.0", "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": pipe
    });
    super::write_private_test_file(&paths.discovery, disc.to_string().as_bytes());
    super::write_private_test_file(&paths.token, b"tok\n");
    let now = tokio::time::Instant::now();
    let conn = crate::Connector::new(paths.clone(), ConnectOptions::default());
    let is_to = |e| {
        matches!(
            e,
            ClientError::Timeout {
                method: "connect",
                ..
            }
        )
    };
    assert!(is_to(paths.read_discovery_until(now).await.unwrap_err()));
    let pipe_err = crate::client::connect_named_pipe(pipe.as_ref(), now, Some(pid)).await;
    assert!(is_to(pipe_err.unwrap_err()) && is_to(conn.connect_until(now).await.unwrap_err()));
    let mut open = OpenOptions::new();
    let held = open.read(true).share_mode(0).open(&paths.discovery);
    let held = held.unwrap();
    tokio::time::resume();
    let dl = tokio::time::Instant::now() + Duration::from_millis(250);
    let err = conn.connect_until(dl).await;
    drop(held);
    let err = err.unwrap_err();
    assert!(
        matches!(err, ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32)),
        "{err:?}"
    );
}

#[cfg(windows)]
type WinPipe = tokio::net::windows::named_pipe::NamedPipeServer;

#[cfg(windows)]
fn win_pipe_fixture(
    tag: u32,
) -> (
    tempfile::TempDir,
    crate::Paths,
    WinPipe,
    std::fs::File,
    fleet_protocol::Nonce,
) {
    use fleet_core::win_ipc_acl as acl;
    let (home, pid) = (tempfile::tempdir().unwrap(), std::process::id());
    let pipe = format!(r"\\.\pipe\fleetd-{:016x}", pid ^ tag);
    let paths = crate::Paths::new(home.path());
    std::fs::create_dir_all(&paths.run_dir).unwrap();
    let srv = tokio::net::windows::named_pipe::ServerOptions::new()
        .create(&pipe)
        .unwrap();
    let inst = fleet_protocol::Nonce::random();
    super::write_private_test_file(&paths.run_dir.join("pipe-name"), pipe.as_bytes());
    let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&paths.run_dir).unwrap();
    let dl = std::time::Instant::now() + acl::SHARING_RETRY_BUDGET;
    let lk = acl::open_exclusive_lock_file_in_dir(&dir_h, "fleetd.lock".as_ref(), dl).unwrap();
    let ct = acl::current_process_creation_time().unwrap();
    assert!(
        acl::try_lock_range(
            &lk,
            acl::INSTANCE_MARKER_OFFSET,
            acl::INSTANCE_MARKER_LEN,
            true
        )
        .unwrap()
    );
    acl::LockHolder::new(pid, ct, pipe.clone(), inst.as_bytes())
        .write_to_file(&lk)
        .unwrap();
    assert!(acl::try_lock_range(&lk, acl::LOCK_MARKER_OFFSET, acl::LOCK_MARKER_LEN, true).unwrap());
    let disc = serde_json::json!({"pid": pid, "started_at": fleet_core::Timestamp(0), "version": "0.1.0", "protocol": fleet_protocol::ProtocolRange::CURRENT, "socket": pipe});
    super::write_private_test_file(&paths.discovery, disc.to_string().as_bytes());
    super::write_private_test_file(&paths.token, TOKEN);
    (home, paths, srv, lk, inst)
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_read_runtime_file_cancels_before_open_and_keeps_sharing_error() {
    use crate::paths::{read_file_checked, read_runtime_file_with as read_with};
    use std::io::{Error, ErrorKind};
    use std::sync::{Arc, Mutex, atomic::AtomicUsize, atomic::Ordering::Relaxed, mpsc};
    use tokio::time::{Instant, advance, pause, resume};
    struct Wake(tokio::sync::Notify);
    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let (p, real) = (dir.path().join("no"), dir.path().join("f"));
    let s5 = Duration::from_secs(5);
    let e0 = read_with(&p, Instant::now(), |_, _| panic!("opened")).await;
    assert_eq!(e0.unwrap_err().kind(), ErrorKind::TimedOut);
    super::write_private_test_file(&real, b"x");
    let n = AtomicUsize::new(0);
    let er = read_file_checked(&real, &|| n.fetch_add(1, Relaxed) == 0);
    assert_eq!(er.unwrap_err().kind(), ErrorKind::TimedOut);
    let wake = Arc::new(Wake(tokio::sync::Notify::new()));
    let (tx, rx) = mpsc::channel();
    let rx = Arc::new(Mutex::new(rx));
    let mk = || {
        let (r, dl) = (Arc::clone(&rx), Instant::now() + s5);
        Box::pin(read_with(&p, dl, move |_, _| {
            r.lock().unwrap().recv().unwrap()
        }))
    };
    let waker = std::task::Waker::from(Arc::clone(&wake));
    let mut cx = std::task::Context::from_waker(&waker);
    let (ev_tx, ev_rx) = mpsc::channel();
    let r0 = Arc::clone(&rx);
    let mut f0 = Box::pin(read_with(&p, Instant::now() + s5, move |path, active| {
        ev_tx.send(None).unwrap();
        let _ = r0.lock().unwrap().recv();
        let r = read_file_checked(path, active);
        let _ = ev_tx.send(r.as_ref().err().map(Error::kind));
        r
    }));
    let mut ncx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(f0.as_mut().poll(&mut ncx).is_pending() && ev_rx.recv().unwrap().is_none());
    pause();
    advance(Duration::from_secs(10)).await;
    assert_eq!(f0.await.unwrap_err().kind(), ErrorKind::TimedOut);
    resume();
    tx.send(Ok(Vec::new())).unwrap();
    assert_eq!(ev_rx.recv().unwrap(), Some(ErrorKind::TimedOut));
    let mut fut = mk();
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    tx.send(Err(Error::from_raw_os_error(32))).unwrap();
    wake.0.notified().await;
    pause();
    advance(Duration::from_secs(10)).await;
    assert_eq!(fut.await.unwrap_err().raw_os_error(), Some(32));
    resume();
    let mut fut = mk();
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    tx.send(Err(Error::from_raw_os_error(32))).unwrap();
    wake.0.notified().await;
    pause();
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    advance(Duration::from_millis(3)).await;
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    resume();
    tx.send(Err(Error::from(ErrorKind::NotFound))).unwrap();
    wake.0.notified().await;
    pause();
    advance(Duration::from_secs(10)).await;
    assert_eq!(fut.await.unwrap_err().raw_os_error(), Some(32));
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_connect_until_rejects_ready_handshake_frames_after_deadline() {
    use futures::SinkExt as _;
    use std::sync::Arc;
    use tokio::time::{Instant, advance, pause};
    let (_home, paths, srv, _lock, _inst) = win_pipe_fixture(0x1357);
    let ready = Arc::new(tokio::sync::Notify::new());
    let go = Arc::new(tokio::sync::Notify::new());
    let (r_s, g_s) = (Arc::clone(&ready), Arc::clone(&go));
    let server = tokio::spawn(async move {
        srv.connect().await.unwrap();
        let codec = fleet_protocol::ServerCodec::pre_auth(Codec::MessagePack);
        let mut io = tokio_util::codec::Framed::new(srv, codec);
        let Some(Ok(Ok(ClientMessage::Hello(h)))) = io.next().await else {
            panic!("hello")
        };
        io.codec_mut().set_codec(h.codec);
        r_s.notify_one();
        g_s.notified().await;
        let reason = GoodbyeReason::Unauthorized;
        io.send(ServerMessage::Goodbye { reason }).await.unwrap();
        r_s.notify_one();
        std::future::pending::<()>().await;
    });
    let conn = crate::Connector::new(paths, ConnectOptions::default());
    let mut fut = Box::pin(conn.connect_until(Instant::now() + Duration::from_secs(5)));
    tokio::select! { res = &mut fut => panic!("early: {res:?}"), () = ready.notified() => {} }
    go.notify_one();
    ready.notified().await;
    pause();
    advance(Duration::from_secs(10)).await;
    let err = fut.await.unwrap_err();
    server.abort();
    assert!(matches!(err, ClientError::Timeout { method, .. } if method == "handshake"));
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread")]
async fn windows_connect_or_spawn_retries_first_probe_timeout_within_startup_deadline() {
    use std::sync::{Arc, atomic::AtomicUsize, atomic::Ordering::Relaxed};
    use tokio::net::windows::named_pipe::ServerOptions;
    let (_home, paths, s1, _lock, inst) = win_pipe_fixture(0x2468);
    let pipe = paths.read_discovery().unwrap().unwrap().socket;
    let accepted = Arc::new(AtomicUsize::new(0));
    let acc = Arc::clone(&accepted);
    let srv = tokio::spawn(async move {
        s1.connect().await.unwrap();
        acc.fetch_add(1, Relaxed);
        let s2 = ServerOptions::new().create(&pipe).unwrap();
        s2.connect().await.unwrap();
        acc.fetch_add(1, Relaxed);
        let script = Script {
            daemon_pid: Some(std::process::id()),
            instance_id: Some(inst),
            ..Script::default()
        };
        let _fake = Fake::accept(s2, &script).await.unwrap();
        std::future::pending::<()>().await;
    });
    let (mut opts, mut spawn) = (ConnectOptions::default(), crate::SpawnOptions::default());
    opts.handshake_timeout = Duration::from_millis(250);
    spawn.timeout = Duration::from_secs(5);
    let conn = crate::Connector::new(paths, opts);
    let _client = conn.connect_or_spawn(&spawn).await.unwrap();
    srv.abort();
    assert_eq!(accepted.load(Relaxed), 2);
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn windows_handshake_write_stops_after_deadline() {
    use std::io::ErrorKind::BrokenPipe;
    use std::pin::Pin;
    use std::sync::{Arc, atomic::AtomicBool, atomic::AtomicUsize, atomic::Ordering};
    use std::task::{Context as C, Poll, Waker};
    use tokio::io::ReadBuf as R;
    type P<T> = Poll<std::io::Result<T>>;
    type Flag = Option<Arc<AtomicBool>>;
    struct GatedWriteIo(Arc<AtomicUsize>, Option<tokio::time::Instant>, Flag);
    impl tokio::io::AsyncRead for GatedWriteIo {
        fn poll_read(self: Pin<&mut Self>, cx: &mut C<'_>, b: &mut R<'_>) -> P<()> {
            if let Some(dl) = self.1 {
                let d = dl.saturating_duration_since(tokio::time::Instant::now());
                let _ = std::pin::pin!(tokio::time::advance(d + Duration::from_millis(1))).poll(cx);
                assert!(tokio::time::Instant::now() >= dl);
                if let Some(ran) = &self.2 {
                    b.put_slice(&[0, 0, 0, 2, Codec::MessagePack.tag(), 0xc1]);
                    ran.store(true, Ordering::Release);
                    return Poll::Ready(Ok(()));
                }
                return Poll::Ready(Err(BrokenPipe.into()));
            }
            Poll::Pending
        }
    }
    impl tokio::io::AsyncWrite for GatedWriteIo {
        fn poll_write(self: Pin<&mut Self>, _: &mut C<'_>, b: &[u8]) -> P<usize> {
            if self.0.load(Ordering::Acquire) == 0 {
                return Poll::Pending;
            }
            self.0.fetch_add(b.len(), Ordering::Relaxed);
            Poll::Ready(Ok(b.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut C<'_>) -> P<()> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut C<'_>) -> P<()> {
            Poll::Ready(Ok(()))
        }
    }
    let (state, opts) = (Arc::new(AtomicUsize::new(0)), ConnectOptions::default());
    let dl = Some(tokio::time::Instant::now() + Duration::from_millis(50));
    let io = GatedWriteIo(Arc::clone(&state), None, None);
    let mut fut = Box::pin(Client::start(io, Some(TOKEN), &opts, None, dl, None));
    let mut cx = C::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    tokio::time::advance(Duration::from_millis(60)).await;
    state.store(1, Ordering::Release);
    assert!(matches!(fut.await, Err(ClientError::Timeout { method, .. }) if method == "handshake"));
    assert_eq!(state.load(Ordering::Relaxed), 1);
    let one = || Arc::new(AtomicUsize::new(1));
    let dl2 = tokio::time::Instant::now() + Duration::from_millis(50);
    let io2 = GatedWriteIo(one(), Some(dl2), None);
    let e2 = Client::start(io2, Some(TOKEN), &opts, None, Some(dl2), None).await;
    assert!(matches!(e2, Err(ClientError::Io { source, .. }) if source.kind() == BrokenPipe));
    let read_ran = Arc::new(AtomicBool::new(false));
    let dl3 = tokio::time::Instant::now() + Duration::from_millis(50);
    let io3 = GatedWriteIo(one(), Some(dl3), Some(Arc::clone(&read_ran)));
    let e3 = Client::start(io3, Some(TOKEN), &opts, None, Some(dl3), None).await;
    assert!(read_ran.load(Ordering::Acquire));
    assert!(matches!(e3, Err(ClientError::Timeout { method, .. }) if method == "handshake"));
}

#[cfg(windows)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn windows_runtime_file_guards_and_inflight_pipe_not_found() {
    use crate::paths::{read_bounded as rb, read_file_checked as read_chk};
    use std::io::ErrorKind as K;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    struct CountRd(usize, usize);
    impl std::io::Read for CountRd {
        fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
            let n = b.len().min(self.1);
            (self.0, self.1) = (self.0 + 1, self.1 - n);
            Ok(n)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (plain, priv_dir) = (dir.path().join("plain"), dir.path().join("priv"));
    std::fs::write(&plain, b"x").unwrap();
    let rd = |p| read_chk(p, &|| true).unwrap_err().kind();
    let (hl_src, big, ch) = (priv_dir.join("s"), priv_dir.join("b"), priv_dir.join("c"));
    super::write_private_test_file(&hl_src, b"x");
    std::fs::hard_link(&hl_src, priv_dir.join("hl")).unwrap();
    super::write_private_test_file(&big, &vec![b'a'; 65_537]);
    super::write_private_test_file(&ch, &vec![b'b'; 16_384]);
    assert_eq!(rd(&plain), K::PermissionDenied);
    assert_eq!(rd(&hl_src), K::PermissionDenied);
    assert_eq!(rd(&priv_dir), K::PermissionDenied);
    assert_eq!(rd(&big), K::InvalidData);
    let (mut r0, mut r1, k) = (CountRd(0, 65_537), CountRd(0, 65_537), AtomicUsize::new(0));
    assert!(rb(65_537, &mut r0, &|| true).unwrap_err().kind() == K::InvalidData && r0.0 == 0);
    assert!(rb(16, &mut r1, &|| true).unwrap_err().kind() == K::InvalidData && r1.0 == 9);
    let open = fleet_core::win_ipc_acl::open_private_read_no_retry_checked;
    drop(open(&ch, &|| k.fetch_add(1, Relaxed) < usize::MAX).unwrap());
    let (n, c) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let pre = read_chk(&big, &|| n.fetch_add(1, Relaxed) != k.load(Relaxed)).unwrap_err();
    assert_eq!(pre.kind(), K::TimedOut);
    assert_eq!(pre.to_string(), "runtime file read timed out");
    let mid = read_chk(&ch, &|| c.fetch_add(1, Relaxed) != k.load(Relaxed) + 2).unwrap_err();
    assert_eq!(mid.kind(), K::TimedOut);

    let pipe = format!(r"\\.\pipe\fleetd-{:016x}", std::process::id() ^ 0x7777);
    let dl = tokio::time::Instant::now() + Duration::from_secs(1);
    let nf = crate::client::connect_named_pipe_with(pipe.as_ref(), dl, Some(1), |_| async {
        tokio::time::advance(Duration::from_secs(2)).await;
        Err(std::io::Error::from(K::NotFound))
    })
    .await
    .unwrap_err();
    assert!(matches!(nf, ClientError::Timeout { method, .. } if method == "connect"));
}

#[test]
fn token_reread_classification_keeps_retryable_errors_and_marks_unchanged_identity() {
    use crate::client::classify_token_reread;
    use crate::spawn::AuthBudget;
    use std::io::{Error, ErrorKind};

    let (mut bd, want) = (AuthBudget::new(1), Duration::from_secs(7));
    let to = classify_token_reread(
        TOKEN,
        true,
        want,
        &mut bd,
        Err(ClientError::Timeout {
            method: "connect",
            after: Duration::ZERO,
        }),
    );
    assert!(to.is_retryable_connect() && !crate::resumable::is_fatal(&to));

    let io_to = classify_token_reread(
        TOKEN,
        true,
        want,
        &mut bd,
        Err(ClientError::io("reread", Error::from(ErrorKind::TimedOut))),
    );
    assert!(matches!(io_to, ClientError::Timeout { method: "handshake", after } if after == want));
    assert!(io_to.is_retryable_connect() && !crate::resumable::is_fatal(&io_to));

    #[cfg(windows)]
    {
        let sharing = classify_token_reread(
            TOKEN,
            true,
            want,
            &mut bd,
            Err(ClientError::io("reread", Error::from_raw_os_error(32))),
        );
        assert!(
            matches!(sharing, ClientError::Io { ref source, .. } if source.raw_os_error() == Some(32))
        );
        assert!(sharing.is_retryable_connect() && !crate::resumable::is_fatal(&sharing));
        let no_pipe = ClientError::io("connect", Error::from_raw_os_error(233));
        assert!(no_pipe.is_retryable_connect() && !crate::resumable::is_fatal(&no_pipe));
    }

    for confirmed in [Ok(Some(TOKEN.to_vec())), Ok(None)] {
        let id = classify_token_reread(TOKEN, true, want, &mut bd, confirmed);
        assert!(matches!(id, ClientError::ServerIdentity(_)));
        assert!(!id.is_retryable_connect() && crate::resumable::is_fatal(&id));
    }

    let rotated = classify_token_reread(TOKEN, true, want, &mut bd, Ok(Some(b"rotated".to_vec())));
    assert!(matches!(
        rotated,
        ClientError::Rejected(GoodbyeReason::Unauthorized)
    ));
    assert!(bd.rejected && bd.token_rotated);
}

#[cfg(windows)]
#[test]
fn windows_issuer_lookup_timeout_does_not_stall_runtime_drop_and_stops_on_cancel() {
    use crate::client::{check_same_dir_cancellable, run_handshake_blocking};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    };

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();
    let step2_called = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let step2_c = Arc::clone(&step2_called);
    let calls_c = Arc::clone(&calls);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let err = rt.block_on(async move {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut fut = Box::pin(run_handshake_blocking(
            "fleet-hs-issuer",
            (dl, Duration::from_secs(5)),
            None,
            move |cancel| {
                let out = check_same_dir_cancellable(
                    std::path::Path::new(r"C:\issuer"),
                    std::path::Path::new(r"C:\home"),
                    &cancel,
                    move |_| {
                        if calls_c.fetch_add(1, Ordering::AcqRel) == 0 {
                            let _ = started_tx.send(());
                            let _ = release_rx.recv();
                        } else {
                            step2_c.store(true, Ordering::Release);
                        }
                        Ok(())
                    },
                );
                let _ = done_tx.send(out);
                out
            },
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        fut.await.unwrap_err()
    });
    assert!(matches!(
        err,
        ClientError::Timeout {
            method: "handshake",
            ..
        }
    ));

    let (drop_tx, drop_rx) = mpsc::channel();
    let dropper = std::thread::spawn(move || {
        drop(rt);
        let _ = drop_tx.send(());
    });
    drop_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("runtime drop must not wait on stalled issuer worker");
    dropper.join().unwrap();

    release_tx.send(()).unwrap();
    let worker_out = done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(worker_out, None);
    assert!(!step2_called.load(Ordering::Acquire));
    // Cancel after `same_dir` starts id/fallback steps stops all subsequent filesystem calls.
    let (flag, ids) = (AtomicBool::new(false), AtomicUsize::new(0));
    let id = |_: &std::path::Path| {
        ids.fetch_add(1, Ordering::AcqRel);
        flag.store(true, Ordering::Release);
        Some(None)
    };
    let ca = |_: &std::path::Path| {
        step2_called.store(true, Ordering::Release);
        Err(std::io::ErrorKind::PermissionDenied.into())
    };
    let (p, stop) = (std::path::Path::new, || flag.load(Ordering::Acquire));
    let f = fleet_core::session_credential::same_dir_checked_with;
    let ok = |_: &std::path::Path| Ok(());
    let out = f(p("a"), p("b"), &stop, Some(&ok), Some(&id), Some(&ca));
    assert!(out.is_none() && ids.load(Ordering::Acquire) == 1);
    assert!(!step2_called.load(Ordering::Acquire));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_shutdown_and_wait_rejects_generic_stream_without_sending_shutdown() {
    for pid in [u32::MAX - 3, std::process::id()] {
        let script = Script {
            daemon_pid: Some(pid),
            ..Script::default()
        };
        let opts = ConnectOptions {
            session_credential: None,
            ..ConnectOptions::default()
        };
        let (client, mut fake) = pair_with(script, opts).await;
        let srv = tokio::spawn(async move {
            let req = fake.request().await;
            assert_eq!(req.body, RequestBody::Ping, "unexpected request for {pid}");
            fake.respond(req.id, ResponseBody::Pong).await;
        });
        let err = client.shutdown_and_wait(Duration::from_millis(50)).await;
        assert!(matches!(
            &err,
            Err(ClientError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::Unsupported
                    && source.to_string().contains("use shutdown()")
        ));
        assert!(client.is_connected());
        client.ping().await.unwrap();
        srv.await.unwrap();
    }
}

#[cfg(windows)]
#[tokio::test]
async fn windows_methods_reject_invalid_path_components_before_absolute() {
    use fleet_core::{ProjectId, model::ProjectSource as Src};
    use fleet_protocol::{AttachOutcome, AttachResult};
    use std::{io::ErrorKind as K, path::PathBuf};
    fn chk<T>(r: crate::Result<T>) {
        let ok = matches!(r, Err(ClientError::Io { source, .. })
            if source.kind() == K::InvalidInput
                && ["token", "secret", "host"].iter().all(|s| !source.to_string().contains(s)));
        assert!(ok);
    }
    let clean = |m: &str| ["token", "secret", "host"].iter().all(|s| !m.contains(s));
    let ((cl, mut fake), pid, ap) = (pair().await, ProjectId::new(), crate::AddProject::new);
    let url = "https://e.invalid/r.git".into();
    let rem = Src::Remote { url };
    for bad in [
        r"C:\w\repo.",
        r"C:\w\repo ",
        r"C:\w\CON",
        r"\\server\share",
        "C://foo",
        "file://token@host/share/repo?secret=1",
    ] {
        let p = PathBuf::from(bad);
        let j = serde_json::json!({"harness":{"kind":"claude"},"cwd":bad});
        let cs: fleet_protocol::CreateSession = serde_json::from_value(j).unwrap();
        let imp = fleet_core::import::ImportSourceKind::Canopy;
        chk(cl.create_session(cs.clone()).await);
        chk(cl.create_session_with_turn(cs.clone()).await);
        let sub = cl.create_session_with_turn_and_subscribe(cs).await;
        chk(sub.map(|_| ()));
        chk(cl.detect_imports(None, vec![p.clone()]).await);
        chk(cl.scan_import(imp, p.clone()).await);
        let opt = fleet_core::import::ImportOptions::default();
        chk(cl.apply_import(imp, p.clone(), vec![], opt).await);
        chk(cl.add_project(ap(Src::Local { path: p.clone() })).await);
        chk(cl.add_project(ap(rem.clone()).seeded_from(p.clone())).await);
        chk(cl.update_project(pid, Some(p.clone()), None).await);
        chk(cl.attach_worktree(pid, p.clone(), None).await);
        let r = cl.attach_worktrees(pid, [p.clone()]).await.unwrap();
        let AttachOutcome::Failed(pe) = &r[0].outcome else {
            panic!("{r:?}")
        };
        assert!(
            r.len() == 1
                && r[0].path.as_os_str().is_empty()
                && pe.code == ErrorCode::InvalidRequest
        );
        assert!(clean(&pe.message) && !pe.message.contains("invalid Windows path"));
        if bad == "C://foo" {
            assert!(pe.message.contains("doubled separator") && !pe.message.contains("not a URL"));
        }
    }
    let (g1, c2) = (std::path::absolute("wt1").unwrap(), cl.clone());
    let g2 = abs_work("wt2");
    let ps = vec!["wt1".into(), r"C:\w\CON".into(), g2.clone()];
    let call = tokio::spawn(async move { c2.attach_worktrees(pid, ps).await });
    let req = fake.request().await;
    let RequestBody::AttachWorktrees { paths: got, .. } = req.body else {
        panic!()
    };
    assert_eq!(got, [g1.clone(), g2.clone()]);
    let rs: Vec<_> = got
        .into_iter()
        .map(|path| AttachResult {
            outcome: AttachOutcome::Attached(attached_entry(&path)),
            path,
        })
        .collect();
    fake.respond(req.id, ResponseBody::WorktreesAttached(rs))
        .await;
    let out = call.await.unwrap().unwrap();
    let empty = PathBuf::new();
    let ps: Vec<_> = out.iter().map(|r| &r.path).collect();
    assert_eq!(ps, [&g1, &empty, &g2]);
    assert!(out[0].outcome.entry().is_some() && out[2].outcome.entry().is_some());
    assert!(
        matches!(&out[1].outcome, AttachOutcome::Failed(e) if e.code == ErrorCode::InvalidRequest)
    );
}
