//! Critical pairing, admission and routing contracts (wire spec §§4.3, 5.4, 8–9).

#![expect(
    clippy::unwrap_used,
    reason = "session integration setup should fail immediately when an assertion or fixture is invalid"
)]

use std::{
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use fleet_relay::{
    DeviceId, DeviceInfo, DeviceKind, Identity, Platform, PublicKey,
    budget::Charge,
    codec::Value,
    envelope::{self, EnvelopeType, SessionId},
    handshake::{
        self, AuthRequest, AuthStage, Grant, Initiator, InitiatorWaitingForHello2, Purpose,
    },
    manager::{
        self, ConnectError, IncomingSession, MAX_SESSION_WRITE_BYTES, ManagerHandle,
        ManagerOptions, SecureSession,
    },
    message,
    pairing::{self, PairingSecret},
    relay::{self, RelayEvent, RelayHandle, RelayOptions, RelayStatus},
    rpc::{
        self, CloseReason, Handler, Inbound, RemoteError, RequestTimeout, RpcError, RpcHandle,
        RpcOptions, Transport,
    },
    session::{self, HostFeatures, HostInfo},
    testing::{
        controller::{Controller, ControllerEvent},
        stub_relay::StubRelay,
    },
};
use rustls::RootCertStore;
use serde_json::json;
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinHandle,
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const HOST_NAME: &str = "Desk";
const PAIRING_NAME: &str = "Test controller";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_pairing_by_code_returns_host_metadata_and_sas() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;

    let result = controller
        .pair_by_code(
            host.device.device_id.clone(),
            PAIRING_NAME,
            Platform::Darwin,
        )
        .await
        .unwrap();

    assert!(result.approved);
    assert_eq!(result.name, HOST_NAME);
    assert_eq!(result.platform, Platform::Linux);
    assert_eq!(result.sas.len(), 6);
    assert!(result.sas.bytes().all(|byte| byte.is_ascii_digit()));

    assert_eq!(
        host.last_pair_request().to_json(),
        json!({
            "kind": "browser", "name": PAIRING_NAME, "platform": "darwin"
        })
    );
    assert_eq!(
        host.rpc_calls(),
        [session::HELLO_METHOD.to_owned(), "pair.request".to_owned()]
    );

    let accepted = host.next_session().await;
    assert_eq!(accepted.purpose, Purpose::Pair);
    assert_eq!(
        accepted.grant.as_ref().map(|grant| grant.kind),
        Some(DeviceKind::Browser)
    );
    assert!(
        accepted
            .grant
            .as_ref()
            .is_some_and(|grant| grant.kind_authenticated)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_pairing_proof_is_bound_to_the_handshake_transcript() {
    let stub = StubRelay::start().await.unwrap();
    let secret = Arc::new(PairingSecret::from_bytes(&[0xa5; 32]).unwrap());
    let host = TestHost::start(&stub, Policy::allow(), Some(Arc::clone(&secret))).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;

    let result = controller
        .pair_by_proof(
            host.device.device_id.clone(),
            PAIRING_NAME,
            Platform::current(),
            &secret,
        )
        .await
        .unwrap();

    assert!(result.approved);
    let request = host.last_pair_request();
    let proof = request.get("proof").and_then(Value::as_str).unwrap();
    assert_eq!(proof.len(), 43);
    assert_eq!(
        request.to_json(),
        json!({
            "kind": "browser", "name": PAIRING_NAME,
            "platform": Platform::current().as_str(), "proof": proof
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_browser_pairing_proof_is_refused_without_falling_back_to_code() {
    let stub = StubRelay::start().await.unwrap();
    let expected_secret = Arc::new(PairingSecret::from_bytes(&[0x11; 32]).unwrap());
    let wrong_secret = PairingSecret::from_bytes(&[0x22; 32]).unwrap();
    let host = TestHost::start(&stub, Policy::allow(), Some(Arc::clone(&expected_secret))).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;

    let result = controller
        .pair_by_proof(
            host.device.device_id.clone(),
            PAIRING_NAME,
            Platform::current(),
            &wrong_secret,
        )
        .await
        .unwrap();

    assert!(!result.approved);
    assert!(host.last_pair_request().get("proof").is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_browser_control_negotiates_hello_and_round_trips_rpc_events() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let mut controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;

    let rpc = controller
        .connect_control(host.device.device_id.clone(), host.device.public_key)
        .await
        .unwrap();
    let response = rpc
        .request(
            "test.echo",
            Value::object([("message", Value::String("round trip".to_owned()))]),
            RequestTimeout::After(IO_TIMEOUT),
        )
        .await
        .unwrap();
    assert_eq!(
        response.get("message").and_then(Value::as_str),
        Some("round trip")
    );

    let hello_requests = host.hello_requests();
    assert_eq!(hello_requests.len(), 1);
    let browser_hello = &hello_requests[0];
    assert_eq!(
        browser_hello.to_json(),
        json!({
            "version": {"protocolVersion": 18, "appVersion": "browser-prototype"},
            "controller": {"kind": "browser", "minVersion": 18}
        })
    );

    let accepted = host.next_session().await;
    assert_eq!(accepted.purpose, Purpose::Control);
    assert_eq!(
        accepted.grant.as_ref().map(|grant| grant.kind),
        Some(DeviceKind::Browser)
    );

    let push = Value::object([
        ("channel", Value::String("test.channel".to_owned())),
        ("args", Value::Array(vec![Value::String("push".to_owned())])),
    ]);
    accepted.rpc.event("ipc.push", push.clone()).unwrap();
    let ended = Value::object([("reason", Value::String("disconnected".to_owned()))]);
    accepted.rpc.event("session.ended", ended.clone()).unwrap();
    assert_eq!(
        timeout(IO_TIMEOUT, controller.next_event()).await.unwrap(),
        Some(ControllerEvent::IpcPush(push))
    );
    assert_eq!(
        timeout(IO_TIMEOUT, controller.next_event()).await.unwrap(),
        Some(ControllerEvent::SessionEnded(ended))
    );
    rpc.close(CloseReason::Closed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mobile_control_echoes_the_host_version_on_its_second_hello() {
    let stub = StubRelay::start().await.unwrap();
    let host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Mobile).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;

    let rpc = controller
        .connect_control(host.device.device_id.clone(), host.device.public_key)
        .await
        .unwrap();

    let hello_requests = host.hello_requests();
    assert_eq!(hello_requests.len(), 2);
    assert_eq!(
        hello_requests[0].to_json(),
        json!({
            "version": {"protocolVersion": 7, "appVersion": "mobile-prototype"}
        })
    );
    assert_eq!(
        hello_requests[1].to_json(),
        json!({
            "version": {"protocolVersion": 18, "appVersion": "4.2.0-test"}
        })
    );
    assert_eq!(
        host.rpc_calls(),
        [
            session::HELLO_METHOD.to_owned(),
            session::HELLO_METHOD.to_owned()
        ]
    );
    rpc.close(CloseReason::Closed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hello1_and_hello3_refusal_text_reaches_the_controller_unchanged() {
    for (stage, expected) in [
        (AuthStage::Hello1, handshake::REFUSED_AT_HELLO1),
        (AuthStage::Hello3, handshake::REFUSED_AT_HELLO3),
    ] {
        let stub = StubRelay::start().await.unwrap();
        let host = TestHost::start(&stub, Policy::deny(stage), None).await;
        let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
        host.wait_for_peer(controller.device_id()).await;

        let result = controller
            .connect_raw(host.device.device_id.clone(), Purpose::Pair, None)
            .await;
        assert!(matches!(
            result,
            Err(ConnectError::PeerAborted(message)) if message == expected
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_authorization_after_timeout_or_peer_abort_cannot_create_a_session() {
    // The host's handshake deadline is short so the test need not wait out
    // Canopy's 15 s; the controller keeps the default and is abandoned.
    let host_timeout = Duration::from_secs(1);
    let stub = StubRelay::start().await.unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let mut host = TestHost::start_with(
        &stub,
        Policy::gate(AuthStage::Hello3, Arc::clone(&gate)),
        None,
        ManagerOptions {
            handshake_timeout: host_timeout,
            ..ManagerOptions::default()
        },
    )
    .await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    {
        let connect = controller.connect_raw(host.device.device_id.clone(), Purpose::Pair, None);
        tokio::pin!(connect);
        for expected in [AuthStage::Hello1, AuthStage::Hello3] {
            let stage = tokio::select! {
                stage = next_auth_stage(&mut host) => stage,
                result = &mut connect => panic!("connect completed before authorization: {result:?}"),
            };
            assert_eq!(stage, expected);
        }
        // Hold hello3's authorization past the host's deadline.
        tokio::select! {
            result = &mut connect => panic!("connect completed while authorization was held: {result:?}"),
            () = tokio::time::sleep(host_timeout * 2) => {}
        }
    }
    gate.add_permits(1);
    let fresh = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Pair, None)
        .await
        .unwrap();
    // A successful fresh handshake is a routing barrier after the old deadline.
    assert_eq!(host.next_session().await.session_id, fresh.session_id);
    assert!(host.sessions.try_recv().is_err());
    rpc::Transport::close(&fresh.secure_session, CloseReason::Closed);

    let gate = Arc::new(Semaphore::new(0));
    let mut host = TestHost::start(
        &stub,
        Policy::gate(AuthStage::Hello3, Arc::clone(&gate)),
        None,
    )
    .await;
    let mut peer = RawPeer::start(&stub, DeviceKind::Browser).await;
    let host_id = host.device.device_id.clone();
    host.wait_for_peer(&peer.device.device_id).await;
    let old = peer.begin(&host_id, Purpose::Pair, None);
    assert_eq!(next_auth_stage(&mut host).await, AuthStage::Hello1);
    let hello2 = peer.receive(&host_id, old.session_id).await;
    let (_, hello3) = old.waiting.on_hello2(&peer.identity, &hello2.body).unwrap();
    peer.send(&host_id, EnvelopeType::Hello3, &old.session_id, &hello3);
    assert_eq!(next_auth_stage(&mut host).await, AuthStage::Hello3);
    peer.relay
        .send(&host_id, envelope::abort(&old.session_id, "cancelled"))
        .unwrap();

    // Reuse the key immediately: the prior generation must never replace this one.
    let (waiting, hello1) = Initiator::start(
        &peer.identity,
        Purpose::Pair,
        old.session_id,
        &host_id,
        None,
    )
    .unwrap();
    peer.send(&host_id, EnvelopeType::Hello1, &old.session_id, &hello1);
    assert_eq!(next_auth_stage(&mut host).await, AuthStage::Hello1);
    gate.add_permits(2);
    let established = peer
        .finish(
            &host_id,
            RawPending {
                session_id: old.session_id,
                waiting,
            },
        )
        .await;
    assert_eq!(next_auth_stage(&mut host).await, AuthStage::Hello3);
    assert_eq!(host.next_session().await.session_id, established.session_id);
    assert!(host.sessions.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fifth_pending_handshake_is_aborted_with_the_admission_message() {
    let stub = StubRelay::start().await.unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let mut host = TestHost::start(
        &stub,
        Policy::gate(AuthStage::Hello1, Arc::clone(&gate)),
        None,
    )
    .await;
    let mut peer = RawPeer::start(&stub, DeviceKind::Browser).await;
    host.wait_for_peer(&peer.device.device_id).await;

    let mut pending = Vec::new();
    for _ in 0..4 {
        pending.push(peer.begin(&host.device.device_id, Purpose::Pair, None));
    }
    for _ in 0..4 {
        assert_eq!(next_auth_stage(&mut host).await, AuthStage::Hello1);
    }

    let fifth = peer.begin(&host.device.device_id, Purpose::Pair, None);
    let reply = peer.receive(&host.device.device_id, fifth.session_id).await;
    assert_eq!(reply.kind, EnvelopeType::Abort);
    assert_eq!(
        envelope::abort_message(&reply.body).as_deref(),
        Some("Too many connections with this device.")
    );

    peer.relay.shutdown();
    gate.add_permits(4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ninth_live_session_is_aborted_with_the_admission_message() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let mut peer = RawPeer::start(&stub, DeviceKind::Browser).await;
    host.wait_for_peer(&peer.device.device_id).await;
    let mut sessions = Vec::new();

    for _ in 0..8 {
        let pending = peer.begin(&host.device.device_id, Purpose::Pair, None);
        let session_id = pending.session_id;
        let established = peer.finish(&host.device.device_id, pending).await;
        assert_eq!(established.session_id, session_id);
        drop(established);

        let accepted = host.next_session().await;
        assert_eq!(accepted.session_id, session_id);
        sessions.push(accepted);
    }

    let ninth = peer.begin(&host.device.device_id, Purpose::Pair, None);
    let reply = peer.receive(&host.device.device_id, ninth.session_id).await;
    assert_eq!(reply.kind, EnvelopeType::Abort);
    assert_eq!(
        envelope::abort_message(&reply.body).as_deref(),
        Some("Too many connections with this device.")
    );
    drop(sessions);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_unknown_data_session_gets_one_unknown_session_abort_within_five_seconds() {
    let stub = StubRelay::start().await.unwrap();
    let host = TestHost::start(&stub, Policy::allow(), None).await;
    let mut peer = RawPeer::start(&stub, DeviceKind::Browser).await;
    let host_id = host.device.device_id.clone();
    host.wait_for_peer(&peer.device.device_id).await;
    let session_id = SessionId([0x5a; 16]);

    peer.send(&host_id, EnvelopeType::Data, &session_id, &[0x01]);
    let reply = peer.receive(&host_id, session_id).await;

    assert_eq!(reply.kind, EnvelopeType::Abort);
    assert_eq!(
        envelope::abort_message(&reply.body).as_deref(),
        Some(envelope::UNKNOWN_SESSION)
    );
    peer.send(&host_id, EnvelopeType::Data, &session_id, &[0x01]);
    peer.send(&host_id, EnvelopeType::Data, &session_id, &[0x01]);
    let barrier = SessionId([0x5b; 16]);
    peer.send(&host_id, EnvelopeType::Data, &barrier, &[0x01]);
    timeout(IO_TIMEOUT, async {
        loop {
            let Some(RelayEvent::Data { from, payload }) = peer.events.recv().await else {
                continue;
            };
            if from != host_id {
                continue;
            }
            let reply = envelope::decode(&payload).unwrap();
            assert_ne!(
                reply.session_id, session_id,
                "duplicate unknown-session abort"
            );
            if reply.session_id == barrier {
                break;
            }
        }
    })
    .await
    .unwrap();
}

fn client_tls_config() -> Arc<rustls::ClientConfig> {
    Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth(),
    )
}

fn make_device(identity: &Identity, name: &str, kind: Option<DeviceKind>) -> DeviceInfo {
    let public_key = *identity.public_key();
    DeviceInfo {
        device_id: public_key.device_id(),
        name: name.to_owned(),
        platform: Platform::current(),
        kind,
        app_version: "1.0.0-test".to_owned(),
        public_key,
        accepts_remote_control: true,
    }
}

fn make_identity() -> Arc<Identity> {
    let der = Identity::generate_pkcs8().unwrap();
    Arc::new(Identity::from_pkcs8(&der).unwrap())
}

struct Policy {
    deny: Option<AuthStage>,
    gate: Option<(AuthStage, Arc<Semaphore>)>,
}

impl Policy {
    fn allow() -> Self {
        Self {
            deny: None,
            gate: None,
        }
    }

    fn deny(stage: AuthStage) -> Self {
        Self {
            deny: Some(stage),
            gate: None,
        }
    }

    fn gate(stage: AuthStage, semaphore: Arc<Semaphore>) -> Self {
        Self {
            deny: None,
            gate: Some((stage, semaphore)),
        }
    }
}

#[tokio::test]
async fn a_long_message_queues_at_most_32_activity_hints() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    let sender = &host_session.transport;
    let requests = 64;
    send_requests(&raw, sender, requests, 0).await;
    // The event is sent as 80 fragments.
    let bytes = noise(80 * message::FRAGMENT_BODY_BYTES, 0x9e37_79b9);
    sender.send(&event("bulk", Value::Bytes(bytes))).unwrap();
    wait_for_len(&raw, requests + 33).await;
    assert_eq!(drain(&mut raw.inbound), [32, 1, 0, requests, 0, 0]);
    assert!(!raw.secure_session.is_closed());
}

/// Waits until `raw`'s queue holds `count` items, or the wait ends. It reads
/// nothing, so a later check sees every item that the queue took.
async fn wait_for_len(raw: &IncomingSession, count: usize) {
    let _ = timeout(IO_TIMEOUT, async {
        while raw.inbound.len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Sends requests `1..=count` from a raw host transport. After each batch it
/// waits until the controller's queue holds them, so the stub relay's
/// 256-frame queue per connection never fills.
async fn send_requests(raw: &IncomingSession, sender: &SecureSession, count: usize, queued: usize) {
    for n in 1..=count {
        sender.send(&request(n)).unwrap();
        if n % 64 == 0 || n == count {
            wait_until_queued(raw, queued + n).await;
        }
    }
}

fn request(id: usize) -> Value {
    Value::object([
        ("kind", Value::String("request".to_owned())),
        ("id", Value::Number(f64::from(u32::try_from(id).unwrap()))),
        ("method", Value::String("test.hold".to_owned())),
        ("params", Value::Undefined),
    ])
}

fn event(name: &str, payload: Value) -> Value {
    Value::object([
        ("kind", Value::String("event".to_owned())),
        ("name", Value::String(name.to_owned())),
        ("payload", payload),
    ])
}

/// Reads every queued item and counts each kind, in this order: `Activity`
/// hints, events, keepalives, requests, `session.ended` and RPC closes.
/// Requests must arrive in order, and `session.ended` before the RPC close.
fn drain(inbound: &mut mpsc::Receiver<Inbound>) -> [usize; 6] {
    let mut counts = [0; 6];
    while let Ok(item) = inbound.try_recv() {
        let Inbound::Message(value, _) = item else {
            assert_eq!(item, Inbound::Activity);
            counts[0] += 1;
            continue;
        };
        let name = value.get("name").and_then(Value::as_str);
        let kind = match value.get("kind").and_then(Value::as_str) {
            Some("event") if name == Some(rpc::KEEPALIVE_EVENT) => 2,
            Some("event") if name == Some(session::ENDED_EVENT) => 4,
            Some("event") => 1,
            Some("request") => {
                assert_eq!(value, request(counts[3] + 1));
                3
            }
            Some("close") => {
                assert_eq!(counts[4], 1, "session.ended did not come first");
                5
            }
            _ => panic!("unexpected message: {value:?}"),
        };
        counts[kind] += 1;
    }
    counts
}

/// A flood within the RPC layer's pending limit reaches a consumer that is
/// busy for a moment (a snapshot flood of 96 requests on a loaded
/// CI runner filled a 64-slot queue, and the session closed before the RPC
/// peer could answer `QUEUE_FULL`).
#[tokio::test]
async fn a_busy_consumer_keeps_its_session_within_the_pending_limit() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    // Three times the old queue, well within the pending limit.
    let requests = 3 * 64;
    // Busy: read nothing until every request waits in the queue.
    send_requests(&raw, &host_session.transport, requests, 0).await;
    assert_eq!(drain(&mut raw.inbound), [0, 0, 0, requests, 0, 0]);
    assert!(!raw.secure_session.is_closed());
}

/// Waits until `raw`'s inbound queue holds `count` items, reading none; fails
/// if the session closes first.
async fn wait_until_queued(raw: &IncomingSession, count: usize) {
    let filled = timeout(IO_TIMEOUT, async {
        while raw.inbound.len() < count && !raw.secure_session.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(filled.is_ok(), "the queue never held {count} items");
    assert!(
        !raw.secure_session.is_closed(),
        "a busy consumer lost its session"
    );
}

#[tokio::test]
async fn each_kind_of_message_keeps_its_own_slots() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    let sender = &host_session.transport;
    let bulk = noise(80 * message::FRAGMENT_BODY_BYTES, 11);
    sender.send(&event("bulk", Value::Bytes(bulk))).unwrap();
    for _ in 0..64 {
        sender.send(&event("tick", Value::Undefined)).unwrap();
    }
    let keepalive = event(rpc::KEEPALIVE_EVENT, Value::Undefined);
    for _ in 0..8 {
        sender.send(&keepalive).unwrap();
    }
    // 32 hints, 30 events and 1 keepalive stay queued.
    wait_until_queued(&raw, 63).await;
    send_requests(&raw, sender, rpc::MAX_PENDING, 63).await;
    let ended = event(session::ENDED_EVENT, Value::Undefined);
    sender.send(&ended).unwrap();
    sender
        .send(&Value::object([
            ("kind", Value::String("close".to_owned())),
            ("reason", Value::String("closed".to_owned())),
        ]))
        .unwrap();
    wait_until_queued(&raw, 63 + rpc::MAX_PENDING + 2).await;
    assert_eq!(drain(&mut raw.inbound), [32, 30, 1, rpc::MAX_PENDING, 1, 1]);
    assert!(!raw.secure_session.is_closed());
    sender.close(CloseReason::Closed);
    assert_eq!(
        timeout(IO_TIMEOUT, raw.inbound.recv()).await.unwrap(),
        Some(Inbound::Closed(CloseReason::PeerClosed))
    );
}

#[tokio::test]
async fn a_conforming_burst_does_not_close_the_session() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    let sender = &host_session.transport;
    // A bulk event (32 hints), requests with 29 events and 1 keepalive, then `session.ended`.
    let mut sent: Vec<Value> = (1..=rpc::MAX_PENDING).map(request).collect();
    for n in (1..=29_u32).rev() {
        let named = event(&format!("e{n}"), Value::from(n));
        sent.insert(34 * n as usize + 38, named);
    }
    sent.insert(500, event(rpc::KEEPALIVE_EVENT, Value::Undefined));
    sent.push(event(session::ENDED_EVENT, Value::Undefined));
    let bulk = noise(80 * message::FRAGMENT_BODY_BYTES, 7);
    sent.insert(0, event("bulk", Value::Bytes(bulk)));
    sender.send(&sent[0]).unwrap();
    wait_for_len(&raw, 33).await;
    let queued = raw.inbound.len();
    for (n, message) in sent[1..].iter().enumerate() {
        sender.send(message).unwrap();
        if n % 64 == 63 {
            wait_until_queued(&raw, queued + n + 1).await;
        }
    }
    wait_for_len(&raw, queued + sent.len() - 1).await;
    let (mut received, mut hints) = (Vec::new(), 0);
    while let Ok(item) = raw.inbound.try_recv() {
        match item {
            Inbound::Message(value, _) => received.push(value),
            _ => hints += 1,
        }
    }
    assert_eq!(hints, 32);
    assert_eq!(received, sent);
    assert!(!raw.secure_session.is_closed());
}

/// A peer further ahead of its consumer than the inbound queue holds is still
/// closed at once.
#[tokio::test]
async fn a_consumer_further_behind_than_its_queue_is_closed_at_once() {
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    let sender = &host_session.transport;
    send_requests(&raw, sender, rpc::MAX_PENDING, 0).await;
    sender.send(&request(rpc::MAX_PENDING + 1)).unwrap();
    // Read nothing until it closes: reading would free the queue.
    assert!(
        timeout(IO_TIMEOUT, async {
            while !raw.secure_session.is_closed() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok(),
        "a full inbound queue did not close the session"
    );
    let closed = loop {
        match timeout(IO_TIMEOUT, raw.inbound.recv()).await.unwrap() {
            Some(Inbound::Closed(reason)) => break reason,
            Some(_) => {}
            None => panic!("inbound ended without a close"),
        }
    };
    assert_eq!(closed, CloseReason::TransportError);
}

/// A reply to a request that this side sent has a slot of its own: it
/// arrives also when the peer's requests fill their slots.
#[tokio::test]
async fn a_reply_is_admitted_when_the_request_class_is_full() {
    let stub = StubRelay::start().await.unwrap();
    let (host, _controller, mut raw, host_session) = raw_session(&stub).await;
    let _peer = send_held_request(&raw, &host).await;
    let sender = &host_session.transport;
    send_requests(&raw, sender, rpc::MAX_PENDING, 0).await;
    sender.send(&response(1)).unwrap();
    wait_until_queued(&raw, rpc::MAX_PENDING + 1).await;
    let mut last = None;
    while let Ok(Inbound::Message(value, _)) = raw.inbound.try_recv() {
        last = Some(value);
    }
    assert_eq!(last, Some(response(1)));
    assert!(!raw.secure_session.is_closed());
}

/// A reply without a reservation, and a second copy of a reply, are dropped
/// and take no slot.
#[tokio::test]
async fn a_reply_without_a_reservation_takes_no_slot() {
    let stub = StubRelay::start().await.unwrap();
    let (host, _controller, mut raw, host_session) = raw_session(&stub).await;
    let _peer = send_held_request(&raw, &host).await;
    for message in [response(7), response(1), response(1), request(1)] {
        host_session.transport.send(&message).unwrap();
    }
    // Messages arrive in order: the request comes after every reply.
    wait_until_queued(&raw, 2).await;
    let mut received = Vec::new();
    while let Ok(Inbound::Message(value, _)) = raw.inbound.try_recv() {
        received.push(value);
    }
    assert_eq!(received, [response(1), request(1)]);
    assert!(!raw.secure_session.is_closed());
}

/// A message that the RPC parser refuses reaches the parser when the reply slots are full.
#[tokio::test]
async fn a_message_that_the_parser_refuses_reaches_it_when_the_reply_slots_are_full() {
    let stub = StubRelay::start().await.unwrap();
    let (_host, _controller, raw, host_session) = raw_session(&stub).await;
    let (peer, _keep) = requesting_peer(&raw);
    // The host answers each unknown method at once.
    for batch in 1..=rpc::MAX_PENDING / 64 {
        for _ in 0..64 {
            let peer = peer.clone();
            tokio::spawn(async move {
                peer.request("test.unknown", Value::Undefined, RequestTimeout::Never)
                    .await
            });
        }
        wait_until_queued(&raw, batch * 64).await;
    }
    let malformed = Value::object([
        ("kind", Value::String("response".to_owned())),
        ("id", Value::Number(1.0)),
    ]);
    host_session.transport.send(&malformed).unwrap();
    // Read nothing until it is queued: reading would free a slot.
    wait_until_queued(&raw, rpc::MAX_PENDING + 1).await;
    let parser = rpc::spawn(
        raw.secure_session,
        raw.inbound,
        NoRequests,
        RpcOptions::default(),
    );
    assert_eq!(
        timeout(IO_TIMEOUT, parser.closed()).await.unwrap(),
        CloseReason::ProtocolError
    );
}

/// Starts a host and a raw controller session to it. Keep the controller:
/// the session ends with it.
async fn raw_session(stub: &StubRelay) -> (TestHost, Controller, IncomingSession, HostSession) {
    let mut host = TestHost::start(stub, Policy::allow(), None).await;
    let controller = Controller::new(stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let host_session = host.next_session().await;
    (host, controller, raw, host_session)
}

type Peer = (RpcHandle, mpsc::Sender<Inbound>);

/// An RPC peer that sends requests through `raw`'s session but reads from a
/// channel of its own, so the test reads `raw`'s queue. Keep the sender: the
/// peer closes the session when its channel ends.
fn requesting_peer(raw: &IncomingSession) -> Peer {
    let (keep, inbound) = mpsc::channel(1);
    let options = RpcOptions::default();
    let peer = rpc::spawn(raw.secure_session.clone(), inbound, NoRequests, options);
    (peer, keep)
}

/// Sends request 1 (`test.hold`, never answered by the host) from a
/// [`requesting_peer`], and waits until the host has it.
async fn send_held_request(raw: &IncomingSession, host: &TestHost) -> Peer {
    let (peer, keep) = requesting_peer(raw);
    let request = peer.clone();
    tokio::spawn(async move {
        request
            .request("test.hold", Value::Undefined, RequestTimeout::Never)
            .await
    });
    timeout(IO_TIMEOUT, async {
        while !host.rpc_calls().iter().any(|method| method == "test.hold") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    (peer, keep)
}

fn response(id: u32) -> Value {
    Value::object([
        ("kind", Value::String("response".to_owned())),
        ("id", Value::Number(f64::from(id))),
        ("ok", Value::Bool(true)),
        ("value", Value::Undefined),
    ])
}

struct NoRequests;

impl Handler for NoRequests {
    async fn request(&self, method: String, _params: Value) -> Result<Value, RemoteError> {
        tokio::task::yield_now().await;
        Err(RemoteError::unknown_method(&method))
    }

    fn event(&self, _name: String, _payload: Value) {}
}

/// Incompressible bytes, so a message's size on the wire is its size.
fn noise(len: usize, mut state: u32) -> Vec<u8> {
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[tokio::test]
async fn compressed_requests_to_a_stalled_host_stop_at_the_session_budget() {
    const MIB: usize = 1024 * 1024;
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start_with(
        &stub,
        Policy::allow(),
        None,
        ManagerOptions {
            session_memory: 8 * MIB,
            ..ManagerOptions::default()
        },
    )
    .await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut raw = controller
        .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
        .await
        .unwrap();
    let _host_session = host.next_session().await;
    // Each request is 1 MiB of zeros, a few KiB on the wire. Its handler never
    // finishes, so the host keeps each one it accepts charged.
    for id in 1..=24 {
        let request = Value::object([
            ("kind", Value::String("request".to_owned())),
            ("id", Value::Number(f64::from(id))),
            ("method", Value::String("test.hold".to_owned())),
            ("params", Value::Bytes(vec![0; MIB])),
        ]);
        if Transport::send(&raw.secure_session, &request).is_err() {
            break;
        }
    }
    // Several are accepted and held; one more would take the host past 8 MiB,
    // so it closes the session.
    let closed = loop {
        match timeout(IO_TIMEOUT, raw.inbound.recv()).await.unwrap() {
            Some(Inbound::Closed(reason)) => break reason,
            Some(_) => {}
            None => panic!("inbound ended without a close"),
        }
    };
    assert_eq!(closed, CloseReason::PeerClosed);
    let held = host
        .rpc_calls
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|method| *method == "test.hold")
        .count();
    assert!((2..24).contains(&held), "{held} requests held");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_relay_queue_refuses_messages_without_closing_sessions() {
    const MIB: usize = 1024 * 1024;
    let stub = StubRelay::start().await.unwrap();
    let mut host = TestHost::start(&stub, Policy::allow(), None).await;
    let controller = Controller::new(&stub, DeviceKind::Browser).await.unwrap();
    host.wait_for_peer(controller.device_id()).await;
    let mut sessions = Vec::new();
    for _ in 0..2 {
        sessions.push(
            controller
                .connect_raw(host.device.device_id.clone(), Purpose::Control, None)
                .await
                .unwrap(),
        );
    }
    let filler = host.next_session().await;
    let other = host.next_session().await;
    // The stub stops reading the host, so the host's 64 MiB queue fills.
    stub.pause_reading(&host.device.device_id, true);
    let chunk = noise(MIB, 0x9e37_79b9);
    // Accepted requests never finish (`test.hold`), so the first to finish
    // is the one the full queue refused.
    let mut attempts = tokio::task::JoinSet::new();
    for _ in 0..80 {
        let rpc = filler.rpc.clone();
        let params = Value::Bytes(chunk.clone());
        attempts.spawn(async move {
            rpc.request("test.hold", params, RequestTimeout::Never)
                .await
        });
    }
    let first = timeout(IO_TIMEOUT, attempts.join_next())
        .await
        .expect("the relay queue never filled")
        .unwrap()
        .unwrap();
    let Err(RpcError::Remote(error)) = first else {
        panic!("expected queue_full, got {first:?}");
    };
    assert_eq!(error.code.as_deref(), Some(rpc::codes::QUEUE_FULL));
    // Neither the session that filled it nor the other one closed.
    other.rpc.event("test.ping", Value::Null).unwrap();
    for session in [&filler, &other] {
        assert!(
            timeout(Duration::from_millis(200), session.rpc.closed())
                .await
                .is_err()
        );
    }
    for session in &sessions {
        assert!(!session.secure_session.is_closed());
    }
    // A message over the per-session cap is refused whole, before the queue.
    let oversized = Value::Bytes(vec![0; MAX_SESSION_WRITE_BYTES + 1]);
    assert_eq!(
        other
            .rpc
            .request("test.echo", oversized, RequestTimeout::Never)
            .await,
        Err(RpcError::Unencodable)
    );
    assert!(
        timeout(Duration::from_millis(200), other.rpc.closed())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_refused_request_keeps_no_reply_reservation() {
    let stub = StubRelay::start().await.unwrap();
    let (_host, controller, mut raw, host_session) = raw_session(&stub).await;
    stub.pause_reading(controller.device_id(), true);
    let request = Value::object([
        ("kind", Value::from("request")),
        ("id", Value::Number(77.0)),
        ("method", Value::from("test.hold")),
        ("params", Value::Bytes(noise(1024 * 1024, 0x9e37_79b9))),
    ]);
    let transport = &raw.secure_session;
    let refusal = (0..80).find_map(|_| transport.send(&request).err());
    assert_eq!(refusal, Some(rpc::SendError::Busy));
    assert_eq!(
        transport.send_request(77, &request),
        Err(rpc::SendError::Busy)
    );
    let marker = event("test.marker", Value::Null);
    host_session.transport.send(&response(77)).unwrap();
    host_session.transport.send(&marker).unwrap();
    wait_until_queued(&raw, 1).await;
    let first = raw.inbound.try_recv().unwrap();
    assert_eq!(first, Inbound::Message(marker, Charge::none()));
    assert!(!raw.secure_session.is_closed());
}

struct TestHost {
    device: DeviceInfo,
    _identity: Arc<Identity>,
    relay: RelayHandle,
    manager: ManagerHandle,
    sessions: mpsc::Receiver<HostSession>,
    auth_calls: mpsc::Receiver<AuthStage>,
    pair_requests: Arc<Mutex<Vec<Value>>>,
    rpc_calls: Arc<Mutex<Vec<String>>>,
    hello_requests: Arc<Mutex<Vec<Value>>>,
    accept_task: JoinHandle<()>,
}

struct HostSession {
    rpc: RpcHandle,
    transport: SecureSession,
    session_id: SessionId,
    purpose: Purpose,
    grant: Option<Grant>,
}

impl TestHost {
    async fn start(
        stub: &StubRelay,
        policy: Policy,
        expected_secret: Option<Arc<PairingSecret>>,
    ) -> Self {
        Self::start_with(stub, policy, expected_secret, ManagerOptions::default()).await
    }

    async fn start_with(
        stub: &StubRelay,
        policy: Policy,
        expected_secret: Option<Arc<PairingSecret>>,
        options: ManagerOptions,
    ) -> Self {
        let identity = make_identity();
        let device = make_device(&identity, HOST_NAME, None);
        let token_source = stub.token_source(&device.device_id, None);
        let (relay, events) = relay::connect(
            RelayOptions {
                tls: client_tls_config(),
                allow_loopback: true,
                device: device.clone(),
            },
            token_source,
        );
        let (auth_calls_tx, auth_calls) = mpsc::channel(64);
        let (manager, mut incoming) = manager::spawn(
            Arc::clone(&identity),
            relay.clone(),
            events,
            TestAuthorizer {
                policy,
                calls: auth_calls_tx,
            },
            options,
        );
        timeout(IO_TIMEOUT, wait_manager_ready(&manager))
            .await
            .unwrap();

        let (sessions_tx, sessions) = mpsc::channel(32);
        let pair_requests = Arc::new(Mutex::new(Vec::new()));
        let rpc_calls = Arc::new(Mutex::new(Vec::new()));
        let hello_requests = Arc::new(Mutex::new(Vec::new()));
        let host_info = Arc::new(host_info());
        let request_log = Arc::clone(&pair_requests);
        let call_log = Arc::clone(&rpc_calls);
        let hello_log = Arc::clone(&hello_requests);
        let accept_task = tokio::spawn(async move {
            while let Some(incoming) = incoming.recv().await {
                let session_id = incoming.session_id;
                let purpose = incoming.purpose;
                let grant = incoming.grant.clone();
                let handler = HostRpcHandler::from_incoming(
                    &incoming,
                    Arc::clone(&host_info),
                    expected_secret.clone(),
                    Arc::clone(&request_log),
                    Arc::clone(&call_log),
                    Arc::clone(&hello_log),
                );
                let transport = incoming.secure_session.clone();
                let rpc = rpc::spawn(
                    incoming.secure_session,
                    incoming.inbound,
                    handler,
                    RpcOptions::default(),
                );
                if sessions_tx
                    .send(HostSession {
                        rpc,
                        transport,
                        session_id,
                        purpose,
                        grant,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        Self {
            device,
            _identity: identity,
            relay,
            manager,
            sessions,
            auth_calls,
            pair_requests,
            rpc_calls,
            hello_requests,
            accept_task,
        }
    }

    async fn wait_for_peer(&self, peer: &DeviceId) {
        timeout(IO_TIMEOUT, async {
            loop {
                if self
                    .manager
                    .peers()
                    .iter()
                    .any(|device| &device.device_id == peer)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn next_session(&mut self) -> HostSession {
        let session = timeout(IO_TIMEOUT, self.sessions.recv()).await.unwrap();
        let Some(session) = session else {
            panic!("host session receiver closed");
        };
        session
    }

    fn last_pair_request(&self) -> Value {
        let requests = self
            .pair_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(request) = requests.last() else {
            panic!("pair.request was not recorded");
        };
        request.clone()
    }

    fn rpc_calls(&self) -> Vec<String> {
        self.rpc_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn hello_requests(&self) -> Vec<Value> {
        self.hello_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for TestHost {
    fn drop(&mut self) {
        self.manager.shutdown();
        self.relay.shutdown();
        self.accept_task.abort();
    }
}

struct TestAuthorizer {
    policy: Policy,
    calls: mpsc::Sender<AuthStage>,
}

impl handshake::Authorizer for TestAuthorizer {
    fn authorize(&self, request: AuthRequest<'_>) -> impl Future<Output = Option<Grant>> + Send {
        let stage = request.stage;
        let mut grant = Grant {
            kind: request
                .presence
                .device
                .map_or(DeviceKind::Desktop, DeviceInfo::kind),
            kind_authenticated: request.presence.relay_binds_kind
                && request.presence.device.is_some(),
            delegated: None,
        };
        let deny = self.policy.deny == Some(stage) && stage == AuthStage::Hello1;
        if self.policy.deny == Some(AuthStage::Hello3) && stage == AuthStage::Hello3 {
            // A grant changed during the handshake must be refused like a revocation.
            grant.kind_authenticated = !grant.kind_authenticated;
        }
        let gate = self
            .policy
            .gate
            .as_ref()
            .filter(|(gate_stage, _)| *gate_stage == stage)
            .map(|(_, semaphore)| Arc::clone(semaphore));
        let calls = self.calls.clone();
        async move {
            let _ = calls.try_send(stage);
            if let Some(gate) = gate {
                let permit = gate.acquire_owned().await.ok()?;
                permit.forget();
            }
            (!deny).then_some(grant)
        }
    }
}

struct HostRpcHandler {
    purpose: Purpose,
    transcript: [u8; 32],
    grant: Option<Grant>,
    host: Arc<HostInfo>,
    expected_secret: Option<Arc<PairingSecret>>,
    pair_requests: Arc<Mutex<Vec<Value>>>,
    rpc_calls: Arc<Mutex<Vec<String>>>,
    hello_requests: Arc<Mutex<Vec<Value>>>,
}

impl HostRpcHandler {
    fn from_incoming(
        incoming: &IncomingSession,
        host: Arc<HostInfo>,
        expected_secret: Option<Arc<PairingSecret>>,
        pair_requests: Arc<Mutex<Vec<Value>>>,
        rpc_calls: Arc<Mutex<Vec<String>>>,
        hello_requests: Arc<Mutex<Vec<Value>>>,
    ) -> Self {
        Self {
            purpose: incoming.purpose,
            transcript: incoming.transcript,
            grant: incoming.grant.clone(),
            host,
            expected_secret,
            pair_requests,
            rpc_calls,
            hello_requests,
        }
    }
}

impl Handler for HostRpcHandler {
    fn request(
        &self,
        method: String,
        params: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
        self.rpc_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(method.clone());
        if method == session::HELLO_METHOD {
            self.hello_requests
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(params.clone());
        }
        let result = match method.as_str() {
            session::HELLO_METHOD => match self.purpose {
                Purpose::Pair => session::pairing_hello(&params, &self.host),
                Purpose::Control => self
                    .grant
                    .as_ref()
                    .map(|grant| session::negotiate(&params, grant.kind, &self.host))
                    .ok_or_else(|| {
                        RemoteError::new(
                            fleet_relay::rpc::codes::CONTROLLER_REFUSED,
                            "The controller profile does not match this device.",
                        )
                    })
                    .and_then(|result| result.map(|(hello, _)| hello)),
            },
            "pair.request" => {
                self.pair_requests
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(params.clone());
                let proof = params.get("proof").and_then(Value::as_str);
                let approved = match (proof, self.expected_secret.as_deref(), self.grant.as_ref()) {
                    (Some(proof), Some(secret), Some(grant)) => {
                        grant.kind_authenticated
                            && pairing::verify_proof(secret, &self.transcript, proof)
                    }
                    (None, None, Some(_)) => true,
                    _ => false,
                };
                Ok(Value::object([
                    ("approved", Value::Bool(approved)),
                    ("name", Value::String(self.host.name.clone())),
                    (
                        "platform",
                        Value::String(self.host.platform.as_str().to_owned()),
                    ),
                ]))
            }
            "test.echo" | "test.hold" => Ok(params),
            "ipc.invoke" => Ok(Value::object([
                ("ok", Value::Bool(true)),
                ("params", params),
            ])),
            _ => Err(RemoteError::unknown_method(&method)),
        };
        let hold = method == "test.hold";
        async move {
            if hold {
                std::future::pending::<()>().await;
            }
            result
        }
    }

    fn event(&self, _name: String, _payload: Value) {}
}

fn host_info() -> HostInfo {
    HostInfo {
        name: HOST_NAME.to_owned(),
        platform: Platform::Linux,
        app_version: "4.2.0-test".to_owned(),
        protocol_version: 18,
        features: HostFeatures {
            controller_profiles: true,
            pairing_proof: true,
            hosted_delegation: true,
            pair_revoke: true,
        },
    }
}

async fn wait_manager_ready(manager: &ManagerHandle) {
    while !manager.presence().ready {
        tokio::task::yield_now().await;
    }
}

async fn next_auth_stage(host: &mut TestHost) -> AuthStage {
    let stage = timeout(IO_TIMEOUT, host.auth_calls.recv()).await.unwrap();
    let Some(stage) = stage else {
        panic!("authorization stream closed");
    };
    stage
}

struct RawPeer {
    identity: Arc<Identity>,
    device: DeviceInfo,
    relay: RelayHandle,
    events: mpsc::Receiver<RelayEvent>,
}

struct RawPending {
    session_id: SessionId,
    waiting: InitiatorWaitingForHello2,
}

struct RawEnvelope {
    kind: EnvelopeType,
    body: Vec<u8>,
}

impl RawPeer {
    async fn start(stub: &StubRelay, kind: DeviceKind) -> Self {
        let identity = make_identity();
        let device = make_device(&identity, "Raw controller", Some(kind));
        let token_source = stub.token_source(&device.device_id, Some(kind));
        let (relay, mut events) = relay::connect(
            RelayOptions {
                tls: client_tls_config(),
                allow_loopback: true,
                device: device.clone(),
            },
            token_source,
        );
        let mut status = relay.status();
        timeout(IO_TIMEOUT, async {
            loop {
                if *status.borrow() == RelayStatus::Connected {
                    break;
                }
                assert!(status.changed().await.is_ok(), "relay status closed");
            }
        })
        .await
        .unwrap();
        timeout(IO_TIMEOUT, async {
            loop {
                match events.recv().await {
                    Some(RelayEvent::Ready { .. }) => break,
                    Some(_) => {}
                    None => panic!("raw controller relay event stream closed"),
                }
            }
        })
        .await
        .unwrap();
        Self {
            identity,
            device,
            relay,
            events,
        }
    }

    fn begin(&self, host: &DeviceId, purpose: Purpose, pin: Option<PublicKey>) -> RawPending {
        let session_id = SessionId::random().unwrap();
        let (waiting, hello1) =
            Initiator::start(&self.identity, purpose, session_id, host, pin).unwrap();
        self.send(host, EnvelopeType::Hello1, &session_id, &hello1);
        RawPending {
            session_id,
            waiting,
        }
    }

    async fn finish(&mut self, host: &DeviceId, pending: RawPending) -> handshake::Established {
        let hello2 = self.receive(host, pending.session_id).await;
        assert_eq!(hello2.kind, EnvelopeType::Hello2);
        let (waiting, hello3) = pending
            .waiting
            .on_hello2(&self.identity, &hello2.body)
            .unwrap();
        self.send(host, EnvelopeType::Hello3, &pending.session_id, &hello3);
        let hello4 = self.receive(host, pending.session_id).await;
        assert_eq!(hello4.kind, EnvelopeType::Hello4);
        waiting.on_hello4(&hello4.body).unwrap()
    }

    fn send(&self, host: &DeviceId, kind: EnvelopeType, session_id: &SessionId, body: &[u8]) {
        self.relay
            .send(host, envelope::encode(kind, session_id, body))
            .unwrap();
    }

    async fn receive(&mut self, host: &DeviceId, session_id: SessionId) -> RawEnvelope {
        timeout(IO_TIMEOUT, async {
            loop {
                let Some(event) = self.events.recv().await else {
                    panic!("raw controller relay event stream closed");
                };
                let RelayEvent::Data { from, payload } = event else {
                    continue;
                };
                if &from != host {
                    continue;
                }
                let Some(envelope) = envelope::decode(&payload) else {
                    continue;
                };
                if envelope.session_id == session_id {
                    break RawEnvelope {
                        kind: envelope.kind,
                        body: envelope.body.to_vec(),
                    };
                }
            }
        })
        .await
        .unwrap()
    }
}

impl Drop for RawPeer {
    fn drop(&mut self) {
        self.relay.shutdown();
    }
}
