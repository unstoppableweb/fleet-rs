#![expect(
    clippy::unwrap_used,
    reason = "relay integration setup should fail immediately when its fixture or assertion is invalid"
)]

use std::{future::Future, sync::Arc, time::Duration};

use fleet_relay::{
    DeviceId, DeviceInfo, DeviceKind, Identity, Platform,
    relay::{
        DisconnectReason, EVENT_CAPACITY, RelayError, RelayEvent, RelayOptions, RelayStatus,
        RelayToken, SUBPROTOCOL, TOKEN_SUBPROTOCOL_PREFIX, TokenSource, connect,
    },
    testing::stub_relay::StubRelay,
};
use futures::{SinkExt as _, StreamExt as _};
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
};
use serde_json::{Value, json};
use tokio::sync::mpsc::Receiver;
use tokio::{net::TcpStream, time::timeout};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        client::IntoClientRequest as _,
        handshake::client::Response,
        http::{HeaderValue, StatusCode, header::SEC_WEBSOCKET_PROTOCOL},
        protocol::{CloseFrame, Message},
    },
};

type RawSocket = WebSocketStream<TcpStream>;

const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn identity() -> Identity {
    let der = Identity::generate_pkcs8().unwrap();
    Identity::from_pkcs8(&der).unwrap()
}

fn device(identity: &Identity, name: &str, kind: Option<DeviceKind>) -> DeviceInfo {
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

fn request(
    token: &RelayToken,
    path: &str,
    protocols: Option<&str>,
) -> tokio_tungstenite::tungstenite::http::Request<()> {
    let url = format!("{}{path}", token.relay_url);
    let mut request = url.into_client_request().unwrap();
    if let Some(protocols) = protocols {
        request.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(protocols).unwrap(),
        );
    }
    request
}

fn protocols(token: &RelayToken) -> String {
    format!(
        "{SUBPROTOCOL}, {TOKEN_SUBPROTOCOL_PREFIX}{}",
        token.token.as_str()
    )
}

async fn open(token: &RelayToken) -> (RawSocket, Response) {
    let request = request(token, "/v2/connect", Some(&protocols(token)));
    client_async(request, loopback_stream(token).await)
        .await
        .unwrap()
}

async fn loopback_stream(token: &RelayToken) -> TcpStream {
    let authority = token.relay_url.strip_prefix("ws://").unwrap();
    let (_, port) = authority.rsplit_once(':').unwrap();
    TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap()))
        .await
        .unwrap()
}

async fn json_message<S>(socket: &mut WebSocketStream<S>) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    timeout(IO_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    break serde_json::from_str(text.as_ref()).unwrap();
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => panic!("WebSocket read failed: {error}"),
                None => panic!("relay closed before the expected text frame"),
            }
        }
    })
    .await
    .unwrap()
}

async fn relay_event<F>(events: &mut Receiver<RelayEvent>, predicate: F) -> RelayEvent
where
    F: Fn(&RelayEvent) -> bool,
{
    timeout(IO_TIMEOUT, async {
        loop {
            let Some(event) = events.recv().await else {
                panic!("relay event stream ended before the expected event");
            };
            if predicate(&event) {
                break event;
            }
        }
    })
    .await
    .unwrap()
}

struct RelayUrlOverride<T> {
    source: T,
    relay_url: String,
}

impl<T: TokenSource> TokenSource for RelayUrlOverride<T> {
    fn mint(&self) -> impl Future<Output = Result<RelayToken, RelayError>> + Send {
        let source = &self.source;
        let relay_url = self.relay_url.clone();
        async move {
            let mut token = source.mint().await?;
            token.relay_url = relay_url;
            Ok(token)
        }
    }
}

fn relay_options(device: DeviceInfo, tls: Arc<rustls::ClientConfig>) -> RelayOptions {
    RelayOptions {
        tls,
        allow_loopback: true,
        device,
    }
}

fn client_tls_config(roots: RootCertStore) -> Arc<rustls::ClientConfig> {
    Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    )
}

async fn upgrade_status(request: tokio_tungstenite::tungstenite::http::Request<()>) -> StatusCode {
    let uri = request.uri().authority().unwrap().as_str();
    let token = RelayToken {
        token: String::new().into(),
        relay_url: format!("ws://{uri}"),
    };
    match client_async(request, loopback_stream(&token).await).await {
        Ok((mut socket, _)) => {
            let _ = socket.close(None).await;
            panic!("relay accepted a refused WebSocket upgrade");
        }
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => response.status(),
        Err(error) => panic!("unexpected WebSocket handshake error: {error}"),
    }
}

async fn assert_unauthorized<S>(socket: &mut WebSocketStream<S>, message: &str)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    assert_eq!(
        json_message(socket).await,
        json!({
            "type": "error",
            "code": "unauthorized",
            "message": message
        })
    );
    let close = timeout(IO_TIMEOUT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(CloseFrame { code, .. })) = close else {
        panic!("relay did not close an unauthorized socket");
    };
    assert_eq!(code, 4401_u16.into());
}

async fn assert_close_code<S>(socket: &mut WebSocketStream<S>, expected: u16)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let close = timeout(IO_TIMEOUT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(CloseFrame { code, .. })) = close else {
        panic!("relay did not close the socket");
    };
    assert_eq!(code, expected.into());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_upgrade_and_hello_enforce_path_protocol_token_key_and_kind() {
    let relay = StubRelay::start().await.unwrap();
    let host_identity = identity();
    let other_identity = identity();
    let host = device(&host_identity, "Host", None);
    let valid_token = relay.token(&host.device_id, None);

    assert_eq!(
        upgrade_status(request(
            &valid_token,
            "/wrong-path",
            Some(&protocols(&valid_token)),
        ))
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        upgrade_status(request(&valid_token, "/v2/connect", None)).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        upgrade_status(request(&valid_token, "/v2/connect", Some(SUBPROTOCOL),)).await,
        StatusCode::BAD_REQUEST
    );
    let duplicate_tokens =
        format!("{SUBPROTOCOL}, {TOKEN_SUBPROTOCOL_PREFIX}one, {TOKEN_SUBPROTOCOL_PREFIX}two");
    assert_eq!(
        upgrade_status(request(
            &valid_token,
            "/v2/connect",
            Some(&duplicate_tokens),
        ))
        .await,
        StatusCode::BAD_REQUEST
    );
    let first_token_header = format!("{SUBPROTOCOL}, {TOKEN_SUBPROTOCOL_PREFIX}one");
    let mut duplicate_token_headers =
        request(&valid_token, "/v2/connect", Some(&first_token_header));
    assert!(duplicate_token_headers.headers_mut().append(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{TOKEN_SUBPROTOCOL_PREFIX}two")).unwrap(),
    ));
    assert_eq!(
        upgrade_status(duplicate_token_headers).await,
        StatusCode::BAD_REQUEST
    );
    let unknown_token = RelayToken {
        token: "not-minted-here".to_owned().into(),
        relay_url: valid_token.relay_url.clone(),
    };
    assert_eq!(
        upgrade_status(request(
            &unknown_token,
            "/v2/connect",
            Some(&protocols(&unknown_token)),
        ))
        .await,
        StatusCode::UNAUTHORIZED
    );

    let mut wrong_key = serde_json::to_value(device(&other_identity, "Wrong key", None)).unwrap();
    wrong_key["deviceId"] = json!(host_identity.device_id().as_str());
    let mut wrong_key_socket = open(&valid_token).await.0;
    wrong_key_socket
        .send(Message::Text(
            json!({"type":"hello", "device":wrong_key})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    assert_unauthorized(
        &mut wrong_key_socket,
        "The relay token does not match this device.",
    )
    .await;

    let mobile_token = relay.token(&host.device_id, Some(DeviceKind::Mobile));
    let mut wrong_kind_socket = open(&mobile_token).await.0;
    wrong_kind_socket
        .send(Message::Text(
            json!({"type":"hello", "device":host}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_unauthorized(
        &mut wrong_kind_socket,
        "The relay token does not match this device kind.",
    )
    .await;

    let client_tls = client_tls_config(RootCertStore::empty());
    let mut wrong_key_device = device(&other_identity, "Wrong key", None);
    wrong_key_device.device_id = host.device_id.clone();
    let (wrong_key_handle, mut wrong_key_events) = connect(
        relay_options(wrong_key_device, Arc::clone(&client_tls)),
        relay.token_source(&host.device_id, None),
    );
    assert_eq!(
        relay_event(&mut wrong_key_events, |event| matches!(
            event,
            RelayEvent::Disconnected(_)
        ))
        .await,
        RelayEvent::Disconnected(DisconnectReason::Unauthorized)
    );
    wrong_key_handle.shutdown();

    let wrong_kind_device = device(&host_identity, "Wrong kind", Some(DeviceKind::Mobile));
    let (wrong_kind_handle, mut wrong_kind_events) = connect(
        relay_options(wrong_kind_device, client_tls),
        relay.token_source(&host.device_id, None),
    );
    assert_eq!(
        relay_event(&mut wrong_kind_events, |event| matches!(
            event,
            RelayEvent::Disconnected(_)
        ))
        .await,
        RelayEvent::Disconnected(DisconnectReason::Unauthorized)
    );
    wrong_kind_handle.shutdown();

    let token_source = relay.token_source(&host.device_id, None);
    let first = token_source.mint().await.unwrap();
    let second = token_source.mint().await.unwrap();
    assert_ne!(first.token, second.token);

    let (mut socket, response) = open(&valid_token).await;
    assert_eq!(
        response
            .headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|value| value.to_str().ok()),
        Some(SUBPROTOCOL)
    );
    socket
        .send(Message::Text(
            json!({"type":"hello", "device":host}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_eq!(json_message(&mut socket).await["type"], "ready");
    socket
        .send(Message::Text(
            json!({"type":"ping", "sentAt":12.75}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        json_message(&mut socket).await,
        json!({"type":"pong", "sentAt":12.75})
    );
    socket
        .send(Message::Text(
            json!({"type":"hello", "device":host}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        json_message(&mut socket).await,
        json!({
            "type":"error",
            "code":"invalid_message",
            "message":"Already said hello."
        })
    );
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stub_relay_accepts_wss_with_an_explicit_ring_trust_root() {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert_der = certified.cert.der().clone();
    let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified.signing_key.serialize_der(),
    ));
    let server_config =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], private_key)
            .unwrap();
    let relay = StubRelay::start_tls(TlsAcceptor::from(Arc::new(server_config)))
        .await
        .unwrap();

    let mut roots = RootCertStore::empty();
    roots.add(cert_der).unwrap();

    let identity = identity();
    let info = device(&identity, "TLS host", None);
    let tls = client_tls_config(roots);
    let secure_relay_url = relay.url().replace("127.0.0.1", "localhost");
    let source = RelayUrlOverride {
        source: relay.token_source(&info.device_id, None),
        relay_url: secure_relay_url.clone(),
    };
    let (handle, mut events) = connect(relay_options(info.clone(), Arc::clone(&tls)), source);
    let ready = relay_event(&mut events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    assert_eq!(
        ready,
        RelayEvent::Ready {
            device_id: info.device_id.clone(),
            features: vec!["device-kind".to_owned()],
            peers: Vec::new(),
        }
    );
    let mut old_status = handle.status();

    let replacement_source = RelayUrlOverride {
        source: relay.token_source(&info.device_id, None),
        relay_url: secure_relay_url,
    };
    let (replacement, mut replacement_events) =
        connect(relay_options(info.clone(), tls), replacement_source);
    let replacement_ready = relay_event(&mut replacement_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    assert_eq!(replacement_ready, ready);
    assert_eq!(
        relay_event(&mut events, |event| matches!(
            event,
            RelayEvent::Disconnected(_)
        ))
        .await,
        RelayEvent::Disconnected(DisconnectReason::Replaced)
    );
    timeout(IO_TIMEOUT, async {
        while *old_status.borrow() != RelayStatus::Contested {
            old_status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    handle.shutdown();
    replacement.shutdown();
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_relay_ready_peers_route_data_and_report_missing_destinations() {
    let relay = StubRelay::start().await.unwrap();
    let host_identity = identity();
    let peer_identity = identity();
    let host = device(&host_identity, "Host", None);
    let peer = device(&peer_identity, "Peer", Some(DeviceKind::Mobile));
    let relay_url = relay.url().replace("127.0.0.1", "localhost");
    let tls = client_tls_config(RootCertStore::empty());

    let host_source = RelayUrlOverride {
        source: relay.token_source(&host.device_id, None),
        relay_url: relay_url.clone(),
    };
    let (host_handle, mut host_events) =
        connect(relay_options(host.clone(), Arc::clone(&tls)), host_source);
    let host_ready = relay_event(&mut host_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    assert_eq!(
        host_ready,
        RelayEvent::Ready {
            device_id: host.device_id.clone(),
            features: vec!["device-kind".to_owned()],
            peers: Vec::new(),
        }
    );

    let peer_source = RelayUrlOverride {
        source: relay.token_source(&peer.device_id, Some(DeviceKind::Mobile)),
        relay_url,
    };
    let (peer_handle, mut peer_events) = connect(relay_options(peer.clone(), tls), peer_source);
    let peer_ready = relay_event(&mut peer_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    assert_eq!(
        peer_ready,
        RelayEvent::Ready {
            device_id: peer.device_id.clone(),
            features: vec!["device-kind".to_owned()],
            peers: vec![host.clone()],
        }
    );
    assert_eq!(
        relay_event(&mut host_events, |event| matches!(
            event,
            RelayEvent::PeerOnline(_)
        ))
        .await,
        RelayEvent::PeerOnline(peer.clone())
    );

    let payload = vec![0xb4; 16];
    host_handle.send(&peer.device_id, payload.clone()).unwrap();
    assert_eq!(
        relay_event(&mut peer_events, |event| matches!(
            event,
            RelayEvent::Data { .. }
        ))
        .await,
        RelayEvent::Data {
            from: host.device_id.clone(),
            payload: payload.clone(),
        }
    );

    let missing = DeviceId::parse("ZbYGc9btiEvwHCwiLYKtoA").unwrap();
    host_handle.send(&missing, payload).unwrap();
    assert_eq!(
        relay_event(&mut host_events, |event| matches!(
            event,
            RelayEvent::Undeliverable(_)
        ))
        .await,
        RelayEvent::Undeliverable(missing)
    );

    peer_handle.shutdown();
    host_handle.shutdown();
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_replacement_closes_old_socket_and_keeps_new_peer_online() {
    let relay = StubRelay::start().await.unwrap();
    let host_identity = identity();
    let watcher_identity = identity();
    let host = device(&host_identity, "Host", None);
    let watcher = device(&watcher_identity, "Watcher", None);

    let mut old_socket = open(&relay.token(&host.device_id, None)).await.0;
    old_socket
        .send(Message::Text(
            json!({"type":"hello", "device":host}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_eq!(json_message(&mut old_socket).await["type"], "ready");

    let mut watcher_socket = open(&relay.token(&watcher.device_id, None)).await.0;
    watcher_socket
        .send(Message::Text(
            json!({"type":"hello", "device":watcher}).to_string().into(),
        ))
        .await
        .unwrap();
    assert_eq!(json_message(&mut watcher_socket).await["type"], "ready");
    assert_eq!(json_message(&mut old_socket).await["type"], "peer.online");

    let mut new_socket = open(&relay.token(&host.device_id, None)).await.0;
    new_socket
        .send(Message::Text(
            json!({"type":"hello", "device":host}).to_string().into(),
        ))
        .await
        .unwrap();
    let new_ready = json_message(&mut new_socket).await;
    assert_eq!(new_ready["type"], "ready");
    assert_eq!(
        new_ready["peers"],
        json!([serde_json::to_value(&watcher).unwrap()])
    );
    assert_eq!(
        json_message(&mut old_socket).await,
        json!({
            "type":"error",
            "code":"replaced",
            "message":"Another connection for this device replaced this one."
        })
    );
    assert_close_code(&mut old_socket, 4409).await;
    assert_eq!(
        json_message(&mut watcher_socket).await,
        json!({"type":"peer.online", "peer":serde_json::to_value(&host).unwrap()})
    );

    let payload = [0x3c; 16];
    let mut frame = vec![0x01, 0x16];
    frame.extend_from_slice(host.device_id.as_str().as_bytes());
    frame.extend_from_slice(&payload);
    watcher_socket
        .send(Message::Binary(frame.into()))
        .await
        .unwrap();
    let Some(Ok(Message::Binary(forwarded))) =
        timeout(IO_TIMEOUT, new_socket.next()).await.unwrap()
    else {
        panic!("replacement socket stopped receiving frames");
    };
    assert_eq!(
        &forwarded[..24],
        format!("\x01\x16{}", watcher.device_id).as_bytes()
    );
    assert_eq!(&forwarded[24..], payload);

    relay.stop().await;
}

#[tokio::test]
async fn a_reconnect_waits_for_room_for_ready_before_opening_a_socket() {
    let relay = StubRelay::start().await.unwrap();
    let tls = client_tls_config(RootCertStore::empty());
    let host = device(&identity(), "Host", None);
    let peer = device(&identity(), "Peer", Some(DeviceKind::Browser));
    let (host_handle, mut host_events) = connect(
        relay_options(host.clone(), Arc::clone(&tls)),
        relay.token_source(&host.device_id, None),
    );
    relay_event(&mut host_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    let (peer_handle, mut peer_events) = connect(
        relay_options(peer.clone(), tls),
        relay.token_source(&peer.device_id, Some(DeviceKind::Browser)),
    );
    relay_event(&mut peer_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    relay_event(&mut host_events, |event| {
        matches!(event, RelayEvent::PeerOnline(_))
    })
    .await;

    // Stall the host's consumer with every ordinary slot full (paced, as the
    // stub drops a socket whose own queue fills).
    for i in 0..EVENT_CAPACITY - 1 {
        peer_handle.send(&host.device_id, vec![7; 32]).unwrap();
        if i % 8 == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    timeout(IO_TIMEOUT, async {
        while host_events.len() < EVENT_CAPACITY - 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // The socket drops; its `Disconnected` takes the reserved last slot. Free
    // one slot only: enough for the next attempt's `Disconnected`, not for
    // its `Ready`.
    relay.drop_device(&host.device_id);
    timeout(IO_TIMEOUT, async {
        while host_events.len() < EVENT_CAPACITY {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let _ = host_events.recv().await;
    // Red before the fix-forward: the attempt connected and reported
    // `Connected` while it waited, unserviced, to publish `Ready`.
    let status = host_handle.status();
    let connected = timeout(Duration::from_millis(1500), async {
        let mut status = status.clone();
        while *status.borrow_and_update() != RelayStatus::Connected {
            if status.changed().await.is_err() {
                return;
            }
        }
    })
    .await;
    assert!(connected.is_err(), "connected with no room for Ready");
    // Draining lets it connect, and `Ready` arrives.
    relay_event(&mut host_events, |event| {
        matches!(event, RelayEvent::Ready { .. })
    })
    .await;
    assert_eq!(*host_handle.status().borrow(), RelayStatus::Connected);
}
