//! The relay token is a bearer secret: it must never reach a log, even at
//! TRACE with `log` records (tungstenite's) bridged in. Its own binary,
//! because it installs the process-wide subscriber (docs/agents/rust.md,
//! "Test layout").

use std::{
    io,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use fleet_relay::{
    DeviceInfo, DeviceKind, Identity, Platform,
    relay::{self, RelayError, RelayEvent, RelayOptions, RelayToken, TokenSource},
    testing::stub_relay::StubRelay,
};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl MakeWriter<'_> for Capture {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        self.clone()
    }
}

/// Hands out one token minted ahead of time, so the test knows its value.
struct Minted(RelayToken);

impl TokenSource for Minted {
    fn mint(&self) -> impl Future<Output = Result<RelayToken, RelayError>> + Send {
        std::future::ready(Ok(RelayToken {
            token: self.0.token.clone(),
            relay_url: self.0.relay_url.clone(),
        }))
    }
}

#[tokio::test]
async fn the_relay_token_never_reaches_a_trace_log() {
    let capture = Capture::default();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(capture.clone())
        .try_init()
        .unwrap();
    let relay = StubRelay::start().await.unwrap();
    let identity = Identity::from_pkcs8(&Identity::generate_pkcs8().unwrap()).unwrap();
    let device = DeviceInfo {
        device_id: identity.device_id(),
        name: "Host".to_owned(),
        platform: Platform::Linux,
        kind: Some(DeviceKind::Browser),
        app_version: "1".to_owned(),
        public_key: *identity.public_key(),
        accepts_remote_control: true,
    };
    let token = relay.token(&device.device_id, Some(DeviceKind::Browser));
    let secret = token.token.clone();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(rustls::RootCertStore::empty())
    .with_no_client_auth();
    let (handle, mut events) = relay::connect(
        RelayOptions {
            tls: Arc::new(tls),
            allow_loopback: true,
            device,
        },
        Minted(token),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(events.recv().await, Some(RelayEvent::Ready { .. })) {}
    })
    .await
    .unwrap();
    handle.shutdown();

    let logs = String::from_utf8_lossy(&capture.0.lock().unwrap_or_else(PoisonError::into_inner))
        .into_owned();
    // tungstenite logs through `log`; seeing its frames proves the bridge.
    assert!(
        logs.contains("Sending frame"),
        "log records were not captured"
    );
    assert!(
        !logs.contains(secret.as_str()),
        "the relay token reached a log"
    );
}
