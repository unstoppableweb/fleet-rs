//! A small Canopy controller for pairing and control tests (wire spec §§4, 7–9).

use std::{fmt, future::Future, sync::Arc, time::Duration};

use rustls::RootCertStore;
use tokio::sync::mpsc;

use crate::{
    DeviceId, DeviceInfo, DeviceKind, Identity, Platform, PublicKey,
    codec::Value,
    handshake::{self, Purpose},
    identity::IdentityError,
    manager::{self, ConnectError, IncomingSession, ManagerHandle, ManagerOptions},
    pairing::{self, PairingSecret},
    relay::{self, RelayHandle, RelayOptions},
    rpc::{
        self, CloseReason, Handler, RemoteError, RequestTimeout, RpcError, RpcHandle, RpcOptions,
    },
    session,
};

const READY_TIMEOUT: Duration = Duration::from_secs(5);
const HELLO_TIMEOUT: Duration = Duration::from_secs(15);
const PAIRING_TIMEOUT: Duration = Duration::from_secs(190);
const CONTROLLER_EVENT_CAPACITY: usize = 64;
const PROTOCOL_VERSION: u32 = 18;
const MOBILE_PROTOCOL_VERSION: u32 = 7;

/// A bounded event received from a controlled host.
#[derive(Debug, Clone, PartialEq)]
pub enum ControllerEvent {
    /// The host sent an `ipc.push` event.
    IpcPush(Value),
    /// The host sent a `session.ended` event.
    SessionEnded(Value),
}

/// The result of an approved or refused pairing request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingResult {
    /// Whether the host approved the request.
    pub approved: bool,
    /// The host's display name.
    pub name: String,
    /// The host's platform.
    pub platform: Platform,
    /// The six-digit short authentication string from the handshake.
    pub sas: String,
}

/// A failure while creating or driving a synthetic controller.
#[derive(Debug, thiserror::Error)]
pub enum ControllerError {
    /// The operating system could not create a synthetic identity.
    #[error(transparent)]
    Identity(#[from] IdentityError),
    /// The relay TLS client configuration could not be created.
    #[error("could not configure the test relay client")]
    TlsConfig,
    /// The relay did not become ready before the controller deadline.
    #[error("the test controller relay did not become ready")]
    RelayNotReady,
    /// The remote handshake failed.
    #[error(transparent)]
    Connect(#[from] ConnectError),
    /// The RPC request failed or the session closed.
    #[error(transparent)]
    Rpc(#[from] RpcError),
    /// The host's `session.hello` result was malformed.
    #[error("the host returned an invalid session.hello result")]
    InvalidHello,
    /// The host does not support the controller's required protocol profile.
    #[error("the host does not support this controller profile")]
    IncompatibleHost,
    /// The host's `pair.request` result was malformed.
    #[error("the host returned an invalid pair.request result")]
    InvalidPairingResult,
}

/// A synthetic relay controller with its own identity and session manager.
pub struct Controller {
    device: DeviceInfo,
    identity: Arc<Identity>,
    kind: DeviceKind,
    relay: RelayHandle,
    manager: ManagerHandle,
    _incoming: mpsc::Receiver<IncomingSession>,
    events: mpsc::Receiver<ControllerEvent>,
    event_sender: mpsc::Sender<ControllerEvent>,
}

impl fmt::Debug for Controller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Controller")
            .field("device_id", &self.device.device_id)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl Controller {
    /// Connects a synthetic identity to a [`super::stub_relay::StubRelay`].
    ///
    /// The relay connection is ready and its initial presence snapshot has
    /// been routed through the session manager when this returns.
    pub async fn new(
        stub: &super::stub_relay::StubRelay,
        kind: DeviceKind,
    ) -> Result<Self, ControllerError> {
        Self::with_authorizer(stub, kind, DenyIncoming).await
    }

    pub async fn with_authorizer(
        stub: &super::stub_relay::StubRelay,
        kind: DeviceKind,
        authorizer: impl handshake::Authorizer + 'static,
    ) -> Result<Self, ControllerError> {
        let identity = Arc::new(Identity::from_pkcs8(&Identity::generate_pkcs8()?)?);
        let device = controller_device(&identity, kind);
        let token_source = stub.token_source(&device.device_id, Some(kind));
        let tls = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| ControllerError::TlsConfig)?
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth(),
        );
        let (relay, relay_events) = relay::connect(
            RelayOptions {
                tls,
                allow_loopback: true,
                device: device.clone(),
            },
            token_source,
        );
        let (manager, incoming) = manager::spawn(
            Arc::clone(&identity),
            relay.clone(),
            relay_events,
            authorizer,
            ManagerOptions::default(),
        );
        if tokio::time::timeout(READY_TIMEOUT, wait_ready(&manager))
            .await
            .is_err()
        {
            manager.shutdown();
            relay.shutdown();
            return Err(ControllerError::RelayNotReady);
        }

        let (event_sender, events) = mpsc::channel(CONTROLLER_EVENT_CAPACITY);
        Ok(Self {
            device,
            identity,
            kind,
            relay,
            manager,
            _incoming: incoming,
            events,
            event_sender,
        })
    }

    /// The synthetic controller's relay device id.
    pub fn device_id(&self) -> &DeviceId {
        &self.device.device_id
    }

    #[cfg(test)]
    pub(crate) fn relay_handle(&self) -> RelayHandle {
        self.relay.clone()
    }

    /// The synthetic controller's relay-authenticated kind.
    pub const fn kind(&self) -> DeviceKind {
        self.kind
    }

    /// Waits for the next recorded `ipc.push` or `session.ended` event.
    pub async fn next_event(&mut self) -> Option<ControllerEvent> {
        self.events.recv().await
    }

    /// Starts a raw session without RPC negotiation, for refusal and race tests.
    pub async fn connect_raw(
        &self,
        peer: DeviceId,
        purpose: Purpose,
        pin: Option<PublicKey>,
    ) -> Result<IncomingSession, ConnectError> {
        self.manager.connect(peer, purpose, pin).await
    }

    /// The controller identity key.
    pub fn public_key(&self) -> &PublicKey {
        self.identity.public_key()
    }

    /// Signs a session delegation as this controller's hosted root.
    pub fn delegate(
        &self,
        session_public_key: PublicKey,
        expires_at_ms: u64,
    ) -> crate::delegation::HostedDelegation {
        self.delegate_for(session_public_key, expires_at_ms, None)
    }

    pub fn delegate_for(
        &self,
        session_public_key: PublicKey,
        expires_at_ms: u64,
        first_party_client: Option<crate::delegation::FirstPartyClient>,
    ) -> crate::delegation::HostedDelegation {
        crate::delegation::HostedDelegation {
            root_public_key: *self.public_key(),
            session_public_key,
            expires_at_ms,
            first_party_client,
            signature: self.identity.sign(&crate::delegation::signing_bytes(
                &session_public_key,
                expires_at_ms,
                first_party_client,
            )),
        }
    }

    /// Sends a raw delegation value in hello1, including malformed values.
    pub async fn connect_raw_with_delegation(
        &self,
        peer: DeviceId,
        purpose: Purpose,
        pin: Option<PublicKey>,
        delegation: serde_json::Value,
    ) -> Result<IncomingSession, ConnectError> {
        self.manager
            .connect_with_delegation(peer, purpose, pin, Some(delegation))
            .await
    }

    /// Pairs with a host by displaying the handshake SAS for manual approval.
    pub async fn pair_by_code(
        &self,
        peer: DeviceId,
        name: impl Into<String>,
        platform: Platform,
    ) -> Result<PairingResult, ControllerError> {
        self.pair(peer, name.into(), platform, None).await
    }

    /// Pairs with a host using a transcript-bound pairing-link proof.
    pub async fn pair_by_proof(
        &self,
        peer: DeviceId,
        name: impl Into<String>,
        platform: Platform,
        secret: &PairingSecret,
    ) -> Result<PairingResult, ControllerError> {
        self.pair(peer, name.into(), platform, Some(secret)).await
    }

    /// Opens a pinned control session, negotiates `session.hello`, and returns
    /// its RPC handle.
    pub async fn connect_control(
        &self,
        peer: DeviceId,
        pinned_host_key: PublicKey,
    ) -> Result<RpcHandle, ControllerError> {
        let incoming = self
            .manager
            .connect(peer, Purpose::Control, Some(pinned_host_key))
            .await?;
        let rpc = self.start_rpc(incoming);
        let hello = self.control_hello(&rpc).await;
        match hello {
            Ok(()) => Ok(rpc),
            Err(error) => {
                rpc.close(CloseReason::Closed);
                Err(error)
            }
        }
    }

    async fn pair(
        &self,
        peer: DeviceId,
        name: String,
        platform: Platform,
        secret: Option<&PairingSecret>,
    ) -> Result<PairingResult, ControllerError> {
        let incoming = self.manager.connect(peer, Purpose::Pair, None).await?;
        let sas = incoming.sas.clone();
        let transcript = incoming.transcript;
        let rpc = self.start_rpc(incoming);
        let result = async {
            if matches!(self.kind, DeviceKind::Browser | DeviceKind::Hosted) {
                self.browser_hello(&rpc, secret.is_some()).await?;
            }

            let mut request = vec![
                ("kind", Value::String(self.kind.as_str().to_owned())),
                ("name", Value::String(name)),
                ("platform", Value::String(platform.as_str().to_owned())),
            ];
            if let Some(secret) = secret {
                request.push(("proof", Value::String(pairing::proof(secret, &transcript))));
            }
            let response = rpc
                .request(
                    "pair.request",
                    Value::object(request),
                    RequestTimeout::After(PAIRING_TIMEOUT),
                )
                .await?;
            parse_pairing_result(&response, sas)
        }
        .await;
        rpc.close(CloseReason::Closed);
        result
    }

    async fn control_hello(&self, rpc: &RpcHandle) -> Result<(), ControllerError> {
        match self.kind {
            DeviceKind::Mobile => {
                let first = rpc
                    .request(
                        session::HELLO_METHOD,
                        version_params(MOBILE_PROTOCOL_VERSION, "mobile-prototype"),
                        RequestTimeout::After(HELLO_TIMEOUT),
                    )
                    .await?;
                let version = first
                    .get("version")
                    .cloned()
                    .ok_or(ControllerError::InvalidHello)?;
                let protocol_version =
                    parse_protocol_version(&version).ok_or(ControllerError::InvalidHello)?;
                if protocol_version < MOBILE_PROTOCOL_VERSION {
                    return Err(ControllerError::IncompatibleHost);
                }
                let echoed = rpc
                    .request(
                        session::HELLO_METHOD,
                        Value::object([("version", version.clone())]),
                        RequestTimeout::After(HELLO_TIMEOUT),
                    )
                    .await?;
                if echoed.get("version") != Some(&version) {
                    return Err(ControllerError::IncompatibleHost);
                }
                Ok(())
            }
            DeviceKind::Browser | DeviceKind::Hosted => {
                self.browser_hello(rpc, false).await?;
                Ok(())
            }
            DeviceKind::Desktop => {
                let hello = rpc
                    .request(
                        session::HELLO_METHOD,
                        version_params(PROTOCOL_VERSION, "desktop-prototype"),
                        RequestTimeout::After(HELLO_TIMEOUT),
                    )
                    .await?;
                let version = hello.get("version").ok_or(ControllerError::InvalidHello)?;
                if parse_protocol_version(version) != Some(PROTOCOL_VERSION) {
                    return Err(ControllerError::IncompatibleHost);
                }
                Ok(())
            }
        }
    }

    async fn browser_hello(
        &self,
        rpc: &RpcHandle,
        requires_pairing_proof: bool,
    ) -> Result<Value, ControllerError> {
        rpc.request(
            session::HELLO_METHOD,
            Value::object([
                (
                    "version",
                    Value::object([
                        (
                            "protocolVersion",
                            Value::Number(f64::from(PROTOCOL_VERSION)),
                        ),
                        (
                            "appVersion",
                            Value::String(controller_app_version(self.kind)),
                        ),
                    ]),
                ),
                (
                    "controller",
                    Value::object([
                        ("kind", Value::String(self.kind.as_str().to_owned())),
                        ("minVersion", Value::Number(f64::from(PROTOCOL_VERSION))),
                    ]),
                ),
            ]),
            RequestTimeout::After(HELLO_TIMEOUT),
        )
        .await
        .map_err(ControllerError::from)
        .and_then(|hello| {
            validate_restricted_hello(&hello, self.kind, requires_pairing_proof)?;
            Ok(hello)
        })
    }

    fn start_rpc(&self, incoming: IncomingSession) -> RpcHandle {
        rpc::spawn(
            incoming.secure_session,
            incoming.inbound,
            ControllerRpcHandler {
                events: self.event_sender.clone(),
            },
            RpcOptions::default(),
        )
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.manager.shutdown();
        self.relay.shutdown();
    }
}

struct ControllerRpcHandler {
    events: mpsc::Sender<ControllerEvent>,
}

impl Handler for ControllerRpcHandler {
    fn request(
        &self,
        method: String,
        _params: Value,
    ) -> impl Future<Output = Result<Value, RemoteError>> + Send {
        std::future::ready(Err(RemoteError::unknown_method(&method)))
    }

    fn event(&self, name: String, payload: Value) {
        let event = match name.as_str() {
            "ipc.push" => Some(ControllerEvent::IpcPush(payload)),
            "session.ended" => Some(ControllerEvent::SessionEnded(payload)),
            _ => None,
        };
        if let Some(event) = event {
            let _ = self.events.try_send(event);
        }
    }
}

struct DenyIncoming;

impl handshake::Authorizer for DenyIncoming {
    fn authorize(
        &self,
        _request: handshake::AuthRequest<'_>,
    ) -> impl Future<Output = Option<handshake::Grant>> + Send {
        std::future::ready(None)
    }
}

fn controller_device(identity: &Identity, kind: DeviceKind) -> DeviceInfo {
    let public_key = *identity.public_key();
    DeviceInfo {
        device_id: public_key.device_id(),
        name: format!("Fleet test {}", kind.as_str()),
        platform: Platform::current(),
        kind: Some(kind),
        app_version: controller_app_version(kind),
        public_key,
        accepts_remote_control: true,
    }
}

fn controller_app_version(kind: DeviceKind) -> String {
    match kind {
        DeviceKind::Desktop => "desktop-prototype".to_owned(),
        DeviceKind::Mobile => "mobile-prototype".to_owned(),
        DeviceKind::Browser => "browser-prototype".to_owned(),
        DeviceKind::Hosted => "hosted-prototype".to_owned(),
    }
}

fn version_params(protocol_version: u32, app_version: &str) -> Value {
    Value::object([(
        "version",
        Value::object([
            (
                "protocolVersion",
                Value::Number(f64::from(protocol_version)),
            ),
            ("appVersion", Value::String(app_version.to_owned())),
        ]),
    )])
}

fn parse_protocol_version(version: &Value) -> Option<u32> {
    let number = version.get("protocolVersion")?.as_f64()?;
    if !number.is_finite() || number < 1.0 || number.fract() != 0.0 || number > f64::from(u32::MAX)
    {
        return None;
    }
    number.to_string().parse().ok()
}

fn validate_restricted_hello(
    hello: &Value,
    kind: DeviceKind,
    requires_pairing_proof: bool,
) -> Result<(), ControllerError> {
    let version = hello
        .get("version")
        .and_then(parse_protocol_version)
        .ok_or(ControllerError::InvalidHello)?;
    if version < PROTOCOL_VERSION
        || hello
            .get("features")
            .and_then(|features| features.get("controllerProfiles"))
            .and_then(Value::as_bool)
            != Some(true)
    {
        return Err(ControllerError::IncompatibleHost);
    }
    let proof_supported = hello
        .get("features")
        .and_then(|features| features.get("pairingProof"))
        .and_then(Value::as_bool)
        == Some(true);
    let delegation_supported = hello
        .get("features")
        .and_then(|features| features.get("hostedDelegation"))
        .and_then(Value::as_bool)
        == Some(true);
    if (requires_pairing_proof && !proof_supported)
        || (kind == DeviceKind::Hosted && !delegation_supported)
    {
        return Err(ControllerError::IncompatibleHost);
    }
    Ok(())
}

fn parse_pairing_result(response: &Value, sas: String) -> Result<PairingResult, ControllerError> {
    let approved = response
        .get("approved")
        .and_then(Value::as_bool)
        .ok_or(ControllerError::InvalidPairingResult)?;
    let name = response
        .get("name")
        .and_then(Value::as_str)
        .ok_or(ControllerError::InvalidPairingResult)?
        .to_owned();
    let platform = match response.get("platform").and_then(Value::as_str) {
        Some("darwin") => Platform::Darwin,
        Some("win32") => Platform::Win32,
        Some("linux") => Platform::Linux,
        _ => return Err(ControllerError::InvalidPairingResult),
    };
    Ok(PairingResult {
        approved,
        name,
        platform,
        sas,
    })
}

async fn wait_ready(manager: &ManagerHandle) {
    while !manager.presence().ready {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
