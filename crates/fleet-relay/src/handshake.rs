//! The canopy-remote-control/1 handshake (wire spec §4).

use std::fmt;
use std::future::Future;
use std::time::Duration;

use ring::agreement::{self, EphemeralPrivateKey};
use ring::digest::{self, Context};
use ring::hkdf::{self, KeyType, Salt};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use zeroize::{Zeroize, Zeroizing};

use crate::b64;
pub use crate::delegation::{DelegationClaim, HostedDelegation};
use crate::device::{DeviceId, DeviceInfo, DeviceKind, PublicKey};
use crate::envelope::SessionId;
use crate::identity::Identity;

/// The handshake protocol identifier carried by hello1.
pub const PROTOCOL: &str = "canopy-remote-control/1";
/// The protocol deadline, measured from hello1.
pub const TIMEOUT: Duration = Duration::from_secs(15);
/// The exact refusal text for a hello1 authorization denial.
pub const REFUSED_AT_HELLO1: &str = "This computer has not allowed that device.";
/// The exact refusal text for a hello3 authorization denial.
pub const REFUSED_AT_HELLO3: &str = "This computer is not allowed to connect.";

const MALFORMED_IDENTITY_KEY: &str = "Device public key must be a raw 32-byte Ed25519 key.";
const MALFORMED_EPHEMERAL_KEY: &str = "Malformed ephemeral key.";
const BAD_SIGNATURE: &str = "Peer signature is invalid.";
const BAD_COMMITMENT: &str = "Initiator ephemeral key does not match its commitment.";
const WEAK_KEY: &str = "Peer ephemeral key is degenerate.";

/// The reason a handshake was started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Purpose {
    /// An established, already trusted control session.
    Control,
    /// A first-time pairing session.
    Pair,
}

impl Purpose {
    /// The wire spelling of this purpose.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Pair => "pair",
        }
    }
}

/// The handshake side whose label is prefixed to a transcript signature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The controller and first sender.
    Initiator,
    /// The controlled host and second sender.
    Responder,
}

impl Role {
    const fn label(self) -> &'static [u8] {
        match self {
            Self::Initiator => b"initiator",
            Self::Responder => b"responder",
        }
    }
}

/// A stable classification for a handshake failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeErrorCode {
    /// A message or cryptographic field did not meet the protocol.
    Protocol,
    /// A message arrived in a state not represented by the typestate API.
    UnexpectedMessage,
    /// The responder denied or changed its authorization grant.
    UnauthorizedPeer,
    /// A long-term key did not match its address or pin.
    PeerKeyMismatch,
    /// The initiator's ephemeral key and nonce did not match its commitment.
    BadCommitment,
    /// A transcript signature did not verify.
    BadSignature,
    /// X25519 produced or accepted a degenerate shared secret.
    WeakKey,
    /// A cryptographic random source failed.
    Random,
}

impl HandshakeErrorCode {
    /// The protocol's lower snake-case error code.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Protocol => "protocol",
            Self::UnexpectedMessage => "unexpected_message",
            Self::UnauthorizedPeer => "unauthorized_peer",
            Self::PeerKeyMismatch => "peer_key_mismatch",
            Self::BadCommitment => "bad_commitment",
            Self::BadSignature => "bad_signature",
            Self::WeakKey => "weak_key",
            Self::Random => "random",
        }
    }
}

/// A handshake failure with its wire abort text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandshakeError {
    /// A message failed protocol validation.
    #[error("{0}")]
    Protocol(String),
    /// A message arrived outside the protocol's expected stage.
    #[error("{0}")]
    UnexpectedMessage(String),
    /// The host refused the peer or its authorization grant.
    #[error("{0}")]
    UnauthorizedPeer(String),
    /// A peer key did not match the expected identity or pin.
    #[error("{0}")]
    PeerKeyMismatch(String),
    /// The initiator's ephemeral key and nonce failed their commitment.
    #[error("{0}")]
    BadCommitment(String),
    /// A transcript signature did not verify.
    #[error("{0}")]
    BadSignature(String),
    /// X25519 produced or accepted a degenerate shared secret.
    #[error("{0}")]
    WeakKey(String),
    /// The system cryptographic random source failed.
    #[error("{0}")]
    Random(String),
}

impl HandshakeError {
    fn new(code: HandshakeErrorCode, text: impl Into<String>) -> Self {
        let text = text.into();
        match code {
            HandshakeErrorCode::Protocol => Self::Protocol(text),
            HandshakeErrorCode::UnexpectedMessage => Self::UnexpectedMessage(text),
            HandshakeErrorCode::UnauthorizedPeer => Self::UnauthorizedPeer(text),
            HandshakeErrorCode::PeerKeyMismatch => Self::PeerKeyMismatch(text),
            HandshakeErrorCode::BadCommitment => Self::BadCommitment(text),
            HandshakeErrorCode::BadSignature => Self::BadSignature(text),
            HandshakeErrorCode::WeakKey => Self::WeakKey(text),
            HandshakeErrorCode::Random => Self::Random(text),
        }
    }

    /// The stable error code.
    pub const fn code(&self) -> HandshakeErrorCode {
        match self {
            Self::Protocol(_) => HandshakeErrorCode::Protocol,
            Self::UnexpectedMessage(_) => HandshakeErrorCode::UnexpectedMessage,
            Self::UnauthorizedPeer(_) => HandshakeErrorCode::UnauthorizedPeer,
            Self::PeerKeyMismatch(_) => HandshakeErrorCode::PeerKeyMismatch,
            Self::BadCommitment(_) => HandshakeErrorCode::BadCommitment,
            Self::BadSignature(_) => HandshakeErrorCode::BadSignature,
            Self::WeakKey(_) => HandshakeErrorCode::WeakKey,
            Self::Random(_) => HandshakeErrorCode::Random,
        }
    }

    /// Returns the exact text to place in an unauthenticated abort message.
    pub fn abort_message(&self) -> &str {
        match self {
            Self::Protocol(message)
            | Self::UnexpectedMessage(message)
            | Self::UnauthorizedPeer(message)
            | Self::PeerKeyMismatch(message)
            | Self::BadCommitment(message)
            | Self::BadSignature(message)
            | Self::WeakKey(message)
            | Self::Random(message) => message,
        }
    }
}

/// Authorization phase queried by the responder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthStage {
    /// Called after hello1 and before hello2 is sent.
    Hello1,
    /// Called after hello3 has been verified and before hello4 is sent.
    Hello3,
}

/// Relay presence available to the host's authorization policy.
#[derive(Debug, Clone, Copy)]
pub struct Presence<'a> {
    /// The relay-announced peer, if the caller has an authenticated record.
    pub device: Option<&'a DeviceInfo>,
    /// Whether the relay token cryptographically bound the peer's device kind.
    pub relay_binds_kind: bool,
}

/// A responder's authorization result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    /// The controller profile allowed for this session.
    pub kind: DeviceKind,
    /// Whether the controller kind came from relay-authenticated presence.
    pub kind_authenticated: bool,
    /// The hosted root and expiry, when this session is delegated.
    pub delegated: Option<DelegatedGrant>,
}

/// The root whose lease authorizes a delegated session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegatedGrant {
    /// The pinned root device.
    pub root_device: DeviceId,
    /// The pinned root key.
    pub root_key: PublicKey,
    /// The expiry in Unix milliseconds.
    pub expires_at_ms: u64,
    pub first_party_client: Option<crate::delegation::FirstPartyClient>,
}

/// The inputs supplied to the host's authorization policy.
#[derive(Debug, Clone, Copy)]
pub struct AuthRequest<'a> {
    /// Which handshake point is being authorized.
    pub stage: AuthStage,
    /// The peer address reported by the relay.
    pub peer: &'a DeviceId,
    /// The requested handshake purpose.
    pub purpose: Purpose,
    /// The initiator's Ed25519 identity key.
    pub initiator_key: &'a PublicKey,
    /// The exact delegation claim received in hello1.
    pub delegation: DelegationClaim,
    /// Relay presence and kind-binding information.
    pub presence: Presence<'a>,
}

/// Asynchronous host authorization, required to return a Send future.
pub trait Authorizer: Send + Sync {
    /// Decides whether the peer may continue and, if so, returns its grant.
    fn authorize(&self, request: AuthRequest<'_>) -> impl Future<Output = Option<Grant>> + Send;
}

/// The decoded inputs hashed into one handshake transcript.
#[derive(Debug, Clone, Copy)]
pub struct TranscriptInputs<'a> {
    /// The requested purpose.
    pub purpose: Purpose,
    /// The initiator-chosen session identifier.
    pub session_id: &'a SessionId,
    /// The initiator identity key bytes as decoded from hello1.
    pub initiator_key: &'a [u8],
    /// The responder identity key bytes as decoded from hello2 or its identity.
    pub responder_key: &'a [u8],
    /// The commitment bytes as decoded from hello1.
    pub commitment: &'a [u8],
    /// The initiator ephemeral key bytes as decoded from hello3.
    pub initiator_ephemeral: &'a [u8],
    /// The initiator nonce bytes as decoded from hello3.
    pub initiator_nonce: &'a [u8],
    /// The responder ephemeral key bytes as decoded from hello2.
    pub responder_ephemeral: &'a [u8],
    /// The responder nonce bytes as decoded from hello2.
    pub responder_nonce: &'a [u8],
}

/// Hashes ordered transcript parts with Canopy's u32be lengths; wire inputs are envelope-bounded.
pub fn transcript(inputs: &TranscriptInputs<'_>) -> [u8; 32] {
    let mut context = Context::new(&digest::SHA256);
    let parts = [
        PROTOCOL.as_bytes(),
        inputs.purpose.as_str().as_bytes(),
        inputs.session_id.0.as_slice(),
        inputs.initiator_key,
        inputs.responder_key,
        inputs.commitment,
        inputs.initiator_ephemeral,
        inputs.initiator_nonce,
        inputs.responder_ephemeral,
        inputs.responder_nonce,
    ];
    for part in parts {
        // Handshake envelope limits keep each decoded part below u32::MAX.
        let length = u32::try_from(part.len()).unwrap_or(u32::MAX);
        context.update(&length.to_be_bytes());
        context.update(part);
    }
    let digest = context.finish();
    let mut transcript = [0; 32];
    transcript.copy_from_slice(digest.as_ref());
    transcript
}

/// Prefixes a transcript hash with the role label used for its signature.
pub fn signing_input(role: Role, transcript: &[u8; 32]) -> Vec<u8> {
    let mut input = Vec::with_capacity(role.label().len() + transcript.len());
    input.extend_from_slice(role.label());
    input.extend_from_slice(transcript);
    input
}

/// The directional traffic keys and short authentication string.
#[derive(Clone)]
pub struct SessionKeys {
    /// Traffic key from initiator to responder.
    pub initiator_to_responder: [u8; 32],
    /// Traffic key from responder to initiator.
    pub responder_to_initiator: [u8; 32],
    /// The six-digit short authentication string for first-time pairing.
    pub sas: String,
}

impl Drop for SessionKeys {
    fn drop(&mut self) {
        self.initiator_to_responder.zeroize();
        self.responder_to_initiator.zeroize();
        self.sas.zeroize();
    }
}

impl fmt::Debug for SessionKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionKeys")
            .field("initiator_to_responder", &"[REDACTED]")
            .field("responder_to_initiator", &"[REDACTED]")
            .field("sas", &"[REDACTED]")
            .finish()
    }
}

/// Derives directional HKDF-SHA256 traffic keys and the six-digit SAS.
pub fn derive_keys(
    shared: &[u8; 32],
    transcript: &[u8; 32],
) -> Result<SessionKeys, HandshakeError> {
    if shared.iter().all(|byte| *byte == 0) {
        return Err(HandshakeError::new(HandshakeErrorCode::WeakKey, WEAK_KEY));
    }

    let mut traffic = hkdf_expand::<64>(shared, transcript, b"canopy-remote-control/1 traffic")?;
    let mut sas_bytes = hkdf_expand::<4>(shared, transcript, b"canopy-remote-control/1 sas")?;
    let sas_value = u32::from_be_bytes(*sas_bytes) % 1_000_000;
    sas_bytes.zeroize();
    let sas = format!("{sas_value:06}");
    let (initiator_to_responder_bytes, responder_to_initiator_bytes) = traffic.split_at(32);
    let mut keys = SessionKeys {
        initiator_to_responder: [0; 32],
        responder_to_initiator: [0; 32],
        sas,
    };
    keys.initiator_to_responder
        .copy_from_slice(initiator_to_responder_bytes);
    keys.responder_to_initiator
        .copy_from_slice(responder_to_initiator_bytes);
    traffic.zeroize();
    Ok(keys)
}

/// An authenticated, completed handshake.
#[derive(Debug, Clone)]
pub struct Established {
    /// The relay-reported peer device.
    pub peer: DeviceId,
    /// The initiator-chosen session identifier.
    pub session_id: SessionId,
    /// The requested purpose.
    pub purpose: Purpose,
    /// The peer's authenticated Ed25519 identity key.
    pub peer_key: PublicKey,
    /// The responder's accepted authorization, absent on the initiator.
    pub grant: Option<Grant>,
    /// The directional keys and pairing code.
    pub keys: SessionKeys,
    /// The authenticated transcript digest.
    pub transcript: [u8; 32],
}

/// Initiator constructor for the hello1-to-hello4 typestate sequence.
#[derive(Debug, Clone, Copy, Default)]
pub struct Initiator;

/// The initiator has sent hello1 and is waiting for hello2.
pub struct InitiatorWaitingForHello2 {
    ephemeral: EphemeralPrivateKey,
    ephemeral_public: [u8; 32],
    nonce: [u8; 32],
    commitment: [u8; 32],
    session_id: SessionId,
    purpose: Purpose,
    responder: DeviceId,
    pinned_responder_key: Option<PublicKey>,
    initiator_key: PublicKey,
}

impl fmt::Debug for InitiatorWaitingForHello2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InitiatorWaitingForHello2")
            .field("session_id", &self.session_id)
            .field("purpose", &self.purpose)
            .field("ephemeral_private", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

/// The initiator has sent hello3 and is waiting for hello4.
pub struct InitiatorWaitingForHello4 {
    ephemeral: EphemeralPrivateKey,
    responder_ephemeral: Vec<u8>,
    responder_key: PublicKey,
    responder: DeviceId,
    session_id: SessionId,
    purpose: Purpose,
    transcript: [u8; 32],
}

impl fmt::Debug for InitiatorWaitingForHello4 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InitiatorWaitingForHello4")
            .field("session_id", &self.session_id)
            .field("purpose", &self.purpose)
            .field("ephemeral_private", &"[REDACTED]")
            .field("transcript", &self.transcript)
            .finish_non_exhaustive()
    }
}

impl Initiator {
    /// Starts a handshake with an explicit hello1 delegation value.
    /// Tests may send malformed values to check the host boundary.
    pub fn start_with_delegation(
        identity: &Identity,
        purpose: Purpose,
        session_id: SessionId,
        responder: &DeviceId,
        pinned_responder_key: Option<PublicKey>,
        delegation: Option<serde_json::Value>,
    ) -> Result<(InitiatorWaitingForHello2, Vec<u8>), HandshakeError> {
        let (state, body) = Self::start(
            identity,
            purpose,
            session_id,
            responder,
            pinned_responder_key,
        )?;
        let Some(delegation) = delegation else {
            return Ok((state, body));
        };
        let mut hello1: serde_json::Value = parse(&body)?;
        hello1["delegation"] = delegation;
        let body = encode_json(&hello1).map_err(|_| malformed())?;
        Ok((state, body))
    }

    /// Creates initiator state and the hello1 JSON body.
    pub fn start(
        identity: &Identity,
        purpose: Purpose,
        session_id: SessionId,
        responder: &DeviceId,
        pinned_responder_key: Option<PublicKey>,
    ) -> Result<(InitiatorWaitingForHello2, Vec<u8>), HandshakeError> {
        let (ephemeral, ephemeral_public) = create_ephemeral()?;
        let nonce = random_bytes::<32>()?;
        let commitment = commitment(&ephemeral_public, &nonce);
        let initiator_key = *identity.public_key();
        let body = encode_json(&Hello1Out {
            protocol: PROTOCOL,
            purpose,
            initiator_key: initiator_key.to_base64url(),
            commitment: b64::encode(&commitment),
        })
        .map_err(|_| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Could not encode hello1.")
        })?;

        Ok((
            InitiatorWaitingForHello2 {
                ephemeral,
                ephemeral_public,
                nonce,
                commitment,
                session_id,
                purpose,
                responder: responder.clone(),
                pinned_responder_key,
                initiator_key,
            },
            body,
        ))
    }
}

impl InitiatorWaitingForHello2 {
    /// Verifies hello2, signs the transcript, and returns hello3 JSON.
    pub fn on_hello2(
        self,
        identity: &Identity,
        body: &[u8],
    ) -> Result<(InitiatorWaitingForHello4, Vec<u8>), HandshakeError> {
        let hello2: Hello2In = parse(body)?;
        let responder_key_wire = hello2.responder_key;
        if self
            .pinned_responder_key
            .is_some_and(|pinned| pinned.to_base64url() != responder_key_wire)
        {
            return Err(HandshakeError::new(
                HandshakeErrorCode::PeerKeyMismatch,
                "The other computer presented a different key than the one paired.",
            ));
        }
        let responder_key = public_key_from_wire(&responder_key_wire)?;
        if responder_key.device_id() != self.responder {
            return Err(HandshakeError::new(
                HandshakeErrorCode::PeerKeyMismatch,
                "The other computer key does not match its device ID.",
            ));
        }
        if *identity.public_key() != self.initiator_key {
            return Err(HandshakeError::new(
                HandshakeErrorCode::Protocol,
                "Initiator identity changed during the handshake.",
            ));
        }
        let responder_ephemeral = decode_field(&hello2.ephemeral).ok_or_else(|| {
            HandshakeError::new(
                HandshakeErrorCode::Protocol,
                "Invalid hello2 ephemeral key.",
            )
        })?;
        let responder_nonce = decode_field(&hello2.nonce).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello2 nonce.")
        })?;
        let responder_key_bytes = responder_key.as_bytes();
        let transcript = transcript(&TranscriptInputs {
            purpose: self.purpose,
            session_id: &self.session_id,
            initiator_key: self.initiator_key.as_bytes(),
            responder_key: responder_key_bytes,
            commitment: &self.commitment,
            initiator_ephemeral: &self.ephemeral_public,
            initiator_nonce: &self.nonce,
            responder_ephemeral: &responder_ephemeral,
            responder_nonce: &responder_nonce,
        });
        let signature = identity.sign(&signing_input(Role::Initiator, &transcript));
        let hello3_body = encode_json(&Hello3Out {
            ephemeral: b64::encode(&self.ephemeral_public),
            nonce: b64::encode(&self.nonce),
            signature: b64::encode(&signature),
        })
        .map_err(|_| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Could not encode hello3.")
        })?;

        Ok((
            InitiatorWaitingForHello4 {
                ephemeral: self.ephemeral,
                responder_ephemeral,
                responder_key,
                responder: self.responder,
                session_id: self.session_id,
                purpose: self.purpose,
                transcript,
            },
            hello3_body,
        ))
    }
}

impl InitiatorWaitingForHello4 {
    /// Verifies hello4 and returns the established initiator session.
    pub fn on_hello4(self, body: &[u8]) -> Result<Established, HandshakeError> {
        let hello4: Hello4In = parse(body)?;
        let signature = decode_field(&hello4.signature).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello4 signature.")
        })?;
        if !self.responder_key.verify(
            &signing_input(Role::Responder, &self.transcript),
            &signature,
        ) {
            return Err(HandshakeError::new(
                HandshakeErrorCode::BadSignature,
                BAD_SIGNATURE,
            ));
        }
        let responder_ephemeral =
            fixed_bytes::<32>(&self.responder_ephemeral, MALFORMED_EPHEMERAL_KEY)?;
        let mut shared = shared_secret(self.ephemeral, &responder_ephemeral)?;
        let keys = derive_keys(&shared, &self.transcript);
        shared.zeroize();
        let keys = keys?;
        Ok(Established {
            peer: self.responder,
            session_id: self.session_id,
            purpose: self.purpose,
            peer_key: self.responder_key,
            grant: None,
            keys,
            transcript: self.transcript,
        })
    }
}

/// Responder state after hello1 authorization and before hello3.
pub struct Responder {
    ephemeral: EphemeralPrivateKey,
    ephemeral_public: [u8; 32],
    nonce: [u8; 32],
    session_id: SessionId,
    peer: DeviceId,
    initiator_key: PublicKey,
    identity_key: PublicKey,
    commitment: Vec<u8>,
    purpose: Purpose,
    delegation: DelegationClaim,
    first_grant: Grant,
}

impl fmt::Debug for Responder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder")
            .field("session_id", &self.session_id)
            .field("peer", &self.peer)
            .field("purpose", &self.purpose)
            .field("delegation", &self.delegation)
            .field("ephemeral_private", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl Responder {
    /// Authorizes hello1 and returns responder state plus the hello2 JSON body.
    pub async fn on_hello1<A: Authorizer>(
        identity: &Identity,
        peer: &DeviceId,
        session_id: SessionId,
        body: &[u8],
        presence: Presence<'_>,
        authorizer: &A,
    ) -> Result<(Self, Vec<u8>), HandshakeError> {
        let hello1 = parse_hello1(body)?;
        let initiator_key_bytes = decode_field(&hello1.initiator_key).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello1 identity key.")
        })?;
        let initiator_key = public_key_from_bytes(&initiator_key_bytes)?;
        if initiator_key.device_id() != *peer {
            return Err(HandshakeError::new(
                HandshakeErrorCode::PeerKeyMismatch,
                "Initiator key does not match its device ID.",
            ));
        }
        let commitment = decode_field(&hello1.commitment).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello1 commitment.")
        })?;
        let delegation = hello1.delegation;
        let responder_key = *identity.public_key();
        let grant = authorizer
            .authorize(AuthRequest {
                stage: AuthStage::Hello1,
                peer,
                purpose: hello1.purpose,
                initiator_key: &initiator_key,
                delegation,
                presence,
            })
            .await
            .filter(|_| delegation != DelegationClaim::Invalid)
            .ok_or_else(|| {
                HandshakeError::new(HandshakeErrorCode::UnauthorizedPeer, REFUSED_AT_HELLO1)
            })?;

        let (ephemeral, ephemeral_public) = create_ephemeral()?;
        let nonce = random_bytes::<32>()?;
        let hello2 = encode_json(&Hello2Out {
            responder_key: responder_key.to_base64url(),
            ephemeral: b64::encode(&ephemeral_public),
            nonce: b64::encode(&nonce),
        })
        .map_err(|_| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Could not encode hello2.")
        })?;

        Ok((
            Self {
                ephemeral,
                ephemeral_public,
                nonce,
                session_id,
                peer: peer.clone(),
                initiator_key,
                identity_key: responder_key,
                commitment,
                purpose: hello1.purpose,
                delegation,
                first_grant: grant,
            },
            hello2,
        ))
    }

    /// Verifies hello3, reauthorizes the peer, and returns hello4 plus session keys.
    pub async fn on_hello3<A: Authorizer>(
        self,
        identity: &Identity,
        body: &[u8],
        presence: Presence<'_>,
        authorizer: &A,
    ) -> Result<(Established, Vec<u8>), HandshakeError> {
        let hello3: Hello3In = parse(body)?;
        let initiator_ephemeral = decode_field(&hello3.ephemeral).ok_or_else(|| {
            HandshakeError::new(
                HandshakeErrorCode::Protocol,
                "Invalid hello3 ephemeral key.",
            )
        })?;
        let initiator_nonce = decode_field(&hello3.nonce).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello3 nonce.")
        })?;
        let initiator_signature = decode_field(&hello3.signature).ok_or_else(|| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Invalid hello3 signature.")
        })?;
        let expected_commitment = commitment(&initiator_ephemeral, &initiator_nonce);
        if !constant_time_equal(&expected_commitment, &self.commitment) {
            return Err(HandshakeError::new(
                HandshakeErrorCode::BadCommitment,
                BAD_COMMITMENT,
            ));
        }

        if *identity.public_key() != self.identity_key {
            return Err(HandshakeError::new(
                HandshakeErrorCode::PeerKeyMismatch,
                "The responder identity changed during the handshake.",
            ));
        }
        let responder_key_bytes = self.identity_key.as_bytes();
        let transcript = transcript(&TranscriptInputs {
            purpose: self.purpose,
            session_id: &self.session_id,
            initiator_key: self.initiator_key.as_bytes(),
            responder_key: responder_key_bytes,
            commitment: &self.commitment,
            initiator_ephemeral: &initiator_ephemeral,
            initiator_nonce: &initiator_nonce,
            responder_ephemeral: &self.ephemeral_public,
            responder_nonce: &self.nonce,
        });
        if !self.initiator_key.verify(
            &signing_input(Role::Initiator, &transcript),
            &initiator_signature,
        ) {
            return Err(HandshakeError::new(
                HandshakeErrorCode::BadSignature,
                BAD_SIGNATURE,
            ));
        }

        let initiator_ephemeral = fixed_bytes::<32>(&initiator_ephemeral, MALFORMED_EPHEMERAL_KEY)?;
        let mut shared = shared_secret(self.ephemeral, &initiator_ephemeral)?;
        let keys = derive_keys(&shared, &transcript);
        shared.zeroize();
        let keys = keys?;
        let responder_signature = identity.sign(&signing_input(Role::Responder, &transcript));
        let grant = authorizer
            .authorize(AuthRequest {
                stage: AuthStage::Hello3,
                peer: &self.peer,
                purpose: self.purpose,
                initiator_key: &self.initiator_key,
                delegation: self.delegation,
                presence,
            })
            .await;
        let Some(grant) = grant.filter(|grant| *grant == self.first_grant) else {
            return Err(HandshakeError::new(
                HandshakeErrorCode::UnauthorizedPeer,
                REFUSED_AT_HELLO3,
            ));
        };

        let hello4 = encode_json(&Hello4Out {
            signature: b64::encode(&responder_signature),
        })
        .map_err(|_| {
            HandshakeError::new(HandshakeErrorCode::Protocol, "Could not encode hello4.")
        })?;
        Ok((
            Established {
                peer: self.peer,
                session_id: self.session_id,
                purpose: self.purpose,
                peer_key: self.initiator_key,
                grant: Some(grant),
                keys,
                transcript,
            },
            hello4,
        ))
    }
}

fn hkdf_expand<const N: usize>(
    shared: &[u8; 32],
    transcript: &[u8; 32],
    info: &[u8],
) -> Result<Zeroizing<[u8; N]>, HandshakeError> {
    #[derive(Debug)]
    struct OutputLength(usize);

    impl KeyType for OutputLength {
        fn len(&self) -> usize {
            self.0
        }
    }

    let salt = Salt::new(hkdf::HKDF_SHA256, transcript);
    let prk = salt.extract(shared);
    let info_parts = [info];
    let okm = prk.expand(&info_parts, OutputLength(N)).map_err(|_| {
        HandshakeError::new(
            HandshakeErrorCode::Protocol,
            "Could not derive session keys.",
        )
    })?;
    let mut output = Zeroizing::new([0; N]);
    okm.fill(output.as_mut()).map_err(|_| {
        HandshakeError::new(
            HandshakeErrorCode::Protocol,
            "Could not derive session keys.",
        )
    })?;
    Ok(output)
}

fn create_ephemeral() -> Result<(EphemeralPrivateKey, [u8; 32]), HandshakeError> {
    let private =
        EphemeralPrivateKey::generate(&agreement::X25519, &SystemRandom::new()).map_err(|_| {
            HandshakeError::new(HandshakeErrorCode::Random, "X25519 key generation failed.")
        })?;
    let public = private.compute_public_key().map_err(|_| {
        HandshakeError::new(
            HandshakeErrorCode::Protocol,
            "X25519 key generation failed.",
        )
    })?;
    let bytes = public.as_ref().try_into().map_err(|_| {
        HandshakeError::new(
            HandshakeErrorCode::Protocol,
            "X25519 key generation failed.",
        )
    })?;
    Ok((private, bytes))
}

fn random_bytes<const N: usize>() -> Result<[u8; N], HandshakeError> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| {
        HandshakeError::new(
            HandshakeErrorCode::Random,
            "Secure random source unavailable.",
        )
    })?;
    Ok(bytes)
}

fn shared_secret(
    private: EphemeralPrivateKey,
    peer_public: &[u8; 32],
) -> Result<Zeroizing<[u8; 32]>, HandshakeError> {
    let peer = agreement::UnparsedPublicKey::new(&agreement::X25519, peer_public);
    let shared = agreement::agree_ephemeral(private, &peer, |material| {
        let mut output = Zeroizing::new([0; 32]);
        if material.len() == output.len() {
            output.copy_from_slice(material);
        }
        output
    })
    .map_err(|_| HandshakeError::new(HandshakeErrorCode::WeakKey, WEAK_KEY))?;
    if shared.iter().all(|byte| *byte == 0) {
        return Err(HandshakeError::new(HandshakeErrorCode::WeakKey, WEAK_KEY));
    }
    Ok(shared)
}

/// Computes SHA-256 over the Canopy commitment label and decoded key and nonce bytes.
pub fn commitment(ephemeral: &[u8], nonce: &[u8]) -> [u8; 32] {
    let mut context = Context::new(&digest::SHA256);
    context.update(b"commit");
    context.update(ephemeral);
    context.update(nonce);
    let digest = context.finish();
    let mut commitment = [0; 32];
    commitment.copy_from_slice(digest.as_ref());
    commitment
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    #[expect(
        deprecated,
        reason = "The handshake commitment requires Ring's constant-time slice comparison."
    )]
    ring::constant_time::verify_slices_are_equal(left, right).is_ok()
}

fn public_key_from_wire(value: &str) -> Result<PublicKey, HandshakeError> {
    let bytes = decode_field(value)
        .ok_or_else(|| HandshakeError::new(HandshakeErrorCode::Protocol, MALFORMED_IDENTITY_KEY))?;
    public_key_from_bytes(&bytes)
}

fn public_key_from_bytes(bytes: &[u8]) -> Result<PublicKey, HandshakeError> {
    let bytes = <[u8; 32]>::try_from(bytes)
        .map_err(|_| HandshakeError::new(HandshakeErrorCode::Protocol, MALFORMED_IDENTITY_KEY))?;
    Ok(PublicKey::from_bytes(bytes))
}

fn fixed_bytes<const N: usize>(
    bytes: &[u8],
    error_text: &'static str,
) -> Result<[u8; N], HandshakeError> {
    bytes
        .try_into()
        .map_err(|_| HandshakeError::new(HandshakeErrorCode::Protocol, error_text))
}

fn decode_field(value: &str) -> Option<Vec<u8>> {
    if is_base64url_field(value) {
        b64::decode_lenient(value)
    } else {
        None
    }
}

fn is_base64url_field(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn encode_json<T: Serialize>(value: &T) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(value)
}

/// Canopy aborts a malformed handshake message with zod's error text. No
/// controller reads that text (only the two refusals), so fleet sends one.
const MALFORMED_MESSAGE: &str = "Malformed handshake message.";

fn malformed() -> HandshakeError {
    HandshakeError::new(HandshakeErrorCode::Protocol, MALFORMED_MESSAGE)
}

/// Parses a handshake body; unknown keys are ignored, as zod's objects do.
fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, HandshakeError> {
    serde_json::from_slice(body).map_err(|_| malformed())
}

fn parse_hello1(body: &[u8]) -> Result<Hello1In, HandshakeError> {
    let hello1: Hello1In = parse(body)?;
    if hello1.protocol == PROTOCOL {
        Ok(hello1)
    } else {
        Err(malformed())
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hello1In {
    protocol: String,
    purpose: Purpose,
    initiator_key: String,
    commitment: String,
    #[serde(default)]
    delegation: DelegationClaim,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hello2In {
    responder_key: String,
    ephemeral: String,
    nonce: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hello3In {
    ephemeral: String,
    nonce: String,
    signature: String,
}

#[derive(Debug, Deserialize)]
struct Hello4In {
    signature: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Hello1Out {
    protocol: &'static str,
    purpose: Purpose,
    initiator_key: String,
    commitment: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Hello2Out {
    responder_key: String,
    ephemeral: String,
    nonce: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Hello3Out {
    ephemeral: String,
    nonce: String,
    signature: String,
}

#[derive(Debug, Serialize)]
struct Hello4Out {
    signature: String,
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use serde_json::Value;

    use super::*;

    #[derive(Debug, Clone)]
    struct Policy {
        hello1: Option<Grant>,
        hello3: Option<Grant>,
    }

    impl Authorizer for Policy {
        fn authorize(
            &self,
            request: AuthRequest<'_>,
        ) -> impl Future<Output = Option<Grant>> + Send {
            let grant = match request.stage {
                AuthStage::Hello1 => self.hello1.clone(),
                AuthStage::Hello3 => self.hello3.clone(),
            };
            std::future::ready(grant)
        }
    }

    #[derive(Debug, Clone, Copy)]
    struct InspectDelegation;

    impl Authorizer for InspectDelegation {
        fn authorize(
            &self,
            request: AuthRequest<'_>,
        ) -> impl Future<Output = Option<Grant>> + Send {
            std::future::ready(
                (request.stage == AuthStage::Hello1
                    && request.purpose == Purpose::Control
                    && request.peer == &request.initiator_key.device_id()
                    && request.delegation == DelegationClaim::Invalid
                    && request.presence.relay_binds_kind
                    && request
                        .presence
                        .device
                        .is_some_and(|device| device.device_id == *request.peer))
                .then(grant),
            )
        }
    }

    fn identity() -> Identity {
        let document = Identity::generate_pkcs8().expect("identity generation");
        Identity::from_pkcs8(&document).expect("valid generated key")
    }

    fn policy(grant: Grant) -> Policy {
        Policy {
            hello1: Some(grant.clone()),
            hello3: Some(grant),
        }
    }

    fn grant() -> Grant {
        Grant {
            kind: DeviceKind::Desktop,
            kind_authenticated: false,
            delegated: None,
        }
    }

    fn presence() -> Presence<'static> {
        Presence {
            device: None,
            relay_binds_kind: false,
        }
    }

    fn value(body: &[u8]) -> Value {
        serde_json::from_slice(body).expect("valid JSON")
    }

    fn body(value: &Value) -> Vec<u8> {
        serde_json::to_vec(value).expect("valid JSON value")
    }

    fn with_unknown_field(bytes: &[u8]) -> Vec<u8> {
        let mut value = value(bytes);
        value["unknown"] = Value::Bool(true);
        body(&value)
    }

    fn noncanonical_trailing_bits(value: &str) -> String {
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut bytes = value.as_bytes().to_vec();
        let last_index = bytes.len() - 1;
        let index = alphabet
            .iter()
            .position(|byte| *byte == bytes[last_index])
            .expect("base64url alphabet");
        bytes[last_index] = alphabet[(index / 16) * 16 + 1];
        String::from_utf8(bytes).expect("base64url is ASCII")
    }

    fn assert_error(error: &HandshakeError, code: HandshakeErrorCode, text: &str) {
        assert_eq!(error.code(), code);
        assert_eq!(error.abort_message(), text);
    }

    #[tokio::test]
    async fn pair_and_control_round_trips_authenticate_both_transcript_signatures() {
        for (purpose, session_byte) in [(Purpose::Pair, 1), (Purpose::Control, 2)] {
            let initiator_identity = identity();
            let responder_identity = identity();
            let session_id = SessionId([session_byte; 16]);
            let grant = grant();
            let policy = policy(grant.clone());
            let (initiator, hello1) = Initiator::start(
                &initiator_identity,
                purpose,
                session_id,
                &responder_identity.device_id(),
                (purpose == Purpose::Control).then_some(*responder_identity.public_key()),
            )
            .expect("start initiator");
            let (responder, hello2) = Responder::on_hello1(
                &responder_identity,
                &initiator_identity.device_id(),
                session_id,
                &with_unknown_field(&hello1),
                presence(),
                &policy,
            )
            .await
            .expect("accept hello1 with unknown fields");
            let (initiator, hello3) = initiator
                .on_hello2(&initiator_identity, &with_unknown_field(&hello2))
                .expect("accept hello2 with unknown fields");
            let (responder_established, hello4) = responder
                .on_hello3(
                    &responder_identity,
                    &with_unknown_field(&hello3),
                    presence(),
                    &policy,
                )
                .await
                .expect("accept hello3 with unknown fields");
            let initiator_established = initiator
                .on_hello4(&with_unknown_field(&hello4))
                .expect("accept hello4 with unknown fields");

            assert_eq!(
                initiator_established.transcript,
                responder_established.transcript
            );
            assert_eq!(
                initiator_established.keys.initiator_to_responder,
                responder_established.keys.initiator_to_responder
            );
            assert_eq!(
                initiator_established.keys.responder_to_initiator,
                responder_established.keys.responder_to_initiator
            );
            assert_eq!(
                initiator_established.keys.sas,
                responder_established.keys.sas
            );
            assert_eq!(initiator_established.grant, None);
            assert_eq!(responder_established.grant, Some(grant));

            if purpose == Purpose::Pair {
                let secret =
                    crate::pairing::PairingSecret::from_bytes(&[0x44; 32]).expect("pairing secret");
                let proof = crate::pairing::proof(&secret, &initiator_established.transcript);
                assert!(crate::pairing::verify_proof(
                    &secret,
                    &responder_established.transcript,
                    &proof
                ));
            }
        }
    }

    #[tokio::test]
    async fn malformed_delegation_is_never_accepted_even_by_a_permissive_authorizer() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let peer = initiator_identity.device_id();
        let session_id = SessionId([3; 16]);
        let device = DeviceInfo {
            device_id: peer.clone(),
            name: "Controller".to_owned(),
            platform: crate::device::Platform::Linux,
            kind: Some(DeviceKind::Hosted),
            app_version: "1".to_owned(),
            public_key: *initiator_identity.public_key(),
            accepts_remote_control: true,
        };
        let presence = Presence {
            device: Some(&device),
            relay_binds_kind: true,
        };
        let (_, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Control,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let without = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence,
            &InspectDelegation,
        )
        .await
        .expect_err("no delegation");
        assert_eq!(without.abort_message(), REFUSED_AT_HELLO1);
        let mut hello1 = value(&hello1);
        for delegation in [serde_json::json!({ "rootPublicKey": "x" }), Value::Null] {
            hello1["delegation"] = delegation;
            assert!(
                Responder::on_hello1(
                    &responder_identity,
                    &peer,
                    session_id,
                    &body(&hello1),
                    presence,
                    &InspectDelegation,
                )
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn malformed_messages_abort_as_protocol_errors() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let peer = initiator_identity.device_id();
        let session_id = SessionId([4; 16]);
        let policy = policy(grant());
        let (_, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let valid = value(&hello1);
        let mut bodies = vec![b"{".to_vec(), b"null".to_vec()];
        for (field, bad) in [
            ("protocol", Value::from("canopy-remote-control/2")),
            ("purpose", Value::from("other")),
            ("commitment", Value::from("AAAA+")),
            ("initiatorKey", Value::from(7)),
        ] {
            let mut hello1 = valid.clone();
            hello1[field] = bad;
            bodies.push(body(&hello1));
        }
        for body in bodies {
            let error = Responder::on_hello1(
                &responder_identity,
                &peer,
                session_id,
                &body,
                presence(),
                &policy,
            )
            .await
            .expect_err("malformed hello1");
            assert_eq!(error.code(), HandshakeErrorCode::Protocol);
        }

        let (responder, _) = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &policy,
        )
        .await
        .expect("accept hello1");
        let error = responder
            .on_hello3(&responder_identity, b"{}", presence(), &policy)
            .await
            .expect_err("empty hello3");
        assert_eq!(error.code(), HandshakeErrorCode::Protocol);

        let (waiting, _) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let error = waiting
            .on_hello2(&initiator_identity, b"{}")
            .expect_err("empty hello2");
        assert_eq!(error.code(), HandshakeErrorCode::Protocol);
    }

    #[tokio::test]
    async fn identity_key_binding_and_malformed_identity_text_are_enforced() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let other_peer = identity().device_id();
        let session_id = SessionId([5; 16]);
        let hello1 = serde_json::json!({
            "protocol": PROTOCOL,
            "purpose": "pair",
            "initiatorKey": "AA",
            "commitment": "A",
        });
        let error = Responder::on_hello1(
            &responder_identity,
            &initiator_identity.device_id(),
            session_id,
            &body(&hello1),
            presence(),
            &policy(grant()),
        )
        .await
        .expect_err("short decoded identity key is rejected");
        assert_error(
            &error,
            HandshakeErrorCode::Protocol,
            "Device public key must be a raw 32-byte Ed25519 key.",
        );

        let (_, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let error = Responder::on_hello1(
            &responder_identity,
            &other_peer,
            session_id,
            &hello1,
            presence(),
            &policy(grant()),
        )
        .await
        .expect_err("relay sender id must match the initiator key");
        assert_error(
            &error,
            HandshakeErrorCode::PeerKeyMismatch,
            "Initiator key does not match its device ID.",
        );
    }

    #[test]
    fn initiator_enforces_exact_pin_text_and_responder_device_id() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let wrong_identity = identity();
        let session_id = SessionId([6; 16]);
        let (state, _) = Initiator::start(
            &initiator_identity,
            Purpose::Control,
            session_id,
            &responder_identity.device_id(),
            Some(*wrong_identity.public_key()),
        )
        .expect("start initiator");
        let hello2 = serde_json::json!({
            "responderKey": responder_identity.public_key().to_base64url(),
            "ephemeral": b64::encode(&[0; 32]),
            "nonce": b64::encode(&[0; 32]),
        });
        let error = state
            .on_hello2(&initiator_identity, &body(&hello2))
            .expect_err("wrong pin is refused");
        assert_error(
            &error,
            HandshakeErrorCode::PeerKeyMismatch,
            "The other computer presented a different key than the one paired.",
        );

        let (state, _) = Initiator::start(
            &initiator_identity,
            Purpose::Control,
            session_id,
            &responder_identity.device_id(),
            Some(*responder_identity.public_key()),
        )
        .expect("start pinned initiator");
        let hello2 = serde_json::json!({
            "responderKey": noncanonical_trailing_bits(&responder_identity.public_key().to_base64url()),
            "ephemeral": b64::encode(&[0; 32]),
            "nonce": b64::encode(&[0; 32]),
        });
        let error = state
            .on_hello2(&initiator_identity, &body(&hello2))
            .expect_err("wire pin comparison preserves the received spelling");
        assert_error(
            &error,
            HandshakeErrorCode::PeerKeyMismatch,
            "The other computer presented a different key than the one paired.",
        );

        let (state, _) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &wrong_identity.device_id(),
            None,
        )
        .expect("start initiator for another peer");
        let hello2 = serde_json::json!({
            "responderKey": responder_identity.public_key().to_base64url(),
            "ephemeral": b64::encode(&[0; 32]),
            "nonce": b64::encode(&[0; 32]),
        });
        let error = state
            .on_hello2(&initiator_identity, &body(&hello2))
            .expect_err("responder key must hash to the addressed device id");
        assert_error(
            &error,
            HandshakeErrorCode::PeerKeyMismatch,
            "The other computer key does not match its device ID.",
        );
    }

    #[tokio::test]
    async fn hello1_refusal_and_hello3_grant_recheck_keep_canopy_text() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let peer = initiator_identity.device_id();
        let session_id = SessionId([7; 16]);
        let (_, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Control,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let denied = Policy {
            hello1: None,
            hello3: Some(grant()),
        };
        let error = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &denied,
        )
        .await
        .expect_err("hello1 refusal is rejected");
        assert_error(
            &error,
            HandshakeErrorCode::UnauthorizedPeer,
            REFUSED_AT_HELLO1,
        );

        for hello3_grant in [
            None,
            Some(Grant {
                kind: DeviceKind::Browser,
                kind_authenticated: false,
                delegated: None,
            }),
            Some(Grant {
                kind: DeviceKind::Desktop,
                kind_authenticated: true,
                delegated: None,
            }),
        ] {
            let (initiator, hello1) = Initiator::start(
                &initiator_identity,
                Purpose::Control,
                session_id,
                &responder_identity.device_id(),
                None,
            )
            .expect("start initiator");
            let first = Policy {
                hello1: Some(grant()),
                hello3: hello3_grant,
            };
            let (responder, hello2) = Responder::on_hello1(
                &responder_identity,
                &peer,
                session_id,
                &hello1,
                presence(),
                &first,
            )
            .await
            .expect("allow hello1");
            let (_, hello3) = initiator
                .on_hello2(&initiator_identity, &hello2)
                .expect("make hello3");
            let error = responder
                .on_hello3(&responder_identity, &hello3, presence(), &first)
                .await
                .expect_err("refused or changed grant is rejected");
            assert_error(
                &error,
                HandshakeErrorCode::UnauthorizedPeer,
                REFUSED_AT_HELLO3,
            );
        }
    }

    #[tokio::test]
    async fn delegation_survives_both_stages_and_grant_equality_checks_every_root_field() {
        use std::sync::Mutex;

        use crate::delegation::FirstPartyClient::{Discord, Slack};

        struct Capture {
            calls: Mutex<Vec<(AuthStage, DelegationClaim)>>,
            first: Grant,
            last: Grant,
        }
        impl Authorizer for Capture {
            fn authorize(
                &self,
                request: AuthRequest<'_>,
            ) -> impl Future<Output = Option<Grant>> + Send {
                self.calls
                    .lock()
                    .unwrap()
                    .push((request.stage, request.delegation));
                std::future::ready(Some(match request.stage {
                    AuthStage::Hello1 => self.first.clone(),
                    AuthStage::Hello3 => self.last.clone(),
                }))
            }
        }
        let initiator_identity = identity();
        let responder_identity = identity();
        let root = identity();
        let other = identity();
        let expires_at_ms = 1_700_000_000_000;
        let claim_for = |first_party_client| HostedDelegation {
            root_public_key: *root.public_key(),
            session_public_key: *initiator_identity.public_key(),
            expires_at_ms,
            first_party_client,
            signature: root.sign(&crate::delegation::signing_bytes(
                initiator_identity.public_key(),
                expires_at_ms,
                first_party_client,
            )),
        };
        let grant_for = |first_party_client| Grant {
            kind: DeviceKind::Hosted,
            kind_authenticated: true,
            delegated: Some(DelegatedGrant {
                root_device: root.device_id(),
                root_key: *root.public_key(),
                expires_at_ms,
                first_party_client,
            }),
        };
        let slack = Some(Slack);
        let mut variants = vec![
            (None, grant_for(None), true),
            (slack, grant_for(slack), true),
            (None, grant_for(slack), false),
            (slack, grant_for(None), false),
            (slack, grant_for(Some(Discord)), false),
        ];
        let mut missing = grant_for(slack);
        missing.delegated = None;
        variants.push((slack, missing, false));
        for field in 0..3 {
            let mut changed = grant_for(slack);
            let delegated = changed.delegated.as_mut().unwrap();
            match field {
                0 => delegated.root_device = other.device_id(),
                1 => delegated.root_key = *other.public_key(),
                _ => delegated.expires_at_ms += 1,
            }
            variants.push((slack, changed, false));
        }
        for (client, last, accepted) in variants {
            let claim = claim_for(client);
            let first = grant_for(client);
            let policy = Capture {
                calls: Mutex::default(),
                first: first.clone(),
                last,
            };
            let session_id = SessionId([19; 16]);
            let (initiator, hello1) = Initiator::start_with_delegation(
                &initiator_identity,
                Purpose::Control,
                session_id,
                &responder_identity.device_id(),
                None,
                Some(serde_json::to_value(claim).unwrap()),
            )
            .unwrap();
            let (responder, hello2) = Responder::on_hello1(
                &responder_identity,
                &initiator_identity.device_id(),
                session_id,
                &hello1,
                presence(),
                &policy,
            )
            .await
            .unwrap();
            let (_, hello3) = initiator.on_hello2(&initiator_identity, &hello2).unwrap();
            let result = responder
                .on_hello3(&responder_identity, &hello3, presence(), &policy)
                .await;
            let delegated = policy.last.delegated.as_ref();
            let end = delegated.and_then(|grant| grant.first_party_client);
            assert_eq!(result.is_ok(), accepted, "client: {client:?} -> {end:?}");
            if accepted {
                assert_eq!(result.unwrap().0.grant, Some(first.clone()));
            } else {
                assert_eq!(result.unwrap_err().abort_message(), REFUSED_AT_HELLO3);
            }
            assert_eq!(
                *policy.calls.lock().unwrap(),
                vec![
                    (AuthStage::Hello1, DelegationClaim::Valid(claim)),
                    (AuthStage::Hello3, DelegationClaim::Valid(claim)),
                ]
            );
        }
    }

    #[tokio::test]
    async fn commitment_signature_and_transcript_tampering_are_rejected() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let peer = initiator_identity.device_id();
        let session_id = SessionId([8; 16]);
        let policy = policy(grant());
        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let mut altered_hello1 = value(&hello1);
        altered_hello1["commitment"] = Value::String(b64::encode(&[9; 32]));
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &body(&altered_hello1),
            presence(),
            &policy,
        )
        .await
        .expect("accept a structurally valid commitment");
        let (_, hello3) = initiator
            .on_hello2(&initiator_identity, &hello2)
            .expect("make hello3");
        let error = responder
            .on_hello3(&responder_identity, &hello3, presence(), &policy)
            .await
            .expect_err("changed commitment fails constant-time comparison");
        assert_error(&error, HandshakeErrorCode::BadCommitment, BAD_COMMITMENT);

        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &policy,
        )
        .await
        .expect("accept hello1");
        let (_, hello3) = initiator
            .on_hello2(&initiator_identity, &hello2)
            .expect("make hello3");
        let mut hello3 = value(&hello3);
        hello3["signature"] = Value::String(b64::encode(&[8; 64]));
        let error = responder
            .on_hello3(&responder_identity, &body(&hello3), presence(), &policy)
            .await
            .expect_err("tampered initiator signature is rejected");
        assert_error(&error, HandshakeErrorCode::BadSignature, BAD_SIGNATURE);

        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &policy,
        )
        .await
        .expect("accept hello1");
        let mut altered_hello2 = value(&hello2);
        altered_hello2["nonce"] = Value::String(b64::encode(&[7; 32]));
        let (_, hello3) = initiator
            .on_hello2(&initiator_identity, &body(&altered_hello2))
            .expect("sign transcript containing altered responder nonce");
        let error = responder
            .on_hello3(&responder_identity, &hello3, presence(), &policy)
            .await
            .expect_err("responder nonce mismatch invalidates initiator signature");
        assert_error(&error, HandshakeErrorCode::BadSignature, BAD_SIGNATURE);
    }

    #[tokio::test]
    async fn responder_signature_tampering_is_rejected_by_initiator() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let session_id = SessionId([9; 16]);
        let policy = policy(grant());
        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &initiator_identity.device_id(),
            session_id,
            &hello1,
            presence(),
            &policy,
        )
        .await
        .expect("accept hello1");
        let (initiator, hello3) = initiator
            .on_hello2(&initiator_identity, &hello2)
            .expect("make hello3");
        let (_, hello4) = responder
            .on_hello3(&responder_identity, &hello3, presence(), &policy)
            .await
            .expect("accept hello3");
        let mut hello4 = value(&hello4);
        hello4["signature"] = Value::String(b64::encode(&[6; 64]));
        let error = initiator
            .on_hello4(&body(&hello4))
            .expect_err("tampered responder signature is rejected");
        assert_error(&error, HandshakeErrorCode::BadSignature, BAD_SIGNATURE);
    }

    #[tokio::test]
    async fn zero_shared_secret_is_rejected() {
        let error = derive_keys(&[0; 32], &[0; 32]).expect_err("zero secret cannot derive keys");
        assert_error(&error, HandshakeErrorCode::WeakKey, WEAK_KEY);

        let initiator_identity = identity();
        let responder_identity = identity();
        let session_id = SessionId([10; 16]);
        let nonce = [0; 32];
        let commitment = commitment(&[0; 32], &nonce);
        let hello1 = encode_json(&Hello1Out {
            protocol: PROTOCOL,
            purpose: Purpose::Pair,
            initiator_key: initiator_identity.public_key().to_base64url(),
            commitment: b64::encode(&commitment),
        })
        .expect("encode zero-key hello1");
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &initiator_identity.device_id(),
            session_id,
            &hello1,
            presence(),
            &policy(grant()),
        )
        .await
        .expect("accept hello1");
        let responder_hello2: Hello2In =
            serde_json::from_slice(&hello2).expect("generated hello2 is valid JSON");
        let responder_ephemeral = decode_field(&responder_hello2.ephemeral)
            .and_then(|bytes| fixed_bytes::<32>(&bytes, MALFORMED_EPHEMERAL_KEY).ok())
            .expect("responder ephemeral");
        let responder_nonce = decode_field(&responder_hello2.nonce).expect("responder nonce");
        let transcript = transcript(&TranscriptInputs {
            purpose: Purpose::Pair,
            session_id: &session_id,
            initiator_key: initiator_identity.public_key().as_bytes(),
            responder_key: responder_identity.public_key().as_bytes(),
            commitment: &commitment,
            initiator_ephemeral: &[0; 32],
            initiator_nonce: &nonce,
            responder_ephemeral: &responder_ephemeral,
            responder_nonce: &responder_nonce,
        });
        let hello3 = encode_json(&Hello3Out {
            ephemeral: b64::encode(&[0; 32]),
            nonce: b64::encode(&nonce),
            signature: b64::encode(
                &initiator_identity.sign(&signing_input(Role::Initiator, &transcript)),
            ),
        })
        .expect("encode zero-key hello3");
        let error = responder
            .on_hello3(&responder_identity, &hello3, presence(), &policy(grant()))
            .await
            .expect_err("X25519 rejects the all-zero shared secret");
        assert_error(&error, HandshakeErrorCode::WeakKey, WEAK_KEY);
    }

    #[tokio::test]
    async fn responder_identity_cannot_change_between_messages() {
        let initiator_identity = identity();
        let responder_identity = identity();
        let replacement_identity = identity();
        let session_id = SessionId([11; 16]);
        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &initiator_identity.device_id(),
            session_id,
            &hello1,
            presence(),
            &policy(grant()),
        )
        .await
        .expect("accept hello1");
        let (_, hello3) = initiator
            .on_hello2(&initiator_identity, &hello2)
            .expect("make hello3");
        let error = responder
            .on_hello3(&replacement_identity, &hello3, presence(), &policy(grant()))
            .await
            .expect_err("responder key must match the key advertised in hello2");
        assert_error(
            &error,
            HandshakeErrorCode::PeerKeyMismatch,
            "The responder identity changed during the handshake.",
        );
    }

    #[tokio::test]
    async fn responder_authorization_futures_are_send() {
        fn assert_send<T: Send>(future: T) {
            drop(future);
        }

        let initiator_identity = identity();
        let responder_identity = identity();
        let peer = initiator_identity.device_id();
        let session_id = SessionId([12; 16]);
        let (initiator, hello1) = Initiator::start(
            &initiator_identity,
            Purpose::Pair,
            session_id,
            &responder_identity.device_id(),
            None,
        )
        .expect("start initiator");
        assert_send(Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &policy(grant()),
        ));
        let (responder, hello2) = Responder::on_hello1(
            &responder_identity,
            &peer,
            session_id,
            &hello1,
            presence(),
            &policy(grant()),
        )
        .await
        .expect("accept hello1");
        let (_, hello3) = initiator
            .on_hello2(&initiator_identity, &hello2)
            .expect("make hello3");
        assert_send(responder.on_hello3(
            &responder_identity,
            &hello3,
            presence(),
            &policy(grant()),
        ));
    }
}
