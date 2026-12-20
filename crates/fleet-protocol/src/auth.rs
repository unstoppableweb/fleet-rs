//! Challenge/response authentication primitives.
//!
//! The daemon sends a random [`Nonce`]; the client answers with
//! `HMAC-SHA256(token, nonce)` as a [`Proof`]. The token itself never crosses
//! the wire.

use std::fmt;

use data_encoding::HEXLOWER;
use hmac::{Hmac, Mac as _};
use rand::RngExt as _;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::Sha256;

/// Length of nonces and proofs in bytes.
pub const AUTH_LEN: usize = 32;

const SERVER_TOKEN_DOMAIN: &[u8] = b"fleet-server-token-v1\0";
const SERVER_SESSION_DOMAIN: &[u8] = b"fleet-server-session-v1\0";
const SERVER_REMOTE_DOMAIN: &[u8] = b"fleet-server-remote-v1\0";

type HmacSha256 = Hmac<Sha256>;

fn mac(token: &[u8], nonce: &[u8]) -> HmacSha256 {
    // HMAC accepts keys of any length, so this cannot fail.
    let mut mac = <HmacSha256 as hmac::KeyInit>::new_from_slice(token)
        .unwrap_or_else(|_| unreachable!("HMAC accepts any key length"));
    mac.update(nonce);
    mac
}

fn server_mac(
    key: &[u8],
    domain: &[u8],
    cn: &Nonce,
    sn: &Nonce,
    pid: u32,
    inst: Option<&Nonce>,
) -> HmacSha256 {
    let mut m = <HmacSha256 as hmac::KeyInit>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts any key length"));
    m.update(domain);
    m.update(cn.as_bytes());
    m.update(sn.as_bytes());
    m.update(&pid.to_le_bytes());
    if let Some(id) = inst {
        m.update(id.as_bytes());
    }
    m
}

/// Computes `HMAC-SHA256(token, nonce)`.
#[must_use]
pub fn auth_proof(token: &[u8], nonce: &[u8]) -> [u8; AUTH_LEN] {
    mac(token, nonce).finalize().into_bytes().into()
}

/// Checks a client's proof in constant time.
#[must_use]
pub fn verify_proof(token: &[u8], nonce: &[u8], proof: &[u8]) -> bool {
    mac(token, nonce).verify_slice(proof).is_ok()
}

/// Computes the server-side token proof bound to both nonces, `pid`, and `instance_id`.
#[must_use]
pub fn server_token_proof(token: &[u8], cn: &Nonce, sn: &Nonce, pid: u32, inst: &Nonce) -> Proof {
    Proof(
        server_mac(token, SERVER_TOKEN_DOMAIN, cn, sn, pid, Some(inst))
            .finalize()
            .into_bytes()
            .into(),
    )
}

/// Checks a server-side token proof in constant time.
#[must_use]
pub fn verify_server_token_proof(
    token: &[u8],
    cn: &Nonce,
    sn: &Nonce,
    pid: u32,
    inst: &Nonce,
    proof: &Proof,
) -> bool {
    server_mac(token, SERVER_TOKEN_DOMAIN, cn, sn, pid, Some(inst))
        .verify_slice(&proof.0)
        .is_ok()
}

/// Computes the server-side session proof bound to both nonces and `pid`.
#[must_use]
pub fn server_session_proof(secret: &[u8], cn: &Nonce, sn: &Nonce, pid: u32) -> Proof {
    Proof(
        server_mac(secret, SERVER_SESSION_DOMAIN, cn, sn, pid, None)
            .finalize()
            .into_bytes()
            .into(),
    )
}

/// Checks a server-side session proof in constant time.
#[must_use]
pub fn verify_server_session_proof(
    secret: &[u8],
    cn: &Nonce,
    sn: &Nonce,
    pid: u32,
    proof: &Proof,
) -> bool {
    server_mac(secret, SERVER_SESSION_DOMAIN, cn, sn, pid, None)
        .verify_slice(&proof.0)
        .is_ok()
}

/// Computes the server-side remote proof bound to both nonces and `pid`.
#[must_use]
pub fn server_remote_proof(secret: &[u8], cn: &Nonce, sn: &Nonce, pid: u32) -> Proof {
    Proof(
        server_mac(secret, SERVER_REMOTE_DOMAIN, cn, sn, pid, None)
            .finalize()
            .into_bytes()
            .into(),
    )
}

/// Checks a server-side remote proof in constant time.
#[must_use]
pub fn verify_server_remote_proof(
    secret: &[u8],
    cn: &Nonce,
    sn: &Nonce,
    pid: u32,
    proof: &Proof,
) -> bool {
    server_mac(secret, SERVER_REMOTE_DOMAIN, cn, sn, pid, None)
        .verify_slice(&proof.0)
        .is_ok()
}

/// Serializes 32 bytes as 64 lowercase hex characters.
fn serialize_hex<S: Serializer>(bytes: &[u8; AUTH_LEN], serializer: S) -> Result<S::Ok, S::Error> {
    let mut buf = [0u8; AUTH_LEN * 2];
    HEXLOWER.encode_mut(bytes, &mut buf);
    // Hex output is always ASCII, so this cannot fail.
    let text = std::str::from_utf8(&buf).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(text)
}

/// Parses 64 hex characters (either case) into 32 bytes.
fn deserialize_hex<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; AUTH_LEN], D::Error> {
    struct HexVisitor;

    impl Visitor<'_> for HexVisitor {
        type Value = [u8; AUTH_LEN];

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{} hex characters", AUTH_LEN * 2)
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            let mut out = [0u8; AUTH_LEN];
            if v.len() != AUTH_LEN * 2 {
                return Err(E::invalid_length(v.len(), &self));
            }
            let lower = v.to_ascii_lowercase();
            HEXLOWER
                .decode_mut(lower.as_bytes(), &mut out)
                .map_err(|e| E::custom(e.error))?;
            Ok(out)
        }
    }

    deserializer.deserialize_str(HexVisitor)
}

/// Random per-connection challenge issued by the daemon (32 bytes, hex on the
/// wire).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Nonce(pub [u8; AUTH_LEN]);

impl Nonce {
    /// A fresh nonce from the thread-local CSPRNG.
    #[must_use]
    pub fn random() -> Self {
        let mut bytes = [0u8; AUTH_LEN];
        rand::rng().fill(&mut bytes);
        Self(bytes)
    }

    /// The raw bytes, as fed to [`auth_proof`].
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; AUTH_LEN] {
        &self.0
    }
}

impl fmt::Debug for Nonce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Nonce({})", HEXLOWER.encode(&self.0))
    }
}

impl Serialize for Nonce {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_hex(&self.0, serializer)
    }
}

impl<'de> Deserialize<'de> for Nonce {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_hex(deserializer).map(Self)
    }
}

/// The client's answer to a [`Nonce`]: `HMAC-SHA256(token, nonce)` (hex on the
/// wire). Not secret on its own, but single-use per connection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Proof(pub [u8; AUTH_LEN]);

impl Proof {
    /// All-zero proof sent as `Auth.proof` by a client that holds only a
    /// session credential; this does not authenticate against a real token.
    pub const ZERO: Self = Self([0; AUTH_LEN]);

    /// Computes the proof for `nonce` under `token`.
    #[must_use]
    pub fn compute(token: &[u8], nonce: &Nonce) -> Self {
        Self(auth_proof(token, nonce.as_bytes()))
    }

    /// Constant-time check against `token` and `nonce`.
    #[must_use]
    pub fn verify(&self, token: &[u8], nonce: &Nonce) -> bool {
        verify_proof(token, nonce.as_bytes(), &self.0)
    }
}

impl fmt::Debug for Proof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Proof({})", HEXLOWER.encode(&self.0))
    }
}

impl Serialize for Proof {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_hex(&self.0, serializer)
    }
}

impl<'de> Deserialize<'de> for Proof {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_hex(deserializer).map(Self)
    }
}
