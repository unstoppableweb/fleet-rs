//! Hosted roots sign a short-lived session key (Canopy security.ts).

use serde::{Deserialize, Serialize};

use crate::{PublicKey, b64};

/// A delegation may last at most ten minutes from authorization.
pub const HOSTED_DELEGATION_MAX_MS: u64 = 600_000;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// A hosted root authorizes one session key until this expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostedDelegation {
    /// The paired hosted root key.
    pub root_public_key: PublicKey,
    /// The ephemeral controller identity key.
    pub session_public_key: PublicKey,
    /// The expiry in Unix milliseconds.
    pub expires_at_ms: u64,
    /// The root's Ed25519 signature.
    pub signature: [u8; 64],
}

/// Preserves malformed presence so policy cannot treat it as absent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DelegationClaim {
    /// Hello1 did not contain delegation.
    #[default]
    Absent,
    /// Hello1 contained a value outside the exact delegation schema.
    Invalid,
    /// Hello1 contained a schema-valid claim. Policy must still verify it.
    Valid(HostedDelegation),
}

impl<'de> Deserialize<'de> for DelegationClaim {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        Ok(parse_claim(&value).map_or(Self::Invalid, Self::Valid))
    }
}

fn parse_claim(value: &serde_json::Value) -> Option<HostedDelegation> {
    let object = value.as_object()?;
    if object.len() != 4 {
        return None;
    }
    let expires_at_ms = object.get("expiresAt")?.as_f64()?;
    if !(1.0..=MAX_SAFE_INTEGER).contains(&expires_at_ms) || expires_at_ms.fract() != 0.0 {
        return None;
    }
    // The range above proves this conversion is exact.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "validated positive safe integer"
    )]
    let expires_at_ms = expires_at_ms as u64;
    Some(HostedDelegation {
        root_public_key: PublicKey::from_bytes(b64::decode_canonical(
            object.get("rootPublicKey")?.as_str()?,
        )?),
        session_public_key: PublicKey::from_bytes(b64::decode_canonical(
            object.get("sessionPublicKey")?.as_str()?,
        )?),
        expires_at_ms,
        signature: b64::decode_canonical(object.get("signature")?.as_str()?)?,
    })
}

impl Serialize for HostedDelegation {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut object = serializer.serialize_struct("HostedDelegation", 4)?;
        object.serialize_field("rootPublicKey", &self.root_public_key.to_base64url())?;
        object.serialize_field("sessionPublicKey", &self.session_public_key.to_base64url())?;
        object.serialize_field("expiresAt", &self.expires_at_ms)?;
        object.serialize_field("signature", &b64::encode(&self.signature))?;
        object.end()
    }
}

/// Builds UTF-8 label || u32be key length || raw session key || u64be expiry.
pub fn signing_bytes(session_public_key: &PublicKey, expires_at_ms: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(69);
    bytes.extend_from_slice(b"canopy-hosted-delegation-v1");
    bytes.extend_from_slice(&32_u32.to_be_bytes());
    bytes.extend_from_slice(session_public_key.as_bytes());
    bytes.extend_from_slice(&expires_at_ms.to_be_bytes());
    bytes
}

/// Verifies the root signature. The caller must check expiry and root trust.
pub fn verify_signature(delegation: &HostedDelegation) -> bool {
    delegation.root_public_key.verify(
        &signing_bytes(&delegation.session_public_key, delegation.expires_at_ms),
        &delegation.signature,
    )
}
