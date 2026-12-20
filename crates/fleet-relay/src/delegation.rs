//! Hosted roots sign a short-lived session key (Canopy security.ts).

use serde::{Deserialize, Serialize};

use crate::{PublicKey, b64};

/// A delegation may last at most ten minutes from authorization.
pub const HOSTED_DELEGATION_MAX_MS: u64 = 600_000;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FirstPartyClient {
    Slack,
    Telegram,
    Discord,
    Webhook,
    WebhookWorkflow,
    Linear,
    BotTriggers,
}

impl FirstPartyClient {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Slack => "slack",
            Self::Telegram => "telegram",
            Self::Discord => "discord",
            Self::Webhook => "webhook",
            Self::WebhookWorkflow => "webhook-workflow",
            Self::Linear => "linear",
            Self::BotTriggers => "bot-triggers",
        }
    }
}

/// A hosted root authorizes one session key until this expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostedDelegation {
    /// The paired hosted root key.
    pub root_public_key: PublicKey,
    /// The ephemeral controller identity key.
    pub session_public_key: PublicKey,
    /// The expiry in Unix milliseconds.
    pub expires_at_ms: u64,
    pub first_party_client: Option<FirstPartyClient>,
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
    let first_party_client = match object.get("firstPartyClient") {
        None => None,
        Some(value) if value.is_string() => Some(FirstPartyClient::deserialize(value).ok()?),
        Some(_) => return None,
    };
    if object.len() != 4 + usize::from(first_party_client.is_some()) {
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
        first_party_client,
        signature: b64::decode_canonical(object.get("signature")?.as_str()?)?,
    })
}

impl Serialize for HostedDelegation {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let fields = 4 + usize::from(self.first_party_client.is_some());
        let mut object = serializer.serialize_struct("HostedDelegation", fields)?;
        object.serialize_field("rootPublicKey", &self.root_public_key.to_base64url())?;
        object.serialize_field("sessionPublicKey", &self.session_public_key.to_base64url())?;
        object.serialize_field("expiresAt", &self.expires_at_ms)?;
        object.serialize_field("signature", &b64::encode(&self.signature))?;
        if let Some(client) = self.first_party_client {
            object.serialize_field("firstPartyClient", client.as_str())?;
        }
        object.end()
    }
}

pub fn signing_bytes(
    session_public_key: &PublicKey,
    expires_at_ms: u64,
    first_party_client: Option<FirstPartyClient>,
) -> Vec<u8> {
    let client = first_party_client.map(FirstPartyClient::as_str);
    let label = if client.is_some() {
        b"canopy-hosted-delegation-v2"
    } else {
        b"canopy-hosted-delegation-v1"
    };
    let mut bytes = Vec::with_capacity(label.len() + 44 + client.map_or(0, |name| 4 + name.len()));
    bytes.extend_from_slice(label);
    bytes.extend_from_slice(&32_u32.to_be_bytes());
    bytes.extend_from_slice(session_public_key.as_bytes());
    bytes.extend_from_slice(&expires_at_ms.to_be_bytes());
    if let Some(name) = client {
        let length = u32::try_from(name.len()).unwrap_or(u32::MAX);
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(name.as_bytes());
    }
    bytes
}

/// Verifies the root signature. The caller must check expiry and root trust.
pub fn verify_signature(delegation: &HostedDelegation) -> bool {
    delegation.root_public_key.verify(
        &signing_bytes(
            &delegation.session_public_key,
            delegation.expires_at_ms,
            delegation.first_party_client,
        ),
        &delegation.signature,
    )
}
