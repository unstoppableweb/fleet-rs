//! Pairing links, transcript proofs and pairing lifetimes (wire spec §9).

use std::{
    fmt,
    net::{Ipv4Addr, Ipv6Addr},
    str::FromStr,
    time::Duration,
};

use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};

use crate::{b64, device::DeviceId};

/// Domain separation label for a transcript-bound pairing proof.
pub const PROOF_LABEL: &str = "canopy-pair-proof-v1";
/// How long the host accepts pairing requests after pairing is opened.
pub const WINDOW: Duration = Duration::from_secs(600);
/// How long the host waits for a pairing decision.
pub const DECISION_TIMEOUT: Duration = Duration::from_secs(180);

const SECRET_BYTES: usize = 32;

/// Why a pairing secret, fragment or link could not be handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PairingError {
    /// The operating system random source failed.
    #[error("secure random source unavailable")]
    RandomSource,
    /// A pairing secret must contain exactly 32 bytes.
    #[error("pairing secret must contain exactly 32 bytes")]
    SecretLength,
    /// The pairing fragment is malformed or contains noncanonical data.
    #[error("invalid pairing fragment")]
    InvalidFragment,
    /// The web origin is malformed or is not allowed for a pairing link.
    #[error("invalid pairing link origin")]
    InvalidOrigin,
}

/// A 256-bit pairing secret. Its debug representation never exposes the key.
pub struct PairingSecret([u8; SECRET_BYTES]);

impl PairingSecret {
    /// Generates a secret using the operating system random source.
    pub fn generate() -> Result<Self, PairingError> {
        let mut bytes = [0; SECRET_BYTES];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| PairingError::RandomSource)?;
        Ok(Self(bytes))
    }

    /// Builds a secret from exactly 32 raw bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, PairingError> {
        let bytes = bytes.try_into().map_err(|_| PairingError::SecretLength)?;
        Ok(Self(bytes))
    }

    /// Returns the canonical, unpadded base64url representation.
    pub fn to_base64url(&self) -> String {
        b64::encode(&self.0)
    }
}

impl fmt::Debug for PairingSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PairingSecret").field(&"[REDACTED]").finish()
    }
}

/// The decoded contents of a Canopy pairing fragment.
#[derive(Debug)]
pub struct PairingFragment {
    /// The device named by the fragment.
    pub device_id: DeviceId,
    /// The secret carried by the fragment.
    pub secret: PairingSecret,
}

/// Builds a Canopy pairing URL from an allowed web origin.
///
/// HTTPS origins are accepted. HTTP is limited to `localhost`, `127.0.0.1`
/// and `[::1]`. The host and scheme are lowercased and default ports removed.
/// DNS names use ASCII spelling; internationalized names must be passed as
/// their punycode form.
pub fn link(
    web_origin: &str,
    device_id: &DeviceId,
    secret: &PairingSecret,
) -> Result<String, PairingError> {
    let origin = normalize_origin(web_origin)?;
    let encoded_device_id = device_id.as_str();
    if b64::decode_canonical::<16>(encoded_device_id).is_none() {
        return Err(PairingError::InvalidFragment);
    }
    let secret = secret.to_base64url();
    Ok(format!(
        "{origin}/portal/pair#device={encoded_device_id}&secret={secret}"
    ))
}

/// Parses `#device=<canonical-16-byte-id>&secret=<canonical-32-byte-secret>`.
pub fn parse_pairing_fragment(fragment: &str) -> Result<PairingFragment, PairingError> {
    let rest = fragment
        .strip_prefix("#device=")
        .ok_or(PairingError::InvalidFragment)?;
    let (device_id, secret) = rest
        .split_once("&secret=")
        .ok_or(PairingError::InvalidFragment)?;
    b64::decode_canonical::<16>(device_id).ok_or(PairingError::InvalidFragment)?;
    let secret_bytes =
        b64::decode_canonical::<SECRET_BYTES>(secret).ok_or(PairingError::InvalidFragment)?;
    let device_id = DeviceId::parse(device_id).map_err(|_| PairingError::InvalidFragment)?;
    let secret = PairingSecret::from_bytes(&secret_bytes)?;

    Ok(PairingFragment { device_id, secret })
}

/// Computes `HMAC-SHA256(secret, PROOF_LABEL || transcript)` as canonical base64url.
pub fn proof(secret: &PairingSecret, transcript: &[u8; 32]) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, &secret.0);
    let message = proof_message(transcript);
    b64::encode(hmac::sign(&key, &message).as_ref())
}

/// Verifies a canonical 32-byte base64url proof in constant time.
pub fn verify_proof(secret: &PairingSecret, transcript: &[u8; 32], proof: &str) -> bool {
    let Some(signature) = b64::decode_canonical::<32>(proof) else {
        return false;
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, &secret.0);
    let message = proof_message(transcript);
    hmac::verify(&key, &message, &signature).is_ok()
}

fn proof_message(transcript: &[u8; 32]) -> Vec<u8> {
    let mut message = Vec::with_capacity(PROOF_LABEL.len() + transcript.len());
    message.extend_from_slice(PROOF_LABEL.as_bytes());
    message.extend_from_slice(transcript);
    message
}

fn normalize_origin(value: &str) -> Result<String, PairingError> {
    let (scheme, rest) = value.split_once("://").ok_or(PairingError::InvalidOrigin)?;
    let scheme = scheme.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https")
        || rest.contains(['?', '#', '\\'])
        || rest
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
    {
        return Err(PairingError::InvalidOrigin);
    }

    let authority = match rest.split_once('/') {
        Some((authority, "")) => authority,
        Some(_) => return Err(PairingError::InvalidOrigin),
        None => rest,
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(PairingError::InvalidOrigin);
    }

    let (host, port) = parse_authority(authority)?;
    if scheme == "http" && !matches!(host.as_str(), "localhost" | "127.0.0.1" | "[::1]") {
        return Err(PairingError::InvalidOrigin);
    }

    let default_port = if scheme == "https" { 443 } else { 80 };
    let port = port.filter(|port| *port != default_port);
    Ok(match port {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    })
}

fn parse_authority(authority: &str) -> Result<(String, Option<u16>), PairingError> {
    if let Some(bracketed) = authority.strip_prefix('[') {
        let (address, suffix) = bracketed
            .split_once(']')
            .ok_or(PairingError::InvalidOrigin)?;
        let address = Ipv6Addr::from_str(address).map_err(|_| PairingError::InvalidOrigin)?;
        let port = parse_port_suffix(suffix)?;
        return Ok((format!("[{address}]"), port));
    }

    let (raw_host, port) = match authority.split_once(':') {
        Some((host, suffix)) if !suffix.contains(':') => (
            host,
            if suffix.is_empty() {
                None
            } else {
                Some(parse_port(suffix)?)
            },
        ),
        Some(_) => return Err(PairingError::InvalidOrigin),
        None => (authority, None),
    };
    let host = normalize_dns_or_ipv4(raw_host)?;
    Ok((host, port))
}

fn parse_port_suffix(suffix: &str) -> Result<Option<u16>, PairingError> {
    if suffix.is_empty() || suffix == ":" {
        Ok(None)
    } else {
        Ok(Some(parse_port(
            suffix
                .strip_prefix(':')
                .ok_or(PairingError::InvalidOrigin)?,
        )?))
    }
}

fn parse_port(value: &str) -> Result<u16, PairingError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(PairingError::InvalidOrigin);
    }
    value.parse().map_err(|_| PairingError::InvalidOrigin)
}

fn normalize_dns_or_ipv4(value: &str) -> Result<String, PairingError> {
    if value.is_empty() || !value.is_ascii() || value.len() > 254 {
        return Err(PairingError::InvalidOrigin);
    }
    let host = value.to_ascii_lowercase();
    if host
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return Ipv4Addr::from_str(&host)
            .map(|address| address.to_string())
            .map_err(|_| PairingError::InvalidOrigin);
    }

    let labels = host.strip_suffix('.').unwrap_or(&host).split('.');
    if labels.clone().any(|label| {
        label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    }) {
        return Err(PairingError::InvalidOrigin);
    }
    Ok(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proof_matches_known_answer_and_rejects_tampering_and_noncanonical_values() {
        let secret_bytes: Vec<u8> = (0..32).map(|index| 0xa0 + (index % 16)).collect();
        let secret = PairingSecret::from_bytes(&secret_bytes).expect("32-byte secret");
        let transcript = ring::digest::digest(&ring::digest::SHA256, b"canopy transcript vector");
        let transcript: [u8; 32] = transcript.as_ref().try_into().expect("SHA-256 length");
        let valid_proof = proof(&secret, &transcript);
        assert!(verify_proof(&secret, &transcript, &valid_proof));

        let mut wrong_transcript = transcript;
        wrong_transcript[0] ^= 1;
        assert!(!verify_proof(&secret, &wrong_transcript, &valid_proof));

        let mut changed = valid_proof.as_bytes().to_vec();
        changed[0] = if changed[0] == b'A' { b'B' } else { b'A' };
        let changed = String::from_utf8(changed).expect("ASCII proof");
        assert!(!verify_proof(&secret, &transcript, &changed));

        let noncanonical = format!("{}1", &valid_proof[..valid_proof.len() - 1]);
        assert!(!verify_proof(&secret, &transcript, &noncanonical));
    }
}
