//! Canopy relay envelopes: `[type][session id][body]` (wire spec §5.1).

use std::fmt;

use ring::rand::{SecureRandom, SystemRandom};

/// The envelope header length: one type byte and a 16-byte session id.
pub const HEADER_BYTES: usize = 17;

/// The abort reason used when a relay frame names no live session.
pub const UNKNOWN_SESSION: &str = "unknown_session";

/// A random 16-byte identifier for one remote-control session.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionId(
    /// The session's 16 bytes as carried in the relay envelope.
    pub [u8; 16],
);

impl SessionId {
    /// Generates an identifier using the operating system random source.
    pub fn random() -> Result<Self, SessionIdError> {
        let mut bytes = [0; 16];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| SessionIdError::RandomSource)?;
        Ok(Self(bytes))
    }
}

impl fmt::Debug for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionId(")?;
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        f.write_str(")")
    }
}

/// Why a secure session identifier could not be generated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SessionIdError {
    /// The operating system random source was unavailable.
    #[error("secure random source unavailable")]
    RandomSource,
}

/// Envelope type values used by Canopy's relay protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum EnvelopeType {
    /// Initiator handshake message.
    Hello1 = 0x10,
    /// Responder handshake message.
    Hello2 = 0x11,
    /// Initiator handshake message.
    Hello3 = 0x12,
    /// Responder handshake message.
    Hello4 = 0x13,
    /// Encrypted session data.
    Data = 0x20,
    /// Unauthenticated handshake refusal or session abort.
    Abort = 0x30,
}

impl EnvelopeType {
    fn from_byte(value: u8) -> Option<Self> {
        Some(match value {
            0x10 => Self::Hello1,
            0x11 => Self::Hello2,
            0x12 => Self::Hello3,
            0x13 => Self::Hello4,
            0x20 => Self::Data,
            0x30 => Self::Abort,
            _ => return None,
        })
    }
}

/// A decoded envelope borrowing its body from the relay frame.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Envelope<'a> {
    /// The message kind.
    pub kind: EnvelopeType,
    /// The session this frame belongs to.
    pub session_id: SessionId,
    /// The bytes following the fixed envelope header.
    pub body: &'a [u8],
}

impl fmt::Debug for Envelope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Envelope")
            .field("kind", &self.kind)
            .field("session_id", &self.session_id)
            .field("body", &"[REDACTED]")
            .field("body_len", &self.body.len())
            .finish()
    }
}

/// Encodes an envelope into one relay payload.
pub fn encode(kind: EnvelopeType, session_id: &SessionId, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES + body.len());
    bytes.push(kind as u8);
    bytes.extend_from_slice(&session_id.0);
    bytes.extend_from_slice(body);
    bytes
}

/// Decodes a known envelope, silently dropping unknown types and short frames.
pub fn decode(bytes: &[u8]) -> Option<Envelope<'_>> {
    if bytes.len() < HEADER_BYTES {
        return None;
    }
    let kind = EnvelopeType::from_byte(bytes[0])?;
    let session_id = SessionId(bytes[1..HEADER_BYTES].try_into().ok()?);
    Some(Envelope {
        kind,
        session_id,
        body: &bytes[HEADER_BYTES..],
    })
}

/// Encodes an abort envelope with the JSON body Canopy expects.
pub fn abort(session_id: &SessionId, message: &str) -> Vec<u8> {
    let body = serde_json::json!({ "message": message }).to_string();
    encode(EnvelopeType::Abort, session_id, body.as_bytes())
}

/// Extracts an abort message from its JSON body, ignoring malformed or unknown bodies.
pub fn abort_message(body: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    value.get("message")?.as_str().map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_drops_short_and_unknown_envelopes() {
        assert_eq!(decode(&[0x10; HEADER_BYTES - 1]), None);
        let mut unknown = [0; HEADER_BYTES];
        unknown[0] = 0x21;
        assert_eq!(decode(&unknown), None);
    }

    #[test]
    fn header_only_envelope_has_an_empty_body() {
        let session_id = SessionId([0xa5; 16]);
        let encoded = encode(EnvelopeType::Hello1, &session_id, &[]);
        let envelope = decode(&encoded).expect("header-only envelope");

        assert_eq!(encoded.len(), HEADER_BYTES);
        assert_eq!(envelope.kind, EnvelopeType::Hello1);
        assert_eq!(envelope.session_id, session_id);
        assert_eq!(envelope.body, b"");
    }

    #[test]
    fn abort_json_matches_json_string_escaping() {
        let session_id = SessionId([0x5a; 16]);
        let message = "line\nquote\"slash\\control\u{0001} / café";
        let encoded = abort(&session_id, message);
        assert_eq!(encoded[0], EnvelopeType::Abort as u8);
        assert_eq!(
            &encoded[HEADER_BYTES..],
            "{\"message\":\"line\\nquote\\\"slash\\\\control\\u0001 / café\"}".as_bytes()
        );
        assert_eq!(
            abort_message(&encoded[HEADER_BYTES..]).as_deref(),
            Some(message)
        );
    }

    #[test]
    fn abort_message_ignores_unknown_or_malformed_bodies() {
        assert_eq!(
            abort_message(br#"{"message":"unknown_session"}"#).as_deref(),
            Some(UNKNOWN_SESSION)
        );
        assert_eq!(abort_message(br#"{"message":3}"#), None);
        assert_eq!(abort_message(b"[]"), None);
        assert_eq!(abort_message(b"{"), None);
    }
}
