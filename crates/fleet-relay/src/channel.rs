//! Ordered AES-256-GCM frames bound to their data envelope header (wire spec §5.2).
//! The caller must close the session if sealing or opening returns an error.

use std::fmt;

use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey};

use crate::{
    envelope::{EnvelopeType, HEADER_BYTES, SessionId},
    handshake::{Role, SessionKeys},
};

const COUNTER_BYTES: usize = 8;
const TAG_BYTES: usize = 16;
const NONCE_BYTES: usize = 12;

/// Bytes added to each plaintext: an 8-byte counter and 16-byte GCM tag.
pub const OVERHEAD_BYTES: usize = COUNTER_BYTES + TAG_BYTES;

/// Why a secure-channel frame could not be sealed or opened.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChannelError {
    /// The data body is shorter than its counter and authentication tag.
    #[error("encrypted frame too short")]
    Malformed,
    /// The frame counter is not the next counter expected by this direction.
    #[error("encrypted frame counter mismatch: expected {expected}, got {got}")]
    Sequence {
        /// The next counter required by the receiver.
        expected: u64,
        /// The counter present in the received frame.
        got: u64,
    },
    /// The frame did not authenticate for this key and session header.
    #[error("encrypted frame failed authentication")]
    Authentication,
    /// A direction has already used the maximum counter value.
    #[error("encrypted session counter exhausted")]
    Exhausted,
    /// The cryptographic provider rejected a valid-sized operation.
    #[error("AES-256-GCM operation failed")]
    Crypto,
}

/// A channel that seals plaintext as a complete data envelope.
pub struct Sealer {
    key: LessSafeKey,
    session_id: SessionId,
    counter: Counter,
}

impl fmt::Debug for Sealer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sealer")
            .field("key", &"[REDACTED]")
            .field("session_id", &self.session_id)
            .field("counter", &self.counter)
            .finish()
    }
}

impl Sealer {
    /// Encrypts one plaintext fragment and returns its full data envelope.
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, ChannelError> {
        let counter = self.counter.current()?;
        let mut envelope_bytes =
            Vec::with_capacity(HEADER_BYTES + OVERHEAD_BYTES + plaintext.len());
        envelope_bytes.push(EnvelopeType::Data as u8);
        envelope_bytes.extend_from_slice(&self.session_id.0);
        envelope_bytes.extend_from_slice(&counter.to_be_bytes());
        envelope_bytes.extend_from_slice(plaintext);

        let aad = data_header(&self.session_id);
        let nonce = nonce_for(counter);
        let tag = self
            .key
            .seal_in_place_separate_tag(
                nonce,
                Aad::from(aad.as_ref()),
                &mut envelope_bytes[HEADER_BYTES + COUNTER_BYTES..],
            )
            .map_err(|_| ChannelError::Crypto)?;
        envelope_bytes.extend_from_slice(tag.as_ref());
        self.counter.advance();
        Ok(envelope_bytes)
    }
}

/// A channel that authenticates and opens a data-envelope body.
pub struct Opener {
    key: LessSafeKey,
    session_id: SessionId,
    counter: Counter,
}

impl fmt::Debug for Opener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Opener")
            .field("key", &"[REDACTED]")
            .field("session_id", &self.session_id)
            .field("counter", &self.counter)
            .finish()
    }
}

impl Opener {
    /// Opens one data-envelope body; the caller must close the session on any error.
    pub fn open(&mut self, body: &[u8]) -> Result<Vec<u8>, ChannelError> {
        if body.len() < OVERHEAD_BYTES {
            return Err(ChannelError::Malformed);
        }
        let counter = u64::from_be_bytes(
            body[..COUNTER_BYTES]
                .try_into()
                .map_err(|_| ChannelError::Malformed)?,
        );
        let expected = self.counter.current()?;
        if counter != expected {
            return Err(ChannelError::Sequence {
                expected,
                got: counter,
            });
        }

        let mut ciphertext_and_tag = body[COUNTER_BYTES..].to_vec();
        let aad = data_header(&self.session_id);
        let nonce = nonce_for(counter);
        let plaintext_len = self
            .key
            .open_in_place(nonce, Aad::from(aad.as_ref()), &mut ciphertext_and_tag)
            .map_err(|_| ChannelError::Authentication)?
            .len();
        ciphertext_and_tag.truncate(plaintext_len);
        self.counter.advance();
        Ok(ciphertext_and_tag)
    }
}

/// Builds direction-specific channels from the completed handshake, starting at zero.
pub fn pair(
    keys: &SessionKeys,
    role: Role,
    session_id: &SessionId,
) -> Result<(Sealer, Opener), ChannelError> {
    let (send, receive) = match role {
        Role::Initiator => (&keys.initiator_to_responder, &keys.responder_to_initiator),
        Role::Responder => (&keys.responder_to_initiator, &keys.initiator_to_responder),
    };
    let sealer = Sealer {
        key: new_key(send)?,
        session_id: *session_id,
        counter: Counter::default(),
    };
    let opener = Opener {
        key: new_key(receive)?,
        session_id: *session_id,
        counter: Counter::default(),
    };
    Ok((sealer, opener))
}

fn new_key(bytes: &[u8; 32]) -> Result<LessSafeKey, ChannelError> {
    let key = UnboundKey::new(&aead::AES_256_GCM, bytes).map_err(|_| ChannelError::Crypto)?;
    Ok(LessSafeKey::new(key))
}

fn data_header(session_id: &SessionId) -> [u8; HEADER_BYTES] {
    let mut header = [0; HEADER_BYTES];
    header[0] = EnvelopeType::Data as u8;
    header[1..].copy_from_slice(&session_id.0);
    header
}

fn nonce_for(counter: u64) -> Nonce {
    let mut nonce = [0; NONCE_BYTES];
    nonce[4..].copy_from_slice(&counter.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

#[derive(Debug, Default)]
struct Counter {
    next: u64,
    exhausted: bool,
}

impl Counter {
    fn current(&self) -> Result<u64, ChannelError> {
        if self.exhausted {
            Err(ChannelError::Exhausted)
        } else {
            Ok(self.next)
        }
    }

    fn advance(&mut self) {
        if self.next == u64::MAX {
            self.exhausted = true;
        } else {
            self.next += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> SessionKeys {
        SessionKeys {
            initiator_to_responder: [0x11; 32],
            responder_to_initiator: [0x22; 32],
            sas: "000000".to_owned(),
        }
    }

    fn session_id() -> SessionId {
        SessionId([0x33; 16])
    }

    #[test]
    fn opener_rejects_counter_gaps_replays_and_reordering() {
        let id = session_id();
        let initiator_keys = keys();
        let responder_keys = keys();
        let (mut sealer, _) =
            pair(&initiator_keys, Role::Initiator, &id).expect("channel keys are valid");
        let frame_0 = sealer.seal(b"zero").expect("seal zero");
        let frame_1 = sealer.seal(b"one").expect("seal one");
        let frame_2 = sealer.seal(b"two").expect("seal two");
        let (_, mut opener) =
            pair(&responder_keys, Role::Responder, &id).expect("channel keys are valid");

        let body_0 = crate::envelope::decode(&frame_0).expect("frame zero").body;
        let body_1 = crate::envelope::decode(&frame_1).expect("frame one").body;
        let body_2 = crate::envelope::decode(&frame_2).expect("frame two").body;
        assert!(matches!(
            opener.open(body_1),
            Err(ChannelError::Sequence {
                expected: 0,
                got: 1
            })
        ));
        assert_eq!(opener.open(body_0).expect("open zero"), b"zero");
        assert!(matches!(
            opener.open(body_0),
            Err(ChannelError::Sequence {
                expected: 1,
                got: 0
            })
        ));
        assert!(matches!(
            opener.open(body_2),
            Err(ChannelError::Sequence {
                expected: 1,
                got: 2
            })
        ));
    }

    #[test]
    fn opener_rejects_truncated_and_tampered_frames() {
        let id = session_id();
        let initiator_keys = keys();
        let responder_keys = keys();
        let (mut sealer, _) =
            pair(&initiator_keys, Role::Initiator, &id).expect("channel keys are valid");
        let frame = sealer.seal(b"payload").expect("seal payload");
        let body = crate::envelope::decode(&frame).expect("data envelope").body;
        let (_, mut opener) =
            pair(&responder_keys, Role::Responder, &id).expect("channel keys are valid");
        assert_eq!(
            opener.open(&body[..OVERHEAD_BYTES - 1]),
            Err(ChannelError::Malformed)
        );

        let mut tampered = body.to_vec();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        assert_eq!(opener.open(&tampered), Err(ChannelError::Authentication));
        assert_eq!(
            opener
                .open(body)
                .expect("valid frame after failed authentication"),
            b"payload"
        );
    }

    #[test]
    fn opener_binds_authentication_to_session_id() {
        let initiator_keys = keys();
        let responder_keys = keys();
        let (mut sealer, _) =
            pair(&initiator_keys, Role::Initiator, &session_id()).expect("channel keys are valid");
        let frame = sealer.seal(b"payload").expect("seal payload");
        let body = crate::envelope::decode(&frame).expect("data envelope").body;
        let (_, mut opener) = pair(&responder_keys, Role::Responder, &SessionId([0x44; 16]))
            .expect("channel keys are valid");
        assert_eq!(opener.open(body), Err(ChannelError::Authentication));
    }

    #[test]
    fn each_direction_uses_the_maximum_counter_once() {
        let id = session_id();
        let initiator_keys = keys();
        let responder_keys = keys();
        let (mut sealer, _) =
            pair(&initiator_keys, Role::Initiator, &id).expect("channel keys are valid");
        sealer.counter.next = u64::MAX;
        let last_frame = sealer.seal(b"last").expect("maximum counter is valid once");
        assert_eq!(sealer.seal(b"too late"), Err(ChannelError::Exhausted));

        let body = crate::envelope::decode(&last_frame)
            .expect("data envelope")
            .body;
        let (_, mut opener) =
            pair(&responder_keys, Role::Responder, &id).expect("channel keys are valid");
        opener.counter.next = u64::MAX;
        assert_eq!(
            opener.open(body).expect("maximum counter is valid once"),
            b"last"
        );
        assert_eq!(opener.open(body), Err(ChannelError::Exhausted));
    }
}
