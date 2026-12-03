//! The long-term Ed25519 identity of a device (wire spec §3).
//!
//! The caller stores the PKCS#8 document (phase 04 keeps it in the sealed
//! vault); this crate only loads it, signs with it and derives the ids.

use std::fmt;

use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair as _};

use crate::device::{DeviceId, PublicKey};

/// A PKCS#8 document that is not an Ed25519 key, or no randomness.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdentityError {
    /// The bytes are not an unencrypted PKCS#8 (v1 or v2) Ed25519 key.
    #[error("not an Ed25519 PKCS#8 key")]
    InvalidKey,
    /// The system random generator failed.
    #[error("the system random generator failed")]
    Random,
}

/// A device's Ed25519 signing key. Its `Debug` shows only the device id.
pub struct Identity {
    pair: Ed25519KeyPair,
    public: PublicKey,
}

impl Identity {
    /// Generates a new key as a PKCS#8 v2 document, for the caller to store.
    pub fn generate_pkcs8() -> Result<Vec<u8>, IdentityError> {
        Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .map(|doc| doc.as_ref().to_vec())
            .map_err(|_| IdentityError::Random)
    }

    /// Loads a PKCS#8 v1 or v2 Ed25519 key. Canopy (Node) writes v1, `ring`
    /// writes v2.
    pub fn from_pkcs8(der: &[u8]) -> Result<Self, IdentityError> {
        // A v1 document (`SEQUENCE { INTEGER 0, …`) carries no public key to
        // check; any other must pass ring's strict consistency check.
        let v1 = der.get(2..5) == Some(&[0x02, 0x01, 0x00][..]);
        let pair = if v1 {
            Ed25519KeyPair::from_pkcs8_maybe_unchecked(der)
        } else {
            Ed25519KeyPair::from_pkcs8(der)
        }
        .map_err(|_| IdentityError::InvalidKey)?;
        let public = <[u8; 32]>::try_from(pair.public_key().as_ref())
            .map(PublicKey::from_bytes)
            .map_err(|_| IdentityError::InvalidKey)?;
        Ok(Self { pair, public })
    }

    /// The raw public key.
    pub fn public_key(&self) -> &PublicKey {
        &self.public
    }

    /// The device id the public key hashes to.
    pub fn device_id(&self) -> DeviceId {
        self.public.device_id()
    }

    /// Signs `message` (pure Ed25519, deterministic).
    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        let mut out = [0; 64];
        out.copy_from_slice(self.pair.sign(message).as_ref());
        out
    }
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity")
            .field("device_id", &self.device_id())
            .finish_non_exhaustive()
    }
}
