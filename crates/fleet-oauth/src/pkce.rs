use data_encoding::BASE64URL_NOPAD;
use rand::RngExt as _;
use sha2::{Digest as _, Sha256};

use crate::Secret;

/// A PKCE verifier and its S256 challenge.
#[derive(Clone)]
pub struct Pkce {
    verifier: Secret,
}

impl Pkce {
    /// Generates a verifier from 32 cryptographically random bytes.
    pub fn generate() -> Self {
        let mut raw = [0_u8; 32];
        rand::rng().fill(&mut raw);
        Self {
            verifier: Secret::new(BASE64URL_NOPAD.encode(&raw)),
        }
    }

    /// Returns the S256 challenge as base64url without padding.
    pub fn challenge(&self) -> String {
        challenge_for(self.verifier.expose())
    }

    /// Returns the verifier for the token exchange request.
    pub fn verifier(&self) -> &Secret {
        &self.verifier
    }
}

impl std::fmt::Debug for Pkce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pkce")
            .field("verifier", &"<redacted>")
            .finish()
    }
}

/// The per-attempt anti-forgery state value.
#[derive(Clone)]
pub struct State(Secret);

impl State {
    /// Generates state from 32 cryptographically random bytes.
    pub fn generate() -> Self {
        let mut raw = [0_u8; 32];
        rand::rng().fill(&mut raw);
        Self(Secret::new(BASE64URL_NOPAD.encode(&raw)))
    }

    /// Returns the encoded state for an authorization URL.
    pub fn as_str(&self) -> &str {
        self.0.expose()
    }

    /// Compares a returned state value without an early exit on byte mismatch.
    pub fn matches(&self, candidate: &str) -> bool {
        constant_time_eq(self.0.expose().as_bytes(), candidate.as_bytes())
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("State(<redacted>)")
    }
}

fn challenge_for(verifier: &str) -> String {
    BASE64URL_NOPAD.encode(&Sha256::digest(verifier.as_bytes()))
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        difference |= usize::from(left.get(index).copied().unwrap_or_default())
            ^ usize::from(right.get(index).copied().unwrap_or_default());
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_rfc7636_appendix_b_vector() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        assert_eq!(
            challenge_for(verifier),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn pkce_and_state_use_32_random_bytes_and_redact_debug() {
        let pkce = Pkce::generate();
        let state = State::generate();
        assert!(
            BASE64URL_NOPAD
                .decode(pkce.verifier().expose().as_bytes())
                .is_ok_and(|value| value.len() == 32)
        );
        assert!(
            BASE64URL_NOPAD
                .decode(state.as_str().as_bytes())
                .is_ok_and(|value| value.len() == 32)
        );
        assert!(!format!("{pkce:?}").contains(pkce.verifier().expose()));
        assert!(!format!("{state:?}").contains(state.as_str()));
        assert!(state.matches(state.as_str()));
        assert!(!state.matches("wrong"));
    }
}
