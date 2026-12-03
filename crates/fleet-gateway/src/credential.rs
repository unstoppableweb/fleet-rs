//! Credential sources: the real upstream credential, re-resolved per request.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use fleet_harness::endpoint::Secret;
use http::{HeaderName, HeaderValue};
use parking_lot::RwLock;

/// A credential the gateway injects into upstream requests.
#[derive(Clone)]
pub enum Credential {
    /// `Authorization: Bearer <secret>`.
    Bearer(Secret),
    /// `<header>: <secret>` (e.g. `x-api-key` for Anthropic).
    ApiKey {
        /// Header carrying the key.
        header: HeaderName,
        /// The key.
        value: Secret,
    },
}

impl Credential {
    /// An `x-api-key` credential.
    #[must_use]
    pub fn x_api_key(value: Secret) -> Self {
        Self::ApiKey {
            header: HeaderName::from_static("x-api-key"),
            value,
        }
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bearer(_) => f.write_str("Credential::Bearer(<redacted>)"),
            Self::ApiKey { header, .. } => {
                write!(f, "Credential::ApiKey({header}: <redacted>)")
            }
        }
    }
}

/// An optional synchronous lookup for sources that already hold a prepared
/// header. `Async` preserves the existing asynchronous resolution path.
pub enum CredentialLookup {
    /// Resolve using [`CredentialSource::current`].
    Async,
    /// A prepared header and its generation, or an unavailable credential.
    Ready(Option<(HeaderName, HeaderValue, u64)>),
}

impl fmt::Debug for CredentialLookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Async => f.write_str("CredentialLookup::Async"),
            Self::Ready(None) => f.write_str("CredentialLookup::Ready(None)"),
            Self::Ready(Some((name, _, generation))) => f
                .debug_struct("CredentialLookup::Ready")
                .field("name", name)
                .field("value", &"<redacted>")
                .field("generation", generation)
                .finish(),
        }
    }
}

/// Supplies the current credential for a route. Called once per proxied
/// request, so rotating the credential needs no route re-registration.
///
/// Implementations must be cheap and must not block: this is on the request
/// path. Return `None` when the upstream needs no credential; the request is
/// then forwarded without authentication.
#[async_trait]
pub trait CredentialSource: Send + Sync {
    /// The credential and its generation. The generation is passed back to
    /// the route's `on_credential_rejected` callback so the owner can tell a
    /// rejection of the current credential from a stale one.
    async fn current(&self) -> Option<(Credential, u64)>;

    /// Returns a prepared header without allocating an async future. Sources
    /// that do not opt in continue to use [`current`](Self::current).
    fn current_header(&self) -> CredentialLookup {
        CredentialLookup::Async
    }

    /// Observes a final upstream response for the credential generation used
    /// by this request. Called outside gateway locks; must not block.
    fn observe_response(&self, _status: u16, _generation: u64) {}

    /// Whether the upstream needs a credential. When `true` and
    /// the lookup reports no credential (the secret could not be read),
    /// the request is refused with 401 `credentials_unavailable`
    /// instead of being forwarded unauthenticated. Default `false`.
    fn required(&self) -> bool {
        false
    }
}

/// A fixed credential (generation never changes).
#[derive(Debug, Clone)]
pub struct StaticCredential {
    credential: Credential,
    generation: u64,
}

impl StaticCredential {
    /// Wraps `credential` at `generation`.
    #[must_use]
    pub fn new(credential: Credential, generation: u64) -> Self {
        Self {
            credential,
            generation,
        }
    }
}

#[async_trait]
impl CredentialSource for StaticCredential {
    async fn current(&self) -> Option<(Credential, u64)> {
        Some((self.credential.clone(), self.generation))
    }
}

/// No credential: requests are forwarded unauthenticated (e.g. a loopback
/// proxy configured without client keys).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoCredential;

#[async_trait]
impl CredentialSource for NoCredential {
    async fn current(&self) -> Option<(Credential, u64)> {
        None
    }
}

/// A credential that can be replaced at runtime; each [`set`](Self::set) bumps
/// the generation. Clones share state.
#[derive(Clone)]
pub struct SwappableCredential {
    state: Arc<RwLock<(Option<Credential>, u64)>>,
}

impl SwappableCredential {
    /// Starts at generation 1 with `credential`.
    #[must_use]
    pub fn new(credential: Option<Credential>) -> Self {
        Self {
            state: Arc::new(RwLock::new((credential, 1))),
        }
    }

    /// Replaces the credential and returns the new generation.
    pub fn set(&self, credential: Option<Credential>) -> u64 {
        let mut state = self.state.write();
        state.0 = credential;
        state.1 += 1;
        state.1
    }

    /// Current generation.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.state.read().1
    }
}

impl fmt::Debug for SwappableCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SwappableCredential")
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl CredentialSource for SwappableCredential {
    async fn current(&self) -> Option<(Credential, u64)> {
        // Lock is held only for the clone; never across an await.
        let state = self.state.read();
        state.0.clone().map(|c| (c, state.1))
    }
}
