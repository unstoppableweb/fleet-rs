//! Headless OAuth 2.1 client pieces shared by fleet's sign-in flows.
//!
//! This crate owns PKCE, loopback callbacks, protected-resource and
//! authorization-server discovery, dynamic registration, token exchange,
//! refresh, and revocation. It has no dependency on `fleet-daemon`.

mod address;
mod callback;
mod error;
/// Pinned HTTP transport shared with protocol-specific clients.
pub mod http;
mod oauth;
mod pkce;
mod secret;

pub use address::{AddressPolicy, LoopbackOrigin};
pub use callback::{
    Callback, CallbackBind, CallbackCancelHandle, CallbackError, CallbackHost, CallbackParams,
    CallbackServer, Responder, parse_callback_url,
};
pub use error::{DiscoveryStep, OAuthError, TerminalError, TokenError};
pub use oauth::{
    AuthorizationServerMetadata, ClientMetadata, ClientRegistration, Discovery, DiscoverySnapshot,
    ProtectedResourceMetadata, TokenSet, authorize_url, challenge_scopes, discover,
    discover_with_policy, exchange_code, probe_initialize, refresh, register, revoke,
    select_scopes,
};
pub use pkce::{Pkce, State};
pub use secret::Secret;

/// Default lifetime for a loopback authorization attempt.
pub const DEFAULT_CALLBACK_TIMEOUT: std::time::Duration = std::time::Duration::from_mins(10);
