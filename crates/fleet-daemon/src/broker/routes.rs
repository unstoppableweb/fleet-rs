//! Per-session bearer tokens for the HTTP MCP route (ARCHITECTURE §9, §11).
//!
//! Harnesses that cannot take fleet tools in-band (ACP agents, resumed or
//! forked Codex threads) reach them over streamable-HTTP MCP at one shared
//! loopback listener. **Identity is the token**: [`ToolRoutes::grant`] issues
//! a fresh 256-bit token bound to one session's [`ToolHost`], and
//! [`ToolHostResolver::resolve`] maps a presented token back to that host. The
//! tool arguments never name a session.
//!
//! # Security
//!
//! - Only the SHA-256 digest of a token is kept, so a memory dump of the
//!   table does not yield usable tokens.
//! - Lookup hashes the presented token and probes the map with the digest.
//!   The probe key is a hash of attacker input, so how long it takes reveals
//!   nothing an attacker could use to build a valid token byte by byte (this
//!   is the "constant-time" property that matters: no comparison against the
//!   secret ever short-circuits on a prefix).
//! - A token lives from [`ToolRoutes::grant`] (the harness is about to open)
//!   until [`ToolRoutes::revoke`] (the harness exited or never opened). A new
//!   grant for the same session replaces the old token, so a resumed session
//!   never has two valid tokens.
//! - Tokens never reach logs: [`McpHttpRoute`]'s `Debug` redacts them.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use fleet_core::SessionId;
use fleet_harness::{McpHttpRoute, ToolHost, ToolHostResolver};
use parking_lot::Mutex;
use rand::RngExt as _;
use sha2::{Digest as _, Sha256};

const HEX: &[u8; 16] = b"0123456789abcdef";

type Digest = [u8; 32];

fn digest(token: &str) -> Digest {
    Sha256::digest(token.as_bytes()).into()
}

struct Entry {
    session: SessionId,
    host: Arc<dyn ToolHost>,
}

#[derive(Default)]
struct Table {
    by_digest: HashMap<Digest, Entry>,
    by_session: HashMap<SessionId, Digest>,
}

/// The token table of the per-session HTTP MCP route.
///
/// Until [`ToolRoutes::set_endpoint`] is called (the listener is up) nothing
/// is granted and sessions get no HTTP route.
#[derive(Default)]
pub struct ToolRoutes {
    url: OnceLock<String>,
    table: Mutex<Table>,
}

impl std::fmt::Debug for ToolRoutes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRoutes")
            .field("url", &self.url.get())
            .field("tokens", &self.table.lock().by_digest.len())
            .finish()
    }
}

impl ToolRoutes {
    /// Announces where the route is served. `url` is the full endpoint URL
    /// handed to harnesses (`http://127.0.0.1:<port>/s/mcp`). Only the first
    /// call takes effect.
    pub fn set_endpoint(&self, url: impl Into<String>) {
        let _ = self.url.set(url.into());
    }

    /// Whether the listener is up and tokens can be granted.
    #[must_use]
    pub fn is_serving(&self) -> bool {
        self.url.get().is_some()
    }

    /// Issues `session` a token bound to `host`, replacing any earlier one.
    /// `None` while the route is not serving.
    #[must_use]
    pub fn grant(&self, session: SessionId, host: Arc<dyn ToolHost>) -> Option<McpHttpRoute> {
        let url = self.url.get()?.clone();
        let token = new_token();
        let key = digest(&token);
        let mut table = self.table.lock();
        if let Some(old) = table.by_session.insert(session, key) {
            table.by_digest.remove(&old);
        }
        table.by_digest.insert(key, Entry { session, host });
        Some(McpHttpRoute { url, bearer: token })
    }

    /// Revokes `session`'s token, if it has one.
    pub fn revoke(&self, session: SessionId) {
        let mut table = self.table.lock();
        if let Some(key) = table.by_session.remove(&session) {
            table.by_digest.remove(&key);
        }
    }

    pub(crate) fn job_route_digest(&self, session: SessionId) -> Option<[u8; 32]> {
        self.table.lock().by_session.get(&session).copied()
    }

    /// Number of live tokens (one per session with a route).
    #[must_use]
    pub fn len(&self) -> usize {
        self.table.lock().by_digest.len()
    }

    /// Whether no token is live.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The session `bearer` was issued to (diagnostics and tests).
    #[must_use]
    pub fn session_of(&self, bearer: &str) -> Option<SessionId> {
        self.table
            .lock()
            .by_digest
            .get(&digest(bearer))
            .map(|e| e.session)
    }
}

impl ToolHostResolver for ToolRoutes {
    fn resolve(&self, bearer: &str) -> Option<Arc<dyn ToolHost>> {
        self.table
            .lock()
            .by_digest
            .get(&digest(bearer))
            .map(|e| Arc::clone(&e.host))
    }
}

/// A fresh 256-bit token as 64 lowercase hex characters.
fn new_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use fleet_harness::{ToolCallCtx, ToolDef, ToolOutput};

    use super::*;

    struct Null;

    #[async_trait]
    impl ToolHost for Null {
        fn tools(&self) -> Vec<ToolDef> {
            Vec::new()
        }
        async fn call(&self, _: ToolCallCtx, _: &str, _: serde_json::Value) -> ToolOutput {
            ToolOutput::ok("")
        }
    }

    fn host() -> Arc<dyn ToolHost> {
        Arc::new(Null)
    }

    #[test]
    fn nothing_is_granted_before_the_listener_is_up() {
        let routes = ToolRoutes::default();
        assert!(!routes.is_serving());
        assert!(routes.grant(SessionId::new(), host()).is_none());
        routes.set_endpoint("http://127.0.0.1:1/s/mcp");
        assert!(routes.is_serving());
        assert!(routes.grant(SessionId::new(), host()).is_some());
    }

    #[test]
    fn a_token_resolves_until_revoked_and_regrants_replace() {
        let routes = ToolRoutes::default();
        routes.set_endpoint("http://127.0.0.1:1/s/mcp");
        let (a, b) = (SessionId::new(), SessionId::new());
        let ra = routes.grant(a, host()).unwrap();
        let rb = routes.grant(b, host()).unwrap();
        assert_eq!(ra.bearer.len(), 64);
        assert_ne!(ra.bearer, rb.bearer);
        assert_eq!(routes.session_of(&ra.bearer), Some(a));
        assert_eq!(routes.session_of(&rb.bearer), Some(b));
        assert!(routes.resolve(&ra.bearer).is_some());
        assert!(routes.resolve("").is_none());
        assert!(routes.resolve(&format!("{}x", ra.bearer)).is_none());

        // A resume replaces the token: the old one stops working.
        let ra2 = routes.grant(a, host()).unwrap();
        assert!(routes.resolve(&ra.bearer).is_none());
        assert!(routes.resolve(&ra2.bearer).is_some());
        assert_eq!(routes.len(), 2);

        routes.revoke(a);
        assert!(routes.resolve(&ra2.bearer).is_none());
        assert!(
            routes.resolve(&rb.bearer).is_some(),
            "other sessions keep theirs"
        );
        routes.revoke(a); // idempotent
        routes.revoke(b);
        assert!(routes.is_empty());
    }

    #[test]
    fn debug_never_shows_a_token() {
        let routes = ToolRoutes::default();
        routes.set_endpoint("http://127.0.0.1:1/s/mcp");
        let route = routes.grant(SessionId::new(), host()).unwrap();
        assert!(!format!("{routes:?}").contains(&route.bearer));
        assert!(!format!("{route:?}").contains(&route.bearer));
    }
}
