//! Endpoint routing: pointing a harness at a different model API base URL
//! (gateways, the CLI auth proxy, self-hosted endpoints).
//!
//! A profile is resolved once when a session is created and recorded on the
//! session; changing a profile affects new sessions only. See ARCHITECTURE
//! section 8.

use std::collections::BTreeMap;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::ids::EndpointId;

/// How the built-in Antigravity preset was registered. Custom agents have no marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AntigravityPreset {
    AutoRegistered,
    Explicit,
}

/// Notice for native Antigravity sign-in, independent of any proxy opt-in.
pub const NATIVE_ANTIGRAVITY_ACCOUNT_RISK_NOTICE: &str = "Native Antigravity terms. \
    Section 6 of Google's Antigravity terms (https://antigravity.google/terms) permits running unmodified agy through ACP. \
    agy signs in directly. Fleet never handles the credential. \
    Violations may result in “suspension of your Antigravity access with an appeal path for re-enablement” and have “no impact on your broader Google account.” \
    Google may review Antigravity interactions; do not send confidential data. Telemetry off does not stop all use. \
    Agents can use Antigravity by default. Set [antigravity] delegates = false to opt out of agent launches and control cost and quota. \
    Fleet does not cap sessions or automatic turns per account. Your plan quota limits use, and Fleet respects quota stops.";

/// Notice for opt-in Antigravity proxy configuration and Gemini route selection.
pub const GOOGLE_ACCOUNT_RISK_NOTICE: &str = "Google account risk. \
    Google's Antigravity terms (https://antigravity.google/terms, section 6) state: \
    “[…] using entitlements or credentials […] directly within third-party software, tools, or services outside the official Antigravity runtime; […]” \
    With [antigravity] account_proxy, CLIProxyAPI can use your Google subscription sign-in to route requests. \
    With quota_account_proxy, quota reads also use the Google sign-in held by CLIProxyAPI. \
    The proxy calls Google's internal quota endpoint for the same Google account that native agy uses, even when sessions use native sign-in. \
    A Google-issued Gemini API key does not reuse your subscription sign-in. Fleet does not read or keep that sign-in credential. \
    Use this only with an account you accept losing. \
    The notice also applies to every Gemini profile that points at CLIProxyAPI, even when neither setting is set. \
    Setting [antigravity] account_proxy in config.toml opts you in for the whole daemon. \
    An Antigravity root session an agent creates uses that default. \
    --no-endpoint opts a session and all its Antigravity delegates out of the default route. \
    If you record an opt-out on an ancestor later, already-running descendants keep their route until they end or you stop them.";

/// Wire API the endpoint speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointApi {
    /// Anthropic Messages API (`/v1/messages`) — Claude Code.
    Anthropic,
    /// `OpenAI` Responses API (`/v1/responses`) — Codex.
    OpenAiResponses,
    /// `OpenAI` Chat Completions (`/v1/chat/completions`).
    OpenAiChat,
    /// Gemini Developer API (`/v1beta/models`) — Antigravity API-key mode.
    Gemini,
    /// An API newer than this build. It can be displayed but not routed.
    #[serde(other)]
    Unknown,
}

impl EndpointApi {
    /// Whether this API and route path run Gemini model generation, not a model lookup.
    #[must_use]
    pub fn is_gemini_generation(self, path: &str) -> bool {
        self.gemini_generation_model(path).is_some()
    }

    /// The model targeted by a Gemini generation path.
    #[must_use]
    pub fn gemini_generation_model(self, path: &str) -> Option<&str> {
        if self != Self::Gemini {
            return None;
        }
        let (model, action) = path.strip_prefix("/v1beta/models/")?.split_once(':')?;
        (!model.is_empty()
            && !model.contains('/')
            && matches!(action, "streamGenerateContent" | "generateContent"))
        .then_some(model)
    }
}

/// Reference to a secret held by the daemon's secret store. The value never
/// appears in profiles, events, logs, or harness config files.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretRef(pub CompactString);

/// How the harness authenticates to the endpoint.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EndpointAuth {
    /// No credential (e.g. a loopback proxy without client keys).
    #[default]
    None,
    /// `Authorization: Bearer <secret>`.
    Bearer {
        /// The token.
        secret: SecretRef,
    },
    /// Provider API-key header (`x-api-key` for Anthropic).
    ApiKey {
        /// The key.
        secret: SecretRef,
    },
}

/// Whether the harness talks to the endpoint directly or through fleet's
/// loopback gateway.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointVia {
    /// The harness gets the real base URL (and credential, if any).
    Direct,
    /// The harness gets an opaque per-session loopback route; the gateway
    /// injects the credential per request and adds affinity/attribution
    /// headers. Default: credentials never reach the harness process.
    #[default]
    Gateway,
}

/// Compatibility switches for gateways that do not support every provider
/// feature.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EndpointCompat {
    /// Disable experimental beta headers (non-Anthropic upstream models).
    pub disable_betas: bool,
    /// Disable prompt caching (gateway cannot pass `cache_control`).
    pub disable_prompt_caching: bool,
    /// Announce deferred tools by reference instead of inline definitions.
    pub no_inline_tools: bool,
}

/// A named routing target for one wire API.
///
/// `Debug` prints header **names** only: header values are free-form and
/// operators put tokens in them.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointProfile {
    /// Identity.
    pub id: EndpointId,
    /// Display name.
    pub name: CompactString,
    /// Wire API.
    pub api: EndpointApi,
    /// Base URL (e.g. `http://127.0.0.1:8317`).
    pub base_url: String,
    /// Credential.
    #[serde(default)]
    pub auth: EndpointAuth,
    /// Static extra headers sent on every request. Stored as written
    /// (put credentials in `auth`, which holds a secret *reference*); the
    /// daemon never returns the values in listings and `Debug` hides them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<CompactString, String>,
    /// Model alias remapping (requested model → upstream model id).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_map: BTreeMap<CompactString, CompactString>,
    /// Compatibility switches.
    #[serde(default)]
    pub compat: EndpointCompat,
    /// Direct or via gateway.
    #[serde(default)]
    pub via: EndpointVia,
}

impl std::fmt::Debug for EndpointProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let header_names: Vec<&str> = self.headers.keys().map(CompactString::as_str).collect();
        f.debug_struct("EndpointProfile")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("api", &self.api)
            .field("base_url", &self.base_url)
            .field("auth", &self.auth)
            .field("header_names", &header_names)
            .field("model_map", &self.model_map)
            .field("compat", &self.compat)
            .field("via", &self.via)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_header_names_never_values() {
        let profile = EndpointProfile {
            id: EndpointId::new(),
            name: "gw".into(),
            api: EndpointApi::Anthropic,
            base_url: "https://llm.example.com".into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::from([("X-Team-Token".into(), "tok-12345".to_owned())]),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        };
        let text = format!("{profile:?}");
        assert!(text.contains("X-Team-Token"), "{text}");
        assert!(!text.contains("tok-12345"), "{text}");
    }
}
