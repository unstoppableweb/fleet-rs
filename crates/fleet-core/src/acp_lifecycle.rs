//! Native ACP identities and durable lifecycle records shared by the adapter and store.

use serde::{Deserialize, Serialize};

use crate::model::NativeRef;
use crate::{EndpointId, OperationId, SessionId};

/// The message for a native identity without a unique, qualified binding.
pub const BINDING_CONFLICT: &str = "ACP native binding is conflicting or ambiguous. A Fleet owner must run `fleet session repair-acp-binding <session>`.";

/// Native reference metadata that pins a session to its own store.
pub const NAMESPACE_FIELD: &str = "acp_namespace";

/// Runs a nonblocking writer claim only while the source fork still owns its key.
pub type ForkCommitCheck = Box<dyn Fn(&dyn Fn() -> bool) -> bool + Send + Sync>;

/// A configured agent and one of its native session stores.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Namespace {
    /// Canonical configured agent ID.
    pub agent: String,
    /// Stable native store label.
    pub store: NativeStore,
}

impl Namespace {
    /// Whether the configured agent can name this native store.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        Self::valid_label(&self.agent, self.store.tag())
    }

    /// Validates fields before constructing a namespace from storage.
    #[must_use]
    pub fn valid_label(agent: &str, store: &str) -> bool {
        !agent.is_empty() && (store == "primary" || (agent == "antigravity" && store == "routed"))
    }
}

/// The native store within an agent's namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeStore {
    /// The agent's primary store.
    Primary,
    /// Antigravity's separate store for routed sessions.
    Routed,
}

impl NativeStore {
    /// The store's durable label.
    #[must_use]
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Routed => "routed",
        }
    }

    /// Selects the stable store independent of the endpoint profile ID.
    #[must_use]
    pub fn for_route(agent: &str, routed: bool) -> Self {
        if agent == "antigravity" && routed {
            Self::Routed
        } else {
            Self::Primary
        }
    }
}

/// An ACP identity independent of the Fleet session and the connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NativeKey {
    /// Native store in which the ID is meaningful.
    pub namespace: Namespace,
    /// ID returned by the agent.
    pub native_id: String,
}

/// The native identity and non-secret route selector recorded for its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeBinding {
    /// Qualified session identity.
    pub key: NativeKey,
    /// Endpoint selected when establishing this binding.
    pub endpoint: Option<EndpointId>,
    /// Generation allocated when this binding was established.
    pub generation: [u8; 16],
}

/// Owner-visible recovery information. It does not require a session row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fence {
    /// Original Fleet session ID, including for an unbound draft.
    pub session: SessionId,
    /// Exact durable attempt being reported.
    pub attempt: OperationId,
    /// Whether a Fleet row is still present under that ID.
    pub row_retained: bool,
    /// Why the attempt still prevents admission.
    pub reason: String,
    /// Recovery available without disregarding the fence.
    pub next_action: FenceAction,
}

/// How an owner can act on a durable ACP lifecycle fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FenceAction {
    /// Wait for proof or start a fresh conversation without copied history.
    AwaitProof,
    /// Recheck the exact rowless close attempt, or Stop the retained owner.
    RecheckClose,
    /// Retry a checked Fork discard that failed before dispatch.
    RetryForkDiscard,
    /// An orphan with no verified native ID cannot be recovered by guessing.
    FreshConversation,
}

impl NativeKey {
    /// Whether both the session ID and its namespace are well-formed.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        !self.native_id.is_empty() && self.namespace.is_valid()
    }

    /// Reads an explicit native namespace, using the recorded legacy route only
    /// if the reference does not contain one.
    #[must_use]
    pub fn for_ref(native: &NativeRef, legacy: Option<Namespace>) -> Option<Self> {
        let native_id = native.id.as_ref().filter(|id| !id.is_empty())?.clone();
        let namespace = match native.extra.get(NAMESPACE_FIELD) {
            Some(value) => Namespace::deserialize(value).ok()?,
            None => legacy?,
        };
        if !namespace.is_valid() {
            return None;
        }
        Some(Self {
            namespace,
            native_id,
        })
    }
}
