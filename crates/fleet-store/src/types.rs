//! Store-level records that have no `fleet-core` counterpart yet, plus the
//! small tag enums mirrored into indexed columns.

use fleet_core::event::TurnOutcome;
use fleet_core::model::{SessionState, WorktreeState};
use fleet_core::{ItemId, OperationId, ProjectId, SessionId, Timestamp, TurnId};
use serde::{Deserialize, Serialize};

/// Variant tag of a [`SessionState`], as stored in the indexed `state` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SessionStateTag {
    /// [`SessionState::Starting`].
    Starting,
    /// [`SessionState::Idle`].
    Idle,
    /// [`SessionState::Running`].
    Running,
    /// [`SessionState::AwaitingApproval`].
    AwaitingApproval,
    /// [`SessionState::Parked`].
    Parked,
    /// [`SessionState::Stopped`].
    Stopped,
    /// [`SessionState::Failed`].
    Failed,
}

impl SessionStateTag {
    /// Column value (matches the serde tag of [`SessionState`]).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Running => "running",
            Self::AwaitingApproval => "awaiting_approval",
            Self::Parked => "parked",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }
}

impl SessionStateTag {
    /// Parses a column value.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "starting" => Self::Starting,
            "idle" => Self::Idle,
            "running" => Self::Running,
            "awaiting_approval" => Self::AwaitingApproval,
            "parked" => Self::Parked,
            "stopped" => Self::Stopped,
            "failed" => Self::Failed,
            _ => return None,
        })
    }

    /// Whether the session is over for good (`Stopped` or `Failed`).
    #[must_use]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }
}

impl From<&SessionState> for SessionStateTag {
    fn from(state: &SessionState) -> Self {
        match state {
            SessionState::Starting => Self::Starting,
            SessionState::Idle => Self::Idle,
            SessionState::Running { .. } => Self::Running,
            SessionState::AwaitingApproval { .. } => Self::AwaitingApproval,
            SessionState::Parked => Self::Parked,
            SessionState::Stopped => Self::Stopped,
            SessionState::Failed { .. } => Self::Failed,
        }
    }
}

/// Column value for a worktree state (matches the serde tag of [`WorktreeState`]).
pub(crate) const fn worktree_state_tag(state: &WorktreeState) -> &'static str {
    match state {
        WorktreeState::Creating { .. } => "creating",
        WorktreeState::Ready => "ready",
        WorktreeState::Removing { .. } => "removing",
        WorktreeState::Archived => "archived",
        WorktreeState::Failed { .. } => "failed",
    }
}

/// A turn row: when it ran and how it ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnRecord {
    /// Owning session.
    pub session: SessionId,
    /// Turn identity.
    pub turn: TurnId,
    /// When the turn started.
    pub started_at: Timestamp,
    /// When it ended, if it has.
    pub ended_at: Option<Timestamp>,
    /// How it ended, if it has.
    pub outcome: Option<TurnOutcome>,
    /// Native usage for this turn. Missing on legacy rows and unreported turns.
    #[serde(default)]
    pub token_usage: Option<Box<fleet_core::usage::TokenUsage>>,
    /// Evidence attached to the end, absent for legacy rows or open turns.
    #[serde(skip)]
    pub native_end: Option<NativeTurnEnd>,
}

/// Whether the end describes native history or only local observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeTurnEnd {
    /// The adapter reported the end. Some adapters can also pin it for a fork.
    Native {
        fork_point: Option<String>,
        /// The native conversation that owns this point. Missing on older rows.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        conversation: Option<NativeConversation>,
    },
    /// Fleet ended its observation without a native outcome.
    Local,
}

/// Identity of the conversation in which a native turn ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeConversation {
    /// The adapter and configured agent.
    pub harness: fleet_core::model::HarnessRef,
    /// The adapter's session or thread id.
    pub id: String,
}

/// Lifecycle of an accepted [`Operation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    /// Accepted, not started.
    Accepted,
    /// In progress.
    Running,
    /// Finished successfully.
    Succeeded,
    /// Finished with an error.
    Failed,
}

impl OperationState {
    /// Column value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

/// An entry in the ledger of accepted work. Re-submitting the same
/// `idempotency_key` must return the recorded operation instead of redoing it
/// (look it up with [`operations::by_idempotency_key`](crate::operations::by_idempotency_key)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Operation {
    /// Identity.
    pub id: OperationId,
    /// What kind of work (e.g. `worktree.create`).
    pub kind: String,
    /// Caller-supplied key making the request idempotent; unique when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Lifecycle state.
    pub state: OperationState,
    /// Kind-specific request and outcome payload.
    #[serde(default)]
    pub data: serde_json::Value,
    /// Acceptance time.
    pub created_at: Timestamp,
    /// Last state change.
    pub updated_at: Timestamp,
}

/// A stored transcript item together with its ordering metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct ItemRow {
    /// Insertion order within the session (first appearance); stable across updates.
    pub seq: u64,
    /// The item, decoded.
    pub item: fleet_core::event::Item,
    /// Last write time.
    pub updated_at: Timestamp,
}

impl ItemRow {
    /// Identity of the contained item.
    #[must_use]
    pub fn id(&self) -> ItemId {
        self.item.id
    }
}

/// Whose plugin selection a `plugin_selections` row is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SelectionScope {
    /// A session's own selection.
    Session(SessionId),
    /// A project's default for the sessions created in it.
    Project(ProjectId),
}

impl SelectionScope {
    /// The `scope` column value.
    #[must_use]
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Session(_) => "session",
            Self::Project(_) => "project",
        }
    }

    /// The `scope_id` column value.
    #[must_use]
    pub const fn id_bytes(self) -> [u8; 16] {
        match self {
            Self::Session(id) => *id.as_bytes(),
            Self::Project(id) => *id.as_bytes(),
        }
    }
}
