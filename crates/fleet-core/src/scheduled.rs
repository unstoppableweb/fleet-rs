//! Scheduled sends: a message the daemon sends to a session at a due time,
//! through the same path as an immediate `send_turn`.

use std::borrow::Cow;

use compact_str::CompactString;
use serde::{Deserialize, Serialize, Serializer};

use crate::event::{ContentBlock, TurnInput};
use crate::ids::{ProjectId, ScheduledSendId, SessionId, TurnId};
use crate::model::{PermissionMode, SendOptions};
use crate::session_credential::clean_blocks;
use crate::time::Timestamp;

/// Furthest ahead a send may be scheduled: 366 days, in milliseconds.
pub const MAX_AHEAD_MS: i64 = 366 * 24 * 60 * 60 * 1000;

/// The caller that created a scheduled send, recorded at creation.
///
/// Forward-compatible: a kind newer than this build decodes as
/// [`ScheduledCreator::Unknown`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduledCreator {
    /// The person (their CLI, app or stdio MCP): unlimited.
    Person,
    /// An agent session, identified by its process tree.
    Session {
        /// The sessions its harness process served when it scheduled the
        /// send (its tree), never the session a credential named.
        tree: Vec<SessionId>,
        /// The least autonomy it was sure to have then.
        floor: PermissionMode,
        /// Its harness process, while that process lives.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        process: Option<CreatorProcess>,
        /// The session that made the send, when fleet knows it: the target
        /// of its failure notice, never an authority.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notify: Option<SessionId>,
    },
    /// A creator newer than this build.
    #[serde(other)]
    Unknown,
}

/// A harness process, told apart from a later process with the same pid by
/// its start time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CreatorProcess {
    /// Process id.
    pub pid: u32,
    /// When it started, as the platform reports it (`fleet_proc::StartTime`).
    pub start_time: u64,
}

/// Where a scheduled send is in its life.
///
/// Forward-compatible: a state newer than this build decodes as
/// [`ScheduledState::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduledState {
    /// Waiting for its due time; it can still be updated or cancelled.
    Pending,
    /// Being sent now. Written before the send, so a daemon that stops
    /// mid-send never sends it twice: the next start marks its outcome unknown.
    Sending,
    /// Sent: `turn` is the turn it started (or steered).
    Sent,
    /// The send was refused or could not run: see `error`.
    Failed,
    /// Delivery may have happened; never retry this record.
    OutcomeUnknown,
    /// Cancelled before it was sent.
    Cancelled,
    /// A state newer than this build.
    #[serde(other)]
    Unknown,
}

impl ScheduledState {
    /// The wire name (`pending`, `sending`, ...), also the stored `state`
    /// column.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Sending => "sending",
            Self::Sent => "sent",
            Self::Failed => "failed",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }

    /// Whether nothing more happens to a send in this state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Sent | Self::Failed | Self::OutcomeUnknown | Self::Cancelled
        )
    }
}

/// Who created a scheduled send.
///
/// Forward-compatible: an origin newer than this build decodes as
/// [`ScheduledBy::Unknown`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduledBy {
    /// A client request (`fleet`, the app, an MCP bridge): the client's name
    /// from its handshake. It is sent as that client's own `send_turn` would
    /// be (provenance `human`).
    Client {
        /// The client's name (`fleet`, `fleet-gui`, `fleet-mcp`).
        client: CompactString,
    },
    /// The daemon, after the session's turn failed on a usage or rate limit:
    /// a "continue" for when the limit resets (`System` provenance, only on
    /// an idle or parked session). One per session; a person's send cancels
    /// it.
    UsageLimit {
        /// How many such resumes in a row this is (the turn of the previous
        /// one hit the limit again); it lengthens the wait when the harness
        /// gave no reset time.
        attempt: u32,
        /// When the limit resets (Unix seconds), if a source said so.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resets_at: Option<i64>,
        /// What kind of limit it was (`kind` is this enum's tag).
        #[serde(default)]
        limit_kind: crate::model::UsageLimitKind,
        /// The `Interruption::at` of the usage-limit stop this resume answers.
        /// It is sent only while the session still has that stop. Absent on
        /// records from before it existed, which skip that check.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_at: Option<crate::time::Timestamp>,
    },
    /// An origin newer than this build.
    #[serde(other)]
    Unknown,
}

/// The interface the person scheduled a send from, recorded at creation
/// (see [`ScheduledSend::client`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduledClient {
    /// The desktop app.
    Gui,
    /// The `fleet` command line.
    Cli,
    /// The management MCP (stdio or HTTP).
    Mcp,
    /// Any other client, including kinds newer than this build.
    #[serde(other)]
    Other,
}

/// Why a scheduled send failed or was cancelled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledError {
    /// The wire error code of the refused send (`state_mismatch`,
    /// `conflict`, `not_found`, ...), or an outcome code such as
    /// `accepted_turn_pending`, `outcome_unknown`, `interrupted` or `superseded`.
    pub code: CompactString,
    /// What happened, for people.
    pub message: String,
}

/// The outcome of the latest completed occurrence of a recurring send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledOccurrence {
    /// The due time of this occurrence.
    pub due_at: Timestamp,
    /// Its terminal state.
    pub state: ScheduledState,
    /// The reserved or accepted turn, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// A refusal, an unknown result, or a receipt error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ScheduledError>,
}

/// The message as a chat shows it.
fn shown<S: Serializer>(input: &TurnInput, to: S) -> Result<S::Ok, S::Error> {
    let mut shown = Cow::Borrowed(input);
    if let Cow::Owned(content) = clean_blocks(&input.content) {
        shown.to_mut().content = content;
    }
    shown.serialize(to)
}

/// A message to send to a session at `due_at`.
///
/// Its serialized form is the one that people and agents read, in every reply
/// and event: a session credential in the text is `[redacted]`. Only the store
/// needs the whole text ([`ScheduledSend::to_stored`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduledSend {
    /// Identity.
    pub id: ScheduledSendId,
    /// The target session.
    pub session: SessionId,
    /// The session's project, carried for event filtering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    /// What to send. Files in `attachments` are read and copied when it is
    /// sent, not when it is scheduled.
    #[serde(serialize_with = "shown")]
    pub input: TurnInput,
    /// `if_state` and `steer`, checked when it is sent.
    #[serde(default)]
    pub options: SendOptions,
    /// When to send it.
    pub due_at: Timestamp,
    /// Seconds between due times. Absent for a one-shot send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every_s: Option<u64>,
    /// The last completed occurrence, if this send recurs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_occurrence: Option<Box<ScheduledOccurrence>>,
    /// Who created it.
    pub created_by: ScheduledBy,
    /// The caller that created it, as fleetd established it (never what a
    /// session credential claims): what a non-person creator is held to when
    /// it is updated, cancelled and delivered. `None` for a send made before
    /// fleetd recorded it, or by the daemon itself; such a send is delivered
    /// as before, but not with files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator: Option<ScheduledCreator>,
    /// The verified person created it (the request's caller was the person,
    /// never the daemon itself, an agent or an unverified caller). Recorded
    /// at creation; `false` on a send from before fleet recorded it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub by_person: bool,
    /// The interface the person created it from: set only with `by_person`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<ScheduledClient>,
    /// Where it is in its life.
    pub state: ScheduledState,
    /// The attempted turn, chosen before delivery, or the accepted turn
    /// (a steer may join a different, already-running turn).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// Why the outcome is pending, unknown, failed or cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ScheduledError>,
    /// When it was created.
    pub created_at: Timestamp,
    /// When it last changed.
    pub updated_at: Timestamp,
    /// Bumped on every change, for `expected_revision` checks.
    pub revision: u64,
}

impl ScheduledSend {
    /// The JSON for the store, with the whole text: Fleet sends it later.
    pub fn to_stored(&self) -> serde_json::Result<String> {
        let mut data = serde_json::to_value(self)?;
        data["input"] = serde_json::to_value(&self.input)?;
        Ok(data.to_string())
    }

    /// The text of the message: its text blocks, joined by blank lines.
    #[must_use]
    pub fn text(&self) -> String {
        let mut out = String::new();
        for block in &self.input.content {
            if let ContentBlock::Text { text } = block {
                if !out.is_empty() {
                    out.push_str("\n\n");
                }
                out.push_str(text);
            }
        }
        out
    }

    /// Replaces the text blocks with one block of `text`, keeping the other
    /// content where it was (the first text block's place).
    pub fn set_text(&mut self, text: String) {
        let first = self
            .input
            .content
            .iter()
            .position(|b| matches!(b, ContentBlock::Text { .. }));
        self.input
            .content
            .retain(|b| !matches!(b, ContentBlock::Text { .. }));
        let at = first.unwrap_or(0).min(self.input.content.len());
        self.input.content.insert(at, ContentBlock::Text { text });
    }
}
