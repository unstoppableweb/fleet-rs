//! Provider-neutral session events.
//!
//! Every harness adapter normalizes its native protocol into these types at
//! the edge. Two classes of event exist:
//!
//! - **Durable** events (everything except [`EventKind::ItemDelta`]) describe
//!   state changes and full-entity upserts. They are persisted and never
//!   dropped on the way to subscribers.
//! - **Deltas** are lossy streaming hints (token text, command output). They
//!   are coalesced, may be dropped under backpressure, and are never
//!   persisted: the final [`Item`] upsert carries the complete content.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::attachment::{Attachment, AttachmentRequest};
use crate::ids::{ItemId, RequestId, SessionId, TurnId};
use crate::model::SessionState;
use crate::plan;
use crate::question::{self, Answer, Question, QuestionDelivery};
use crate::time::Timestamp;

/// One event emitted by a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionEvent {
    /// Emitting session.
    pub session: SessionId,
    /// Per-session monotonic sequence number (assigned by the daemon).
    pub seq: u64,
    /// When the daemon observed the event.
    pub at: Timestamp,
    /// Payload.
    pub kind: EventKind,
}

/// Payload of a [`SessionEvent`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventKind {
    /// Session lifecycle state changed.
    State {
        /// New state.
        state: SessionState,
    },
    /// A turn began.
    TurnStarted {
        /// The new turn.
        turn: TurnId,
        /// Who caused the turn.
        provenance: Provenance,
    },
    /// A turn finished. The only authoritative end-of-turn signal.
    TurnEnded {
        /// The finished turn.
        turn: TurnId,
        /// How it ended.
        outcome: TurnOutcome,
        /// Usage attributed to the turn, if reported.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
    },
    /// A transcript item was created or replaced (full entity).
    ItemUpserted {
        /// The complete item.
        item: Item,
    },
    /// Lossy streaming update to an item; see module docs.
    ItemDelta {
        /// Item being streamed.
        item: ItemId,
        /// The increment.
        delta: Delta,
    },
    /// The agent needs a decision from a human (or policy).
    ApprovalRequested {
        /// The request.
        request: ApprovalRequest,
    },
    /// A pending approval was answered or withdrawn.
    ApprovalResolved {
        /// Request answered.
        request: RequestId,
        /// The outcome.
        decision: Decision,
    },
    /// Usage snapshot outside a turn end (e.g. context window refresh).
    Usage {
        /// The snapshot.
        usage: Usage,
    },
    /// Informational or diagnostic message from the harness or daemon.
    Notice {
        /// The notice.
        notice: Notice,
    },
    /// A delegated child session was created by this session.
    ChildLinked {
        /// The child.
        child: SessionId,
    },
}

impl EventKind {
    /// Whether this event is lossy (may be coalesced/dropped, never persisted).
    #[must_use]
    pub const fn is_delta(&self) -> bool {
        matches!(self, Self::ItemDelta { .. })
    }
}

/// Who initiated a turn. Set by the daemon, never by a client or model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum Provenance {
    /// A human via an interface.
    Human,
    /// Another session (delegation task, follow-up, or cross-session message).
    Agent {
        /// Sending session.
        from: SessionId,
    },
    /// A delegate finished and the parent is being notified.
    DelegateNotice {
        /// The finished child.
        child: SessionId,
    },
    /// Automation (hooks, schedules, resume after restart).
    System,
}

/// How a turn ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TurnOutcome {
    /// The agent finished normally.
    Completed,
    /// Interrupted by a user or the daemon.
    Interrupted,
    /// Stopped by a turn/token/time limit.
    LimitReached {
        /// Which limit.
        limit: CompactString,
    },
    /// Provider or harness error.
    Failed {
        /// Human-readable cause.
        message: String,
        /// Whether retrying the same input may succeed (rate limit, network).
        retryable: bool,
    },
}

/// Longest outcome message kept on a session row or in a transcript row (in
/// characters). Provider errors can carry whole response bodies; the full text
/// is the turn's own record, a row only needs the reason.
pub const MAX_OUTCOME_CHARS: usize = 2_000;

impl TurnOutcome {
    /// Failure reason for a native quota stop inferred from assistant text.
    pub const ASSISTANT_TEXT_LIMIT: &str = "Usage-limit stop detected from assistant text";

    /// Whether the turn ended without finishing its work: anything but
    /// [`Completed`](Self::Completed).
    #[must_use]
    pub const fn is_abnormal(&self) -> bool {
        !matches!(self, Self::Completed)
    }

    /// This outcome with a failure message of at most [`MAX_OUTCOME_CHARS`]
    /// characters (an ellipsis marks the cut).
    #[must_use]
    pub fn clipped(&self) -> Self {
        match self {
            Self::Failed { message, retryable } => Self::Failed {
                message: clip_chars(message, MAX_OUTCOME_CHARS),
                retryable: *retryable,
            },
            other => other.clone(),
        }
    }

    /// The outcome in words, the way a reader of a transcript sees the row:
    /// `completed`, `interrupted`, `stopped at limit: turns`,
    /// `failed: <message>` (`failed (retryable): <message>` when retrying may
    /// help).
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Completed => "completed".into(),
            Self::Interrupted => "interrupted".into(),
            Self::LimitReached { limit } => format!("stopped at limit: {limit}"),
            Self::Failed { message, retryable } => {
                let hint = if *retryable { " (retryable)" } else { "" };
                format!("failed{hint}: {message}")
            }
        }
    }
}

/// `text` cut to `max` characters, with an ellipsis when it was cut.
#[must_use]
pub fn clip_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        None => text.to_owned(),
        Some((at, _)) => format!("{}…", &text[..at]),
    }
}

/// Speaker of a message item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// The human or delegating agent.
    User,
    /// The model.
    Assistant,
    /// Harness/system text shown in the transcript.
    System,
}

/// A transcript entry. Upserted as a whole keyed by `(session, id)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    /// Identity within the session.
    pub id: ItemId,
    /// Turn the item belongs to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// Content.
    pub body: ItemBody,
    /// Provider-native id(s) for correlation (e.g. Claude message uuid,
    /// Codex item id, ACP tool call id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<CompactString>,
    /// Tool-call item this item is nested under (native subagent
    /// transcripts: Claude `Task` sidechains, Codex sub-threads). `None` for
    /// top-level items.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ItemId>,
    /// Where the item sits in its session's transcript: the store `seq`
    /// assigned when the item first appeared, which never changes on update.
    ///
    /// Filled in by the daemon on everything it sends (live `ItemUpserted`
    /// events, `GetTranscript` and `OpenSession` pages), so a client can
    /// order items it receives out of sequence and tell an update of an item
    /// older than its loaded window from a new item. Strictly increasing per
    /// session; not dense. Compare values only within one session. On a write
    /// it is the `seq` to assign if the item is new (the store picks the next
    /// one when `None`); it is never persisted inside the item body. Harness
    /// adapters leave it `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<u64>,
    /// When the item first appeared, filled in by the daemon from the store
    /// on transcript pages (`GetTranscript`, `OpenSession`). `None` on live
    /// events, for harness adapters, and for items stored before fleet
    /// recorded the time: such an item has no known time, and nothing
    /// derives one (a reader shows it without a time). Never persisted inside
    /// the item body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<Timestamp>,
    /// Who sent a user message, or the lost message that a notice tells of, or
    /// who gave the answer that a `person_answer` notice keeps.
    /// Filled in by the daemon on everything it sends (live upserts and
    /// transcript pages). `None` for every other item, for a
    /// user item fleet did not send, for records from before fleet kept a
    /// source, and for harness adapters. Stored with the item, for display
    /// only: it does not prove that the agent took the message, and nothing
    /// may take a right from it (the send record is the proof). A client that
    /// receives an upsert without it for an item it already holds keeps the
    /// source it had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::source::SentSource>,
    /// Remote client message ID for the opening user item of a hosted send,
    /// filled in by the daemon on transcript reads. Carries an opaque message
    /// identity only: never an account, email, token, sender name, or message
    /// text. `None` for non-hosted turns, later items of a turn, and records
    /// from before this field. Never persisted inside the item body; internal
    /// Fleet IDs stay in [`Self::id`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted_message_id: Option<String>,
}

impl Item {
    /// The creation entry has a stable session-derived identity and the first
    /// transcript position, including when a fork inherits older conversation.
    #[must_use]
    pub fn session_created(session: SessionId, at: Timestamp) -> Self {
        Self {
            id: ItemId::from_uuid(session.as_uuid()),
            turn: None,
            body: ItemBody::SessionCreated { at },
            parent: None,
            native_id: None,
            order: Some(1),
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    /// The first label snapshot, if creation changes the empty map.
    #[must_use]
    pub fn session_labels_on_create(session: &crate::model::Session) -> Option<Self> {
        (!session.labels.is_empty()).then(|| Self {
            id: ItemId::from_uuid(uuid::Uuid::new_v5(&session.id.as_uuid(), b"session_labels")),
            turn: None,
            body: ItemBody::SessionLabels {
                at: session.created_at,
                labels: session.labels.clone(),
            },
            parent: None,
            native_id: None,
            order: Some(2),
            created_at: None,
            source: None,
            hosted_message_id: None,
        })
    }

    /// Downgrades account entries for clients without `session.accounts`.
    #[must_use]
    pub fn downgraded_account(&self) -> Option<Self> {
        let ItemBody::AccountTransition(change) = &self.body else {
            return None;
        };
        Some(Self {
            body: ItemBody::Message {
                role: Role::System,
                content: vec![ContentBlock::Text {
                    text: format!("{} · {}", change.describe(), change.at.as_millis()),
                }],
            },
            ..self.clone()
        })
    }

    /// Downgrades handoff entries for clients without `session.handoff`.
    #[must_use]
    pub fn downgraded_handoff(&self) -> Option<Self> {
        let ItemBody::HarnessTransition(change) = &self.body else {
            return None;
        };
        Some(Self {
            body: ItemBody::Message {
                role: Role::System,
                content: vec![ContentBlock::Text {
                    text: format!("{} · {}", change.describe(), change.at.as_millis()),
                }],
            },
            ..self.clone()
        })
    }

    /// Downgrades lifecycle entries for a client without `session.lifecycle`.
    #[must_use]
    pub fn downgraded_lifecycle(&self) -> Option<Self> {
        let text = match &self.body {
            ItemBody::SessionCreated { at } => format!("Session created · {}", at.as_millis()),
            ItemBody::SessionState { at, state, .. } => {
                format!("Session is now {} · {}", state.label(), at.as_millis())
            }
            _ => return None,
        };
        Some(Self {
            body: ItemBody::Message {
                role: Role::System,
                content: vec![ContentBlock::Text { text }],
            },
            ..self.clone()
        })
    }

    /// The form of a [`ItemBody::FocusedResponse`] for a client without
    /// `item.focused_response`: an assistant message that starts with a bold
    /// "Focused Response" line, so the text still reads as the agent's reply.
    #[must_use]
    pub fn downgraded_focused(&self) -> Option<Self> {
        let ItemBody::FocusedResponse { text } = &self.body else {
            return None;
        };
        Some(Self {
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: format!("**Focused Response**\n\n{text}"),
                }],
            },
            ..self.clone()
        })
    }

    /// The form of this item for a client that predates the turn-end and
    /// notice rows (`feature::TURN_OUTCOMES`), or `None` when it is an item
    /// such a client decodes: those two kinds become a system message with the
    /// same words as the row, so an old client shows the reason instead of
    /// failing on an unknown item type. Checked per item on the way out;
    /// allocates only for the items it changes.
    #[must_use]
    pub fn downgraded(&self) -> Option<Self> {
        let text = match &self.body {
            ItemBody::TurnEnd(outcome) => format!("turn {}", outcome.describe()),
            ItemBody::Notice(notice) => notice.describe(),
            _ => return None,
        };
        Some(Self {
            body: ItemBody::Message {
                role: Role::System,
                content: vec![ContentBlock::Text { text }],
            },
            ..self.clone()
        })
    }
}

/// Content of an [`Item`]. Tagged with `type` (not `kind`) because the
/// [`ToolCall`] variant's own fields include `kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ItemBody {
    /// A message.
    Message {
        /// Speaker.
        role: Role,
        /// Ordered content blocks.
        content: Vec<ContentBlock>,
    },
    /// Model reasoning summary/trace, when the provider exposes it.
    Reasoning {
        /// Reasoning text.
        text: String,
    },
    /// A tool invocation and (eventually) its result.
    ToolCall(ToolCall),
    /// The agent's current plan/todo list (replaced wholesale), or a plan it
    /// proposes (Codex plan mode), which also carries its text.
    Plan {
        /// Plan entries in order. For a proposed plan, its list items (what
        /// a client that does not read `markdown` shows).
        entries: Vec<PlanEntry>,
        /// The plan as the agent wrote it (Markdown), for a proposed plan.
        /// Absent for a todo list and from older daemons; an older client
        /// ignores it and shows `entries`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        markdown: Option<String>,
        /// Provider explanation for a todo-list update, not a proposed plan.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        explanation: Option<String>,
    },
    /// How a turn ended, written by the daemon where the turn ended so a
    /// reader who was not watching live still sees it. Only an outcome worth
    /// seeing is written (failed, interrupted, limit reached): a completed
    /// turn leaves no row, so a healthy session pays nothing for this.
    /// Clients without `feature::TURN_OUTCOMES` get a system message instead.
    TurnEnd(TurnOutcome),
    /// A session notice that the daemon keeps in the transcript.
    /// Clients without `feature::TURN_OUTCOMES` get a system message instead.
    Notice(Notice),
    /// A durable proxy account move, negotiated with `session.accounts`.
    AccountTransition(AccountTransition),
    /// A harness handoff (applied or failed), negotiated with
    /// `session.handoff`; older clients receive a system message.
    HarnessTransition(Box<crate::handoff::HarnessTransition>),
    /// Session creation, before its own conversation. Negotiated with
    /// `session.lifecycle`; older clients receive a system message.
    SessionCreated {
        /// The session's original creation time.
        at: Timestamp,
    },
    /// The current map after an effective change. Negotiated with `session.labels`.
    SessionLabels {
        /// When the labels changed.
        at: Timestamp,
        /// The resulting label map.
        labels: crate::session_labels::SessionLabels,
    },
    /// A reply the agent sent with `fleet_send_focused_response`: what the
    /// person sees in Focus Mode. Written by the daemon, never by a harness
    /// adapter. Clients without `item.focused_response` get an assistant
    /// message instead ([`Item::downgraded_focused`]).
    FocusedResponse {
        /// The reply (Markdown).
        text: String,
    },
    /// One durable lifecycle transition. Clients may merge consecutive entries
    /// for display, retaining every transition and its timestamp on hover.
    SessionState {
        /// The timestamp of the corresponding `State` event.
        at: Timestamp,
        /// Meaningful previous state, absent for the first state on creation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous: Option<SessionState>,
        /// The new state.
        state: SessionState,
    },
}

/// A proxy move recorded at the response observation time. Stored events contain
/// ids only; labels are attached exclusively at the local GUI transport boundary.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountTransition {
    /// Last gateway observation time.
    pub at: Timestamp,
    /// First observation time when several moves share this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_at: Option<Timestamp>,
    /// Number of moves summarized by this item (one for older history).
    #[serde(default = "one_account_move")]
    pub count: u64,
    /// Configured proxy connection name.
    pub connection: String,
    /// Previous full auth index.
    pub from: String,
    /// New full auth index.
    pub to: String,
    /// Display-only label, absent in persisted events and non-GUI output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_label: Option<String>,
    /// Display-only label, absent in persisted events and non-GUI output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_label: Option<String>,
}

const fn one_account_move() -> u64 {
    1
}

impl std::fmt::Debug for AccountTransition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountTransition")
            .field("at", &self.at)
            .field("first_at", &self.first_at)
            .field("count", &self.count)
            .field("connection", &self.connection)
            .field("from", &self.from)
            .field("to", &self.to)
            .finish_non_exhaustive()
    }
}

impl AccountTransition {
    /// A human label when available; otherwise the first eight id characters.
    #[must_use]
    pub fn destination(&self) -> &str {
        self.to_label
            .as_deref()
            .unwrap_or_else(|| self.to.get(..8).unwrap_or(&self.to))
    }
    /// Full explanation for the local history tooltip.
    #[must_use]
    pub fn describe(&self) -> String {
        let from = self
            .from_label
            .as_deref()
            .unwrap_or_else(|| self.from.get(..8).unwrap_or(&self.from));
        let summary = if self.count > 1 {
            format!(" ({} moves)", self.count)
        } else {
            String::new()
        };
        format!(
            "The account proxy `{}` moved this session from {} to {}{summary}",
            self.connection,
            from,
            self.destination()
        )
    }
}

/// One block of message content.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    /// Plain or markdown text.
    Text {
        /// The text.
        text: String,
    },
    /// An image, stored out of line.
    Image {
        /// MIME type.
        mime: CompactString,
        /// Content-addressed blob reference (`sha256:<hex>`).
        blob: CompactString,
    },
    /// A reference to a file or resource.
    Resource {
        /// URI (usually `file://` followed by an absolute path, unencoded).
        uri: String,
        /// Set when the resource is a file a person attached: the copy the
        /// daemon keeps (the `uri`) and what to show about it. Only the
        /// daemon sets it (see [`crate::attachment`]); absent for a plain
        /// reference.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attachment: Option<Box<Attachment>>,
    },
}

impl ContentBlock {
    /// A plain reference to `uri`.
    #[must_use]
    pub fn resource(uri: impl Into<String>) -> Self {
        Self::Resource {
            uri: uri.into(),
            attachment: None,
        }
    }

    /// An attached file kept at the absolute `path`.
    #[must_use]
    pub fn attached(path: &str, attachment: Attachment) -> Self {
        Self::Resource {
            uri: crate::file_uri::path_to_literal_uri(path),
            attachment: Some(Box::new(attachment)),
        }
    }

    /// The local path and metadata of an attached file, if this block is one
    /// (a `Resource` with `attachment` and a `file://` URI).
    #[must_use]
    pub fn as_attachment(&self) -> Option<(std::borrow::Cow<'_, str>, &Attachment)> {
        match self {
            Self::Resource {
                uri,
                attachment: Some(meta),
            } => crate::file_uri::strip_literal_uri(uri).map(|path| (path, &**meta)),
            _ => None,
        }
    }
}

/// User input for a turn: ordered content blocks (text, images, resources).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TurnInput {
    /// Content in order.
    pub content: Vec<ContentBlock>,
    /// Files the sender attaches, by path on the daemon's machine. The daemon
    /// checks and copies each one and appends it to `content` as an attached
    /// [`ContentBlock::Resource`] before the harness sees the input, so this
    /// list is always empty past the daemon's front door. Additive: a daemon
    /// that does not advertise the `turn.attachments` feature ignores it, so
    /// a client checks the feature first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentRequest>,
    /// Where each block came from, and the id the harness gives its own user
    /// item for this input ([`InputMeta`](crate::handoff::InputMeta)), set
    /// only inside the daemon: never read from or written to the wire, so no
    /// client sets it. Harnesses read only the echo id. Not part of equality.
    #[serde(skip)]
    pub meta: crate::handoff::InputMeta,
}

impl PartialEq for TurnInput {
    fn eq(&self, other: &Self) -> bool {
        self.content == other.content && self.attachments == other.attachments
    }
}

impl TurnInput {
    /// The id the harness gives its own user item for this input: the one
    /// the daemon chose, else a new one.
    #[must_use]
    pub fn echo_id(&self) -> crate::ids::ItemId {
        self.meta.echo().unwrap_or_default()
    }

    /// `self` with every block from `origin`.
    #[must_use]
    pub fn from_origin(mut self, origin: crate::handoff::InputOrigin) -> Self {
        self.meta.set_origins(vec![origin; self.content.len()]);
        self
    }

    pub fn generated_text(text: impl Into<String>, origin: crate::handoff::InputOrigin) -> Self {
        let mut input = Self::text(text).from_origin(origin);
        input.meta.prepend_generated(1);
        input
    }

    /// `self` sent by `source`.
    #[must_use]
    pub fn with_source(mut self, source: crate::source::SentSource) -> Self {
        self.meta.set_source(source);
        self
    }

    /// Input consisting of a single text block.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content: vec![ContentBlock::Text { text: text.into() }],
            attachments: Vec::new(),
            meta: crate::handoff::InputMeta::NONE,
        }
    }

    /// Input made of `content` blocks, with nothing attached.
    #[must_use]
    pub const fn blocks(content: Vec<ContentBlock>) -> Self {
        Self {
            content,
            attachments: Vec::new(),
            meta: crate::handoff::InputMeta::NONE,
        }
    }

    /// Attaches the files at `paths` (see [`TurnInput::attachments`]).
    #[must_use]
    pub fn with_attachments(mut self, paths: impl IntoIterator<Item = AttachmentRequest>) -> Self {
        self.attachments.extend(paths);
        self
    }
}

/// Lifecycle of a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    /// Announced, input may still be streaming.
    Pending,
    /// Waiting on an approval.
    AwaitingApproval,
    /// Executing.
    Running,
    /// Finished successfully.
    Completed,
    /// Finished with an error.
    Failed,
    /// Denied by policy or a human.
    Denied,
}

impl ToolStatus {
    /// Whether the call reached a final state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Denied)
    }
}

/// Coarse classification used for policy and rendering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolKind {
    /// Reads files or state.
    Read,
    /// Modifies files.
    Edit,
    /// Runs a shell command.
    Execute,
    /// Searches files or the web.
    Search,
    /// Fetches network resources.
    Fetch,
    /// Fleet's own injected tools (delegation, messaging).
    Fleet,
    /// Anything else (MCP tools, unknown).
    Other,
}

/// The tool name of an agent's native wait for its own sub-agents (Codex's
/// `collab_wait`). It never returns for a fleet notice, so while a turn sits
/// in one the daemon steers due notices into it instead of waiting for the
/// turn to end.
pub const NATIVE_WAIT_TOOL: &str = "collab_wait";

/// A tool invocation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    /// Tool name as the provider reports it (e.g. `Bash`, `mcp__x__y`).
    pub name: CompactString,
    /// Coarse classification.
    pub kind: ToolKind,
    /// Short human-readable title (e.g. the command line).
    pub title: String,
    /// Tool input as sent by the model.
    pub input: serde_json::Value,
    /// Status.
    pub status: ToolStatus,
    /// Result text/preview, once available. Large outputs are truncated here
    /// with the full payload in `output_blob`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    /// Content-addressed blob with the full output, when truncated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_blob: Option<CompactString>,
}

/// One plan/todo entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    /// Entry text.
    pub text: String,
    /// Progress.
    pub status: PlanStatus,
}

/// Progress of a [`PlanEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    /// Not started.
    Pending,
    /// Being worked on.
    InProgress,
    /// Done.
    Completed,
}

/// Increment to a streaming item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Delta {
    /// Append text to the item's last text block (message or reasoning).
    Text {
        /// Text to append.
        text: String,
    },
    /// Append output to a running tool call.
    ToolOutput {
        /// Output to append.
        text: String,
    },
}

impl Delta {
    /// Merges `next` into `self` when both append to the same stream.
    /// Returns `Err(next)` when they cannot be merged.
    pub fn try_merge(&mut self, next: Self) -> Result<(), Self> {
        match (self, next) {
            (Self::Text { text: a }, Self::Text { text: b })
            | (Self::ToolOutput { text: a }, Self::ToolOutput { text: b }) => {
                a.push_str(&b);
                Ok(())
            }
            (_, next) => Err(next),
        }
    }
}

/// A decision request surfaced to humans or policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApprovalRequest {
    /// Identity (daemon-minted).
    pub id: RequestId,
    /// Turn blocked on it.
    pub turn: TurnId,
    /// Tool call item it gates, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<ItemId>,
    /// What is being asked.
    pub subject: ApprovalSubject,
    /// Choices the harness accepts, in display order.
    pub options: Vec<ApprovalOption>,
}

/// What an approval is about.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ApprovalSubject {
    /// Permission to run a tool.
    Tool {
        /// Tool name.
        name: CompactString,
        /// Classification.
        tool_kind: ToolKind,
        /// Short description (command line, path, …).
        title: String,
        /// Raw input.
        input: serde_json::Value,
    },
    /// A free-form question from the agent.
    Question {
        /// The prompt text.
        prompt: String,
    },
    /// Structured questions (see [`crate::question`]), answered with
    /// [`Decision::Answers`]. Sent only to a client that understands it (the
    /// `approval.questions` feature); others get [`ApprovalRequest::downgraded`].
    Questions {
        /// Whether the turn waits for the answer.
        #[serde(default)]
        delivery: QuestionDelivery,
        /// The questions, in order. No cap.
        questions: Vec<Question>,
    },
    /// A plan the agent proposes, to implement or keep refining (see
    /// [`crate::plan`]): offered at the end of the turn that proposed it, so
    /// it gates nothing and the daemon answers it. Sent only to a client that
    /// understands it (the `approval.plan` feature); others get
    /// [`ApprovalRequest::downgraded_for`].
    Plan {
        /// The plan (Markdown), at most [`plan::MAX_PLAN_BYTES`].
        plan: String,
    },
}

impl ApprovalSubject {
    /// Whether the agent's turn waits for the answer: everything but an
    /// async question and a proposed plan, which outlive their turn.
    #[must_use]
    pub const fn blocks_turn(&self) -> bool {
        match self {
            Self::Questions { delivery, .. } => delivery.is_blocking(),
            Self::Plan { .. } => false,
            Self::Tool { .. } | Self::Question { .. } => true,
        }
    }

    /// The proposed plan, if this is a [`ApprovalSubject::Plan`].
    #[must_use]
    pub fn plan(&self) -> Option<&str> {
        match self {
            Self::Plan { plan } => Some(plan),
            _ => None,
        }
    }

    /// The structured questions, if this is a [`ApprovalSubject::Questions`].
    #[must_use]
    pub fn questions(&self) -> Option<(QuestionDelivery, &[Question])> {
        match self {
            Self::Questions {
                delivery,
                questions,
            } => Some((*delivery, questions)),
            _ => None,
        }
    }
}

/// Which approval shapes newer than the protocol's first version a client
/// decodes (its `Hello` features); see [`ApprovalRequest::downgraded_for`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ApprovalShapes {
    /// [`ApprovalSubject::Questions`] and [`Decision::Answers`]
    /// (`approval.questions`).
    pub questions: bool,
    /// [`ApprovalSubject::Plan`] (`approval.plan`).
    pub plans: bool,
}

impl ApprovalShapes {
    /// Every shape: nothing is downgraded.
    pub const ALL: Self = Self {
        questions: true,
        plans: true,
    };

    /// No newer shape (an older client).
    pub const NONE: Self = Self {
        questions: false,
        plans: false,
    };

    /// Whether the client decodes every shape (nothing to downgrade).
    #[must_use]
    pub const fn all(self) -> bool {
        self.questions && self.plans
    }
}

impl ApprovalRequest {
    /// The form a client that decodes only `shapes` understands, or `None`
    /// when it decodes this one: structured questions as
    /// [`ApprovalRequest::downgraded`], a proposed plan as a
    /// [`ApprovalSubject::Question`] whose prompt is [`plan::prompt`], with
    /// the same options.
    #[must_use]
    pub fn downgraded_for(&self, shapes: ApprovalShapes) -> Option<Self> {
        match &self.subject {
            ApprovalSubject::Questions { .. } if !shapes.questions => self.downgraded(),
            ApprovalSubject::Plan { plan } if !shapes.plans => Some(Self {
                id: self.id,
                turn: self.turn,
                item: self.item,
                subject: ApprovalSubject::Question {
                    prompt: plan::prompt(plan),
                },
                options: self.options.clone(),
            }),
            _ => None,
        }
    }

    /// The form a client without structured questions understands, or
    /// `None` when this request already is one: a
    /// [`ApprovalSubject::Question`] whose prompt is the questions as text,
    /// offering [`question::legacy_options`].
    #[must_use]
    pub fn downgraded(&self) -> Option<Self> {
        let (_, questions) = self.subject.questions()?;
        Some(Self {
            id: self.id,
            turn: self.turn,
            item: self.item,
            subject: ApprovalSubject::Question {
                prompt: question::render_questions(questions),
            },
            options: question::legacy_options(questions),
        })
    }
}

/// One selectable answer to an approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalOption {
    /// Stable option id echoed back in the [`Decision`].
    pub id: CompactString,
    /// Display label.
    pub label: CompactString,
    /// Semantic meaning.
    pub effect: DecisionEffect,
}

/// Semantic meaning of an approval option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionEffect {
    /// Allow this one time.
    AllowOnce,
    /// Allow and remember for the session.
    AllowAlways,
    /// Deny this one time.
    DenyOnce,
    /// Deny and remember for the session.
    DenyAlways,
}

impl DecisionEffect {
    /// Whether the effect permits the action.
    #[must_use]
    pub const fn allows(self) -> bool {
        matches!(self, Self::AllowOnce | Self::AllowAlways)
    }
}

/// The answer to an approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum Decision {
    /// One of the offered options was chosen.
    Selected {
        /// The chosen [`ApprovalOption::id`].
        option: CompactString,
        /// Its effect (denormalized for consumers that don't keep the request).
        effect: DecisionEffect,
        /// Optional message to the agent (e.g. why it was denied).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    /// Free-form answer to an [`ApprovalSubject::Question`].
    Answered {
        /// The answer text.
        text: String,
    },
    /// Answers to an [`ApprovalSubject::Questions`], one per question in the
    /// questions' order (the daemon fills in skipped ones). Sent only by and
    /// to clients that understand it (see [`Decision::downgraded`]).
    Answers {
        /// The answers.
        answers: Vec<Answer>,
    },
    /// Withdrawn: the turn was interrupted or the session ended.
    Cancelled,
}

impl Decision {
    /// The form a client without structured questions understands, or `None`
    /// when this decision already is one: [`Decision::Answers`] read as
    /// [`Decision::Answered`] text, one `question: answer` line each.
    #[must_use]
    pub fn downgraded(&self) -> Option<Self> {
        match self {
            Self::Answers { answers } => Some(Self::Answered {
                text: question::answers_line(answers),
            }),
            _ => None,
        }
    }
}

/// Token/cost usage.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    /// Precise optional counters. Legacy numeric fields cannot express unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Box<crate::usage::TokenUsage>>,
    /// Whether the counters are cumulative for the session or a snapshot of
    /// the latest request only (providers differ).
    pub scope: UsageScope,
    /// Input tokens (uncached).
    pub input_tokens: u64,
    /// Output tokens.
    pub output_tokens: u64,
    /// Input tokens served from cache.
    pub cache_read_tokens: u64,
    /// Input tokens written to cache.
    pub cache_write_tokens: u64,
    /// Provider-reported cost estimate in USD, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Context window in use, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_tokens: Option<u64>,
}

/// See [`Usage::scope`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageScope {
    /// Counters for the turn the event closes.
    #[default]
    Turn,
    /// Running totals for the session.
    Cumulative,
    /// Latest request only.
    Snapshot,
}

/// Severity of a [`Notice`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Diagnostics; hidden by default.
    Debug,
    /// Informational.
    Info,
    /// Something degraded.
    Warning,
    /// Something failed.
    Error,
}

impl Severity {
    /// Lowercase name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

/// Informational/diagnostic message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notice {
    /// Severity.
    pub severity: Severity,
    /// Stable machine-readable code (e.g. `unknown_message`, `rate_limited`).
    pub code: CompactString,
    /// Human-readable text.
    pub message: String,
    /// The usage limit this notice is about, when it is a harness's usage
    /// notice. Left off the wire otherwise, so older readers see no change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<LimitNotice>,
    /// The compaction this notice reports: set on Claude's
    /// `compact_boundary` and on the Codex `context_compacted` of a
    /// `contextCompaction` item. Whether a person or agent asked for it and
    /// the context size before and after, as far as the harness reports them.
    /// Not set on ACP's `acp_compaction` (ACP reports no counts) nor on the
    /// second `context_compacted` a Codex `thread/compacted` sends, so a
    /// reader that counts compactions filters on this field, not on the
    /// code. Left off the wire otherwise, so older readers see no change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<Compaction>,
}

/// A compaction of a session's conversation, as a harness reports it (see
/// [`Notice::compaction`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compaction {
    /// Who started it.
    pub trigger: CompactTrigger,
    /// Context tokens before the compaction, when the harness reports them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_before: Option<u64>,
    /// Context tokens after the compaction, when the harness reports them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_after: Option<u64>,
}

/// What started a [`Compaction`].
///
/// Forward-compatible: a trigger newer than this build decodes as
/// [`CompactTrigger::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactTrigger {
    /// Asked for (`compact_session`, or the agent's own compact command).
    Manual,
    /// The harness compacted on its own, near its context limit.
    Auto,
    /// A trigger newer than this build.
    #[serde(other)]
    Unknown,
}

impl Notice {
    /// The notice in words: `error: <message>`, with the code in parentheses
    /// when it says more than the severity (`warning (rate_limited): ...`).
    #[must_use]
    pub fn describe(&self) -> String {
        let severity = self.severity.as_str();
        if self.code.is_empty() || self.code == severity {
            format!("{severity}: {}", self.message)
        } else {
            format!("{severity} ({}): {}", self.code, self.message)
        }
    }
}

/// Which usage limit a notice is about and how far along it is. The harness
/// fills in the window and the usage; the daemon sets [`change`](Self::change),
/// which is what a client shows (one banner per window, updated in place).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitNotice {
    /// The harness's name for the window (`five_hour`, `seven_day`); empty when
    /// it names none.
    pub window: CompactString,
    /// Used so far, in whole percent. A rejection is 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<u8>,
    /// When the window resets, in Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
    /// What the notice does to the window's banner. Set by the daemon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<LimitChange>,
    /// What kind of limit a rejection was, when the harness has positive
    /// evidence (Codex `usageLimitExceeded` / `rateLimitExceeded`, a rejected
    /// Claude `rate_limit_event`). Absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<crate::model::UsageLimitKind>,
}

/// What a [`LimitNotice`] does to its window's banner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitChange {
    /// The window moved up into a threshold (80, 90, 95 or 99 percent), or was
    /// reached: open its banner, or replace the one that is up.
    Crossed,
    /// Still within the threshold it reached: replace the text of a banner that
    /// is up. A client opens one only if the user has not dismissed it at this
    /// tier or a higher one in this window.
    Held,
    /// The window reset: its banner goes.
    Reset,
    /// Newer than this build: left alone.
    #[serde(other)]
    Unknown,
}

/// The usage thresholds a banner announces, in percent, ascending.
pub const USAGE_THRESHOLDS: [u8; 4] = [80, 90, 95, 99];
/// The tier of a window that is used up (a rejection, or 100 percent).
pub const USAGE_REACHED: u8 = 100;

/// The tier a usage warning is at: the highest threshold its percent is at or
/// past, [`USAGE_REACHED`] when used up, and the first threshold when the
/// warning says no usage or a percent below it. The daemon marks with it and
/// the clients compare with it, so both agree on what a tier is.
#[must_use]
pub fn usage_tier(percent: Option<u8>) -> u8 {
    let Some(percent) = percent else {
        return USAGE_THRESHOLDS[0];
    };
    if percent >= USAGE_REACHED {
        return USAGE_REACHED;
    }
    USAGE_THRESHOLDS
        .iter()
        .rev()
        .copied()
        .find(|&t| percent >= t)
        .unwrap_or(USAGE_THRESHOLDS[0])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_tiers_follow_the_thresholds() {
        assert_eq!(usage_tier(None), 80);
        assert_eq!(usage_tier(Some(50)), 80);
        assert_eq!(usage_tier(Some(81)), 80);
        assert_eq!(usage_tier(Some(90)), 90);
        assert_eq!(usage_tier(Some(96)), 95);
        assert_eq!(usage_tier(Some(99)), 99);
        assert_eq!(usage_tier(Some(100)), 100);
    }

    #[test]
    fn outcomes_read_as_words_and_only_a_failure_message_is_clipped() {
        assert_eq!(TurnOutcome::Completed.describe(), "completed");
        assert_eq!(TurnOutcome::Interrupted.describe(), "interrupted");
        assert_eq!(
            TurnOutcome::LimitReached {
                limit: "turns".into()
            }
            .describe(),
            "stopped at limit: turns"
        );
        let failed = |retryable| TurnOutcome::Failed {
            message: "boom".into(),
            retryable,
        };
        assert_eq!(failed(false).describe(), "failed: boom");
        assert_eq!(failed(true).describe(), "failed (retryable): boom");
        assert!(!TurnOutcome::Completed.is_abnormal());
        assert!(TurnOutcome::Interrupted.is_abnormal() && failed(true).is_abnormal());

        let long = TurnOutcome::Failed {
            message: "é".repeat(MAX_OUTCOME_CHARS + 5),
            retryable: false,
        };
        let TurnOutcome::Failed { message, .. } = long.clipped() else {
            panic!("still a failure");
        };
        assert_eq!(message.chars().count(), MAX_OUTCOME_CHARS + 1);
        assert!(message.ends_with('…'));
        assert_eq!(failed(false).clipped(), failed(false));
        assert_eq!(clip_chars("abc", 3), "abc");
        assert_eq!(clip_chars("abcd", 3), "abc…");
    }

    #[test]
    fn a_notice_without_a_limit_keeps_its_wire_shape() {
        let plain = Notice {
            severity: Severity::Warning,
            code: "rate_limited".into(),
            message: "slow down".into(),
            limit: None,
            compaction: None,
        };
        let json = serde_json::json!({
            "severity": "warning",
            "code": "rate_limited",
            "message": "slow down",
        });
        assert_eq!(serde_json::to_value(&plain).unwrap(), json);
        assert_eq!(serde_json::from_value::<Notice>(json).unwrap(), plain);
        // A newer change this build does not know is kept as Unknown.
        let newer = serde_json::json!({
            "severity": "warning",
            "code": "rate_limited",
            "message": "slow down",
            "limit": {"window": "seven_day", "change": "dimmed"},
        });
        let parsed: Notice = serde_json::from_value(newer).unwrap();
        assert_eq!(
            parsed.limit,
            Some(LimitNotice {
                window: "seven_day".into(),
                percent: None,
                resets_at: None,
                change: Some(LimitChange::Unknown),
                kind: None,
            })
        );
    }

    #[test]
    fn notices_read_as_words_and_downgrade_to_system_messages() {
        let notice = |severity, code: &str| Notice {
            severity,
            code: code.into(),
            message: "slow down".into(),
            limit: None,
            compaction: None,
        };
        assert_eq!(
            notice(Severity::Error, "error").describe(),
            "error: slow down"
        );
        assert_eq!(
            notice(Severity::Warning, "rate_limited").describe(),
            "warning (rate_limited): slow down"
        );
        let item = Item {
            id: ItemId::new(),
            turn: Some(TurnId::new()),
            body: ItemBody::Notice(notice(Severity::Error, "error")),
            native_id: None,
            parent: None,
            order: Some(3),
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        let older = item.downgraded().expect("a notice downgrades");
        assert_eq!(
            (older.id, older.turn, older.order),
            (item.id, item.turn, item.order)
        );
        assert!(matches!(
            &older.body,
            ItemBody::Message { role: Role::System, content }
                if content == &[ContentBlock::Text { text: "error: slow down".into() }]
        ));
        assert!(older.downgraded().is_none(), "a message is left alone");
    }

    #[test]
    fn deltas_merge_only_with_same_stream() {
        let mut a = Delta::Text { text: "he".into() };
        assert!(a.try_merge(Delta::Text { text: "llo".into() }).is_ok());
        assert_eq!(
            a,
            Delta::Text {
                text: "hello".into()
            }
        );
        let back = a.try_merge(Delta::ToolOutput { text: "x".into() });
        assert_eq!(back, Err(Delta::ToolOutput { text: "x".into() }));
    }

    #[test]
    fn event_round_trips_in_json_and_msgpack() {
        let ev = SessionEvent {
            session: SessionId::new(),
            seq: 7,
            at: Timestamp(1_700_000_000_000),
            kind: EventKind::ItemUpserted {
                item: Item {
                    id: ItemId::new(),
                    turn: Some(TurnId::new()),
                    native_id: Some("toolu_1".into()),
                    parent: None,
                    body: ItemBody::ToolCall(ToolCall {
                        name: "Bash".into(),
                        kind: ToolKind::Execute,
                        title: "ls -la".into(),
                        input: serde_json::json!({"command": "ls -la"}),
                        status: ToolStatus::Completed,
                        output: Some("total 0".into()),
                        output_blob: None,
                    }),
                    order: None,
                    created_at: None,
                    source: None,
                    hosted_message_id: None,
                },
            },
        };
        let json = serde_json::to_string(&ev).unwrap();
        assert_eq!(serde_json::from_str::<SessionEvent>(&json).unwrap(), ev);
        let mp = rmp_serde::to_vec_named(&ev).unwrap();
        assert_eq!(rmp_serde::from_slice::<SessionEvent>(&mp).unwrap(), ev);
    }

    #[test]
    fn json_shape_is_tagged() {
        let kind = EventKind::State {
            state: SessionState::Idle,
        };
        let v = serde_json::to_value(&kind).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"type": "state", "state": {"state": "idle"}})
        );
    }

    fn plan_request() -> ApprovalRequest {
        ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: Some(ItemId::new()),
            subject: ApprovalSubject::Plan {
                plan: "# Retry\n\n1. Clamp".into(),
            },
            options: plan::options(),
        }
    }

    #[test]
    fn a_proposed_plan_blocks_nothing_and_downgrades_to_a_question_with_its_options() {
        let request = plan_request();
        assert!(!request.subject.blocks_turn());
        assert_eq!(request.subject.plan(), Some("# Retry\n\n1. Clamp"));
        assert!(request.downgraded_for(ApprovalShapes::ALL).is_none());
        // A client with questions but not plans still needs the downgrade.
        let older = request
            .downgraded_for(ApprovalShapes {
                questions: true,
                plans: false,
            })
            .unwrap();
        assert_eq!(
            older.subject,
            ApprovalSubject::Question {
                prompt: "Implement this plan?\n\n# Retry\n\n1. Clamp".into()
            }
        );
        assert_eq!((older.id, older.item), (request.id, request.item));
        assert_eq!(older.options, request.options);
        // The questions feature alone does not touch a plan, and vice versa.
        let tool = ApprovalSubject::Tool {
            name: "Bash".into(),
            tool_kind: ToolKind::Execute,
            title: "ls".into(),
            input: serde_json::Value::Null,
        };
        assert!(tool.blocks_turn());
        assert_eq!(
            serde_json::to_value(&request.subject).unwrap(),
            serde_json::json!({"kind": "plan", "plan": "# Retry\n\n1. Clamp"})
        );
    }

    #[test]
    fn a_plan_item_without_markdown_reads_as_before() {
        let old =
            serde_json::json!({"type": "plan", "entries": [{"text": "a", "status": "pending"}]});
        let body: ItemBody = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(&body).unwrap(), old);
        let ItemBody::Plan { markdown, .. } = body else {
            panic!("{body:?}")
        };
        assert_eq!(markdown, None);
    }

    #[test]
    fn attached_content_block_round_trips_posix_drive_and_unc_uris() {
        let meta = Attachment {
            name: "shot.png".into(),
            kind: crate::attachment::AttachmentKind::Image,
            mime: "image/png".into(),
            size: 42,
        };
        let posix = ContentBlock::attached("/tmp/a b/shot.png", meta.clone());
        assert_eq!(
            posix.as_attachment().map(|(p, m)| (p.into_owned(), m.size)),
            Some(("/tmp/a b/shot.png".to_owned(), 42))
        );

        let drive = ContentBlock::attached(r"\\?\C:\tmp\shot.png", meta.clone());
        let ContentBlock::Resource { uri: drive_uri, .. } = &drive else {
            panic!("expected resource");
        };
        assert_eq!(drive_uri, "file:///C:/tmp/shot.png");

        let unc = ContentBlock::attached(r"\\?\UNC\srv\share\shot.png", meta.clone());
        let ContentBlock::Resource { uri: unc_uri, .. } = &unc else {
            panic!("expected resource");
        };
        assert_eq!(unc_uri, "file://srv/share/shot.png");

        let localhost_unc = ContentBlock::attached(r"\\localhost\share\shot.png", meta.clone());
        assert_eq!(localhost_unc.as_attachment(), None);

        let rel = ContentBlock::attached("host/share/shot.png", meta.clone());
        assert!(rel.as_attachment().is_none());
        let dotdot = ContentBlock::attached("/a/../b/shot.png", meta.clone());
        #[cfg(windows)]
        for raw in [r"C:\tmp\a#1%23.png", r"\\srv\share\a#1%20.png"] {
            let blk = ContentBlock::attached(raw, meta.clone());
            assert_eq!(blk.as_attachment().map(|(p, _)| p).as_deref(), Some(raw));
        }
        let tab_posix = ContentBlock::attached("/tmp/a\tb/shot.png", meta);

        #[cfg(windows)]
        {
            assert_eq!(
                drive.as_attachment().map(|(p, _)| p.into_owned()),
                Some(r"C:\tmp\shot.png".to_owned())
            );
            assert_eq!(
                unc.as_attachment().map(|(p, _)| p.into_owned()),
                Some(r"\\srv\share\shot.png".to_owned())
            );
            assert!(dotdot.as_attachment().is_none() && tab_posix.as_attachment().is_none());
        }
        #[cfg(not(windows))]
        {
            assert_eq!(
                drive.as_attachment().map(|(p, _)| p.into_owned()),
                Some("/C:/tmp/shot.png".to_owned())
            );
            assert_eq!(unc.as_attachment(), None);
            assert_eq!(
                dotdot.as_attachment().map(|(p, _)| p).as_deref(),
                Some("/a/../b/shot.png")
            );
            assert_eq!(
                tab_posix
                    .as_attachment()
                    .map(|(p, m)| (p.into_owned(), m.size)),
                Some(("/tmp/a\tb/shot.png".to_owned(), 42))
            );
        }
    }
}
