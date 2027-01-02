//! Harness handoff records (ARCHITECTURE §3, "Harness handoff").
//!
//! A handoff moves a session to another harness in place: the session keeps
//! its id, the next turn of a person or an agent parks the old harness, opens the new
//! one (or resumes the conversation it had when the session left it), and
//! sends it a bounded selection of the transcript in front of the turn.
//!
//! # Compatibility
//!
//! Everything here is additive. [`Session::handoff`](crate::model::Session::handoff)
//! is absent on older rows and skipped when empty, and the
//! [`HarnessTransition`] item reaches a client that does not list the
//! `session.handoff` feature as a system message with the same words
//! ([`Item::downgraded_handoff`](crate::event::Item::downgraded_handoff)).

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::background::BackgroundTask;
use crate::event::{ContentBlock, Item, ItemBody, Role};
use crate::ids::ItemId;
use crate::model::{HarnessKind, HarnessRef, NativeRef};
use crate::time::Timestamp;

/// Most earlier conversations a session keeps (one per [`HarnessRef`]); the
/// oldest is dropped first.
pub const MAX_EARLIER: usize = 8;

/// A session's handoff state. Absent on a session that never asked for one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handoff {
    /// A handoff asked for that no turn has applied yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<PendingHandoff>,
    /// Set at the commit (the new harness is open) until the harness proves
    /// it took the context: the transition item whose context it still owes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due: Option<ItemId>,
    /// The echo id of the input that carried the owed context, written
    /// before it was sent: with no send record for it, delivery is unknown
    /// and the context is not sent again (at most once per conversation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_sent: Option<ItemId>,
    /// The pending handoff whose apply parked the old harness, until the
    /// commit: a row that still has it after a restart is an interrupted
    /// apply (ARCHITECTURE, "Handoff apply").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applying: Option<ItemId>,
    /// The background work the park of `applying` stopped, stored with it
    /// until that attempt's transition (applied or failed) lists it, so a
    /// retry, a failure and a restart all still name it. Never a task's
    /// description.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stopped: Vec<StoppedTask>,
    /// The conversations earlier harnesses had when a handoff left them,
    /// oldest first, at most [`MAX_EARLIER`], one per harness. A handoff back
    /// resumes the matching one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier: Vec<EarlierConversation>,
    /// Bumped by the daemon on every change of `pending` (a queue, an edit,
    /// a cancel, a commit or a failure): a client keeps the handoff record
    /// with the highest `rev` it has seen, so a row that arrives late never
    /// brings back a cancelled or replaced handoff.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub rev: u64,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if passes a reference"
)]
const fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Handoff {
    /// Whether nothing is recorded (the row then drops the field).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_none()
            && self.rev == 0
            && self.due.is_none()
            && self.due_sent.is_none()
            && self.applying.is_none()
            && self.stopped.is_empty()
            && self.earlier.is_empty()
    }

    /// The earlier conversation of `harness`, if the session left one.
    #[must_use]
    pub fn earlier_for(&self, harness: &HarnessRef) -> Option<&EarlierConversation> {
        self.earlier.iter().find(|e| &e.harness == harness)
    }
}

/// Whether a session's handoff field carries nothing (the row then omits it).
#[must_use]
pub fn is_absent(handoff: &Option<Box<Handoff>>) -> bool {
    handoff.as_deref().is_none_or(Handoff::is_empty)
}

/// A handoff the person or an agent asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingHandoff {
    /// Fresh per request, so a commit can tell that the record it read is
    /// still the one in force. Also the id the transition item gets.
    pub id: ItemId,
    /// The harness to hand off to.
    pub harness: HarnessRef,
    /// The model on the new harness; `None` is its default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CompactString>,
    /// The reasoning effort on the new harness; `None` is the model's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<CompactString>,
    /// The caller accepted that the handoff stops the old harness's
    /// background work.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub force: bool,
    /// The background tasks the person was shown when they accepted
    /// `force`, by token ([`BackgroundTask::token`]): the force covers
    /// exactly these, never a task first reported later or a new task that
    /// reuses a shown id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub covers: Vec<ItemId>,
    /// When it was asked for.
    pub requested_at: Timestamp,
}

impl PendingHandoff {
    /// Whether the person's force covers `task`: its token is one they were
    /// shown.
    #[must_use]
    pub fn covers_task(&self, task: &BackgroundTask) -> bool {
        self.force && task.token.is_some_and(|token| self.covers.contains(&token))
    }
}

/// The conversation a harness had when a handoff left it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EarlierConversation {
    /// The harness that ran it.
    pub harness: HarnessRef,
    /// Its resume handle.
    pub native: NativeRef,
    /// The endpoint it ran on (`None`: native sign-in). Some harnesses keep
    /// routed and native conversations in separate stores (Antigravity), so
    /// a return resumes it only when the new open resolves the same
    /// endpoint; otherwise the new harness starts fresh and the entry stays.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<crate::ids::EndpointId>,
    /// The transition item of the handoff that left it: a return sends the
    /// items after this one.
    pub left_at: ItemId,
}

/// A harness change in the transcript, written by the daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessTransition {
    /// When the new harness opened (or the attempt failed).
    pub at: Timestamp,
    /// The harness the session left.
    pub from: HarnessRef,
    /// Its model, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_model: Option<CompactString>,
    /// The harness the session moved to.
    pub to: HarnessRef,
    /// Its model, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_model: Option<CompactString>,
    /// Bytes of handoff context sent with the first turn.
    #[serde(default)]
    pub context_bytes: u64,
    /// Transcript items in that context.
    #[serde(default)]
    pub items_sent: u64,
    /// Items left out; `None` when the bounded scan could not count them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items_omitted: Option<u64>,
    /// The old harness's conversation id (for audit only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_native: Option<String>,
    /// The new harness resumed the conversation it had before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resumed: bool,
    /// Background work the handoff stopped with the old harness.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub impacted: Vec<StoppedTask>,
    /// The way back of a failed or interrupted apply: the session is back
    /// on `from`, opened fresh, with its history rebuilt by the handoff
    /// context (the old harness could not resume).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rebuilt: bool,
    /// Applied, or why not.
    pub outcome: TransitionOutcome,
}

/// A background task a handoff stopped, as the transcript keeps it: its
/// kind, a short id and when fleet first saw it, never its description
/// (a command line can carry credentials).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StoppedTask {
    /// The harness's id for the task, cut to 12 characters.
    pub id: CompactString,
    /// What kind of work it was.
    pub kind: crate::background::BackgroundKind,
    /// When fleet first saw it running.
    pub started_at: Timestamp,
}

impl Serialize for StoppedTask {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        /// The wire form. A client built before this type (it reads a
        /// `BackgroundTask`, whose `description` is required) still decodes
        /// it: `description` is the kind's name, never the task's text.
        #[derive(Serialize)]
        struct Wire<'a> {
            id: &'a CompactString,
            kind: crate::background::BackgroundKind,
            description: &'static str,
            started_at: Timestamp,
        }
        Wire {
            id: &self.id,
            kind: self.kind,
            description: self.kind.as_str(),
            started_at: self.started_at,
        }
        .serialize(serializer)
    }
}

impl StoppedTask {
    /// The stored form of `task`.
    #[must_use]
    pub fn of(task: &BackgroundTask) -> Self {
        Self {
            id: task.id.chars().take(12).collect(),
            kind: task.kind,
            started_at: task.started_at,
        }
    }

    /// How a view shows it: `"shell bg-1, started 2026-11-02 14:03:09 UTC"`,
    /// control characters as `?`.
    #[must_use]
    pub fn label(&self) -> String {
        let id: String = self
            .id
            .chars()
            .map(|c| if c.is_control() { '?' } else { c })
            .collect();
        format!(
            "{} {id}, started {}",
            self.kind.as_str(),
            self.started_at.utc()
        )
    }
}

/// How a handoff attempt ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TransitionOutcome {
    /// The new harness opened and now drives the session.
    Applied,
    /// The new harness did not open; the session stays on the old one.
    Failed {
        /// Why, as a fixed code: never the raw error text, which can carry
        /// tokens, endpoint credentials or another provider's diagnostics.
        code: HandoffFailure,
    },
}

/// Why a handoff failed: a fixed code with a fixed message
/// ([`HandoffFailure::message`]). The raw error goes to the daemon log only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffFailure {
    /// This fleetd has no driver for the new harness.
    Unavailable,
    /// The new harness could not sign in.
    SignIn,
    /// No session slot came free in time.
    Admission,
    /// The new harness did not open.
    Open,
    /// The turn carries attachments the new harness cannot take.
    Attachments,
    /// The earlier conversation of the new harness could not be resumed.
    Resume,
    /// The daemon stopped while the handoff was applying.
    Interrupted,
    /// A code newer than this build.
    #[serde(other)]
    Other,
}

impl HandoffFailure {
    /// The fixed words shown for the code.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::Unavailable => "this fleetd cannot run that harness",
            Self::SignIn => "the new harness could not sign in",
            Self::Admission => "no session slot came free in time",
            Self::Open => "the new harness did not open",
            Self::Attachments => "the new harness cannot take the attached files",
            Self::Resume => "the earlier conversation could not be resumed",
            Self::Interrupted => "the handoff was interrupted",
            Self::Other => "the new harness did not start",
        }
    }
}

/// The short name of a harness: the ACP agent, else the family.
#[must_use]
pub fn harness_name(harness: &HarnessRef) -> &str {
    if let Some(agent) = &harness.agent {
        return agent;
    }
    match harness.kind {
        HarnessKind::Claude => "claude",
        HarnessKind::Codex => "codex",
        HarnessKind::Acp => "acp",
        HarnessKind::Fake => "fake",
    }
}

/// The background work a forced pending handoff will stop: the tasks its
/// `covers` names (work that started later refuses the turn, it does not
/// stop). Empty without a forced pending handoff.
pub fn stopped_by(session: &crate::model::Session) -> impl Iterator<Item = &BackgroundTask> {
    let pending = session
        .handoff
        .as_ref()
        .and_then(|h| h.pending.as_ref())
        .filter(|p| p.force);
    session
        .background
        .iter()
        .filter(move |t| pending.is_some_and(|p| p.covers_task(t)))
}

impl HarnessTransition {
    /// One line for a reader without the structured row (an older client,
    /// the CLI transcript).
    #[must_use]
    pub fn describe(&self) -> String {
        let named = |h: &HarnessRef, m: &Option<CompactString>| match m {
            Some(m) => format!("{} ({m})", harness_name(h)),
            None => harness_name(h).to_owned(),
        };
        let mut line = match &self.outcome {
            TransitionOutcome::Applied => format!(
                "Harness handoff from {} to {}",
                named(&self.from, &self.from_model),
                named(&self.to, &self.to_model)
            ),
            TransitionOutcome::Failed { code } => format!(
                "Harness handoff to {} failed: {}",
                named(&self.to, &self.to_model),
                code.message()
            ),
        };
        if self.rebuilt {
            line.push_str("; back on ");
            line.push_str(harness_name(&self.from));
            line.push_str(" with its history rebuilt");
        } else if self.resumed && self.outcome == TransitionOutcome::Applied {
            line.push_str("; resumed its earlier conversation");
        }
        if !self.impacted.is_empty() {
            // Kinds and counts only: a description can hold a command line
            // with credentials the scrubber does not catch.
            line.push_str("; stopped background work: ");
            let mut kinds: Vec<(&str, usize)> = Vec::new();
            for task in &self.impacted {
                match kinds.iter_mut().find(|(k, _)| *k == task.kind.as_str()) {
                    Some((_, n)) => *n += 1,
                    None => kinds.push((task.kind.as_str(), 1)),
                }
            }
            let parts: Vec<String> = kinds.iter().map(|(k, n)| format!("{n} {k}")).collect();
            line.push_str(&parts.join(", "));
        }
        line
    }
}

/// Where one block of a turn's input came from. Set by the daemon on every
/// send path, never by a client (`TurnInput::origins` is not on the wire),
/// and kept in the send record a handoff replays ([`SentInput`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputOrigin {
    /// The person's own words (a send, a steer, a send they scheduled).
    Person,
    /// The task or follow-up the delegating session gave a delegate.
    Requester,
    /// The answers to an agent's async questions.
    Answer,
    /// A delegate's completion report.
    Report,
    /// A message from another session (peer mail).
    Mail,
    /// Text fleet wrote (the approved-plan prompt, a restart continuation,
    /// a hook, an agent's send no caller tagged, the handoff context).
    Fleet,
}

impl InputOrigin {
    /// Whether a handoff replays this origin's text (otherwise a marker).
    #[must_use]
    pub const fn keeps_text(self) -> bool {
        matches!(self, Self::Person | Self::Requester)
    }
}

/// Heads the delegate reports that fleet puts in front of another input.
/// Stored transcripts hold both marks: after a new wording, find these, too.
pub const HELD_NOTICE_MARK: &str = "[delegate update]";
/// Starts the header of an agent message; the sender's id and `]` follow.
pub const MAIL_MARK: &str = "[message from agent session ";
/// The note fleet adds, as one last text block, to every input it sends a
/// session in Focus Mode. It never enters the send record.
pub const FOCUS_NOTE: &str = "<fleet-focus>Focus Mode is on: the person sees only fleet_send_focused_response. Use it for anything that needs their attention and for replies they asked for.</fleet-focus>";

/// Splits a user message into the text of the reports and agent messages that
/// fleet put in front of it, and the message itself. A person sends one text
/// block, so a marked block is fleet's only when another text follows it:
/// files and the Focus Mode note do not count, they also follow a typed mark.
#[must_use]
pub fn split_held(mut content: &[ContentBlock]) -> (String, &[ContentBlock]) {
    let mut held = String::new();
    while let [ContentBlock::Text { text }, rest @ ..] = content
        && rest
            .iter()
            .any(|b| matches!(b, ContentBlock::Text { text } if text != FOCUS_NOTE))
        && (text.starts_with(HELD_NOTICE_MARK) || text.starts_with(MAIL_MARK))
    {
        held.push_str(text);
        content = rest;
    }
    (held, content)
}

/// `item` without the Focus Mode note, which is the last text of a user item
/// (Codex puts files after it) or the end of a steered report. A person's note
/// stays when it is alone or has a text after it. Their own text that looks
/// like such a report loses the note too: one block cannot tell the two apart.
#[must_use]
pub fn without_focus_note(mut item: Item) -> Item {
    if let ItemBody::Message {
        role: Role::User,
        content,
    } = &mut item.body
    {
        if let [ContentBlock::Text { text }] = content.as_mut_slice() {
            let report = text.strip_suffix(FOCUS_NOTE).unwrap_or_default();
            if report.starts_with(HELD_NOTICE_MARK) && report.ends_with("\n\n") {
                text.truncate(report.len() - 2);
            }
        } else if let Some((at, ContentBlock::Text { text })) =
            (content.iter().enumerate()).rfind(|(_, b)| matches!(b, ContentBlock::Text { .. }))
            && text == FOCUS_NOTE
        {
            content.remove(at);
        }
    }
    item
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldSettings {
    pub mode: Option<CompactString>,
    pub withdrawal: Option<bool>,
    pub model: Option<CompactString>,
    pub effort: Option<CompactString>,
}

/// What the daemon keeps with a turn's input while it sends it
/// ([`TurnInput::meta`](crate::event::TurnInput::meta)): one origin per block
/// (none, or one for each block in order), and the id the harness gives its
/// own user item for this input (its echo), so fleet's send record names
/// exactly that item. Behind one pointer, so an input that carries none stays
/// small in the wire types that hold it. Never on the wire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputMeta(Option<Box<MetaFields>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Authorship {
    Generated,
    Caller(usize),
    FilePrompt,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct MetaFields {
    origins: Vec<InputOrigin>,
    echo: Option<ItemId>,
    copies: Vec<crate::attachment::paths::PreparedAttachment>,
    authorship: Vec<Authorship>,
    source: Option<crate::source::SentSource>,
    held_settings: Option<HeldSettings>,
    stored_only: bool,
    writer: Option<(crate::SessionId, String)>,
    quote: String,
}

impl InputMeta {
    /// What a notice of its loss quotes: the first words of the sender's own text, or nothing.
    pub fn quote(&self) -> &str {
        self.0.as_deref().map_or("", |fields| &fields.quote)
    }

    pub fn set_quote(&mut self, words: &str) {
        words.clone_into(&mut self.fields().quote);
    }

    /// The session that wrote a scheduled message, and the name of that message.
    pub fn writer(&mut self) -> &mut Option<(crate::SessionId, String)> {
        &mut self.fields().writer
    }

    #[must_use]
    pub fn held_settings(&self) -> Option<&HeldSettings> {
        self.0.as_deref()?.held_settings.as_ref()
    }

    pub fn set_held_settings(&mut self, settings: HeldSettings) {
        self.fields().held_settings = Some(settings);
    }

    /// Whether the sender may attach only copies stored for the receiver.
    pub fn stored_only(&mut self) -> &mut bool {
        &mut self.fields().stored_only
    }

    /// Whether the sender is limited to copies stored for the receiver.
    #[must_use]
    pub fn is_stored_only(&self) -> bool {
        self.0.as_deref().is_some_and(|f| f.stored_only)
    }

    /// Keeps the daemon's descriptor for delivery; never serialized with a turn.
    pub fn add_copy(&mut self, copy: crate::attachment::paths::PreparedAttachment) {
        self.fields().copies.push(copy);
    }

    /// Finds a prepared copy for this recipient and this content block.
    #[must_use]
    pub fn stored_copy(
        &self,
        session: crate::SessionId,
        path: &std::path::Path,
    ) -> Option<&crate::attachment::paths::PreparedAttachment> {
        self.0
            .as_ref()?
            .copies
            .iter()
            .find(|copy| copy.matches(session, path))
    }

    fn authorship(&self, index: usize) -> Authorship {
        self.0
            .as_ref()
            .and_then(|fields| fields.authorship.get(index))
            .copied()
            .unwrap_or(Authorship::Caller(0))
    }

    pub fn prepend_file_prompt(&mut self) {
        self.fields().authorship.insert(0, Authorship::FilePrompt);
    }

    /// Whether a text block is input to the local reference check.
    #[must_use]
    pub fn checks_text_references(&self, index: usize) -> bool {
        matches!(self.authorship(index), Authorship::Caller(_))
    }

    /// Byte offset of the caller's text, or `None` for a block written entirely by Fleet.
    #[must_use]
    pub fn authored_start(&self, index: usize) -> Option<usize> {
        match self.authorship(index) {
            Authorship::Generated => None,
            Authorship::Caller(start) => Some(start),
            Authorship::FilePrompt => Some(0),
        }
    }

    /// Adds the byte boundaries for prepended blocks in their delivery order.
    pub fn prepend_authorship(&mut self, starts: impl Iterator<Item = Option<usize>>) {
        let blocks = starts.map(|start| start.map_or(Authorship::Generated, Authorship::Caller));
        self.fields().authorship.splice(0..0, blocks);
    }

    pub fn prepend_generated(&mut self, count: usize) {
        if count != 0 {
            self.prepend_authorship(std::iter::repeat_n(None, count));
        }
    }

    /// Nothing set.
    pub const NONE: Self = Self(None);

    fn fields(&mut self) -> &mut MetaFields {
        self.0.get_or_insert_with(Box::default)
    }

    /// The origins, in block order (empty when not set).
    #[must_use]
    pub fn origins(&self) -> &[InputOrigin] {
        self.0.as_deref().map_or(&[], |m| m.origins.as_slice())
    }

    /// Replaces the origins.
    pub fn set_origins(&mut self, origins: Vec<InputOrigin>) {
        self.fields().origins = origins;
    }

    /// Removes the origin of block `index`, when there is one.
    pub fn remove_origin(&mut self, index: usize) {
        if let Some(fields) = self.0.as_mut()
            && index < fields.authorship.len()
        {
            fields.authorship.remove(index);
        }
        if let Some(fields) = self.0.as_mut()
            && index < fields.origins.len()
        {
            fields.origins.remove(index);
        }
    }

    /// The id the harness's user item for this input takes.
    #[must_use]
    pub fn echo(&self) -> Option<ItemId> {
        self.0.as_deref().and_then(|m| m.echo)
    }

    /// Sets the id the harness's user item for this input takes.
    pub fn set_echo(&mut self, echo: ItemId) {
        self.fields().echo = Some(echo);
    }

    /// Who sent the input, as the daemon verified it (`None` when no send
    /// path set one: the send record then takes it from the provenance).
    #[must_use]
    pub fn source(&self) -> Option<&crate::source::SentSource> {
        self.0.as_deref().and_then(|m| m.source.as_ref())
    }

    /// Sets who sent the input.
    pub fn set_source(&mut self, source: crate::source::SentSource) {
        self.fields().source = Some(source);
    }
}

/// What kind of block a [`SentPart`] was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SentKind {
    /// Text.
    Text,
    /// An inline image.
    Image,
    /// An attached file.
    Attachment,
    /// A resource that is not an attached file.
    Resource,
}

/// One block of a [`SentInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentPart {
    /// Where it came from.
    pub origin: InputOrigin,
    /// What it was.
    pub kind: SentKind,
    /// The text of a text block whose origin [`InputOrigin::keeps_text`],
    /// clipped to [`MAX_SENT_TEXT`] bytes; `None` for every other block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// Longest text a [`SentPart`] keeps, in bytes (a handoff clips a message
/// to this size anyway).
pub const MAX_SENT_TEXT: usize = 16 * 1024;

/// Fleet's own record of one input a harness accepted (a turn start or a
/// steer): what a handoff replays for the user side of the conversation,
/// instead of the user items a harness wrote or echoed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentInput {
    /// The turn the input started or steered.
    pub turn: crate::ids::TurnId,
    /// The harness's own user item for this input (its echo): a handoff
    /// leaves exactly that item out, since this record speaks for it.
    pub echo: ItemId,
    /// The blocks, in order.
    pub parts: Vec<SentPart>,
    /// Who sent it, as the daemon verified it. Absent on records from before
    /// fleet kept it (their first block's [`InputOrigin`] is the best guess).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::source::SentSource>,
}

impl SentInput {
    /// The record of an input for `turn` whose echo is `echo`, with one
    /// origin per block (`origins[i]` for block `i`).
    #[must_use]
    pub fn of(
        turn: crate::ids::TurnId,
        echo: ItemId,
        content: &[crate::event::ContentBlock],
        origins: &[InputOrigin],
    ) -> Self {
        use crate::event::ContentBlock;
        let parts = crate::session_credential::clean_blocks(content)
            .iter()
            .zip(origins)
            .map(|(block, &origin)| {
                let (kind, text) = match block {
                    ContentBlock::Text { text } => (
                        SentKind::Text,
                        origin.keeps_text().then(|| clipped(text, MAX_SENT_TEXT)),
                    ),
                    ContentBlock::Image { .. } => (SentKind::Image, None),
                    ContentBlock::Resource {
                        attachment: Some(_),
                        ..
                    } => (SentKind::Attachment, None),
                    ContentBlock::Resource { .. } => (SentKind::Resource, None),
                };
                SentPart { origin, kind, text }
            })
            .collect();
        Self {
            turn,
            echo,
            parts,
            source: None,
        }
    }
}

/// `text` cut to at most `max` bytes on a character boundary.
fn clipped(text: &str, max: usize) -> String {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::BackgroundKind;

    #[test]
    fn a_typed_mark_before_the_focus_note_stays_the_persons() {
        for mark in [HELD_NOTICE_MARK, MAIL_MARK] {
            let blocks = [mark, FOCUS_NOTE].map(|text| ContentBlock::Text { text: text.into() });
            assert_eq!(split_held(&blocks), (String::new(), &blocks[..]));
        }
    }

    #[test]
    fn only_fleets_own_focus_note_leaves_a_user_item() {
        let text = |t: &str| ContentBlock::Text { text: t.into() };
        let (hi, note) = (text("hi"), text(FOCUS_NOTE));
        let file = ContentBlock::resource("file:///a.txt");
        let report = format!("{HELD_NOTICE_MARK}\ndone");
        let noted = |t: &str| text(&format!("{t}\n\n{FOCUS_NOTE}"));
        let quoted = vec![hi.clone(), note.clone(), hi.clone()];
        let one_break = text(&format!("{report}\n{FOCUS_NOTE}"));
        for (content, want) in [
            (quoted.clone(), quoted),
            (vec![one_break.clone()], vec![one_break]),
            (vec![hi.clone(), note.clone(), file.clone()], vec![hi, file]),
            (vec![note.clone(), note.clone()], vec![note.clone()]),
            (vec![note.clone()], vec![note]),
            (vec![noted("why?")], vec![noted("why?")]),
            (vec![noted(&report)], vec![text(&report)]),
        ] {
            let mut item = Item::session_created(crate::SessionId::new(), Timestamp(0));
            let role = Role::User;
            item.body = ItemBody::Message { role, content };
            let content = want;
            let want = ItemBody::Message { role, content };
            assert_eq!(without_focus_note(item).body, want);
        }
    }

    /// Consent is by token alone: two tasks with the same harness id and the
    /// same start time are told apart by the token the daemon gave each.
    #[test]
    fn consent_follows_the_token_not_the_id_or_the_time() {
        let mut shown = BackgroundTask::new("bg-1", BackgroundKind::Shell, "build");
        shown.token = Some(ItemId::new());
        let mut replaced = shown.clone();
        replaced.token = Some(ItemId::new());
        let pending = PendingHandoff {
            id: ItemId::new(),
            harness: HarnessRef::new(HarnessKind::Claude),
            model: None,
            reasoning_effort: None,
            force: true,
            covers: vec![shown.token.unwrap()],
            requested_at: Timestamp(0),
        };
        assert!(pending.covers_task(&shown));
        assert_eq!(
            (replaced.id.as_str(), replaced.started_at),
            (shown.id.as_str(), shown.started_at)
        );
        assert!(
            !pending.covers_task(&replaced),
            "same id and time, another token"
        );
        let mut untokened = shown.clone();
        untokened.token = None;
        assert!(!pending.covers_task(&untokened));
        assert!(
            !PendingHandoff {
                force: false,
                ..pending
            }
            .covers_task(&shown)
        );
    }

    #[test]
    fn is_stored_only_does_not_allocate_and_tracks_flag() {
        let mut meta = InputMeta::default();
        assert!(!meta.is_stored_only() && meta.0.is_none());
        *meta.stored_only() = true;
        assert!(meta.is_stored_only());
    }
}
