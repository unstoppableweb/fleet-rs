//! The [`HarnessSession`] handle for one `claude` process.
//!
//! Every method honours the SPI contract: it reserves a slot in the engine's
//! command queue (cancel-safe: dropping the future before the slot is used
//! leaves nothing behind), hands the command over synchronously, and returns
//! within [`HANDLE_CALL_BUDGET`]. Outcomes that take a protocol round trip
//! (`set_permission_mode`, `set_model`, `close`) are reported through the
//! event sink instead of being awaited here.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::event::{ContentBlock, Decision, TurnInput};
use fleet_core::model::{NativeRef, PermissionMode};
use fleet_core::{RequestId, TurnId};
use fleet_harness::attachments::{self, InlineImage};
use fleet_harness::{
    AuthorityEpoch, CloseMode, HANDLE_CALL_BUDGET, HarnessError, HarnessSession, McpServerSpec,
    PluginSet,
};
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use uuid::Uuid;

use crate::engine::{Cmd, Link};
use crate::wire::{ImageSource, OutBlock, UserContent, UserLine, UserMessage, to_line};

/// How much longer than the stop ladder a close may take before the watchdog
/// kills the process outright.
const CLOSE_PATIENCE: Duration = Duration::from_secs(20);
/// What a method may spend, kept under the daemon's budget so that the
/// adapter reports the timeout itself.
const CALL_BUDGET: Duration = Duration::from_millis(4_500);
const _: () = assert!(CALL_BUDGET.as_millis() < HANDLE_CALL_BUDGET.as_millis());

/// A live `claude` session. Cheap handle; all work happens in the engine's
/// tasks.
pub struct ClaudeSession {
    link: Link,
    shutdown_budget: Duration,
    /// What the process has loaded: the `--plugin-dir` paths it was launched
    /// with (plus any added since) and the plugin MCP servers of the launch.
    plugins: Mutex<LoadedPlugins>,
}

/// The plugin state of a running `claude` process.
#[derive(Debug, Default)]
pub(crate) struct LoadedPlugins {
    /// Plugin directories the process knows for its entire lifetime.
    pub(crate) dirs: BTreeSet<PathBuf>,
    /// Plugin MCP servers passed with `--mcp-config` at launch (they cannot
    /// change in place).
    pub(crate) mcp: Vec<McpServerSpec>,
}

impl ClaudeSession {
    pub(crate) fn new(link: Link, shutdown_budget: Duration, plugins: LoadedPlugins) -> Self {
        Self {
            link,
            shutdown_budget,
            plugins: Mutex::new(plugins),
        }
    }

    /// The engine link, for engine tests.
    #[cfg(test)]
    pub(crate) fn link(&self) -> &Link {
        &self.link
    }

    #[cfg(test)]
    pub(crate) fn replace_test_mailbox(&mut self, sender: mpsc::Sender<Cmd>) -> mpsc::Sender<Cmd> {
        std::mem::replace(&mut self.link.cmd_tx, sender)
    }

    /// The loaded-plugin bookkeeping, for engine tests.
    #[cfg(test)]
    pub(crate) fn plugins_for_test(&self) -> parking_lot::MutexGuard<'_, LoadedPlugins> {
        self.plugins.lock()
    }

    /// Waits (bounded) until the engine has finished after a close.
    pub(crate) async fn wait_closed(&self) {
        let patience = self.shutdown_budget + CLOSE_PATIENCE;
        let _ = tokio::time::timeout(patience, self.link.wait_finished()).await;
    }

    #[cfg(windows)]
    pub(crate) async fn abort_and_wait(self) {
        self.link.abort_and_wait().await;
    }

    fn ensure_open(&self) -> Result<(), HarnessError> {
        if self.link.shared.closed.load(Ordering::Acquire) {
            Err(HarnessError::Closed)
        } else {
            Ok(())
        }
    }

    /// Reserves a command slot. Nothing is taken from the session's state
    /// until the permit is used, so dropping the future here is harmless.
    async fn reserve(
        &self,
        what: &'static str,
        deadline: Instant,
    ) -> Result<mpsc::Permit<'_, Cmd>, HarnessError> {
        self.ensure_open()?;
        match tokio::time::timeout_at(deadline, self.link.cmd_tx.reserve()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(HarnessError::Closed),
            Err(_) => Err(HarnessError::Timeout(what)),
        }
    }

    /// Starts a turn with `input` as its user message, checked under `epoch`
    /// where the engine accepts it; `compact` marks a requested compaction
    /// for the engine.
    async fn begin_turn(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        compact: bool,
    ) -> Result<(), HarnessError> {
        let deadline = Instant::now() + CALL_BUDGET;
        self.ensure_open().map_err(HarnessError::not_dispatched)?;
        let (parts, dropped_images) = self.message_parts(&input);
        let attached = read_attached(self.link.shared.session, &input).await?;
        if parts.is_empty() && attached.is_empty() {
            return Err(HarnessError::Protocol(
                "turn input has no text content".to_owned(),
            ));
        }
        // An input the daemon gave an echo id goes under that id's UUID (the
        // CLI takes a plain UUID, as for a steer), so a `result` listing it
        // proves it was consumed.
        let uuid = input.meta.echo().map(|echo| echo.as_uuid().to_string());
        let composed = self.check_composition(&parts, &attached, compact).await?;
        let line = encode_user_line(&parts, &attached, uuid.as_deref(), composed);
        // Fast refusal only: the engine decides, atomically with starting the
        // turn, so two racing callers cannot both win.
        if self.link.shared.turn.lock().current.is_some() {
            return Err(HarnessError::Busy);
        }
        let permit = self
            .reserve("start_turn", deadline)
            .await
            .map_err(HarnessError::not_dispatched)?;
        let (reply, mut accepted) = oneshot::channel();
        // The engine checks `epoch` where it accepts the turn:
        // attachments were read and queue room waited for above.
        permit.send(Cmd::StartTurn {
            turn,
            input,
            line,
            dropped_images,
            epoch,
            compact,
            reply,
        });
        // The engine answers as soon as it has decided, before it emits
        // anything. If this future is dropped (or times out) while waiting,
        // the closed reply tells the engine not to start the turn.
        let answer = if let Ok(answer) = tokio::time::timeout_at(deadline, &mut accepted).await {
            answer.unwrap_or(Err(HarnessError::Closed))
        } else {
            #[cfg(test)]
            if let Some(gate) = self.link.shared.late_start.get() {
                gate.wait().await;
                gate.wait().await;
            }
            // From here the engine cannot take the turn. One that it took before is sent.
            accepted.close();
            accepted
                .try_recv()
                .unwrap_or(Err(HarnessError::Timeout("start_turn")))
        };
        // The engine queues the line only after it answered `Ok`.
        answer.map_err(|error| match error {
            HarnessError::Closed | HarnessError::Timeout(_) => error.not_dispatched(),
            error => error,
        })
    }

    fn message_parts<'input>(&self, input: &'input TurnInput) -> (Vec<Cow<'input, str>>, usize) {
        let supported = *self.link.shared.supports_composed.lock() == Some(true);
        collect_parts(input, |text, user_authored, resource| {
            if resource || user_authored || supported {
                render_part(text, resource)
            } else {
                neutralize_generated(text)
            }
        })
    }

    async fn check_composition(
        &self,
        parts: &[Cow<'_, str>],
        attached: &Attached,
        compact: bool,
    ) -> Result<bool, HarnessError> {
        let composed = needs_composition(parts, attached);
        if composed {
            self.confirm_file_mention_support().await?;
            if compact {
                return Err(HarnessError::Protocol(
                    "compaction instructions cannot contain @ mentions; remove the @ or rephrase"
                        .into(),
                )
                .not_dispatched());
            }
        }
        Ok(composed)
    }
}

impl fmt::Debug for ClaudeSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = &self.link.shared;
        f.debug_struct("ClaudeSession")
            .field("session", &shared.session)
            .field("native", &shared.native.lock().id)
            .field("turn", &shared.turn.lock().current)
            .field("closed", &shared.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl HarnessSession for ClaudeSession {
    async fn confirm_file_mention_support(&self) -> Result<(), HarnessError> {
        if *self.link.shared.supports_composed.lock() == Some(true) {
            Ok(())
        } else {
            Err(HarnessError::Protocol("this Claude CLI does not support safe file mentions; update Claude Code to 2.1.248 or later, or remove the @mention".into()).not_dispatched())
        }
    }

    fn native_ref(&self) -> NativeRef {
        self.link.shared.native.lock().clone()
    }

    fn resolved_model(&self, model: Option<&str>) -> Option<CompactString> {
        let name = model.unwrap_or("default");
        // `[1m]` picks a context size; usage reports leave it out.
        let base = name.trim_end_matches("[1m]");
        let models = self.link.shared.resolved.lock();
        let full = models.get(name).or_else(|| models.get(base));
        let full = full.map_or(base, String::as_str);
        Some(full.trim_end_matches("[1m]").into())
    }

    fn history_turn_closed(&self, turn: TurnId) -> bool {
        *self.link.shared.history_closed_turn.lock() == Some(turn)
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        self.link
            .shared
            .history_fork_point
            .lock()
            .as_ref()
            .filter(|(ended, _)| *ended == turn)
            .map(|(_, point)| point.clone())
    }

    async fn wait_history_process_exit(&self) -> bool {
        self.link
            .shared
            .history_process_exited
            .load(Ordering::Acquire)
            || self.link.proc.wait_for_reap().await
    }

    fn os_pid(&self) -> Option<u32> {
        self.link.proc.pid()
    }

    async fn start_turn(&self, turn: TurnId, input: TurnInput) -> Result<(), HarnessError> {
        match self.start_turn_checked(turn, input, None).await {
            Err(HarnessError::NotDispatched(cause)) => Err(*cause),
            result => result,
        }
    }

    async fn start_turn_checked(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        self.begin_turn(turn, input, epoch, false).await
    }

    /// `/compact [instructions]` as the turn's user message: the CLI's own
    /// slash command, sent without native file mentions. The CLI summarizes the conversation in place (same
    /// session id) and reports `compact_boundary`; see the engine's
    /// `on_compact_result` for how the turn ends.
    async fn compact(
        &self,
        turn: TurnId,
        instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        let command = fleet_harness::compaction::claude_command(instructions.as_deref());
        self.begin_turn(turn, TurnInput::text(command), None, true)
            .await
    }

    /// [`ClaudeSession::compact`], with `epoch` checked where the engine
    /// accepts the turn, as a start's is.
    async fn compact_checked(
        &self,
        turn: TurnId,
        instructions: Option<String>,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        self.begin_turn(
            turn,
            TurnInput::text(
                instructions.map_or_else(|| "/compact".into(), |text| format!("/compact {text}")),
            ),
            epoch,
            true,
        )
        .await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.steer_checked(input, None).await
    }

    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let deadline = Instant::now() + CALL_BUDGET;
        self.ensure_open().map_err(HarnessError::not_dispatched)?;
        let (parts, dropped_images) = self.message_parts(&input);
        let attached = read_attached(self.link.shared.session, &input).await?;
        if parts.is_empty() && attached.is_empty() {
            return Err(
                HarnessError::Protocol("steering input has no text content".to_owned())
                    .not_dispatched(),
            );
        }
        // Fast refusal only: the engine decides against its own state.
        if self.link.shared.turn.lock().current.is_none() {
            return Err(
                HarnessError::Protocol("no running turn to steer".to_owned()).not_dispatched(),
            );
        }
        let uuid = Uuid::now_v7().to_string();
        let composed = self.check_composition(&parts, &attached, false).await?;
        let line = encode_user_line(&parts, &attached, Some(&uuid), composed);
        let permit = self
            .reserve("steer", deadline)
            .await
            .map_err(HarnessError::not_dispatched)?;
        let (reply, mut accepted) = oneshot::channel();
        permit.send(Cmd::Steer {
            input,
            line,
            uuid,
            dropped_images,
            epoch,
            reply,
        });
        // As for `start_turn`: a closed reply tells the engine not to send
        // the message when this future is dropped or times out.
        if let Ok(answer) = tokio::time::timeout_at(deadline, &mut accepted).await {
            return answer.unwrap_or_else(|_| Err(HarnessError::Closed.not_dispatched()));
        }
        accepted.close();
        accepted
            .try_recv()
            .unwrap_or_else(|_| Err(HarnessError::Timeout("steer").not_dispatched()))
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        let permit = self
            .reserve("interrupt", Instant::now() + CALL_BUDGET)
            .await?;
        // From here on a late "allow" is refused; the engine then withdraws
        // the approvals and asks the CLI to stop. No await between the two.
        self.link.shared.revoke_approvals();
        {
            let mut turn = self.link.shared.turn.lock();
            if turn.current.is_some() {
                turn.interrupting = true;
            }
        }
        permit.send(Cmd::Interrupt);
        Ok(())
    }

    async fn respond(&self, request: RequestId, decision: Decision) -> Result<(), HarnessError> {
        self.respond_checked(request, decision, None).await
    }

    async fn respond_checked(
        &self,
        request: RequestId,
        decision: Decision,
        epoch: Option<AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        let permit = self
            .reserve("respond", Instant::now() + CALL_BUDGET)
            .await?;
        // No `.await` from here to the hand-over: the epoch holds at commit.
        AuthorityEpoch::check(epoch.as_ref())?;
        // Resolve against what this adapter offered for the request and act
        // on *that* option's effect: the one inside `decision` is untrusted.
        // Validation, marking the request answered and the hand-over to the
        // engine are one synchronous step.
        let decision = {
            let mut approvals = self.link.shared.approvals.lock();
            let pending = approvals
                .get_mut(&request)
                .filter(|p| !p.decided)
                .ok_or(HarnessError::UnknownRequest(request))?;
            let decision = pending.resolve(decision)?;
            pending.decided = true;
            decision
        };
        permit.send(Cmd::Respond { request, decision });
        Ok(())
    }

    async fn set_permission_mode(&self, mode: PermissionMode) -> Result<(), HarnessError> {
        if mode == PermissionMode::FullAccess && !self.link.shared.allow_full_access {
            // Bypass mode is only honoured for processes launched with
            // `--allow-dangerously-skip-permissions`, and fleet passes that
            // only to sessions created in full access.
            return Err(HarnessError::Unsupported(
                "full access can only be chosen when the session is created",
            ));
        }
        let permit = self
            .reserve("set_permission_mode", Instant::now() + CALL_BUDGET)
            .await?;
        permit.send(Cmd::SetMode { mode });
        Ok(())
    }

    async fn set_model(&self, model: CompactString) -> Result<(), HarnessError> {
        let permit = self
            .reserve("set_model", Instant::now() + CALL_BUDGET)
            .await?;
        permit.send(Cmd::SetModel {
            model: model.into(),
        });
        Ok(())
    }

    /// Changes the reasoning effort for the next turn with
    /// `apply_flag_settings {effortLevel}` (verified live against Claude Code
    /// 2.1.316: acknowledged without a model call, `null` resets). A level
    /// `--effort` would refuse is refused here too.
    async fn set_reasoning_effort(
        &self,
        effort: Option<CompactString>,
    ) -> Result<(), HarnessError> {
        if let Some(level) = &effort
            && !crate::catalog::EFFORT_LEVELS.contains(&level.as_str())
        {
            return Err(HarnessError::Protocol(format!(
                "claude accepts the reasoning efforts {:?}, not {level:?}",
                crate::catalog::EFFORT_LEVELS
            )));
        }
        let permit = self
            .reserve("set_reasoning_effort", Instant::now() + CALL_BUDGET)
            .await?;
        permit.send(Cmd::SetEffort {
            effort: effort.map(Into::into),
        });
        Ok(())
    }

    /// `reload_plugins` reads every `--plugin-dir` before replying. The daemon
    /// keeps launch paths stable and supplies immutable paths for additions.
    /// Replacing or removing a loaded directory requires a fresh process.
    /// A changed MCP server set cannot be applied this way (they were passed
    /// at launch): the daemon then restarts the session instead.
    async fn apply_plugins(&self, set: PluginSet) -> Result<(), HarnessError> {
        let add: Vec<String> = {
            let loaded = self.plugins.lock();
            if loaded.mcp != set.mcp_servers {
                return Err(HarnessError::Unsupported(
                    "plugin MCP servers cannot change without restarting claude",
                ));
            }
            set.roots
                .iter()
                .filter(|root| !loaded.dirs.contains(*root))
                .map(|root| root.to_string_lossy().into_owned())
                .collect()
        };
        let deadline = Instant::now() + CALL_BUDGET;
        let permit = self.reserve("apply_plugins", deadline).await?;
        let (reply, answer) = oneshot::channel();
        permit.send(Cmd::ReloadPlugins {
            add: add.clone(),
            reply,
        });
        match tokio::time::timeout_at(deadline, answer).await {
            Ok(Ok(Ok(_errors))) => {
                self.plugins
                    .lock()
                    .dirs
                    .extend(add.into_iter().map(PathBuf::from));
                Ok(())
            }
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(_)) => Err(HarnessError::Closed),
            Err(_) => Err(HarnessError::Timeout("reload_plugins")),
        }
    }

    fn parkable(&self) -> bool {
        self.link.shared.parkable()
    }

    fn compaction_unresolved(&self) -> bool {
        self.link.shared.compaction.lock().unresolved()
    }

    fn needs_fresh_process(&self) -> bool {
        self.link
            .shared
            .tail_pending
            .load(std::sync::atomic::Ordering::Acquire)
    }

    async fn close(&self, mode: CloseMode) -> Result<NativeRef, HarnessError> {
        // The process exits and the conversation stays resumable from its
        // transcript for both modes; there is nothing to release for `Park`
        // beyond the process itself. The exit is reported as `Exited`.
        match tokio::time::timeout(CALL_BUDGET, self.link.cmd_tx.reserve()).await {
            Ok(Ok(permit)) => permit.send(Cmd::Close(mode)),
            // The engine is already gone: closing twice is harmless.
            Ok(Err(_)) => return Ok(self.native_ref()),
            // The engine is wedged (for example the daemon stopped draining
            // events): do not wait for it.
            Err(_) => self.link.proc.kill(),
        }
        self.link.watch_close(self.shutdown_budget + CLOSE_PATIENCE);
        Ok(self.native_ref())
    }
}

/// Text parts of a turn input and the number of image blocks that cannot be
/// forwarded. File resources become `@path` references the CLI expands;
/// attached files are not parts (see [`read_attached`]).
fn collect_parts<'input, Part>(
    input: &'input TurnInput,
    render: impl Fn(&'input str, bool, bool) -> Part,
) -> (Vec<Part>, usize) {
    let mut parts = Vec::with_capacity(input.content.len());
    let mut dropped = 0;
    for (index, block) in input.content.iter().enumerate() {
        match block {
            ContentBlock::Text { text } if !text.is_empty() => {
                let start = input.meta.authored_start(index).unwrap_or(text.len());
                if start != 0 {
                    parts.push(render(&text[..start], false, false));
                }
                if start < text.len() {
                    parts.push(render(&text[start..], true, false));
                }
            }
            ContentBlock::Text { .. }
            | ContentBlock::Resource {
                attachment: Some(_),
                ..
            } => {}
            ContentBlock::Resource {
                uri,
                attachment: None,
            } => parts.push(render(uri, true, true)),
            // Image bytes live in the daemon's blob store, which adapters
            // cannot read through the SPI.
            ContentBlock::Image { .. } => dropped += 1,
        }
    }
    (parts, dropped)
}

fn render_part(text: &str, check_reference: bool) -> Cow<'_, str> {
    #[cfg(windows)]
    let parsed = check_reference
        .then(|| fleet_core::file_uri::parse_local_file_uri(text))
        .flatten()
        .filter(|path| !path.starts_with(r"\\"));
    #[cfg(not(windows))]
    let parsed = check_reference
        .then(|| fleet_core::attachment::paths::literal_reference(text))
        .flatten();
    if let Some(path) = parsed {
        Cow::Owned(format!("@{path}"))
    } else {
        Cow::Borrowed(text)
    }
}

fn neutralize_generated(text: &str) -> Cow<'_, str> {
    if !fleet_core::attachment::paths::requires_composed_text(text) {
        return Cow::Borrowed(text);
    }
    let mut result = String::with_capacity(text.len());
    let mut start = 0;
    for (at, _) in text.match_indices('@') {
        if text
            .as_bytes()
            .get(at + 1)
            .is_some_and(|next| !next.is_ascii_whitespace())
        {
            result.push_str(&text[start..at]);
            result.push('＠');
            start = at + 1;
        }
    }
    result.push_str(&text[start..]);
    Cow::Owned(result)
}

#[cfg(test)]
fn text_parts(input: &TurnInput) -> (Vec<&str>, usize) {
    collect_parts(input, |text, _, _| text)
}

/// What a turn's attached files add to the `user` line: images as image
/// blocks, everything else (and an image that cannot go inline) as a path in
/// the attachment block that leads the text.
#[derive(Debug, Default)]
struct Attached {
    preamble: Option<String>,
    images: Vec<InlineImage>,
}

impl Attached {
    const fn is_empty(&self) -> bool {
        self.preamble.is_none() && self.images.is_empty()
    }
}

/// Reads what `input` attaches (see [`Attached`]).
async fn read_attached(
    session: fleet_core::SessionId,
    input: &TurnInput,
) -> Result<Attached, HarnessError> {
    let mut by_path = Vec::new();
    let mut images = Vec::new();
    for (path, meta) in attachments::attached(input) {
        match attachments::read_inline_image(session, input, &path, meta, true).await? {
            Some(image) => images.push(image),
            None => by_path.push(path),
        }
    }
    Ok(Attached {
        preamble: attachments::preamble(by_path),
        images,
    })
}

/// The `user` message line for plain text parts; `uuid` tags a steering
/// message so the CLI's `result` can name it.
#[cfg(test)]
fn user_line(parts: &[&str], uuid: Option<&str>) -> Vec<u8> {
    user_line_with(parts, &Attached::default(), uuid)
}

/// The `user` message line: a plain string for one text part and nothing
/// attached, content blocks otherwise (images first, then the text, the
/// first part led by the attachment block). `file://` resources are
/// rewritten to `@path`.
#[cfg(test)]
fn user_line_with(parts: &[&str], attached: &Attached, uuid: Option<&str>) -> Vec<u8> {
    let parts: Vec<_> = parts.iter().map(|text| render_part(text, true)).collect();
    encode_user_line(&parts, attached, uuid, needs_composition(&parts, attached))
}

fn encode_user_line(
    parts: &[impl AsRef<str>],
    attached: &Attached,
    uuid: Option<&str>,
    composed: bool,
) -> Vec<u8> {
    let mut texts: Vec<Cow<'_, str>> = parts
        .iter()
        .map(|part| Cow::Borrowed(part.as_ref()))
        .collect();
    if let Some(block) = attached.preamble.as_deref() {
        match texts.first_mut() {
            Some(first) => *first = Cow::Owned(attachments::prefix_text(Some(block), first)),
            None => texts.push(Cow::Borrowed(block)),
        }
    }
    let content = if attached.images.is_empty() && texts.len() == 1 {
        UserContent::Text(texts.remove(0))
    } else {
        let images = attached.images.iter().map(|image| OutBlock::Image {
            source: ImageSource {
                ty: "base64",
                media_type: image.mime,
                data: Cow::Borrowed(&image.data),
            },
        });
        let texts = texts.into_iter().map(|text| OutBlock::Text { text });
        UserContent::Blocks(images.chain(texts).collect())
    };
    to_line(&UserLine {
        ty: "user",
        session_id: "",
        message: UserMessage {
            role: "user",
            content,
        },
        parent_tool_use_id: None,
        client_composed: composed.then_some(true),
        uuid,
    })
}

fn needs_composition(parts: &[impl AsRef<str>], attached: &Attached) -> bool {
    parts
        .iter()
        .map(AsRef::as_ref)
        .chain(attached.preamble.as_deref())
        .any(fleet_core::attachment::paths::requires_composed_text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn composition_preserves_text_and_disables_native_expansion_for_at_tokens() {
        for (text, composed) in [
            ("ordinary text", false),
            ("/compact", false),
            ("trailing @", false),
            ("between @ words", false),
            ("inspect @later", true),
            ("npm install @types/node", true),
            ("/compact ask @catalog:notes/daily", true),
            ("reply to person@example.invalid", true),
            ("/compact read @./notes", true),
        ] {
            let wire: Value = serde_json::from_slice(&user_line(&[text], None)).unwrap();
            assert_eq!(wire["message"]["content"], text);
            assert_eq!(
                wire.get("client_composed"),
                composed.then_some(&Value::Bool(true)),
                "{text}"
            );
        }
    }

    #[test]
    fn single_text_is_a_plain_string() {
        let input = TurnInput::text("Reply with just the word pong");
        let (parts, dropped) = text_parts(&input);
        assert_eq!(dropped, 0);
        let v: Value = serde_json::from_slice(&user_line(&parts, None)).unwrap();
        assert_eq!(
            v,
            json!({
                "type": "user",
                "session_id": "",
                "message": {"role": "user", "content": "Reply with just the word pong"},
                "parent_tool_use_id": null
            })
        );
    }

    #[test]
    fn a_steering_message_carries_its_client_uuid() {
        let input = TurnInput::text("and the tests");
        let (parts, _) = text_parts(&input);
        let v: Value = serde_json::from_slice(&user_line(
            &parts,
            Some("0198d8b2-7c1e-7a33-9a53-5b2a6f0c1d11"),
        ))
        .unwrap();
        assert_eq!(v["uuid"], "0198d8b2-7c1e-7a33-9a53-5b2a6f0c1d11");
        assert_eq!(v["message"]["content"], "and the tests");
        // And nothing that would reorder it: the CLI places it.
        assert!(v.get("priority").is_none());
    }

    #[test]
    fn mixed_content_becomes_blocks_and_images_are_counted() {
        #[cfg(windows)]
        let (uri, expected) = ("file:///C:/work/a.rs", r"@C:\work\a.rs");
        #[cfg(not(windows))]
        let (uri, expected) = ("file:///work/a.rs", "@/work/a.rs");
        let input = TurnInput::blocks(vec![
            ContentBlock::Text {
                text: "look".into(),
            },
            ContentBlock::resource(uri),
            ContentBlock::Image {
                mime: "image/png".into(),
                blob: "sha256:00".into(),
            },
        ]);
        let (parts, dropped) = text_parts(&input);
        assert_eq!(dropped, 1);
        let v: Value = serde_json::from_slice(&user_line(&parts, None)).unwrap();
        assert_eq!(
            v["message"]["content"],
            json!([
                {"type": "text", "text": "look"},
                {"type": "text", "text": expected}
            ])
        );
    }

    #[tokio::test]
    async fn foreign_attachment_is_not_prepared_for_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("synthetic-foreign.png");
        std::fs::write(&file, b"\x89PNG\r\n\x1a\nsynthetic").unwrap();
        let input = TurnInput::blocks(vec![ContentBlock::attached(
            file.to_str().unwrap(),
            fleet_core::attachment::Attachment {
                name: "synthetic-foreign.png".into(),
                kind: fleet_core::attachment::AttachmentKind::Image,
                mime: "image/png".into(),
                size: 17,
            },
        )]);
        assert!(
            read_attached(fleet_core::SessionId::new(), &input)
                .await
                .is_err()
        );
    }

    /// The exact `user` line for a message with an attached image and an
    /// attached file: the image as a base64 block first, then the text led by
    /// Canopy's attachment block naming the file's path.
    #[tokio::test]
    async fn attached_images_go_inline_and_files_as_paths() {
        use fleet_core::attachment::{Attachment, AttachmentKind};

        let dir = tempfile::tempdir().unwrap();
        let owner = fleet_core::SessionId::new();
        #[cfg(windows)]
        let home = std::path::PathBuf::from(fleet_core::win_fs::strip_verbatim(
            &dir.path().canonicalize().unwrap().to_string_lossy(),
        ));
        #[cfg(not(windows))]
        let home = dir.path().canonicalize().unwrap();
        let folder = home.join("attachments").join(owner.to_string());
        std::fs::create_dir_all(&folder).unwrap();
        let png = folder.join("shot.png");
        let bytes = [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 7, 7];
        std::fs::write(&png, bytes).unwrap();
        let pdf = folder.join("spec.pdf");
        std::fs::write(&pdf, b"%PDF-1.7").unwrap();
        let (png, pdf) = (png.to_str().unwrap(), pdf.to_str().unwrap());
        let mut input = TurnInput::blocks(vec![
            ContentBlock::Text {
                text: "what is wrong here?".into(),
            },
            ContentBlock::attached(
                png,
                Attachment {
                    name: "Shot 1.png".into(),
                    kind: AttachmentKind::Image,
                    mime: "image/png".into(),
                    size: 10,
                },
            ),
            ContentBlock::attached(
                pdf,
                Attachment {
                    name: "Spec.pdf".into(),
                    kind: AttachmentKind::File,
                    mime: "application/pdf".into(),
                    size: 8,
                },
            ),
        ]);
        for path in [png, pdf] {
            input.meta.add_copy(
                fleet_core::attachment::paths::PreparedAttachment::bind(
                    &home,
                    owner,
                    path.as_ref(),
                    std::fs::File::open(path).unwrap(),
                )
                .unwrap(),
            );
        }
        assert!(
            read_attached(fleet_core::SessionId::new(), &input)
                .await
                .is_err()
        );
        let (parts, dropped) = text_parts(&input);
        assert_eq!(parts, ["what is wrong here?"]);
        assert_eq!(dropped, 0);
        let attached = read_attached(owner, &input).await.unwrap();
        let v: Value = serde_json::from_slice(&user_line_with(&parts, &attached, None)).unwrap();
        assert_eq!(
            v,
            json!({
                "type": "user",
                "session_id": "",
                "message": {"role": "user", "content": [
                    {"type": "image", "source": {
                        "type": "base64",
                        "media_type": "image/png",
                        "data": "iVBORw0KGgoHBw=="
                    }},
                    {"type": "text", "text": format!(
                        "<system_instruction>Review these attachments before responding to the user message:\n\
                         {pdf}\n</system_instruction>\n\nwhat is wrong here?"
                    )}
                ]},
                "parent_tool_use_id": null
            })
        );

        // Attachments alone are a message too: the block is the whole text.
        let mut only = TurnInput::blocks(input.content[2..].to_vec());
        only.meta = input.meta.clone();
        let (parts, _) = text_parts(&only);
        let attached = read_attached(owner, &only).await.unwrap();
        assert!(parts.is_empty() && !attached.is_empty());
        std::fs::write(png, b"synthetic unsupported format").unwrap();
        let fallback = read_attached(owner, &input).await.unwrap();
        assert!(fallback.images.is_empty() && fallback.preamble.as_deref().unwrap().contains(png));
        std::fs::rename(png, folder.join("original")).unwrap();
        std::fs::write(png, bytes).unwrap();
        assert!(read_attached(owner, &input).await.is_err());
        let v: Value = serde_json::from_slice(&user_line_with(&parts, &attached, None)).unwrap();
        assert_eq!(
            v["message"]["content"],
            json!(format!(
                "<system_instruction>Review these attachments before responding to the user message:\n\
                 {pdf}\n</system_instruction>"
            ))
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_file_uri_resource_becomes_at_path() {
        let input = TurnInput::blocks(vec![
            ContentBlock::Text {
                text: "inspect".into(),
            },
            ContentBlock::resource("file:///C:/work/a.rs"),
            ContentBlock::resource("file:///C:/work/note%23appendix.md"),
            ContentBlock::resource("file:///C:/work/notes%2520here"),
        ]);
        let (parts, dropped) = text_parts(&input);
        assert_eq!(dropped, 0);
        let v: Value = serde_json::from_slice(&user_line(&parts, None)).unwrap();
        assert_eq!(v["client_composed"], json!(true));
        assert_eq!(
            v["message"]["content"],
            json!([
                {"type": "text", "text": "inspect"},
                {"type": "text", "text": r"@C:\work\a.rs"},
                {"type": "text", "text": r"@C:\work\note#appendix.md"},
                {"type": "text", "text": r"@C:\work\notes%20here"}
            ])
        );

        // Unverified backslash, UNC, Unix-root, traversal, and reserved forms stay plain text.
        for rejected in [
            r"file://C:\work\a.rs",
            "file://filesrv/share/b.rs",
            "file:////filesrv/share/b.rs",
            "file:///etc/passwd",
            "file:///C:/work/../other.rs",
            "file:///C:/CON",
        ] {
            let input = TurnInput::blocks(vec![ContentBlock::resource(rejected)]);
            let (parts, _) = text_parts(&input);
            let v: Value = serde_json::from_slice(&user_line(&parts, None)).unwrap();
            assert_eq!(v["message"]["content"], json!(rejected), "{rejected}");
            assert!(v.get("client_composed").is_none(), "{rejected}");
        }
    }
}
