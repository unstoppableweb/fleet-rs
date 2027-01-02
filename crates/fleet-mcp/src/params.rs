//! Tool argument types. Their doc comments become the JSON Schema
//! descriptions the calling model reads, so they are written for it.
//!
//! Ids are plain strings on the wire (`prj_…`, `wt_…`, `ses_…`, `req_…`) and
//! are parsed in [`crate::args`]; enums are mirrored here because the domain
//! types carry no JSON Schema.

use fleet_core::event::DecisionEffect;
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_protocol::{SessionStateKind, StopScope};
use schemars::JsonSchema;
use serde::Deserialize;

macro_rules! mirror_enum {
    ($(#[$meta:meta])* $name:ident => $target:ty { $($(#[$vmeta:meta])* $variant:ident),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
        #[serde(rename_all = "snake_case")]
        pub(crate) enum $name { $($(#[$vmeta])* $variant),+ }

        impl From<$name> for $target {
            fn from(value: $name) -> Self {
                match value { $($name::$variant => <$target>::$variant),+ }
            }
        }
    };
}

mirror_enum! {
    /// Harness family that drives a session.
    HarnessArg => HarnessKind {
        /// Claude Code.
        Claude,
        /// The Codex agent.
        Codex,
        /// Any Agent Client Protocol agent (name it in `agent`).
        Acp,
        /// Deterministic scripted harness for tests.
        Fake,
    }
}

mirror_enum! {
    /// How much autonomy the agent has.
    PermissionArg => PermissionMode {
        /// Every tool use not covered by a rule asks for approval.
        Ask,
        /// File edits inside the working directory are auto-approved.
        AcceptEdits,
        /// Read-only planning; no edits or commands.
        Plan,
        /// Everything is auto-approved. Use with care.
        FullAccess,
    }
}

mirror_enum! {
    /// Why the daemon interrupted a session.
    InterruptionCauseArg => fleet_core::model::InterruptionCause {
        /// The daemon shut down cleanly.
        Shutdown,
        /// The previous daemon exited unexpectedly.
        Crash,
        /// A usage or rate limit stopped the turn.
        UsageLimit,
    }
}

mirror_enum! {
    /// Codex inference speed, separate from reasoning effort.
    SpeedArg => fleet_core::SessionSpeed {
        /// Regular inference (the default).
        Normal,
        /// Priority inference.
        Fast,
        /// Only when the account's explicitly selected model advertises it.
        Ultrafast,
    }
}

mirror_enum! {
    /// Coarse session state.
    StateArg => SessionStateKind {
        /// Process is starting.
        Starting,
        /// Ready for input.
        Idle,
        /// A turn is running.
        Running,
        /// A turn is blocked on an approval.
        AwaitingApproval,
        /// Process released; resumable.
        Parked,
        /// Ended normally.
        Stopped,
        /// Ended abnormally.
        Failed,
    }
}

mirror_enum! {
    /// How far a stop or interrupt reaches in a delegation tree.
    ScopeArg => StopScope {
        /// Only the named session (default); its children keep running.
        Session,
        /// The session and every descendant.
        Tree,
    }
}

mirror_enum! {
    /// Meaning of an approval option.
    EffectArg => DecisionEffect {
        /// Allow this once.
        AllowOnce,
        /// Allow and remember for the session.
        AllowAlways,
        /// Deny this once.
        DenyOnce,
        /// Deny and remember for the session.
        DenyAlways,
    }
}

/// Arguments of `fleet_projects`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectsArgs {
    /// Page size (default 50, max 200).
    pub limit: Option<u32>,
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
}

/// Arguments of `fleet_project_add`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectAddArgs {
    /// Absolute path of a repository on the machine running fleet. Exactly
    /// one of `path` / `url`.
    pub path: Option<String>,
    /// Git URL to clone a mirror from (https, ssh or file). Exactly one of
    /// `path` / `url`.
    pub url: Option<String>,
    /// Display name (default: derived from the source).
    pub name: Option<String>,
    /// Default branch (default: detected).
    pub default_branch: Option<String>,
    /// Makes a retry safe: the daemon replays the first outcome for a repeated key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_worktrees`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreesArgs {
    /// Only worktrees of this project id (`prj_…`).
    pub project: Option<String>,
    /// Page size (default 50, max 200).
    pub limit: Option<u32>,
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
}

/// Arguments of `fleet_worktree_create`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeCreateArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
    /// Slug for the directory/branch: 1-64 chars of `[a-z0-9-]`, not starting
    /// or ending with `-`, and on Windows not a reserved DOS device name.
    /// Default: generated.
    pub slug: Option<String>,
    /// Ref to branch from (default: the project's default branch).
    pub base_ref: Option<String>,
    /// Branch name (default: derived from the slug).
    pub branch: Option<String>,
    /// Group id or label for the new worktree; a new label creates the group.
    pub group: Option<String>,
    /// Wait until the checkout is ready (default true).
    pub wait: Option<bool>,
    /// Seconds to wait when `wait` is true (default 60).
    pub timeout_s: Option<u64>,
    /// Makes a retry safe: the daemon replays the first outcome for a repeated key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_worktree_recycle`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeRecycleArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
    /// Clear the recyclable mark instead of setting it. Default false.
    pub undo: Option<bool>,
    /// Stop sessions; uncommitted work may be discarded as part of recycling/reuse.
    pub force: Option<bool>,
    /// Makes a retry safe: the daemon replays the first outcome for a repeated key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_worktree_reuse`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeReuseArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
    /// A recyclable worktree id (`wt_…`); absent selects the most recently recycled.
    pub worktree: Option<String>,
    /// Ref to create the new branch from (default: the project's default branch).
    pub base_ref: Option<String>,
    /// Branch name for the new task (default: generated).
    pub branch: Option<String>,
    /// Label for the new task's worktree.
    pub label: Option<String>,
    /// Create a fresh worktree if none is recyclable. Defaults true only when
    /// `worktree` is absent.
    pub create_if_none: Option<bool>,
    /// Stop sessions and permit taking a named worktree that is not recyclable;
    /// uncommitted work is discarded by the reset.
    pub force: Option<bool>,
    /// Makes a retry safe: the daemon replays the first outcome for a repeated key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_worktree_hints`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeHintsArgs {
    /// Only include worktrees of this project id (`prj_…`).
    pub project: Option<String>,
    /// Most entries to return (default 200, at most 2,000). Beyond it the
    /// answer says `truncated: true` and is not `complete`.
    pub limit: Option<u32>,
}

/// Arguments of `fleet_worktree_scan`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeScanArgs {
    /// Project id (`prj_…`). The project must have a local repository.
    pub project: String,
}

/// Arguments of `fleet_worktree_attach`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeAttachArgs {
    /// Project id (`prj_…`).
    pub project: String,
    /// Absolute paths of worktrees to track, as listed by
    /// `fleet_worktree_scan` (at most 512).
    #[serde(default)]
    pub paths: Vec<String>,
    /// Also track every worktree a fresh scan finds that is not tracked yet
    /// (checkouts git reports as missing are skipped). Default false.
    pub all: Option<bool>,
}

/// Arguments of `fleet_worktree_get_base`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGetBaseArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
}

/// Arguments of `fleet_worktree_set_base`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeSetBaseArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
    /// Existing ref to track. Supply this or clear=true; null alone never clears.
    pub base_branch: Option<String>,
    /// Remove the tracked override and use the project default. Not with `base_branch`.
    pub clear: Option<bool>,
}

/// Arguments of `fleet_worktree_label`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeLabelArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
    /// The label: shown as the worktree's title instead of its branch.
    /// Trimmed; at most 120 characters, no control characters. Give this or
    /// `clear`.
    pub label: Option<String>,
    /// Remove the label (the branch is the title again). Give this or
    /// `label`.
    pub clear: Option<bool>,
    /// Has no effect: a repeat sets the same label again.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_worktree_groups`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGroupsArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
}

/// Arguments of `fleet_worktree_group`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGroupArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
    /// Group id or label; an unknown label creates the group. Give this or
    /// `clear: true`, not both.
    pub group: Option<String>,
    /// Remove the worktree from its group. Give this as true or provide
    /// `group`; false alone does not request a change.
    pub clear: Option<bool>,
}

/// Arguments of `fleet_worktree_group_update`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGroupUpdateArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
    /// Group id or label. A new label creates a group unless `label` is also
    /// given, in which case this must identify an existing group.
    pub group: String,
    /// Rename an existing group.
    pub label: Option<String>,
    /// Color: `neutral` or `categorical_1` through `categorical_6`.
    pub color: Option<String>,
    /// Keep the group when its last worktree leaves.
    pub retain: Option<bool>,
}

/// Arguments of `fleet_worktree_group_remove`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGroupRemoveArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
    /// Group id or label.
    pub group: String,
    /// Ungroup its worktrees before deleting it. Required for a non-empty
    /// group.
    pub ungroup: Option<bool>,
}

/// Arguments of `fleet_worktree_group_move`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeGroupMoveArgs {
    /// Owning project id (`prj_…`).
    pub project: String,
    /// Existing group id or label to move.
    pub group: String,
    /// Move before this anchor: a worktree id, group id, group label, or worktree
    /// slug or label of the project (a name matching a group and a worktree is
    /// refused).
    /// Give exactly one of `before` / `after`.
    pub before: Option<String>,
    /// Move after this anchor: a worktree id, group id, group label, or worktree
    /// slug or label of the project (a name matching a group and a worktree is
    /// refused).
    /// Give exactly one of `before` / `after`.
    pub after: Option<String>,
}

/// Arguments of `fleet_worktree_remove`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorktreeRemoveArgs {
    /// Worktree id (`wt_…`).
    pub worktree: String,
    /// Remove even if it has uncommitted changes or live sessions. DESTRUCTIVE:
    /// uncommitted work is lost. Default false.
    /// Local submodule data requires `force=true` even after `git submodule deinit`.
    pub force: Option<bool>,
    /// Has no effect: a repeat finds the worktree gone and removes nothing else.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_sessions`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionsArgs {
    /// Only sessions of this project (`prj_…`).
    pub project: Option<String>,
    /// Only sessions in this worktree (`wt_…`).
    pub worktree: Option<String>,
    /// Only this harness family.
    pub harness: Option<HarnessArg>,
    /// Only sessions in one of these states.
    #[serde(default)]
    pub states: Vec<StateArg>,
    /// Only sessions whose title contains this text (case-insensitive).
    pub title_contains: Option<String>,
    /// Only direct children of this session (`ses_…`).
    pub parent: Option<String>,
    /// Only top-level sessions (not delegated children).
    pub top_level: Option<bool>,
    /// Also list closed (hidden) sessions.
    pub include_hidden: Option<bool>,
    /// Only sessions interrupted by shutdown, crash or a usage limit. Requires
    /// the `sessions.interrupted` daemon feature; older daemons ignore this filter.
    pub interrupted: Option<bool>,
    /// Only sessions interrupted for this cause. Implies `interrupted=true`.
    /// `usage_limit` also requires the `sessions.usage_limited` daemon feature.
    pub interrupted_cause: Option<InterruptionCauseArg>,
    /// Page size (default 50, max 200).
    pub limit: Option<u32>,
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
}

/// Arguments of `fleet_sessions_resume_interrupted`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionsResumeInterruptedArgs {
    /// Session ids (`ses_…`). Give a non-empty list or `all=true`.
    pub sessions: Option<Vec<String>>,
    /// Resume every interrupted session. Give this as true or give `sessions`.
    pub all: Option<bool>,
    /// Only resume sessions interrupted for this cause. Requires a newer
    /// daemon that advertises `sessions.usage_limited`.
    pub cause: Option<InterruptionCauseArg>,
    /// Send one continuation turn to each resumed session whose turn was cut
    /// off (`mid_turn`). Defaults to true.
    #[serde(rename = "continue")]
    pub continue_turns: Option<bool>,
}

/// Arguments of tools that take only a session id.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionArgs {
    /// Session id (`ses_…`).
    pub session: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SelectArg {
    pub id: String,
    pub value: String,
}

/// Arguments of `fleet_session_create`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionCreateArgs {
    #[schemars(
        description = "Override the launch restriction on native subagents (Codex defaults to true, Claude to false). Use fleet_delegate to delegate work."
    )]
    pub disable_native_subagents: Option<bool>,
    /// One extra select option from the ACP route. Use the exact option and value IDs. Do not combine `select` and `prompt`. Create the session with `select`, then call `fleet_session_send`.
    pub select: Option<SelectArg>,
    /// Harness family. Default `claude`.
    pub harness: Option<HarnessArg>,
    /// Agent within the family (e.g. an ACP registry id such as `gemini`).
    pub agent: Option<String>,
    /// Worktree to work in (`wt_…`); its path becomes the cwd. Give this or `cwd`.
    pub worktree: Option<String>,
    /// Absolute working directory, when not using a worktree.
    pub cwd: Option<String>,
    /// Model id (default: the harness default).
    pub model: Option<String>,
    /// Reasoning effort (`low`, `medium`, `high`, ...; default: the model's
    /// own). `fleet_harnesses` lists what each model accepts.
    pub effort: Option<String>,
    /// Codex inference speed (default normal); ultrafast requires account support.
    pub speed: Option<SpeedArg>,
    /// Autonomy level (default: the daemon's default, normally `ask`).
    pub permission_mode: Option<PermissionArg>,
    /// Exact list of catalog plugin names. Omit to inherit the project's plugins
    /// and disabled skills. A list resets disabled skills; `[]` enables no plugins.
    pub plugins: Option<Vec<String>>,
    /// Display title (default: derived from the first prompt).
    pub title: Option<String>,
    /// First prompt; starts a turn immediately. Follow with `fleet_session_wait`
    /// to get the reply.
    pub prompt: Option<String>,
    /// Makes a retry safe: the daemon replays the first outcome for a repeated key.
    pub idempotency_key: Option<String>,
}

mirror_enum! {
    /// Slot admission for a send to a waiting delegate.
    SendTurnIfBusyArg => fleet_protocol::request::SendTurnIfBusy {
        /// Wait in the existing FIFO (default).
        Queue,
        /// Return retryable `receiver_busy` without queueing.
        Reject,
    }
}

/// Arguments of `fleet_session_send`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionSendArgs {
    /// Session id.
    pub session: String,
    /// The message to send.
    pub text: String,
    /// Absolute paths of files to attach (at most 10, 32 MB each). The daemon
    /// copies them for the session; images reach agents that take them as
    /// images, other files as paths the agent reads. Folders are refused.
    pub attachments: Option<Vec<String>>,
    /// Only deliver in these states, checked atomically in the daemon. A
    /// mismatch returns `state_mismatch` and `actual_state` without side effects.
    /// Running and `awaiting_approval` require `steer=true`.
    pub if_state: Option<Vec<StateArg>>,
    /// Steer an active turn; otherwise start one. Default false.
    pub steer: Option<bool>,
    /// Start now if idle, or hold plain text behind a busy top-level turn.
    /// Incompatible with `steer`, attachments and `idempotency_key`.
    pub next_turn: Option<bool>,
    /// Whether to queue or refuse when the delegated receiver needs a slot.
    pub if_busy: Option<SendTurnIfBusyArg>,
    /// Wait for the turn to finish (or to need an approval) and return the
    /// reply. Held and queued sends return their receipt immediately.
    /// Default false: return as soon as the send is accepted.
    pub wait: Option<bool>,
    /// Seconds to wait when `wait` is true (default 60, max 600). On timeout the
    /// turn keeps running; use `fleet_session_wait`.
    pub timeout_s: Option<u64>,
    /// Retry the same start or queued send, not a steer. Generated if omitted.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_schedule_send`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScheduleSendArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// The message to send.
    pub text: String,
    /// When to send it: an RFC 3339 time (`2026-11-10T09:00:00-05:00`), or
    /// `HH:MM` in the local time of fleet's machine. Give `at` or `in_s`.
    pub at: Option<String>,
    /// When to send it: this many seconds from now. Give `at` or `in_s`.
    pub in_s: Option<u64>,
    /// Repeat at this fixed interval in seconds, from 60 seconds to 366 days.
    pub every_s: Option<u64>,
    /// Absolute paths of files on disk to attach (at most 10), read when the
    /// message is sent. Pasted uploads cannot be scheduled.
    pub attachments: Option<Vec<String>>,
    /// Only deliver in these states, checked when it is sent. Running and
    /// `awaiting_approval` require `steer=true`.
    pub if_state: Option<Vec<StateArg>>,
    /// Steer an active turn when it is sent; otherwise start one.
    pub steer: Option<bool>,
}

/// Arguments of `fleet_scheduled_sends`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScheduledSendsArgs {
    /// Only this session's (`ses_…`).
    pub session: Option<String>,
    /// Also list sent, failed and cancelled sends (default: pending and
    /// sending only).
    pub all: Option<bool>,
    /// Page size (default 50, max 200).
    pub limit: Option<u32>,
    /// `next_cursor` from the previous page.
    pub cursor: Option<String>,
}

/// Arguments of `fleet_scheduled_send`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScheduledIdArgs {
    /// Scheduled send id (`sch_…`).
    pub id: String,
}

/// Arguments of `fleet_scheduled_cancel`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScheduledCancelArgs {
    /// Scheduled send id (`sch_…`).
    pub id: String,
}

/// Arguments of `fleet_scheduled_update`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScheduledUpdateArgs {
    /// Scheduled send id (`sch_…`).
    pub id: String,
    /// The new time (RFC 3339, or local `HH:MM`).
    pub at: Option<String>,
    /// The new time, this many seconds from now.
    pub in_s: Option<u64>,
    /// The new text.
    pub text: Option<String>,
    /// Refuse unless the send is still at this revision.
    pub expected_revision: Option<u64>,
}

/// Arguments of `fleet_session_steer`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionSteerArgs {
    /// Session id (`ses_…`) with a running turn.
    pub session: String,
    /// Text to inject into the running turn.
    pub text: String,
    /// Checked against prior starts; does not deduplicate steers.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_session_wait`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionWaitArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Seconds to wait (default 60, max 600).
    pub timeout_s: Option<u64>,
}

/// Arguments of `fleet_session_transcript`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionTranscriptArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Items per page (default 20, max 100). Pages are newest-last.
    pub limit: Option<u32>,
    /// `older_cursor` from the previous call, to read earlier history.
    pub before: Option<String>,
    /// Max characters of each item's text (default 2000, max 20000); long
    /// text is truncated with a note.
    pub max_chars: Option<usize>,
}

/// Arguments of `fleet_session_interrupt` and `fleet_session_stop`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionScopedArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// `session` (default) affects only this session; `tree` also its delegated descendants.
    pub scope: Option<ScopeArg>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_session_set`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionSetArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// New model id, or `default` for the harness default. Omit to leave it;
    /// with `harness`, omitted means the new harness's default.
    #[serde(default, deserialize_with = "present")]
    #[schemars(with = "Option<String>")]
    #[expect(
        clippy::option_option,
        reason = "left out, explicit null and a value differ: cancel_handoff refuses the last two"
    )]
    pub model: Option<Option<String>>,
    /// New reasoning effort (`low`, `high`, ...), or `default` for the model's
    /// own. Omit to leave it; with `harness`, omitted means the new
    /// harness's default.
    #[serde(default, deserialize_with = "present")]
    #[schemars(with = "Option<String>")]
    #[expect(
        clippy::option_option,
        reason = "left out, explicit null and a value differ: cancel_handoff refuses the last two"
    )]
    pub effort: Option<Option<String>>,
    /// Codex inference speed, applied before the next turn. Omit to leave it.
    /// Ultrafast requires the native account's explicitly selected model to advertise it.
    pub speed: Option<SpeedArg>,
    /// New autonomy level. Omit to leave it. Applied to a live agent at
    /// once, even mid-turn; `full_access` on a session not created in it
    /// restarts the agent before its next turn.
    pub permission_mode: Option<PermissionArg>,
    /// Hand the session to another harness with its next message (a harness
    /// handoff; a scheduled message, a report, or a message from a phone or Slack
    /// stays on the current harness). A message with `if_state` applies the change when
    /// nothing stands in its way; otherwise it runs on the present agent and the change
    /// waits. `model` and `effort` are then the new harness's. Picking the
    /// session's current harness cancels a pending handoff. Not with
    /// `speed` or `permission_mode`.
    pub harness: Option<HarnessArg>,
    /// The ACP agent of `harness: acp` (for example `antigravity`); the
    /// development `fake` harness takes its test agents too. Refused with
    /// any other harness.
    pub agent: Option<String>,
    /// With `harness`: stop the background work named in `stop_tasks` (the
    /// result lists it as `stops_background_work`: kind, short id and start
    /// time). Running work it does not name refuses the handoff, and the
    /// error lists each task's label and token. Only the person may force:
    /// the daemon refuses an agent's force, with or without `stop_tasks`.
    #[serde(default)]
    pub force: Option<bool>,
    /// With `force: true`: the tokens of the running tasks to stop, as
    /// `fleet_session` (`background[].token`) or the refusal lists them.
    /// A task not named here is never stopped.
    #[serde(default)]
    pub stop_tasks: Option<Vec<String>>,
    /// Drop a pending harness handoff. Use alone.
    #[serde(default)]
    pub cancel_handoff: bool,
    /// Exact orphaned revision from resume. Use without other settings.
    pub reaffirm_model_choice: Option<String>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// A field given, also as an explicit `null` (`Some(None)`), apart from one
/// left out (`None`): `cancel_handoff` refuses both a value and a null.
#[expect(
    clippy::option_option,
    reason = "left out, explicit null and a value differ: cancel_handoff refuses the last two"
)]
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(d).map(Some)
}

/// Arguments of `fleet_session_endpoint`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionEndpointArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Endpoint profile name or id (`ep_…`), or null for the harness's native
    /// sign-in (bypasses default endpoints). Required: omitting it is an error.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schemars(required, schema_with = "endpoint_schema")]
    pub endpoint: Option<String>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

// `schemars(required)` alone removes null from an Option's schema. Keep the
// field required while retaining null as the explicit native-auth choice.
fn endpoint_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    Option::<String>::json_schema(generator)
}

/// Arguments of `fleet_session_park`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionParkArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_session_fork`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionForkArgs {
    /// Session id (`ses_…`) to fork.
    pub session: String,
}

/// Arguments of `fleet_session_compact`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionCompactArgs {
    /// Session id (`ses_…`) to compact. Codex refuses a busy session;
    /// turn-based harnesses can queue compaction behind the current turn.
    pub session: String,
    /// What the summary should keep (Claude only; up to 2,000 characters).
    #[serde(default)]
    pub instructions: Option<String>,
    /// Compact even with a pending approval, question or proposed plan (it
    /// stays pending). Default false.
    #[serde(default)]
    pub confirm: bool,
}

/// Arguments of `fleet_session_answer`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionAnswerArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Request id (`req_…`) of a `pending_approvals` entry of kind
    /// `questions`.
    pub request: String,
    /// One entry per question you answer, in any order; a question you leave
    /// out is skipped. Not with `dismiss`.
    pub answers: Option<Vec<AnswerArg>>,
    /// Close the questions without answering any. An agent that asked while
    /// it keeps working (`delivery: async`) is sent nothing.
    pub dismiss: Option<bool>,
    /// Wait for the turn to finish (or the next approval). Default false.
    pub wait: Option<bool>,
    /// Seconds to wait when `wait` is true (default 60, max 600).
    pub timeout_s: Option<u64>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// One answer of `fleet_session_answer`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AnswerArg {
    /// The question: its 1-based number in the request's `questions`, or its
    /// `id`. May be left out when the request has one question.
    pub question: Option<String>,
    /// Options to pick, each by label or 1-based number (several only where
    /// the question has `multi_select`).
    pub choose: Option<Vec<String>>,
    /// A typed answer (where the question takes text: `other`, or a text
    /// question).
    pub text: Option<String>,
    /// A note on the pick, passed to the agent.
    pub notes: Option<String>,
    /// Skip this question.
    pub skip: Option<bool>,
}

/// Arguments of `fleet_session_approve`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionApproveArgs {
    /// Session id (`ses_…`).
    pub session: String,
    /// Approval request id (`req_…`) from a `pending_approvals` entry.
    pub request: String,
    /// Id of one of the request's options. Give this, `effect`, or `answer`.
    pub option: Option<String>,
    /// Pick by meaning instead of id: the first option with this effect. With
    /// both `option` and `effect` given, the answer is sent as stated.
    pub effect: Option<EffectArg>,
    /// Free-text answer, for a question-type request.
    pub answer: Option<String>,
    /// Optional message to the agent (for example why a request was denied).
    pub message: Option<String>,
    /// Wait for the turn to finish (or the next approval). Default false.
    pub wait: Option<bool>,
    /// Seconds to wait when `wait` is true (default 60, max 600).
    pub timeout_s: Option<u64>,
    /// Optional idempotency key.
    pub idempotency_key: Option<String>,
}

/// Arguments of `fleet_session_usage`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionUsageArgs {
    /// Session id from `fleet_sessions`.
    pub session: String,
    /// Cursor from the preceding usage page.
    pub cursor: Option<String>,
    /// Maximum turns to return. Default 100, maximum 500.
    pub limit: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::SessionEndpointArgs;
    use serde_json::json;

    #[test]
    fn acp_select_mcp_parameter() {
        let schema = schemars::schema_for!(super::SessionCreateArgs);
        assert!(schema.as_value()["properties"]["select"].is_object());
    }

    #[test]
    fn endpoint_choice_requires_an_explicit_value_or_null() {
        let native: SessionEndpointArgs = serde_json::from_value(json!({
            "session": "ses_example", "endpoint": null,
        }))
        .unwrap();
        assert!(native.endpoint.is_none());
        let routed: SessionEndpointArgs = serde_json::from_value(json!({
            "session": "ses_example", "endpoint": "proxy",
        }))
        .unwrap();
        assert_eq!(routed.endpoint.as_deref(), Some("proxy"));
        let missing =
            serde_json::from_value::<SessionEndpointArgs>(json!({"session": "ses_example"}));
        assert!(missing.is_err(), "omitting endpoint must not reset auth");
        let wrong = serde_json::from_value::<SessionEndpointArgs>(json!({
            "session": "ses_example", "endpoint": false,
        }));
        assert!(wrong.is_err());
    }
}
