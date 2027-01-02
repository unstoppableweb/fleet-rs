# Management tool reference (`fleet serve mcp`)

Arguments of the management tools. `*` = required. Everything else is optional.
Mutating tools list `idempotency_key` where supported. Ids are the full
strings from earlier results. Paths must be absolute. Argument values for enums:
`harness`: `claude`, `codex`, `acp`, `fake`; `permission_mode`: `ask`, `accept_edits`,
`plan`, `full_access`; `scope`: `session`, `tree`; `effect`: `allow_once`, `allow_always`,
`deny_once`, `deny_always`; `states`: `starting`, `idle`, `running`, `awaiting_approval`,
`parked`, `stopped`, `failed`.

## Daemon and catalog

| Tool | Arguments | Returns |
|---|---|---|
| `fleet_status` | none | `version`, `pid`, `uptime_s`, counts of projects, worktrees, sessions, `sessions_live`, `sessions_running`, `child_processes`, `connections`, `subscriptions`; daemon-wide `github` status when supported: `auth` (`ready`, `no_token`, `rejected`), `tracked` branch count, `core` and `graphql` quota buckets when reported, and optional `paused_until` |
| `fleet_harnesses` | none | per harness: `model_select`, `reasoning_effort`, `speed`, `models[]` (`id`, `name`, `default`, `efforts[]`, `speed_levels[]`). An empty model list means any id may be tried. The built-in Antigravity preset reports effort support before Fleet learns the model levels |

## Projects

| Tool | Arguments | Notes |
|---|---|---|
| `fleet_projects` | `limit`, `cursor` | `{items:[{id, slug, name, path or url, default_branch}], next_cursor}`; `***` in `url` is a hidden part |
| `fleet_project_add` | exactly one of `path` / `url`; `name`, `default_branch`, `idempotency_key` | Mirrors the repository; the original checkout is never modified. On Windows, pass a local checkout in `path` or an unencoded `file:///X:/...` or `file://localhost/X:/...` URL in `url` (plain paths, UNC, device paths, and `file:` without `//` are refused in `url`); local paths and `file://` targets require non-removable local drives (`DRIVE_FIXED`/`DRIVE_RAMDISK`) with symlink and mount-point reparse targets staying on those drives. Returns the project. Does not scan for existing worktrees. There is no background or seed option here (CLI only) |

## Worktrees

| Tool | Arguments | Notes |
|---|---|---|
| `fleet_worktrees` | `project`, `limit`, `cursor` | Git status summary per worktree; `label` when the user named it, `group: {id, label}` when grouped, and `base_branch` when a comparison override is tracked (absent otherwise). `created_by` (how it was created or tracked; a reused checkout reads `kind: reuse` with `reused_from`) when recorded, and `recyclable_since` while the checkout waits to be reused. `branch` follows the checkout (a rename or switch made with git is picked up). During a rebase HEAD is detached: `git.branch` is absent and `git.rebasing` names the branch being rebased. `git.diff` (absent until computed or when the checkout is missing) has the same counts as CLI `status.diff`: `{base, committed: {added, removed, files}, uncommitted: {added, removed, files}, untracked_capped}`. `committed` is commits since the merge base with `base` (the tracked ref when available, otherwise the project's default branch on origin, else local; `""` and zero when none was found). `untracked_capped: true` makes `uncommitted` a lower bound (untracked files are estimated as added lines, read up to 200 files, 512,000 bytes each and 100,000 lines in total). Stats are cached and re-read at turn end, when the index or HEAD changes, when an attached worktree page opens, and via CLI `fleet wt refresh`; work-tree contents are not watched, so stats may trail an edit until one of those triggers. A known PR appears as `pull_request` with `number`, `url`, `title`, `state`, `merge_queue`, `checks`, `author`, and `updated_at`; a non-empty `body_preview` of up to 240 characters may also be present. The object is omitted when no PR is cached, and optional fields are omitted when absent. `state` is `open`, `draft`, `merged` or `closed`; `merge_queue` carries its phase and position when reported, and `checks` is `passing`, `failing` or `pending` when available. One daemon poller caches PR results for Ready, branched worktrees in GitHub projects. There is no MCP refresh; CLI `fleet wt refresh` requests an interactive PR refresh, coalesced with concurrent requests and skipped when that branch was looked up in the last 30 seconds. |
| `fleet_worktree_create` | `project`*, `slug` (1-64 of `[a-z0-9-]`, no leading/trailing `-`, not a Windows reserved device name and full worktree path at most 200 characters on Windows), `base_ref`, `branch`, `group`, `wait` (default true), `timeout_s` (default 60), `idempotency_key` | Optional `group` is a group id or label; an unknown label creates the group. Returns `{worktree: {id, ...}}`; use that id for sessions. The worktree records that the management MCP created it (`created_by.via: mcp`, as this connection reported itself), and, when the daemon advertises `worktree.created_by.session` and can tell, your session (`created_by.session`) and the worktree you work in; `agent: true` when it knows only that an agent asked. `fleet_delegate` with `worktree: "new"` always names you (`via: delegate`). |
| `fleet_worktree_groups` | `project`* | Groups in navigation order as `{id, label, color, retain, worktrees}`; `color` is the wire name. Labels are at most 80 characters and unique per project, case-insensitively; at most 100 groups per project. A non-retained group disappears when its last worktree leaves |
| `fleet_worktree_group` | `worktree`*, `group`, `clear` | Exactly one nonblank `group` or `clear: true`. `group` is an id or label; an unknown label creates the group. `clear: true` ungroups the worktree. Returns the updated worktree, including its group id and label when grouped |
| `fleet_worktree_group_update` | `project`*, `group`*, `label`, `color`, `retain` | Creates a group when `group` is a new label, or changes an existing group's `label`, `color` or `retain`. `label` renames and therefore requires the group to exist. Colors: `neutral`, `categorical_1` through `categorical_6` (the parser also accepts gray/grey, hyphenated names, `color-1`/`color 1`, and bare `1` through `6`). Labels are at most 80 characters and unique per project, case-insensitively; at most 100 groups per project. A non-retained group disappears when its last worktree leaves |
| `fleet_worktree_group_remove` | `project`*, `group`*, `ungroup` | DESTRUCTIVE. Deletes a group; a non-empty group is refused unless `ungroup: true` first ungroups its worktrees |
| `fleet_worktree_group_move` | `project`*, `group`*, `before`, `after` | Exactly one of `before` / `after`. Moves the group relative to another group or an ungrouped worktree of the project. An anchor resolves as a worktree id, then a group id, then a group label, then a worktree slug or label; a name matching both a group and a worktree is refused (use an id) |
| `fleet_worktree_scan` | `project`* | Needs a project with a local repository. Returns `{total, attachable, worktrees:[{path, branch, head, detached, locked, prunable, unverified?, main_checkout}]}`; `unverified: true` entries cannot be checked or attached. Read-only; fleet never scans on its own |
| `fleet_worktree_attach` | `project`*, `paths` (absolute, from the scan, at most 512), `all` | Each path is judged alone; the result counts attachments and gives reasons for refusals. Nothing is moved, copied or deleted. `all` also attaches the main checkout |
| `fleet_worktree_get_base` | `worktree`* | Reads `{worktree, base_branch, effective_base}` (tracked override and resolved diff base, both nullable). Requires `worktree.base_branch` |
| `fleet_worktree_set_base` | `worktree`*, exactly one of `base_branch` / `clear` | A nonempty existing ref sets the tracked base; `clear: true` returns to the project default. Omission or null alone is refused. Returns the same shape as get. Requires `worktree.base_branch` |
| `fleet_worktree_label` | `worktree`*, exactly one of `label` / `clear`, `idempotency_key` | `label` is trimmed, at most 120 characters, no control characters (`InvalidRequest` otherwise); `clear: true` removes it so the branch is the title again. Fleet metadata only: works for attached worktrees, never touches the branch or the checkout. Returns the updated worktree |
| `fleet_worktree_remove` | `worktree`*, `force`, `idempotency_key` | DESTRUCTIVE. Refused without `force` with uncommitted changes, commits of a detached `HEAD` on no branch, tag, stash or known remote branch, live sessions, waiting peer messages, another repository in the checkout's place, a program that Fleet started before its last restart and that still works in the folder (Linux and macOS; the message names it), or a file that Git ignores directly in the main folder (the message names up to five: move them out). Ignored files in folders, and paths in `Project.reuse.keep`, are deleted without a question. Local submodule data refuses, too, even after `git submodule deinit`; any file in the folder of a submodule counts, and the message names the folder. Without `force`, also refused if something is at the path and Fleet cannot verify the allocated folder or read Git status. With `force`, Fleet discards waiting peer messages. With `force`, a session of the worktree with a higher permission mode than yours refuses the call, also a parked, stopped or closed one; your own delegates do not count. Returns once the removal is accepted; the checkout is deleted in the background. A success note can name programs that still work in the folder: Fleet did not stop them, and deletes the folder. It can say that Fleet could not check for them (the look failed or took more than 5 seconds), that the Git registration may remain, or only tracking ended: recover any files before reusing the branch. |
| `fleet_worktree_recycle` | `worktree`*, `undo`, `force`, `idempotency_key` | DESTRUCTIVE with `force`. Marks a fleet-owned worktree recyclable, so a later `fleet_worktree_reuse` can take its checkout; `undo: true` clears the mark. Recycling resets nothing. Without `force` it is refused while sessions are live, changes are uncommitted, a file that Git ignores lies directly in the main folder, or a detached `HEAD` has commits on no branch; `force: true` stops the live sessions and marks it anyway. A session with a higher permission mode than yours refuses that, as for `fleet_worktree_remove`. Returns the worktree view, with `recyclable_since` and `created_by`. Requires the `worktree.reuse` daemon feature |
| `fleet_worktree_reuse` | `project`*, `worktree`, `base_ref`, `branch`, `label`, `create_if_none` (default true only when `worktree` is absent), `force`, `idempotency_key` | DESTRUCTIVE. Takes a recycled checkout for a new task: same path and slug, a new worktree id, and a new branch from `base_ref` (default: the project's default branch; `branch` must not exist yet). Without `worktree` it takes the most recently recycled checkout; when none is recyclable, `create_if_none` creates a fresh worktree instead (without it the call fails). A named `worktree` never falls back. Without `force` the checkout must be recycled and unchanged since: a worktree never recycled, or edited after recycling (also with new commits of a detached `HEAD` on no branch, or a file that Git ignores directly in the main folder), is refused (`conflict`), and the automatic pick skips edited ones. A `failed` worktree needs a failed reuse of its own and no file left outside the kept paths. `force: true` needs a named `worktree`. It stops its sessions and deletes those files: look into the folder first. A session with a higher permission mode than yours refuses that, as for `fleet_worktree_remove`. On Unix, every process whose working directory or executable is inside the checkout is stopped (TERM, then KILL) before the reset. When Fleet cannot find out in 10 seconds which programs work in it, the reuse is refused (`conflict`) and nothing is reset or deleted, but programs can have got TERM or KILL; `force` does not help. On Windows, reuse detects active or unverifiable same-user checkout holders, reports each PID and executable image name, and returns conflict without terminating processes. The reset discards tracked changes and deletes untracked and ignored files, except `target/` and `Project.reuse.keep` paths, and clears per-worktree git config and a sparse checkout. Repositories with submodules are refused. The old task's sessions keep the retired id and their attachments are swept. Returns `{worktree, note}`: the worktree view and a note saying either `reused the checkout from worktree <id>` or `created a new worktree because no recyclable checkout was available`. Requires the `worktree.reuse` daemon feature |
| `fleet_worktree_hints` | `project` | Read-only, unpaged, advisory snapshot of fleet-owned checkouts: `{root, complete, observed_at, worktrees:[{id, project, path, state, recyclable_since?}]}`. `state` is `live`, `recyclable`, `surplus` (recyclable beyond the project's `warm_pool`), `busy`, `failed` or `unknown` (treat as live). Only a `complete: true` answer without `project` establishes that a path is absent, and only for directories that existed before `observed_at`. Revalidate before deleting anything (cargo's `target/<profile>/.cargo-lock`, no process inside); fleet never deletes for it. Returns at most `limit` entries (default 200, at most 2,000; `truncated: true` beyond, which also makes it incomplete). Requires the `worktree.reuse` daemon feature |

`fleet_worktrees` reports optional `diff_provenance` with `resolved_base_oid`,
`cached_base_oid`, and `cached_head`. The resolved base is the daemon's current
comparison object ID. It can appear before `git` status is available.
The cached IDs identify the base and HEAD for the displayed
committed counts. Unknown values are absent. The cache can lag the resolved base or HEAD.

## Sessions

In Claude sessions, Fleet checks file references before the first turn, a send,
a steer, or live plan feedback. Composed file mentions need Claude Code 2.1.248 or later.
For each local file reference, Fleet uses the receiving session’s working directory and sends the checked absolute path. An unresolved text token stays literal. An unresolved structured file resource is refused. Initial prompts and plan feedback follow the same rules for every caller.
Claude receives a checked path, not preloaded contents. A slash command reaches Claude as text if the message contains an at sign followed immediately by a non-whitespace character.
Send the slash command without this pattern to run it natively.
Use `fleet_session_compact` to compact with instructions that name a file.
Fleet checks the reference and sends the allowed path as text. A checked path must not contain control characters or end in whitespace. If the at-sign pattern remains after conversion, Fleet refuses compaction. Fleet does not queue compaction or send a normal turn instead. A peer mail body follows the same reference and CLI-version rules as caller text.

A source history checkpoint can postpone a queued handoff.
`fleet_session_send` uses the current harness in that case, whether or not it
had to reopen. The session posts a `handoff_checkpoint_pending` notice.
A Codex capacity retry uses the current harness and leaves a queued handoff pending.
Fleet refuses the retry if the endpoint ID or native sign-in choice changes.
For an endpoint, Fleet also refuses the retry if the saved route digest is missing or differs.
The digest covers only the API, route kind and base URL, not headers, credentials or the model map.
Fleet separately checks the failed attempt's effective permission mode and
resolved model after endpoint mapping. It refuses a retry if either changes
or is unknown. With no model set, Fleet uses the harness default without detecting upstream default changes.
Fleet attempts a best-effort parent transcript notice once per failed turn stamp
without waking the parent. Completion or exhaustion produces one final result.
On `delegate_retry_wait`, Fleet restores each model or effort field that still holds the value
the refused follow-up applied, only if the resulting pair passes validation.
Fleet makes one restore attempt and retries at most three times, only for a stale settings snapshot.
Fleet never retries permanent conflicts. All attempts, including validation, share one 30-second deadline to start the write.
Fleet does not use the provider capacity schedule for a restore.
It waits for the result of a write that already started.
After confirmed exit, a failed transcript write does not postpone the handoff.
The session posts `handoff_transcript_gap` if the stored transcript may be incomplete.

The daemon checks the caller authority for an interrupt, stop, or park request of one live session.
A caller that the daemon authenticates as a session is checked, whether or not the daemon knows its harness.
No interrupt or close is sent to the actor that failed admission.
A refused stop may already have cancelled a queued reopen.
Check the session state and request the reopen again if needed.

| Tool | Arguments | Notes |
|---|---|---|
| `fleet_sessions` | `project`, `worktree`, `harness`, `states[]`, `title_contains`, `parent`, `top_level`, `include_hidden`, `interrupted`, `interrupted_cause`, `limit`, `cursor` | Rows: `id`, `title`, `state`, `harness`, `model`, `speed`, `permission_mode`, `endpoint` (profile id or null for native sign-in), `project`, `worktree`, `cwd`, `last_active_ms` (it keeps moving while a running turn streams output, so a running session whose `last_active_ms` is minutes old has gone quiet), and `background` (`task`, `kind`, `description`, `running_secs`, `parent?`, `token?`: name it in `fleet_session_set` `stop_tasks` to force a handoff) while the agent has background work, so `state: idle` with `background` means waiting, not finished; and `last_turn` (`outcome` `failed` / `interrupted` / `limit_reached`, `reason?`, `retryable?`, `ended_ms`) when the last turn did not complete, so `state: idle` with `last_turn` means it stopped early, not that it answered; and `interrupted: {at, cause, mid_turn, resume_error?, limit?}` on a session a daemon shutdown, a crash or a usage limit cut off (`resume_error` only after a failed resume; `limit: {kind, resets_at?}` only on a usage-limit stop, where `kind` is `account`, `rate` or `unknown` and `resets_at` is Unix seconds, absent when unknown). `interrupted: true` lists only those and requires the `sessions.interrupted` feature. `interrupted_cause` (`shutdown`, `crash`, `usage_limit`) lists one cause and implies `interrupted`; any value requires `sessions.usage_limited`, and an older fleetd refuses it with a clear error and changes nothing |
| `fleet_session` | `session`* | Same fields (`last_turn: {outcome, reason?, retryable?, ended_ms}` only when the last turn did not complete) plus `pending_approvals` while anything is pending: approvals when awaiting approval, and questions (`kind: questions`) and proposed plans (`kind: plan`) also while the agent is idle or keeps working (`delivery: async`) (and `background`, as above). Optional `dispatch_blocked` gives the reason dispatch is blocked; a permanent block says `process exit not confirmed; the local person can preview dispatch repair`. `dispatch_unconfirmed` names a turn Fleet cannot confirm and will not replay. |
| `fleet_session_create` | `disable_native_subagents` (boolean launch override; Codex defaults to `true`, Claude to `false`), `select` (one ACP `{id, value}` pair. Do not combine `select` and `prompt`. Create the session with `select`, then call `fleet_session_send`.), `harness` (default `claude`), `agent` (ACP agent id), `worktree` or `cwd`, `model`, `effort`, `speed`, `permission_mode`, `plugins` (array of catalog names), `title`, `prompt`, `idempotency_key` | Omit `plugins` to inherit project plugins and disabled skills. Only override when the user, task or brief requests it. Use installed catalog names only, not paths or URLs. The list replaces plugins and clears inherited disabled skills for this session only; `[]` selects none. With `prompt`, check `initial_turn_status` before waiting. If `started`, the receipt names the accepted `initial_turn` and you can call `fleet_session_wait` for the reply. If `error`, read `initial_turn_error` for the refusal or submission failure. The session exists: do not create a second one. When the message says that Fleet does not know yet if the prompt was sent, read the transcript first. If the prompt is not there, or only in a notice, call `fleet_session_park` and look again; while there is an `older_cursor`, read the older pages, too. Send it again only if the chat shows neither the prompt nor any work of the agent (an answer, a thought, a tool call or a failed turn; notices and session states are no work). If Fleet refuses the park, read why. Wait only while a turn runs or the session starts. In each other case do not send it again: tell the person. If `unknown`, the daemon returned no outcome. A standalone create with the built-in Antigravity preset returns an error before any prompt if the model does not offer the requested effort. A keyed create requires a verified caller. Fleet checks the original caller and request before it replays a stored result. A missing binding, a mismatch, or an indeterminate result returns `conflict`. Fleet does not send the prompt again. Give a `worktree` (id) or an absolute `cwd`. A `cwd` inside a fleet-owned checkout holds it: refused (`conflict`) while that worktree is recycled, being reused or removed; a parked session there does not resume after a reuse. Fleet checks local file references before it starts the first turn. Protected stores and other sessions' worktrees are not valid reference targets. An ACP agent that requires an account proxy needs its named default to resolve to a compatible account-proxy profile; the tool has no `endpoint` parameter. |
| `fleet_session_send` | `session`*, `text`*, `attachments`, `if_state`, `steer`, `next_turn`, `if_busy`, `wait`, `timeout_s`, `idempotency_key` | Starts a turn. For Claude, Codex, and ACP agents that advertise steering, `steer: true` adds guidance to the running turn. `if_state` is an atomic state predicate (see the skill). Without `wait` returns the turn id or queue receipt. `if_busy: "reject"` returns retryable `receiver_busy` without queueing; `queue` is the default. `next_turn: true` (not for a Claude session) holds plain text behind a busy top-level turn instead of steering (status `held`, even with `wait`; no key or attachments). Otherwise a busy plain send returns Conflict. A parked session is resumed, and so is a stopped one that can resume (refused with the reason otherwise); delegate reports it missed lead the same turn, headed `[delegate update]`. `attachments`: absolute paths of files to attach (at most 10, 32 MB each, 64 MB together; `text` may then be empty). The daemon copies them for the session; images reach Claude and Codex (and ACP agents that take images) as images, other files as paths the agent reads. A folder, a missing file or one in fleet's data folder is refused (`InvalidRequest`, nothing sent); the transcript shows each as `[attachment NAME (KIND, SIZE) PATH]` |
| `fleet_session_steer` | `session`*, `text`*, `idempotency_key` | Adds guidance to a running turn. Claude and Codex support it. An ACP agent that advertises steering takes one steer per running turn. Other ACP agents, and the Antigravity preset, return `Unsupported`. For them, wait with `fleet_session_wait` or interrupt with `fleet_session_interrupt`, then use `fleet_session_send`. |
| `fleet_session_wait` | `session`*, `timeout_s` | Returns at once for a settled session or a pending approval. Returns `idle` once a session that is starting turns idle with nothing to run. If the last turn failed, was interrupted or hit a limit, returns that outcome (`status` `failed` / `interrupted` / `limit_reached`, `detail` when there is a reason, no `reply`). This also applies when daemon recovery left the session parked or stopped. |
| `fleet_session_approve` | `session`*, `request`*, one of `option` / `effect` / `answer`, `message`, `wait`, `timeout_s`, `idempotency_key` | `wait` follows the turn the answer starts (or unblocks) to its end or next approval; an answer that starts nothing (`keep_planning` without a message, a dismissal) returns at once with what `fleet_session_wait` would. For `kind: plan`: `option: implement` leaves plan mode and starts the implementation turn; `keep_planning` with `message` (or `answer`) sends that feedback |
| `fleet_session_answer` | `session`*, `request`*, `answers` (`[{question, choose[], text, notes, skip}]`) or `dismiss`, `wait`, `timeout_s`, `idempotency_key` | For a `kind: questions` request. `question` is a 1-based number or the question's `id` (omit it for a lone question); `choose` takes labels or numbers. Questions left out are skipped. `delivery: async` answers are sent as your message; `dismiss` then sends nothing, and `wait` returns at once with what `fleet_session_wait` would |
| `fleet_session_set` | `session`*, `model`, `effort`, `speed`, `permission_mode`, `harness`, `agent`, `force`, `stop_tasks`, `cancel_handoff`, `reaffirm_model_choice`, `idempotency_key` | `harness` (with `agent` for ACP) queues a harness handoff that the next message applies, also one with `if_state` when nothing stands in its way, otherwise that one runs on the present agent and the change waits (a scheduled message, a report, or a message from a phone or Slack never applies it); `model`/`effort` are then the new harness's; a handoff to an ACP agent that requires an account-proxy endpoint is refused with `Unsupported` before it is queued, also with `force` (a `force` from a caller that may not force gets `Unauthorized` first); background work refuses it unless `force` names each running task's token in `stop_tasks` (the wire's `covers`; `fleet_session` shows `background[].token`, and the refusal lists each task's token; a task not named refuses it again, a changed target never keeps an earlier list, and while more tasks run than fleet can list (over 16) any force is refused; only the person may force (the daemon refuses an agent's, with or without `stop_tasks`); the result lists `stops_background_work`, the tasks the force names: each task's kind, short id and start time, never its text; `agent` only with harness `acp` or the dev `fake` harness); `cancel_handoff` alone drops it; not with `speed`/`permission_mode`; requires `session.handoff`, and a force also `session.handoff_named_force` (refused before sending without it). `default` resets model/effort. Use `reaffirm_model_choice` with the exact orphaned revision from resume, without other settings. It saves the pair without opening the agent. Codex `speed` is `normal`, `fast`, or `ultrafast` when the native account's explicitly selected model advertises it (`speed_levels`); Claude support is deferred. Requires `session.speed`. Result carries a `next` note: model/effort/speed take effect before the next turn; `permission_mode` at once when the agent can switch in place (`full_access` on a session not created in it, and any raise on Codex or ACP, restarts before the next turn; a session that cannot restart yet keeps the lower mode until it can) |
| `fleet_session_endpoint` | `session`*, `endpoint`* (profile name/id or explicit null), `idempotency_key` | Changes auth on the same resumable conversation. Null selects native sign-in and bypasses defaults. Omission is an error. Only the person, as verified by the daemon, can change to an endpoint or clear a native choice. A changed selection requires idle/parked/stopped. The change parks a live idle agent that has no background work and can park. Parked/stopped sessions stay cold. The next send resumes with this auth, or resume opens it idle. Selecting the current endpoint does not restart the harness. Null records the opt-out even if the route is already native. Returns a session with `endpoint` (id or null). Refuses incompatible profiles, unreadable credentials, unsupported harnesses, and every endpoint selection on a session of an ACP agent that requires an account proxy (a null `endpoint`, the current profile, a stopped session), without changing the selection. Requires `session.endpoint` |
| `fleet_session_transcript` | `session`*, `limit` (default 20, max 100), `before`, `max_chars` (default 2000, max 20000) | `{session, items:[{id, turn, type, role, text, tool, status, ...}], older_cursor}`; `type` `turn_end` (`status` the outcome, `text` the reason) and `notice` (`status` the severity, `code`, `text`) mark where a turn did not complete and where an error was reported |
| `fleet_session_interrupt` | `session`*, `scope`, `idempotency_key` | `tree` also interrupts delegated descendants |
| `fleet_session_park` | `session`*, `idempotency_key` | The next `fleet_session_send` resumes it with its recorded endpoint (including native sign-in); harness defaults are not selected again |
| `fleet_session_resume` | `session`*, `scope`, `idempotency_key` | Brings a stopped or parked session back without sending a turn. A failed session is refused: only a person can resume it. Clears an interruption record without sending a continuation. Not needed before `fleet_session_send`, which resumes a stopped session itself. Returns `session`, `state`, `resumed`, `next`, and any `refused` entries. Optional `model_choice_state`, `model_choice_candidate`, `model_hold`, and `model_confirmation_pending` explain the named session's guarded choice. `scope: tree` reopens stopped descendants as parked. `model_held` lists descendants that need a choice. `model_reaffirm` lists descendants with a saved candidate (`session`, `candidate`) to reaffirm. Refused (`Unsupported`, with the reason) if the harness cannot resume or there is no conversation id. |
| `fleet_sessions_resume_interrupted` | exactly one of `sessions` (non-empty list of `ses_` ids) or `all: true`; `cause` (`shutdown`, `crash`, `usage_limit`); `continue` (default true) | Returns `{resumed, continued, queued, failed: [{id, reason}]}`. Requires `sessions.interrupted`; `cause` requires `sessions.usage_limited`. The request checks reach and permission for each row. Shutdown and crash resumes wait for the worktree index if the daemon is still loading it. `continue: true` sends one continuation for each mid-turn shutdown or crash row, as before. Each usage-limit row schedules a separate send with fixed continuation text, the caller as creator and the same stop guard. The first send is due now. Each next send is due 10 seconds after the previous one. The automatic retry stays unchanged. A pending send is reused only if the same caller created it and its text is still the fixed continuation text. The first of the automatic retry and separate send to run clears the stop; the other is cancelled as superseded. The request does not reopen a usage-limit session or start a harness. `queued` lists these rows. Each send later uses normal scheduled-send dispatch with `System` provenance and the idle-or-parked check. `continue: false` keeps existing behavior for shutdown and crash rows. It clears a usage-limit record and cancels its retry without reopening. With `cause` and `all`, only sessions with that cause are selected; an id with another cause fails. Usage-limit sessions are not auto-resumed at daemon start |
| `fleet_session_compact` | `session`*, `instructions`, `confirm` | Compacts a top-level session in place. Codex requires an idle session with no pending input and does not queue an operation or allocate a turn. Codex can interrupt a turn that races the idle check. The result is `{session, operation, status, observed, warning}`, with `status` equal to `submitted` or `unknown`. The optional `observation` says “Compaction observed; trigger unknown”. MCP does not wait for an observation. The result never proves completion. The request does not hold normal sends. A source fork can be refused until its history is reconciled. Claude and supported ACP agents return `{session, turn, queued}` and can queue compaction behind a running turn. Do not wait on a queued own-session compaction from its current turn. Antigravity requires the agent to advertise `/compact`; do not send it as a prompt or steer. Use `instructions` only with Claude (up to 2,000 characters). Refused with a reason for unsupported harnesses, delegates, unavailable sessions, pending approvals, questions or plans without `confirm: true`, and sessions outside your reach. Not idempotent. |
| `fleet_session_fork` | `session`* | Forks a settled (idle, parked or stopped) top-level session beside it in the same worktree with the same harness and settings. An explicit native sign-in choice takes precedence over a stored endpoint. Fleet does not add a default endpoint to a native source. Claude Code and ACP copy the recorded native point. Codex uses the current thread history without a pinned turn. Titled `<title> (fork)`; ends idle, no turn sent; the source is untouched. Returns the new session (same shape as `fleet_session`). Not idempotent: each call makes a new fork. Refused with the reason: `Unsupported` if the harness cannot fork; `Conflict` while a turn runs or waits on an approval, or for a delegate, a closed tab, a starting or failed session, or a repaired source. MCP does not offer fresh-history forks. ACP can fork only when no input is queued or running and the recorded point is still the latest native point. Otherwise it returns a retryable error with the reason. |
| `fleet_session_stop` | `session`*, `scope`, `idempotency_key` | DESTRUCTIVE: ends the agent; only `fleet_session_resume` brings it back. Without `scope: tree`, stopping only the parent ends pending retries for its delegates. Other delegate work continues. An unconfirmed ACP close returns a refusal with retry instructions and keeps the session record |

Extension consent is separate from `plugins`. `fleet_session_create` and
`fleet_session_fork` copy current project approvals at admission. They do not
copy the source session's own approvals. A checkout path alone gives no consent.
An empty plugin list keeps approvals inactive. Resume uses the session snapshot.
Only the person can change consent. No MCP tool grants it.

## Scheduled sends

| Tool | Arguments | Notes |
|---|---|---|
| `fleet_schedule_send` | `session`*, `text`*, `at`, `in_s`, `every_s`, `attachments`, `if_state`, `steer` | Give `at` (RFC 3339, or local `HH:MM`) or `in_s` (seconds), at most 366 days ahead. Optional `every_s` repeats the send at a fixed interval of 60 seconds to 366 days. Fleet uses the `fleet_session_send` path at delivery. Fleet resumes a parked session, checks `if_state` and `steer`, and reads attachments. Fleet waits for the session to start, resume, or complete another scheduled send, up to the settling deadline. Without `steer`, Fleet waits until the running turn ends, with no limit. A stop of the session ends a due send that waits for it as `failed`; a repeating send keeps its next date. Fleet retries a send without `steer` if the harness refuses it as busy. With `steer`, the send joins the running turn if the harness supports it, or waits to start a new turn. A send whose session is deleted fails `not_found`, unless its outcome is already known. A scheduled message does not answer open questions or plans. A send that shutdown stops before delivery stays `pending`. Fleet allows at most 100 pending sends per session (`ResourceExhausted`). Use only text and files on disk. Fleet refuses pasted uploads. Fleet returns `id`, `session`, `input`, `options`, `due_at` (ms), `created_by`, `state`, and `revision`. |
| `fleet_scheduled_sends` | `session`, `all`, `limit`, `cursor` | Soonest due first; `pending` and `sending` ones unless `all`. A recurring record shows `every_s`, the next `due_at`, and `last_occurrence` when available. Paged (`next_cursor`). |
| `fleet_scheduled_send` | `id`* | One record; `turn` identifies the attempt or accepted turn, and `error {code, message}` can explain a pending receipt or an outcome. `outcome_unknown` is not retried. |
| `fleet_scheduled_update` | `id`*, `at`, `in_s`, `text`, `expected_revision` | Pending sends only (`Conflict` otherwise, or on a stale `expected_revision`). Text replaces the text; attachments and options are kept |
| `fleet_scheduled_cancel` | `id`* | Pending sends only (`Conflict` otherwise). Returns the cancelled record |

### Delegate prompt

Give `fleet_delegate` exactly one of `prompt` or `prompt_file` (absolute path).
The optional `expect_prompt_sha256` checks the trimmed inline text or the exact file bytes.
The receipt gives `prompt_sha256` and `prompt_bytes`.

### Session tools: model and effort arguments

The delegation tools are injected into sessions, not served by `fleet serve mcp`; their full
arguments are in [delegation.md](delegation.md). If you specify an unsupported effort,
Fleet returns `invalid_request` and lists the accepted levels. A model-only `fleet_session_set`
keeps the current effort without a new check. A delegate retune or restore that changes
the model checks the retained effort against that model.
Fleet refuses the retune if that effort changes after the broker checks it.

| Session tool | Model and effort arguments | Notes |
|---|---|---|
| `fleet_delegate` | `model`, `reasoning_effort` (aliases `effort`, `thinking_effort`) | Effort is inherited from the caller when the delegate runs on the caller's agent and model. The result and `fleet_delegates` rows echo `model` and `reasoning_effort` |
| `fleet_delegate_message` | `model`, `reasoning_effort` (aliases `effort`, `thinking_effort`) | Applied to the delegate before its next run; omitted = unchanged. The result echoes the effective values |

### Result of the waiting tools

`fleet_session_send` (with `wait`), `fleet_session_wait` and `fleet_session_approve` (with
`wait`) return:

```json
{"session": "ses_...", "turn": "turn_...", "status": "completed", "reply": "...",
 "reply_truncated": false, "pending_approvals": [], "detail": "...", "next": "..."}
```

`status` is one of `completed`, `interrupted`, `limit_reached`, `failed`,
`awaiting_approval`, `timeout`, `idle`, or a session state (`stopped`, `parked`, `failed`).
`next` is present when you must act (answer an approval, or keep waiting). Absent fields are
omitted rather than null.

A Claude Code or ACP fork needs a native point from the current conversation.
If a handoff changed the conversation, finish a native turn before retrying the
fork. A write failure can still refuse a checked fork after the old process
exits, even when a handoff can use the stored transcript.

## Import

| Tool | Arguments | Notes |
|---|---|---|
| `fleet_import_scan` | `source` (only `canopy`), `root`, `kinds[]` (`project`, `marketplace`, `plugin`, `skill`, `mcp_server`, `mcp_migration`), `only_new` | Without `root`: the data directories found (`root`, `label`, `counts`). With `root`: `{source, install, items[], notes[]}` |
| `fleet_import_apply` | `root`*, `items[]`* (at most 100), `source`, `attach_worktrees`, `dry_run` | `{source, dry_run, results:[{id, kind, name, outcome, message}], notice}`. `notice` says that plugins can run programs with the person's rights: show it to the person. An id that is no longer in the data directory comes back `skipped` |

Marketplace import prefers agent-plugins source roots over generated copies. An
explicit Claude marketplace list supplies the roots if no source roots exist and
limits additional native Antigravity plugins to listed paths.
A matching generated Claude copy with a native manifest does not replace its
authored source. Name checks ignore ASCII letter case, including checks against
the catalog and the reserved `fleet-tools` name. A marketplace item with
conflicting plugin names fails with a reason in `message`; it does not change
catalog entries from that item.

MCP server items create managed catalog entries with unfilled secret slots; OAuth
keeps public client settings and needs a fresh sign-in. Notes identify omitted endpoint
overrides and credential arguments (unavailable). Tell the user to fill slots or sign in
through `fleet mcp-server`; never fill credentials yourself.

Explicit `mcp_migration` items atomically replace importer-created wrapper plugins,
carrying whole-value placeholders as `env:` references and preserving every enabled
project/session selection. Missing source config (auth unknown), embedded or argument
placeholders are unavailable; `dry_run` leaves catalog and selections unchanged.
Scan `notes` report `mcp-migrations` warnings when the import staging directory is
refused (symbolic link, Windows reparse point, non-local drive, or unreadable path)
and `mcp-migrations/<plugin>` warnings when an individual `canopy-mcp-*` wrapper
directory is symlinked or unreadable and skipped.

## Resources

`fleet://status`, `fleet://projects`, `fleet://sessions`,
`fleet://projects/{project}/worktrees`, `fleet://sessions/{session}`,
`fleet://sessions/{session}/transcript` mirror the read-only tools with the same bounds.

## Server limits (defaults)

Page 50 (max 200); transcript item text 2000 characters (cap 20000); reply 8000
characters; approval input preview 600; wait 60 s (max 600 s). One MCP server uses a small
pool of daemon connections (4, up to 100 concurrent waits each); waits beyond that queue
until a slot frees or their own timeout passes.

## Native consumption

| Tool | Arguments | Returns |
|---|---|---|
| `fleet_session_usage` | `session`* on management MCP, optional on injected session MCP. `cursor`, `limit` | `{total, recorded_turns, reported_turns, turns: {items, next}}`. Each item has `turn`, `started_at`, `ended_at`, nullable `usage`, and `outcome` if the turn has a known end (absent does not mean completed). Each usage has nullable `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `reasoning_tokens`, `model`, `effort`, `context_tokens`, `context_window`. `input_includes_cache` and `output_includes_reasoning` describe overlap. Claude/Codex report false/true after normalization. Generic ACP keeps native counts and reports null flags. Totals exclude inherited fork history. A total counter is unknown if any recorded turn lacks it. |
