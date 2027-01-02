---
name: fleet-mcp
description: >-
  Use when you can call fleet-rs through MCP tools such as `fleet_session_send` or
  `fleet_delegate`: to connect an MCP host to fleet (`fleet serve mcp` over stdio or HTTP),
  to run and steer coding-agent sessions in git worktrees (`fleet_session_create`,
  `fleet_session_send`, ...), to hand work to other agents with the delegation tools
  (`fleet_delegate`, `fleet_delegate_output`, ...), or to import from Canopy
  (`fleet_import_scan`, `fleet_import_apply`). Load it before calling any fleet tool
  you have not used yet.
---

# Driving fleet through MCP

fleet is a meta-harness: a daemon (`fleetd`) runs coding agents (Claude Code, Codex,
ACP agents) across many git worktrees. You reach it through **two different tool
surfaces**. Know which one you have:

| Surface | Who gets it | What it is for | Tools |
|---|---|---|---|
| **Management server** (`fleet serve mcp`) | any MCP host you register it with | projects, worktrees, sessions, turns, approvals, questions, import | 46 tools, below |
| **Session tools** (injected by the daemon) | every session fleet itself runs | delegating to other agents, messaging peers, tracking the worktree base, focused responses | 11 tools, [references/delegation.md](references/delegation.md) |

Inside a fleet-run session the session tools appear automatically (Claude shows them
as `mcp__fleet__fleet_delegate`). The management tools exist only if the host was
configured with `fleet serve mcp`. **`fleet_sessions` is the one name on both surfaces, with
different arguments**: the management one filters by project/worktree/harness/state,
the session one takes `scope` (`project`, `tree`, `children`). Both accept optional
`interrupted: true` to list only sessions interrupted by a daemon shutdown, a crash or a usage
limit; this requires a `fleetd` with the `sessions.interrupted` feature. Interrupted records
expose `at`, `cause`, `mid_turn`, `resume_error` and `limit` when present. Check the schema you
were given.
Restart continuations wait up to 30 seconds through a definite native Busy refusal;
failures retain `resume_error`. Per-session `restart_resumed`, `restart_continued`, and
`restart_resume_failed` notices and daemon logs report the outcome and failure reason.
While Fleet must still continue a cut turn after a restart, it refuses an agent's message to that
session at once with `conflict`. In the first moments it refuses this for each parked session,
because it does not know the cut turns yet. Nothing was sent, and Fleet does not send it later:
send it again in a minute. The hold ends 5 minutes after the start of the recovery at the latest.
Scheduled sends, and queued mail for a live session, wait during the hold and then go by their usual
rules, without a notice about the hold. `fleet_send_message` with `wake: false` to a parked session,
or to a parked delegate, holds the message for the next turn. A person's message is not held.

A usage or rate limit can also stop a turn. Its interruption has `cause: usage_limit` and
`limit: {kind, resets_at?}`. `kind` is `account`, `rate` or `unknown`. `resets_at` is Unix
seconds, absent when the reset is unknown. For native Antigravity stops detected from
assistant text, the last turn's reason names that source and the provider reset time
in UTC. This is not a retry time. It remains visible even if the retry is cancelled.
When enabled, Fleet schedules a retry shortly after the reset.
When the reset is unknown, it retries on a ladder: 5, 10, 20 and 40 minutes, then every 60
minutes (each with a small per-session offset). At daemon start, fleet does not resume a
usage-limit stop at once. The pending retry is cancelled (`superseded`) when the session moves
on, for example when a person resumes it or sends it a message. To filter by cause, use
`interrupted_cause` (`shutdown`, `crash` or `usage_limit`). Use
`fleet_sessions_resume_interrupted` to act on interrupted sessions.

For a shell instead of tools, use the `fleet-cli` skill; both talk to the same daemon.

**Never stop, restart or upgrade the Fleet daemon. Ask the person.** A restart cuts the
running turns of every session, also of other agents. This holds as well when an error text
or a notice says "restart fleetd". Only a daemon that you started yourself in another root
(`FLEET_HOME=$(mktemp -d)`) is yours to stop.

## Built-in fleet skills

`fleet-tools` ships with fleetd and contains these `fleet-cli` and `fleet-mcp`
skills, including their references. It is in `fleet plugins` (the catalog) and
in the GUI plugin list, **off by default**. Enable it with
`fleet session new ... --plugin fleet-tools`,
`fleet session plugins <ses> --enable fleet-tools`, or
`fleet project plugins <project> --enable fleet-tools` for new sessions.
Fleet has no global default plugin selection.

Claude exposes `/fleet-tools:fleet-cli` and `/fleet-tools:fleet-mcp`; Codex
exposes `$fleet-tools:fleet-cli` and `$fleet-tools:fleet-mcp`. ACP receives the
same plugin where its adapter supports plugins (`claude-agent-acp`, and
`antigravity` as copied skills; `agy` loads no Claude commands, hooks or
agents and reports them in a `plugin_warning`); other adapters report
`plugins_unsupported`. Enabling the skills does not add MCP
servers or change which tools the session may call.

After upgrading and restarting fleetd, the catalog uses the skill text embedded
in that build. Existing selections are preserved and resumed sessions receive
the new roots through the normal plugin transition. Update fleetd to update the
built-in; it cannot be removed or replaced by a folder or marketplace plugin.

In a Codex worker brief, invoke an enabled plugin command as a skill, for
example `$ud-git:open-pr`. No plugin file path is needed. If a skill already
has that name, use the command's suffixed name from `fleet session commands <ses>`.

## Mental model

`project` (a repository) → `worktree` (a checkout, isolated branch) → `session` (one
agent conversation; states `starting`, `idle`, `running`, `awaiting_approval`, `parked`,
`stopped`, `failed`). Ids are strings you copy from results: `prj_...`, `wt_...`,
`ses_...`, `req_...`. Never invent or shorten them. Harnesses: `claude`, `codex`, `acp`
(`agent: "antigravity"` is the Antigravity CLI, `agy acp`). The daemon registers the built-in
Antigravity preset by default without making it the default choice. The old
`default_agent = "antigravity"` key cannot select the automatic preset by itself.
An explicit `[acp].agents` list replaces the default list; a list with only
the preset makes it the ACP default.
Set `[antigravity] enabled = false` to disable the built-in
preset even if the list names it. A same-ID custom entry still replaces it.
Antigravity behaves like the other harnesses for agents. By default, agents
can open, resume, delegate to and wake Antigravity sessions. `[antigravity]
delegates = true` is the default. Set `delegates = false` to opt out of agent
launches and control cost and quota. A refused restart leaves the session open.
Refused agent feedback on a live plan leaves the plan unchanged. A refused
notice stays unread and does not retry. A successful keyed create can still
return its recorded result without starting a harness. The setting does not
restrict a verified person's choice or ordinary turns on an already-open
harness. See "Named limits of `delegates = false`" in `docs/ARCHITECTURE.md`
for the limits of this opt-out. A generic delegate does not inherit the
auto-registered preset. It uses the configured ACP default or needs an explicit
agent. Section 6 of the [Antigravity terms](https://antigravity.google/terms)
permits unmodified `agy` over ACP. `agy` signs in directly; Fleet never handles
the credential. The account-proxy routes and telemetry stay opt-in.
`[antigravity] auto_resume = true` is the default. The usual startup recovery
and automatic usage-limit retry policies apply. Set `auto_resume = false` to
leave interrupted sessions parked with a note and disable automatic usage-limit
retries. A person can still resume manually. An automatic continuation or
scheduled retry still needs `delegates = true` if it must open Antigravity.
`fake` (scripted echo, for tests). Permission modes: `ask`, `accept_edits`, `plan`,
`full_access` (MCP spells them with underscores, the CLI with hyphens). A new Antigravity
session that names no model keeps the model the agent reports when it starts, and the session
shows it. A session with no model after a reset is refused until a model is chosen; if the
restart a reset needs is blocked (background work, no resume), the send is refused (`Conflict`).
Before every send (up to 4 s) it sets the session's model and effort and checks the agent's
answers, also after a resume. When the agent does not confirm them, the send is refused (`Unavailable`, with a
`prompt_refused` error notice), nothing is sent, and the session keeps the chosen model and
shows the model the agent runs. Every later send is refused until the person chooses a model or
effort again with `fleet_session_set` (the same model again is fine) and the agent confirms it;
a choice made while the session is parked is confirmed when it opens again. If a send reports
that the daemon is still saving the confirmed choice, wait for the save and retry the send.
The person does not need to choose again. An agent's
`fleet_session_set` of the model or effort, a reset included, is refused then (`Conflict`). A
restart keeps the refusal. If the agent never answers, its process must exit or be restarted
before a choice can be confirmed. Such a session takes no mid-turn message (`steer: true` is
refused): send it again when the turn ends. Its compaction is refused (`Conflict`) while a model
or effort change that needs a restart is pending: send a message first.

## Tracked worktree base

Read with `fleet_worktree_get_base` (`worktree` id), or the session-bound
`fleet_get_base_branch` (no arguments). Both return `{worktree, base_branch,
effective_base}`: tracked override and resolved diff base (nullable).
Set an existing ref with `fleet_worktree_set_base` (`worktree`, `base_branch`)
or session-bound `fleet_set_base_branch` (`base_branch`); `clear: true` removes
the override and uses the project default. Supply a nonempty `base_branch` or
`clear: true`; an omitted or null branch alone never clears. Session tools
accept no session, project or worktree ids: fleet binds scope server-side.
For stacked, phase or feature work on a nondefault base, and PRs targeting a
nondefault base, set the tracked base and use the read tool to inspect it.
Management calls require the `worktree.base_branch` daemon feature.
Creation and set use the same canonical full ref (short names prefer origin).
Choosing the resolved default ref clears the override; explicit local refs
stay tracked while origin supplies the default. The checked-out or rebasing
local branch is refused; detached checkouts may compare their former branch. An explicit named `base_ref` at creation initializes
tracking; raw commit IDs and revision expressions such as `main~1` do not.
A missing tracked ref keeps its choice and falls back to the
project default until it exists again. Worktree listings include `base_branch`
when an override is tracked.

## Connecting

stdio (the host launches it; the daemon is started on demand):

```bash
claude mcp add fleet -- fleet serve mcp           # Claude Code
# Codex, ~/.codex/config.toml:  [mcp_servers.fleet]  command = "fleet"  args = ["serve", "mcp"]
```

A non-default data root: `fleet --home DIR serve mcp` in the args, or `FLEET_HOME` in the
server environment. `fleetd` is found next to `fleet`, on `PATH`, or at `$FLEETD_BIN`.
Start the CLI server with `--no-start` or `FLEET_NO_START=1` to require an
existing daemon on tool calls and reconnects.
On Windows, starting `fleetd` requires `FLEET_WINDOWS_DAEMON_PREVIEW=1` (development preview; not all Windows checks are complete).
In stdio mode stdout carries only the protocol; diagnostics go to stderr.
Tools that bind an account, change credentials or traffic routing, load code into the
person's sessions (`fleet_import_apply`, dry runs included), or stop the daemon are the
person's alone: fleetd refuses them to an agent session and to the HTTP endpoint with
`Unauthorized` and words that say to ask the person. Do not work around it.
Managed MCP server sign-in is one opt-in exception, and it has no MCP tool: when the
person sets `[mcp_servers] agent_sign_in = true` in fleetd's `config.toml`, an agent
session may run `fleet mcp-server login <name>` from its shell when the person asks.
fleetd must identify the local agent session by its session ID. It must also
verify the process tree from the caller to the session's harness root.
fleetd refuses sign-in if it has only a session credential or if the ancestry check fails.
The person still approves in the browser. fleetd audits each call with the session
and the server. Sign-out and every other person-only action stay the person's, and the HTTP
endpoint and Remote Control are still refused. Never turn the setting on yourself.
Claude loads updated managed stdio MCP configuration at its next open. Until then, it keeps the running servers after catalog removal, credential clearing, or a per-session disable.
Claude skips managed HTTP MCP servers at every open, including after an OAuth token refresh.
The separate CLI command `fleet run mcp` lists permitted managed stdio names and static readiness only.
Fleet refuses the list when the session starts to close.
It requires an identified, dedicated local Claude session on macOS or Linux with Fleet tools and full access.
The session selection and revision at open must match an operator rule and the current catalog revision.
No rule means an empty list. Server hints do not grant access. The list starts no server and adds no MCP tool.

Autonomy limits apply to these tools too. An agent may send to, steer, schedule a send for,
or change the settings or endpoint of another session (`fleet_session_send`,
`fleet_session_steer`, `fleet_schedule_send`, `fleet_session_set`, `fleet_session_endpoint`)
only if that session runs with no more autonomy than the agent: modes rank `plan` < `ask` <
`accept_edits` < `full_access`. It cannot create, resume or fork a session into a mode above
its own floor (`fleet_session_create`, `fleet_session_resume`, `fleet_session_fork`).
Otherwise fleetd refuses with `Unauthorized`: ask the person. A change with
`fleet_session_set` is checked again right before it takes effect, and a refusal leaves the
settings as they are. If your own permission fell, ask the person; any other refusal says
itself what to do. An agent can update its
own pending sends (`fleet_scheduled_update`) from the original process or, once that
process stops serving it, from the same session after resume. The target must still
be within reach. It can cancel (`fleet_scheduled_cancel`) sends its session tree scheduled.

Inside a fleet agent session (`FLEET_SESSION_CREDENTIAL` is set), `fleet serve mcp`
never starts the daemon of the data root that session came from. If that
daemon is down, the server fails to connect, saying the person must start
fleet: ask them, and do not start it yourself. The daemon knows which session
a stdio server runs for from its process tree and the credential, whatever its
`--home` or the token file say. The HTTP endpoint's callers are unverified.
The HTTP endpoint is for reading, and for sending to and controlling sessions in `plan` mode;
when the person needs all rights, use `fleet serve mcp` over stdio.

Claude and Codex tool shells get `FLEET_SESSION_ID` as a hint for seat-bound
tools. Authentication uses the session credential. ACP provides the hint only
in dedicated adapters with a session credential.

HTTP (loopback only, bearer token). Either the daemon serves it permanently
(`[daemon.mcp_http] enabled = true` in `$FLEET_HOME/config.toml`; URL in `fleet status`,
token in `$FLEET_HOME/run/mcp.token`), or run `fleet serve mcp --http` (`--addr`, `--token-file`),
which prints the URL (`http://127.0.0.1:PORT/mcp`) and the token file and runs until
interrupted:

```bash
claude mcp add --transport http fleet URL --header "Authorization: Bearer $(cat TOKEN_FILE)"
```

Requests need `Authorization: Bearer <token>`; non-loopback `Host`/`Origin` are refused.
Run `fleet serve mcp --help` for examples for each host.

## Management tools

Read-only (safe to call freely):

- `fleet_status` - daemon health and counters, plus daemon-wide GitHub PR poller
  authentication, tracked branch count and quota when available.
  Its running count can be zero before an accepted turn starts. Use
  `fleet_session_send` with `wait: true` to wait for the turn that the send accepts.
- `fleet_harnesses` - harnesses, their models, and the reasoning efforts each accepts.
  An agent with `unavailable_reason` cannot start. The field is absent when the daemon
  does not report a problem. A missing `agy` or unsafe Antigravity home affects only that preset.
  An Antigravity agent with endpoint routing reports separate `routed_catalogs`.
  In `fleet_harnesses`, an ACP agent or endpoint route can include `select_options`.
  Each option lists its choices and can include a default.
  Fleet omits `select_options` when the list is empty.
  Fleet can omit learned route rows or select options near the wire frame limit.
  For one extra ACP option, pass `select: {id, value}` to `fleet_session_create`.
  MCP does not take select together with an initial prompt.
  Use the exact option ID and value ID from the selected route, not the names.
  For custom agents with `catalog_command`, the first read can start discovery.
  If the route lists no choices, list again once.
  If it is still empty, open a session on that route without `select`.
  An extra choice works with `require_model` but cannot replace the primary model.
  Fleet checks the value before the first prompt. After resume, Fleet cannot promise the value.
  To change or clear the choice, create a new session.
  The built-in Antigravity preset reports `reasoning_effort: true` before Fleet learns
  the model levels. The model rows list levels only after Fleet learns them.
  Call it before choosing `model` / `effort`. Note: by default fleet-run Claude agents
  load no setting sources, so they ignore the repo's `CLAUDE.md` and `.claude/skills`.
  There is deliberately no MCP tool to change that (it decides which hooks and permission
  rules every later Claude session loads); the user chooses it in the app or with
  `fleet harnesses set claude --setting-sources ...`. The same goes for the agent limits
  (delegation depth and concurrency, prompt sizes, message rate): the user sets them in
  the app's Settings > Limits or with `fleet daemon limits set`; see
  [references/delegation.md](references/delegation.md#limits).
- `fleet_projects` - registered repositories (paged).
- `fleet_worktrees` - worktrees with git status (branch, ahead/behind, dirty), `git.diff`
  (lines and files added or removed, committed and uncommitted), `label` when
  named, `group: {id, label}` when grouped, and cached
  `pull_request` details when known; optional `project`.
  `untracked_capped: true` marks the uncommitted counts as a lower bound. An
  untracked limit or a failed uncommitted scan with no previous counts can cause this.
  The optional `diff_provenance` field identifies the resolved base and the commits for the
  cached committed counts. It can appear before `git` status is available.
- `fleet_worktree_groups` - groups for a project in navigation order, with color, retain flag,
  and worktree count. Group labels are at most 80 characters and unique per project,
  case-insensitively; a project has at most 100 groups. A non-retained group disappears when
  its last worktree leaves.
- `fleet_worktree_scan` - read-only `git worktree list` of the project's own repository.
- `fleet_worktree_hints` - advisory snapshot of fleet-owned checkout paths and their state
  (`live`, `recyclable`, `surplus`, `busy`, `failed`, `unknown`); optional `project`. Only a
  complete, unfiltered answer shows that a path is gone. Revalidate before deleting anything.
- `fleet_sessions` - find sessions (filters: `project`, `worktree`, `harness`, `states`,
  `title_contains`, `parent`, `top_level`, `include_hidden`, `interrupted`,
  `interrupted_cause`). Set `interrupted: true` to list only sessions interrupted by shutdown,
  crash or usage limit. `interrupted_cause` (`shutdown`, `crash`, `usage_limit`) lists one
  cause and implies `interrupted`; any cause needs the daemon feature `sessions.usage_limited`.
  Those rows include `interrupted: {at, cause, mid_turn, resume_error?, limit?}`; this requires
  the daemon feature `sessions.interrupted`.
- `fleet_session` - one session; includes `pending_approvals` when it is awaiting approval,
  `background` while its agent has background work running, and `last_turn` when the last
  native turn did not complete (see below). `dispatch_blocked` is the reason Fleet refuses sends.
  `dispatch_unconfirmed` is the turn ID of a dispatch Fleet could not confirm and will not
  replay. A permanent block says `process exit not confirmed; the local person can
  preview dispatch repair`. Do not retry or try to clear it from an agent.
  `stale_legacy_owner: true` means the daemon could not
  prove that this session's old execution ended. The fence keeps any delegate slot charged.
  Only a person can release it by stopping that session.
- `fleet_session_transcript` - paged history, newest last; a turn that failed or was
  interrupted is a `turn_end` item where it stopped (`status` the outcome, `text` the reason).
  A label change is a `session_labels` item. Session rows include the current
  `labels` map. The map is `{}` when the session has no labels.
  A focused response (an agent's reply sent for Focus Mode) reads as an assistant message
  whose text starts with a bold `Focused Response` line.
- `fleet_session_wait` - wait for a running turn to end or need an approval. On an idle
  session whose last turn did not complete it returns that outcome (`failed`, `interrupted`,
  `limit_reached`, with `detail`), not a bare `idle`. A session that is starting with
  nothing to run returns `idle` once it is.
- `fleet_import_scan` - what Canopy holds and what fleet already has (read-only).

PR results come from one daemon-wide poller and are cached for Ready, branched worktrees
in GitHub projects. `fleet_status` reports GitHub auth, tracked branches and quota. With
no token, the poller makes no GitHub requests; run `gh auth login`. There is no MCP refresh
tool; `fleet wt refresh <wt>...` requests an interactive refresh through the daemon.
Losing authentication clears cached PRs until the daemon can fetch them again.

Create and change things:

- `fleet_project_add` - register a repository by absolute `path` or git `url`. Fleet refuses
  a `url` with a password, a token, a query or a fragment: the person signs in with Git first.
  Answers show `***` in `url` in place of a password, a query, a fragment or an `https://`
  user name. With an `@` only after the host you see `https://***`. Do not clone from or send
  back such a `url`: Fleet refuses it as input. If a step needs the full address, ask the person.
  On Linux and macOS, a remote `url` can also be a plain absolute path or
  `host:repo`. On Windows, pass a local checkout in `path`, or use an unencoded
  local `file:///X:/...` or `file://localhost/X:/...` URL in `url`; Windows
  refuses plain drive, UNC, device, and `file:` (without `//`) values in `url`.
  Fleet refuses plain relative paths (`repo`, `./repo`, `../repo`) and `~` forms
  (`~/repo`, `~user/repo`). Every existing local or `file://` candidate must
  stay outside Fleet's home and run directories, even if Git would not use it.
  This includes `.git` entries and Git and common directories. On Windows, local
  paths, seeds, and local `file://` targets require non-removable local drives
  (`DRIVE_FIXED` or `DRIVE_RAMDISK`) before and after canonicalization; Fleet
  walks components without following reparse points before canonicalizing and
  accepts only symlink and mount-point targets that stay on non-removable local
  drives (UNC, device, volume-GUID, removable, remote, and unknown
  name-surrogate targets are refused). A missing pointer target counts as
  absent. A stored seed can still supply the mirror on retry.
  A pointer file read error always fails the path check. Fleet ignores a
  `commondir` parse error only outside a `.git` entry in a candidate directory
  without a Git-like `HEAD`. If Fleet refuses a new seed, the add or import
  item fails without a URL clone. If Fleet refuses a stored seed on retry
  or restart, it tries to clone the URL. That clone can fail.
  The add tool does not switch sources. A source switch requires a ready
  project and a URL, not a plain path. New `file://` URLs get the same checks.
- `fleet_worktree_create` - a new owned worktree (waits until ready by default; on Windows, the worktree path must stay within 200 characters).
  Optional `group` puts it in a group by id or label; an unknown label creates the group.
  Checkout uses the one-hour git budget shared with clone/fetch/mirror seeding.
  Failure, timeout, and cancellation roll back the partial checkout, initialization
  registration, and only a newly created, unchanged, unused branch. Retrying a
  missing path or its existing `branch` recovers initialization debris; omit
  `base_ref` when reattaching a retained branch. Existing paths and deliberate
  locks are refused; cleanup failures are reported. A missing checkout that can
  still hold work is refused, too: ask the person. If a failed worktree reserves
  the requested `slug`, retry with another slug or use `fleet_worktree_remove`
  with the ID from the conflict to remove the failed worktree first.
- `fleet_worktree_attach` - track existing worktrees of the user's repository (`paths` and/or `all`).
  If a start is refused with `Fleet can't use the worktree folder ...`, check that the folder is
  there, that it is still a worktree of its project and that Fleet may open it, then try again.
  The refused start makes Fleet look at the folder again: give it a moment. No refresh is needed.
- `fleet_worktree_label` - set a worktree's `label` (a name for people, shown instead of its
  branch) or `clear` it. Fleet metadata only: the branch and the checkout are never touched.
- `fleet_worktree_group` - put a worktree in a group by id or label (an unknown label creates
  it), or remove it from its group with `clear: true`. Give exactly one nonblank `group` or
  `clear: true`.
- `fleet_worktree_group_update` - create a group or change its `label`, `color`, or `retain`.
  Rename only an existing group. Colors are `neutral` or `categorical_1` through
  `categorical_6`. Labels are at most 80 characters and unique per project, ignoring case;
  at most 100 groups fit in a project. A non-retained group disappears when its last worktree
  leaves.
- `fleet_worktree_group_move` - move a group before or after another group or an ungrouped
  worktree. The moving group accepts an id or label; an anchor is a worktree id, group id, group label, or
  worktree slug or label (a name matching both a group and a worktree is refused: use an id).
- `fleet_worktree_recycle` - mark a finished owned worktree recyclable (`undo: true` clears the
  mark). Refused while sessions are live, changes are uncommitted or a file that Git ignores lies
  directly in the main folder, unless `force`, which stops the sessions (only with the word of the person). Recycling resets nothing. Requires the `worktree.reuse` daemon feature.
- `fleet_session_create` - start a session (optionally with a first `prompt`).
  Use `fleet_delegate` for delegation. Pass `disable_native_subagents: true` to
  block native subagents, or `false` to leave the harness's tools alone. Omit
  it to inherit `disable_native_subagents` from Fleet's `config.toml`:
  `[codex]` defaults to `true`; `[claude]` defaults to `false` for plugins
  that need `Agent`, `Task` or `Workflow`. The override applies at launch and on reopen,
  never to a running session.
  `true` survives all handoffs. A harness without native subagents drops `false`.
  Use `worktree` for project membership. A session started with `cwd` has no project
  even inside a registered checkout. Its session tool `fleet_sessions` needs
  `scope: "tree"` or `scope: "children"` instead of the default `project`.
  A projectless `cwd` inside a fleet-owned checkout inherits its project plugin
  and disabled-skill defaults, not project membership or managed MCP defaults.
  Omit `plugins` to inherit the project's plugins and disabled skills. Set it
  only when the user, task or brief requests a per-session override. Use only
  names already installed in the catalog, never paths or URLs. This tool does
  not install or fetch plugins. `plugins: ["fleet-tools"]` enables only that
  plugin (`fleet session new --plugin fleet-tools`); `plugins: []` enables none
  (`--no-plugins`). Either list clears inherited skill exclusions for this
  session without changing managed MCP server choices or project defaults
  (`fleet project plugins` is owner-only). Claude gets the hooks of its plugins
  and can run them with your user's rights. Codex and sessions of the
  built-in `claude-acp` preset also get the hook files, but Fleet does not know
  whether they run them.
  Antigravity and other ACP agents get no hooks. Fleet strips plugin MCP
  server declarations from effective plugin roots.
  For `harness: "acp", agent: "antigravity"`, a standalone create accepts `effort`
  before Fleet learns the model levels. If Antigravity does not offer the level,
  the tool returns an error before any prompt.
  A keyed create requires a verified caller. Only the original caller and request
  can replay a stored result. A session credential alone does not verify the caller.

  Custom ACP agents with `required_account_proxy` need an Anthropic proxy
  `default_profile` for this tool. It has no `endpoint` argument.
  The ri preset (`harness: "acp", agent: "ri"`) and custom agents with
  `permission_modes = ["full_access"]` support only
  `permission_mode: "full_access"`. Fleet uses that mode when the field is
  omitted, subject to the caller's permission floor.
  Use `fleet harnesses --json` where CLI access is available to inspect
  each ACP agent's permission modes.
  If the agent lists one mode, an explicit request for a different mode
  returns `InvalidRequest` without launching the agent.

  To enable the ri preset, set `[ri].binary` to the absolute path of the ri
  executable. It applies after the person restarts Fleet. Fleet launches the preset from that path and
  passes endpoint credentials only to the configured executable. ri requires a
  gateway route for OpenAI Chat endpoints with static headers.
  The ri preset is experimental. Do not set `[ri].binary` for a routed endpoint yet.

  Setting `[ri].binary` adds ri to the configured ACP agents. If a request
  omits its agent, Fleet uses `[acp].default_agent`. If `[acp].default_agent`
  names an unknown agent, `fleetd` warns and ignores it in two cases: no ACP
  agent is registered and `[ri].binary` is unset, or `[acp].agents` is unset
  and no custom ACP agent is configured (the Antigravity preset does not count
  in the second case). In every other case `fleetd` refuses to start.
  Fleet ignores a default that names the
  automatically registered Antigravity preset; list Antigravity in `[acp].agents`
  to make it the default. Without an explicit default, Fleet uses the sole
  configured agent, excluding the automatically registered Antigravity preset.
  When adding ri creates multiple choices, name the agent
  in the request or set `[acp].default_agent` to keep your previous default.
- `fleet_session_send` - send a message to an idle, parked or stopped (if it can resume) session; `wait` to get the reply; `attachments` to attach files by absolute path. `if_state` restricts delivery atomically. For Claude, Codex, and ACP agents that advertise steering, `steer: true` adds guidance to the running turn. A send from an agent (and a scheduled send an agent made) is not the user's: it does not reopen a stopped session (`Conflict`; use `fleet_session_resume`) and does not settle the target's open questions or plan.
  The first prompt and later sends use the same file checks. Protected stores cannot be attachments or local file references. Linux attachments must be on a supported data filesystem. On Windows, upload staging, attachment delivery, local file references on local drives, and cleanup sweeps are supported (UNC, device, and non-local drive paths are refused with `InvalidRequest`), while scheduled sends with attachments return `Unsupported`.
  File attachments and local references must not name a multiply linked regular file. An external attachment cannot come from another registered checkout.
  Without full access, a caller cannot attach a file by path. Write the path into the text, or the person can attach the file in the app or with the CLI. An HTTP MCP client is such a caller. Such a caller can attach again only a copy that Fleet stored for the receiving session. The refusal is the same if the file does not exist.
  Claude and ACP sessions read the image bytes that Fleet checked.
  A Codex session gets an image by file path, so an image that is swapped after the check can be read.
  Configured credential stores are protected too. A refusal for a protected source does not identify the file or say whether it exists.
- `fleet_session_steer` - add guidance to a running turn. Claude and Codex support it. When too many steers wait (Claude: eight), the next one is refused as "not sent": send it again later. An ACP agent that advertises steering support at initialization takes one steer per running turn. Other ACP agents, and the Antigravity preset, return `Unsupported`. For them, wait with `fleet_session_wait` or interrupt with `fleet_session_interrupt`, then use `fleet_session_send`. The broker can queue eligible peer messages through `fleet_send_message` for delivery after the turn ends.
- `fleet_schedule_send` - send a message to a session later (`at` or `in_s`); it goes
  through `fleet_session_send`'s path when due. See "Scheduled sends".
- `fleet_scheduled_sends`, `fleet_scheduled_send` - list scheduled sends (pending, or
  `all`), or get one. A listed item with `error.code` `unreadable` stands in for a record that Fleet cannot read; get, update and cancel fail for it.
- `fleet_scheduled_update`, `fleet_scheduled_cancel` - move or re-text a pending send, or
  cancel it.
- `fleet_session_approve` - answer a pending approval or question. An agent cannot answer
  requests for its own session (any session in its process tree); it answers another
  session's only from `full_access`, and only when that session is within its reach. An
  answer is checked again when a running session takes it. A refused answer leaves the
  approval open: ask the person, or try again if the refusal says so. A first answer
  that opens a stopped session is also compared before the agent starts. The same
  holds for `fleet_session_answer`.
- `fleet_session_answer` - answer a pending request of kind `questions` (the agent's
  questions), question by question.
- `fleet_session_set` - change a session's model, reasoning effort, speed or permission mode,
  or queue a harness handoff (`harness`, `agent`, `force`, `stop_tasks`, `cancel_handoff`).
- `fleet_session_endpoint` - switch a supported conversation to an endpoint profile or native sign-in.
- `fleet_session_park` - release the agent process, keep the session resumable. The next
  message resumes with the recorded auth, including native sign-in; harness defaults are
  not selected again. If Codex does not confirm the thread unload within 2 s,
  the session still parks and other sessions on its shared app-server keep
  their turns. Until that old process confirms the unload or stops, a resume
  or fork of the session waits (up to 60 s) and then fails with a retryable
  `unavailable` error: retry later. This holds across a daemon restart while
  the old process still exists. If the session was the last one on that
  app-server, the park waits for it to stop; if fleet cannot confirm the
  stop, the park fails and the session becomes `failed`.
  If an agent job prevents park, the conflict names the job ID. Wait for the
  job to exit, then retry. At the time limit, Fleet tries to stop the job.
  An authorized caller can use `fleet_session_stop` to stop the whole
  session and request that its jobs stop.
- `fleet_session_interrupt` - stop the running turn; the session stays usable.
- `fleet_session_resume` - bring a stopped session back with no turn sent. If no model
  choice blocks open, its agent starts on the same conversation with its selected auth. It clears any
  interruption record without sending a continuation. Refused, with the reason, if it cannot resume. `scope:
  tree` also reopens stopped delegates, as parked (lazy). `refused` names those that it cannot
  reopen, and each failed one: only the person can resume that, one by one.
  During session start or resume, Fleet can retry a Claude or Codex spawn once
  if the program file is missing.
  If the file is still missing after the retry, Codex returns an internal
  error (`a file needed to start ... was missing`).
  After its retry, Claude returns an internal error (`failed to launch ...`)
  if the file is still missing.
  If Codex cannot find the program before the first spawn, it returns a
  retryable `unavailable` error without a retry.
  When a person sends a plain message to an idle Codex session, Fleet checks
  whether the session's configured program now resolves to another program
  file. If it does, the session shows one `harness_install_stale` warning per
  live generation and keeps its process: Fleet does not renew it automatically.
  To use the current install, call `fleet_session_park`, then send a message or
  call `fleet_session_resume`. A missing or unreadable program counts as no change.
  A load-only ACP adapter must confirm the saved conversation exists before
  loading it. A refusal leaves the saved binding and prior state in place.
  `next` gives the next step for a guarded model choice. Wait for agent confirmation,
  restore, settlement of a timed-out request, or a live save. Choose a model or effort
  only when the reply requests a choice. If it requests reaffirmation, call
  `fleet_session_set` with `reaffirm_model_choice` set to the displayed revision.
  This saves that exact pair without opening the agent or sending a message. If the
  revision changed, call resume again to read the current candidate.
  Optional `model_choice_state` is `choice_required`, `parked`, `consuming`, `restoring`,
  `timed_out`, `pending_confirmation`, `orphaned`, or `confirmed`. For `orphaned`,
  `model_choice_candidate` contains `revision`, `model`, and `reasoning_effort` (unset
  settings are `null`). It shows the latest saved intent if there was a replacement.
  `model_confirmation_pending: true` means a live save is in progress. The optional
  `model_hold` object can include `chosen: true` for a saved parked choice. An absent
  `chosen` means false. `model_held` lists only newly reopened descendants that need a
  choice. `model_reaffirm` lists newly reopened descendants that need reaffirmation.
  Each entry has a `session` and a `candidate` with `revision`, `model`, and
  `reasoning_effort`. Call `fleet_session_set` for that session with
  `reaffirm_model_choice` set to the candidate's `revision`. A refused send has no
  started-turn payload.
- `fleet_sessions_resume_interrupted` - act on interrupted sessions. Give exactly one of
  `sessions` (ids) or `all: true`; `cause` (`shutdown`, `crash`, `usage_limit`) selects only
  sessions with that cause (an id with another cause fails). Any `cause` needs
  `sessions.usage_limited`. The request checks reach and permission for each row. Shutdown and
  crash resumes wait for the worktree index if the daemon is still loading it. Requests that
  select only usage-limit sessions do not wait for the index. The request returns `resumed`,
  `continued`, `queued` and `failed` (id and reason). With `continue: true`, the request asks
  Fleet to continue selected sessions that a shutdown or crash interrupted mid-turn.

  During recovery from a daemon shutdown or crash, Fleet opens the harness for an eligible
  idle Antigravity delegate. Fleet sends no continuation to that idle delegate, regardless
  of the continuation setting. The delegate stays parked while a session above it is stopped
  or missing. If a session above it failed, Fleet does not open it at daemon start, but this
  tool can.

  For a usage-limit row with `continue: true`, the request reopens no session and starts no harness.
  Fleet schedules a separate send with fixed continuation text and the same stop guard. The caller
  owns this send. The first send is due now. Each next send is due 10 seconds after the previous
  one. The automatic retry stays unchanged. Fleet reuses a pending send only when the same caller
  created it and its text is still
  the fixed continuation text. The first of the automatic retry and separate send to run clears the
  stop. Fleet cancels the other as superseded. `queued` lists these rows. Each send later uses
  normal scheduled-send dispatch with `System` provenance and the idle-or-parked check. With
  `continue: false`, Fleet clears a usage-limit record and cancels its retry without reopening
  the session. See the note on usage limits above.
- `fleet_session_fork` - start a new session from a settled session's history, beside
  it in the same worktree; it ends idle, titled `<title> (fork)`. Refused, with the
  reason, mid-turn, with no history yet, or when the harness cannot fork.
  If Fleet cannot read a stored origin map, the fork keeps an external mark even after repair. A new local session does not get this mark. Until Fleet can read the map, new local sessions cannot read live GitHub pull requests through Fleet either.
  The new row inherits the source's current `labels` map. The copied transcript
  omits all source `session_labels` items.
  A repaired source is refused with `Conflict`: MCP cannot fork it. A verified
  local person can use `fleet session fork <session> --fresh-history` to start
  without inherited history.
  Fleet checks the source's endpoint and native sign-in choice after admission.
  The fork uses the lower of the mode copied before admission and the source's mode after admission.
  If the source gets a lower mode after that and before the fork is ready, Fleet refuses the fork; try again.
  A higher mode that only the agent reported does not count.
  An explicit native choice takes precedence over a stored endpoint. Fleet does
  not add a default endpoint to a native source.
  Claude Code forks at the recorded native point.
  ACP can fork only when no input is queued or running and the recorded point is still
  the latest native point. Otherwise it returns a retryable error with the reason.
  For Claude Code and ACP, if the last turn has no native point, finish a new native
  turn before retrying. A legacy itemless turn with no recorded sequence can prevent
  an exact copy. Codex uses the harness's current thread history, without a pinned turn.
  Fleet refuses a Codex fork while source compaction history is unreconciled.
- `fleet_session_compact` - compact a top-level session's conversation in place to free
  context; it keeps its id, worktree, delegates and pending approvals. Claude and supported
  ACP agents run it as a turn,
  now when idle, else when the running turn ends: pass your own session id to compact
  yourself at a task boundary (do not wait on it from your own turn: the reply then has
  `own_session: true` and a `warning`). A queued compaction that cannot start ends its
  turn `failed` after a `compact_skipped` notice. While it runs, steers into it are
  refused, and so is a fork of the session. Returns `turn` and `queued`; the turn's compaction notice
  carries `compaction` (token counts before and after, when reported). Codex uses a thread
  operation instead. Fleet refuses busy sessions and does not queue the request. Codex
  can interrupt a turn that races the idle check. The reply has `session`, `operation`,
  `status`, `observed`, and `warning`, not `turn` or `queued`. `submitted` means an
  acknowledgement only. `unknown` is not failure or completion. If there was an independent
  item on the thread, `observation` says "Compaction observed; trigger unknown". Do not wait
  on the operation identifier as a turn. Normal sends remain independent. Forks can be refused
  until Fleet persists the history through the original provider lease's close. Update an older
  MCP client if the daemon refuses the request because it cannot decode the receipt. The Antigravity ACP
  preset requires the agent to advertise `/compact`.
  `queued: true` means the daemon queued the request. It does not mean
  the ACP writer queue accepted the prompt. Writer acceptance does not
  mean that compaction is complete. Queued compaction fails without
  sending `/compact` if cancelled prompts outlast their cancel grace.
  Retry after those prompts receive their own replies or the agent process
  exits. This also applies after reattach. ACP compaction denies tool
  permissions and questions. It fails if the agent does not reply by the
  deadline. Use this tool instead of sending `/compact` as an ordinary prompt
  or a steer. `instructions` is
  for Claude only. Refused, with the reason, for a delegate, a session that is not open, a
  harness that cannot compact, or a pending approval, question or plan unless
  `confirm: true`.
- `fleet_import_apply` - import named items from Canopy.

The daemon checks the caller authority for each interrupt and stop request, and for a park request of a live session.
A caller that the daemon authenticates as a session is checked, whether or not the daemon knows its harness.
No interrupt or close is sent to the actor that failed admission.
A refused stop may already have cancelled a queued reopen.
Check the session state and request the reopen again if needed.

Destructive (confirm with the user first):

- `fleet_session_stop` - end a session's agent (transcript kept). `scope: tree` also
  stops every delegate beneath it. `fleet_session_resume` reopens it.
  A failed session stays `failed` after a Stop, and only the person can resume it.
  If Fleet could not save how a session ended, only a message that the person writes now
  opens it. Any other, also each scheduled one, gets `internal` (`runtime_error` from a broker
  tool). Nothing is sent. Do not send it again: tell the person. This is also so for a park
  that Fleet could not save. A person's answer with a message to its waiting plan opens it, as
  it opens a stopped session. Yours gets `conflict`, and the plan stays. A session that was
  still starting is not affected.
  A session with a higher permission mode than yours is refused, also a parked one. With
  `scope: tree`, one such session refuses the whole call and nothing changes. An interrupt has
  the same rule, but looks at live sessions only. For your own delegates use `fleet_delegate_stop`.
  When a tree stop cannot stop all, the error gives the number, the title of the first one and at
  most 20 session IDs. If it says that more can still run, stop the tree again. The delegates are stopped also when the
  named session is not: then stop the tree again.
  `Stopping` (`status: in_progress`) means the daemon accepted Stop but did
  not return the result yet. A second Stop joins the active stop of a live session. While
  a parked session is being stopped, it answers a conflict: try again. Check the
  session before you resume it. A timeout alone does not confirm acceptance.
  With `scope: tree` a timeout is an error, but Fleet still stops the tree. Stop it again: it
  joins each live close that still runs and gives its own result.
  Unsent uploads stay for a day; a person can remove them at once with `fleet session discard-staged-uploads <session>`.
  If fleet cannot confirm an ACP native close, Stop fails visibly and keeps the
  session record. Follow the refusal's instructions for retrying Stop.
  An agent cannot use this tool to release a `stale_legacy_owner`; ask the person to stop the named session.
  A Codex thread unload that is not confirmed is handled as for
  `fleet_session_park`: the session stops, its siblings keep running, and a
  resume or fork waits for the old process (retryable `unavailable` after
  60 s). If the session's running turn cannot be interrupted either, or the
  Codex connection closes, fleet stops that app-server: its sessions are
  interrupted and parked, each with a `codex_process_retired`
  notice, and stay resumable after confirmed termination. If fleet cannot
  confirm termination, resume and fork refuse them because the old process
  can still use the conversations.
- `fleet_worktree_remove` - delete a worktree and its checkout. If a session has a peer message
  waiting, open it and start a turn to receive the message before removing. `force` discards
  waiting peer messages and uncommitted work.
  With `force`, a session of that worktree with a higher permission mode than yours refuses the
  call, also a parked, stopped or closed one. Nothing changes, unless the answer says that the worktree
  stays and gives a number of stopped sessions: then queued starts and background jobs there can have ended, too. Messages for the others still wait. The same holds for
  `fleet_worktree_recycle` and `fleet_worktree_reuse`. The answer names the session: ask the person.
  Your own delegates do not count. When a session is starting there, try again.
  Without `force`, a file that Git ignores directly in the main folder refuses. Ignored files in
  folders, and the project's kept paths, are deleted without a question.
  A program that Fleet started before its last restart and that still works in the folder refuses, too.
  The message names it. Wait until it ends, or tell the person. Do not stop it by its pid, and do not
  add `force` on your own. No removal stops such a program or one of the person: the note of a removal
  names up to five that still work in the folder, and where the folder is until Fleet deletes it. When
  the trash is on another disk, Fleet deletes the folder at once and names no place. A child of a
  background job that has ended is only named: it does not refuse. Fleet looks for at most 5 seconds.
  Then the removal goes on, and says that Fleet could not check. If a person replaced the checkout by a
  link, a removal with `force` can name programs of the folder that the link shows.
  A Git worktree lock stops ordinary removal. Check the reason before retrying.
  Fleet checks Git status again before the move and reports up to five changed paths.
  Without `force`, commits of a detached `HEAD` that are on no branch, tag, stash or known remote
  branch refuse removal, recycling and reuse. Run the `git branch` command in the message first.
  A file or folder that Git cannot read and a changed `skip-worktree` or `assume-unchanged` file refuse, too.
  An open merge, rebase, `am`, cherry-pick, revert or bisect refuses them, too. The message names the
  command that ends it. End only your own operation, never one of somebody else.
  Local submodule data blocks the removal, too, even after deinitialization. Any file in the folder of a
  submodule counts, also when it was never filled: `git status` does not show it. The message names the
  folder. Move its files out, and push or save its commits.
- `fleet_worktree_group_remove` - delete a group. A non-empty group is refused unless
  `ungroup: true` first takes its worktrees out.
- `fleet_worktree_reuse` - take a recycled checkout for a new task (same path and slug, new id
  and branch). The reset discards uncommitted and ignored files, except `target/` and the
  project's kept paths. On Unix, processes holding the checkout are stopped (TERM, then KILL)
  before the reset. When Fleet cannot find out in 10 seconds which programs work in it, the reuse
  is refused and nothing is reset or deleted, but programs can have got TERM or KILL. Try again
  later with `worktree`. `force` does not help. When the folder was replaced meanwhile, the reuse is
  refused, too: look at the folder first. On Windows, worktree reuse returns `unsupported`.
  A named checkout must be recycled and unchanged since, and no file that Git ignores
  may lie directly in its main folder; `force` stops its sessions and permits discarding all of it. Without
  `worktree` it takes the most recently recycled one. `force` without `worktree` is refused for everybody,
  also for the person: the answer names the folder that it would have taken. Requires the `worktree.reuse` daemon
  feature.

Parameter lists, defaults and limits: [references/tools.md](references/tools.md).

## Standard flow

1. `fleet_projects` (or `fleet_project_add` with `path`/`url`) to get a `prj_` id.
2. `fleet_worktree_create {project}` to get a `wt_` id (isolated branch; `fleet_worktree_reuse {project}` takes a recycled checkout instead). To use a
   checkout the user already has: `fleet_worktree_scan`, then `fleet_worktree_attach`.
3. `fleet_session_create {harness, worktree, prompt?, permission_mode?}` to get a `ses_` id.
4. `fleet_session_send {session, text, wait: true, timeout_s}` or, after a `create` with a
   `prompt`, `fleet_session_wait {session}`.
5. Read the result's `status`:
   - `completed`: `reply` holds the final assistant message (truncated, see `reply_truncated`).
   - `awaiting_approval`: `pending_approvals` lists what the agent asks for. Decide, then
     `fleet_session_approve {session, request, option | effect | answer, wait: true}`.
   - `timeout`: the turn is **still running**. Call `fleet_session_wait` again, or
     `fleet_session_interrupt`.
   - `failed`, `interrupted`, `limit_reached`, or a session end state (`stopped`, `parked`):
     `detail` says why.
6. Read more with `fleet_session_transcript`; free resources with `fleet_session_park`.

**Idle is not always finished.** A session (yours, a peer, a delegate) whose `state` is
`idle` may still be waiting on **background work**: a shell job or subagent the agent
started with `run_in_background` (a polling loop on a long gate script, a dev server). Then
`fleet_session`, `fleet_sessions`, the session-tool `fleet_sessions`, `fleet_delegates` and a
completed `fleet_session_wait`/`fleet_session_send {wait}` carry a `background` array:
`[{task, kind: shell|agent|workflow|other, description, running_secs, parent?, token?}]` (`token`: what a forced handoff names in `stop_tasks`). Descriptions
are one scrubbed line (secrets masked). When it is non-empty the work is not done: the agent
starts a new turn by itself when a task ends (Claude Code does), so wait with
`fleet_session_wait` rather than treating the last reply as the answer, and do not park or
stop the session to "clean up". The field is absent when nothing is pending. Only Claude Code
reports it; Codex and ACP sessions never list background work. If the agent process exits
with tasks listed, they are cleared and the transcript gets a `background_work_ended` notice.
For delegates, a completed turn with background work keeps the same generation
running and delays the finished notice until a follow-up turn ends with no work left.
The deadline for the wait is one hour. Stop can end the wait sooner. An owned follow-up
cancels the timer. A native turn can delay expiry. The hour starts again when the agent completes
a turn of its own with an answer and a job is still listed or a question is open. The periodic idle scan protects up to
eight timed waits across the daemon.
Capacity eviction and explicit Park can still close the session. Only the wait fails with `background_wait_timeout`.
If the same tasks stay listed for five minutes from expiry, Fleet stops the session
and its tasks. New work or a change to the task list cancels the stop.
After settlement the live session accepts input and follow-ups. After the one-hour deadline, a confirmed
timeout replaces an uncommitted saved success. It does not replace a committed result,
an owned follow-up that won, or a Stop that won. If a request says
`Retry this delegate after settlement.` or `Retry this delegate later.`, retry
the same delegate when the wait settles.
If a legacy close returns
`the wait expired; start a new delegate`, do not resume or send to that delegate.
If the expiry check is unavailable, retry the request.
Codex and ACP keep their existing turn-end settlement behavior.
A completed delegate keeps its answer even if Fleet cannot confirm a child report.
The notice and `fleet_delegate_output` (`unconfirmed_children`) name each child whose
report the delegate may not have read, at most eight.

**Idle is not always successful either.** A turn that fails (a provider error, an expired
login) or is interrupted ends with the session `idle`, so `state` alone cannot tell. When the
latest native turn did not complete, or Codex definitely refused the newest start,
`fleet_session` and `fleet_sessions` carry
`last_turn: {outcome: failed|interrupted|limit_reached, reason?, retryable?, ended_ms}`; it
is absent when the newest visible outcome is completed or none has ended. A local
stop or crash is in the transcript and does not replace this field. A refusal does
not change the native fork point. `fleet_session_wait` on such a
session answers with that outcome and reason. Read it before sending the same prompt again,
and check the cause before you retry. Even with `retryable: false`, Fleet can retry a Codex delegate
after a model capacity refusal. `[daemon].delegate_capacity_retries` defaults to `true`.
Fleet defers child reports and refuses parent follow-ups while the capacity retry is pending.
HTTP delegate retries are off by default. See [delegate waits](references/delegation.md). In the transcript, items of `type`
`turn_end` (`status` is the outcome, `text` the reason) and `notice` (`status` the severity,
`code`, `text`) mark where a turn stopped and where the harness reported an error. A `notice` with
the `code` `person_answer` is no error: it keeps what the person answered in the app on a question or
on a plan of Claude (the question first, then the answer; a secret answer reads `[hidden]`).
For eligible Codex stream disconnects, session output shows `retryable: true` and wait output marks the failure retryable; Fleet does not resend the turn.

A `wait=true` call never errors on a slow turn: on timeout the turn keeps running and you
get `status: timeout`. In `full_access`, Fleet can auto-approve tool permissions with a
one-time allow (Claude, Codex and ACP). Fleet logs daemon-handled allows as
`permission_auto_approved` but publishes no success notice in session events.
Questions still go to the person. Claude and Codex cancel requests that have no allow
option (`permission_auto_cancelled`). For agents other than Antigravity, ACP requests with
only reject options go to the person (`fleet_session_approve`). For those agents, requests
that offer only a persistent allow also wait. While a steer receipt is pending, Fleet
cancels a permission request in any mode, including `full_access`. Fleet also cancels a
late permission request from an interrupted turn, and an ambiguous request in the next
turn while the old prompt stays outstanding.
Automatic approval belongs to the requesting session: it starts only when that session opens
or restarts in `full_access`. A lowering, a mode the agent reports below full access, or a
mode switch that fails or waits turns it off until the next restart, and requests go to the
person meanwhile. Setting `full_access` again restarts the agent before its next turn
(notice `permission_mode_deferred`). A mode the agent gives itself is never stored as the
session's mode. For ACP, only the first permission request for each tool in the turn is
eligible. The turn must already have shown that tool. ACP agents other than Antigravity
must show the complete target in that same request and use absolute paths for file targets.
For those agents, at 32 permission requests in the turn, including refused requests,
automatic approval stops until the next turn. This does not restart the agent.
Interruption cancels late permissions rather than granting them, and
a mode switch does not resend a response already in flight. In `ask`, `accept_edits` and
`plan`, approvals keep their usual flow. Plan-mode
writes and `ExitPlanMode` are not auto-approved. In `ask` mode any tool use can block a
turn until `fleet_session_approve` is called.

Antigravity `full_access` works like Claude and Codex: it trusts the configured agent
binary and its working directory. Fleet does not check the tool kind, title, command,
MCP server, or arguments for automatic approval. Fleet selects `allow_once` for the
first request of a live tool with unambiguous turn ownership. It cancels other
permission requests without a card. This includes requests with no `allow_once` option.
Fleet tracks up to 8,192 distinct tool IDs per open session. Fleet counts every
tool call the agent starts, even if the agent never asks for permission. The count
resets when you park and reopen the session. When the history is full, Fleet
cancels permission requests for untracked IDs. Fleet reports the error
`permission_history_full` only if such a request reaches the automatic approval check.
When the session is idle, call `fleet_session_park`. Send a new message to retry.
Actual question forms still need the person. A running delegate keeps its mode after
its parent is downgraded.

### Approvals

`fleet_session` reads a live pending-approval snapshot, so request ids survive event
journal rotation. Only older daemons fall back to best-effort journal replay.
`pending_approvals[]` items carry `request` (`req_...`), `kind` (`tool`, `question`,
`questions` or `plan`), `tool`, `summary`, `input` (a truncated preview), `item` (the
transcript item it is about, when there is one) and `options[]` (each with an `id` and an
`effect`: `allow_once`, `allow_always`, `deny_once`, `deny_always`). Answer with
exactly one of: `option` (an id from the list), `effect` (the first option with that
meaning), or `answer` (free text, for a `question`). `message` adds a note for the agent, for
example why you denied. Do not choose `allow_always` unless the user said to. Approvals can
also be answered from the CLI or the app, so re-check `fleet_session` if a request has gone
quiet.

### Questions

A `kind: questions` item is the agent asking the user (Claude's `AskUserQuestion`, Codex's
`requestUserInput`). It carries `questions[]` (no limit on how many): each has an `id`, an
optional `header`, the `prompt`, `input` (`{kind: choice, options[{label, description?,
preview?}], multi_select?, other?}`, or `text`, `number`, `date`), `required?` and `secret?`;
and `delivery`: `blocking` (the turn waits, the session is `awaiting_approval`) or `async`
(asked while the agent keeps working; the session's state does not change). Answer with
`fleet_session_answer {session, request, answers: [{question: "1", choose: ["Mercury"]},
{question: "2", text: "..."}]}`; questions you leave out are skipped, and `dismiss: true`
closes them all unanswered. An `async` answer reaches the agent as a message from you; sending
the session any other message settles its async questions (`replied_in_chat`), and parking
or stopping it withdraws them. A message from another agent (`fleet_delegate_message`,
`fleet_send_message`) does not settle them, and neither does a `fleet_session_steer` that an
agent sends: they stay open for the user. These questions are for the user: relay them rather than
guessing, unless you were told to decide.

### Proposed plans

A Codex session in `plan` mode investigates read-only and ends a turn with a proposed plan:
a `kind: plan` item whose `summary` is the plan's title and `input` its start; the whole
plan is the transcript item named by `item` (`fleet_session_transcript`, `type: plan`). The
turn is over (the session is `idle`) and nothing waits on it. Answer with
`fleet_session_approve`: `option: implement` leaves plan mode and sends
"Approved. Implement the plan." as the user's message (refused while a turn runs);
`option: keep_planning` with `message` sends that feedback and stays in plan mode (without a
message it just closes the plan); `answer` text is feedback too. Implementing restores the
mode the session had before plan mode (else `ask`). On Codex agents that is a restart:
the session parks and resumes in that mode, then implements. The answer waits up to about
30 s: success when the implementation reached the agent, `Conflict` ("answer the plan
again") when it did not (for example, the user changed the mode before the agent came
back: that mode stands and the plan is offered again), and otherwise `Timeout` ("pending",
with an implement attempt id; the open goes on after it). The session then gets a
notice that names the attempt: `plan_implemented`, `plan_offered_again` or
`plan_start_unknown`. The notice is best effort. If you missed it (after a daemon
restart, for example), read the session: a plan it still offers waits for an answer
again; no plan means it was handed to the agent or dropped. A "pending" message can give
a cause: `timeout`, `open_failed`, `resume_refused` (for example, the session was stopped
after the answer: the stop wins, and the plan stays approved for the next open) or
`panic`. On agents that implement in place (Claude), a start that may or may not have
reached the agent (a timeout, a lost connection) also reports `Timeout` ("pending", with
an attempt id) and a `plan_start_unknown` notice: the plan stays answered, so check the
session before you ask for the implementation again. If the daemon stopped while such an
implementation was being sent, the session offers the plan again with a
`plan_start_unknown` notice: check the session, then answer it again only on purpose. Another answer
while the session that recorded the approval is still live (it parks to restart, or starts the
implementation) gets `Conflict` ("already implementing"). Once that session is parked, another
Implement joins the open (it opens the session if nobody does), and `keep_planning` or a
dismissal drops the approval: plan mode comes back, and nothing is implemented. A
`keep_planning` or dismissal that read the plan before an approval was recorded gets
`Conflict` ("already implementing: the plan was approved meanwhile"). An Implement into a
stopped or failed session is not waited for: it reports `Timeout` ("pending", cause
`resume_refused`), and the approval stays for a later resume (only a person can resume a
failed session). A message sent meanwhile waits for the
implementation turn (the approved plan goes first). While it cannot
restart (live delegates, background work), implementing is refused with `Conflict` and the
plan stays offered. Sending the session any other message
keeps planning as well (a message from another agent through the delegation tools leaves
the plan offered). A session with a plan waiting has `plan_waiting: true` (while it
is `idle`, `parked` or `stopped`); the plan survives a park, a crash and a daemon restart.
Implementing a parked plan resumes the session; keeping planning without a `message`
settles it without starting the agent, and with one sends the message, which resumes the
session and settles the plan as kept planning (`wait` then follows that turn; without a
message there is no turn, and `wait` returns the session's state at once). Closing
the session's tab withdraws it. A delegate in plan mode is not asked: its plan is its
result.
Implementing is the user's call: relay the plan unless you were told to decide. In a
top-level Claude session, `ExitPlanMode` is an ordinary `kind: tool` approval. A Claude
delegate in plan mode returns `input.plan` through `fleet_delegate_output` (`plan_reported`)
without leaving plan mode or waiting for approval. If the plan is missing or blank,
fleet denies the exit and asks for a final answer instead (`plan_exit_denied`).

### Harness handoff

`fleet_session_set {session, harness: "claude" | "codex" | "acp", agent?, model?, effort?,
force?, stop_tasks?}` queues a handoff: the session's **next message** (a person's or an agent's, also with
`if_state`; not a scheduled message, a report, or a message from a phone or Slack) parks the current agent, opens the new harness and sends
it selected recent history from fleet's record in front of the message. A conditional
message (`if_state`) applies the change when nothing stands in its way; otherwise it runs on
the present agent and the change waits (background work that no force names, or the
Antigravity launch rule for either agent). A plain message is refused then. The session keeps
its id, worktree, transcript and permission mode (the authorized one, never a higher one).
The new harness starts a new conversation, or resumes the one it had when the session
left it and gets only the turns since then. `model`/`effort` are the new harness's;
`agent` names an ACP agent (only with `harness: acp`). A session with background work is
refused unless `force: true` names each running task in `stop_tasks` (its tokens; on the wire
this is the request's `covers` list). `fleet_session` shows each task's `token` under
`background`, and the refusal lists every task by kind, short id, start time and token, never
its text. A force stops only the tasks it names: a task not named (one that started after you
looked, or one you left out) refuses the handoff again, and fleet never adds a task. A changed
target never keeps an earlier force's list. While more tasks run than fleet can list (a report
keeps 16), any force is refused with "more background tasks run than fleet can list; stop some
or wait": a handoff stops all of them, also the ones nobody was shown. Only the person may force: the daemon refuses an
agent's force, with or without `stop_tasks`; `stop_tasks` goes only with `force: true`. The
result lists the named work as `stops_background_work` (kind, short id, start time; never a
task's text) and the new harness reads how much of each kind. The result shows `pending_handoff`; picking the current harness
or `{session, cancel_handoff: true}` (alone) drops it. Not with `speed` or
`permission_mode`. If the new harness does not open, the message is refused and the
session stays on its harness; the transcript records each handoff (`harness_transition`).
If Fleet cannot load Codex history, it keeps the conversation but clears the switch.
Do not repeat the send, even with the same key: it can reach the current harness.
Fix the cause and request the switch again with `fleet_session_set` before sending.
If Fleet refuses each switch back because the history file is damaged, fork the session and
switch the fork, or make a new session (the only way for a delegate, or for an agent that
cannot fork).
Fleet refuses handoffs to ACP agents that require an account proxy at queue time
and on saved handoffs. It does not launch the target. Queue requests return `Unsupported`,
also with `force`; a `force` from a caller that may not force gets `Unauthorized` first.
An unresolved source checkpoint can postpone the handoff. The send uses the
current harness and the session posts a `handoff_checkpoint_pending` notice,
whether or not it had to reopen. After Fleet confirms the old process exited,
a failed transcript write alone does not postpone the handoff. Fleet posts a
`handoff_transcript_gap` notice if some records may be missing. A checked native
fork still needs native history agreement.
Needs a daemon with `session.handoff`; an older one is refused before anything is sent. A
force also needs `session.handoff_named_force`: without it, `force: true` is refused before
anything is sent ("this older daemon cannot limit a force to the tasks you name; it works
after the person restarts Fleet"), since an older daemon could stop work nobody was shown.

### Model, effort and speed

`fleet_session_set {session, model?, effort?}`; the string `default` resets either. It is
stored at once and takes effect **before the next turn**; a running turn is never touched.
A harness that cannot switch in place restarts its agent process (still resumable). Pick
values from `fleet_harnesses`: an unknown value may be accepted now and only fail later.
For a custom ACP agent, an update that names a model requires `model_select = true`
in its `[[acp.custom]]` entry. The setting defaults to false. `require_model`
still controls confirmation before each prompt.
`fleet_session_create` takes `model` and `effort` too. The delegation tools take them as
well: `fleet_delegate {model?, reasoning_effort?}` (alias `effort`) and
`fleet_delegate_message {model?, reasoning_effort?}` to change a delegate for its next run
(see [references/delegation.md](references/delegation.md)). If you specify an unsupported
effort, Fleet rejects it and lists the accepted levels. A model-only `fleet_session_set`
keeps the current effort without a new check. A delegate retune or restore that changes
the model checks the retained effort against that model.
Fleet refuses the retune if that effort changes after the broker checks it.
For a `delegate_retry_wait` restore, Fleet makes one initial attempt.
Fleet retries at most three times, only for a stale snapshot, never for a permanent conflict.
All attempts share one 30-second deadline to start the write. Provider capacity retries use a separate schedule.

For `fleet_delegate`, supply exactly one of `prompt` or `prompt_file`.
Use an absolute file path in your checkout or the system temp folder. Without a
checkout, use only the temp folder. Fleet passes file bytes to the adapter without
reference expansion and trims inline text. Use `expect_prompt_sha256`
to check either source. The receipt includes `prompt_sha256` and `prompt_bytes`.

`fleet_session_set {session, speed: "normal" | "fast" | "ultrafast"}` sets Codex
inference speed independently of reasoning effort. It is persisted and applies before
the next turn (including resume), never during one. `fleet_session_create` also accepts
`speed` (default `normal`). Only a harness advertising `speed: true` supports it;
Claude speed support is deferred. Ultrafast requires native auth and an affirmative
`speed_levels` entry for the explicitly selected model in `fleet_harnesses`. Missing tier
metadata, a custom endpoint or an account proxy does not establish availability.
Choose an explicit model for ultrafast; a resumed thread can retain a different
model than the catalog default. Normal and fast also work with Default.
If the harness or model changes during a speed-only edit, Fleet returns
`conflict`. Check the new settings before you retry.
Unavailable choices are refused without downgrading; when switching from ultrafast
to a model without it, set `model` and `speed: "normal"` in the same request.
Permission-only and effort-only edits can still be saved when the retained speed
becomes unavailable; the next turn rechecks admission.
A daemon without `session.speed`
refuses speed requests locally instead of silently ignoring them.

`fleet_session_set {session, permission_mode}` (`ask`, `accept_edits`, `plan`,
`full_access`) changes how much the agent may do without asking. Unlike a model, it
reaches a live agent **at once**, even mid-turn (Codex: from its next turn).
`full_access` on a session that was not created in it restarts the agent before its next
turn. On Codex and ACP agents, **any raise** restarts the agent before its next turn
(pooled processes are split by mode). A lowering still reaches the agent at once. A
session that cannot restart yet (it has live delegates or background work) keeps the
lower mode, and the raise applies once it can restart. An ACP agent that raises itself
(its own plan tool, such as `ExitPlanMode`), or that refuses a switch to plan, stays in
place, and its autonomy toward other sessions stays at the lower level until its next
turn restarts it (when it can restart). A mode the harness does not offer, or one above a delegated session's parent, is
refused. An agent caller is also refused a mode above its own floor, and any change to a
session that runs with more autonomy than it has. Only raise autonomy when the user asked
for it.

### Switching auth on an existing conversation

`fleet_session_endpoint {session, endpoint, idempotency_key?}` requires an explicit
`endpoint`: a profile name or `ep_...` id, or `null` for the harness's native sign-in
(bypasses configured defaults). Omitting it is an error. A changed selection requires a
settled, resumable session: idle live agents must be parkable without background work;
parked/stopped sessions stay cold. Running, starting, approval-blocked and failed
sessions refuse changes. A live idle agent is released and the session parks. The next
`fleet_session_send` resumes the same conversation using the chosen auth;
`fleet_session_resume` opens it idle. Selecting the current endpoint does not
restart the harness. Explicit `null` records the opt-out even if the route is
already native. Only the person, as verified by the daemon, can change to an
endpoint or clear a native choice. An agent within reach can select native sign-in.
A successful live switch resets usage warnings from the previous endpoint.
An ACP agent that requires an account proxy refuses every selection, even when stopped.
Unsupported harnesses, incompatible APIs, missing profiles and unreadable credentials
are refused without changing the selection. Requires daemon feature `session.endpoint`.
Gateway and account-proxy profiles cannot use `env:` with these reserved Codex
process names: `FLEET_SESSION_HOME`, `FLEET_SESSION_CREDENTIAL`,
`FLEET_ENDPOINT_API_KEY`, `PATH`, `HOME`, `CODEX_HOME`, `USER`, `SHELL`, `TMPDIR`,
or `LANG`. On Windows, matching ignores ASCII letter case and also reserves
`FLEET_SESSION_ID`, `LOGNAME`, `LC_ALL`, `LC_CTYPE`, `TERM`, `TZ`, `SYSTEMROOT`,
`WINDIR`, `SYSTEMDRIVE`, `COMSPEC`, `PATHEXT`, `TEMP`, `TMP`, `USERPROFILE`,
`HOMEDRIVE`, `HOMEPATH`, `APPDATA`, `LOCALAPPDATA`, `PROGRAMDATA`,
`PROGRAMFILES`, `PROGRAMFILES(X86)`, `COMMONPROGRAMFILES`, `OS`,
`NUMBER_OF_PROCESSORS`, and `PROCESSOR_ARCHITECTURE`. A switch to a profile with
one of these references is refused and leaves the current selection unchanged. The
endpoint test also refuses direct profiles with these references.
The returned session and session queries expose `endpoint` as a profile id or `null`.
Endpoint lists report an Antigravity default in `default_for_agents`, not
as a default for all ACP agents. Antigravity's Gemini endpoint sessions use a separate home. Start a new session
to switch between native sign-in and the Gemini API-key route. A daemon with
`[antigravity] account_proxy` can select `<name>-gemini` by default. Setting it
is the user's daemon-wide opt-in; an agent-created root uses that default too.
An ancestor's native choice limits its Antigravity delegates, not independent
roots. A live descendant keeps its route until it ends or the person stops it.
Native sign-in and Gemini mode offer different models.
Use `fleet_session_set` separately for model, effort, speed or permission changes.

### Importing from Canopy

Discovery checks `~/.canopy` and `~/.unstoppable-code`, each with `-rc`, `-dev`
and `-internal` variants, plus `$CANOPY_DATA_DIR` and explicit roots.
Import from Canopy is not available on Windows yet.

1. `fleet_import_scan {}` lists Canopy data directories found on this machine (`root`,
   `label`, counts). Choose one with the user.
2. `fleet_import_scan {root, kinds?, only_new?}` returns the plan. Each item has an `id`,
   `kind` (`project`, `marketplace`, `plugin`, `skill`, `mcp_server`, `mcp_migration`), `state` (`new`,
   `already_imported`, `conflict`, `unavailable`), `selected` (what the app would
   pre-select), `facts` and `notes`. Warnings in `notes` tell the user what to do, for
   example fill an unfilled managed-server slot or sign in with `fleet mcp-server`.
   Top-level scan `notes` also include `mcp-migrations` warnings when Fleet refuses the
   Canopy import staging directory (such as a symbolic link, Windows reparse point,
   non-local drive, or unreadable path) and `mcp-migrations/<plugin>` warnings when
   Fleet skips an unreadable or symlinked `canopy-mcp-*` wrapper directory.
3. `fleet_import_apply {root, items: [ids], dry_run?, attach_worktrees?}` (at most 100
   ids; use the ids exactly as scanned) is the person's: fleetd refuses it, dry runs
   included, to an agent session and to the HTTP endpoint. From an agent, scan, show
   the person the plan and the ids, and let them apply it (`fleet import canopy` or
   the app). Use `dry_run: true` first. Each item succeeds or
   fails alone and re-importing changes nothing. Cloning a project can take a while.

Canopy is never modified and credentials are never copied. MCP configurations
become managed servers with unfilled slots; public OAuth client id, scopes and a
fixed callback are carried, but sign-in is not. Endpoint overrides are omitted
with a note. A credential in arguments makes the item unavailable. Tell the user
to supply values or sign in through `fleet mcp-server`; never fill secrets yourself.

New imports add catalog entries without enabling them. Explicitly chosen
`mcp_migration` items replace importer-created `canopy-mcp-*` wrapper plugins:
whole-value placeholders become `env:` references, and one atomic transaction
creates the server, rewrites every enabled project/session selection and removes
the plugin. Live sessions settle at their next turn. Missing source config
(auth unknown), embedded placeholders such as `Basic ${...}`, and argument
placeholders are unavailable; existing plugins and selections stay intact.
If a migration fails with `a project or session changed during the migration; nothing was changed, try again`,
scan again and retry only that migration.
Migrations are not pre-selected. Ask the user before importing items they did not pick.

## Output shapes, limits, paging

Every result is bounded; nothing is unbounded text.

- Results are one JSON document in a text block. Errors set `isError: true` and the text
  explains what happened and what to do next.
- Lists return `{items, next_cursor}`; pass `next_cursor` back as `cursor`. `limit`
  defaults to 50, max 200 (session transcripts: 20, max 100).
- `fleet_session_transcript` returns the newest `limit` items, oldest first, plus
  `older_cursor`; pass it as `before` to go back in time. Item text is cut at `max_chars`
  (default 2000, at most 20000) with a note. A page also has a total size budget, so a
  full page of long items shrinks the text of each. Very large items can make a page shorter
  than `limit`: while `older_cursor` is present, older items exist. Codex todo updates can include the
  provider's explanation; these are not proposed plans.
  Attached file blocks render as `[attachment NAME (KIND, SIZE) PATH]`: literal `file://` URIs
  decode to Unix, Windows drive, or UNC host paths, and unparsed URIs fall back to the raw URI
  text.
- Waiting tools: `timeout_s` defaults to 60 and is capped at 600. Replies are cut at
  8000 characters; approval input previews at 600.
- Read-only views also exist as resources: `fleet://status`, `fleet://projects`,
  `fleet://sessions`, `fleet://projects/{project}/worktrees`, `fleet://sessions/{session}`,
  `fleet://sessions/{session}/transcript`.

## Conditional sends

`fleet_session_send {session, text, next_turn: true}` starts normally if idle.
On a busy top-level Codex or ACP session it holds nonempty plain text for a
new turn, without steering. A held send returns `status: "held"` and its
reserved `turn` immediately, even with `wait: true`. Do not resend. This is
not a delegate slot (`if_busy`), and does not change the sender's authority.
Omit `steer`, attachments and `idempotency_key`. An `if_state` must allow
`idle` to hold and is checked at delivery. Holds run in order after normal
completion. Fleet skips a sender who loses permission and tries the next hold.
An interrupt, failed start or turn, stop or shutdown cancels later holds; check the
transcript for `held_turn_not_sent` or `delivery_unknown` on the reserved turn. The session
that sent the message gets the same notice in its transcript, and its agent reads it as one
line (see `references/delegation.md`). Do not use `next_turn` with a
Claude session: if it still has a late steer at the end of a turn, the held text can be lost
or get the answer of the steer. Use `fleet_send_message`.
The shared limit is 64 messages and 1 MiB of encoded input. Within that total, non-person
callers together may hold 32 messages and 512 KiB. For peer mail, use
`fleet_send_message` instead (see delegation).

If the person sends to an idle delegate that is waiting and its tree has no
free slot, `fleet_session_send` returns `status: "queued"`, `turn`, and
`queue_position` immediately, even with `wait: true`. Do not send the prompt
again to start it. Use `if_busy: "reject"` for retryable `receiver_busy` instead
of queueing; `if_busy: "queue"` is the default. The bridge generates an
`idempotency_key` if you omit one.
To retry the same queued send after a timeout or disconnect, specify a key on
the first call and reuse it for the same input. Use distinct keys for distinct
sends, even with the same text. Disconnecting does not cancel a queued send;
stopping the session does.
If a queued send cannot go (the run ended first, a stop, its start is refused before the
agent gets it, 3 minutes behind a message that hangs in its start, or a restart of Fleet),
Fleet does not send it later: a notice in the chat of the delegate has the whole text and
the reason. A chat that hangs while Fleet stops can miss its notice.
If a text never reached the agent, the send fails with the reason. You can send
it again. When the same key answers that Fleet does not know the result, use a
new key. The chat can show a failed turn for the text.
Unknown end: Fleet gave this to the agent, but does not know if it ran. Look at the chat first.
For ordinary starts, reuse `idempotency_key` with the same receiver, person
or verified agent session, input and options. For a sender Fleet cannot verify,
the key has no effect. Holds and steers do not bind keys. Each accepted steer
adds the message again. The turn ID alone does not distinguish a start from a steer.
Once Fleet accepts ordinary input or assigns a waiting delegate a slot, the key
works across restarts until seven days after the turn ends. After that it
starts a new send. If submission is not confirmed, check the transcript
first. Do not send a duplicate. Changing the input conflicts while the key is
bound. If Codex refuses the start of the turn in time, the key is free
immediately. A late refusal, or one from an ACP agent, does not free it
immediately. Otherwise, if Fleet proves nothing was submitted, the key is
reusable once the live receipt expires or the daemon restarts.
"Started" does not mean that the agent accepted the turn: set `wait: true`
or read how the turn ended.
On a repeated start, `wait` follows only a running turn. A known end returns
its outcome immediately; `end_unknown` indicates handoff, not proof that the agent ran the turn.
A reply is included only if it belongs to that turn.
An older daemon can still time out on a repeat of an ended turn.

`fleet_session_send {session, text, if_state: ["idle", "parked"]}` checks and acts
atomically in the daemon. A mismatch is `isError: true` with a JSON text block:
`{"code":"state_mismatch","actual_state":"stopped","message":"..."}`.
It copies no attachments and resumes/restarts nothing. States are `starting`,
`idle`, `parked`, `stopped`, `failed`, `running`, `awaiting_approval`. Matching
still requires the normal lifecycle preconditions; empty or unknown sets fail.
An accepted turn awaiting its first event counts as running.

For a new ACP turn, a successful start confirms only that the writer queue accepted the
prompt. A confirmed refusal before enqueue leaves the prompt unsent. An error can also
occur when delivery is unknown.

A fork can reserve the next send for an interactive person. A priority conflict
is `isError: true` with a JSON text block containing `code: "conflict"`,
`message`, `holder: "person"`, and `retry_after_ms`. No input was sent. The
reserved person can retry without a notice. An agent cannot claim the reservation.

For one-shot start-or-steer delivery use
`fleet_session_send {session, text, steer: true, if_state: ["idle", "parked", "running", "awaiting_approval"]}`.
`running` and `awaiting_approval` require `steer: true`; this does not answer approvals.
Without `steer` or `next_turn`, busy sends remain `Conflict` with a `fleet_session_steer` hint
(or `fleet_session_interrupt`/`fleet_session_wait` when the harness cannot steer).
Claude and Codex support steering.
For Antigravity ACP, a raw `/compact` prompt is refused with
`Unsupported` after earlier session, capability, attachment (when present),
and compaction checks pass. A locally refused prompt sends nothing and does
not apply a deferred permission-mode restart. Earlier errors keep their
existing results.

An ACP steer adds input to a running turn. An acceptance receipt confirms
that the peer accepted the input into that turn. Model processing is a
separate event. Fleet submits at most one text-only steer per turn to an
ACP agent that advertises steering.
Agents that require a named model, such as the Antigravity preset, still refuse steering.
If Fleet reports unknown delivery,
avoid resending the same input until you can confirm the peer refused it.

Claude may consume guidance at its next tool boundary or in its next turn. A send with `steer: true` returns
`status: "accepted"` and the new or steered turn id; `wait` follows that turn.
If it already has a blocking approval, `wait` returns `awaiting_approval`
with the existing requests promptly; steering does not grant them.
An older daemon refuses either new option with `Unsupported`; both work after the person upgrades Fleet.
When a pending plugin, model, or effort change requires a restart, or a handoff applies, Fleet parks and resumes the idle session before sending. A send that matched `idle` keeps that match across the park it starts.
If a plugin reload times out, Fleet refuses the send
unless it can restart first. Retry after background work and delegates finish, or
stop and resume the session. If it cannot resume, stop it and start a new session.

## Scheduled sends

`fleet_schedule_send {session, text, at | in_s, every_s, attachments, if_state, steer}` stores a message
for later. `at` is RFC 3339, or `HH:MM` in the local time of fleet's machine (today, or
tomorrow once it has passed). `in_s` is seconds from now. It may be at most 366 days ahead.
Optional `every_s` sets a fixed interval from 60 seconds to 366 days. Set the first due time
with `at` or `in_s`. For daily UTC, use a UTC `at` and `every_s: 86400`.
A recurring send keeps one ID. Fleet combines missed intervals into one send.
The next due time follows the fixed interval. Changing the due time of a pending schedule resets the cadence.
A refusal consumes an occurrence. List and show report `every_s`,
the next `due_at`, and `last_occurrence` when available. They give `[redacted]` in place of a session credential,
and Fleet refuses an update that keeps this mark; it sends the whole text. Cancel while the send is pending.
List pages reflect live data. Keep only the highest revision for each schedule ID across pages.
When it is due the daemon sends it through `fleet_session_send`'s path: it resumes a parked
session, and checks `if_state` and `steer` and reads attachments then. It holds text and files
on disk only; a pasted upload is refused.
Without full access, a caller cannot attach a file by path. Write the path into the text, or the person
can attach the file in the app or with the CLI.
Fleet checks this when you schedule and again when the send is due. It returns the record: `id` (`sch_...`), `state`,
`due_at` (ms since the epoch), `revision`.
States: `pending`, then `sending`, then `sent` (with `turn`), `failed` (with `error.code`,
for example `state_mismatch`), `outcome_unknown` or `cancelled`. A send that came due while fleetd was down is
sent once at start. Fleet waits for the session to start, resume, or complete another
scheduled send, up to the settling deadline. Without `steer`, Fleet waits until the running
turn ends, with no limit. Fleet retries a send without `steer` if the harness refuses it as busy.
A stop of the session ends a due send that waits for it as `failed`; a repeating send keeps its
next date.
With `steer`, the send joins the running turn if the harness supports it, or waits
to start a new turn. Fleet checks `if_state` at delivery.
A send whose session is deleted fails `not_found`, unless its outcome is already known.
`sent` does not prove that the agent took the text: it can refuse the turn a moment later. The recorded `sent`
does not change (for a repeating send it is in `last_occurrence`), but you get a `scheduled_send_failed` notice, one for
each such send. A message that is lost while it steers a running turn has no notice.
Deletion removes the stored record but does not change a `sent` or `outcome_unknown` outcome.
Deleting the target ends the series and reports the terminal failure separately.
When a send that an agent made ends `failed`, the session that made it gets one `scheduled_send_failed` notice
with the target and the reason, if Fleet knows that session. You can get a turn for it when you are idle
(see "Lost messages" in `references/delegation.md`). It has no words of the message, because another session
can have changed them: look at `fleet_scheduled_send`. After a person changed the text, you get no notice of a
failure. Consecutive recurring failures post one notice. A send that
shutdown cut off before anything reached the session goes back to `pending`; one cut off
mid-send without a known outcome is `outcome_unknown`, never sent twice. If an idle park
or harness handoff closes the actor before dispatch, Fleet resolves the session again and
tries the same scheduled turn. The park itself does not fail the send. `sending` with
`accepted_turn_pending` means the harness accepted the send. Fleet retries recording
the receipt without sending again. For one-shot sends, this status can remain after the
retry limit or a restart. For recurring sends, restart recovery records the known outcome
and advances the schedule. Do not schedule a replacement for an accepted send.
`failed` means Fleet did not send the message. `outcome_unknown` means Fleet cannot confirm
whether it sent the message. Schedule a replacement only after you confirm that Fleet did
not send the original. A scheduled message does not answer
the agent's open questions or plan. Attachments must be absolute paths of files (no folders).
On Windows, scheduled sends with non-empty attachments are refused with `Unsupported`.
Fleet allows at most 100 open sends per session and 10 000 in all. Fleet refuses a send
that would exceed either limit or the 64 MiB open-queue budget with
`ResourceExhausted`.
The budget includes text, attachment paths, and creator trees. A one-shot send
frees capacity when it finishes. Cancelling a schedule also frees capacity.
A recurring schedule keeps its slot and its 1,056-byte diagnostic reserve as
part of the budget across occurrences until you cancel it or remove its target.
`fleet_scheduled_update` (with `expected_revision` to refuse a stale edit) and
`fleet_scheduled_cancel` work only on a `pending` send; otherwise they return `Conflict`.
These tools take no `idempotency_key`: after an error with no answer, check
`fleet_scheduled_sends` before scheduling again; an update retried with `expected_revision` is
refused if the first one landed, and a repeated cancel only answers `Conflict`.
When a session's turn fails on a usage or rate limit (not a turn of an active delegation run:
that failure is reported to the parent), fleetd schedules a
"continue" to it itself. Its `created_by` is
`{"kind":"usage_limit","attempt":<n>,"resets_at":<unix s, optional>,"limit_kind":"account|rate|unknown","stop_at":<ms, optional>}`.
The retry runs only while the session is idle or parked. It is due shortly after the reset, or
on the unknown-reset ladder (see the usage-limit note above). One per session; the session
moving on cancels it (`error.code` `superseded`). The owner turns it off with
`fleet daemon settings set --auto-resume-usage-limit off`.

## Errors and retries

Messages name the failure class and the next step. Common ones: `NotFound` (list ids with
`fleet_projects` / `fleet_worktrees` / `fleet_sessions`), `InvalidRequest` (fix arguments),
`Conflict` (state does not allow it: a running session refuses a plain send;
use `next_turn: true` (not for Claude), `fleet_session_wait`, `fleet_session_steer` or `fleet_session_interrupt`),
`Unavailable` / `ResourceExhausted` (transient: retry shortly), `Timeout` (the operation
may have been applied: check state first). If the daemon cannot be reached the message
says to check `fleetd` and `FLEET_HOME`.

After a timeout or a lost connection, look at the state first: Fleet may have done the action
or may still do it. `idempotency_key` (a short unique string, 1 to 128 bytes) makes a repeat
safe for `fleet_project_add`, `fleet_worktree_create`, `fleet_worktree_reuse`,
`fleet_worktree_recycle`, `fleet_session_create`, and `fleet_session_send` when it starts or
queues a turn. Reuse the key of the first call: the daemon replays the first outcome instead of
repeating the action (`fleet_project_add` twice with one key returns the same project, when the
`url` passes the check of today). A
different key means a new action, so do not generate fresh keys on retries. With the other tools
that take a key, a repeat acts again: a second steer adds its text again, and a second interrupt
can cut a newer turn.
Ordinary `fleet_session_send` calls do not replay refusals by key. Check the
current harness and pending switch before sending again.

## Patterns to avoid

- Polling `fleet_session` or `fleet_sessions` in a tight loop. Use `wait: true` or
  `fleet_session_wait`, which hold one subscription and return when something happens.
- Huge transcript reads: asking for `limit: 100` with `max_chars: 20000` on every call.
  Read the tail, then page back only as needed.
- Creating a session per question. Reuse an idle session with `fleet_session_send`; park it
  when done instead of stopping it.
- Running several editing agents in the same worktree. Create one worktree per agent.
- `fleet_worktree_remove {force: true}` or `fleet_session_stop {scope: tree}` without the
  user's say-so.
- `force` on `fleet_worktree_reuse` or `fleet_worktree_recycle` without the user's say-so, or without
  a look into the folder. Never on a worktree of another person or agent without their word. It
  stops that worktree's sessions.
- Treating `status: timeout` as failure. The turn is still going.
- Passing relative paths: `path`, `cwd` and `paths` must be absolute, on the machine
  running fleet.
- Assuming the management and session `fleet_sessions` take the same arguments.

Transcript history includes `session_created` and `session_state` entries with
original millisecond timestamps. Consecutive state entries remain separate in
JSON; the desktop app merges them for display. Older wire clients receive
equivalent system messages when they do not negotiate `session.lifecycle`.

Account proxy moves appear as durable `account_transition` transcript items.
Their original timestamp and account IDs survive reconnect/restart. MCP history
uses account IDs only; account emails and display labels are local GUI data and
are never supplied to MCP tools or remote control.

Account history uses one item per active turn, with `count`, optional `first_at`,
and latest `at`/`to`; subsequent moves re-upsert it at a turn boundary or explicit
read. Labels require the GUI-only `session.account_labels` opt-in and local Unix
transport; CLI and MCP retain IDs. Cold GUI reads use IDs while one background
inventory refresh runs. Gateway delivery has a five-millisecond deadline;
`session route` JSON exposes `observation_drops` on overload. Activation restores
the last recorded account before observing new responses, including on restart.

## Native token usage

Use `fleet_session_usage` to read a session total and a bounded page of turn
reports. The management tool requires `session`. The injected session tool
accepts `session` optionally and defaults to the caller. Another session must
share the caller's project or delegation tree. Both tools accept `cursor`
and `limit` (default 100, maximum 500). Pass `turns.next` as the next `cursor`.
`fleet_session` also includes the first usage page on a supporting daemon.
Use `limit: 1` for a small cost report. The total still covers all recorded turns.

Each turn has an `outcome` when its end is known: `{"outcome": "completed"}`,
`interrupted`, `limit_reached` (with `limit`) or `failed` (with `message` and
`retryable`). The field is absent for a running turn, a `completed` end that
only Fleet observed, an older `completed` turn without native evidence, and an
older daemon. Do not read an absent `outcome` as
completed. The injected tool leaves `message` empty for each session that is not
the caller, also for its delegates.

Reports include input, output, cache-read, cache-write and reasoning counts,
plus model, effort, context consumption and context capacity. Unknown values
stay `null`. Check `input_includes_cache` and `output_includes_reasoning`
before combining categories. Claude and Codex set these flags to false and
true after normalization. Do not add their reasoning to output again.
Generic ACP keeps native counts and leaves both flags `null`.
For the Antigravity preset, Fleet leaves `input_includes_cache` unknown if
either cache count is missing. Fleet sets the flag to `false` only when input,
output, and both cache counts sum to the reported total. Otherwise, the flag
stays unknown. `output_includes_reasoning` stays unknown.
A Codex model reroute leaves model and effort unknown for that turn.
Its measured counters remain available.
ACP model and effort stay unknown
when a setting acknowledgement is pending at prompt submission.
After an unsuccessful setting request, including a selection during session
open, attribution stays unknown until the session restarts. Context values are not sums.
A total counter is `null` if any recorded turn lacks it. Check `reported_turns`
and `recorded_turns` before a cost comparison. Running turns can lack a durable
report. Forked transcript history is excluded. Reports survive daemon restart
and resume. Individual reports retain models and efforts when total metadata
is mixed. The response contains no price estimate or account identity.

Claude token reports cover query-pipeline calls, including compaction and native
subagents. They exclude helper calls outside that pipeline. Legacy numeric
usage fields cover only the main loop. A cumulative-only resume without a
baseline keeps its first interval unknown. A fork at an earlier message also
needs a new baseline. Claude effort describes the selected main loop when its
model matches the report. This also works for a model that is set by a short
name such as `opus`, or not set. When a Claude turn used several models,
`model` stays unknown and `models` lists one report per model. Otherwise
`models` is absent, as in every total.
Native counts are estimates, not billing statements.
